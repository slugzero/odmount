package pinfs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/rclone/rclone/backend/onedrive"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
)

const (
	// DefaultWriteBackDelay is the settle delay after closing a written file before
	// uploading to OneDrive, allowing cp -p / rsync / file managers to apply utimensat.
	DefaultWriteBackDelay = 5 * time.Second

	// DefaultDeleteCoalesceDelay is the brief window used to coalesce rapid file unlinks
	// and child rmdirs from `rm -rf <folder>` into a single OneDrive folder Purge call.
	DefaultDeleteCoalesceDelay = 250 * time.Millisecond

	// DefaultUploadWorkers is the default number of independent persistent file transfer
	// workers, matching Rclone's standard 4-transfer concurrency.
	DefaultUploadWorkers = 4

	// DefaultUploadStallTimeout aborts and reconnects an active upload stream if zero
	// bytes move for this duration (protecting against half-open dead TCP sockets across
	// Wi-Fi roams, NAT drops, or suspend/resume).
	DefaultUploadStallTimeout = 90 * time.Second

	maxSyncRetryBackoff   = 30 * time.Second
	syncWatchdogHeartbeat = 10 * time.Second

	dirtyPageSize       = 128
	dirtyQueueMaxBuffer = 512
)

var (
	errUploadStalled            = errors.New("pinfs: upload stream stalled (no progress)")
	errUploadModifiedLocally    = errors.New("pinfs: file modified locally during upload")
	errWaitingForTombstonePurge = errors.New("pinfs: waiting for older tombstone purge on directory path")
	errWaitingForPendingMove    = errors.New("pinfs: waiting for pending remote move off target path")
)

func (p *Fs) startWorkers() {
	p.workersWG.Add(1)
	go p.runStructureWorker()

	for i := range p.uploadWorkers {
		workerID := i
		p.workersWG.Add(1)
		go p.runFileTransferWorker(workerID)
	}
}

func (p *Fs) isFlushing() bool {
	return p.flushRequests.Load() > 0
}

func (p *Fs) wakeStructureWorker() {
	select {
	case p.structWakeCh <- struct{}{}:
	default:
	}
}

func (p *Fs) nudgeOneFileWorker() {
	select {
	case p.fileWakeCh <- struct{}{}:
	default:
	}
}

func (p *Fs) wakeAllFileWorkers() {
	for range p.uploadWorkers {
		select {
		case p.fileWakeCh <- struct{}{}:
		default:
			return
		}
	}
}

func (p *Fs) broadcastWorkProgress() {
	p.queueMu.Lock()
	p.workDoneCond.Broadcast()
	p.queueMu.Unlock()

	p.uploadMu.Lock()
	p.uploadDoneCond.Broadcast()
	p.uploadMu.Unlock()
}

func (p *Fs) recordSyncError(err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	p.queueMu.Lock()
	if p.lastSyncErr == nil {
		p.lastSyncErr = err
	}
	p.workDoneCond.Broadcast()
	p.queueMu.Unlock()
}

// TriggerSync wakes the structure worker and all idle file transfer workers immediately.
func (p *Fs) TriggerSync() {
	p.dirtyQueueGen.Add(1)
	p.queueMu.Lock()
	if len(p.candidateQueue) == 0 {
		p.dbCursorLower = ""
	}
	p.queueMu.Unlock()

	p.wakeStructureWorker()
	p.wakeAllFileWorkers()
}

func (p *Fs) enqueueCandidate(entry metadb.Entry) {
	if entry.IsDir || IsLocalOnlyPath(entry.Path) || p.IsUploadSuppressed(entry) {
		return
	}
	p.queueMu.Lock()
	if _, busy := p.inFlightFiles[entry.ItemID]; busy {
		// In-flight worker may finish clean before noticing the new mutation;
		// force a re-scan so newly dirtied state is never missed.
		p.dirtyQueueGen.Add(1)
		p.queueMu.Unlock()
		return
	}
	if _, queued := p.candidateSet[entry.ItemID]; queued {
		for i := range p.candidateQueue {
			if p.candidateQueue[i].ItemID == entry.ItemID {
				p.candidateQueue[i] = entry
				break
			}
		}
		p.queueMu.Unlock()
		return
	}
	if len(p.candidateQueue) < dirtyQueueMaxBuffer {
		p.candidateQueue = append(p.candidateQueue, entry)
		p.candidateSet[entry.ItemID] = struct{}{}
	} else {
		p.dirtyQueueGen.Add(1)
	}
	p.queueMu.Unlock()
}

func (p *Fs) scheduleDelayedFileWake(readyAt time.Time) {
	if readyAt.IsZero() || p.isFlushing() {
		p.nudgeOneFileWorker()
		return
	}
	wait := time.Until(readyAt)
	if wait <= 0 {
		p.nudgeOneFileWorker()
		return
	}

	p.schedMu.Lock()
	if p.fileWakeStopped {
		p.schedMu.Unlock()
		return
	}
	if p.fileWakeTimer != nil && !p.fileWakeAt.IsZero() && !readyAt.Before(p.fileWakeAt) {
		p.schedMu.Unlock()
		return
	}
	if p.fileWakeTimer != nil {
		p.fileWakeTimer.Stop()
	}
	p.fileWakeGen++
	gen := p.fileWakeGen
	p.fileWakeAt = readyAt
	p.fileWakeTimer = time.AfterFunc(wait, func() {
		p.schedMu.Lock()
		if p.fileWakeGen != gen || p.fileWakeStopped {
			p.schedMu.Unlock()
			return
		}
		p.fileWakeAt = time.Time{}
		p.fileWakeTimer = nil
		p.schedMu.Unlock()
		p.nudgeOneFileWorker()
	})
	p.schedMu.Unlock()
}

func (p *Fs) scheduleDirtyEntry(entry metadb.Entry, delay time.Duration) {
	var readyAt time.Time
	p.schedMu.Lock()
	delete(p.retryReadyAt, entry.ItemID)
	delete(p.retryAttempts, entry.ItemID)
	if delay <= 0 {
		delete(p.dirtyReadyAt, entry.ItemID)
	} else {
		readyAt = time.Now().Add(delay)
		p.dirtyReadyAt[entry.ItemID] = readyAt
	}
	p.schedMu.Unlock()

	p.enqueueCandidate(entry)
	p.fireTransferUpdate()
	if delay <= 0 || p.isFlushing() || IsLocalOnlyPath(entry.Path) {
		p.nudgeOneFileWorker()
		return
	}
	p.scheduleDelayedFileWake(readyAt)
}

func (p *Fs) scheduleDirty(itemID string, delay time.Duration) {
	var readyAt time.Time
	p.schedMu.Lock()
	delete(p.retryReadyAt, itemID)
	delete(p.retryAttempts, itemID)
	if delay <= 0 {
		delete(p.dirtyReadyAt, itemID)
	} else {
		readyAt = time.Now().Add(delay)
		p.dirtyReadyAt[itemID] = readyAt
	}
	p.schedMu.Unlock()

	p.queueMu.Lock()
	if _, queued := p.candidateSet[itemID]; !queued {
		p.dirtyQueueGen.Add(1)
		if len(p.candidateQueue) == 0 {
			p.dbCursorLower = ""
		}
	}
	p.queueMu.Unlock()

	p.fireTransferUpdate()
	if delay <= 0 || p.isFlushing() {
		p.nudgeOneFileWorker()
		return
	}
	p.scheduleDelayedFileWake(readyAt)
}

func (p *Fs) scheduleImmediateDirty(itemID string) {
	p.scheduleDirty(itemID, 0)
}

func (p *Fs) clearDirtySchedule(itemID string) {
	p.schedMu.Lock()
	delete(p.dirtyReadyAt, itemID)
	delete(p.retryReadyAt, itemID)
	delete(p.retryAttempts, itemID)
	p.schedMu.Unlock()
}

func (p *Fs) clearRetryOnly(itemID string) {
	p.schedMu.Lock()
	delete(p.retryReadyAt, itemID)
	delete(p.retryAttempts, itemID)
	p.schedMu.Unlock()
}

func (p *Fs) clearAllRetryBackoffs() {
	p.schedMu.Lock()
	clear(p.retryReadyAt)
	clear(p.retryAttempts)
	p.schedMu.Unlock()
}

func (p *Fs) recordItemRetry(itemID string, waitOverride time.Duration) time.Duration {
	p.schedMu.Lock()
	wait := waitOverride
	if wait <= 0 {
		n := p.retryAttempts[itemID]
		p.retryAttempts[itemID] = n + 1
		wait = 500 * time.Millisecond
		for range min(n, 6) {
			wait *= 2
		}
		if wait > maxSyncRetryBackoff {
			wait = maxSyncRetryBackoff
		}
	}
	p.retryReadyAt[itemID] = time.Now().Add(wait)
	p.schedMu.Unlock()
	return wait
}

// itemReadyRemaining returns how long until itemID is eligible for transfer.
// When flushNow is true, writeback settle delays (dirtyReadyAt) are bypassed, while
// explicit short retry waits (e.g. waiting 50ms for an in-flight tombstone purge) apply.
func (p *Fs) itemReadyRemainingLocked(itemID string, flushNow bool, now time.Time) time.Duration {
	var target time.Time
	if !flushNow && len(p.dirtyReadyAt) > 0 {
		target = p.dirtyReadyAt[itemID]
	}
	if len(p.retryReadyAt) > 0 {
		if rt := p.retryReadyAt[itemID]; rt.After(target) {
			target = rt
		}
	}
	if target.IsZero() {
		return 0
	}
	rem := target.Sub(now)
	if rem <= 0 {
		return 0
	}
	return rem
}

func (p *Fs) itemReadyRemaining(itemID string, flushNow bool) time.Duration {
	now := time.Now()
	p.schedMu.Lock()
	rem := p.itemReadyRemainingLocked(itemID, flushNow, now)
	p.schedMu.Unlock()
	return rem
}

func (p *Fs) dirtyReadyTime(itemID string) time.Time {
	p.schedMu.Lock()
	t := p.dirtyReadyAt[itemID]
	if rt := p.retryReadyAt[itemID]; rt.After(t) {
		t = rt
	}
	p.schedMu.Unlock()
	return t
}

func (p *Fs) bumpDeleteCoalesce() {
	now := time.Now()
	p.schedMu.Lock()
	alreadyDelayed := p.deleteDelay > 0 && !p.deleteReadyAt.IsZero() && now.Before(p.deleteReadyAt)
	if p.deleteDelay <= 0 {
		p.deleteReadyAt = time.Time{}
	} else {
		p.deleteReadyAt = now.Add(p.deleteDelay)
	}
	p.schedMu.Unlock()
	p.fireTransferUpdate()
	if !alreadyDelayed {
		p.wakeStructureWorker()
	}
}

func (p *Fs) deleteReadyTime() time.Time {
	p.schedMu.Lock()
	t := p.deleteReadyAt
	p.schedMu.Unlock()
	return t
}

func (p *Fs) onlineSessionState() (upstream fs.Fs, online bool, sessionCtx context.Context) {
	upstream, online, sessionCtx, _ = p.onlineSessionStateWithGen()
	return upstream, online, sessionCtx
}

func (p *Fs) onlineSessionStateWithGen() (upstream fs.Fs, online bool, sessionCtx context.Context, sessionGen uint64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.upstream, p.online && p.upstream != nil, p.onlineCtx, p.onlineGen.Load()
}

// CancelUploadsUnder aborts any in-flight OneDrive upload matching itemID or located
// at or beneath relPathPrefix (called immediately on Unlink / Rmdir / Rename / Purge).
func (p *Fs) CancelUploadsUnder(itemID string, relPathPrefix string) {
	canonicalPrefix := strings.ToLower(metadb.NormalizePath(relPathPrefix))
	p.uploadMu.Lock()
	for _, tr := range p.activeUploads {
		trLower := strings.ToLower(tr.path)
		matchID := itemID != "" && tr.itemID == itemID
		matchPath := canonicalPrefix != "" && (trLower == canonicalPrefix || strings.HasPrefix(trLower, canonicalPrefix+"/"))
		if matchID || matchPath {
			tr.abort(cancelReasonDeletedOrMoved)
		}
	}
	p.uploadMu.Unlock()
}

// CancelUploadForLocalWrite aborts an active upload for itemID so a concurrent
// local overwrite/O_TRUNC cannot stream a torn or truncated prefix to OneDrive.
func (p *Fs) CancelUploadForLocalWrite(itemID string) {
	if itemID == "" {
		return
	}
	resolved := p.ResolveItemID(itemID)
	p.uploadMu.Lock()
	if tr, ok := p.activeUploads[itemID]; ok {
		tr.abort(cancelReasonLocalWrite)
	}
	if resolved != itemID {
		if tr, ok := p.activeUploads[resolved]; ok {
			tr.abort(cancelReasonLocalWrite)
		}
	}
	p.uploadMu.Unlock()
}

const (
	selfUploadHashTTL   = 10 * time.Minute
	maxSelfUploadHashes = 16
)

func (p *Fs) recordSelfUploadHash(itemID, relPath, qxh string) {
	if qxh == "" {
		return
	}
	now := time.Now()
	cutoff := now.Add(-selfUploadHashTTL)
	addKey := func(k string) {
		if k == "" {
			return
		}
		m := p.recentSelfUploads[k]
		if m == nil {
			m = make(map[string]time.Time)
			p.recentSelfUploads[k] = m
		}
		for h, ts := range m {
			if ts.Before(cutoff) {
				delete(m, h)
			}
		}
		m[qxh] = now
		for len(m) > maxSelfUploadHashes {
			var oldestH string
			var oldestTS time.Time
			for h, ts := range m {
				if oldestH == "" || ts.Before(oldestTS) {
					oldestH = h
					oldestTS = ts
				}
			}
			delete(m, oldestH)
		}
	}

	p.uploadMu.Lock()
	if p.recentSelfUploads == nil {
		p.recentSelfUploads = make(map[string]map[string]time.Time)
	}
	addKey(itemID)
	if relPath != "" {
		addKey("p:" + strings.ToLower(metadb.NormalizePath(relPath)))
	}
	p.uploadMu.Unlock()
}

// IsRecentSelfUploadHash reports whether qxh matches content recently uploaded
// by this daemon for itemID or relPath so rapid sequential overwrites do not
// trigger false self-conflicts against delayed /delta echoes or pre-upload checks.
func (p *Fs) IsRecentSelfUploadHash(itemID, relPath, qxh string) bool {
	if qxh == "" {
		return false
	}
	cutoff := time.Now().Add(-selfUploadHashTTL)
	p.uploadMu.RLock()
	defer p.uploadMu.RUnlock()
	if itemID != "" {
		if ts, ok := p.recentSelfUploads[itemID][qxh]; ok && !ts.Before(cutoff) {
			return true
		}
	}
	if relPath != "" {
		pk := "p:" + strings.ToLower(metadb.NormalizePath(relPath))
		if ts, ok := p.recentSelfUploads[pk][qxh]; ok && !ts.Before(cutoff) {
			return true
		}
	}
	return false
}

// WaitForUploadExit waits until any currently active upload for itemID finishes
// (typically called right after CancelUploadsUnder before conflict forking).
func (p *Fs) WaitForUploadExit(ctx context.Context, itemID string) {
	if itemID == "" {
		return
	}
	p.uploadMu.Lock()
	for {
		if _, active := p.activeUploads[itemID]; !active || ctx.Err() != nil {
			p.uploadMu.Unlock()
			return
		}
		done := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				p.uploadMu.Lock()
				p.uploadDoneCond.Broadcast()
				p.uploadMu.Unlock()
			case <-done:
			}
		}()
		p.uploadDoneCond.Wait()
		close(done)
	}
}

func (p *Fs) cancelAllUploads(reason uploadCancelReason) {
	p.uploadMu.Lock()
	for _, tr := range p.activeUploads {
		tr.abort(reason)
	}
	p.uploadMu.Unlock()
}

func (p *Fs) activeUploadCount() int {
	p.uploadMu.RLock()
	n := len(p.activeUploads)
	p.uploadMu.RUnlock()
	return n
}

// PendingMutations returns the count of queued dirty entries and pending tombstones
// not currently in an active upload stream.
func (p *Fs) PendingMutations(ctx context.Context) int {
	_, queued := p.TransferQueueSnapshot(ctx)
	return queued
}

// PendingMkdirs returns the number of unsynced newly created directories.
func (p *Fs) PendingMkdirs() int {
	dirs, err := p.store.ListDirtyDirectories(p.baseCtx)
	if err != nil {
		return 0
	}
	n := 0
	for _, d := range dirs {
		if !IsLocalOnlyPath(d.Path) && !p.IsUploadSuppressed(d) {
			n++
		}
	}
	return n
}

// FlushPendingMkdirs flushes all pending directory creations and mutations when online.
func (p *Fs) FlushPendingMkdirs(ctx context.Context) error {
	return p.FlushPendingMutations(ctx)
}

// FlushPendingMutations immediately drains all pending tombstones, directory creations/moves,
// and closed dirty file uploads across the persistent parallel worker pool while online.
func (p *Fs) FlushPendingMutations(ctx context.Context) error {
	if !p.IsOnline() {
		return nil
	}

	p.flushRequests.Add(1)
	defer p.flushRequests.Add(-1)

	if err := p.flushPendingPermDirs(ctx); err != nil {
		return err
	}

	p.dirtyQueueGen.Add(1)
	p.queueMu.Lock()
	p.lastSyncErr = nil
	p.dbCursorLower = ""
	p.queueMu.Unlock()

	p.clearAllRetryBackoffs()
	p.wakeStructureWorker()
	p.wakeAllFileWorkers()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.baseCtx.Err(); err != nil {
			return err
		}
		if !p.IsOnline() {
			return nil
		}

		p.queueMu.Lock()
		syncErr := p.lastSyncErr
		busy := p.structureBusy || len(p.inFlightFiles) > 0
		p.queueMu.Unlock()

		if syncErr != nil {
			return syncErr
		}

		if !busy {
			if p.hasPendingPermDirs() {
				if err := p.flushPendingPermDirs(ctx); err != nil {
					return err
				}
				p.wakeAllFileWorkers()
				p.wakeStructureWorker()
				continue
			}
			hasMore, err := p.hasFlushablePendingWork(ctx)
			if err != nil {
				return err
			}
			if !hasMore {
				p.queueMu.Lock()
				stillIdle := !p.structureBusy && len(p.inFlightFiles) == 0 && p.lastSyncErr == nil
				finalErr := p.lastSyncErr
				p.queueMu.Unlock()
				if finalErr != nil {
					return finalErr
				}
				if stillIdle {
					_, _ = p.cache.EnforceQuota(ctx)
					return nil
				}
			}
			p.dirtyQueueGen.Add(1)
			p.wakeStructureWorker()
			p.wakeAllFileWorkers()
			select {
			case <-time.After(5 * time.Millisecond):
			case <-ctx.Done():
				return ctx.Err()
			case <-p.baseCtx.Done():
				return p.baseCtx.Err()
			}
			continue
		}

		waitCh := make(chan struct{})
		go func() {
			p.queueMu.Lock()
			if (p.structureBusy || len(p.inFlightFiles) > 0) && p.lastSyncErr == nil && ctx.Err() == nil {
				p.workDoneCond.Wait()
			}
			p.queueMu.Unlock()
			close(waitCh)
		}()

		safetyTimer := time.NewTimer(40 * time.Millisecond)
		select {
		case <-waitCh:
			safetyTimer.Stop()
		case <-safetyTimer.C:
			p.broadcastWorkProgress()
			<-waitCh
		case <-ctx.Done():
			safetyTimer.Stop()
			p.broadcastWorkProgress()
			<-waitCh
			return ctx.Err()
		case <-p.baseCtx.Done():
			safetyTimer.Stop()
			p.broadcastWorkProgress()
			<-waitCh
			return p.baseCtx.Err()
		}
	}
}

func (p *Fs) hasFlushablePendingWork(ctx context.Context) (bool, error) {
	if p.hasPendingPermDirs() {
		return true, nil
	}
	tombs, err := p.store.ListTombstones(ctx)
	if err != nil {
		return false, err
	}
	if len(tombs) > 0 {
		return true, nil
	}
	dirs, err := p.store.ListDirtyDirectories(ctx)
	if err != nil {
		return false, err
	}
	for _, d := range dirs {
		if !IsLocalOnlyPath(d.Path) && !p.IsUploadSuppressed(d) {
			return true, nil
		}
	}

	cursor := ""
	for {
		files, err := p.store.ListDirtyFilesPage(ctx, cursor, dirtyPageSize)
		if err != nil {
			return false, err
		}
		for _, f := range files {
			if IsLocalOnlyPath(f.Path) || p.IsUploadSuppressed(f) {
				continue
			}
			if p.cache.HasOpenWriters(ctx, f.ItemID) {
				continue
			}
			return true, nil
		}
		if len(files) < dirtyPageSize {
			return false, nil
		}
		cursor = files[len(files)-1].Path
	}
}

// FlushMkdirsForPath immediately syncs relPath (if it is a dirty directory) and all
// of its dirty ancestor directories on OneDrive without waiting behind unrelated paths.
func (p *Fs) FlushMkdirsForPath(ctx context.Context, relPath string) error {
	upstream, online, _ := p.state()
	if !online || upstream == nil {
		return nil
	}
	canonical := metadb.NormalizePath(relPath)
	if canonical == "" || IsLocalOnlyPath(canonical) || p.IsBlockedRootPath(ctx, canonical, true) || p.IsIgnoredPath(canonical, true) {
		return nil
	}
	if err := p.ensureRemoteAncestorsSynced(ctx, upstream, canonical); err != nil {
		return err
	}
	if entry, err := p.store.GetByPath(ctx, canonical); err == nil && entry.IsDir && entry.IsDirty() {
		return p.syncDirtyDir(ctx, upstream, *entry)
	}
	return nil
}

// -----------------------------------------------------------------------------
// Dedicated Structure Worker (Tombstone Purges + Directory Creations/Moves)
// -----------------------------------------------------------------------------

func (p *Fs) runStructureWorker() {
	defer p.workersWG.Done()

	var timer *time.Timer
	stopTimer := func() {
		if timer != nil {
			timer.Stop()
			timer = nil
		}
	}
	defer stopTimer()

	var retryBackoff time.Duration

	for {
		var timerCh <-chan time.Time
		if timer != nil {
			timerCh = timer.C
		}

		select {
		case <-p.baseCtx.Done():
			return
		case <-p.structWakeCh:
		case <-timerCh:
		}
		stopTimer()

		if p.baseCtx.Err() != nil {
			return
		}
		if !p.IsOnline() {
			retryBackoff = 0
			continue
		}

		nextWait, err := p.drainStructureQueue(p.baseCtx)
		if err != nil && p.baseCtx.Err() == nil {
			if retryBackoff <= 0 {
				retryBackoff = 500 * time.Millisecond
			} else {
				retryBackoff = min(retryBackoff*2, maxSyncRetryBackoff)
			}
			nextWait = minPositiveDuration(nextWait, retryBackoff)
		} else {
			retryBackoff = 0
		}

		if nextWait > 0 && p.baseCtx.Err() == nil {
			timer = time.NewTimer(nextWait)
		}
	}
}

func (p *Fs) setStructureBusy(busy bool) {
	p.queueMu.Lock()
	p.structureBusy = busy
	if !busy {
		p.workDoneCond.Broadcast()
	}
	p.queueMu.Unlock()
}

func (p *Fs) drainStructureQueue(ctx context.Context) (time.Duration, error) {
	upstream, online, sessionCtx := p.onlineSessionState()
	if !online || upstream == nil || sessionCtx == nil || sessionCtx.Err() != nil {
		return 0, nil
	}
	flushNow := p.isFlushing()
	if !flushNow && p.isWritebackHeld() {
		return syncWatchdogHeartbeat, nil
	}
	if !flushNow {
		if rem := p.downloadYieldRemaining(); rem > 0 {
			return rem, nil
		}
	}

	p.setStructureBusy(true)
	defer p.setStructureBusy(false)

	var (
		nextWake       time.Duration
		firstErr       error
		purgedAnyTomb  bool
		movedAnyDir    bool
		deferredByTomb bool
	)
	recordErr := func(err error) {
		if err != nil && firstErr == nil && !errors.Is(err, context.Canceled) {
			firstErr = err
			p.recordSyncError(err)
		}
	}

	// 1. Coalesced hierarchical tombstones (Purge / Remove).
	canRunTombs := true
	if !flushNow {
		if rem := time.Until(p.deleteReadyTime()); rem > 0 {
			nextWake = minPositiveDuration(nextWake, rem)
			canRunTombs = false
		}
	}
	if canRunTombs {
		tombs, err := p.store.ListTombstones(ctx)
		if err != nil {
			return 0, err
		}
		if len(tombs) > 0 {
			var purgedPrefixSet map[string]struct{}
			for _, t := range tombs {
				if err := sessionCtx.Err(); err != nil {
					return 0, nil
				}
				tLower := strings.ToLower(t.RemotePath)
				if hasPurgedDirPrefix(tLower, purgedPrefixSet) {
					_ = p.store.DeleteTombstone(ctx, t.ItemID)
					purgedAnyTomb = true
					continue
				}
				if ancTomb, aErr := p.store.HasTombstoneAncestor(ctx, t.RemotePath, t.ParentID); aErr == nil && ancTomb {
					_ = p.store.DeleteTombstone(ctx, t.ItemID)
					purgedAnyTomb = true
					continue
				}

				// Defer remote purge/delete while any outbound move still references
				// a remote source at or beneath t.RemotePath (prevents losing uncached files).
				if movers, mErr := p.store.ListPendingMovesUnder(ctx, t.RemotePath, t.IsDir); mErr == nil && len(movers) > 0 {
					hasActiveMover := false
					for _, m := range movers {
						if !IsLocalOnlyPath(m.Path) && !p.IsUploadSuppressed(m) {
							hasActiveMover = true
							break
						}
					}
					if hasActiveMover {
						deferredByTomb = true
						p.wakeAllFileWorkers()
						continue
					}
				}

				if t.IsDir {
					if pErr := p.purgeRemoteDir(sessionCtx, upstream, t.RemotePath); pErr != nil {
						if sessionCtx.Err() != nil {
							return 0, nil
						}
						p.logger.Warn("remote directory purge failed", "err", pErr)
						p.logger.Debug("remote directory purge failed detail", "path", t.RemotePath, "err", pErr)
						recordErr(pErr)
						continue
					}
					if purgedPrefixSet == nil {
						purgedPrefixSet = make(map[string]struct{})
					}
					purgedPrefixSet[tLower] = struct{}{}
					_ = p.store.DeleteTombstone(ctx, t.ItemID)
					purgedAnyTomb = true
					p.fireTransferUpdate()
				} else {
					if dErr := p.deleteRemoteFile(sessionCtx, upstream, t.RemotePath); dErr != nil {
						if sessionCtx.Err() != nil {
							return 0, nil
						}
						p.logger.Warn("remote file delete failed", "err", dErr)
						p.logger.Debug("remote file delete failed detail", "path", t.RemotePath, "err", dErr)
						recordErr(dErr)
						continue
					}
					_ = p.store.DeleteTombstone(ctx, t.ItemID)
					purgedAnyTomb = true
					p.fireTransferUpdate()
				}
			}
		}
	}

	if purgedAnyTomb {
		// Unblock any recreated directories/files that were waiting on an older tombstone purge!
		p.clearAllRetryBackoffs()
		p.wakeAllFileWorkers()
	}

	// 2. Dirty directories (Mkdir & DirMove) in parent-before-child order.
	dirs, err := p.store.ListDirtyDirectories(ctx)
	if err != nil {
		return nextWake, err
	}
	for _, entry := range dirs {
		if err := sessionCtx.Err(); err != nil {
			return 0, nil
		}
		if IsLocalOnlyPath(entry.Path) {
			_, _ = p.store.MarkEntrySyncedClean(ctx, entry.ItemID, entry.Generation, "", time.Time{}, -1, "")
			continue
		}
		if p.IsUploadSuppressed(entry) {
			// Root-owned directories remain local-only (dirty state preserved in case ownership changes later).
			continue
		}
		barrier := p.evalTombstoneBarrier(ctx, entry)
		if barrier == metadb.TombstoneAbortedByNewerDelete {
			continue
		}
		if barrier == metadb.TombstoneWaitForOlderPurge {
			deferredByTomb = true
			continue
		}
		if dErr := p.syncDirtyDir(sessionCtx, upstream, entry); dErr != nil {
			if sessionCtx.Err() != nil {
				return 0, nil
			}
			if errors.Is(dErr, errWaitingForTombstonePurge) || errors.Is(dErr, errWaitingForPendingMove) {
				deferredByTomb = true
				continue
			}
			recordErr(dErr)
			continue
		}
		if entry.OrigPath != "" && !strings.EqualFold(entry.OrigPath, entry.Path) {
			movedAnyDir = true
		}
	}

	if purgedAnyTomb || movedAnyDir {
		p.flushDownloadDirCache()
	}
	if deferredByTomb {
		if movedAnyDir {
			nextWake = minPositiveDuration(nextWake, 10*time.Millisecond)
		} else {
			nextWake = minPositiveDuration(nextWake, 50*time.Millisecond)
		}
	}
	p.fireTransferUpdate()
	return nextWake, firstErr
}

// -----------------------------------------------------------------------------
// Independent Persistent File Transfer Workers (N = 4 by default)
// -----------------------------------------------------------------------------

func (p *Fs) runFileTransferWorker(workerID int) {
	defer p.workersWG.Done()

	var timer *time.Timer
	stopTimer := func() {
		if timer != nil {
			timer.Stop()
			timer = nil
		}
	}
	defer stopTimer()

	for {
		if p.baseCtx.Err() != nil {
			return
		}

		// Continuously self-pull and execute ready file tasks without waiting on sibling workers!
		if p.IsOnline() {
			claimed, nextWait := p.claimNextFileTask()
			if claimed != nil {
				stopTimer()
				p.processClaimedFile(workerID, *claimed)
				continue
			}
			stopTimer()
			if nextWait > 0 && p.baseCtx.Err() == nil {
				timer = time.NewTimer(nextWait)
			}
		} else {
			stopTimer()
		}

		var timerCh <-chan time.Time
		if timer != nil {
			timerCh = timer.C
		}

		select {
		case <-p.baseCtx.Done():
			return
		case <-p.fileWakeCh:
		case <-timerCh:
		}
		stopTimer()
	}
}

func (p *Fs) claimNextFileTask() (*metadb.Entry, time.Duration) {
	upstream, online, sessionCtx := p.onlineSessionState()
	if !online || upstream == nil || sessionCtx == nil || sessionCtx.Err() != nil {
		return nil, 0
	}
	flushNow := p.isFlushing()
	if !flushNow && p.isWritebackHeld() {
		return nil, syncWatchdogHeartbeat
	}
	if !flushNow {
		if rem := p.downloadYieldRemaining(); rem > 0 {
			return nil, rem
		}
	}

	p.queueMu.Lock()
	p.fileTaskScans.Add(1)
	var (
		nextWake          time.Duration
		claimed           *metadb.Entry
		hasMoreCandidates bool
	)

	anyWriters := p.cache.HasAnyOpenWriters()
	orig := p.candidateQueue
	origLen := len(orig)
	kept := orig[:0]
	saveKept := func() {
		if len(kept) < origLen {
			clear(orig[len(kept):origLen])
		}
		p.candidateQueue = kept
	}

	now := time.Now()
	schedLocked := false
	lockSched := func() {
		if !schedLocked {
			p.schedMu.Lock()
			schedLocked = true
		}
	}
	unlockSched := func() {
		if schedLocked {
			p.schedMu.Unlock()
			schedLocked = false
		}
	}

	// 1. Fast O(1) scan of already-prefetched candidates in RAM (zero SQLite queries).
	// Batch schedMu across settling items and only run IsBlockedRootEntry / cache checks
	// once an item is actually ready to claim (strictly releasing schedMu first).
	for i := range origLen {
		cand := orig[i]
		if len(p.inFlightFiles) > 0 {
			if _, busy := p.inFlightFiles[cand.ItemID]; busy {
				delete(p.candidateSet, cand.ItemID)
				continue
			}
		}
		if IsLocalOnlyPath(cand.Path) {
			unlockSched()
			if p.IsUploadSuppressed(cand) {
				delete(p.candidateSet, cand.ItemID)
				continue
			}
			if claimed == nil {
				cp := cand
				claimed = &cp
				delete(p.candidateSet, cand.ItemID)
				p.inFlightFiles[cand.ItemID] = struct{}{}
				kept = append(kept, orig[i+1:origLen]...)
				break
			}
			kept = append(kept, cand)
			continue
		}
		lockSched()
		if rem := p.itemReadyRemainingLocked(cand.ItemID, flushNow, now); rem > 0 {
			nextWake = minPositiveDuration(nextWake, rem)
			kept = append(kept, cand)
			continue
		}
		// Release leaf schedMu before acquiring leaf permMu or cache locks.
		unlockSched()
		if p.IsUploadSuppressed(cand) {
			delete(p.candidateSet, cand.ItemID)
			continue
		}
		if anyWriters && p.cache.HasOpenWriters(p.baseCtx, cand.ItemID) {
			nextWake = minPositiveDuration(nextWake, 500*time.Millisecond)
			kept = append(kept, cand)
			continue
		}

		cp := cand
		claimed = &cp
		delete(p.candidateSet, cand.ItemID)
		p.inFlightFiles[cand.ItemID] = struct{}{}
		kept = append(kept, orig[i+1:origLen]...)
		break
	}
	unlockSched()

	if claimed != nil {
		saveKept()
		hasMoreCandidates = len(p.candidateQueue) > 0
		p.queueMu.Unlock()
		if hasMoreCandidates {
			p.nudgeOneFileWorker()
		}
		return claimed, 0
	}

	// 2. Skip SQLite scan entirely if no new dirty items arrived since the last full pass.
	scanGen := p.dirtyQueueGen.Load()
	if p.dbFullyScannedGen == scanGen {
		saveKept()
		p.queueMu.Unlock()
		return nil, nextWake
	}

	// 3. Refill in bounded pages of 128 from idx_entries_dirty_order (at most one full cycle).
	startCursor := p.dbCursorLower
	wrapped := startCursor == ""
	overflowed := false

	for p.baseCtx.Err() == nil {
		page, err := p.store.ListDirtyFilesPage(p.baseCtx, p.dbCursorLower, dirtyPageSize)
		if err != nil {
			saveKept()
			p.queueMu.Unlock()
			return nil, 500 * time.Millisecond
		}

		lastLower := ""
		if len(page) > 0 {
			lastLower = page[len(page)-1].Path
		}
		if len(page) < dirtyPageSize {
			p.dbCursorLower = ""
		} else {
			p.dbCursorLower = lastLower
		}

		for _, entry := range page {
			if _, busy := p.inFlightFiles[entry.ItemID]; busy {
				continue
			}
			if _, queued := p.candidateSet[entry.ItemID]; queued {
				continue
			}
			if p.IsUploadSuppressed(entry) {
				continue
			}

			if claimed == nil {
				if IsLocalOnlyPath(entry.Path) {
					cp := entry
					claimed = &cp
					p.inFlightFiles[entry.ItemID] = struct{}{}
					continue
				}
				if rem := p.itemReadyRemaining(entry.ItemID, flushNow); rem > 0 {
					nextWake = minPositiveDuration(nextWake, rem)
					if len(kept) < dirtyQueueMaxBuffer {
						kept = append(kept, entry)
						p.candidateSet[entry.ItemID] = struct{}{}
					} else {
						overflowed = true
					}
					continue
				}
				if anyWriters && p.cache.HasOpenWriters(p.baseCtx, entry.ItemID) {
					nextWake = minPositiveDuration(nextWake, 500*time.Millisecond)
					if len(kept) < dirtyQueueMaxBuffer {
						kept = append(kept, entry)
						p.candidateSet[entry.ItemID] = struct{}{}
					} else {
						overflowed = true
					}
					continue
				}

				cp := entry
				claimed = &cp
				p.inFlightFiles[entry.ItemID] = struct{}{}
				continue
			}

			// Buffer remaining page entries in RAM so sibling workers pop in nanoseconds!
			if len(kept) < dirtyQueueMaxBuffer {
				kept = append(kept, entry)
				p.candidateSet[entry.ItemID] = struct{}{}
			} else {
				overflowed = true
			}
		}

		if claimed != nil {
			saveKept()
			hasMoreCandidates = len(p.candidateQueue) > 0
			p.queueMu.Unlock()
			if hasMoreCandidates {
				p.nudgeOneFileWorker()
			}
			return claimed, 0
		}

		if len(page) < dirtyPageSize {
			p.dbCursorLower = ""
			if wrapped {
				if !overflowed {
					p.dbFullyScannedGen = scanGen
				}
				break
			}
			wrapped = true
			continue
		}
		if wrapped && startCursor != "" && lastLower >= startCursor {
			if !overflowed {
				p.dbFullyScannedGen = scanGen
			}
			break
		}
	}

	saveKept()
	p.queueMu.Unlock()
	return nil, nextWake
}

func (p *Fs) releaseInFlightFile(itemID string, requeue *metadb.Entry) {
	p.queueMu.Lock()
	delete(p.inFlightFiles, itemID)
	if requeue != nil {
		if _, dup := p.candidateSet[requeue.ItemID]; !dup {
			if len(p.candidateQueue) < dirtyQueueMaxBuffer {
				p.candidateQueue = append(p.candidateQueue, *requeue)
				p.candidateSet[requeue.ItemID] = struct{}{}
			} else {
				p.dirtyQueueGen.Add(1)
			}
		}
	}
	p.workDoneCond.Broadcast()
	p.queueMu.Unlock()
}

func (p *Fs) processClaimedFile(workerID int, claimed metadb.Entry) {
	var requeue *metadb.Entry
	defer func() { p.releaseInFlightFile(claimed.ItemID, requeue) }()

	storeCtx := p.baseCtx
	upstream, online, sessionCtx, sessionGen := p.onlineSessionStateWithGen()
	if !online || upstream == nil || sessionCtx == nil || sessionCtx.Err() != nil {
		requeue = &claimed
		return
	}

	fresh, err := p.store.GetByID(storeCtx, claimed.ItemID)
	if errors.Is(err, metadb.ErrNotFound) || fresh == nil || fresh.IsDir {
		p.clearDirtySchedule(claimed.ItemID)
		return
	}
	if err != nil {
		p.recordItemRetry(claimed.ItemID, 0)
		p.recordSyncError(err)
		requeue = &claimed
		return
	}
	if IsLocalOnlyPath(fresh.Path) {
		_, _ = p.store.MarkEntrySyncedClean(storeCtx, fresh.ItemID, fresh.Generation, "", time.Time{}, -1, "")
		p.clearDirtySchedule(fresh.ItemID)
		return
	}
	if !fresh.IsDirty() {
		p.clearDirtySchedule(fresh.ItemID)
		return
	}
	if p.IsUploadSuppressed(*fresh) {
		p.clearDirtySchedule(fresh.ItemID)
		return
	}

	flushNow := p.isFlushing()
	if !flushNow {
		if p.isWritebackHeld() {
			requeue = fresh
			return
		}
		if rem := p.itemReadyRemaining(fresh.ItemID, false); rem > 0 {
			requeue = fresh
			return
		}
	}
	if p.cache.HasOpenWriters(storeCtx, fresh.ItemID) {
		requeue = fresh
		return
	}

	switch p.evalTombstoneBarrierWithFresh(storeCtx, fresh) {
	case metadb.TombstoneAbortedByNewerDelete:
		p.clearDirtySchedule(fresh.ItemID)
		p.fireTransferUpdate()
		return
	case metadb.TombstoneWaitForOlderPurge:
		// Wait briefly for runStructureWorker to purge the older deleted generation at this path.
		p.recordItemRetry(fresh.ItemID, 50*time.Millisecond)
		p.wakeStructureWorker()
		requeue = fresh
		return
	}

	if err := p.ensureRemoteAncestorsSynced(sessionCtx, upstream, fresh.Path); err != nil {
		if errors.Is(err, errWaitingForTombstonePurge) || errors.Is(err, errWaitingForPendingMove) {
			p.recordItemRetry(fresh.ItemID, 50*time.Millisecond)
			p.wakeStructureWorker()
			requeue = fresh
			return
		}
		if sessionCtx.Err() == nil && p.IsOnline() {
			p.recordItemRetry(fresh.ItemID, 0)
			p.recordSyncError(err)
		}
		requeue = fresh
		return
	}

	// Wait until no other pending remote move still occupies our target path
	// (prevents PUT /root:/a.txt from overwriting a moved-out file's remote ItemID).
	if blocked, bErr := p.ensureTargetPathClearOfPendingMoves(sessionCtx, upstream, fresh); bErr != nil {
		if sessionCtx.Err() == nil && p.IsOnline() {
			p.recordItemRetry(fresh.ItemID, 0)
			p.recordSyncError(bErr)
		}
		requeue = fresh
		return
	} else if blocked {
		p.recordItemRetry(fresh.ItemID, 50*time.Millisecond)
		p.wakeStructureWorker()
		p.wakeAllFileWorkers()
		requeue = fresh
		return
	}

	// 1. Metadata-only file mutations (server-side Move and/or SetModTime).
	if fresh.SyncState == metadb.SyncDirtyMeta {
		promoted, mErr := p.syncDirtyMetaFile(sessionCtx, upstream, *fresh)
		if mErr != nil {
			if sessionCtx.Err() == nil && p.IsOnline() {
				p.recordItemRetry(fresh.ItemID, 0)
				p.recordSyncError(mErr)
			}
			requeue = fresh
			return
		}
		if !promoted {
			p.clearDirtySchedule(fresh.ItemID)
			p.fireTransferUpdate()
			return
		}
		// Remote source vanished while local blob exists -> promoted to SyncDirtyNew upload below!
		if reloaded, rErr := p.store.GetByID(storeCtx, fresh.ItemID); rErr == nil && reloaded != nil {
			fresh = reloaded
		}
	}

	// 2. Verify/compute local blob QuickXorHash (O(1) zero-read if already verified at current writeEpoch!).
	blobRec, startWriteEpoch, err := p.cache.EnsureFreshBlobHash(storeCtx, fresh.ItemID)
	if err != nil {
		p.recordItemRetry(fresh.ItemID, 0)
		p.recordSyncError(err)
		requeue = fresh
		return
	}
	if p.cache.HasOpenWriters(storeCtx, fresh.ItemID) {
		requeue = fresh
		return
	}

	// 3. Skip redundant network upload when rewritten bytes match confirmed RemoteHash.
	if fresh.SyncState == metadb.SyncDirtyContent && fresh.RemoteHash != "" &&
		blobRec.QuickXorHash == fresh.RemoteHash && blobRec.DiskSize == fresh.RemoteSize {

		if p.cache.WasModifiedSince(blobRec.BlobKey, startWriteEpoch) {
			p.scheduleDirtyEntry(*fresh, p.getWriteBack())
			requeue = fresh
			return
		}
		p.logger.Debug("skipping upload: QuickXorHash unchanged", "path", fresh.Path, "hash", blobRec.QuickXorHash)
		if fresh.OrigPath != "" && fresh.OrigPath != fresh.Path {
			metaCopy := *fresh
			metaCopy.QuickXorHash = blobRec.QuickXorHash
			metaCopy.Size = blobRec.DiskSize
			promoted, mErr := p.syncDirtyMetaFile(sessionCtx, upstream, metaCopy)
			if mErr != nil {
				if sessionCtx.Err() == nil && p.IsOnline() {
					p.recordItemRetry(fresh.ItemID, 0)
					p.recordSyncError(mErr)
				}
				requeue = fresh
				return
			}
			if !promoted {
				p.clearDirtySchedule(fresh.ItemID)
				p.fireTransferUpdate()
				return
			}
			if reloaded, rErr := p.store.GetByID(storeCtx, fresh.ItemID); rErr == nil && reloaded != nil {
				fresh = reloaded
			}
		} else {
			if ro, nErr := upstream.NewObject(sessionCtx, fresh.EffectiveRemotePath()); nErr == nil && ro != nil {
				if !ro.ModTime(sessionCtx).Truncate(time.Second).Equal(fresh.ModTime.Truncate(time.Second)) {
					_ = ro.SetModTime(sessionCtx, fresh.ModTime)
				}
			}
			if p.cache.WasModifiedSince(blobRec.BlobKey, startWriteEpoch) {
				p.scheduleDirtyEntry(*fresh, p.getWriteBack())
				requeue = fresh
				return
			}
			updated, uErr := p.store.MarkEntrySyncedClean(storeCtx, fresh.ItemID, fresh.Generation, metadb.SyncDirtyContent, fresh.ModTime, blobRec.DiskSize, blobRec.QuickXorHash)
			if uErr != nil {
				p.recordItemRetry(fresh.ItemID, 0)
				p.recordSyncError(uErr)
				requeue = fresh
				return
			}
			if updated {
				p.clearDirtySchedule(fresh.ItemID)
			} else {
				requeue = fresh
			}
			p.scheduleQuotaCheck()
			p.fireTransferUpdate()
			return
		}
	}

	// 4. Register active upload stream for this worker and execute streaming Put.
	tracker, uploadCtx, ok := p.registerActiveUpload(sessionCtx, sessionGen, *fresh, blobRec.DiskSize)
	if !ok {
		requeue = fresh
		return
	}

	watchdogDone := make(chan struct{})
	if p.uploadStallTimeout > 0 {
		go p.watchUploadStall(workerID, tracker, uploadCtx, watchdogDone)
	}

	upErr := p.streamFileToUpstream(workerID, uploadCtx, upstream, *fresh, *blobRec, startWriteEpoch, tracker)

	close(watchdogDone)
	tracker.cancel()

	reason := uploadCancelReason(tracker.cancelReason.Load())

	p.uploadMu.Lock()
	if p.activeUploads[fresh.ItemID] == tracker {
		delete(p.activeUploads, fresh.ItemID)
	}
	p.uploadDoneCond.Broadcast()
	p.uploadMu.Unlock()

	switch {
	case upErr == nil:
		p.clearDirtySchedule(fresh.ItemID)
		p.scheduleQuotaCheck()
	case reason == cancelReasonDeletedOrMoved:
		p.clearDirtySchedule(fresh.ItemID)
	case reason == cancelReasonLocalWrite || errors.Is(upErr, errUploadModifiedLocally):
		p.clearRetryOnly(fresh.ItemID)
		p.scheduleDirtyEntry(*fresh, p.getWriteBack())
	case reason == cancelReasonOffline:
		p.clearRetryOnly(fresh.ItemID)
		requeue = fresh
	case reason == cancelReasonStalled:
		if p.notifyUploadStall(tracker.sessionGen) {
			p.logger.Warn("upload stalled with zero progress; reconnecting", "worker", workerID, "size_bytes", tracker.totalBytes.Load())
			p.logger.Debug("upload stalled detail", "worker", workerID, "path", tracker.path)
		} else {
			p.logger.Debug("late stalled upload exited after reconnect", "worker", workerID, "path", tracker.path)
		}
		if p.onlineGen.Load() != tracker.sessionGen {
			p.clearRetryOnly(fresh.ItemID)
		} else {
			p.recordItemRetry(fresh.ItemID, 0)
		}
		requeue = fresh
	default:
		if !p.IsOnline() {
			p.clearRetryOnly(fresh.ItemID)
		} else {
			p.recordItemRetry(fresh.ItemID, 0)
			p.recordSyncError(upErr)
		}
		requeue = fresh
	}

	p.fireTransferUpdate()
}

// notifyUploadStall fires onUploadStall at most once for sessionGen and ignores
// late unwinds from uploads that started on an already-replaced online session.
func (p *Fs) notifyUploadStall(sessionGen uint64) bool {
	if sessionGen == 0 || p.onlineGen.Load() != sessionGen {
		return false
	}
	for {
		cur := p.lastStallReconnectGen.Load()
		if cur >= sessionGen {
			return false
		}
		if p.lastStallReconnectGen.CompareAndSwap(cur, sessionGen) {
			break
		}
	}
	p.mu.RLock()
	cb := p.onUploadStall
	p.mu.RUnlock()
	if cb != nil && p.baseCtx.Err() == nil {
		p.workersWG.Add(1)
		go func() {
			defer p.workersWG.Done()
			cb()
		}()
	}
	return true
}

func (p *Fs) registerActiveUpload(sessionCtx context.Context, sessionGen uint64, entry metadb.Entry, diskSize int64) (*uploadTracker, context.Context, bool) {
	p.uploadMu.Lock()
	defer p.uploadMu.Unlock()

	if sessionCtx.Err() != nil {
		return nil, nil, false
	}
	uploadCtx, cancel := context.WithCancel(sessionCtx)
	tr := &uploadTracker{
		itemID:     entry.ItemID,
		path:       entry.Path,
		sessionGen: sessionGen,
		startedAt:  time.Now(),
		cancel:     cancel,
	}
	tr.totalBytes.Store(diskSize)
	p.activeUploads[entry.ItemID] = tr
	return tr, uploadCtx, true
}

func (p *Fs) streamFileToUpstream(
	workerID int,
	uploadCtx context.Context,
	upstream fs.Fs,
	fresh metadb.Entry,
	blobRec metadb.BlobRecord,
	startWriteEpoch uint64,
	tracker *uploadTracker,
) error {
	storeCtx := p.baseCtx

	// Re-check tombstone barrier AFTER registering in activeUploads so no concurrent
	// Unlink/Rmdir/Purge can slip between pre-check and CancelUploadsUnder.
	switch p.evalTombstoneBarrier(storeCtx, fresh) {
	case metadb.TombstoneAbortedByNewerDelete:
		tracker.abort(cancelReasonDeletedOrMoved)
		return nil
	case metadb.TombstoneWaitForOlderPurge:
		return context.Canceled
	}

	fh, err := p.cache.OpenRead(storeCtx, fresh.ItemID, "")
	if err != nil {
		return err
	}
	defer fh.Close()

	startedAt := time.Now()
	activeCount := p.activeUploadCount()
	p.logger.Info("upload started", "worker", workerID, "size_bytes", blobRec.DiskSize, "active_uploads", activeCount)
	p.logger.Debug("upload started detail", "worker", workerID, "path", fresh.Path, "size_bytes", blobRec.DiskSize)
	p.fireTransferUpdate()

	progReader := &uploadProgressReader{
		ctx:          uploadCtx,
		r:            io.LimitReader(fh, blobRec.DiskSize),
		tracker:      tracker,
		logger:       p.logger,
		onProgress:   p.fireTransferUpdate,
		lastReport:   startedAt,
		expectedSize: blobRec.DiskSize,
		isModified:   func() bool { return p.cache.WasModifiedSince(blobRec.BlobKey, startWriteEpoch) },
	}
	info := &staticUploadInfo{
		remote:  fresh.EffectiveRemotePath(),
		size:    blobRec.DiskSize,
		modTime: fresh.ModTime,
		qxh:     blobRec.QuickXorHash,
	}

	// Pre-upload remote hash check (M-6): detect edits made on another device between
	// /delta polls before overwriting the remote file. Preserve local edits as a conflict copy.
	if fresh.SyncState == metadb.SyncDirtyContent && fresh.RemoteHash != "" &&
		!strings.HasPrefix(fresh.ItemID, blobcache.PendingItemPrefix) &&
		!IsPermMetaName(fresh.Name) &&
		(fresh.OrigPath == "" || strings.EqualFold(fresh.OrigPath, fresh.EffectiveRemotePath())) {
		if existingRemote, nErr := upstream.NewObject(uploadCtx, fresh.EffectiveRemotePath()); nErr == nil && existingRemote != nil {
			rHashRaw, _ := existingRemote.Hash(uploadCtx, onedrive.QuickXorHashType)
			if rHash, normErr := blobcache.NormalizeQuickXorHash(rHashRaw); normErr == nil && rHash != "" &&
				rHash != fresh.RemoteHash && rHash != blobRec.QuickXorHash &&
				!p.IsRecentSelfUploadHash(fresh.ItemID, fresh.Path, rHash) {
				now := time.Now().UTC()
				conflictPath := nextConflictPath(storeCtx, p.store, fresh.Path, now)
				conflictInfo := &staticUploadInfo{
					remote:  conflictPath,
					size:    blobRec.DiskSize,
					modTime: fresh.ModTime,
					qxh:     blobRec.QuickXorHash,
				}
				cfObj, cfErr := upstream.Put(uploadCtx, progReader, conflictInfo)
				if cfErr != nil {
					return cfErr
				}
				cfMeta := dirEntryToMeta(storeCtx, cfObj)
				cfMeta.ParentID = fresh.ParentID
				if err := p.store.UpsertEntries(storeCtx, []metadb.Entry{cfMeta}); err != nil {
					return err
				}
				remoteMeta := dirEntryToMeta(storeCtx, existingRemote)
				remoteMeta.ItemID = fresh.ItemID
				if rIDer, ok := existingRemote.(fs.IDer); ok && rIDer.ID() != "" {
					remoteMeta.ItemID = rIDer.ID()
				}
				remoteMeta.ParentID = fresh.ParentID
				remoteMeta.Path = fresh.Path
				remoteMeta.RemotePath = fresh.EffectiveRemotePath()
				remoteMeta.Name = fresh.Name
				remoteMeta.SyncState = metadb.SyncClean
				remoteMeta.OrigPath = ""
				_ = p.cache.RemoveBlob(storeCtx, fresh.ItemID)
				if err := p.rebindItemID(storeCtx, fresh.ItemID, remoteMeta); err != nil {
					return err
				}
				_ = p.store.RecordConflict(storeCtx, metadb.ConflictRecord{
					ID:           cfMeta.ItemID,
					OriginalPath: fresh.Path,
					ConflictPath: conflictPath,
					RemoteItemID: remoteMeta.ItemID,
					DetectedAt:   now,
				})
				p.NotifyVFS(fresh.Path, fs.EntryObject)
				p.NotifyVFS(conflictPath, fs.EntryObject)
				p.logger.Warn("pre-upload remote change detected; preserved local copy as conflict", "conflict_id", cfMeta.ItemID)
				p.logger.Debug("pre-upload conflict detail", "original_path", fresh.Path, "conflict_path", conflictPath)
				return nil
			}
		}
	}

	p.recordSelfUploadHash(fresh.ItemID, fresh.Path, blobRec.QuickXorHash)
	ro, upErr := upstream.Put(uploadCtx, progReader, info)
	if upErr != nil {
		reason := uploadCancelReason(tracker.cancelReason.Load())
		switch {
		case reason == cancelReasonDeletedOrMoved:
			p.logger.Debug("upload cancelled due to local deletion or move", "worker", workerID, "path", fresh.Path)
			return nil
		case reason == cancelReasonLocalWrite || errors.Is(upErr, errUploadModifiedLocally):
			p.logger.Debug("upload cancelled due to concurrent local write", "worker", workerID, "path", fresh.Path)
			return errUploadModifiedLocally
		case reason == cancelReasonOffline:
			p.logger.Info("upload paused due to offline transition; will resume on reconnect", "worker", workerID, "size_bytes", blobRec.DiskSize)
			return upErr
		case reason == cancelReasonStalled:
			return fmt.Errorf("%w: %w", errUploadStalled, upErr)
		default:
			if !p.IsOnline() {
				tracker.cancelReason.CompareAndSwap(int32(cancelReasonNone), int32(cancelReasonOffline))
				p.logger.Info("upload interrupted while offline; queued for reconnect", "worker", workerID, "size_bytes", blobRec.DiskSize)
				return upErr
			}
			p.logger.Error("upload failed", "worker", workerID, "size_bytes", blobRec.DiskSize, "err", upErr)
			p.logger.Debug("upload failed detail", "worker", workerID, "path", fresh.Path, "err", upErr)
			return upErr
		}
	}

	if fresh.OrigPath != "" && !strings.EqualFold(fresh.OrigPath, fresh.EffectiveRemotePath()) {
		_ = p.deleteRemoteFileIfMatches(storeCtx, upstream, fresh.OrigPath, fresh.ItemID)
	}

	remoteMeta := dirEntryToMeta(storeCtx, ro)
	newItemID := remoteMeta.ItemID
	if strings.HasPrefix(newItemID, "path:") && !strings.HasPrefix(fresh.ItemID, blobcache.PendingItemPrefix) {
		newItemID = fresh.ItemID
	}

	// Resolve any concurrent itemID rebind (e.g. /delta committing the same hash while Put
	// was in flight) before deciding the local entry was deleted; otherwise we would call
	// ro.Remove on the just-uploaded remote object.
	curID := p.ResolveItemID(fresh.ItemID)
	latest, lErr := p.store.GetByID(storeCtx, curID)
	if errors.Is(lErr, metadb.ErrNotFound) {
		if nextID := p.ResolveItemID(fresh.ItemID); nextID != curID {
			curID = nextID
			latest, lErr = p.store.GetByID(storeCtx, curID)
		}
	}
	if errors.Is(lErr, metadb.ErrNotFound) && newItemID != "" && newItemID != curID && !strings.HasPrefix(newItemID, "path:") {
		if rebound, rErr := p.store.GetByID(storeCtx, newItemID); rErr == nil && rebound != nil {
			curID = newItemID
			latest, lErr = rebound, nil
		}
	}
	if errors.Is(lErr, metadb.ErrNotFound) || latest == nil || p.evalTombstoneBarrierWithFresh(storeCtx, latest) == metadb.TombstoneAbortedByNewerDelete {
		_ = ro.Remove(storeCtx)
		return nil
	}
	if lErr != nil {
		return lErr
	}
	if latest.SyncState == metadb.SyncClean {
		// Reconciled concurrently (e.g. /delta rebind or conflict fork); do not overwrite clean remote metadata.
		p.logger.Info("upload completed", "worker", workerID, "size_bytes", blobRec.DiskSize, "duration", time.Since(startedAt).Round(time.Millisecond))
		p.logger.Debug("upload completed detail (already clean)", "worker", workerID, "path", latest.Path, "item_id", latest.ItemID)
		return nil
	}

	if !latest.ModTime.Truncate(time.Second).Equal(fresh.ModTime.Truncate(time.Second)) {
		if setErr := ro.SetModTime(storeCtx, latest.ModTime); setErr == nil {
			remoteMeta.ModTime = latest.ModTime
		}
	}

	// O(1) pure-RAM write-epoch check: zero disk re-read or re-hash if nobody touched the blob during Put!
	stillDirty := p.cache.WasModifiedSince(blobRec.BlobKey, startWriteEpoch)
	movedDuringUpload := latest.Path != fresh.Path

	uploadedHash := remoteMeta.QuickXorHash
	if uploadedHash == "" {
		uploadedHash = blobRec.QuickXorHash
	}
	uploadedSize := remoteMeta.Size
	if uploadedSize <= 0 {
		uploadedSize = blobRec.DiskSize
	}
	p.recordSelfUploadHash(newItemID, latest.Path, uploadedHash)
	p.recordSelfUploadHash(fresh.ItemID, fresh.Path, uploadedHash)

	committed := metadb.Entry{
		ItemID:       newItemID,
		ParentID:     latest.ParentID,
		Path:         latest.Path,
		RemotePath:   latest.EffectiveRemotePath(),
		Name:         latest.Name,
		IsDir:        false,
		Size:         blobRec.DiskSize,
		ModTime:      latest.ModTime,
		QuickXorHash: blobRec.QuickXorHash,
		ETag:         remoteMeta.ETag,
		SyncState:    metadb.SyncClean,
		RemoteHash:   uploadedHash,
		RemoteSize:   uploadedSize,
		OrigPath:     "",
		Generation:   latest.Generation,
	}
	if stillDirty {
		committed.Size = latest.Size
		committed.SyncState = metadb.SyncDirtyContent
	}
	if movedDuringUpload {
		committed.OrigPath = latest.OrigPath
		if !stillDirty {
			committed.SyncState = metadb.SyncDirtyMeta
		}
	}

	if err := p.rebindItemID(storeCtx, curID, committed); err != nil {
		if errors.Is(err, metadb.ErrNotFound) {
			// Displaced or deleted while finishing upload: remove the remote object only
			// if nothing replaced fresh.Path; otherwise let the replacement upload overwrite it.
			if _, pErr := p.store.GetByPath(storeCtx, fresh.Path); errors.Is(pErr, metadb.ErrNotFound) {
				_ = ro.Remove(storeCtx)
			}
			return nil
		}
		return err
	}
	if !stillDirty && !movedDuringUpload {
		if cur, err := p.store.GetByID(storeCtx, committed.ItemID); err == nil && cur != nil && cur.Path != committed.Path {
			p.scheduleDirtyEntry(*cur, p.getWriteBack())
		}
	}
	if fresh.OrigPath != "" && !strings.EqualFold(fresh.OrigPath, fresh.Path) {
		p.clearAllRetryBackoffs()
		p.wakeAllFileWorkers()
		p.wakeStructureWorker()
	}

	p.logger.Info("upload completed", "worker", workerID, "size_bytes", blobRec.DiskSize, "duration", time.Since(startedAt).Round(time.Millisecond))
	p.logger.Debug("upload completed detail", "worker", workerID, "path", committed.Path, "item_id", committed.ItemID)

	if stillDirty || movedDuringUpload {
		p.scheduleDirtyEntry(committed, p.getWriteBack())
	}
	return nil
}

func (p *Fs) watchUploadStall(workerID int, tracker *uploadTracker, uploadCtx context.Context, done <-chan struct{}) {
	checkEvery := min(p.uploadStallTimeout/3, 5*time.Second)
	if checkEvery < 10*time.Millisecond {
		checkEvery = 10 * time.Millisecond
	}
	ticker := time.NewTicker(checkEvery)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-uploadCtx.Done():
			return
		case <-ticker.C:
			if tracker.idleDuration() >= p.uploadStallTimeout {
				tracker.abort(cancelReasonStalled)
				if p.notifyUploadStall(tracker.sessionGen) {
					p.logger.Warn("upload stalled with zero progress; reconnecting", "worker", workerID, "size_bytes", tracker.totalBytes.Load())
					p.logger.Debug("upload stalled detail", "worker", workerID, "path", tracker.path)
				}
				return
			}
		}
	}
}

func minPositiveDuration(cur, cand time.Duration) time.Duration {
	if cand <= 0 {
		return cur
	}
	if cur <= 0 || cand < cur {
		return cand
	}
	return cur
}

func hasPurgedDirPrefix(pathLower string, purged map[string]struct{}) bool {
	if len(purged) == 0 || pathLower == "" {
		return false
	}
	if _, ok := purged[pathLower]; ok {
		return true
	}
	for _, anc := range metadb.AncestorPaths(pathLower) {
		if anc == "" {
			continue
		}
		if _, ok := purged[anc]; ok {
			return true
		}
	}
	return false
}

// evalTombstoneBarrier verifies before ANY remote operation whether entry was invalidated
// by a newer ancestor deletion, is waiting on an older deletion tombstone at the same path
// to finish purging, or is clear to sync.
func (p *Fs) evalTombstoneBarrier(ctx context.Context, entry metadb.Entry) metadb.TombstoneBarrier {
	fresh, err := p.store.GetByID(ctx, entry.ItemID)
	if errors.Is(err, metadb.ErrNotFound) || fresh == nil {
		return metadb.TombstoneAbortedByNewerDelete
	}
	if err != nil {
		return metadb.TombstoneNone
	}
	return p.evalTombstoneBarrierWithFresh(ctx, fresh)
}

func (p *Fs) evalTombstoneBarrierWithFresh(ctx context.Context, fresh *metadb.Entry) metadb.TombstoneBarrier {
	if fresh == nil {
		return metadb.TombstoneAbortedByNewerDelete
	}

	barrier, bErr := p.store.CheckTombstoneBarrier(ctx, fresh.EffectiveRemotePath(), fresh.ParentID, fresh.Generation)
	if bErr == nil && barrier == metadb.TombstoneAbortedByNewerDelete {
		_ = p.store.DeleteByID(ctx, fresh.ItemID)
		if !fresh.IsDir {
			_ = p.cache.RemoveBlob(ctx, fresh.ItemID)
		}
		return metadb.TombstoneAbortedByNewerDelete
	}
	if bErr == nil && barrier == metadb.TombstoneWaitForOlderPurge {
		return metadb.TombstoneWaitForOlderPurge
	}

	for _, anc := range metadb.AncestorPaths(fresh.Path) {
		if anc == "" {
			continue
		}
		ancEntry, aErr := p.store.GetByPath(ctx, anc)
		if errors.Is(aErr, metadb.ErrNotFound) || (aErr == nil && !ancEntry.IsDir) {
			_ = p.store.DeleteByID(ctx, fresh.ItemID)
			if !fresh.IsDir {
				_ = p.cache.RemoveBlob(ctx, fresh.ItemID)
			}
			return metadb.TombstoneAbortedByNewerDelete
		}
	}
	return metadb.TombstoneNone
}

func isRemotePurgeTooLarge(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "toomanyresources") || strings.Contains(msg, "list view threshold")
}

func (p *Fs) purgeRemoteDir(ctx context.Context, upstream fs.Fs, remotePath string) error {
	if purger := upstream.Features().Purge; purger != nil {
		err := purger(ctx, remotePath)
		if err == nil || isRemoteNotFound(err) {
			return nil
		}
		if !isRemotePurgeTooLarge(err) {
			return err
		}
		p.logger.Info("remote directory purge exceeded list view threshold; falling back to recursive purge")
		p.logger.Debug("remote directory purge fallback detail", "path", remotePath, "err", err)
	}
	return p.purgeRemoteDirRecursiveFallback(ctx, upstream, remotePath)
}

func (p *Fs) purgeRemoteDirRecursiveFallback(ctx context.Context, upstream fs.Fs, dir string) error {
	entries, err := upstream.List(ctx, dir)
	if isRemoteNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, de := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch x := de.(type) {
		case fs.Directory:
			if err := p.purgeRemoteDir(ctx, upstream, x.Remote()); err != nil {
				return err
			}
		case fs.Object:
			if err := x.Remove(ctx); err != nil && !isRemoteNotFound(err) {
				return err
			}
		}
	}
	if err := upstream.Rmdir(ctx, dir); err != nil && !isRemoteNotFound(err) {
		return err
	}
	return nil
}

func (p *Fs) deleteRemoteFile(ctx context.Context, upstream fs.Fs, remotePath string) error {
	ro, err := upstream.NewObject(ctx, remotePath)
	if isRemoteNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := ro.Remove(ctx); err != nil && !isRemoteNotFound(err) {
		return err
	}
	return nil
}

// deleteRemoteFileIfMatches removes remotePath only when the remote object's item ID
// matches expectedItemID (preventing OrigPath cleanup after a rename+edit from deleting
// a newly created file that now occupies the old path).
func (p *Fs) deleteRemoteFileIfMatches(ctx context.Context, upstream fs.Fs, remotePath string, expectedItemID string) error {
	ro, err := upstream.NewObject(ctx, remotePath)
	if isRemoteNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	isRealExpectedID := expectedItemID != "" &&
		!strings.HasPrefix(expectedItemID, blobcache.PendingItemPrefix) &&
		!strings.HasPrefix(expectedItemID, blobcache.LocalItemPrefix) &&
		!strings.HasPrefix(expectedItemID, "path:")
	if isRealExpectedID {
		if ider, ok := ro.(fs.IDer); ok {
			if gotID := ider.ID(); gotID != "" && gotID != expectedItemID {
				p.logger.Warn("skipping old remote path cleanup: item ID changed", "expected_id", expectedItemID, "actual_id", gotID)
				p.logger.Debug("skipping old remote path cleanup detail", "orig_path", remotePath, "expected_id", expectedItemID, "actual_id", gotID)
				return nil
			}
		}
	}
	if err := ro.Remove(ctx); err != nil && !isRemoteNotFound(err) {
		return err
	}
	return nil
}

func (p *Fs) activeMoveBlockers(ctx context.Context, targetPath, excludeItemID string) ([]metadb.Entry, error) {
	blockers, err := p.store.ListPendingMoveBlockers(ctx, targetPath, excludeItemID)
	if err != nil {
		return nil, err
	}
	if len(blockers) == 0 {
		return nil, nil
	}
	out := blockers[:0]
	for _, b := range blockers {
		if IsLocalOnlyPath(b.Path) || p.IsUploadSuppressed(b) {
			continue
		}
		out = append(out, b)
	}
	return out, nil
}

func (p *Fs) hasMoveCycle(ctx context.Context, start metadb.Entry, initialBlockers []metadb.Entry) bool {
	if start.OrigPath == "" {
		return false
	}
	const maxHops = 64
	visited := map[string]bool{start.ItemID: true}
	queue := make([]metadb.Entry, len(initialBlockers))
	copy(queue, initialBlockers)

	hops := 0
	for len(queue) > 0 && hops < maxHops {
		cur := queue[0]
		queue = queue[1:]
		hops++
		if cur.ItemID == start.ItemID {
			return true
		}
		if visited[cur.ItemID] {
			continue
		}
		visited[cur.ItemID] = true
		next, err := p.activeMoveBlockers(ctx, cur.Path, cur.ItemID)
		if err != nil {
			continue
		}
		for _, n := range next {
			if n.ItemID == start.ItemID {
				return true
			}
			if !visited[n.ItemID] {
				queue = append(queue, n)
			}
		}
	}
	return false
}

func newSwapParkPath(origPath string) (string, error) {
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return origPath + ".odmnt-swap-" + hex.EncodeToString(buf[:]), nil
}

// ensureTargetPathClearOfPendingMoves returns blocked=true if another pending remote move
// still occupies entry.Path (or an ancestor directory). If a swap cycle is detected
// (e.g. a <-> b), it breaks the cycle by parking entry.OrigPath at a temporary sibling
// path on OneDrive and returns blocked=true so the peer moves into the vacated slot first.
func (p *Fs) ensureTargetPathClearOfPendingMoves(ctx context.Context, upstream fs.Fs, entry *metadb.Entry) (blocked bool, err error) {
	blockers, err := p.activeMoveBlockers(ctx, entry.Path, entry.ItemID)
	if err != nil {
		return false, err
	}
	if len(blockers) == 0 {
		return false, nil
	}
	if !p.hasMoveCycle(ctx, *entry, blockers) {
		return true, nil
	}

	p.moveCycleMu.Lock()
	defer p.moveCycleMu.Unlock()

	fresh, gErr := p.store.GetByID(p.baseCtx, entry.ItemID)
	if errors.Is(gErr, metadb.ErrNotFound) || fresh == nil {
		return false, nil
	}
	if gErr != nil {
		return false, gErr
	}
	if fresh.OrigPath == "" {
		return true, nil
	}
	blockers, err = p.activeMoveBlockers(p.baseCtx, fresh.EffectiveRemotePath(), fresh.ItemID)
	if err != nil {
		return false, err
	}
	if len(blockers) == 0 {
		return false, nil
	}
	if !p.hasMoveCycle(p.baseCtx, *fresh, blockers) {
		return true, nil
	}

	oldOrig := fresh.OrigPath
	tmpPath, err := newSwapParkPath(oldOrig)
	if err != nil {
		return false, err
	}

	if fresh.IsDir {
		dirMover := upstream.Features().DirMove
		if dirMover == nil {
			return false, fs.ErrorCantDirMove
		}
		mErr := dirMover(ctx, upstream, oldOrig, tmpPath)
		if isRemoteNotFound(mErr) {
			tmpPath = ""
		} else if mErr != nil {
			return false, mErr
		}
		if uErr := p.store.UpdateEntryOrigPath(p.baseCtx, fresh.ItemID, oldOrig, tmpPath); uErr != nil && !errors.Is(uErr, metadb.ErrNotFound) {
			return false, uErr
		}
		// Update descendant orig_path prefixes that moved with oldOrig -> tmpPath.
		if tmpPath != "" {
			if children, cErr := p.store.ListSubtree(p.baseCtx, fresh.Path); cErr == nil {
				oldLowerPrefix := strings.ToLower(oldOrig) + "/"
				for _, ch := range children {
					if ch.ItemID == fresh.ItemID || ch.OrigPath == "" {
						continue
					}
					if strings.HasPrefix(strings.ToLower(ch.OrigPath), oldLowerPrefix) && len(ch.OrigPath) >= len(oldOrig) {
						newChOrig := tmpPath + ch.OrigPath[len(oldOrig):]
						_ = p.store.UpdateEntryOrigPath(p.baseCtx, ch.ItemID, ch.OrigPath, newChOrig)
					}
				}
			}
		}
	} else {
		mover := upstream.Features().Move
		if mover == nil {
			return false, fs.ErrorCantMove
		}
		upSrc, nErr := upstream.NewObject(ctx, oldOrig)
		if isRemoteNotFound(nErr) {
			tmpPath = ""
		} else if nErr != nil {
			return false, nErr
		} else if _, mErr := mover(ctx, upSrc, tmpPath); mErr != nil {
			if isRemoteNotFound(mErr) {
				tmpPath = ""
			} else {
				return false, mErr
			}
		}
		if uErr := p.store.UpdateEntryOrigPath(p.baseCtx, fresh.ItemID, oldOrig, tmpPath); uErr != nil && !errors.Is(uErr, metadb.ErrNotFound) {
			return false, uErr
		}
	}

	entry.OrigPath = tmpPath
	p.clearAllRetryBackoffs()
	p.wakeAllFileWorkers()
	p.wakeStructureWorker()
	return true, nil
}

func isRemoteNotFound(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorDirNotFound) {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "itemnotfound")
}

func (p *Fs) ensureRemoteAncestorsSynced(ctx context.Context, upstream fs.Fs, canonicalPath string) error {
	for _, anc := range metadb.AncestorPaths(canonicalPath) {
		if anc == "" {
			continue
		}
		ancEntry, err := p.store.GetByPath(ctx, anc)
		if errors.Is(err, metadb.ErrNotFound) {
			return fs.ErrorDirNotFound
		}
		if err != nil {
			return err
		}
		if ancEntry.IsDirty() {
			if err := p.syncDirtyDir(ctx, upstream, *ancEntry); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *Fs) syncDirtyDir(ctx context.Context, upstream fs.Fs, entry metadb.Entry) error {
	// Serialize per-directory remote creation/move so concurrent file workers and
	// runStructureWorker never issue duplicate Mkdir calls for the same directory.
	dirLock := p.itemFlightLock(entry.ItemID)
	dirLock.Lock()
	defer dirLock.Unlock()

	fresh, err := p.store.GetByID(ctx, entry.ItemID)
	if errors.Is(err, metadb.ErrNotFound) || fresh == nil {
		return nil
	}
	if err != nil {
		return err
	}
	if !fresh.IsDirty() || p.IsUploadSuppressed(*fresh) {
		return nil
	}
	switch p.evalTombstoneBarrierWithFresh(ctx, fresh) {
	case metadb.TombstoneAbortedByNewerDelete:
		return nil
	case metadb.TombstoneWaitForOlderPurge:
		return errWaitingForTombstonePurge
	}
	if err := p.ensureRemoteAncestorsSynced(ctx, upstream, fresh.Path); err != nil {
		return err
	}
	if blocked, bErr := p.ensureTargetPathClearOfPendingMoves(ctx, upstream, fresh); bErr != nil {
		return bErr
	} else if blocked {
		return errWaitingForPendingMove
	}

	switch fresh.SyncState {
	case metadb.SyncDirtyNew:
		if err := upstream.Mkdir(ctx, fresh.EffectiveRemotePath()); err != nil {
			p.logger.Warn("background mkdir failed", "err", err)
			p.logger.Debug("background mkdir failed detail", "path", fresh.Path, "err", err)
			return err
		}
		_, err := p.store.MarkEntrySyncedClean(ctx, fresh.ItemID, fresh.Generation, fresh.SyncState, time.Time{}, -1, "")
		return err

	case metadb.SyncDirtyMeta:
		targetRemote := fresh.EffectiveRemotePath()
		if fresh.OrigPath != "" && fresh.OrigPath != targetRemote {
			dirMover := upstream.Features().DirMove
			if dirMover == nil {
				return fs.ErrorCantDirMove
			}
			if err := dirMover(ctx, upstream, fresh.OrigPath, targetRemote); err != nil {
				if isRemoteNotFound(err) {
					if mkErr := upstream.Mkdir(ctx, targetRemote); mkErr != nil {
						return mkErr
					}
				} else {
					return err
				}
			}
		}
		oldOrig := fresh.OrigPath
		updated, err := p.store.MarkEntrySyncedClean(ctx, fresh.ItemID, fresh.Generation, fresh.SyncState, time.Time{}, -1, "")
		if err != nil {
			return err
		}
		if !updated && oldOrig != "" {
			// Directory was renamed again while DirMove was in flight; point orig_path at the new remote location.
			_ = p.store.UpdateEntryOrigPath(ctx, fresh.ItemID, oldOrig, targetRemote)
		}
		if oldOrig != "" {
			p.clearCascadedOrigPaths(ctx, fresh.Path, oldOrig)
			p.clearAllRetryBackoffs()
			p.wakeAllFileWorkers()
			p.wakeStructureWorker()
		}
		return nil

	default:
		_, err := p.store.MarkEntrySyncedClean(ctx, fresh.ItemID, fresh.Generation, fresh.SyncState, time.Time{}, -1, "")
		return err
	}
}

func (p *Fs) clearCascadedOrigPaths(ctx context.Context, newDirPath, oldDirPath string) {
	children, err := p.store.ListSubtree(ctx, newDirPath)
	if err != nil {
		return
	}
	oldLowerPrefix := strings.ToLower(oldDirPath) + "/"
	for _, c := range children {
		if c.Path == newDirPath || c.OrigPath == "" {
			continue
		}
		if strings.HasPrefix(strings.ToLower(c.OrigPath), oldLowerPrefix) {
			newOrig := ""
			if c.IsDirty() {
				suffix := c.OrigPath[len(oldDirPath):]
				newOrig = newDirPath + suffix
			}
			_ = p.store.UpdateEntryOrigPath(ctx, c.ItemID, c.OrigPath, newOrig)
		}
	}
}

func nextConflictPath(ctx context.Context, store metadb.Store, origPath string, now time.Time) string {
	parentDir, baseName := metadb.SplitParentAndName(origPath)
	ext := path.Ext(baseName)
	stem := strings.TrimSuffix(baseName, ext)
	stamp := now.UTC().Format("20060102-150405")

	for i := 0; i < 100; i++ {
		suffix := ""
		if i > 0 {
			suffix = fmt.Sprintf("-%d", i+1)
		}
		candName := fmt.Sprintf("%s.conflict-%s%s%s", stem, stamp, suffix, ext)
		candPath := candName
		if parentDir != "" && parentDir != "-" {
			candPath = path.Join(parentDir, candName)
		}
		if _, err := store.GetByPath(ctx, candPath); errors.Is(err, metadb.ErrNotFound) {
			return candPath
		}
	}
	return origPath + ".conflict-" + stamp
}

// syncDirtyMetaFile performs a server-side Move and/or SetModTime. If the remote source
// vanished while we still hold the local blob, it promotes the entry to SyncDirtyNew and
// returns promotedToUpload=true so the calling worker uploads the blob immediately.
func (p *Fs) syncDirtyMetaFile(ctx context.Context, upstream fs.Fs, fresh metadb.Entry) (promotedToUpload bool, err error) {
	targetRemote := fresh.EffectiveRemotePath()
	if fresh.OrigPath != "" && fresh.OrigPath != targetRemote {
		mover := upstream.Features().Move
		if mover == nil {
			return false, fs.ErrorCantMove
		}
		upSrc, err := upstream.NewObject(ctx, fresh.OrigPath)
		if isRemoteNotFound(err) {
			if p.cache.HasValidBlob(ctx, fresh.ItemID, "") {
				promoted, pErr := p.store.PromoteEntryToDirtyNew(ctx, fresh.ItemID, fresh.Generation)
				if pErr != nil {
					return false, pErr
				}
				return promoted, nil
			}
			// If a previous attempt moved the remote object before crashing, reconcile to the destination.
			if dstObj, dErr := upstream.NewObject(ctx, targetRemote); dErr == nil && dstObj != nil {
				me := dirEntryToMeta(ctx, dstObj)
				newID := me.ItemID
				if strings.HasPrefix(newID, "path:") {
					newID = fresh.ItemID
				}
				oldID := fresh.ItemID
				fresh.ItemID = newID
				fresh.SyncState = metadb.SyncClean
				fresh.OrigPath = ""
				fresh.RemoteHash = me.QuickXorHash
				fresh.RemoteSize = me.Size
				if rErr := p.rebindItemID(ctx, oldID, fresh); rErr != nil {
					return false, rErr
				}
				p.clearAllRetryBackoffs()
				p.wakeAllFileWorkers()
				p.wakeStructureWorker()
				return false, nil
			}
			// Remote source vanished and no local blob exists: drop stale entry instead of spinning.
			p.logger.Warn("dropping pending move: remote source vanished without local cache", "item_id", fresh.ItemID)
			p.logger.Debug("dropping pending move detail", "orig_path", fresh.OrigPath, "path", fresh.Path, "item_id", fresh.ItemID)
			if dErr := p.store.DeleteByID(ctx, fresh.ItemID); dErr != nil {
				return false, dErr
			}
			p.NotifyVFS(fresh.Path, fs.EntryObject)
			p.clearAllRetryBackoffs()
			p.wakeStructureWorker()
			p.wakeAllFileWorkers()
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !strings.EqualFold(fresh.OrigPath, targetRemote) {
			if existingDst, dErr := upstream.NewObject(ctx, targetRemote); dErr == nil && existingDst != nil {
				dstMeta := dirEntryToMeta(ctx, existingDst)
				isSameItem := fresh.ItemID != "" && dstMeta.ItemID == fresh.ItemID
				if !isSameItem {
					// If the remote file at targetRemote has a pending local tombstone (e.g. displaced
					// by os.replace), wait for the tombstone purge instead of creating a false conflict.
					if tomb, tErr := p.store.HasPendingTombstoneForID(ctx, dstMeta.ItemID); tErr == nil && tomb {
						return false, errWaitingForTombstonePurge
					}
					if p.evalTombstoneBarrierWithFresh(ctx, &fresh) == metadb.TombstoneWaitForOlderPurge {
						return false, errWaitingForTombstonePurge
					}
					// Destination holds a different remote file created since last /delta:
					// preserve both by moving our file to a tracked conflict copy (M-5).
					now := time.Now().UTC()
					conflictPath := nextConflictPath(ctx, p.store, fresh.Path, now)
					moved, mErr := mover(ctx, upSrc, conflictPath)
					if mErr != nil {
						return false, mErr
					}
					movedMeta := dirEntryToMeta(ctx, moved)
					movedID := movedMeta.ItemID
					if strings.HasPrefix(movedID, "path:") {
						movedID = fresh.ItemID
					}
					if !moved.ModTime(ctx).Truncate(time.Second).Equal(fresh.ModTime.Truncate(time.Second)) {
						_ = moved.SetModTime(ctx, fresh.ModTime)
					}
					_, conflictName := metadb.SplitParentAndName(conflictPath)
					committed := fresh
					committed.ItemID = movedID
					committed.Path = conflictPath
					committed.Name = conflictName
					committed.SyncState = metadb.SyncClean
					committed.OrigPath = ""
					committed.RemoteHash = fresh.QuickXorHash
					committed.RemoteSize = fresh.Size
					if err := p.rebindItemID(ctx, fresh.ItemID, committed); err != nil {
						return false, err
					}
					dstMeta.ParentID = fresh.ParentID
					_ = p.store.UpsertEntries(ctx, []metadb.Entry{dstMeta})
					_ = p.store.RecordConflict(ctx, metadb.ConflictRecord{
						ID:           movedID,
						OriginalPath: fresh.Path,
						ConflictPath: conflictPath,
						RemoteItemID: dstMeta.ItemID,
						DetectedAt:   now,
					})
					p.NotifyVFS(fresh.Path, fs.EntryObject)
					p.NotifyVFS(conflictPath, fs.EntryObject)
					p.logger.Warn("move conflict detected; preserved both remote files", "conflict_id", movedID)
					p.logger.Debug("move conflict detail", "destination", fresh.Path, "conflict_path", conflictPath)
					p.clearAllRetryBackoffs()
					p.wakeAllFileWorkers()
					p.wakeStructureWorker()
					return false, nil
				}
			}
		}
		moved, err := mover(ctx, upSrc, targetRemote)
		if err != nil {
			return false, err
		}
		me := dirEntryToMeta(ctx, moved)
		newID := me.ItemID
		if strings.HasPrefix(newID, "path:") {
			newID = fresh.ItemID
		}
		if !moved.ModTime(ctx).Truncate(time.Second).Equal(fresh.ModTime.Truncate(time.Second)) {
			_ = moved.SetModTime(ctx, fresh.ModTime)
		}
		oldID := fresh.ItemID
		if newID == oldID {
			updated, mErr := p.store.MarkEntrySyncedClean(ctx, oldID, fresh.Generation, fresh.SyncState, fresh.ModTime, fresh.Size, fresh.QuickXorHash)
			if mErr != nil {
				return false, mErr
			}
			if !updated {
				if latest, lErr := p.store.GetByID(ctx, oldID); lErr == nil && latest != nil {
					if strings.EqualFold(latest.Path, fresh.Path) {
						// Content or mtime changed concurrently; keep dirty state, clear finished orig_path.
						_ = p.store.UpdateEntryOrigPath(ctx, oldID, fresh.OrigPath, "")
					} else {
						// Renamed again while Move was in flight; point orig_path at the new remote location.
						_ = p.store.UpdateEntryOrigPath(ctx, oldID, fresh.OrigPath, fresh.Path)
					}
				}
			}
		} else {
			committed := fresh
			committed.ItemID = newID
			committed.SyncState = metadb.SyncClean
			committed.OrigPath = ""
			committed.RemoteHash = fresh.QuickXorHash
			committed.RemoteSize = fresh.Size
			if latest, lErr := p.store.GetByID(ctx, oldID); lErr == nil && latest != nil {
				committed.ParentID = latest.ParentID
				committed.Path = latest.Path
				committed.Name = latest.Name
				committed.Size = latest.Size
				committed.ModTime = latest.ModTime
				committed.Generation = latest.Generation
				if latest.Generation != fresh.Generation || latest.SyncState != fresh.SyncState {
					committed.SyncState = latest.SyncState
					if !strings.EqualFold(latest.Path, fresh.Path) {
						committed.OrigPath = fresh.Path
					}
				}
			}
			if err := p.rebindItemID(ctx, oldID, committed); err != nil {
				return false, err
			}
		}
		p.clearAllRetryBackoffs()
		p.wakeAllFileWorkers()
		p.wakeStructureWorker()
		return false, nil
	}

	ro, err := upstream.NewObject(ctx, targetRemote)
	if isRemoteNotFound(err) {
		_, uErr := p.store.MarkEntrySyncedClean(ctx, fresh.ItemID, fresh.Generation, fresh.SyncState, fresh.ModTime, -1, "")
		return false, uErr
	}
	if err != nil {
		return false, err
	}
	if err := ro.SetModTime(ctx, fresh.ModTime); err != nil && !errors.Is(err, fs.ErrorCantSetModTime) {
		return false, err
	}
	expectedMod := fresh.ModTime
	remoteMod := ro.ModTime(ctx)
	if !remoteMod.Truncate(time.Second).Equal(fresh.ModTime.Truncate(time.Second)) {
		expectedMod = remoteMod
		_, _ = p.store.UpdateEntryModTime(ctx, fresh.ItemID, remoteMod, false)
	}
	_, uErr := p.store.MarkEntrySyncedClean(ctx, fresh.ItemID, fresh.Generation, fresh.SyncState, expectedMod, -1, "")
	return false, uErr
}

type staticUploadInfo struct {
	remote  string
	size    int64
	modTime time.Time
	qxh     string
}

func (s *staticUploadInfo) Fs() fs.Info                         { return nil }
func (s *staticUploadInfo) String() string                      { return s.remote }
func (s *staticUploadInfo) Remote() string                      { return s.remote }
func (s *staticUploadInfo) ModTime(_ context.Context) time.Time { return s.modTime }
func (s *staticUploadInfo) Size() int64                         { return s.size }
func (s *staticUploadInfo) Storable() bool                      { return true }
func (s *staticUploadInfo) Hash(_ context.Context, ty hash.Type) (string, error) {
	if ty == onedrive.QuickXorHashType && s.qxh != "" {
		return s.qxh, nil
	}
	return "", hash.ErrUnsupported
}
