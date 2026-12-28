package pinfs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/rclone/rclone/fs"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
)

const (
	// DefaultPersonalTrashRetention is OneDrive Personal's recycle-bin retention period.
	DefaultPersonalTrashRetention = 30 * 24 * time.Hour

	// DefaultBusinessTrashRetention is OneDrive for Business / SharePoint's recycle-bin retention period.
	DefaultBusinessTrashRetention = 93 * 24 * time.Hour
)

// RemoteRestorer restores a soft-deleted item from OneDrive's recycle bin.
type RemoteRestorer interface {
	RestoreItem(ctx context.Context, remoteItemID, targetParentID, targetName string) (*metadb.Entry, error)
}

// Local-only paths hold the desktop trash (".Trash-<uid>", written by "gio trash"
// and file managers). Clean locally cached files keep both their local blob and
// a remote_trash reference so restoring online restores remotely with zero upload
// and re-attaches the local blob with zero download (falling back to upload if
// offline or unsupported). Uncached remote files are deleted into OneDrive's
// recycle bin and tracked as lightweight references without downloading them.

// IsLocalOnlyPath reports whether relPath is inside a local-only tree.
func IsLocalOnlyPath(relPath string) bool {
	s := relPath
	for len(s) > 0 && (s[0] == '/' || s[0] == '\\') {
		s = s[1:]
	}
	if len(s) == 0 {
		return false
	}
	if s[0] == ' ' || s[0] == '\t' || s[0] == '\n' || s[0] == '\r' ||
		strings.HasPrefix(s, "./") || strings.HasPrefix(s, "../") || strings.HasPrefix(s, `.\\`) {
		s = metadb.NormalizePath(relPath)
	}
	if len(s) < len(".trash-0") || s[0] != '.' {
		return false
	}
	if idx := strings.IndexAny(s, "/\\"); idx >= 0 {
		s = s[:idx]
	}
	if len(s) < len(".trash-0") || !strings.EqualFold(s[:7], ".trash-") {
		return false
	}
	for i := 7; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// IsLocalEntry reports whether e is a file or directory that exists only locally
// inside a local-only tree (never synced to OneDrive).
func IsLocalEntry(e metadb.Entry) bool {
	return strings.HasPrefix(e.ItemID, blobcache.LocalItemPrefix) ||
		(e.IsDir && IsLocalOnlyPath(e.Path) && (strings.HasPrefix(e.ItemID, "dir:") || strings.HasPrefix(e.ItemID, blobcache.LocalItemPrefix)))
}

func isRemoteRealItemID(itemID string) bool {
	if itemID == "" || itemID == "root" {
		return false
	}
	return !strings.HasPrefix(itemID, blobcache.LocalItemPrefix) &&
		!strings.HasPrefix(itemID, blobcache.PendingItemPrefix) &&
		!strings.HasPrefix(itemID, "dir:") &&
		!strings.HasPrefix(itemID, "path:")
}

func (p *Fs) isEntryAvailableLocally(ctx context.Context, entry metadb.Entry) bool {
	if entry.IsDir {
		return false
	}
	expectedHash := entry.QuickXorHash
	if entry.IsDirty() || strings.HasPrefix(entry.ItemID, blobcache.PendingItemPrefix) {
		expectedHash = ""
	}
	return p.cache.HasValidBlob(ctx, entry.ItemID, expectedHash)
}

func newRandomHexID(prefix string) (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("pinfs: generate %s id: %w", prefix, err)
	}
	return prefix + hex.EncodeToString(b[:]), nil
}

func newLocalItemID() (string, error) {
	return newRandomHexID(blobcache.LocalItemPrefix)
}

// NewPendingItemID generates a unique provisional item ID ("pending:<hex>") for a
// newly created local file or directory awaiting its permanent OneDrive item ID.
func NewPendingItemID() (string, error) {
	return newRandomHexID(blobcache.PendingItemPrefix)
}

func (p *Fs) mkdirLocal(ctx context.Context, canonical string) (*metadb.Entry, error) {
	if canonical == "" {
		return p.store.GetByPath(ctx, "")
	}
	p.ensureAncestorDirsInDB(ctx, canonical)
	existing, err := p.store.GetByPath(ctx, canonical)
	if err == nil {
		if !existing.IsDir {
			return nil, fs.ErrorIsFile
		}
		return existing, nil
	}
	if !errors.Is(err, metadb.ErrNotFound) {
		return nil, err
	}
	gen, _ := p.store.NextGeneration(ctx)
	_, name := metadb.SplitParentAndName(canonical)
	entry := metadb.Entry{
		ItemID:     "dir:" + strings.ToLower(canonical),
		Path:       canonical,
		Name:       name,
		IsDir:      true,
		ModTime:    time.Now().UTC(),
		SyncState:  metadb.SyncClean,
		Generation: gen,
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{entry}); err != nil {
		return nil, err
	}
	return &entry, nil
}

func (p *Fs) putLocal(ctx context.Context, in io.Reader, src fs.ObjectInfo, canonical string) (fs.Object, error) {
	p.ensureAncestorDirsInDB(ctx, canonical)
	itemID := ""
	if existing, err := p.store.GetByPath(ctx, canonical); err == nil {
		if existing.IsDir {
			return nil, fs.ErrorIsDir
		}
		if strings.HasPrefix(existing.ItemID, blobcache.LocalItemPrefix) {
			itemID = existing.ItemID
		}
	}
	if itemID == "" {
		id, err := newLocalItemID()
		if err != nil {
			return nil, err
		}
		itemID = id
	}
	rec, err := p.cache.PutStream(ctx, itemID, in, src.Size(), "")
	if err != nil {
		return nil, err
	}
	gen, _ := p.store.NextGeneration(ctx)
	_, name := metadb.SplitParentAndName(canonical)
	entry := metadb.Entry{
		ItemID:       itemID,
		Path:         canonical,
		Name:         name,
		Size:         rec.DiskSize,
		ModTime:      src.ModTime(ctx),
		QuickXorHash: rec.QuickXorHash,
		SyncState:    metadb.SyncClean,
		Generation:   gen,
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{entry}); err != nil {
		return nil, err
	}
	p.logger.Debug("stored local-only file", "path", canonical, "size_bytes", rec.DiskSize)
	return &Object{fs: p, entry: entry}, nil
}

// dirMoveLocal handles directory renames that touch local-only paths.
func (p *Fs) dirMoveLocal(ctx context.Context, srcCanonical, dstCanonical string) (handled bool, err error) {
	srcLocal, dstLocal := IsLocalOnlyPath(srcCanonical), IsLocalOnlyPath(dstCanonical)
	if !srcLocal && !dstLocal {
		return false, nil
	}
	existing, getErr := p.store.GetByPath(ctx, srcCanonical)
	if getErr != nil {
		return true, getErr
	}
	if srcLocal && dstLocal {
		if !IsLocalEntry(*existing) {
			return true, fs.ErrorCantDirMove
		}
		p.ensureAncestorDirsInDB(ctx, dstCanonical)
		existing.Path = dstCanonical
		_, existing.Name = metadb.SplitParentAndName(dstCanonical)
		existing.SyncState = metadb.SyncClean
		if err := p.store.UpsertEntries(ctx, []metadb.Entry{*existing}); err != nil {
			return true, err
		}
		p.renamePermCacheSubtree(srcCanonical, dstCanonical)
		return true, nil
	}
	if !srcLocal && dstLocal {
		return true, p.trashRemoteDir(ctx, *existing, dstCanonical)
	}
	// Restoring a directory from .Trash-<uid> into the synced tree.
	ref, rErr := p.store.GetRemoteTrash(ctx, existing.ItemID)
	if rErr != nil || ref == nil {
		return true, fs.ErrorCantDirMove
	}
	return true, p.restoreRemoteTrashedDir(ctx, *existing, *ref, dstCanonical)
}

func (p *Fs) trashRemoteDir(ctx context.Context, dirEntry metadb.Entry, dstCanonical string) error {
	if dstExisting, dErr := p.store.GetByPath(ctx, dstCanonical); dErr == nil && dstExisting.ItemID != dirEntry.ItemID {
		if !dstExisting.IsDir {
			return syscall.ENOTDIR
		}
		children, cErr := p.store.ListChildren(ctx, dstCanonical)
		if cErr != nil {
			return cErr
		}
		if len(children) > 0 {
			return fs.ErrorDirectoryNotEmpty
		}
		_ = p.store.DeleteByID(ctx, dstExisting.ItemID)
	}

	subtree, err := p.store.ListSubtree(ctx, dirEntry.Path)
	if err != nil {
		return err
	}

	p.CancelUploadsUnder("", dirEntry.Path)
	p.ensureAncestorDirsInDB(ctx, dstCanonical)

	now := time.Now().UTC()
	expires := now.Add(p.TrashRetention())

	localDirID, err := newLocalItemID()
	if err != nil {
		return err
	}
	gen, _ := p.store.NextGeneration(ctx)
	_, dirName := metadb.SplitParentAndName(dstCanonical)
	trashDir := metadb.Entry{
		ItemID:     localDirID,
		Path:       dstCanonical,
		Name:       dirName,
		IsDir:      true,
		ModTime:    dirEntry.ModTime,
		SyncState:  metadb.SyncClean,
		Generation: gen,
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{trashDir}); err != nil {
		return err
	}
	if isRemoteRealItemID(dirEntry.ItemID) {
		origPath := dirEntry.Path
		if dirEntry.OrigPath != "" {
			origPath = dirEntry.OrigPath
		}
		if err := p.store.UpsertRemoteTrash(ctx, metadb.RemoteTrashRecord{
			LocalItemID:  localDirID,
			RemoteItemID: dirEntry.ItemID,
			RemotePath:   origPath,
			IsDir:        true,
			TrashedAt:    now,
			ExpiresAt:    expires,
		}); err != nil {
			return err
		}
	}

	var createdLocalBlobs []string
	for _, ch := range subtree {
		if strings.EqualFold(ch.Path, dirEntry.Path) || IsPermMetaName(ch.Name) {
			continue
		}
		if !strings.HasPrefix(strings.ToLower(ch.Path), strings.ToLower(dirEntry.Path)+"/") {
			continue
		}
		childDst := dstCanonical + ch.Path[len(dirEntry.Path):]
		p.ensureAncestorDirsInDB(ctx, childDst)
		_, childName := metadb.SplitParentAndName(childDst)
		localID, idErr := newLocalItemID()
		if idErr != nil {
			continue
		}
		childGen, _ := p.store.NextGeneration(ctx)

		if ch.IsDir {
			cEntry := metadb.Entry{
				ItemID:     localID,
				Path:       childDst,
				Name:       childName,
				IsDir:      true,
				ModTime:    ch.ModTime,
				SyncState:  metadb.SyncClean,
				Generation: childGen,
			}
			if uErr := p.store.UpsertEntries(ctx, []metadb.Entry{cEntry}); uErr == nil && isRemoteRealItemID(ch.ItemID) {
				orig := ch.Path
				if ch.OrigPath != "" {
					orig = ch.OrigPath
				}
				_ = p.store.UpsertRemoteTrash(ctx, metadb.RemoteTrashRecord{
					LocalItemID:  localID,
					RemoteItemID: ch.ItemID,
					RemotePath:   orig,
					IsDir:        true,
					TrashedAt:    now,
					ExpiresAt:    expires,
				})
			}
			continue
		}

		// File: keep blob locally if already available locally; clean remote files also keep a remote_trash link.
		if p.isEntryAvailableLocally(ctx, ch) {
			if rec, cErr := p.cache.CloneBlob(ctx, ch.ItemID, localID); cErr == nil {
				createdLocalBlobs = append(createdLocalBlobs, localID)
				cEntry := metadb.Entry{
					ItemID:       localID,
					Path:         childDst,
					Name:         childName,
					Size:         rec.DiskSize,
					ModTime:      ch.ModTime,
					QuickXorHash: rec.QuickXorHash,
					SyncState:    metadb.SyncClean,
					Generation:   childGen,
				}
				if uErr := p.store.UpsertEntries(ctx, []metadb.Entry{cEntry}); uErr == nil && isRemoteRealItemID(ch.ItemID) && !ch.IsDirty() {
					orig := ch.Path
					if ch.OrigPath != "" {
						orig = ch.OrigPath
					}
					_ = p.store.UpsertRemoteTrash(ctx, metadb.RemoteTrashRecord{
						LocalItemID:  localID,
						RemoteItemID: ch.ItemID,
						RemotePath:   orig,
						IsDir:        false,
						TrashedAt:    now,
						ExpiresAt:    expires,
					})
				}
				continue
			}
		}
		if isRemoteRealItemID(ch.ItemID) {
			cEntry := metadb.Entry{
				ItemID:       localID,
				Path:         childDst,
				Name:         childName,
				Size:         ch.Size,
				ModTime:      ch.ModTime,
				QuickXorHash: ch.QuickXorHash,
				SyncState:    metadb.SyncClean,
				Generation:   childGen,
			}
			if uErr := p.store.UpsertEntries(ctx, []metadb.Entry{cEntry}); uErr == nil {
				orig := ch.Path
				if ch.OrigPath != "" {
					orig = ch.OrigPath
				}
				_ = p.store.UpsertRemoteTrash(ctx, metadb.RemoteTrashRecord{
					LocalItemID:  localID,
					RemoteItemID: ch.ItemID,
					RemotePath:   orig,
					IsDir:        false,
					TrashedAt:    now,
					ExpiresAt:    expires,
				})
			}
		}
	}

	for _, ch := range subtree {
		if !ch.IsDir {
			p.clearDirtySchedule(ch.ItemID)
			_ = p.cache.RemoveBlob(ctx, ch.ItemID)
		}
	}
	if err := p.store.DeleteAndTombstone(ctx, dirEntry.ItemID); err != nil {
		for _, id := range createdLocalBlobs {
			_ = p.cache.RemoveBlob(ctx, id)
		}
		_ = p.store.DeleteByID(ctx, localDirID)
		return err
	}
	p.deletePermCacheSubtree(dirEntry.Path)
	p.deletePermCacheSubtree(dstCanonical)
	p.bumpDeleteCoalesce()
	return nil
}

func (p *Fs) restoreRemoteTrashedDir(ctx context.Context, trashDir metadb.Entry, ref metadb.RemoteTrashRecord, dstCanonical string) error {
	if dstExisting, dErr := p.store.GetByPath(ctx, dstCanonical); dErr == nil && dstExisting.ItemID != trashDir.ItemID {
		if !dstExisting.IsDir {
			return syscall.ENOTDIR
		}
		children, cErr := p.store.ListChildren(ctx, dstCanonical)
		if cErr != nil {
			return cErr
		}
		if len(children) > 0 {
			return fs.ErrorDirectoryNotEmpty
		}
		_ = p.RemoveEntryAsync(ctx, dstExisting.ItemID)
	}

	subtree, err := p.store.ListSubtree(ctx, trashDir.Path)
	if err != nil {
		return err
	}

	p.ensureAncestorDirsInDB(ctx, dstCanonical)
	parentDir, baseName := metadb.SplitParentAndName(dstCanonical)
	var parentID string
	if parentDir != "" && parentDir != "-" {
		if pe, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil && pe != nil {
			parentID = pe.ItemID
		}
	}

	tombFound, _ := p.findTombstoneByID(ctx, ref.RemoteItemID)
	gen, _ := p.store.NextGeneration(ctx)
	allCached := !p.dirSubtreeHasUncachedRemoteFiles(ctx, subtree, trashDir.Path)

	if tombFound {
		// Pending tombstone fast path (works offline): cancel the tombstone directly!
		if err := p.store.DeleteTombstone(ctx, ref.RemoteItemID); err != nil {
			return err
		}
		syncSt := metadb.SyncClean
		origPath := ""
		if !strings.EqualFold(dstCanonical, ref.RemotePath) {
			syncSt = metadb.SyncDirtyMeta
			origPath = ref.RemotePath
		}
		restoredDir := metadb.Entry{
			ItemID:     ref.RemoteItemID,
			ParentID:   parentID,
			Path:       dstCanonical,
			Name:       baseName,
			IsDir:      true,
			ModTime:    trashDir.ModTime,
			SyncState:  syncSt,
			OrigPath:   origPath,
			Generation: gen,
		}
		if err := p.store.UpsertEntries(ctx, []metadb.Entry{restoredDir}); err != nil {
			return err
		}
	} else {
		// Already soft-deleted on OneDrive: restore remotely via Graph API.
		upstream, online, _ := p.state()
		if !online || upstream == nil {
			if allCached {
				return p.restoreLocalDirFallback(ctx, trashDir, subtree, dstCanonical)
			}
			return syscall.ENETUNREACH
		}
		restorer := p.getRemoteRestorer()
		if restorer == nil {
			if allCached {
				return p.restoreLocalDirFallback(ctx, trashDir, subtree, dstCanonical)
			}
			return syscall.EOPNOTSUPP
		}
		if err := p.ensureRemoteAncestorsSynced(ctx, upstream, dstCanonical); err != nil {
			if allCached && (errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EOPNOTSUPP)) {
				return p.restoreLocalDirFallback(ctx, trashDir, subtree, dstCanonical)
			}
			return err
		}
		targetParentID := ""
		if parentDir != "" && parentDir != "-" {
			if pe, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil && isRemoteRealItemID(pe.ItemID) {
				targetParentID = pe.ItemID
			}
		}
		restoredMeta, rErr := restorer.RestoreItem(ctx, ref.RemoteItemID, targetParentID, baseName)
		if isRemoteNotFound(rErr) {
			if allCached {
				return p.restoreLocalDirFallback(ctx, trashDir, subtree, dstCanonical)
			}
			p.pruneRemoteTrashSubtreePreserveBlobs(ctx, trashDir.Path)
			return fs.ErrorObjectNotFound
		}
		if allCached && (errors.Is(rErr, syscall.EOPNOTSUPP) || errors.Is(rErr, syscall.ENETUNREACH)) {
			return p.restoreLocalDirFallback(ctx, trashDir, subtree, dstCanonical)
		}
		if rErr != nil {
			return rErr
		}
		if restoredMeta == nil {
			restoredMeta = &metadb.Entry{ItemID: ref.RemoteItemID, ModTime: trashDir.ModTime}
		}
		if restoredMeta.ItemID == "" {
			restoredMeta.ItemID = ref.RemoteItemID
		}
		restoredMeta.ParentID = parentID
		restoredMeta.Path = dstCanonical
		restoredMeta.Name = baseName
		restoredMeta.IsDir = true
		restoredMeta.SyncState = metadb.SyncClean
		restoredMeta.OrigPath = ""
		restoredMeta.Generation = gen
		if err := p.store.UpsertEntries(ctx, []metadb.Entry{*restoredMeta}); err != nil {
			return err
		}
	}

	// Restore shallower entries first so child parent_id lookups find restored directories.
	sorted := make([]metadb.Entry, len(subtree))
	copy(sorted, subtree)
	sort.Slice(sorted, func(i, j int) bool {
		return len(sorted[i].Path) < len(sorted[j].Path)
	})

	// Restore children: remote references become SyncClean (re-attaching matching local blobs
	// with zero upload/download); edited or local-only files are re-queued for upload.
	for _, ch := range sorted {
		if strings.EqualFold(ch.Path, trashDir.Path) {
			continue
		}
		if !strings.HasPrefix(strings.ToLower(ch.Path), strings.ToLower(trashDir.Path)+"/") {
			continue
		}
		childDst := dstCanonical + ch.Path[len(trashDir.Path):]
		childParentDir, childName := metadb.SplitParentAndName(childDst)
		p.ensureAncestorDirsInDB(ctx, childDst)
		var childParentID string
		if pe, pErr := p.store.GetByPath(ctx, childParentDir); pErr == nil && pe != nil {
			childParentID = pe.ItemID
		}
		if chRef, rErr := p.store.GetRemoteTrash(ctx, ch.ItemID); rErr == nil && chRef != nil {
			if !ch.IsDir {
				if rec, _, bErr := p.cache.EnsureFreshBlobHash(ctx, ch.ItemID); bErr == nil {
					if ch.QuickXorHash != "" && !strings.EqualFold(rec.QuickXorHash, ch.QuickXorHash) {
						_, _ = p.restoreLocalBlobOnly(ctx, ch, childDst)
						continue
					}
					cGen, _ := p.store.NextGeneration(ctx)
					restoredChild := metadb.Entry{
						ItemID:       chRef.RemoteItemID,
						ParentID:     childParentID,
						Path:         childDst,
						Name:         childName,
						IsDir:        false,
						Size:         ch.Size,
						ModTime:      ch.ModTime,
						QuickXorHash: ch.QuickXorHash,
						SyncState:    metadb.SyncClean,
						RemoteHash:   ch.QuickXorHash,
						RemoteSize:   ch.Size,
						Generation:   cGen,
					}
					if uErr := p.store.UpsertEntries(ctx, []metadb.Entry{restoredChild}); uErr == nil {
						p.attachLocalBlobOrDrop(ctx, ch.ItemID, chRef.RemoteItemID, ch.QuickXorHash)
					}
					continue
				}
			}
			cGen, _ := p.store.NextGeneration(ctx)
			restoredChild := metadb.Entry{
				ItemID:       chRef.RemoteItemID,
				ParentID:     childParentID,
				Path:         childDst,
				Name:         childName,
				IsDir:        ch.IsDir,
				Size:         ch.Size,
				ModTime:      ch.ModTime,
				QuickXorHash: ch.QuickXorHash,
				SyncState:    metadb.SyncClean,
				RemoteHash:   ch.QuickXorHash,
				RemoteSize:   ch.Size,
				Generation:   cGen,
			}
			_ = p.store.UpsertEntries(ctx, []metadb.Entry{restoredChild})
			continue
		}
		if ch.IsDir {
			pendingDirID, idErr := NewPendingItemID()
			if idErr != nil {
				continue
			}
			cGen, _ := p.store.NextGeneration(ctx)
			pendingDir := metadb.Entry{
				ItemID:     pendingDirID,
				ParentID:   childParentID,
				Path:       childDst,
				Name:       childName,
				IsDir:      true,
				ModTime:    ch.ModTime,
				SyncState:  metadb.SyncDirtyNew,
				Generation: cGen,
			}
			_ = p.store.UpsertEntries(ctx, []metadb.Entry{pendingDir})
			continue
		}
		_, _ = p.restoreLocalBlobOnly(ctx, ch, childDst)
	}

	_ = p.store.DeleteByID(ctx, trashDir.ItemID)
	p.deletePermCacheSubtree(trashDir.Path)
	p.TriggerSync()
	return nil
}

func (p *Fs) dirSubtreeHasUncachedRemoteFiles(ctx context.Context, subtree []metadb.Entry, trashDirPath string) bool {
	prefix := strings.ToLower(trashDirPath) + "/"
	for _, ch := range subtree {
		if ch.IsDir || strings.EqualFold(ch.Path, trashDirPath) || !strings.HasPrefix(strings.ToLower(ch.Path), prefix) {
			continue
		}
		if !p.cache.HasValidBlob(ctx, ch.ItemID, "") {
			return true
		}
	}
	return false
}

func (p *Fs) restoreLocalDirFallback(ctx context.Context, trashDir metadb.Entry, subtree []metadb.Entry, dstCanonical string) error {
	p.ensureAncestorDirsInDB(ctx, dstCanonical)
	parentDir, baseName := metadb.SplitParentAndName(dstCanonical)
	var parentID string
	if parentDir != "" && parentDir != "-" {
		if pe, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil && pe != nil {
			parentID = pe.ItemID
		}
	}
	pendingRootID, err := NewPendingItemID()
	if err != nil {
		return err
	}
	gen, _ := p.store.NextGeneration(ctx)
	rootDir := metadb.Entry{
		ItemID:     pendingRootID,
		ParentID:   parentID,
		Path:       dstCanonical,
		Name:       baseName,
		IsDir:      true,
		ModTime:    trashDir.ModTime,
		SyncState:  metadb.SyncDirtyNew,
		Generation: gen,
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{rootDir}); err != nil {
		return err
	}

	sorted := make([]metadb.Entry, len(subtree))
	copy(sorted, subtree)
	sort.Slice(sorted, func(i, j int) bool {
		return len(sorted[i].Path) < len(sorted[j].Path)
	})
	prefix := strings.ToLower(trashDir.Path) + "/"
	for _, ch := range sorted {
		if strings.EqualFold(ch.Path, trashDir.Path) || !strings.HasPrefix(strings.ToLower(ch.Path), prefix) {
			continue
		}
		childDst := dstCanonical + ch.Path[len(trashDir.Path):]
		if ch.IsDir {
			childParentDir, childName := metadb.SplitParentAndName(childDst)
			p.ensureAncestorDirsInDB(ctx, childDst)
			var childParentID string
			if pe, pErr := p.store.GetByPath(ctx, childParentDir); pErr == nil && pe != nil {
				childParentID = pe.ItemID
			}
			pendingDirID, idErr := NewPendingItemID()
			if idErr != nil {
				continue
			}
			cGen, _ := p.store.NextGeneration(ctx)
			_ = p.store.UpsertEntries(ctx, []metadb.Entry{{
				ItemID:     pendingDirID,
				ParentID:   childParentID,
				Path:       childDst,
				Name:       childName,
				IsDir:      true,
				ModTime:    ch.ModTime,
				SyncState:  metadb.SyncDirtyNew,
				Generation: cGen,
			}})
			continue
		}
		_, _ = p.restoreLocalBlobOnly(ctx, ch, childDst)
	}
	_ = p.store.DeleteByID(ctx, trashDir.ItemID)
	p.deletePermCacheSubtree(trashDir.Path)
	p.TriggerSync()
	return nil
}

// moveEntryLocalAware handles file moves touching the local-only (.Trash-<uid>) boundary.
// handled is false when regular move/rename semantics apply.
func (p *Fs) moveEntryLocalAware(ctx context.Context, entry metadb.Entry, dstCanonical string) (*metadb.Entry, bool, error) {
	srcLocal := strings.HasPrefix(entry.ItemID, blobcache.LocalItemPrefix)
	dstLocal := IsLocalOnlyPath(dstCanonical)

	switch {
	case srcLocal && dstLocal:
		res, err := p.renameLocalEntry(ctx, entry, dstCanonical)
		return res, true, err
	case srcLocal:
		res, err := p.restoreLocalEntry(ctx, entry, dstCanonical)
		return res, true, err
	case dstLocal:
		res, err := p.ingestRemoteToLocal(ctx, entry, dstCanonical)
		return res, true, err
	default:
		return nil, false, nil
	}
}

func (p *Fs) renameLocalEntry(ctx context.Context, entry metadb.Entry, dst string) (*metadb.Entry, error) {
	if existing, err := p.store.GetByPath(ctx, dst); err == nil && existing.ItemID != entry.ItemID {
		if existing.IsDir {
			return nil, fs.ErrorIsDir
		}
		_ = p.cache.RemoveBlob(ctx, existing.ItemID)
		_ = p.store.DeleteRemoteTrash(ctx, existing.ItemID)
		_ = p.store.DeleteByID(ctx, existing.ItemID)
	}
	p.ensureAncestorDirsInDB(ctx, dst)
	entry.Path = dst
	_, entry.Name = metadb.SplitParentAndName(dst)
	entry.SyncState = metadb.SyncClean
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{entry}); err != nil {
		return nil, err
	}
	return &entry, nil
}

// ingestRemoteToLocal moves a synced/dirty file into .Trash-<uid>.
// Locally cached files are cloned at disk speed (even offline) and scheduled for
// remote deletion. Uncached remote files are NEVER downloaded: a lightweight local
// reference is stored in remote_trash and the remote item is deleted into OneDrive's
// recycle bin.
func (p *Fs) ingestRemoteToLocal(ctx context.Context, entry metadb.Entry, dst string) (*metadb.Entry, error) {
	itemID, err := newLocalItemID()
	if err != nil {
		return nil, err
	}

	if existing, err := p.store.GetByPath(ctx, dst); err == nil && existing.IsDir {
		return nil, fs.ErrorIsDir
	}

	// Fast path: file is already available locally -> clone blob to trash without network.
	if p.isEntryAvailableLocally(ctx, entry) {
		if rec, cErr := p.cache.CloneBlob(ctx, entry.ItemID, itemID); cErr == nil {
			if existing, err := p.store.GetByPath(ctx, dst); err == nil {
				_ = p.cache.RemoveBlob(ctx, existing.ItemID)
				_ = p.store.DeleteRemoteTrash(ctx, existing.ItemID)
				_ = p.store.DeleteByID(ctx, existing.ItemID)
			}
			p.ensureAncestorDirsInDB(ctx, dst)
			gen, _ := p.store.NextGeneration(ctx)
			_, name := metadb.SplitParentAndName(dst)
			local := metadb.Entry{
				ItemID:       itemID,
				Path:         dst,
				Name:         name,
				Size:         rec.DiskSize,
				ModTime:      entry.ModTime,
				QuickXorHash: rec.QuickXorHash,
				SyncState:    metadb.SyncClean,
				Generation:   gen,
			}
			if err := p.store.UpsertEntries(ctx, []metadb.Entry{local}); err != nil {
				_ = p.cache.RemoveBlob(ctx, itemID)
				return nil, err
			}
			if isRemoteRealItemID(entry.ItemID) && !entry.IsDirty() {
				now := time.Now().UTC()
				remotePath := entry.Path
				if entry.OrigPath != "" {
					remotePath = entry.OrigPath
				}
				if err := p.store.UpsertRemoteTrash(ctx, metadb.RemoteTrashRecord{
					LocalItemID:  itemID,
					RemoteItemID: entry.ItemID,
					RemotePath:   remotePath,
					IsDir:        false,
					TrashedAt:    now,
					ExpiresAt:    now.Add(p.TrashRetention()),
				}); err != nil {
					_ = p.store.DeleteByID(ctx, itemID)
					_ = p.cache.RemoveBlob(ctx, itemID)
					return nil, err
				}
			}
			if err := p.RemoveEntryAsync(ctx, entry.ItemID); err != nil {
				return nil, err
			}
			return &local, nil
		}
	}

	// Uncached remote file: never download just to trash it; keep a remote_trash reference.
	if !isRemoteRealItemID(entry.ItemID) {
		return nil, fs.ErrorObjectNotFound
	}
	if existing, err := p.store.GetByPath(ctx, dst); err == nil {
		_ = p.cache.RemoveBlob(ctx, existing.ItemID)
		_ = p.store.DeleteRemoteTrash(ctx, existing.ItemID)
		_ = p.store.DeleteByID(ctx, existing.ItemID)
	}

	now := time.Now().UTC()
	p.ensureAncestorDirsInDB(ctx, dst)
	gen, _ := p.store.NextGeneration(ctx)
	_, name := metadb.SplitParentAndName(dst)
	local := metadb.Entry{
		ItemID:       itemID,
		Path:         dst,
		Name:         name,
		Size:         entry.Size,
		ModTime:      entry.ModTime,
		QuickXorHash: entry.QuickXorHash,
		SyncState:    metadb.SyncClean,
		Generation:   gen,
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{local}); err != nil {
		return nil, err
	}
	remotePath := entry.Path
	if entry.OrigPath != "" {
		remotePath = entry.OrigPath
	}
	if err := p.store.UpsertRemoteTrash(ctx, metadb.RemoteTrashRecord{
		LocalItemID:  itemID,
		RemoteItemID: entry.ItemID,
		RemotePath:   remotePath,
		IsDir:        false,
		TrashedAt:    now,
		ExpiresAt:    now.Add(p.TrashRetention()),
	}); err != nil {
		_ = p.store.DeleteByID(ctx, itemID)
		return nil, err
	}
	if err := p.RemoveEntryAsync(ctx, entry.ItemID); err != nil {
		return nil, err
	}
	return &local, nil
}

// restoreLocalEntry moves a trash entry back into the synced OneDrive tree.
// Remote-referenced entries restore remotely (re-attaching any matching local blob
// with zero upload and zero download); locally cached or edited entries upload.
func (p *Fs) restoreLocalEntry(ctx context.Context, entry metadb.Entry, dst string) (*metadb.Entry, error) {
	if ref, rErr := p.store.GetRemoteTrash(ctx, entry.ItemID); rErr == nil && ref != nil {
		return p.restoreRemoteTrashFile(ctx, entry, *ref, dst)
	}
	return p.restoreLocalBlobOnly(ctx, entry, dst)
}

func (p *Fs) restoreLocalBlobOnly(ctx context.Context, entry metadb.Entry, dst string) (*metadb.Entry, error) {
	pendingID, err := NewPendingItemID()
	if err != nil {
		return nil, err
	}
	rec, err := p.cache.CloneBlob(ctx, entry.ItemID, pendingID)
	if err != nil {
		return nil, fs.ErrorObjectNotFound
	}
	if existing, gErr := p.store.GetByPath(ctx, dst); gErr == nil && existing.ItemID != pendingID {
		if existing.IsDir {
			_ = p.cache.RemoveBlob(ctx, pendingID)
			return nil, fs.ErrorIsDir
		}
		_ = p.RemoveEntryAsync(ctx, existing.ItemID)
	}

	p.ensureAncestorDirsInDB(ctx, dst)
	gen, _ := p.store.NextGeneration(ctx)
	_, name := metadb.SplitParentAndName(dst)
	restored := metadb.Entry{
		ItemID:       pendingID,
		Path:         dst,
		Name:         name,
		Size:         rec.DiskSize,
		ModTime:      entry.ModTime,
		QuickXorHash: rec.QuickXorHash,
		SyncState:    metadb.SyncDirtyNew,
		Generation:   gen,
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{restored}); err != nil {
		_ = p.cache.RemoveBlob(ctx, pendingID)
		return nil, err
	}
	_ = p.store.DeleteRemoteTrash(ctx, entry.ItemID)
	_ = p.store.DeleteByID(ctx, entry.ItemID)
	_ = p.cache.RemoveBlob(ctx, entry.ItemID)

	p.scheduleImmediateDirty(pendingID)
	return &restored, nil
}

func (p *Fs) attachLocalBlobOrDrop(ctx context.Context, localID, targetID, expectedHash string) {
	if _, err := p.cache.TransferBlob(ctx, localID, targetID, expectedHash); err != nil {
		_ = p.cache.RemoveBlob(ctx, localID)
	}
}

func (p *Fs) restoreRemoteTrashFile(ctx context.Context, entry metadb.Entry, ref metadb.RemoteTrashRecord, dst string) (*metadb.Entry, error) {
	var hasLocalBlob, localBlobMatchesRemote bool
	if rec, _, bErr := p.cache.EnsureFreshBlobHash(ctx, entry.ItemID); bErr == nil {
		// If the cached copy was modified while sitting in Trash, preserve and upload local edits.
		if entry.QuickXorHash != "" && !strings.EqualFold(rec.QuickXorHash, entry.QuickXorHash) {
			return p.restoreLocalBlobOnly(ctx, entry, dst)
		}
		hasLocalBlob = true
		localBlobMatchesRemote = true
	}

	if existing, gErr := p.store.GetByPath(ctx, dst); gErr == nil && existing.ItemID != ref.RemoteItemID {
		if existing.IsDir {
			return nil, fs.ErrorIsDir
		}
		_ = p.RemoveEntryAsync(ctx, existing.ItemID)
	}

	p.ensureAncestorDirsInDB(ctx, dst)
	parentDir, baseName := metadb.SplitParentAndName(dst)
	var parentID string
	if parentDir != "" && parentDir != "-" {
		if pe, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil && pe != nil {
			parentID = pe.ItemID
		}
	}

	gen, _ := p.store.NextGeneration(ctx)
	if tombFound, _ := p.findTombstoneByID(ctx, ref.RemoteItemID); tombFound {
		// Pending delete has not reached OneDrive yet: cancel tombstone directly (works offline!).
		if err := p.store.DeleteTombstone(ctx, ref.RemoteItemID); err != nil {
			return nil, err
		}
		syncSt := metadb.SyncClean
		origPath := ""
		if !strings.EqualFold(dst, ref.RemotePath) {
			syncSt = metadb.SyncDirtyMeta
			origPath = ref.RemotePath
		}
		restored := metadb.Entry{
			ItemID:       ref.RemoteItemID,
			ParentID:     parentID,
			Path:         dst,
			Name:         baseName,
			IsDir:        false,
			Size:         entry.Size,
			ModTime:      entry.ModTime,
			QuickXorHash: entry.QuickXorHash,
			SyncState:    syncSt,
			RemoteHash:   entry.QuickXorHash,
			RemoteSize:   entry.Size,
			OrigPath:     origPath,
			Generation:   gen,
		}
		if err := p.store.UpsertEntries(ctx, []metadb.Entry{restored}); err != nil {
			return nil, err
		}
		if localBlobMatchesRemote {
			p.attachLocalBlobOrDrop(ctx, entry.ItemID, restored.ItemID, restored.QuickXorHash)
		}
		_ = p.store.DeleteRemoteTrash(ctx, entry.ItemID)
		_ = p.store.DeleteByID(ctx, entry.ItemID)
		if syncSt == metadb.SyncDirtyMeta {
			p.scheduleImmediateDirty(restored.ItemID)
		}
		return &restored, nil
	}

	if ancTomb, _ := p.store.HasTombstoneAncestor(ctx, ref.RemotePath, ""); ancTomb {
		// Parent folder purge hasn't run yet, so the file is still live at ref.RemotePath.
		// Queue a server-side move; H-2 defers the parent purge until this move completes.
		restored := metadb.Entry{
			ItemID:       ref.RemoteItemID,
			ParentID:     parentID,
			Path:         dst,
			Name:         baseName,
			IsDir:        false,
			Size:         entry.Size,
			ModTime:      entry.ModTime,
			QuickXorHash: entry.QuickXorHash,
			SyncState:    metadb.SyncDirtyMeta,
			RemoteHash:   entry.QuickXorHash,
			RemoteSize:   entry.Size,
			OrigPath:     ref.RemotePath,
			Generation:   gen,
		}
		if err := p.store.UpsertEntries(ctx, []metadb.Entry{restored}); err != nil {
			return nil, err
		}
		if localBlobMatchesRemote {
			p.attachLocalBlobOrDrop(ctx, entry.ItemID, restored.ItemID, restored.QuickXorHash)
		}
		_ = p.store.DeleteRemoteTrash(ctx, entry.ItemID)
		_ = p.store.DeleteByID(ctx, entry.ItemID)
		p.scheduleImmediateDirty(restored.ItemID)
		return &restored, nil
	}

	// Already deleted into OneDrive's recycle bin: restore remotely (falling back to local upload if unavailable).
	upstream, online, _ := p.state()
	if !online || upstream == nil {
		if hasLocalBlob {
			return p.restoreLocalBlobOnly(ctx, entry, dst)
		}
		return nil, syscall.ENETUNREACH
	}
	restorer := p.getRemoteRestorer()
	if restorer == nil {
		if hasLocalBlob {
			return p.restoreLocalBlobOnly(ctx, entry, dst)
		}
		return nil, syscall.EOPNOTSUPP
	}
	if err := p.ensureRemoteAncestorsSynced(ctx, upstream, dst); err != nil {
		if hasLocalBlob && (errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EOPNOTSUPP)) {
			return p.restoreLocalBlobOnly(ctx, entry, dst)
		}
		return nil, err
	}
	targetParentID := ""
	if parentDir != "" && parentDir != "-" {
		if pe, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil && isRemoteRealItemID(pe.ItemID) {
			targetParentID = pe.ItemID
		}
	}
	restoredMeta, rErr := restorer.RestoreItem(ctx, ref.RemoteItemID, targetParentID, baseName)
	if isRemoteNotFound(rErr) {
		if hasLocalBlob {
			_ = p.store.DeleteRemoteTrash(ctx, entry.ItemID)
			return p.restoreLocalBlobOnly(ctx, entry, dst)
		}
		p.CleanupRemoteTrashRef(ctx, entry.ItemID)
		return nil, fs.ErrorObjectNotFound
	}
	if hasLocalBlob && (errors.Is(rErr, syscall.EOPNOTSUPP) || errors.Is(rErr, syscall.ENETUNREACH)) {
		return p.restoreLocalBlobOnly(ctx, entry, dst)
	}
	if rErr != nil {
		return nil, rErr
	}
	if restoredMeta == nil {
		restoredMeta = &metadb.Entry{}
	}
	newID := restoredMeta.ItemID
	if newID == "" {
		newID = ref.RemoteItemID
	}
	sz := restoredMeta.Size
	if sz == 0 && entry.Size > 0 {
		sz = entry.Size
	}
	mt := restoredMeta.ModTime
	if mt.IsZero() {
		mt = entry.ModTime
	}
	qxh := restoredMeta.QuickXorHash
	if qxh == "" {
		qxh = entry.QuickXorHash
	}
	restored := metadb.Entry{
		ItemID:       newID,
		ParentID:     parentID,
		Path:         dst,
		Name:         baseName,
		IsDir:        false,
		Size:         sz,
		ModTime:      mt,
		QuickXorHash: qxh,
		ETag:         restoredMeta.ETag,
		SyncState:    metadb.SyncClean,
		RemoteHash:   qxh,
		RemoteSize:   sz,
		Generation:   gen,
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{restored}); err != nil {
		return nil, err
	}
	if localBlobMatchesRemote {
		p.attachLocalBlobOrDrop(ctx, entry.ItemID, restored.ItemID, restored.QuickXorHash)
	}
	_ = p.store.DeleteRemoteTrash(ctx, entry.ItemID)
	_ = p.store.DeleteByID(ctx, entry.ItemID)
	return &restored, nil
}

func (p *Fs) findTombstoneByID(ctx context.Context, itemID string) (bool, error) {
	tombs, err := p.store.ListTombstones(ctx)
	if err != nil {
		return false, err
	}
	for _, t := range tombs {
		if t.ItemID == itemID {
			return true, nil
		}
	}
	return false, nil
}

// PruneExpiredRemoteTrash clears expired remote_trash references. Uncached
// remote-only placeholders (and matching .trashinfo files) are deleted; locally
// cached files keep their trash entry, blob, and .trashinfo so restoring later
// can still fall back to re-uploading them.
func (p *Fs) PruneExpiredRemoteTrash(ctx context.Context) (int, error) {
	expired, err := p.store.ListExpiredRemoteTrash(ctx, time.Now().UTC())
	if err != nil {
		return 0, err
	}
	var dirs []metadb.RemoteTrashRecord
	pruned := 0
	for _, rec := range expired {
		if rec.IsDir {
			dirs = append(dirs, rec)
			continue
		}
		_ = p.store.DeleteRemoteTrash(ctx, rec.LocalItemID)
		entry, gErr := p.store.GetByID(ctx, rec.LocalItemID)
		if gErr != nil || entry == nil {
			continue
		}
		if p.cache.HasValidBlob(ctx, rec.LocalItemID, "") {
			continue
		}
		p.deleteTrashEntryAndInfo(ctx, entry)
		pruned++
	}
	// Process directories deepest-first so empty child dirs are removed before checking parents.
	sort.Slice(dirs, func(i, j int) bool {
		return len(dirs[i].RemotePath) > len(dirs[j].RemotePath)
	})
	for _, rec := range dirs {
		_ = p.store.DeleteRemoteTrash(ctx, rec.LocalItemID)
		entry, gErr := p.store.GetByID(ctx, rec.LocalItemID)
		if gErr != nil || entry == nil {
			continue
		}
		if children, cErr := p.store.ListChildren(ctx, entry.Path); cErr == nil && len(children) == 0 {
			p.deleteTrashEntryAndInfo(ctx, entry)
			pruned++
		}
	}
	return pruned, nil
}

// CleanupRemoteTrashRef removes a local remote-trash placeholder entry, its remote_trash
// row, and (for top-level .Trash-<uid>/files/<name> items) its matching .trashinfo file.
func (p *Fs) CleanupRemoteTrashRef(ctx context.Context, localItemID string) {
	entry, gErr := p.store.GetByID(ctx, localItemID)
	_ = p.store.DeleteRemoteTrash(ctx, localItemID)
	if gErr != nil || entry == nil {
		return
	}
	p.deleteTrashEntryAndInfo(ctx, entry)
}

func (p *Fs) deleteTrashEntryAndInfo(ctx context.Context, entry *metadb.Entry) {
	if entry == nil {
		return
	}
	_ = p.store.DeleteByID(ctx, entry.ItemID)
	et := fs.EntryObject
	if entry.IsDir {
		et = fs.EntryDirectory
	}
	p.NotifyVFS(entry.Path, et)

	// Remove matching .Trash-<uid>/info/<name>.trashinfo when cleaning a top-level trashed item.
	parts := strings.Split(entry.Path, "/")
	if len(parts) == 3 && IsLocalOnlyPath(parts[0]) && strings.EqualFold(parts[1], "files") && parts[2] != "" {
		infoPath := parts[0] + "/info/" + parts[2] + ".trashinfo"
		if infoEntry, iErr := p.store.GetByPath(ctx, infoPath); iErr == nil && infoEntry != nil {
			_ = p.cache.RemoveBlob(ctx, infoEntry.ItemID)
			_ = p.store.DeleteByID(ctx, infoEntry.ItemID)
			p.NotifyVFS(infoPath, fs.EntryObject)
		}
	}
}

func (p *Fs) pruneRemoteTrashSubtreePreserveBlobs(ctx context.Context, dirPath string) {
	subtree, err := p.store.ListSubtree(ctx, dirPath)
	if err != nil {
		return
	}
	var dirs []metadb.Entry
	prefix := strings.ToLower(dirPath) + "/"
	for _, ch := range subtree {
		if ch.IsDir {
			dirs = append(dirs, ch)
			continue
		}
		if !strings.HasPrefix(strings.ToLower(ch.Path), prefix) {
			continue
		}
		_ = p.store.DeleteRemoteTrash(ctx, ch.ItemID)
		if !p.cache.HasValidBlob(ctx, ch.ItemID, "") {
			p.deleteTrashEntryAndInfo(ctx, &ch)
		}
	}
	sort.Slice(dirs, func(i, j int) bool {
		return len(dirs[i].Path) > len(dirs[j].Path)
	})
	for _, d := range dirs {
		_ = p.store.DeleteRemoteTrash(ctx, d.ItemID)
		if children, cErr := p.store.ListChildren(ctx, d.Path); cErr == nil && len(children) == 0 {
			p.deleteTrashEntryAndInfo(ctx, &d)
		}
	}
}

// ReconcileRemoteRestoredFromTrash handles a previously trashed remote item that
// reappeared live on OneDrive (e.g. restored via the web UI). Matching local blobs
// are transferred onto the live remoteItemID with zero download; uncached remote
// placeholders (and their .trashinfo) are removed, while local-only files in a
// trashed directory are preserved.
func (p *Fs) ReconcileRemoteRestoredFromTrash(ctx context.Context, localItemID, remoteItemID, remoteQuickXorHash string) {
	entry, gErr := p.store.GetByID(ctx, localItemID)
	_ = p.store.DeleteRemoteTrash(ctx, localItemID)
	if gErr != nil || entry == nil {
		return
	}
	if !entry.IsDir {
		if p.cache.HasValidBlob(ctx, localItemID, "") {
			p.attachLocalBlobOrDrop(ctx, localItemID, remoteItemID, remoteQuickXorHash)
		}
		p.deleteTrashEntryAndInfo(ctx, entry)
		return
	}
	subtree, err := p.store.ListSubtree(ctx, entry.Path)
	if err != nil {
		p.deleteTrashEntryAndInfo(ctx, entry)
		return
	}
	prefix := strings.ToLower(entry.Path) + "/"
	hasLocalOnly := false
	var remoteRefFiles []metadb.Entry
	var dirs []metadb.Entry
	for _, ch := range subtree {
		if strings.EqualFold(ch.Path, entry.Path) {
			continue
		}
		if !strings.HasPrefix(strings.ToLower(ch.Path), prefix) {
			continue
		}
		if ch.IsDir {
			dirs = append(dirs, ch)
			continue
		}
		if chRef, rErr := p.store.GetRemoteTrash(ctx, ch.ItemID); rErr == nil && chRef != nil {
			if p.cache.HasValidBlob(ctx, ch.ItemID, "") {
				p.attachLocalBlobOrDrop(ctx, ch.ItemID, chRef.RemoteItemID, ch.QuickXorHash)
			}
			remoteRefFiles = append(remoteRefFiles, ch)
		} else {
			hasLocalOnly = true
		}
	}
	if !hasLocalOnly {
		for _, ch := range remoteRefFiles {
			_ = p.cache.RemoveBlob(ctx, ch.ItemID)
		}
		p.deleteTrashEntryAndInfo(ctx, entry)
		return
	}
	for _, ch := range remoteRefFiles {
		_ = p.cache.RemoveBlob(ctx, ch.ItemID)
		_ = p.store.DeleteRemoteTrash(ctx, ch.ItemID)
		_ = p.store.DeleteByID(ctx, ch.ItemID)
	}
	sort.Slice(dirs, func(i, j int) bool {
		return len(dirs[i].Path) > len(dirs[j].Path)
	})
	for _, d := range dirs {
		if children, cErr := p.store.ListChildren(ctx, d.Path); cErr == nil && len(children) == 0 {
			_ = p.store.DeleteRemoteTrash(ctx, d.ItemID)
			_ = p.store.DeleteByID(ctx, d.ItemID)
		}
	}
}
