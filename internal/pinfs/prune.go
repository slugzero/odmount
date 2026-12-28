package pinfs

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"syscall"

	"github.com/rclone/rclone/fs"

	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/pkg/ipc"
)

const maxPruneResponseItems = 500

// PruneRemoteSuppressed previews or deletes remote OneDrive copies of entries that
// are currently upload-suppressed (root-owned while --sync-root-files=false, or
// matched by .odignore). Locally cached copies are rebound to local:<hex> SyncClean
// so they keep working locally and remain eviction-immune. Uncached remote-only
// files are skipped unless req.IncludeUncached is true.
func (p *Fs) PruneRemoteSuppressed(ctx context.Context, req ipc.PruneRemoteRequest) (ipc.PruneRemoteResponse, error) {
	return p.PruneRemoteSuppressedWithProgress(ctx, req, nil)
}

// PruneRemoteSuppressedWithProgress runs PruneRemoteSuppressed while invoking onProgress
// after each processed item. When req.Apply && req.IncludeUncached, top-most pure-uncached
// suppressed directories are purged in a single OneDrive Purge call.
func (p *Fs) PruneRemoteSuppressedWithProgress(
	ctx context.Context,
	req ipc.PruneRemoteRequest,
	onProgress func(item ipc.PruneRemoteItem, done, total int),
) (ipc.PruneRemoteResponse, error) {
	only := strings.ToLower(strings.TrimSpace(req.Only))
	if only == "" {
		only = "all"
	}
	if only != "all" && only != "ignored" && only != "root" {
		return ipc.PruneRemoteResponse{}, fmt.Errorf("invalid filter %q (expected all, ignored, or root)", req.Only)
	}
	if req.Detach && req.IncludeUncached {
		return ipc.PruneRemoteResponse{}, fmt.Errorf("cannot combine detach and include_uncached")
	}

	var upstream fs.Fs
	if req.Apply {
		var online bool
		upstream, online, _ = p.state()
		if !online || upstream == nil {
			return ipc.PruneRemoteResponse{}, syscall.ENETUNREACH
		}
	}

	relPath := metadb.NormalizePath(req.Path)
	entries, err := p.store.ListSubtree(ctx, relPath)
	if err != nil {
		return ipc.PruneRemoteResponse{}, err
	}

	type candidate struct {
		entry  metadb.Entry
		reason string
		cached bool
	}

	var (
		fileCands []candidate
		dirCands  []candidate
		// Track directories that still contain at least one non-deleted child
		// (unmatched remote item or skipped uncached file) so we don't Purge them.
		hasKeptRemoteChild = make(map[string]bool)
		// Track directories that contain at least one locally cached file we keep.
		hasCachedLocalChild = make(map[string]bool)
	)

	markAncestors := func(dst map[string]bool, pth string) {
		for {
			parent, _ := metadb.SplitParentAndName(pth)
			if parent == "" || parent == "-" {
				return
			}
			key := strings.ToLower(parent)
			if dst[key] {
				return
			}
			dst[key] = true
			pth = parent
		}
	}

	matchReason := func(e metadb.Entry) string {
		isRoot := p.IsBlockedRootEntry(e)
		isIgn := p.IsIgnoredEntry(e)
		switch only {
		case "ignored":
			if isIgn {
				return "ignored"
			}
			return ""
		case "root":
			if isRoot {
				return "root"
			}
			return ""
		default:
			if isRoot && isIgn {
				return "root,ignored"
			}
			if isIgn {
				return "ignored"
			}
			if isRoot {
				return "root"
			}
			return ""
		}
	}

	for _, e := range entries {
		if e.Path == "" || !isRemoteRealItemID(e.ItemID) {
			continue
		}
		if !e.IsDir && (IsIgnoreFileName(e.Name) || IsPermMetaName(e.Name)) {
			markAncestors(hasKeptRemoteChild, e.Path)
			continue
		}
		reason := matchReason(e)
		if reason == "" {
			if !e.IsDir {
				markAncestors(hasKeptRemoteChild, e.Path)
			}
			continue
		}
		if e.IsDir {
			dirCands = append(dirCands, candidate{entry: e, reason: reason})
			continue
		}
		cached := p.isEntryAvailableLocally(ctx, e)
		fileCands = append(fileCands, candidate{entry: e, reason: reason, cached: cached})
		if cached {
			markAncestors(hasCachedLocalChild, e.Path)
		} else if req.Detach {
			markAncestors(hasCachedLocalChild, e.Path)
		} else if !req.IncludeUncached {
			markAncestors(hasKeptRemoteChild, e.Path)
		}
	}

	// Identify top-most pure-uncached suppressed dirs when applying with IncludeUncached,
	// so each whole directory tree is purged in one OneDrive Purge call.
	var purePurgeDirs []candidate
	purePurgeSet := make(map[string]bool)
	isUnderPurePurge := func(pth string) bool {
		if len(purePurgeSet) == 0 {
			return false
		}
		cur := pth
		for {
			parent, _ := metadb.SplitParentAndName(cur)
			if parent == "" || parent == "-" {
				return false
			}
			if purePurgeSet[strings.ToLower(parent)] {
				return true
			}
			cur = parent
		}
	}

	if req.Apply && req.IncludeUncached && len(dirCands) > 0 {
		sortedTopDown := make([]candidate, len(dirCands))
		copy(sortedTopDown, dirCands)
		sort.Slice(sortedTopDown, func(i, j int) bool {
			return len(sortedTopDown[i].entry.Path) < len(sortedTopDown[j].entry.Path)
		})
		for _, c := range sortedTopDown {
			dirKey := strings.ToLower(c.entry.Path)
			if hasKeptRemoteChild[dirKey] || hasCachedLocalChild[dirKey] {
				continue
			}
			if isUnderPurePurge(c.entry.Path) {
				continue
			}
			purePurgeSet[dirKey] = true
			purePurgeDirs = append(purePurgeDirs, c)
		}
	}

	remainingFiles := fileCands
	remainingDirs := dirCands
	if len(purePurgeSet) > 0 {
		remainingFiles = make([]candidate, 0, len(fileCands))
		for _, c := range fileCands {
			if !isUnderPurePurge(c.entry.Path) {
				remainingFiles = append(remainingFiles, c)
			}
		}
		remainingDirs = make([]candidate, 0, len(dirCands))
		for _, c := range dirCands {
			dirKey := strings.ToLower(c.entry.Path)
			if purePurgeSet[dirKey] || isUnderPurePurge(c.entry.Path) {
				continue
			}
			remainingDirs = append(remainingDirs, c)
		}
	}

	eligibleDirs := 0
	for _, c := range remainingDirs {
		if !hasKeptRemoteChild[strings.ToLower(c.entry.Path)] {
			eligibleDirs++
		}
	}
	total := len(purePurgeDirs) + len(remainingFiles) + eligibleDirs
	done := 0

	resp := ipc.PruneRemoteResponse{
		Applied: req.Apply,
		Items:   make([]ipc.PruneRemoteItem, 0, min(total, maxPruneResponseItems)),
	}
	emitItem := func(it ipc.PruneRemoteItem) {
		done++
		if onProgress != nil {
			onProgress(it, done, total)
		}
		if len(resp.Items) >= maxPruneResponseItems {
			resp.Truncated = true
			return
		}
		resp.Items = append(resp.Items, it)
	}

	// Fast path: purge top-most pure-uncached suppressed directories in a single Purge call each.
	if len(purePurgeDirs) > 0 {
		// Pre-index descendants for fast metadb cleanup after each Purge.
		descendantsByRoot := make(map[string][]metadb.Entry, len(purePurgeDirs))
		for _, c := range fileCands {
			cur := c.entry.Path
			for {
				parent, _ := metadb.SplitParentAndName(cur)
				if parent == "" || parent == "-" {
					break
				}
				pk := strings.ToLower(parent)
				if purePurgeSet[pk] {
					descendantsByRoot[pk] = append(descendantsByRoot[pk], c.entry)
					break
				}
				cur = parent
			}
		}
		for _, c := range dirCands {
			cur := c.entry.Path
			for {
				parent, _ := metadb.SplitParentAndName(cur)
				if parent == "" || parent == "-" {
					break
				}
				pk := strings.ToLower(parent)
				if purePurgeSet[pk] {
					descendantsByRoot[pk] = append(descendantsByRoot[pk], c.entry)
					break
				}
				cur = parent
			}
		}

		for _, c := range purePurgeDirs {
			if err := ctx.Err(); err != nil {
				p.InvalidatePendingPinCount()
				return resp, err
			}
			dirKey := strings.ToLower(c.entry.Path)
			desc := descendantsByRoot[dirKey]
			var subSize int64
			subFiles := 0
			subDirs := 0
			for _, d := range desc {
				if d.IsDir {
					subDirs++
				} else {
					subFiles++
					subSize += d.Size
				}
			}
			resp.MatchedCount += 1 + subFiles + subDirs
			resp.MatchedBytes += subSize
			resp.UncachedCount += subFiles

			remotePath := c.entry.EffectiveRemotePath()
			if err := p.purgeRemoteDir(ctx, upstream, remotePath); err != nil {
				resp.ErrorCount++
				markAncestors(hasKeptRemoteChild, c.entry.Path)
				emitItem(ipc.PruneRemoteItem{
					Path:   c.entry.Path,
					IsDir:  true,
					Size:   subSize,
					Reason: c.reason,
					Cached: false,
					Action: "error",
					Error:  err.Error(),
				})
				continue
			}

			// Remove descendants child-before-parent, then the purged root directory.
			sort.Slice(desc, func(i, j int) bool {
				return len(desc[i].Path) > len(desc[j].Path)
			})
			for _, d := range desc {
				p.clearDirtySchedule(d.ItemID)
				if dErr := p.store.DeleteByID(ctx, d.ItemID); dErr != nil {
					resp.ErrorCount++
					continue
				}
				if d.IsDir {
					resp.DeletedDirs++
					p.NotifyVFS(d.Path, fs.EntryDirectory)
				} else {
					resp.DeletedFiles++
					p.NotifyVFS(d.Path, fs.EntryObject)
				}
			}
			if dErr := p.store.DeleteByID(ctx, c.entry.ItemID); dErr != nil {
				resp.ErrorCount++
				emitItem(ipc.PruneRemoteItem{
					Path:   c.entry.Path,
					IsDir:  true,
					Size:   subSize,
					Reason: c.reason,
					Cached: false,
					Action: "error",
					Error:  dErr.Error(),
				})
				continue
			}
			resp.DeletedDirs++
			p.NotifyVFS(c.entry.Path, fs.EntryDirectory)
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				IsDir:  true,
				Size:   subSize,
				Reason: c.reason,
				Cached: false,
				Action: "deleted",
			})
		}
	}

	for _, c := range remainingFiles {
		if err := ctx.Err(); err != nil {
			if req.Apply {
				p.InvalidatePendingPinCount()
			}
			return resp, err
		}
		resp.MatchedCount++
		resp.MatchedBytes += c.entry.Size
		if c.cached {
			resp.CachedCount++
		} else {
			resp.UncachedCount++
		}

		if !req.Apply {
			action := "keep_local"
			if !c.cached {
				if req.Detach {
					action = "detach_remote"
				} else if req.IncludeUncached {
					action = "delete_remote"
				} else {
					action = "skip_uncached"
					resp.SkippedUncached++
				}
			}
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				Size:   c.entry.Size,
				Reason: c.reason,
				Cached: c.cached,
				Action: action,
			})
			continue
		}

		if !c.cached && !req.IncludeUncached && !req.Detach {
			resp.SkippedUncached++
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				Size:   c.entry.Size,
				Reason: c.reason,
				Cached: false,
				Action: "skip_uncached",
			})
			continue
		}

		if !c.cached && req.Detach {
			rc, fErr := p.fetchRemoteStreamWithSource(ctx, c.entry, "detach")
			if fErr != nil {
				resp.ErrorCount++
				markAncestors(hasKeptRemoteChild, c.entry.Path)
				emitItem(ipc.PruneRemoteItem{
					Path:   c.entry.Path,
					Size:   c.entry.Size,
					Reason: c.reason,
					Cached: false,
					Action: "error",
					Error:  fErr.Error(),
				})
				continue
			}
			_, pErr := p.cache.PutStream(ctx, c.entry.ItemID, rc, c.entry.Size, c.entry.QuickXorHash)
			_ = rc.Close()
			if pErr != nil {
				resp.ErrorCount++
				markAncestors(hasKeptRemoteChild, c.entry.Path)
				emitItem(ipc.PruneRemoteItem{
					Path:   c.entry.Path,
					Size:   c.entry.Size,
					Reason: c.reason,
					Cached: false,
					Action: "error",
					Error:  pErr.Error(),
				})
				continue
			}
			resp.HydratedFiles++
			c.cached = true
		}

		remotePath := c.entry.EffectiveRemotePath()
		if err := p.deleteRemoteFileIfMatches(ctx, upstream, remotePath, c.entry.ItemID); err != nil {
			resp.ErrorCount++
			markAncestors(hasKeptRemoteChild, c.entry.Path)
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				Size:   c.entry.Size,
				Reason: c.reason,
				Cached: c.cached,
				Action: "error",
				Error:  err.Error(),
			})
			continue
		}

		resp.DeletedFiles++
		if c.cached {
			newID, idErr := newLocalItemID()
			if idErr != nil {
				resp.ErrorCount++
				emitItem(ipc.PruneRemoteItem{
					Path:   c.entry.Path,
					Size:   c.entry.Size,
					Reason: c.reason,
					Cached: true,
					Action: "error",
					Error:  idErr.Error(),
				})
				continue
			}
			p.clearDirtySchedule(c.entry.ItemID)
			localEntry := c.entry
			localEntry.ItemID = newID
			localEntry.RemotePath = ""
			localEntry.RemoteHash = ""
			localEntry.RemoteSize = 0
			localEntry.ETag = ""
			localEntry.OrigPath = ""
			localEntry.SyncState = metadb.SyncClean
			if rErr := p.store.RebindItemID(ctx, c.entry.ItemID, localEntry); rErr != nil {
				resp.ErrorCount++
				emitItem(ipc.PruneRemoteItem{
					Path:   c.entry.Path,
					Size:   c.entry.Size,
					Reason: c.reason,
					Cached: true,
					Action: "error",
					Error:  rErr.Error(),
				})
				continue
			}
			resp.KeptLocalFiles++
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				Size:   c.entry.Size,
				Reason: c.reason,
				Cached: true,
				Action: "keep_local",
			})
		} else {
			p.clearDirtySchedule(c.entry.ItemID)
			if dErr := p.store.DeleteByID(ctx, c.entry.ItemID); dErr != nil {
				resp.ErrorCount++
				emitItem(ipc.PruneRemoteItem{
					Path:   c.entry.Path,
					Size:   c.entry.Size,
					Reason: c.reason,
					Cached: false,
					Action: "error",
					Error:  dErr.Error(),
				})
				continue
			}
			p.NotifyVFS(c.entry.Path, fs.EntryObject)
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				Size:   c.entry.Size,
				Reason: c.reason,
				Cached: false,
				Action: "deleted",
			})
		}
	}

	// Process remaining suppressed directories bottom-up so children are cleaned before parents.
	sort.Slice(remainingDirs, func(i, j int) bool {
		return len(remainingDirs[i].entry.Path) > len(remainingDirs[j].entry.Path)
	})
	for _, c := range remainingDirs {
		if err := ctx.Err(); err != nil {
			if req.Apply {
				p.InvalidatePendingPinCount()
			}
			return resp, err
		}
		dirKey := strings.ToLower(c.entry.Path)
		if hasKeptRemoteChild[dirKey] {
			continue
		}
		resp.MatchedCount++
		keepDirLocal := hasCachedLocalChild[dirKey]
		if !req.Apply {
			action := "delete_remote"
			if keepDirLocal {
				action = "keep_local"
			}
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				IsDir:  true,
				Reason: c.reason,
				Cached: keepDirLocal,
				Action: action,
			})
			continue
		}

		remotePath := c.entry.EffectiveRemotePath()
		if err := p.purgeRemoteDir(ctx, upstream, remotePath); err != nil {
			resp.ErrorCount++
			markAncestors(hasKeptRemoteChild, c.entry.Path)
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				IsDir:  true,
				Reason: c.reason,
				Cached: keepDirLocal,
				Action: "error",
				Error:  err.Error(),
			})
			continue
		}
		resp.DeletedDirs++
		if keepDirLocal {
			newID, idErr := newLocalItemID()
			if idErr == nil {
				localDir := c.entry
				localDir.ItemID = newID
				localDir.RemotePath = ""
				localDir.RemoteHash = ""
				localDir.RemoteSize = 0
				localDir.ETag = ""
				localDir.OrigPath = ""
				localDir.SyncState = metadb.SyncClean
				if rErr := p.store.RebindItemID(ctx, c.entry.ItemID, localDir); rErr != nil {
					resp.ErrorCount++
					emitItem(ipc.PruneRemoteItem{
						Path:   c.entry.Path,
						IsDir:  true,
						Reason: c.reason,
						Cached: true,
						Action: "error",
						Error:  rErr.Error(),
					})
					continue
				}
			}
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				IsDir:  true,
				Reason: c.reason,
				Cached: true,
				Action: "keep_local",
			})
		} else {
			if dErr := p.store.DeleteByID(ctx, c.entry.ItemID); dErr != nil {
				resp.ErrorCount++
				emitItem(ipc.PruneRemoteItem{
					Path:   c.entry.Path,
					IsDir:  true,
					Reason: c.reason,
					Cached: false,
					Action: "error",
					Error:  dErr.Error(),
				})
				continue
			}
			p.NotifyVFS(c.entry.Path, fs.EntryDirectory)
			emitItem(ipc.PruneRemoteItem{
				Path:   c.entry.Path,
				IsDir:  true,
				Reason: c.reason,
				Cached: false,
				Action: "deleted",
			})
		}
	}

	if req.Apply {
		p.InvalidatePendingPinCount()
	}
	return resp, nil
}
