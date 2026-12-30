package metadb

import (
	"context"
	"errors"
	"time"

	"github.com/SlugZero/odmount/internal/profiler"
)

// WrapProfiled wraps inner with per-method latency and outcome recording when prof is active.
// If prof is nil, inner is returned directly.
func WrapProfiled(inner Store, prof *profiler.Profiler) Store {
	if prof == nil || inner == nil {
		return inner
	}
	return &profiledStore{inner: inner, prof: prof}
}

type profiledStore struct {
	inner Store
	prof  *profiler.Profiler
}

var _ Store = (*profiledStore)(nil)

func (w *profiledStore) record(op string, isWrite bool, start time.Time, err error) {
	w.prof.RecordDB(op, isWrite, time.Since(start), errors.Is(err, ErrNotFound), err)
}

func (w *profiledStore) GetByPath(ctx context.Context, relPath string) (*Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.GetByPath(ctx, relPath)
	}
	start := time.Now()
	v, err := w.inner.GetByPath(ctx, relPath)
	w.record("GetByPath", false, start, err)
	return v, err
}

func (w *profiledStore) GetByRemotePath(ctx context.Context, remotePath string) (*Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.GetByRemotePath(ctx, remotePath)
	}
	start := time.Now()
	v, err := w.inner.GetByRemotePath(ctx, remotePath)
	w.record("GetByRemotePath", false, start, err)
	return v, err
}

func (w *profiledStore) LookupChild(ctx context.Context, childPath, linkPath string) (*Entry, *Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.LookupChild(ctx, childPath, linkPath)
	}
	start := time.Now()
	direct, link, err := w.inner.LookupChild(ctx, childPath, linkPath)
	recErr := err
	if recErr == nil && direct == nil && link == nil {
		recErr = ErrNotFound
	}
	w.record("LookupChild", false, start, recErr)
	return direct, link, err
}

func (w *profiledStore) GetByID(ctx context.Context, itemID string) (*Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.GetByID(ctx, itemID)
	}
	start := time.Now()
	v, err := w.inner.GetByID(ctx, itemID)
	w.record("GetByID", false, start, err)
	return v, err
}

func (w *profiledStore) GetEntryWithBlobByID(ctx context.Context, itemID string) (*Entry, *BlobRecord, error) {
	if !w.prof.Enabled() {
		return w.inner.GetEntryWithBlobByID(ctx, itemID)
	}
	start := time.Now()
	e, b, err := w.inner.GetEntryWithBlobByID(ctx, itemID)
	w.record("GetEntryWithBlobByID", false, start, err)
	return e, b, err
}

func (w *profiledStore) ListChildren(ctx context.Context, dirPath string) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListChildren(ctx, dirPath)
	}
	start := time.Now()
	v, err := w.inner.ListChildren(ctx, dirPath)
	w.record("ListChildren", false, start, err)
	return v, err
}

func (w *profiledStore) ListChildrenWithBlobs(ctx context.Context, dirPath string, linkSuffix string) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListChildrenWithBlobs(ctx, dirPath, linkSuffix)
	}
	start := time.Now()
	v, err := w.inner.ListChildrenWithBlobs(ctx, dirPath, linkSuffix)
	w.record("ListChildrenWithBlobs", false, start, err)
	return v, err
}

func (w *profiledStore) ListSubtree(ctx context.Context, rootPath string) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListSubtree(ctx, rootPath)
	}
	start := time.Now()
	v, err := w.inner.ListSubtree(ctx, rootPath)
	w.record("ListSubtree", false, start, err)
	return v, err
}

func (w *profiledStore) UpsertEntries(ctx context.Context, entries []Entry) error {
	if !w.prof.Enabled() {
		return w.inner.UpsertEntries(ctx, entries)
	}
	start := time.Now()
	err := w.inner.UpsertEntries(ctx, entries)
	w.record("UpsertEntries", true, start, err)
	return err
}

func (w *profiledStore) CreateEntryWithBlob(ctx context.Context, entry Entry, blob BlobRecord) error {
	if !w.prof.Enabled() {
		return w.inner.CreateEntryWithBlob(ctx, entry, blob)
	}
	start := time.Now()
	err := w.inner.CreateEntryWithBlob(ctx, entry, blob)
	w.record("CreateEntryWithBlob", true, start, err)
	return err
}

func (w *profiledStore) UpdateEntrySize(ctx context.Context, itemID string, size int64, markDirtyContent bool) error {
	if !w.prof.Enabled() {
		return w.inner.UpdateEntrySize(ctx, itemID, size, markDirtyContent)
	}
	start := time.Now()
	err := w.inner.UpdateEntrySize(ctx, itemID, size, markDirtyContent)
	w.record("UpdateEntrySize", true, start, err)
	return err
}

func (w *profiledStore) UpdateEntryModTime(ctx context.Context, itemID string, modTime time.Time, allowDirtyMeta bool) (*Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.UpdateEntryModTime(ctx, itemID, modTime, allowDirtyMeta)
	}
	start := time.Now()
	v, err := w.inner.UpdateEntryModTime(ctx, itemID, modTime, allowDirtyMeta)
	w.record("UpdateEntryModTime", true, start, err)
	return v, err
}

func (w *profiledStore) UpdateEntryPermissions(ctx context.Context, itemID string, permMode uint32, permOwner, permGroup string, updatedAtNs int64) (*Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.UpdateEntryPermissions(ctx, itemID, permMode, permOwner, permGroup, updatedAtNs)
	}
	start := time.Now()
	v, err := w.inner.UpdateEntryPermissions(ctx, itemID, permMode, permOwner, permGroup, updatedAtNs)
	w.record("UpdateEntryPermissions", true, start, err)
	return v, err
}

func (w *profiledStore) ListPermissionOverrides(ctx context.Context) ([]PermOverride, error) {
	if !w.prof.Enabled() {
		return w.inner.ListPermissionOverrides(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListPermissionOverrides(ctx)
	w.record("ListPermissionOverrides", false, start, err)
	return v, err
}

func (w *profiledStore) ListIgnoreFiles(ctx context.Context) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListIgnoreFiles(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListIgnoreFiles(ctx)
	w.record("ListIgnoreFiles", false, start, err)
	return v, err
}

func (w *profiledStore) FinalizeWriterClose(ctx context.Context, itemID string, size int64, writeModTime time.Time, updateModTime bool, isLocalOnly bool) (*Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.FinalizeWriterClose(ctx, itemID, size, writeModTime, updateModTime, isLocalOnly)
	}
	start := time.Now()
	v, err := w.inner.FinalizeWriterClose(ctx, itemID, size, writeModTime, updateModTime, isLocalOnly)
	w.record("FinalizeWriterClose", true, start, err)
	return v, err
}

func (w *profiledStore) MarkEntryTruncated(ctx context.Context, itemID string, modTime time.Time, emptyQuickXorHash string, bumpGeneration bool) (*Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.MarkEntryTruncated(ctx, itemID, modTime, emptyQuickXorHash, bumpGeneration)
	}
	start := time.Now()
	v, err := w.inner.MarkEntryTruncated(ctx, itemID, modTime, emptyQuickXorHash, bumpGeneration)
	w.record("MarkEntryTruncated", true, start, err)
	return v, err
}

func (w *profiledStore) MarkEntryDirtyContent(ctx context.Context, itemID string) error {
	if !w.prof.Enabled() {
		return w.inner.MarkEntryDirtyContent(ctx, itemID)
	}
	start := time.Now()
	err := w.inner.MarkEntryDirtyContent(ctx, itemID)
	w.record("MarkEntryDirtyContent", true, start, err)
	return err
}

func (w *profiledStore) RecordHydratedRemoteMeta(ctx context.Context, itemID string, size int64, quickXorHash string, markDirtyContent bool) (*Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.RecordHydratedRemoteMeta(ctx, itemID, size, quickXorHash, markDirtyContent)
	}
	start := time.Now()
	v, err := w.inner.RecordHydratedRemoteMeta(ctx, itemID, size, quickXorHash, markDirtyContent)
	w.record("RecordHydratedRemoteMeta", true, start, err)
	return v, err
}

func (w *profiledStore) RenameEntry(ctx context.Context, itemID, newParentID, newPath string) (*Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.RenameEntry(ctx, itemID, newParentID, newPath)
	}
	start := time.Now()
	v, err := w.inner.RenameEntry(ctx, itemID, newParentID, newPath)
	w.record("RenameEntry", true, start, err)
	return v, err
}

func (w *profiledStore) RenameEntryAtomic(ctx context.Context, itemID, newParentID, newPath string, suppressDisplacedTombstone bool) (*Entry, *Entry, bool, error) {
	if !w.prof.Enabled() {
		return w.inner.RenameEntryAtomic(ctx, itemID, newParentID, newPath, suppressDisplacedTombstone)
	}
	start := time.Now()
	moved, displaced, tombCreated, err := w.inner.RenameEntryAtomic(ctx, itemID, newParentID, newPath, suppressDisplacedTombstone)
	w.record("RenameEntryAtomic", true, start, err)
	return moved, displaced, tombCreated, err
}

func (w *profiledStore) MarkEntrySyncedClean(ctx context.Context, itemID string, expectedGen int64, expectedSyncState SyncState, expectedModTime time.Time, size int64, quickXorHash string) (bool, error) {
	if !w.prof.Enabled() {
		return w.inner.MarkEntrySyncedClean(ctx, itemID, expectedGen, expectedSyncState, expectedModTime, size, quickXorHash)
	}
	start := time.Now()
	v, err := w.inner.MarkEntrySyncedClean(ctx, itemID, expectedGen, expectedSyncState, expectedModTime, size, quickXorHash)
	w.record("MarkEntrySyncedClean", true, start, err)
	return v, err
}

func (w *profiledStore) PromoteEntryToDirtyNew(ctx context.Context, itemID string, expectedGen int64) (bool, error) {
	if !w.prof.Enabled() {
		return w.inner.PromoteEntryToDirtyNew(ctx, itemID, expectedGen)
	}
	start := time.Now()
	v, err := w.inner.PromoteEntryToDirtyNew(ctx, itemID, expectedGen)
	w.record("PromoteEntryToDirtyNew", true, start, err)
	return v, err
}

func (w *profiledStore) DeleteByID(ctx context.Context, itemID string) error {
	if !w.prof.Enabled() {
		return w.inner.DeleteByID(ctx, itemID)
	}
	start := time.Now()
	err := w.inner.DeleteByID(ctx, itemID)
	w.record("DeleteByID", true, start, err)
	return err
}

func (w *profiledStore) NextGeneration(ctx context.Context) (int64, error) {
	if !w.prof.Enabled() {
		return w.inner.NextGeneration(ctx)
	}
	start := time.Now()
	v, err := w.inner.NextGeneration(ctx)
	w.record("NextGeneration", false, start, err)
	return v, err
}

func (w *profiledStore) ListDirtyEntries(ctx context.Context) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListDirtyEntries(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListDirtyEntries(ctx)
	w.record("ListDirtyEntries", false, start, err)
	return v, err
}

func (w *profiledStore) ListDirtyDirectories(ctx context.Context) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListDirtyDirectories(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListDirtyDirectories(ctx)
	w.record("ListDirtyDirectories", false, start, err)
	return v, err
}

func (w *profiledStore) ListDirtyFilesPage(ctx context.Context, afterPathLower string, limit int) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListDirtyFilesPage(ctx, afterPathLower, limit)
	}
	start := time.Now()
	v, err := w.inner.ListDirtyFilesPage(ctx, afterPathLower, limit)
	w.record("ListDirtyFilesPage", false, start, err)
	return v, err
}

func (w *profiledStore) ListPendingMoveBlockers(ctx context.Context, targetPath string, excludeItemID string) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListPendingMoveBlockers(ctx, targetPath, excludeItemID)
	}
	start := time.Now()
	v, err := w.inner.ListPendingMoveBlockers(ctx, targetPath, excludeItemID)
	w.record("ListPendingMoveBlockers", false, start, err)
	return v, err
}

func (w *profiledStore) ListPendingMovesUnder(ctx context.Context, remotePath string, isDir bool) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListPendingMovesUnder(ctx, remotePath, isDir)
	}
	start := time.Now()
	v, err := w.inner.ListPendingMovesUnder(ctx, remotePath, isDir)
	w.record("ListPendingMovesUnder", false, start, err)
	return v, err
}

func (w *profiledStore) UpdateEntryOrigPath(ctx context.Context, itemID string, expectedOrigPath, newOrigPath string) error {
	if !w.prof.Enabled() {
		return w.inner.UpdateEntryOrigPath(ctx, itemID, expectedOrigPath, newOrigPath)
	}
	start := time.Now()
	err := w.inner.UpdateEntryOrigPath(ctx, itemID, expectedOrigPath, newOrigPath)
	w.record("UpdateEntryOrigPath", true, start, err)
	return err
}

func (w *profiledStore) CountPendingMutations(ctx context.Context, excludeItemIDs []string) (int, error) {
	if !w.prof.Enabled() {
		return w.inner.CountPendingMutations(ctx, excludeItemIDs)
	}
	start := time.Now()
	v, err := w.inner.CountPendingMutations(ctx, excludeItemIDs)
	w.record("CountPendingMutations", false, start, err)
	return v, err
}

func (w *profiledStore) RebindItemID(ctx context.Context, oldItemID string, updated Entry) error {
	if !w.prof.Enabled() {
		return w.inner.RebindItemID(ctx, oldItemID, updated)
	}
	start := time.Now()
	err := w.inner.RebindItemID(ctx, oldItemID, updated)
	w.record("RebindItemID", true, start, err)
	return err
}

func (w *profiledStore) DeleteAndTombstone(ctx context.Context, itemID string) error {
	if !w.prof.Enabled() {
		return w.inner.DeleteAndTombstone(ctx, itemID)
	}
	start := time.Now()
	err := w.inner.DeleteAndTombstone(ctx, itemID)
	w.record("DeleteAndTombstone", true, start, err)
	return err
}

func (w *profiledStore) ListTombstones(ctx context.Context) ([]Tombstone, error) {
	if !w.prof.Enabled() {
		return w.inner.ListTombstones(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListTombstones(ctx)
	w.record("ListTombstones", false, start, err)
	return v, err
}

func (w *profiledStore) DeleteTombstone(ctx context.Context, itemID string) error {
	if !w.prof.Enabled() {
		return w.inner.DeleteTombstone(ctx, itemID)
	}
	start := time.Now()
	err := w.inner.DeleteTombstone(ctx, itemID)
	w.record("DeleteTombstone", true, start, err)
	return err
}

func (w *profiledStore) HasTombstoneAncestor(ctx context.Context, remotePath string, parentID string) (bool, error) {
	if !w.prof.Enabled() {
		return w.inner.HasTombstoneAncestor(ctx, remotePath, parentID)
	}
	start := time.Now()
	v, err := w.inner.HasTombstoneAncestor(ctx, remotePath, parentID)
	w.record("HasTombstoneAncestor", false, start, err)
	return v, err
}

func (w *profiledStore) HasPendingTombstoneForID(ctx context.Context, itemID string) (bool, error) {
	if !w.prof.Enabled() {
		return w.inner.HasPendingTombstoneForID(ctx, itemID)
	}
	start := time.Now()
	v, err := w.inner.HasPendingTombstoneForID(ctx, itemID)
	w.record("HasPendingTombstoneForID", false, start, err)
	return v, err
}

func (w *profiledStore) CheckTombstoneBarrier(ctx context.Context, entryPath string, parentID string, entryGeneration int64) (TombstoneBarrier, error) {
	if !w.prof.Enabled() {
		return w.inner.CheckTombstoneBarrier(ctx, entryPath, parentID, entryGeneration)
	}
	start := time.Now()
	v, err := w.inner.CheckTombstoneBarrier(ctx, entryPath, parentID, entryGeneration)
	w.record("CheckTombstoneBarrier", false, start, err)
	return v, err
}

func (w *profiledStore) RecordConflict(ctx context.Context, rec ConflictRecord) error {
	if !w.prof.Enabled() {
		return w.inner.RecordConflict(ctx, rec)
	}
	start := time.Now()
	err := w.inner.RecordConflict(ctx, rec)
	w.record("RecordConflict", true, start, err)
	return err
}

func (w *profiledStore) ListConflicts(ctx context.Context) ([]ConflictRecord, error) {
	if !w.prof.Enabled() {
		return w.inner.ListConflicts(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListConflicts(ctx)
	w.record("ListConflicts", false, start, err)
	return v, err
}

func (w *profiledStore) ResolveConflict(ctx context.Context, id string) error {
	if !w.prof.Enabled() {
		return w.inner.ResolveConflict(ctx, id)
	}
	start := time.Now()
	err := w.inner.ResolveConflict(ctx, id)
	w.record("ResolveConflict", true, start, err)
	return err
}

func (w *profiledStore) UpsertRemoteTrash(ctx context.Context, rec RemoteTrashRecord) error {
	if !w.prof.Enabled() {
		return w.inner.UpsertRemoteTrash(ctx, rec)
	}
	start := time.Now()
	err := w.inner.UpsertRemoteTrash(ctx, rec)
	w.record("UpsertRemoteTrash", true, start, err)
	return err
}

func (w *profiledStore) GetRemoteTrash(ctx context.Context, localItemID string) (*RemoteTrashRecord, error) {
	if !w.prof.Enabled() {
		return w.inner.GetRemoteTrash(ctx, localItemID)
	}
	start := time.Now()
	v, err := w.inner.GetRemoteTrash(ctx, localItemID)
	w.record("GetRemoteTrash", false, start, err)
	return v, err
}

func (w *profiledStore) GetRemoteTrashByRemoteID(ctx context.Context, remoteItemID string) (*RemoteTrashRecord, error) {
	if !w.prof.Enabled() {
		return w.inner.GetRemoteTrashByRemoteID(ctx, remoteItemID)
	}
	start := time.Now()
	v, err := w.inner.GetRemoteTrashByRemoteID(ctx, remoteItemID)
	w.record("GetRemoteTrashByRemoteID", false, start, err)
	return v, err
}

func (w *profiledStore) DeleteRemoteTrash(ctx context.Context, localItemID string) error {
	if !w.prof.Enabled() {
		return w.inner.DeleteRemoteTrash(ctx, localItemID)
	}
	start := time.Now()
	err := w.inner.DeleteRemoteTrash(ctx, localItemID)
	w.record("DeleteRemoteTrash", true, start, err)
	return err
}

func (w *profiledStore) ListExpiredRemoteTrash(ctx context.Context, now time.Time) ([]RemoteTrashRecord, error) {
	if !w.prof.Enabled() {
		return w.inner.ListExpiredRemoteTrash(ctx, now)
	}
	start := time.Now()
	v, err := w.inner.ListExpiredRemoteTrash(ctx, now)
	w.record("ListExpiredRemoteTrash", false, start, err)
	return v, err
}

func (w *profiledStore) CountRemoteTrash(ctx context.Context) (int, error) {
	if !w.prof.Enabled() {
		return w.inner.CountRemoteTrash(ctx)
	}
	start := time.Now()
	v, err := w.inner.CountRemoteTrash(ctx)
	w.record("CountRemoteTrash", false, start, err)
	return v, err
}

func (w *profiledStore) SetPin(ctx context.Context, relPath string, recursive bool) error {
	if !w.prof.Enabled() {
		return w.inner.SetPin(ctx, relPath, recursive)
	}
	start := time.Now()
	err := w.inner.SetPin(ctx, relPath, recursive)
	w.record("SetPin", true, start, err)
	return err
}

func (w *profiledStore) RemovePin(ctx context.Context, relPath string) error {
	if !w.prof.Enabled() {
		return w.inner.RemovePin(ctx, relPath)
	}
	start := time.Now()
	err := w.inner.RemovePin(ctx, relPath)
	w.record("RemovePin", true, start, err)
	return err
}

func (w *profiledStore) IsPinned(ctx context.Context, relPath string) (bool, bool, error) {
	if !w.prof.Enabled() {
		return w.inner.IsPinned(ctx, relPath)
	}
	start := time.Now()
	d, inh, err := w.inner.IsPinned(ctx, relPath)
	w.record("IsPinned", false, start, err)
	return d, inh, err
}

func (w *profiledStore) IsItemPinned(ctx context.Context, itemID string) (bool, error) {
	if !w.prof.Enabled() {
		return w.inner.IsItemPinned(ctx, itemID)
	}
	start := time.Now()
	v, err := w.inner.IsItemPinned(ctx, itemID)
	w.record("IsItemPinned", false, start, err)
	return v, err
}

func (w *profiledStore) ListPins(ctx context.Context) ([]PinRule, error) {
	if !w.prof.Enabled() {
		return w.inner.ListPins(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListPins(ctx)
	w.record("ListPins", false, start, err)
	return v, err
}

func (w *profiledStore) ListPinnedFiles(ctx context.Context) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListPinnedFiles(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListPinnedFiles(ctx)
	w.record("ListPinnedFiles", false, start, err)
	return v, err
}

func (w *profiledStore) ListPendingPinnedFiles(ctx context.Context) ([]Entry, error) {
	if !w.prof.Enabled() {
		return w.inner.ListPendingPinnedFiles(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListPendingPinnedFiles(ctx)
	w.record("ListPendingPinnedFiles", false, start, err)
	return v, err
}

func (w *profiledStore) CountPendingPinnedFiles(ctx context.Context) (int, error) {
	if !w.prof.Enabled() {
		return w.inner.CountPendingPinnedFiles(ctx)
	}
	start := time.Now()
	v, err := w.inner.CountPendingPinnedFiles(ctx)
	w.record("CountPendingPinnedFiles", false, start, err)
	return v, err
}

func (w *profiledStore) GetBlob(ctx context.Context, itemID string) (*BlobRecord, error) {
	if !w.prof.Enabled() {
		return w.inner.GetBlob(ctx, itemID)
	}
	start := time.Now()
	v, err := w.inner.GetBlob(ctx, itemID)
	w.record("GetBlob", false, start, err)
	return v, err
}

func (w *profiledStore) UpsertBlob(ctx context.Context, rec BlobRecord) error {
	if !w.prof.Enabled() {
		return w.inner.UpsertBlob(ctx, rec)
	}
	start := time.Now()
	err := w.inner.UpsertBlob(ctx, rec)
	w.record("UpsertBlob", true, start, err)
	return err
}

func (w *profiledStore) MoveBlob(ctx context.Context, oldItemID, newItemID string) error {
	if !w.prof.Enabled() {
		return w.inner.MoveBlob(ctx, oldItemID, newItemID)
	}
	start := time.Now()
	err := w.inner.MoveBlob(ctx, oldItemID, newItemID)
	w.record("MoveBlob", true, start, err)
	return err
}

func (w *profiledStore) TouchBlob(ctx context.Context, itemID string, accessedAt time.Time) error {
	if !w.prof.Enabled() {
		return w.inner.TouchBlob(ctx, itemID, accessedAt)
	}
	start := time.Now()
	err := w.inner.TouchBlob(ctx, itemID, accessedAt)
	w.record("TouchBlob", true, start, err)
	return err
}

func (w *profiledStore) TouchBlobsBatch(ctx context.Context, touches map[string]time.Time) error {
	if !w.prof.Enabled() {
		return w.inner.TouchBlobsBatch(ctx, touches)
	}
	start := time.Now()
	err := w.inner.TouchBlobsBatch(ctx, touches)
	w.record("TouchBlobsBatch", true, start, err)
	return err
}

func (w *profiledStore) DeleteBlob(ctx context.Context, itemID string) error {
	if !w.prof.Enabled() {
		return w.inner.DeleteBlob(ctx, itemID)
	}
	start := time.Now()
	err := w.inner.DeleteBlob(ctx, itemID)
	w.record("DeleteBlob", true, start, err)
	return err
}

func (w *profiledStore) GetCacheStats(ctx context.Context) (CacheStats, error) {
	if !w.prof.Enabled() {
		return w.inner.GetCacheStats(ctx)
	}
	start := time.Now()
	v, err := w.inner.GetCacheStats(ctx)
	w.record("GetCacheStats", false, start, err)
	return v, err
}

func (w *profiledStore) ListEvictableBlobsLRU(ctx context.Context) ([]BlobRecord, error) {
	if !w.prof.Enabled() {
		return w.inner.ListEvictableBlobsLRU(ctx)
	}
	start := time.Now()
	v, err := w.inner.ListEvictableBlobsLRU(ctx)
	w.record("ListEvictableBlobsLRU", false, start, err)
	return v, err
}

func (w *profiledStore) GetState(ctx context.Context, key string) (string, error) {
	if !w.prof.Enabled() {
		return w.inner.GetState(ctx, key)
	}
	start := time.Now()
	v, err := w.inner.GetState(ctx, key)
	w.record("GetState", false, start, err)
	return v, err
}

func (w *profiledStore) SetState(ctx context.Context, key, value string) error {
	if !w.prof.Enabled() {
		return w.inner.SetState(ctx, key, value)
	}
	start := time.Now()
	err := w.inner.SetState(ctx, key, value)
	w.record("SetState", true, start, err)
	return err
}

func (w *profiledStore) GetDeltaToken(ctx context.Context) (string, error) {
	if !w.prof.Enabled() {
		return w.inner.GetDeltaToken(ctx)
	}
	start := time.Now()
	v, err := w.inner.GetDeltaToken(ctx)
	w.record("GetDeltaToken", false, start, err)
	return v, err
}

func (w *profiledStore) SetDeltaToken(ctx context.Context, token string) error {
	if !w.prof.Enabled() {
		return w.inner.SetDeltaToken(ctx, token)
	}
	start := time.Now()
	err := w.inner.SetDeltaToken(ctx, token)
	w.record("SetDeltaToken", true, start, err)
	return err
}

func (w *profiledStore) Close() error {
	return w.inner.Close()
}

func (w *profiledStore) AddRebindHook(fn func(oldID, newID string)) {
	if obs, ok := w.inner.(interface{ AddRebindHook(func(string, string)) }); ok {
		obs.AddRebindHook(fn)
	}
}

func (w *profiledStore) HasRebindInFlight() bool {
	if obs, ok := w.inner.(interface{ HasRebindInFlight() bool }); ok {
		return obs.HasRebindInFlight()
	}
	return true
}
