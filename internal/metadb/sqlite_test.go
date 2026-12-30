package metadb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSQLiteTreeCaseInsensitiveAndCascadeRename(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer store.Close()

	// Synthetic root must exist immediately on cold offline boot
	root, err := store.GetByPath(ctx, "/")
	if err != nil {
		t.Fatalf("expected synthetic root, got: %v", err)
	}
	if !root.IsDir || root.Path != "" {
		t.Fatalf("unexpected root entry: %+v", root)
	}

	now := time.Now().UTC().Truncate(time.Second)
	err = store.UpsertEntries(ctx, []Entry{
		{ItemID: "root-real", Path: "", IsDir: true, ModTime: now},
		{ItemID: "dir-proj", ParentID: "root-real", Path: "Projects", IsDir: true, ModTime: now},
		{ItemID: "dir-2026", ParentID: "dir-proj", Path: "Projects/2026", IsDir: true, ModTime: now},
		{ItemID: "file-plan", ParentID: "dir-2026", Path: "Projects/2026/Architecture.md", IsDir: false, Size: 4096, ModTime: now, QuickXorHash: "0123456789abcdef0123456789abcdef01234567"},
		{ItemID: "file-top", ParentID: "root-real", Path: "Notes.txt", IsDir: false, Size: 128, ModTime: now},
	})
	if err != nil {
		t.Fatalf("UpsertEntries: %v", err)
	}

	// Case-sensitive local lookup vs case-insensitive remote lookup.
	if _, err := store.GetByPath(ctx, "/projects/2026/ARCHITECTURE.MD"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for wrong-case GetByPath, got: %v", err)
	}
	got, err := store.GetByPath(ctx, "/Projects/2026/Architecture.md")
	if err != nil {
		t.Fatalf("exact-case GetByPath failed: %v", err)
	}
	if got.ItemID != "file-plan" || got.Path != "Projects/2026/Architecture.md" {
		t.Fatalf("unexpected entry: %+v", got)
	}
	gotRemote, err := store.GetByRemotePath(ctx, "/projects/2026/ARCHITECTURE.MD")
	if err != nil || gotRemote.ItemID != "file-plan" {
		t.Fatalf("case-insensitive GetByRemotePath failed: got=%+v err=%v", gotRemote, err)
	}

	// Top-level listing must NOT include root itself
	top, err := store.ListChildren(ctx, "")
	if err != nil {
		t.Fatalf("ListChildren root: %v", err)
	}
	if len(top) != 2 || top[0].Name != "Projects" || top[1].Name != "Notes.txt" {
		t.Fatalf("unexpected top children: %+v", top)
	}

	// Cloud directory rename must cascade to all descendants atomically
	err = store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-proj", ParentID: "root-real", Path: "Work/ProjectsNew", IsDir: true, ModTime: now},
	})
	if err != nil {
		t.Fatalf("cascade rename upsert: %v", err)
	}

	renamedLeaf, err := store.GetByID(ctx, "file-plan")
	if err != nil {
		t.Fatalf("GetByID after rename: %v", err)
	}
	if renamedLeaf.Path != "Work/ProjectsNew/2026/Architecture.md" {
		t.Fatalf("expected cascaded leaf path, got %q", renamedLeaf.Path)
	}

	// Subtree deletion removes folder and descendants
	if err := store.DeleteByID(ctx, "dir-proj"); err != nil {
		t.Fatalf("DeleteByID dir-proj: %v", err)
	}
	if _, err := store.GetByID(ctx, "file-plan"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected descendant deleted, got err=%v", err)
	}
}

func TestPinInheritanceAndEvictableBlobImmunity(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer store.Close()

	now := time.Now().UTC()
	err = store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-docs", Path: "Docs", IsDir: true, ModTime: now},
		{ItemID: "dir-docs-other", Path: "DocsArchive", IsDir: true, ModTime: now}, // prefix-collision trap!
		{ItemID: "f-pinned-child", Path: "Docs/Taxes/2026.pdf", IsDir: false, Size: 1000, ModTime: now},
		{ItemID: "f-prefix-trap", Path: "DocsArchive/old.pdf", IsDir: false, Size: 2000, ModTime: now},
		{ItemID: "f-direct", Path: "Vault.kdbx", IsDir: false, Size: 500, ModTime: now},
		{ItemID: "f-unpinned", Path: "Videos/vacation.mp4", IsDir: false, Size: 5000, ModTime: now},
	})
	if err != nil {
		t.Fatalf("UpsertEntries: %v", err)
	}

	if err := store.SetPin(ctx, "Docs", true); err != nil {
		t.Fatalf("SetPin Docs: %v", err)
	}
	if err := store.SetPin(ctx, "Vault.kdbx", false); err != nil {
		t.Fatalf("SetPin Vault.kdbx: %v", err)
	}

	// Verify Docs/Taxes/2026.pdf inherits pin, while DocsArchive/old.pdf does NOT!
	direct, inherited, err := store.IsPinned(ctx, "Docs/Taxes/2026.pdf")
	if err != nil || direct || !inherited {
		t.Fatalf("expected inherited=true, direct=false for Docs/Taxes/2026.pdf, got direct=%v inherited=%v err=%v", direct, inherited, err)
	}
	direct, inherited, err = store.IsPinned(ctx, "DocsArchive/old.pdf")
	if err != nil || direct || inherited {
		t.Fatalf("prefix trap failed! DocsArchive/old.pdf should NOT inherit Docs pin: direct=%v inherited=%v", direct, inherited)
	}

	pinnedFiles, err := store.ListPinnedFiles(ctx)
	if err != nil {
		t.Fatalf("ListPinnedFiles: %v", err)
	}
	if len(pinnedFiles) != 2 || pinnedFiles[0].ItemID != "f-pinned-child" || pinnedFiles[1].ItemID != "f-direct" {
		t.Fatalf("unexpected ListPinnedFiles: %+v", pinnedFiles)
	}

	// Insert blobs with oldest LRU timestamps on pinned files so naive LRU would try to evict them first!
	t0 := now.Add(-3 * time.Hour)
	for i, b := range []BlobRecord{
		{ItemID: "f-pinned-child", BlobKey: "k1", DiskSize: 1000, State: BlobHydrated, LastAccess: t0},
		{ItemID: "f-direct", BlobKey: "k2", DiskSize: 500, State: BlobHydrated, LastAccess: t0.Add(time.Minute)},
		{ItemID: "f-unpinned", BlobKey: "k3", DiskSize: 5000, State: BlobHydrated, LastAccess: t0.Add(2 * time.Hour)},
		{ItemID: "f-prefix-trap", BlobKey: "k4", DiskSize: 2000, State: BlobHydrated, LastAccess: t0.Add(1 * time.Hour)},
	} {
		if err := store.UpsertBlob(ctx, b); err != nil {
			t.Fatalf("UpsertBlob %d: %v", i, err)
		}
	}

	stats, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatalf("GetCacheStats: %v", err)
	}
	if stats.TotalBytes != 8500 || stats.PinnedBytes != 1500 || stats.BlobCount != 4 {
		t.Fatalf("unexpected CacheStats: %+v", stats)
	}

	evictable, err := store.ListEvictableBlobsLRU(ctx)
	if err != nil {
		t.Fatalf("ListEvictableBlobsLRU: %v", err)
	}
	if len(evictable) != 2 || evictable[0].ItemID != "f-prefix-trap" || evictable[1].ItemID != "f-unpinned" {
		t.Fatalf("Pin Immunity Invariant violated or wrong LRU order: %+v", evictable)
	}

	// Delta token roundtrip
	if err := store.SetDeltaToken(ctx, "https://graph.microsoft.com/v1.0/me/drive/root/delta?token=abc"); err != nil {
		t.Fatalf("SetDeltaToken: %v", err)
	}
	tok, err := store.GetDeltaToken(ctx)
	if err != nil || tok == "" {
		t.Fatalf("GetDeltaToken: tok=%q err=%v", tok, err)
	}
}

func TestConcurrentWritesAndReadsNeverReturnSQLiteBusy(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer store.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	// 8 concurrent writer goroutines running read-then-write UpsertEntries, DeleteByID, UpsertBlob, TouchBlob
	for w := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 30 {
				id := fmt.Sprintf("item-%d-%d", worker, i)
				p := fmt.Sprintf("Dir%d/file-%d.bin", worker, i)
				if err := store.UpsertEntries(ctx, []Entry{{
					ItemID:  id,
					Path:    p,
					IsDir:   false,
					Size:    int64(i * 10),
					ModTime: time.Now().UTC(),
				}}); err != nil {
					errCh <- fmt.Errorf("UpsertEntries: %w", err)
					return
				}
				if err := store.UpsertBlob(ctx, BlobRecord{
					ItemID:     id,
					BlobKey:    id,
					DiskSize:   int64(i * 10),
					State:      BlobHydrated,
					LastAccess: time.Now().UTC(),
				}); err != nil {
					errCh <- fmt.Errorf("UpsertBlob: %w", err)
					return
				}
				if err := store.TouchBlob(ctx, id, time.Now().UTC()); err != nil {
					errCh <- fmt.Errorf("TouchBlob: %w", err)
					return
				}
				if i%5 == 0 {
					if err := store.DeleteByID(ctx, id); err != nil {
						errCh <- fmt.Errorf("DeleteByID: %w", err)
						return
					}
				}
			}
		}(w)
	}

	// 4 concurrent reader goroutines hammering directory listings & stats in parallel
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if _, err := store.ListChildren(ctx, "Dir0"); err != nil {
					errCh <- fmt.Errorf("ListChildren: %w", err)
					return
				}
				if _, err := store.GetCacheStats(ctx); err != nil {
					errCh <- fmt.Errorf("GetCacheStats: %w", err)
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("unexpected concurrent SQLite error: %v", e)
	}
}

func TestTombstoneCoalescingAncestorCheckRebindAndConflicts(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	gen1, _ := store.NextGeneration(ctx)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-build", Path: "Build", IsDir: true, ModTime: now, SyncState: SyncClean, Generation: gen1},
		{ItemID: "dir-sub", ParentID: "dir-build", Path: "Build/sub", IsDir: true, ModTime: now, SyncState: SyncClean, Generation: gen1},
		{ItemID: "file-a", ParentID: "dir-sub", Path: "Build/sub/a.o", Size: 100, ModTime: now, SyncState: SyncClean, Generation: gen1},
		{ItemID: "file-b", ParentID: "dir-sub", Path: "Build/sub/b.o", Size: 200, ModTime: now, SyncState: SyncClean, Generation: gen1},
		{ItemID: "pending:tmp", ParentID: "dir-sub", Path: "Build/sub/unsynced.tmp", Size: 50, ModTime: now, SyncState: SyncDirtyNew, Generation: gen1},
	}); err != nil {
		t.Fatalf("UpsertEntries: %v", err)
	}

	// Simulate /bin/rm -rf Build: unlinks files first, then rmdir sub, then rmdir Build.
	if err := store.DeleteAndTombstone(ctx, "pending:tmp"); err != nil {
		t.Fatal(err)
	}
	// Unsynced dirty_new item must produce 0 tombstones.
	ts, err := store.ListTombstones(ctx)
	if err != nil || len(ts) != 0 {
		t.Fatalf("expected 0 tombstones for dirty_new delete, got %+v err=%v", ts, err)
	}

	if err := store.DeleteAndTombstone(ctx, "file-a"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "file-b"); err != nil {
		t.Fatal(err)
	}
	ts, _ = store.ListTombstones(ctx)
	if len(ts) != 2 {
		t.Fatalf("expected 2 file tombstones before parent rmdir, got %d", len(ts))
	}

	if err := store.DeleteAndTombstone(ctx, "dir-sub"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "dir-build"); err != nil {
		t.Fatal(err)
	}

	// All child tombstones must coalesce into ONE single directory tombstone for "Build"!
	ts, err = store.ListTombstones(ctx)
	if err != nil || len(ts) != 1 || ts[0].ItemID != "dir-build" || !ts[0].IsDir || ts[0].RemotePath != "Build" {
		t.Fatalf("expected 1 coalesced dir tombstone for Build, got %+v err=%v", ts, err)
	}

	// Ancestor check detects paths and parent IDs underneath the tombstoned directory.
	ancHit, err := store.HasTombstoneAncestor(ctx, "Build/sub/late.txt", "dir-sub")
	if err != nil || !ancHit {
		t.Fatalf("expected HasTombstoneAncestor=true for Build/sub/late.txt, got %v err=%v", ancHit, err)
	}
	otherHit, err := store.HasTombstoneAncestor(ctx, "BuildOther/a.txt", "")
	if err != nil || otherHit {
		t.Fatalf("prefix trap: BuildOther/a.txt must NOT match Build tombstone: %v err=%v", otherHit, err)
	}

	// Recreate "Build" with a new pending ID & generation while old tombstone still awaits remote Purge!
	gen2, _ := store.NextGeneration(ctx)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:new-build", Path: "Build", IsDir: true, ModTime: now, SyncState: SyncDirtyNew, Generation: gen2},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID: "pending:new-file", BlobKey: "stablekey00112233", DiskSize: 12, State: BlobHydrated,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:new-file", ParentID: "pending:new-build", Path: "Build/fresh.txt", Size: 12, ModTime: now, SyncState: SyncDirtyNew, Generation: gen2},
	}); err != nil {
		t.Fatal(err)
	}

	// Rebind provisional IDs after upload completes; blob_key MUST stay identical.
	if err := store.RebindItemID(ctx, "pending:new-build", Entry{
		ItemID: "drive#real-build", Path: "Build", IsDir: true, ModTime: now, SyncState: SyncClean, Generation: gen2,
	}); err != nil {
		t.Fatalf("RebindItemID dir: %v", err)
	}
	reboundChild, err := store.GetByID(ctx, "pending:new-file")
	if err != nil || reboundChild.ParentID != "drive#real-build" {
		t.Fatalf("expected child parent_id updated to drive#real-build, got %+v err=%v", reboundChild, err)
	}
	if err := store.RebindItemID(ctx, "pending:new-file", Entry{
		ItemID: "drive#real-file", ParentID: "drive#real-build", Path: "Build/fresh.txt", Size: 12, ModTime: now, SyncState: SyncClean, Generation: gen2,
	}); err != nil {
		t.Fatalf("RebindItemID file: %v", err)
	}
	blobRec, err := store.GetBlob(ctx, "drive#real-file")
	if err != nil || blobRec.BlobKey != "stablekey00112233" {
		t.Fatalf("expected blob_key preserved across RebindItemID, got %+v err=%v", blobRec, err)
	}

	// Conflict tracking & auto-pruning when conflict file is deleted.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:conflict-1", Path: "Build/fresh.conflict-20261213-204500.txt", Size: 15, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordConflict(ctx, ConflictRecord{
		ID:           "c1",
		OriginalPath: "Build/fresh.txt",
		ConflictPath: "Build/fresh.conflict-20261213-204500.txt",
		RemoteItemID: "drive#real-file",
		DetectedAt:   now,
	}); err != nil {
		t.Fatal(err)
	}
	conflicts, err := store.ListConflicts(ctx)
	if err != nil || len(conflicts) != 1 || conflicts[0].ID != "c1" {
		t.Fatalf("expected 1 active conflict, got %+v err=%v", conflicts, err)
	}
	if err := store.ResolveConflict(ctx, "c1"); err != nil {
		t.Fatal(err)
	}
	conflicts, _ = store.ListConflicts(ctx)
	if len(conflicts) != 0 {
		t.Fatalf("expected 0 conflicts after ResolveConflict, got %+v", conflicts)
	}
}

func TestCheckTombstoneBarrierGenerationAndPagedDirtyQueries(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer store.Close()
	now := time.Now().UTC().Truncate(time.Second)

	g1, _ := store.NextGeneration(ctx)
	g2, _ := store.NextGeneration(ctx)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-1", Path: "Tree", IsDir: true, ModTime: now, SyncState: SyncClean, Generation: g1},
		{ItemID: "file-old", ParentID: "dir-1", Path: "Tree/old.txt", Size: 5, ModTime: now, SyncState: SyncDirtyContent, Generation: g2},
	}); err != nil {
		t.Fatal(err)
	}

	// Delete Tree -> records tombstone with deleteGen > g2.
	if err := store.DeleteAndTombstone(ctx, "dir-1"); err != nil {
		t.Fatal(err)
	}

	// Pre-delete generation (g2) under Tree must report TombstoneAbortedByNewerDelete.
	barrier, err := store.CheckTombstoneBarrier(ctx, "Tree/orphan.txt", "dir-1", g2)
	if err != nil || barrier != TombstoneAbortedByNewerDelete {
		t.Fatalf("expected TombstoneAbortedByNewerDelete for pre-delete generation, got %v err=%v", barrier, err)
	}

	// Recreated generation (g3 > deleteGen) at Tree/reborn.txt must report TombstoneWaitForOlderPurge!
	g3, _ := store.NextGeneration(ctx)
	barrier, err = store.CheckTombstoneBarrier(ctx, "Tree/reborn.txt", "pending:new-tree", g3)
	if err != nil || barrier != TombstoneWaitForOlderPurge {
		t.Fatalf("expected TombstoneWaitForOlderPurge for post-delete generation, got %v err=%v", barrier, err)
	}

	// Unrelated path must report TombstoneNone.
	barrier, err = store.CheckTombstoneBarrier(ctx, "Other/ok.txt", "other-parent", g3)
	if err != nil || barrier != TombstoneNone {
		t.Fatalf("expected TombstoneNone for unrelated path, got %v err=%v", barrier, err)
	}

	// Verify ListDirtyDirectories, ListDirtyFilesPage pagination, and CountPendingMutations.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:d1", Path: "Batch/Sub", IsDir: true, ModTime: now, SyncState: SyncDirtyNew, Generation: g3},
		{ItemID: "pending:f1", Path: "Batch/a.txt", Size: 1, ModTime: now, SyncState: SyncDirtyNew, Generation: g3},
		{ItemID: "pending:f2", Path: "Batch/b.txt", Size: 2, ModTime: now, SyncState: SyncDirtyNew, Generation: g3},
		{ItemID: "pending:f3", Path: "Batch/c.txt", Size: 3, ModTime: now, SyncState: SyncDirtyNew, Generation: g3},
	}); err != nil {
		t.Fatal(err)
	}

	dirs, err := store.ListDirtyDirectories(ctx)
	if err != nil || len(dirs) != 1 || dirs[0].Path != "Batch/Sub" {
		t.Fatalf("ListDirtyDirectories unexpected: %+v err=%v", dirs, err)
	}

	p1, err := store.ListDirtyFilesPage(ctx, "", 2)
	if err != nil || len(p1) != 2 || p1[0].Name != "a.txt" || p1[1].Name != "b.txt" {
		t.Fatalf("ListDirtyFilesPage page 1 unexpected: %+v err=%v", p1, err)
	}
	p2, err := store.ListDirtyFilesPage(ctx, p1[1].Path, 2)
	if err != nil || len(p2) != 1 || p2[0].Name != "c.txt" {
		t.Fatalf("ListDirtyFilesPage page 2 unexpected: %+v err=%v", p2, err)
	}

	// 4 dirty entries (1 dir + 3 files) + 1 tombstone ("Tree"), excluding 1 active file ("pending:f1") => 4 pending.
	cnt, err := store.CountPendingMutations(ctx, []string{"pending:f1"})
	if err != nil || cnt != 4 {
		t.Fatalf("expected CountPendingMutations == 4, got %d err=%v", cnt, err)
	}
}

func TestPermissionsPersistenceRebindAndRootEvictionImmunity(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-root-sec", Path: "RootVault", IsDir: true, ModTime: now},
		{ItemID: "dir-sub-user", Path: "RootVault/Shared", IsDir: true, ModTime: now},
		{ItemID: "f-root-inh", Path: "RootVault/secret.key", Size: 64, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-sub-user", Path: "RootVault/Shared/public.txt", Size: 64, ModTime: now, SyncState: SyncClean},
		{ItemID: "pending:script", Path: "RootVault/Shared/run.sh", Size: 32, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}

	// Explicit chmod 0000 must round-trip cleanly via PermModeExplicitBit (distinct from 0 = inherit).
	upd, err := store.UpdateEntryPermissions(ctx, "f-root-inh", EncodeExplicitPermMode(0o000), "", "", 100)
	if err != nil {
		t.Fatalf("UpdateEntryPermissions 0000: %v", err)
	}
	if m, ok := upd.ExplicitMode(); !ok || m != 0 {
		t.Fatalf("expected explicit 0000 mode, got ok=%v mode=%04o", ok, m)
	}
	// Reset f-root-inh to inherit owner/mode from RootVault.
	if _, err := store.UpdateEntryPermissions(ctx, "f-root-inh", 0, "", "", 101); err != nil {
		t.Fatal(err)
	}

	if _, err := store.UpdateEntryPermissions(ctx, "dir-root-sec", EncodeExplicitPermMode(0o700), "root", "root", 200); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "dir-sub-user", EncodeExplicitPermMode(0o755), "alice", "users", 210); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "pending:script", EncodeExplicitPermMode(0o755), "", "", 220); err != nil {
		t.Fatal(err)
	}

	// Regular /delta UpsertEntries (PermUpdatedNs == 0) and RebindItemID must preserve permission columns.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-root-sec", Path: "RootVault", IsDir: true, ModTime: now.Add(time.Minute)},
	}); err != nil {
		t.Fatal(err)
	}
	gotDir, err := store.GetByID(ctx, "dir-root-sec")
	if err != nil {
		t.Fatal(err)
	}
	if m, ok := gotDir.ExplicitMode(); !ok || m != 0o700 || gotDir.PermOwner != "root" || gotDir.PermUpdatedNs != 200 {
		t.Fatalf("UpsertEntries lost permission overrides: %+v", gotDir)
	}

	if err := store.RebindItemID(ctx, "pending:script", Entry{
		ItemID:    "remote-script-1",
		Path:      "RootVault/Shared/run.sh",
		Size:      32,
		ModTime:   now,
		SyncState: SyncClean,
	}); err != nil {
		t.Fatalf("RebindItemID: %v", err)
	}
	gotScript, err := store.GetByID(ctx, "remote-script-1")
	if err != nil {
		t.Fatal(err)
	}
	if m, ok := gotScript.ExplicitMode(); !ok || m != 0o755 || gotScript.PermUpdatedNs != 220 {
		t.Fatalf("RebindItemID lost permission overrides: %+v", gotScript)
	}

	overrides, err := store.ListPermissionOverrides(ctx)
	if err != nil || len(overrides) != 4 {
		t.Fatalf("expected 4 permission override rows, got %d err=%v", len(overrides), err)
	}

	// RootVault/secret.key inherits owner="root" -> immune from LRU eviction,
	// whereas RootVault/Shared/public.txt inherits closer owner="alice" -> evictable!
	t0 := now.Add(-time.Hour)
	for _, b := range []BlobRecord{
		{ItemID: "f-root-inh", BlobKey: "b-root", DiskSize: 64, State: BlobHydrated, LastAccess: t0},
		{ItemID: "f-sub-user", BlobKey: "b-alice", DiskSize: 64, State: BlobHydrated, LastAccess: t0.Add(time.Minute)},
	} {
		if err := store.UpsertBlob(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	evictable, err := store.ListEvictableBlobsLRU(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(evictable) != 1 || evictable[0].ItemID != "f-sub-user" {
		t.Fatalf("expected root-inherited blob immune and alice-overridden child evictable, got %+v", evictable)
	}
}

func TestRebindItemIDPreservesBlobWhenAlreadyReboundAndRejectsDirtyCollision(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:abc", Path: "doc.txt", Name: "doc.txt", Size: 5, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "drive#moved", Path: "b.txt", Name: "b.txt", Size: 5, ModTime: now, SyncState: SyncDirtyMeta, OrigPath: "Éclair/a.txt"},
		{ItemID: "drive#dirmoved", Path: "NewDir", IsDir: true, ModTime: now, SyncState: SyncDirtyMeta, OrigPath: "OldDir"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID:       "pending:abc",
		BlobKey:      "deadbeef0123456789",
		DiskSize:     5,
		QuickXorHash: "aaa",
		State:        BlobHydrated,
		LastAccess:   now,
		UpdatedAt:    now,
	}); err != nil {
		t.Fatal(err)
	}

	// M-7: second RebindItemID after /delta already moved the blob must not drop it.
	rebound := Entry{
		ItemID:       "drive#real1",
		Path:         "doc.txt",
		Name:         "doc.txt",
		Size:         5,
		ModTime:      now,
		QuickXorHash: "aaa",
		SyncState:    SyncClean,
	}
	if err := store.RebindItemID(ctx, "pending:abc", rebound); err != nil {
		t.Fatal(err)
	}
	rebound.SyncState = SyncDirtyContent
	if err := store.RebindItemID(ctx, "pending:abc", rebound); err != nil {
		t.Fatal(err)
	}
	blob, err := store.GetBlob(ctx, "drive#real1")
	if err != nil || blob == nil {
		t.Fatalf("second RebindItemID dropped live blob for drive#real1: err=%v", err)
	}

	// C-2 defense-in-depth: RebindItemID must refuse colliding with another dirty entry's ItemID.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:newa", Path: "a.txt", Name: "a.txt", Size: 3, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}
	collideErr := store.RebindItemID(ctx, "pending:newa", Entry{
		ItemID:    "drive#moved",
		Path:      "a.txt",
		Name:      "a.txt",
		Size:      3,
		ModTime:   now,
		SyncState: SyncClean,
	})
	if !errors.Is(collideErr, ErrItemIDConflict) {
		t.Fatalf("expected ErrItemIDConflict, got %v", collideErr)
	}

	// ListPendingMoveBlockers: Unicode case-insensitive exact match & ancestor dir match.
	blockers, err := store.ListPendingMoveBlockers(ctx, "éclair/a.txt", "pending:newa")
	if err != nil || len(blockers) != 1 || blockers[0].ItemID != "drive#moved" {
		t.Fatalf("expected drive#moved blocking éclair/a.txt, got %+v err=%v", blockers, err)
	}
	dirBlockers, err := store.ListPendingMoveBlockers(ctx, "olddir/sub/file.txt", "pending:newa")
	if err != nil || len(dirBlockers) != 1 || dirBlockers[0].ItemID != "drive#dirmoved" {
		t.Fatalf("expected drive#dirmoved blocking olddir/sub/file.txt, got %+v err=%v", dirBlockers, err)
	}

	// UpdateEntryOrigPath checks expected orig_path atomically.
	if err := store.UpdateEntryOrigPath(ctx, "drive#moved", "wrong/path", "tmp"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for mismatched expectedOrigPath, got %v", err)
	}
	if err := store.UpdateEntryOrigPath(ctx, "drive#moved", "Éclair/a.txt", "Éclair/a.txt.swap"); err != nil {
		t.Fatalf("UpdateEntryOrigPath: %v", err)
	}
	if after, err := store.ListPendingMoveBlockers(ctx, "éclair/a.txt", "pending:newa"); err != nil || len(after) != 0 {
		t.Fatalf("expected no blocker after orig_path update, got %+v err=%v", after, err)
	}
	if after, err := store.ListPendingMoveBlockers(ctx, "éclair/a.txt.swap", "pending:newa"); err != nil || len(after) != 1 {
		t.Fatalf("expected blocker at new swapped orig_path, got %+v err=%v", after, err)
	}
}

func TestTargetedMutationsDoNotOverwriteConcurrentFields(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{{
		ItemID:    "file-1",
		Path:      "dir/a.txt",
		Name:      "a.txt",
		Size:      10,
		ModTime:   now,
		SyncState: SyncClean,
	}}); err != nil {
		t.Fatal(err)
	}

	// Simulate concurrent size/mtime/dirty_content update right before RenameEntry.
	later := now.Add(5 * time.Minute)
	if _, err := store.FinalizeWriterClose(ctx, "file-1", 42, later, true, false); err != nil {
		t.Fatal(err)
	}
	renamed, err := store.RenameEntry(ctx, "file-1", "root", "dir/b.txt")
	if err != nil {
		t.Fatalf("RenameEntry: %v", err)
	}
	if renamed.Path != "dir/b.txt" || renamed.OrigPath != "dir/a.txt" {
		t.Fatalf("unexpected rename path/orig: %+v", renamed)
	}
	if renamed.Size != 42 || !renamed.ModTime.Equal(later) || renamed.SyncState != SyncDirtyContent {
		t.Fatalf("RenameEntry clobbered concurrent write fields: %+v", renamed)
	}

	// MarkEntrySyncedClean must refuse when generation or sync_state changed.
	updated, err := store.MarkEntrySyncedClean(ctx, "file-1", renamed.Generation-1, SyncDirtyContent, later, 42, "aaa")
	if err != nil || updated {
		t.Fatalf("expected generation mismatch rejected, updated=%v err=%v", updated, err)
	}
	updated, err = store.MarkEntrySyncedClean(ctx, "file-1", renamed.Generation, SyncDirtyMeta, later, 42, "aaa")
	if err != nil || updated {
		t.Fatalf("expected sync_state mismatch rejected, updated=%v err=%v", updated, err)
	}

	// If mod_time_ns changed concurrently, MarkEntrySyncedClean clears orig_path/updates hash
	// but preserves dirty_meta so the new mtime still syncs!
	evenLater := later.Add(time.Minute)
	if _, err := store.UpdateEntryModTime(ctx, "file-1", evenLater, true); err != nil {
		t.Fatal(err)
	}
	updated, err = store.MarkEntrySyncedClean(ctx, "file-1", renamed.Generation, SyncDirtyContent, later, 42, "aaa")
	if err != nil || !updated {
		t.Fatalf("expected MarkEntrySyncedClean to succeed keeping dirty_meta, updated=%v err=%v", updated, err)
	}
	got, err := store.GetByID(ctx, "file-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.SyncState != SyncDirtyMeta || got.OrigPath != "" || !got.ModTime.Equal(evenLater) || got.RemoteHash != "aaa" {
		t.Fatalf("unexpected post-MarkEntrySyncedClean state: %+v", got)
	}

	// MarkEntryTruncated must return ErrNotFound for a deleted/rebound ID instead of resurrecting it.
	if _, err := store.MarkEntryTruncated(ctx, "pending:gone", now, "empty", false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for absent ID, got %v", err)
	}
}

func TestListConflictsPreservesAndResolvesNonASCIIPaths(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	conflictPath := "Éclair.conflict-20261219-120000.md"
	if err := store.UpsertEntries(ctx, []Entry{{
		ItemID:    "pending:conflict-1",
		Path:      conflictPath,
		Name:      conflictPath,
		Size:      10,
		ModTime:   now,
		SyncState: SyncDirtyNew,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordConflict(ctx, ConflictRecord{
		ID:           "pending:conflict-1",
		OriginalPath: "Éclair.md",
		ConflictPath: conflictPath,
		RemoteItemID: "drive#1",
		DetectedAt:   now,
	}); err != nil {
		t.Fatal(err)
	}

	recs, err := store.ListConflicts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 {
		t.Fatalf("expected 1 conflict record for non-ASCII path %q, got %d", conflictPath, len(recs))
	}

	// ResolveConflict by Unicode case-folded path must also remove the record.
	if err := store.ResolveConflict(ctx, "éclair.conflict-20261219-120000.md"); err != nil {
		t.Fatal(err)
	}
	after, err := store.ListConflicts(ctx)
	if err != nil || len(after) != 0 {
		t.Fatalf("expected 0 conflicts after non-ASCII ResolveConflict, got %+v err=%v", after, err)
	}
}

func TestDeleteAndTombstoneRecordsMovedInChildrenAndOrphanBlobsEvictable(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:localdir", Path: "LocalDir", IsDir: true, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "remote-moved-1", Path: "LocalDir/keep.txt", Size: 5, ModTime: now, SyncState: SyncDirtyMeta, OrigPath: "Other/keep.txt"},
		{ItemID: "remote-syncdir", Path: "SyncedDir", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "remote-moved-2", Path: "SyncedDir/moved.txt", Size: 5, ModTime: now, SyncState: SyncDirtyMeta, OrigPath: "Other/moved.txt"},
	}); err != nil {
		t.Fatal(err)
	}

	if err := store.DeleteAndTombstone(ctx, "pending:localdir"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "remote-syncdir"); err != nil {
		t.Fatal(err)
	}

	tombs, err := store.ListTombstones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]string)
	for _, tb := range tombs {
		got[tb.ItemID] = tb.RemotePath
	}
	if got["remote-moved-1"] != "Other/keep.txt" {
		t.Fatalf("expected moved-in child inside dirty_new dir tombstoned at Other/keep.txt, got %+v", got)
	}
	if got["remote-syncdir"] != "SyncedDir" || got["remote-moved-2"] != "Other/moved.txt" {
		t.Fatalf("expected both SyncedDir and moved-in Other/moved.txt tombstoned, got %+v", got)
	}

	// M-4: stale orphaned pending:* blob (>60s old) is evictable; fresh (<60s old) is protected.
	oldTime := now.Add(-2 * time.Minute)
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID:     "pending:orphan",
		BlobKey:    "key-orphan",
		DiskSize:   10,
		State:      BlobHydrated,
		LastAccess: oldTime,
		UpdatedAt:  oldTime,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID:     "pending:fresh",
		BlobKey:    "key-fresh",
		DiskSize:   10,
		State:      BlobHydrated,
		LastAccess: now,
		UpdatedAt:  now,
	}); err != nil {
		t.Fatal(err)
	}
	evictable, err := store.ListEvictableBlobsLRU(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(evictable) != 1 || evictable[0].ItemID != "pending:orphan" {
		t.Fatalf("expected only stale pending:orphan evictable, got %+v", evictable)
	}
}

func TestHotQueriesUsePartialIndexesWithoutAnalyze(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-a", Path: "Docs", Name: "Docs", IsDir: true, ModTime: now, SyncState: SyncDirtyMeta, OrigPath: "OldDocs"},
		{ItemID: "file-a", Path: "Docs/a.txt", Name: "a.txt", ModTime: now, SyncState: SyncClean},
		{ItemID: "file-b", Path: "Docs/sub/b.txt", Name: "b.txt", ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "file-c", Path: "Other/c.txt", Name: "c.txt", ModTime: now, SyncState: SyncDirtyMeta, OrigPath: "OldOther/c.txt"},
	}); err != nil {
		t.Fatal(err)
	}

	explain := func(query string, args ...any) string {
		t.Helper()
		rows, err := store.readDB.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query, args...)
		if err != nil {
			t.Fatalf("EXPLAIN QUERY PLAN failed: %v", err)
		}
		defer rows.Close()
		var details []string
		for rows.Next() {
			var (
				id, parent, notused int
				detail              string
			)
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			details = append(details, detail)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return strings.Join(details, " | ")
	}

	cases := []struct {
		name     string
		query    string
		args     []any
		mustHave string
		mustNot  []string
	}{
		{
			name: "ListPendingMoveBlockers",
			query: `SELECT ` + entrySelectCols + `
FROM entries
WHERE sync_state != 'clean'
  AND orig_path_lower != ''
  AND orig_path_lower IN (?, ?, ?)
  AND item_id != ?`,
			args:     []any{"olddocs/sub/file.txt", "olddocs", "olddocs/sub", "x"},
			mustHave: "idx_entries_orig_path_lower",
			mustNot:  []string{"sqlite_autoindex_entries_2", "SCAN entries"},
		},
		{
			name: "ListPendingMovesUnder_dir",
			query: `SELECT ` + entrySelectCols + `
FROM entries
WHERE sync_state != 'clean'
  AND orig_path_lower != ''
  AND orig_path_lower = ?
UNION ALL
SELECT ` + entrySelectCols + `
FROM entries
WHERE sync_state != 'clean'
  AND orig_path_lower != ''
  AND orig_path_lower > ? AND orig_path_lower < ?`,
			args:     []any{"olddocs", "olddocs/", "olddocs0"},
			mustHave: "idx_entries_orig_path_lower",
			mustNot:  []string{"sqlite_autoindex_entries_2", "SCAN entries"},
		},
		{
			name: "ListPendingMovesUnder_file",
			query: `SELECT ` + entrySelectCols + `
FROM entries
WHERE sync_state != 'clean'
  AND orig_path_lower != ''
  AND orig_path_lower = ?`,
			args:     []any{"oldother/c.txt"},
			mustHave: "idx_entries_orig_path_lower",
			mustNot:  []string{"sqlite_autoindex_entries_2", "SCAN entries"},
		},
		{
			name: "CountPendingMutations",
			query: `SELECT COUNT(*)
FROM entries
WHERE sync_state != 'clean'
  AND is_dir IN (0, 1)
  AND path != ''
  AND LOWER(path) != '.trash'
  AND NOT (LOWER(path) >= '.trash-' AND LOWER(path) < '.trash.')`,
			mustHave: "idx_entries_dirty_order",
			mustNot:  []string{"idx_entries_sync_state"},
		},
		{
			name: "ListDirtyEntries",
			query: `SELECT ` + entrySelectCols + `
FROM entries
WHERE sync_state != 'clean' AND is_dir IN (0, 1) AND path != ''`,
			mustHave: "idx_entries_dirty_order",
			mustNot:  []string{"sqlite_autoindex_entries_2"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := explain(tc.query, tc.args...)
			if !strings.Contains(plan, tc.mustHave) {
				t.Fatalf("expected plan to contain %q, got: %s", tc.mustHave, plan)
			}
			for _, bad := range tc.mustNot {
				if strings.Contains(plan, bad) {
					t.Fatalf("expected plan NOT to contain %q, got: %s", bad, plan)
				}
			}
		})
	}

	// Verify ListPinnedFiles across empty, non-recursive file, overlapping recursive dir, and recursive root pins.
	if got, err := store.ListPinnedFiles(ctx); err != nil || len(got) != 0 {
		t.Fatalf("expected no pinned files when pins table is empty, got %+v err=%v", got, err)
	}
	if err := store.SetPin(ctx, "Other/c.txt", false); err != nil {
		t.Fatal(err)
	}
	got, err := store.ListPinnedFiles(ctx)
	if err != nil || len(got) != 1 || got[0].ItemID != "file-c" {
		t.Fatalf("expected only file-c for non-recursive pin, got %+v err=%v", got, err)
	}
	if err := store.SetPin(ctx, "Docs", true); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Docs/a.txt", false); err != nil {
		t.Fatal(err)
	}
	got, err = store.ListPinnedFiles(ctx)
	if err != nil || len(got) != 3 {
		t.Fatalf("expected 3 unique pinned files across overlapping pins, got %+v err=%v", got, err)
	}
	if err := store.SetPin(ctx, "", true); err != nil {
		t.Fatal(err)
	}
	got, err = store.ListPinnedFiles(ctx)
	if err != nil || len(got) != 3 {
		t.Fatalf("expected 3 non-dir entries for recursive root pin, got %+v err=%v", got, err)
	}
}

func TestRemoteTrashCRUDExpiryAndDeleteCascade(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "local:dir1", Path: ".Trash-1000/files/Folder", Name: "Folder", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "local:f1", Path: ".Trash-1000/files/Folder/doc.txt", Name: "doc.txt", Size: 100, ModTime: now, SyncState: SyncClean},
		{ItemID: "local:f2", Path: ".Trash-1000/files/old.txt", Name: "old.txt", Size: 50, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	if err := store.UpsertRemoteTrash(ctx, RemoteTrashRecord{
		LocalItemID:  "local:dir1",
		RemoteItemID: "rem-dir-1",
		RemotePath:   "Folder",
		IsDir:        true,
		TrashedAt:    now,
		ExpiresAt:    now.Add(30 * 24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRemoteTrash(ctx, RemoteTrashRecord{
		LocalItemID:  "local:f1",
		RemoteItemID: "rem-f1",
		RemotePath:   "Folder/doc.txt",
		IsDir:        false,
		TrashedAt:    now,
		ExpiresAt:    now.Add(30 * 24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRemoteTrash(ctx, RemoteTrashRecord{
		LocalItemID:  "local:f2",
		RemoteItemID: "rem-f2",
		RemotePath:   "old.txt",
		IsDir:        false,
		TrashedAt:    now.Add(-40 * 24 * time.Hour),
		ExpiresAt:    now.Add(-10 * 24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	if n, err := store.CountRemoteTrash(ctx); err != nil || n != 3 {
		t.Fatalf("CountRemoteTrash = %d err=%v, want 3", n, err)
	}
	if got, err := store.GetRemoteTrash(ctx, "local:f1"); err != nil || got.RemoteItemID != "rem-f1" {
		t.Fatalf("GetRemoteTrash = %+v err=%v", got, err)
	}
	if got, err := store.GetRemoteTrashByRemoteID(ctx, "rem-f2"); err != nil || got.LocalItemID != "local:f2" {
		t.Fatalf("GetRemoteTrashByRemoteID = %+v err=%v", got, err)
	}

	expired, err := store.ListExpiredRemoteTrash(ctx, now)
	if err != nil || len(expired) != 1 || expired[0].LocalItemID != "local:f2" {
		t.Fatalf("ListExpiredRemoteTrash = %+v err=%v, want [local:f2]", expired, err)
	}

	// DeleteByID on folder cascades remote_trash cleanup to both dir and child.
	if err := store.DeleteByID(ctx, "local:dir1"); err != nil {
		t.Fatal(err)
	}
	if n, err := store.CountRemoteTrash(ctx); err != nil || n != 1 {
		t.Fatalf("CountRemoteTrash after dir DeleteByID = %d err=%v, want 1", n, err)
	}
	// DeleteAndTombstone on single local file also removes its remote_trash row.
	if err := store.DeleteAndTombstone(ctx, "local:f2"); err != nil {
		t.Fatal(err)
	}
	if n, err := store.CountRemoteTrash(ctx); err != nil || n != 0 {
		t.Fatalf("CountRemoteTrash after DeleteAndTombstone = %d err=%v, want 0", n, err)
	}
}

func TestMoveBlob(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	oldTime := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)

	if err := store.MoveBlob(ctx, "missing", "dst"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MoveBlob(missing) = %v, want ErrNotFound", err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID:       "local:src",
		BlobKey:      "key-src",
		DiskSize:     42,
		QuickXorHash: "deadbeef",
		State:        BlobHydrated,
		LastAccess:   oldTime,
		UpdatedAt:    oldTime,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID:       "rem:dst",
		BlobKey:      "key-old-dst",
		DiskSize:     10,
		QuickXorHash: "00000000",
		State:        BlobHydrated,
		LastAccess:   oldTime,
		UpdatedAt:    oldTime,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.MoveBlob(ctx, "local:src", "rem:dst"); err != nil {
		t.Fatalf("MoveBlob: %v", err)
	}
	if _, err := store.GetBlob(ctx, "local:src"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected old blob row removed, err=%v", err)
	}
	got, err := store.GetBlob(ctx, "rem:dst")
	if err != nil {
		t.Fatalf("GetBlob(rem:dst): %v", err)
	}
	if got.BlobKey != "key-src" || got.DiskSize != 42 || got.QuickXorHash != "deadbeef" {
		t.Fatalf("unexpected moved blob record: %+v", got)
	}
	if !got.LastAccess.After(oldTime) {
		t.Fatalf("expected LastAccess refreshed as MRU, old=%v got=%v", oldTime, got.LastAccess)
	}
}

func TestCacheStatsAndBlobDiskSizeTracking(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pin-clean", Path: "Pin/a.bin", Name: "a.bin", Size: 1000, ModTime: now, SyncState: SyncClean},
		{ItemID: "pin-dirty", Path: "Pin/b.bin", Name: "b.bin", Size: 500, ModTime: now, SyncState: SyncDirtyContent},
		{ItemID: "unpin-clean", Path: "Other/c.bin", Name: "c.bin", Size: 300, ModTime: now, SyncState: SyncClean},
		{ItemID: "unpin-dirty", Path: "Other/d.bin", Name: "d.bin", Size: 400, ModTime: now, SyncState: SyncDirtyContent},
		{ItemID: "local:t1", Path: ".Trash-1000/files/t.bin", Name: "t.bin", Size: 200, ModTime: now, SyncState: SyncClean},
		{ItemID: "stale-zero", Path: "Other/stale.bin", Name: "stale.bin", Size: 777, ModTime: now, SyncState: SyncDirtyContent},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Pin", true); err != nil {
		t.Fatal(err)
	}
	for id, sz := range map[string]int64{
		"pin-clean":   1000,
		"pin-dirty":   500,
		"unpin-clean": 300,
		"unpin-dirty": 0, // updated via FinalizeWriterClose
		"local:t1":    200,
		"stale-zero":  0, // healed by migrate on reopen
	} {
		if err := store.UpsertBlob(ctx, BlobRecord{
			ItemID:       id,
			BlobKey:      "key-" + id,
			DiskSize:     sz,
			QuickXorHash: "aaaa",
			State:        BlobHydrated,
			LastAccess:   now,
			UpdatedAt:    now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// FinalizeWriterClose updates blobs.disk_size immediately and clears stale hash.
	if _, err := store.FinalizeWriterClose(ctx, "unpin-dirty", 400, now, true, false); err != nil {
		t.Fatalf("FinalizeWriterClose: %v", err)
	}
	if b, err := store.GetBlob(ctx, "unpin-dirty"); err != nil || b.DiskSize != 400 || b.QuickXorHash != "" {
		t.Fatalf("expected FinalizeWriterClose to set disk_size=400 and clear hash, got %+v err=%v", b, err)
	}

	// UpdateEntrySize also updates blobs.disk_size and clears stale hash when size changes.
	if err := store.UpdateEntrySize(ctx, "unpin-clean", 350, true); err != nil {
		t.Fatalf("UpdateEntrySize: %v", err)
	}
	if b, err := store.GetBlob(ctx, "unpin-clean"); err != nil || b.DiskSize != 350 || b.QuickXorHash != "" {
		t.Fatalf("expected UpdateEntrySize to set disk_size=350 and clear hash, got %+v err=%v", b, err)
	}

	// Reopening triggers migrate() backfill for stale disk_size=0 blobs.
	_ = store.Close()
	store, err = OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if b, err := store.GetBlob(ctx, "stale-zero"); err != nil || b.DiskSize != 777 || b.QuickXorHash != "" {
		t.Fatalf("expected migrate backfill disk_size=777, got %+v err=%v", b, err)
	}

	st, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Total: 1000 + 500 + 350 + 400 + 200 + 777 = 3227
	// Pinned: 1000 + 500 = 1500
	// Unpinned: 3227 - 1500 = 1727
	// Dirty (all): 500 + 350 + 400 + 777 = 2027
	// UnpinnedProtected (no double-count, excludes pinned): 350 + 400 + 200 + 777 = 1727
	if st.TotalBytes != 3227 || st.PinnedBytes != 1500 || st.UnpinnedBytes != 1727 || st.DirtyBytes != 2027 || st.UnpinnedProtectedBytes != 1727 {
		t.Fatalf("unexpected CacheStats: %+v", st)
	}
}

func TestGetCacheStatsFastQueryAndCacheInvalidation(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)

	// 0 pins, 0 blobs.
	st, err := store.GetCacheStats(ctx)
	if err != nil || st != (CacheStats{}) {
		t.Fatalf("expected empty CacheStats, got %+v err=%v", st, err)
	}

	// Seed files, dirs, root-owned dir with nested non-root override, local & pending & orphan blobs.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-p", ParentID: "root", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now},
		{ItemID: "f-p1", ParentID: "dir-p", Path: "Pinned/a.txt", Name: "a.txt", Size: 100, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-p2", ParentID: "dir-p", Path: "Pinned/b.txt", Name: "b.txt", Size: 200, ModTime: now, SyncState: SyncDirtyContent},
		{ItemID: "f-single", ParentID: "root", Path: "single.txt", Name: "single.txt", Size: 300, ModTime: now, SyncState: SyncClean},
		{ItemID: "dir-root", ParentID: "root", Path: "RootDir", Name: "RootDir", IsDir: true, ModTime: now, PermOwner: "root"},
		{ItemID: "f-root-inh", ParentID: "dir-root", Path: "RootDir/inh.txt", Name: "inh.txt", Size: 400, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-root-ovr", ParentID: "dir-root", Path: "RootDir/user.txt", Name: "user.txt", Size: 500, ModTime: now, SyncState: SyncClean, PermOwner: "alice"},
		{ItemID: "local:1", ParentID: "root", Path: ".Trash-1000/x", Name: "x", Size: 60, ModTime: now, SyncState: SyncClean},
		{ItemID: "pending:1", ParentID: "root", Path: "new.txt", Name: "new.txt", Size: 70, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "f-clean", ParentID: "root", Path: "clean.txt", Name: "clean.txt", Size: 800, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	for _, b := range []BlobRecord{
		{ItemID: "f-p1", BlobKey: "k-p1", DiskSize: 100, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "f-p2", BlobKey: "k-p2", DiskSize: 200, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "f-single", BlobKey: "k-s", DiskSize: 300, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "f-root-inh", BlobKey: "k-ri", DiskSize: 400, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "f-root-ovr", BlobKey: "k-ro", DiskSize: 500, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "local:1", BlobKey: "k-l1", DiskSize: 60, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "pending:1", BlobKey: "k-pd1", DiskSize: 70, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "f-clean", BlobKey: "k-c", DiskSize: 800, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "orphan-1", BlobKey: "k-o1", DiskSize: 90, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
	} {
		if err := store.UpsertBlob(ctx, b); err != nil {
			t.Fatal(err)
		}
	}

	// Before any pin: Total=2520, Pinned=0, Dirty=270 (f-p2 + pending:1), UnpinnedProtected=730 (f-p2 + f-root-inh + local:1 + pending:1).
	st, err = store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.TotalBytes != 2520 || st.PinnedBytes != 0 || st.DirtyBytes != 270 || st.UnpinnedProtectedBytes != 730 || st.BlobCount != 9 {
		t.Fatalf("pre-pin stats mismatch: %+v", st)
	}

	// SetPin recursive dir + non-recursive file invalidates cache.
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "single.txt", false); err != nil {
		t.Fatal(err)
	}
	st, err = store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Pinned=100+200+300=600, Unpinned=1920, UnpinnedProtected=400+60+70=530
	if st.PinnedBytes != 600 || st.UnpinnedBytes != 1920 || st.UnpinnedProtectedBytes != 530 {
		t.Fatalf("post-pin stats mismatch: %+v", st)
	}

	// TouchBlob / TouchBlobsBatch must NOT invalidate statsGen.
	genBeforeTouch := store.statsGen.Load()
	if err := store.TouchBlob(ctx, "f-clean", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := store.TouchBlobsBatch(ctx, map[string]time.Time{"f-clean": now.Add(2 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	if store.statsGen.Load() != genBeforeTouch {
		t.Fatal("TouchBlob/TouchBlobsBatch must not invalidate statsGen")
	}

	// RemovePin invalidates.
	if err := store.RemovePin(ctx, "single.txt"); err != nil {
		t.Fatal(err)
	}
	if st, err = store.GetCacheStats(ctx); err != nil || st.PinnedBytes != 300 {
		t.Fatalf("expected PinnedBytes=300 after RemovePin, got %+v err=%v", st, err)
	}

	// UpdateEntryPermissions (root -> bob) removes root protection.
	if _, err := store.UpdateEntryPermissions(ctx, "dir-root", 0, "bob", "", now.Add(time.Second).UnixNano()); err != nil {
		t.Fatal(err)
	}
	if st, err = store.GetCacheStats(ctx); err != nil || st.UnpinnedProtectedBytes != 130 {
		t.Fatalf("expected UnpinnedProtectedBytes=130 after chown root->bob, got %+v err=%v", st, err)
	}

	// MarkEntryDirtyContent on f-clean adds 800 dirty & protected bytes.
	if err := store.MarkEntryDirtyContent(ctx, "f-clean"); err != nil {
		t.Fatal(err)
	}
	if st, err = store.GetCacheStats(ctx); err != nil || st.DirtyBytes != 1070 || st.UnpinnedProtectedBytes != 930 {
		t.Fatalf("after MarkEntryDirtyContent: %+v err=%v", st, err)
	}

	// UpdateEntrySize updates disk_size of f-clean to 1200.
	if err := store.UpdateEntrySize(ctx, "f-clean", 1200, true); err != nil {
		t.Fatal(err)
	}
	if st, err = store.GetCacheStats(ctx); err != nil || st.TotalBytes != 2920 || st.DirtyBytes != 1470 {
		t.Fatalf("after UpdateEntrySize: %+v err=%v", st, err)
	}

	// MarkEntrySyncedClean clears dirty state on f-clean.
	eClean, _ := store.GetByID(ctx, "f-clean")
	if ok, err := store.MarkEntrySyncedClean(ctx, "f-clean", eClean.Generation, SyncDirtyContent, eClean.ModTime, 1200, ""); err != nil || !ok {
		t.Fatalf("MarkEntrySyncedClean: ok=%v err=%v", ok, err)
	}
	if st, err = store.GetCacheStats(ctx); err != nil || st.DirtyBytes != 270 || st.UnpinnedProtectedBytes != 130 {
		t.Fatalf("after MarkEntrySyncedClean: %+v err=%v", st, err)
	}

	// FinalizeWriterClose marks f-clean dirty again with size 1000.
	if _, err := store.FinalizeWriterClose(ctx, "f-clean", 1000, now, false, false); err != nil {
		t.Fatal(err)
	}
	if st, err = store.GetCacheStats(ctx); err != nil || st.DirtyBytes != 1270 {
		t.Fatalf("after FinalizeWriterClose: %+v err=%v", st, err)
	}

	// UpdateEntryModTime invalidates statsGen.
	g := store.statsGen.Load()
	if _, err := store.UpdateEntryModTime(ctx, "f-root-ovr", now.Add(time.Minute), true); err != nil {
		t.Fatal(err)
	}
	if store.statsGen.Load() == g {
		t.Fatal("expected UpdateEntryModTime to invalidate statsGen")
	}

	// MarkEntryTruncated invalidates statsGen.
	g = store.statsGen.Load()
	if _, err := store.MarkEntryTruncated(ctx, "f-root-ovr", now, "", false); err != nil {
		t.Fatal(err)
	}
	if store.statsGen.Load() == g {
		t.Fatal("expected MarkEntryTruncated to invalidate statsGen")
	}

	// MoveBlob + DeleteBlob invalidate cache.
	if err := store.MoveBlob(ctx, "orphan-1", "orphan-2"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteBlob(ctx, "orphan-2"); err != nil {
		t.Fatal(err)
	}
	if st, err = store.GetCacheStats(ctx); err != nil || st.BlobCount != 8 {
		t.Fatalf("expected BlobCount=8 after DeleteBlob, got %+v err=%v", st, err)
	}

	// RenameEntry out of pinned folder drops pinned byte count.
	if _, err := store.RenameEntry(ctx, "f-p1", "root", "unpinned-a.txt"); err != nil {
		t.Fatal(err)
	}
	if st, err = store.GetCacheStats(ctx); err != nil || st.PinnedBytes != 200 {
		t.Fatalf("expected PinnedBytes=200 after RenameEntry out of Pinned, got %+v err=%v", st, err)
	}

	// RebindItemID invalidates statsGen.
	g = store.statsGen.Load()
	if err := store.RebindItemID(ctx, "pending:1", Entry{
		ItemID: "real-1", ParentID: "root", Path: "new.txt", Name: "new.txt", Size: 70, ModTime: now, SyncState: SyncClean,
	}); err != nil {
		t.Fatal(err)
	}
	if store.statsGen.Load() == g {
		t.Fatal("expected RebindItemID to invalidate statsGen")
	}

	// DeleteByID and DeleteAndTombstone invalidate statsGen.
	g = store.statsGen.Load()
	if err := store.DeleteByID(ctx, "real-1"); err != nil {
		t.Fatal(err)
	}
	if store.statsGen.Load() == g {
		t.Fatal("expected DeleteByID to invalidate statsGen")
	}
	g = store.statsGen.Load()
	if err := store.DeleteAndTombstone(ctx, "f-p2"); err != nil {
		t.Fatal(err)
	}
	if store.statsGen.Load() == g {
		t.Fatal("expected DeleteAndTombstone to invalidate statsGen")
	}

	// Recursive root pin covers all remaining entry-backed blobs (2360 B),
	// while blobs for deleted real-1 (70 B) and f-p2 (200 B) remain unpinned orphans (270 B).
	if err := store.SetPin(ctx, "", true); err != nil {
		t.Fatal(err)
	}
	st, err = store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.TotalBytes != 2630 || st.PinnedBytes != 2360 || st.UnpinnedBytes != 270 {
		t.Fatalf("expected root pin to cover 2360B entry-backed blobs and leave 270B orphaned blobs unpinned: %+v", st)
	}
}

func TestPendingPinnedFilesAndCount(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-sub", ParentID: "root", Path: "Docs/Sub", Name: "Sub", IsDir: true, ModTime: now},
		{ItemID: "f-uncached", ParentID: "d-sub", Path: "Docs/Sub/uncached.txt", Name: "uncached.txt", Size: 10, ModTime: now, QuickXorHash: "aaaa", SyncState: SyncClean},
		{ItemID: "f-ok", ParentID: "d-sub", Path: "Docs/Sub/ok.txt", Name: "ok.txt", Size: 10, ModTime: now, QuickXorHash: "bbbb", SyncState: SyncClean},
		{ItemID: "f-stalehash", ParentID: "d-sub", Path: "Docs/Sub/stalehash.txt", Name: "stalehash.txt", Size: 10, ModTime: now, QuickXorHash: "CCCC", SyncState: SyncClean},
		{ItemID: "f-stalestate", ParentID: "d-sub", Path: "Docs/Sub/stalestate.txt", Name: "stalestate.txt", Size: 10, ModTime: now, QuickXorHash: "dddd", SyncState: SyncClean},
		{ItemID: "f-dirty", ParentID: "d-sub", Path: "Docs/Sub/dirty.txt", Name: "dirty.txt", Size: 10, ModTime: now, QuickXorHash: "eeee", SyncState: SyncDirtyContent},
		{ItemID: "local:p", ParentID: "d-sub", Path: "Docs/Sub/local.txt", Name: "local.txt", Size: 10, ModTime: now, SyncState: SyncClean},
		{ItemID: "pending:p", ParentID: "d-sub", Path: "Docs/Sub/pending.txt", Name: "pending.txt", Size: 10, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "f-unpinned", ParentID: "root", Path: "Other/x.txt", Name: "x.txt", Size: 10, ModTime: now, QuickXorHash: "ffff", SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	for _, b := range []BlobRecord{
		{ItemID: "f-ok", BlobKey: "k-ok", DiskSize: 10, QuickXorHash: "bbbb", State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "f-stalehash", BlobKey: "k-sh", DiskSize: 10, QuickXorHash: "old1", State: BlobHydrated, LastAccess: now, UpdatedAt: now},
		{ItemID: "f-stalestate", BlobKey: "k-ss", DiskSize: 10, QuickXorHash: "dddd", State: BlobStale, LastAccess: now, UpdatedAt: now},
	} {
		if err := store.UpsertBlob(ctx, b); err != nil {
			t.Fatal(err)
		}
	}

	// No pins -> 0 pending.
	if cnt, err := store.CountPendingPinnedFiles(ctx); err != nil || cnt != 0 {
		t.Fatalf("expected 0 pending without pins, got %d err=%v", cnt, err)
	}
	if list, err := store.ListPendingPinnedFiles(ctx); err != nil || len(list) != 0 {
		t.Fatalf("expected empty list without pins, got %+v err=%v", list, err)
	}

	// Overlapping recursive pins must deduplicate results.
	if err := store.SetPin(ctx, "Docs", true); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Docs/Sub", true); err != nil {
		t.Fatal(err)
	}

	cnt, err := store.CountPendingPinnedFiles(ctx)
	if err != nil || cnt != 3 {
		t.Fatalf("expected 3 pending pinned files (uncached, stalehash, stalestate), got %d err=%v", cnt, err)
	}
	list, err := store.ListPendingPinnedFiles(ctx)
	if err != nil || len(list) != 3 {
		t.Fatalf("expected 3 entries, got %+v err=%v", list, err)
	}
	wantIDs := []string{"f-stalehash", "f-stalestate", "f-uncached"}
	for i, want := range wantIDs {
		if list[i].ItemID != want {
			t.Fatalf("index %d: got %s, want %s", i, list[i].ItemID, want)
		}
	}

	// Recursive root pin adds f-unpinned -> 4 pending (cache invalidated automatically).
	if err := store.SetPin(ctx, "", true); err != nil {
		t.Fatal(err)
	}
	if cnt, err = store.CountPendingPinnedFiles(ctx); err != nil || cnt != 4 {
		t.Fatalf("expected 4 pending after root pin, got %d err=%v", cnt, err)
	}

	// Hydrating f-uncached drops count to 3.
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID: "f-uncached", BlobKey: "k-u", DiskSize: 10, QuickXorHash: "aaaa", State: BlobHydrated, LastAccess: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if cnt, err = store.CountPendingPinnedFiles(ctx); err != nil || cnt != 3 {
		t.Fatalf("expected 3 pending after hydrating f-uncached, got %d err=%v", cnt, err)
	}
}

func TestLookupChildAndGetEntryWithBlobByID(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f1", ParentID: "root", Path: "Docs/Readme.md", Name: "Readme.md", Size: 42, ModTime: now},
		{ItemID: "l1", ParentID: "root", Path: "Docs/Link.rclonelink", Name: "Link.rclonelink", Size: 7, ModTime: now},
		{ItemID: "b1", ParentID: "root", Path: "Docs/Both", Name: "Both", Size: 10, ModTime: now},
		{ItemID: "b2", ParentID: "root", Path: "Docs/Both.rclonelink", Name: "Both.rclonelink", Size: 11, ModTime: now},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID: "f1", BlobKey: "bk-f1", DiskSize: 42, QuickXorHash: "abcd", State: BlobHydrated, LastAccess: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	// Wrong case must miss local LookupChild.
	if d, l, err := store.LookupChild(ctx, "docs/readme.md", "docs/readme.md.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("wrong case should miss: d=%+v l=%+v err=%v", d, l, err)
	}
	// Direct only (exact case).
	d, l, err := store.LookupChild(ctx, "Docs/Readme.md", "Docs/Readme.md.rclonelink")
	if err != nil || d == nil || d.ItemID != "f1" || l != nil {
		t.Fatalf("direct only: d=%+v l=%+v err=%v", d, l, err)
	}
	// Link only.
	d, l, err = store.LookupChild(ctx, "Docs/Link", "Docs/Link.rclonelink")
	if err != nil || d != nil || l == nil || l.ItemID != "l1" {
		t.Fatalf("link only: d=%+v l=%+v err=%v", d, l, err)
	}
	// Both present.
	d, l, err = store.LookupChild(ctx, "Docs/Both", "Docs/Both.rclonelink")
	if err != nil || d == nil || d.ItemID != "b1" || l == nil || l.ItemID != "b2" {
		t.Fatalf("both: d=%+v l=%+v err=%v", d, l, err)
	}
	// Neither present.
	d, l, err = store.LookupChild(ctx, "Docs/Nope", "Docs/Nope.rclonelink")
	if err != nil || d != nil || l != nil {
		t.Fatalf("neither: d=%+v l=%+v err=%v", d, l, err)
	}

	// GetEntryWithBlobByID: with blob, without blob, missing.
	e, b, err := store.GetEntryWithBlobByID(ctx, "f1")
	if err != nil || e == nil || e.ItemID != "f1" || b == nil || b.BlobKey != "bk-f1" || b.DiskSize != 42 {
		t.Fatalf("with blob: e=%+v b=%+v err=%v", e, b, err)
	}
	e, b, err = store.GetEntryWithBlobByID(ctx, "l1")
	if err != nil || e == nil || e.ItemID != "l1" || b != nil {
		t.Fatalf("without blob: e=%+v b=%+v err=%v", e, b, err)
	}
	if _, _, err := store.GetEntryWithBlobByID(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestPreparedStatementsConcurrentAndMemoryMode(t *testing.T) {
	ctx := context.Background()
	mem, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatalf("OpenSQLite(:memory:): %v", err)
	}
	now := time.Now().UTC()
	if err := mem.UpsertEntries(ctx, []Entry{{ItemID: "m1", ParentID: "root", Path: "m.txt", Name: "m.txt", Size: 5, ModTime: now}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := mem.GetEntryWithBlobByID(ctx, "m1"); err != nil {
		t.Fatal(err)
	}
	if err := mem.Close(); err != nil {
		t.Fatalf("Close(:memory:): %v", err)
	}

	store, err := OpenSQLite(filepath.Join(t.TempDir(), "conc.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.UpsertEntries(ctx, []Entry{{ItemID: "c1", ParentID: "root", Path: "c.txt", Name: "c.txt", Size: 5, ModTime: now}}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "c1", BlobKey: "ck1", DiskSize: 5, State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if _, err := store.GetByPath(ctx, "c.txt"); err != nil {
					errCh <- err
					return
				}
				if _, _, err := store.LookupChild(ctx, "c.txt", "c.txt.rclonelink"); err != nil {
					errCh <- err
					return
				}
				if _, _, err := store.GetEntryWithBlobByID(ctx, "c1"); err != nil {
					errCh <- err
					return
				}
				if _, err := store.GetBlob(ctx, "c1"); err != nil {
					errCh <- err
					return
				}
				if _, err := store.ListChildren(ctx, ""); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent prepared stmt error: %v", e)
	}
}

func TestStmtHasRootOwnerUsesPartialIndex(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "plan.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	rows, err := store.readDB.QueryContext(ctx, "EXPLAIN QUERY PLAN "+hasRootOwnerSQL)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN failed: %v", err)
	}
	defer rows.Close()

	var plans []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		plans = append(plans, detail)
	}
	joined := strings.Join(plans, "\n")
	if !strings.Contains(joined, "idx_entries_perm_overrides") {
		t.Fatalf("expected hasRootOwnerSQL to use partial index idx_entries_perm_overrides, got plan:\n%s", joined)
	}
}

func TestIncrementalCacheStatsAndPendingPinsMatchFullRecompute(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "inc.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	recomputeAndAssert := func(step string, expectCacheStayedWarm bool) {
		t.Helper()
		store.statsCacheMu.Lock()
		csWarm := store.cacheStatsValid
		ppWarm := store.pendingPinValid
		store.statsCacheMu.Unlock()
		if expectCacheStayedWarm && (!csWarm || !ppWarm) {
			t.Fatalf("%s: expected incremental update to keep caches warm (cacheStatsValid=%v pendingPinValid=%v)", step, csWarm, ppWarm)
		}

		gotCS, err := store.GetCacheStats(ctx)
		if err != nil {
			t.Fatalf("%s: live GetCacheStats: %v", step, err)
		}
		gotPP, err := store.CountPendingPinnedFiles(ctx)
		if err != nil {
			t.Fatalf("%s: live CountPendingPinnedFiles: %v", step, err)
		}

		fresh, err := OpenSQLite(dbPath)
		if err != nil {
			t.Fatalf("%s: OpenSQLite fresh: %v", step, err)
		}
		wantCS, err := fresh.GetCacheStats(ctx)
		if err != nil {
			_ = fresh.Close()
			t.Fatalf("%s: fresh GetCacheStats: %v", step, err)
		}
		wantPP, err := fresh.CountPendingPinnedFiles(ctx)
		_ = fresh.Close()
		if err != nil {
			t.Fatalf("%s: fresh CountPendingPinnedFiles: %v", step, err)
		}
		if gotCS != wantCS {
			t.Fatalf("%s: CacheStats mismatch: live=%+v fresh=%+v", step, gotCS, wantCS)
		}
		if gotPP != wantPP {
			t.Fatalf("%s: PendingPinCount mismatch: live=%d fresh=%d", step, gotPP, wantPP)
		}
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-pin", ParentID: "root", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	// Warm both caches.
	recomputeAndAssert("initial warm", false)

	// 1. UpsertEntries (file create inside pinned dir -> pending +1).
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f1", ParentID: "dir-pin", Path: "Pinned/a.txt", Name: "a.txt", Size: 100, ModTime: now, QuickXorHash: "h1", SyncState: SyncClean},
		{ItemID: "f2", ParentID: "root", Path: "other.txt", Name: "other.txt", Size: 200, ModTime: now, QuickXorHash: "h2", SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpsertEntries create", true)

	// 2. UpsertBlob matching hash on f1 -> pending -1, pinned +100.
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f1", BlobKey: "k1", DiskSize: 100, QuickXorHash: "h1", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpsertBlob f1", true)

	// 3. UpsertBlob stale hash on f1 -> pending +1.
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f1", BlobKey: "k1", DiskSize: 120, QuickXorHash: "old", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpsertBlob f1 stale hash", true)

	// 4. UpdateEntrySize on f1 (promotes clean -> dirty_content -> pending -1, dirty +120).
	if err := store.UpdateEntrySize(ctx, "f1", 150, true); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpdateEntrySize f1", true)

	// 5. UpdateEntryModTime on f2 (clean -> dirty_meta).
	if _, err := store.UpdateEntryModTime(ctx, "f2", now.Add(time.Minute), true); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpdateEntryModTime f2", true)

	// 6. FinalizeWriterClose on f1.
	if _, err := store.FinalizeWriterClose(ctx, "f1", 180, now.Add(2*time.Minute), true, false); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("FinalizeWriterClose f1", true)

	// 7. MarkEntrySyncedClean on f1.
	e1, _ := store.GetByID(ctx, "f1")
	if ok, err := store.MarkEntrySyncedClean(ctx, "f1", e1.Generation, SyncDirtyContent, e1.ModTime, 180, "h1-new"); err != nil || !ok {
		t.Fatalf("MarkEntrySyncedClean: ok=%v err=%v", ok, err)
	}
	recomputeAndAssert("MarkEntrySyncedClean f1", true)

	// 8. MarkEntryTruncated on f1.
	if _, err := store.MarkEntryTruncated(ctx, "f1", now.Add(3*time.Minute), "empty", true); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("MarkEntryTruncated f1", true)

	// 9. MarkEntryDirtyContent on f2 + RecordHydratedRemoteMeta on f2.
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f2", BlobKey: "k2", DiskSize: 200, QuickXorHash: "h2", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpsertBlob f2", true)
	if _, err := store.RecordHydratedRemoteMeta(ctx, "f2", 210, "h2-v2", true); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("RecordHydratedRemoteMeta f2", true)

	// 10. MarkEntryDirtyContent on clean entry f3.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f3", ParentID: "dir-pin", Path: "Pinned/c.txt", Name: "c.txt", Size: 50, ModTime: now, QuickXorHash: "h3", SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkEntryDirtyContent(ctx, "f3"); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("MarkEntryDirtyContent f3", true)

	// 11. PromoteEntryToDirtyNew on f3.
	e3, _ := store.GetByID(ctx, "f3")
	if ok, err := store.PromoteEntryToDirtyNew(ctx, "f3", e3.Generation); err != nil || !ok {
		t.Fatalf("PromoteEntryToDirtyNew: ok=%v err=%v", ok, err)
	}
	recomputeAndAssert("PromoteEntryToDirtyNew f3", true)

	// 12. RenameEntry: move f2 INTO pinned dir, then move f1 OUT of pinned dir.
	if _, err := store.RenameEntry(ctx, "f2", "dir-pin", "Pinned/moved-in.txt"); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("RenameEntry f2 into Pinned", true)
	if _, err := store.RenameEntry(ctx, "f1", "root", "moved-out.txt"); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("RenameEntry f1 out of Pinned", true)

	// 13. RebindItemID: pending file -> permanent ID.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:abc", ParentID: "dir-pin", Path: "Pinned/p.txt", Name: "p.txt", Size: 75, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "pending:abc", BlobKey: "kp", DiskSize: 75, QuickXorHash: "hp", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("pending:abc created", true)
	if err := store.RebindItemID(ctx, "pending:abc", Entry{
		ItemID: "real-abc", ParentID: "dir-pin", Path: "Pinned/p.txt", Name: "p.txt", Size: 75, ModTime: now, QuickXorHash: "hp", SyncState: SyncClean,
	}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("RebindItemID pending->real", true)

	// 14. MoveBlob + DeleteBlob.
	if err := store.MoveBlob(ctx, "real-abc", "f3"); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("MoveBlob real-abc->f3", true)
	if err := store.DeleteBlob(ctx, "f3"); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("DeleteBlob f3", true)

	// 15. DeleteByID & DeleteAndTombstone on files.
	if err := store.DeleteByID(ctx, "f2"); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("DeleteByID f2", true)
	if err := store.DeleteAndTombstone(ctx, "f1"); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("DeleteAndTombstone f1", true)
}

func TestReadCacheCoherenceNegativeEvictionAndIsolation(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "rc.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)

	// Negative lookup caches miss, then UpsertEntries invalidates it.
	if d, l, err := store.LookupChild(ctx, "Docs/a.txt", "Docs/a.txt.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("expected miss: d=%+v l=%+v err=%v", d, l, err)
	}
	if _, err := store.GetByPath(ctx, "Docs/a.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-d", ParentID: "root", Path: "Docs", Name: "Docs", IsDir: true, ModTime: now},
		{ItemID: "fa", ParentID: "dir-d", Path: "Docs/a.txt", Name: "a.txt", Size: 10, ModTime: now},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "fa", BlobKey: "ka", DiskSize: 10, State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}

	// Verify clone isolation: mutating returned Entry / BlobRecord does not corrupt cache.
	gotE, gotB, err := store.GetEntryWithBlobByID(ctx, "fa")
	if err != nil || gotE == nil || gotB == nil {
		t.Fatalf("GetEntryWithBlobByID: e=%+v b=%+v err=%v", gotE, gotB, err)
	}
	gotE.Name = "CORRUPTED"
	gotB.DiskSize = 99999
	gotE2, gotB2, err := store.GetEntryWithBlobByID(ctx, "fa")
	if err != nil || gotE2.Name != "a.txt" || gotB2.DiskSize != 10 {
		t.Fatalf("read cache was mutated via returned pointer: e=%+v b=%+v err=%v", gotE2, gotB2, err)
	}

	// TouchBlob & TouchBlobsBatch reflect in cached BlobRecord.LastAccess.
	t1 := now.Add(5 * time.Second)
	if err := store.TouchBlob(ctx, "fa", t1); err != nil {
		t.Fatal(err)
	}
	if _, b, err := store.GetEntryWithBlobByID(ctx, "fa"); err != nil || !b.LastAccess.Equal(t1) {
		t.Fatalf("expected LastAccess=%v after TouchBlob, got %+v err=%v", t1, b, err)
	}
	t2 := now.Add(15 * time.Second)
	if err := store.TouchBlobsBatch(ctx, map[string]time.Time{"fa": t2}); err != nil {
		t.Fatal(err)
	}
	if _, b, err := store.GetEntryWithBlobByID(ctx, "fa"); err != nil || !b.LastAccess.Equal(t2) {
		t.Fatalf("expected LastAccess=%v after TouchBlobsBatch, got %+v err=%v", t2, b, err)
	}

	// Negative cache for new path cleared by RenameEntry.
	if _, err := store.GetByPath(ctx, "Docs/b.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for Docs/b.txt, got %v", err)
	}
	if _, err := store.RenameEntry(ctx, "fa", "dir-d", "Docs/b.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetByPath(ctx, "Docs/a.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected old path Docs/a.txt evicted, got %v", err)
	}
	if e, err := store.GetByPath(ctx, "Docs/b.txt"); err != nil || e.ItemID != "fa" {
		t.Fatalf("expected Docs/b.txt -> fa after rename, got %+v err=%v", e, err)
	}

	// RebindItemID updates cache for oldID, newID, and path.
	if err := store.RebindItemID(ctx, "fa", Entry{ItemID: "fa-real", ParentID: "dir-d", Path: "Docs/b.txt", Name: "b.txt", Size: 10, ModTime: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetByID(ctx, "fa"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected old ID fa evicted, got %v", err)
	}
	if e, err := store.GetByID(ctx, "fa-real"); err != nil || e.Path != "Docs/b.txt" {
		t.Fatalf("expected fa-real in cache, got %+v err=%v", e, err)
	}

	// Directory rename & DeleteByID / DeleteAndTombstone invalidate descendants.
	if _, err := store.RenameEntry(ctx, "dir-d", "root", "Docs2"); err != nil {
		t.Fatal(err)
	}
	if e, err := store.GetByPath(ctx, "Docs2/b.txt"); err != nil || e.ItemID != "fa-real" {
		t.Fatalf("expected Docs2/b.txt after dir rename, got %+v err=%v", e, err)
	}
	if _, err := store.GetByPath(ctx, "Docs/b.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected Docs/b.txt evicted after dir rename, got %v", err)
	}
	if err := store.DeleteByID(ctx, "dir-d"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetByPath(ctx, "Docs2/b.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected Docs2/b.txt evicted after dir DeleteByID, got %v", err)
	}

	// Concurrent readers + writers under -race.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "rc-1", ParentID: "root", Path: "rc1.txt", Name: "rc1.txt", Size: 10, ModTime: now},
	}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 60 {
				_, _, _ = store.LookupChild(ctx, "rc1.txt", "rc1.txt.rclonelink")
				_, _ = store.GetByPath(ctx, "rc1.txt")
				_, _ = store.GetByID(ctx, "rc-1")
				_, _, _ = store.GetEntryWithBlobByID(ctx, "rc-1")
				_, _ = store.GetCacheStats(ctx)
				_, _ = store.CountPendingPinnedFiles(ctx)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 40 {
			_ = store.UpsertBlob(ctx, BlobRecord{ItemID: "rc-1", BlobKey: "krc", DiskSize: int64(10 + i), State: BlobHydrated, LastAccess: now, UpdatedAt: now})
			_ = store.UpdateEntrySize(ctx, "rc-1", int64(10+i), i%2 == 0)
			if i%5 == 0 {
				_ = store.SetPin(ctx, "rc1.txt", false)
			} else if i%5 == 3 {
				_ = store.RemovePin(ctx, "rc1.txt")
			}
		}
	}()
	wg.Wait()
}

func TestListChildrenWithBlobsWarmsPathAndIDCache(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "warm.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-docs", ParentID: "root", Path: "Docs", Name: "Docs", IsDir: true, ModTime: now},
		{ItemID: "f-hyd", ParentID: "d-docs", Path: "Docs/hyd.txt", Name: "hyd.txt", Size: 123, ModTime: now, QuickXorHash: "aaaa", SyncState: SyncClean},
		{ItemID: "f-unc", ParentID: "d-docs", Path: "Docs/unc.txt", Name: "unc.txt", Size: 456, ModTime: now, QuickXorHash: "bbbb", SyncState: SyncClean},
		{ItemID: "d-sub", ParentID: "d-docs", Path: "Docs/Sub", Name: "Sub", IsDir: true, ModTime: now},
		{ItemID: "l-sym", ParentID: "d-docs", Path: "Docs/sym.rclonelink", Name: "sym.rclonelink", Size: 7, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID: "f-hyd", BlobKey: "bk-hyd", DiskSize: 123, QuickXorHash: "aaaa", State: BlobHydrated, LastAccess: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	plainList, err := store.ListChildren(ctx, "Docs")
	if err != nil {
		t.Fatal(err)
	}
	warmList, err := store.ListChildrenWithBlobs(ctx, "Docs", ".rclonelink")
	if err != nil {
		t.Fatal(err)
	}
	if len(warmList) != len(plainList) {
		t.Fatalf("ListChildrenWithBlobs len=%d want %d", len(warmList), len(plainList))
	}
	for i := range plainList {
		if warmList[i].ItemID != plainList[i].ItemID {
			t.Fatalf("index %d: got %s want %s", i, warmList[i].ItemID, plainList[i].ItemID)
		}
	}

	missesBefore := store.readCacheMisses.Load()

	// Every LookupChild (including negative .rclonelink and plain sibling) must hit RAM cache.
	if d, l, err := store.LookupChild(ctx, "Docs/hyd.txt", "Docs/hyd.txt.rclonelink"); err != nil || d == nil || d.ItemID != "f-hyd" || l != nil {
		t.Fatalf("LookupChild(hyd.txt): d=%+v l=%+v err=%v", d, l, err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/unc.txt", "Docs/unc.txt.rclonelink"); err != nil || d == nil || d.ItemID != "f-unc" || l != nil {
		t.Fatalf("LookupChild(unc.txt): d=%+v l=%+v err=%v", d, l, err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/Sub", "Docs/Sub.rclonelink"); err != nil || d == nil || d.ItemID != "d-sub" || l != nil {
		t.Fatalf("LookupChild(Sub): d=%+v l=%+v err=%v", d, l, err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/sym", "Docs/sym.rclonelink"); err != nil || d != nil || l == nil || l.ItemID != "l-sym" {
		t.Fatalf("LookupChild(sym): d=%+v l=%+v err=%v", d, l, err)
	}

	// Every GetEntryWithBlobByID must hit RAM cache with exact BlobRecord presence.
	if e, b, err := store.GetEntryWithBlobByID(ctx, "f-hyd"); err != nil || e == nil || b == nil || b.BlobKey != "bk-hyd" || b.DiskSize != 123 {
		t.Fatalf("GetEntryWithBlobByID(f-hyd): e=%+v b=%+v err=%v", e, b, err)
	}
	if e, b, err := store.GetEntryWithBlobByID(ctx, "f-unc"); err != nil || e == nil || b != nil {
		t.Fatalf("GetEntryWithBlobByID(f-unc): e=%+v b=%+v err=%v", e, b, err)
	}
	if missesAfter := store.readCacheMisses.Load(); missesAfter != missesBefore {
		t.Fatalf("expected 0 read cache misses after ListChildrenWithBlobs, got %d", missesAfter-missesBefore)
	}

	// Deleting a cached file must immediately be visible via LookupChild.
	if err := store.DeleteByID(ctx, "f-unc"); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/unc.txt", "Docs/unc.txt.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("expected deleted Docs/unc.txt absent after DeleteByID, got d=%+v l=%+v err=%v", d, l, err)
	}
}

func TestIncrementalStatsWithRootOwnedEntriesAndUnchangedDirUpserts(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "root-inc.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	recomputeAndAssert := func(step string, expectWarm bool) {
		t.Helper()
		store.statsCacheMu.Lock()
		csWarm := store.cacheStatsValid
		ppWarm := store.pendingPinValid
		store.statsCacheMu.Unlock()
		if expectWarm && (!csWarm || !ppWarm) {
			t.Fatalf("%s: expected caches to stay warm (cacheStatsValid=%v pendingPinValid=%v)", step, csWarm, ppWarm)
		}

		gotCS, err := store.GetCacheStats(ctx)
		if err != nil {
			t.Fatalf("%s: live GetCacheStats: %v", step, err)
		}
		gotPP, err := store.CountPendingPinnedFiles(ctx)
		if err != nil {
			t.Fatalf("%s: live CountPendingPinnedFiles: %v", step, err)
		}

		fresh, err := OpenSQLite(dbPath)
		if err != nil {
			t.Fatalf("%s: OpenSQLite fresh: %v", step, err)
		}
		wantCS, err := fresh.GetCacheStats(ctx)
		if err != nil {
			_ = fresh.Close()
			t.Fatalf("%s: fresh GetCacheStats: %v", step, err)
		}
		wantPP, err := fresh.CountPendingPinnedFiles(ctx)
		_ = fresh.Close()
		if err != nil {
			t.Fatalf("%s: fresh CountPendingPinnedFiles: %v", step, err)
		}
		if gotCS != wantCS {
			t.Fatalf("%s: CacheStats mismatch: live=%+v fresh=%+v", step, gotCS, wantCS)
		}
		if gotPP != wantPP {
			t.Fatalf("%s: PendingPinCount mismatch: live=%d fresh=%d", step, gotPP, wantPP)
		}
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-root", ParentID: "root", Path: "RootDir", Name: "RootDir", IsDir: true, ModTime: now, PermOwner: "root"},
		{ItemID: "f-inh", ParentID: "d-root", Path: "RootDir/inh.txt", Name: "inh.txt", Size: 100, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-sub", ParentID: "d-root", Path: "RootDir/Sub", Name: "Sub", IsDir: true, ModTime: now, PermOwner: "alice"},
		{ItemID: "f-user", ParentID: "d-sub", Path: "RootDir/Sub/user.txt", Name: "user.txt", Size: 200, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-pin", ParentID: "root", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now},
		{ItemID: "f-pin", ParentID: "d-pin", Path: "Pinned/p.txt", Name: "p.txt", Size: 300, ModTime: now, QuickXorHash: "hp", SyncState: SyncClean},
		{ItemID: "d-norm", ParentID: "root", Path: "Normal", Name: "Normal", IsDir: true, ModTime: now},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("initial warm with root-owned dir", false)

	// Unchanged-path directory metadata updates + new empty dir must NOT bump readCacheEpoch or drop stats cache.
	epochBefore := store.readCacheEpoch.Load()
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-norm", ParentID: "root", Path: "Normal", Name: "Normal", IsDir: true, ModTime: now.Add(time.Minute), ETag: "e2"},
		{ItemID: "d-pin", ParentID: "root", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now.Add(time.Minute), ETag: "e3"},
		{ItemID: "d-empty", ParentID: "root", Path: "NewEmptyDir", Name: "NewEmptyDir", IsDir: true, ModTime: now},
	}); err != nil {
		t.Fatal(err)
	}
	if store.readCacheEpoch.Load() != epochBefore {
		t.Fatal("unchanged-path directory UpsertEntries must not bump readCacheEpoch")
	}
	recomputeAndAssert("unchanged-path dir upsert + new empty dir", true)

	// File mutations WITH root-owned entries present must stay incremental and exact.
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f-inh", BlobKey: "k-inh", DiskSize: 100, State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpsertBlob root-inherited file", true)

	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f-user", BlobKey: "k-user", DiskSize: 200, State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpsertBlob alice-override file under root dir", true)

	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f-pin", BlobKey: "k-pin", DiskSize: 300, QuickXorHash: "hp", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpsertBlob pinned file", true)

	if err := store.UpdateEntrySize(ctx, "f-inh", 150, true); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpdateEntrySize root-inherited file", true)

	if err := store.MarkEntryDirtyContent(ctx, "f-user"); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("MarkEntryDirtyContent alice-override file", true)

	if err := store.DeleteBlob(ctx, "f-inh"); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("DeleteBlob root-inherited file", true)

	// Renaming a directory via UpsertEntries falls back safely and matches cold recompute.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-norm", ParentID: "root", Path: "NormalRenamed", Name: "NormalRenamed", IsDir: true, ModTime: now.Add(2 * time.Minute)},
	}); err != nil {
		t.Fatal(err)
	}
	recomputeAndAssert("UpsertEntries dir rename", false)
}

func TestNormalizePathFastPathMatchesSlowPath(t *testing.T) {
	slowNormalize := func(p string) string {
		p = strings.ReplaceAll(p, "\\", "/")
		p = strings.Trim(p, "\r\n")
		if p == "" || p == "/" || p == "." {
			return ""
		}
		cleaned := path.Clean("/" + p)
		cleaned = strings.TrimPrefix(cleaned, "/")
		if cleaned == "." {
			return ""
		}
		return cleaned
	}

	cases := []string{
		"", "/", ".", "..", "./", "../", "a/.", "a/..", "./a", "../a", "a/./b", "a/../b",
		"a/.hidden", "a/..foo", "a/b..c", "a/b.", "a/.b.", ".hidden", "..foo",
		" Leading/Trailing ", "Docs/sub/file.txt", "Docs/file.rclonelink",
		"/leading/slash", "trailing/slash/", "double//slash", "back\\slash", "crlf\r\n",
		"a/b\\c", "\r\na/b\r\n", "a/b/", "a//b/c",
	}
	for _, tc := range cases {
		got := NormalizePath(tc)
		want := slowNormalize(tc)
		if got != want {
			t.Errorf("NormalizePath(%q) = %q, want %q", tc, got, want)
		}
	}

	for _, canon := range []string{"Docs/sub/file.txt", "a/.hidden", "a/..foo", " Leading/Trailing "} {
		allocs := testing.AllocsPerRun(100, func() {
			_ = NormalizePath(canon)
		})
		if allocs != 0 {
			t.Fatalf("NormalizePath(%q) allocated %.2f times, want 0", canon, allocs)
		}
	}
}

func TestSymlinkIndexPartialPlanAndLookupChildFastPath(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "sym.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Verify EXPLAIN QUERY PLAN uses partial index idx_entries_rclonelink.
	rows, err := store.readDB.QueryContext(ctx, "EXPLAIN QUERY PLAN "+symlinkPathsSQL)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
	}
	var planLines []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		planLines = append(planLines, detail)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatal(err)
	}
	rows.Close()
	planText := strings.Join(planLines, " | ")
	if !strings.Contains(planText, "idx_entries_rclonelink") {
		t.Fatalf("expected idx_entries_rclonelink in query plan, got: %s", planText)
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-docs", ParentID: "root", Path: "Docs", Name: "Docs", IsDir: true, ModTime: now},
		{ItemID: "f-plain", ParentID: "d-docs", Path: "Docs/plain.txt", Name: "plain.txt", Size: 11, ModTime: now, QuickXorHash: "h1", SyncState: SyncClean},
		{ItemID: "f-both", ParentID: "d-docs", Path: "Docs/Both", Name: "Both", Size: 22, ModTime: now, SyncState: SyncClean},
		{ItemID: "l-both", ParentID: "d-docs", Path: "Docs/Both.rclonelink", Name: "Both.rclonelink", Size: 5, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID: "f-plain", BlobKey: "bk-plain", DiskSize: 11, QuickXorHash: "h1", State: BlobHydrated, LastAccess: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	// Cold LookupChild on a non-symlink file warms BOTH pathCache and idCache (with BlobRecord).
	d, l, err := store.LookupChild(ctx, "Docs/plain.txt", "Docs/plain.txt.rclonelink")
	if err != nil || d == nil || d.ItemID != "f-plain" || l != nil {
		t.Fatalf("cold LookupChild(plain.txt): d=%+v l=%+v err=%v", d, l, err)
	}
	missesBefore := store.readCacheMisses.Load()
	e, b, err := store.GetEntryWithBlobByID(ctx, "f-plain")
	if err != nil || e == nil || b == nil || b.BlobKey != "bk-plain" || b.DiskSize != 11 {
		t.Fatalf("warmed GetEntryWithBlobByID(f-plain): e=%+v b=%+v err=%v", e, b, err)
	}
	if gotMisses := store.readCacheMisses.Load() - missesBefore; gotMisses != 0 {
		t.Fatalf("expected 0 misses on GetEntryWithBlobByID after cold LookupChild, got %d", gotMisses)
	}

	// Coexistence of Both and Both.rclonelink returns both.
	if d, l, err := store.LookupChild(ctx, "Docs/Both", "Docs/Both.rclonelink"); err != nil || d == nil || d.ItemID != "f-both" || l == nil || l.ItemID != "l-both" {
		t.Fatalf("LookupChild(Both): d=%+v l=%+v err=%v", d, l, err)
	}

	// UpsertEntries adding a symlink updates symlinkPaths immediately.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "l-new", ParentID: "d-docs", Path: "Docs/link.rclonelink", Name: "link.rclonelink", Size: 9, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/link", "Docs/link.rclonelink"); err != nil || d != nil || l == nil || l.ItemID != "l-new" {
		t.Fatalf("after Upsert symlink: d=%+v l=%+v err=%v", d, l, err)
	}

	// RenameEntry to/from .rclonelink keeps symlinkPaths accurate.
	if _, err := store.RenameEntry(ctx, "l-new", "d-docs", "Docs/link2.rclonelink"); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/link", "Docs/link.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("old symlink should be gone after rename: d=%+v l=%+v err=%v", d, l, err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/link2", "Docs/link2.rclonelink"); err != nil || d != nil || l == nil || l.ItemID != "l-new" {
		t.Fatalf("new symlink should be visible after rename: d=%+v l=%+v err=%v", d, l, err)
	}
	if _, err := store.RenameEntry(ctx, "l-new", "d-docs", "Docs/plain2.txt"); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/link2", "Docs/link2.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("renamed-away symlink should be gone: d=%+v l=%+v err=%v", d, l, err)
	}

	// RenameEntry back to .rclonelink, then RebindItemID onto a different path.
	if _, err := store.RenameEntry(ctx, "l-new", "d-docs", "Docs/rebind1.rclonelink"); err != nil {
		t.Fatal(err)
	}
	if err := store.RebindItemID(ctx, "l-new", Entry{ItemID: "l-rebound", ParentID: "d-docs", Path: "Docs/rebind2.rclonelink", Name: "rebind2.rclonelink", Size: 9, ModTime: now, SyncState: SyncClean}); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/rebind1", "Docs/rebind1.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("old rebound symlink should be gone: d=%+v l=%+v err=%v", d, l, err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/rebind2", "Docs/rebind2.rclonelink"); err != nil || d != nil || l == nil || l.ItemID != "l-rebound" {
		t.Fatalf("rebound symlink should be visible: d=%+v l=%+v err=%v", d, l, err)
	}

	// DeleteByID (file) and DeleteAndTombstone (file).
	if err := store.DeleteByID(ctx, "l-rebound"); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/rebind2", "Docs/rebind2.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("deleted symlink should be gone: d=%+v l=%+v err=%v", d, l, err)
	}
	if err := store.DeleteAndTombstone(ctx, "l-both"); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "Docs/Both", "Docs/Both.rclonelink"); err != nil || d == nil || d.ItemID != "f-both" || l != nil {
		t.Fatalf("after DeleteAndTombstone(l-both): d=%+v l=%+v err=%v", d, l, err)
	}

	// Directory rename containing a symlink, then directory DeleteByID and DeleteAndTombstone.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-symdir", ParentID: "root", Path: "SymDir", Name: "SymDir", IsDir: true, ModTime: now},
		{ItemID: "l-in-dir", ParentID: "d-symdir", Path: "SymDir/s.rclonelink", Name: "s.rclonelink", Size: 4, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RenameEntry(ctx, "d-symdir", "root", "SymDir2"); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "SymDir/s", "SymDir/s.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("old dir symlink should be gone: d=%+v l=%+v err=%v", d, l, err)
	}
	if d, l, err := store.LookupChild(ctx, "SymDir2/s", "SymDir2/s.rclonelink"); err != nil || d != nil || l == nil || l.ItemID != "l-in-dir" {
		t.Fatalf("renamed dir symlink should be visible: d=%+v l=%+v err=%v", d, l, err)
	}
	if err := store.DeleteByID(ctx, "d-symdir"); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "SymDir2/s", "SymDir2/s.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("symlink under deleted dir should be gone: d=%+v l=%+v err=%v", d, l, err)
	}
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-symdir-t", ParentID: "root", Path: "SymDirT", Name: "SymDirT", IsDir: true, ModTime: now},
		{ItemID: "l-in-dir-t", ParentID: "d-symdir-t", Path: "SymDirT/t.rclonelink", Name: "t.rclonelink", Size: 4, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "d-symdir-t"); err != nil {
		t.Fatal(err)
	}
	if d, l, err := store.LookupChild(ctx, "SymDirT/t", "SymDirT/t.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("symlink under tombstoned dir should be gone: d=%+v l=%+v err=%v", d, l, err)
	}

	// ListChildrenWithBlobs must NOT insert negative .rclonelink keys into pathCache.
	store.invalidateReadCacheAll()
	if _, err := store.ListChildrenWithBlobs(ctx, "Docs", rclonelinkSuffix); err != nil {
		t.Fatal(err)
	}
	negKey := "docs/plain.txt.rclonelink"
	sh := &store.pathCache[fnvShard(negKey)]
	sh.mu.RLock()
	_, inCur := sh.cur[negKey]
	_, inPrev := sh.prev[negKey]
	sh.mu.RUnlock()
	if inCur || inPrev {
		t.Fatalf("ListChildrenWithBlobs must not store negative .rclonelink key %q in pathCache", negKey)
	}
	missesBefore = store.readCacheMisses.Load()
	if d, l, err := store.LookupChild(ctx, "Docs/plain.txt", "Docs/plain.txt.rclonelink"); err != nil || d == nil || d.ItemID != "f-plain" || l != nil {
		t.Fatalf("LookupChild(plain.txt) after ListChildrenWithBlobs: d=%+v l=%+v err=%v", d, l, err)
	}
	if e, b, err := store.GetEntryWithBlobByID(ctx, "f-plain"); err != nil || e == nil || b == nil || b.BlobKey != "bk-plain" {
		t.Fatalf("GetEntryWithBlobByID(f-plain) after ListChildrenWithBlobs: e=%+v b=%+v err=%v", e, b, err)
	}
	if gotMisses := store.readCacheMisses.Load() - missesBefore; gotMisses != 0 {
		t.Fatalf("expected 0 cache misses after ListChildrenWithBlobs, got %d", gotMisses)
	}
}

func TestReadCacheTwoGenEvictionKeepsRecentWindow(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "twogen.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Collect keys hashing to shard 0.
	const total = maxPathCachePerGen + 500
	keys := make([]string, 0, total)
	for i := 0; len(keys) < total; i++ {
		k := fmt.Sprintf("dir/file-%d.txt", i)
		if fnvShard(k) == 0 {
			keys = append(keys, k)
		}
	}

	seq := store.writeSeq.Load()
	ep := store.readCacheEpoch.Load()
	for i, k := range keys {
		store.putCachedPath(k, &Entry{ItemID: fmt.Sprintf("id-%d", i), Path: k}, seq, ep)
	}

	sh := &store.pathCache[0]
	sh.mu.RLock()
	curLen := len(sh.cur)
	prevLen := len(sh.prev)
	sh.mu.RUnlock()
	if curLen+prevLen > 2*maxPathCachePerGen {
		t.Fatalf("shard size %d exceeds 2*maxPathCachePerGen (%d)", curLen+prevLen, 2*maxPathCachePerGen)
	}

	// The most recent maxPathCachePerGen keys must all still be resident.
	missesBefore := store.readCacheMisses.Load()
	for i := total - maxPathCachePerGen; i < total; i++ {
		e, exists, hit := store.getCachedPath(keys[i])
		if !hit || !exists || e == nil || e.Path != keys[i] {
			t.Fatalf("recent key %d (%q) evicted: hit=%v exists=%v e=%+v", i, keys[i], hit, exists, e)
		}
	}
	if got := store.readCacheMisses.Load() - missesBefore; got != 0 {
		t.Fatalf("expected 0 misses across recent window, got %d", got)
	}
}

func TestLookupChildDirWarmOnMissSingleflightAndLargeDir(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "dirwarm.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	seed := []Entry{
		{ItemID: "d-docs", ParentID: "root", Path: "Docs", Name: "Docs", IsDir: true, ModTime: now},
		{ItemID: "f-a", ParentID: "d-docs", Path: "Docs/a.txt", Name: "a.txt", Size: 11, ModTime: now, QuickXorHash: "ha", SyncState: SyncClean},
		{ItemID: "f-b", ParentID: "d-docs", Path: "Docs/b.txt", Name: "b.txt", Size: 22, ModTime: now, QuickXorHash: "hb", SyncState: SyncClean},
		{ItemID: "f-c", ParentID: "d-docs", Path: "Docs/c.txt", Name: "c.txt", Size: 33, ModTime: now, QuickXorHash: "hc", SyncState: SyncClean},
		{ItemID: "d-race", ParentID: "root", Path: "Race", Name: "Race", IsDir: true, ModTime: now},
	}
	for i := range 32 {
		name := fmt.Sprintf("r-%02d.txt", i)
		seed = append(seed, Entry{
			ItemID: fmt.Sprintf("r-%02d", i), ParentID: "d-race", Path: "Race/" + name, Name: name, Size: int64(i + 1), ModTime: now, SyncState: SyncClean,
		})
	}
	if err := store.UpsertEntries(ctx, seed); err != nil {
		store.Close()
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID: "f-b", BlobKey: "bk-b", DiskSize: 22, QuickXorHash: "hb", State: BlobHydrated, LastAccess: now, UpdatedAt: now,
	}); err != nil {
		store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Open a fresh cold SQLiteStore and verify pool sizing (8/8).
	cold, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer cold.Close()

	readStats, _ := cold.DBPoolStats()
	if readStats.MaxOpenConnections != 8 {
		t.Fatalf("readDB MaxOpenConnections = %d, want 8", readStats.MaxOpenConnections)
	}

	// 1. One cold LookupChild warms ALL siblings (and blobs) in Docs.
	if d, l, err := cold.LookupChild(ctx, "Docs/a.txt", "Docs/a.txt.rclonelink"); err != nil || d == nil || d.ItemID != "f-a" || l != nil {
		t.Fatalf("LookupChild(a.txt): d=%+v l=%+v err=%v", d, l, err)
	}
	rc := cold.ReadCacheStats()
	if rc.DirWarmQueries != 1 {
		t.Fatalf("expected DirWarmQueries=1 after first miss in Docs, got %+v", rc)
	}

	missesBefore := cold.readCacheMisses.Load()
	if d, l, err := cold.LookupChild(ctx, "Docs/b.txt", "Docs/b.txt.rclonelink"); err != nil || d == nil || d.ItemID != "f-b" || l != nil {
		t.Fatalf("LookupChild(b.txt): d=%+v l=%+v err=%v", d, l, err)
	}
	if d, l, err := cold.LookupChild(ctx, "Docs/c.txt", "Docs/c.txt.rclonelink"); err != nil || d == nil || d.ItemID != "f-c" || l != nil {
		t.Fatalf("LookupChild(c.txt): d=%+v l=%+v err=%v", d, l, err)
	}
	if e, b, err := cold.GetEntryWithBlobByID(ctx, "f-b"); err != nil || e == nil || b == nil || b.BlobKey != "bk-b" || b.DiskSize != 22 {
		t.Fatalf("GetEntryWithBlobByID(f-b): e=%+v b=%+v err=%v", e, b, err)
	}
	if e, b, err := cold.GetEntryWithBlobByID(ctx, "f-c"); err != nil || e == nil || b != nil {
		t.Fatalf("GetEntryWithBlobByID(f-c): e=%+v b=%+v err=%v", e, b, err)
	}
	if got := cold.readCacheMisses.Load() - missesBefore; got != 0 {
		t.Fatalf("expected 0 misses for Docs siblings after dir warm, got %d", got)
	}
	if got := cold.ReadCacheStats().DirWarmQueries; got != 1 {
		t.Fatalf("expected DirWarmQueries to remain 1, got %d", got)
	}

	// 2. ENOENT in an already-warmed dir does NOT trigger another dir warm and caches negatively.
	if d, l, err := cold.LookupChild(ctx, "Docs/nope.txt", "Docs/nope.txt.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("LookupChild(nope.txt): d=%+v l=%+v err=%v", d, l, err)
	}
	if got := cold.ReadCacheStats().DirWarmQueries; got != 1 {
		t.Fatalf("expected no re-warm on ENOENT in warmed dir, got %d", got)
	}
	missesBefore = cold.readCacheMisses.Load()
	if d, l, err := cold.LookupChild(ctx, "Docs/nope.txt", "Docs/nope.txt.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("repeat LookupChild(nope.txt): d=%+v l=%+v err=%v", d, l, err)
	}
	if got := cold.readCacheMisses.Load() - missesBefore; got != 0 {
		t.Fatalf("expected 0 misses on repeat ENOENT, got %d", got)
	}

	// 3. UpsertEntries adding a new file invalidates warmedDirs so it is immediately visible.
	if err := cold.UpsertEntries(ctx, []Entry{
		{ItemID: "f-d", ParentID: "d-docs", Path: "Docs/d.txt", Name: "d.txt", Size: 44, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if d, l, err := cold.LookupChild(ctx, "Docs/d.txt", "Docs/d.txt.rclonelink"); err != nil || d == nil || d.ItemID != "f-d" || l != nil {
		t.Fatalf("expected newly inserted Docs/d.txt visible, got d=%+v l=%+v err=%v", d, l, err)
	}

	// 4. 16 concurrent cold sibling lookups coalesce onto one dir warm under -race.
	startCh := make(chan struct{})
	errCh := make(chan error, 16)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			p := fmt.Sprintf("Race/r-%02d.txt", idx)
			d, l, err := cold.LookupChild(ctx, p, p+".rclonelink")
			if err != nil || d == nil || d.ItemID != fmt.Sprintf("r-%02d", idx) || l != nil {
				errCh <- fmt.Errorf("LookupChild(%s): d=%+v l=%+v err=%v", p, d, l, err)
			}
		}(i)
	}
	beforeRaceWarm := cold.ReadCacheStats().DirWarmQueries
	close(startCh)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	afterRace := cold.ReadCacheStats()
	if afterRace.DirWarmQueries-beforeRaceWarm != 1 {
		t.Fatalf("expected exactly 1 dir warm for 16 concurrent cold siblings, got %d (stats=%+v)", afterRace.DirWarmQueries-beforeRaceWarm, afterRace)
	}

	// 5. Large dir (> dirWarmMaxChildren) never returns false ENOENT and stops re-warming.
	bigBatch := make([]Entry, 0, dirWarmMaxChildren+6)
	bigBatch = append(bigBatch, Entry{ItemID: "d-big", ParentID: "root", Path: "Big", Name: "Big", IsDir: true, ModTime: now})
	for i := range dirWarmMaxChildren + 5 {
		name := fmt.Sprintf("f-%05d.txt", i)
		bigBatch = append(bigBatch, Entry{
			ItemID: fmt.Sprintf("b-%05d", i), ParentID: "d-big", Path: "Big/" + name, Name: name, Size: 1, ModTime: now, SyncState: SyncClean,
		})
	}
	if err := cold.UpsertEntries(ctx, bigBatch); err != nil {
		t.Fatal(err)
	}
	cold.invalidateReadCacheAll()
	beforeBigWarm := cold.ReadCacheStats().DirWarmQueries

	lastPath := fmt.Sprintf("Big/f-%05d.txt", dirWarmMaxChildren+4)
	if d, l, err := cold.LookupChild(ctx, lastPath, lastPath+".rclonelink"); err != nil || d == nil || d.ItemID != fmt.Sprintf("b-%05d", dirWarmMaxChildren+4) || l != nil {
		t.Fatalf("LookupChild(last child in big dir): d=%+v l=%+v err=%v", d, l, err)
	}
	if d, l, err := cold.LookupChild(ctx, "Big/missing.txt", "Big/missing.txt.rclonelink"); err != nil || d != nil || l != nil {
		t.Fatalf("LookupChild(missing in big dir): d=%+v l=%+v err=%v", d, l, err)
	}
	if got := cold.ReadCacheStats().DirWarmQueries - beforeBigWarm; got != 1 {
		t.Fatalf("expected exactly 1 dir warm attempt for oversized dir, got %d", got)
	}
}

func TestTombstoneCountFastPathCoherence(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "tomb.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Fresh store starts with empty-tombstones fast path active.
	if !store.hasNoTombstones() {
		t.Fatal("expected hasNoTombstones() == true on fresh store")
	}
	if ts, err := store.ListTombstones(ctx); err != nil || len(ts) != 0 {
		t.Fatalf("expected empty tombstones, got %+v err=%v", ts, err)
	}
	if anc, err := store.HasTombstoneAncestor(ctx, "Docs/a.txt", "d-docs"); err != nil || anc {
		t.Fatalf("expected no tombstone ancestor, got %v err=%v", anc, err)
	}
	if b, err := store.CheckTombstoneBarrier(ctx, "Docs/a.txt", "d-docs", 1); err != nil || b != TombstoneNone {
		t.Fatalf("expected TombstoneNone, got %v err=%v", b, err)
	}
	if n, err := store.CountPendingMutations(ctx, nil); err != nil || n != 0 {
		t.Fatalf("expected 0 pending mutations, got %d err=%v", n, err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-docs", ParentID: "root", Path: "Docs", Name: "Docs", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-a", ParentID: "d-docs", Path: "Docs/a.txt", Name: "a.txt", Size: 10, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-b", ParentID: "d-docs", Path: "Docs/b.txt", Name: "b.txt", Size: 20, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// Delete a remote file -> tombstone count becomes non-zero immediately.
	if err := store.DeleteAndTombstone(ctx, "f-a"); err != nil {
		t.Fatal(err)
	}
	if store.hasNoTombstones() {
		t.Fatal("expected hasNoTombstones() == false after DeleteAndTombstone(f-a)")
	}
	if ts, err := store.ListTombstones(ctx); err != nil || len(ts) != 1 || ts[0].ItemID != "f-a" {
		t.Fatalf("expected 1 tombstone (f-a), got %+v err=%v", ts, err)
	}
	if b, err := store.CheckTombstoneBarrier(ctx, "Docs/a.txt", "d-docs", 1); err != nil || b != TombstoneAbortedByNewerDelete {
		t.Fatalf("expected TombstoneAbortedByNewerDelete for f-a, got %v err=%v", b, err)
	}
	if n, err := store.CountPendingMutations(ctx, nil); err != nil || n != 1 {
		t.Fatalf("expected 1 pending mutation, got %d err=%v", n, err)
	}

	// Delete parent directory -> coalesced dir tombstone.
	if err := store.DeleteAndTombstone(ctx, "d-docs"); err != nil {
		t.Fatal(err)
	}
	if store.hasNoTombstones() {
		t.Fatal("expected hasNoTombstones() == false after DeleteAndTombstone(d-docs)")
	}
	if anc, err := store.HasTombstoneAncestor(ctx, "Docs/b.txt", "d-docs"); err != nil || !anc {
		t.Fatalf("expected HasTombstoneAncestor == true under deleted dir, got %v err=%v", anc, err)
	}

	// Delete all tombstones -> fast path reactivates cleanly.
	tombs, err := store.ListTombstones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, tb := range tombs {
		if err := store.DeleteTombstone(ctx, tb.ItemID); err != nil {
			t.Fatal(err)
		}
	}
	if !store.hasNoTombstones() {
		t.Fatal("expected hasNoTombstones() == true after clearing all tombstones")
	}
	if ts, err := store.ListTombstones(ctx); err != nil || len(ts) != 0 {
		t.Fatalf("expected empty tombstones after clear, got %+v err=%v", ts, err)
	}
	if anc, err := store.HasTombstoneAncestor(ctx, "Docs/b.txt", "d-docs"); err != nil || anc {
		t.Fatalf("expected no tombstone ancestor after clear, got %v err=%v", anc, err)
	}
	if b, err := store.CheckTombstoneBarrier(ctx, "Docs/a.txt", "d-docs", 1); err != nil || b != TombstoneNone {
		t.Fatalf("expected TombstoneNone after clear, got %v err=%v", b, err)
	}
	if n, err := store.CountPendingMutations(ctx, nil); err != nil || n != 0 {
		t.Fatalf("expected 0 pending mutations after clear, got %d err=%v", n, err)
	}
}

func TestListPermissionOverridesCoveringIndexAndReset(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-priv", Path: "Priv", IsDir: true, ModTime: now},
		{ItemID: "f-a", Path: "Priv/a.sh", Size: 10, ModTime: now},
		{ItemID: "f-b", Path: "Priv/b.txt", Size: 10, ModTime: now},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "d-priv", EncodeExplicitPermMode(0o700), "alice", "staff", 100); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "f-a", EncodeExplicitPermMode(0o755), "", "", 200); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "f-b", 0, "", "", 300); err != nil {
		t.Fatal(err)
	}

	// Verify EXPLAIN QUERY PLAN uses the covering partial index.
	rows, err := store.readDB.QueryContext(ctx, `EXPLAIN QUERY PLAN
SELECT path, is_dir, perm_mode, perm_owner, perm_group, perm_updated_ns
FROM entries
WHERE perm_mode != 0 OR perm_owner != '' OR perm_group != '' OR perm_updated_ns != 0
ORDER BY path ASC`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var details []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		details = append(details, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	plan := strings.Join(details, " | ")
	if !strings.Contains(plan, "COVERING INDEX idx_entries_perm_overrides_cov") {
		t.Fatalf("expected covering index idx_entries_perm_overrides_cov in query plan, got: %s", plan)
	}

	// Verify returned fields and LWW revert tombstone preservation (updatedAtNs=300).
	overrides, err := store.ListPermissionOverrides(ctx)
	if err != nil {
		t.Fatalf("ListPermissionOverrides: %v", err)
	}
	if len(overrides) != 3 {
		t.Fatalf("expected 3 overrides, got %+v", overrides)
	}
	if overrides[0].PathLower != "Priv" || !overrides[0].IsDir || overrides[0].PermOwner != "alice" || overrides[0].PermGroup != "staff" || overrides[0].PermUpdatedNs != 100 {
		t.Fatalf("unexpected override[0]: %+v", overrides[0])
	}
	if overrides[2].PathLower != "Priv/b.txt" || overrides[2].PermUpdatedNs != 300 {
		t.Fatalf("expected LWW revert tombstone preserved on Priv/b.txt, got %+v", overrides[2])
	}

	// Explicitly resetting with (0, "", "", 0) must clear perm_updated_ns and drop the row from the index.
	resetEntry, err := store.UpdateEntryPermissions(ctx, "f-b", 0, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if resetEntry.PermUpdatedNs != 0 {
		t.Fatalf("expected PermUpdatedNs=0 on explicit reset, got %d", resetEntry.PermUpdatedNs)
	}
	after, err := store.ListPermissionOverrides(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != 2 {
		t.Fatalf("expected 2 overrides after explicit reset of f-b, got %+v", after)
	}
}

func TestGetCacheStatsSingleflightLinearWithRootOwnerAndManyPins(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-10 * time.Minute)
	entries := []Entry{
		{ItemID: "d-rootvault", Path: "RootVault", IsDir: true, ModTime: now},
		{ItemID: "d-shared", ParentID: "d-rootvault", Path: "RootVault/Shared", Name: "Shared", IsDir: true, ModTime: now},
		{ItemID: "f-root-inh", ParentID: "d-rootvault", Path: "RootVault/secret.key", Name: "secret.key", Size: 100, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-alice", ParentID: "d-shared", Path: "RootVault/Shared/public.txt", Name: "public.txt", Size: 120, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-dirty", Path: "dirty.txt", Name: "dirty.txt", Size: 150, ModTime: now, SyncState: SyncDirtyContent},
		{ItemID: "local:l1", Path: ".Trash-1000/l1.txt", Name: "l1.txt", Size: 70, ModTime: now, SyncState: SyncClean},
		{ItemID: "pending:p1", Path: "new.txt", Name: "new.txt", Size: 80, ModTime: now, SyncState: SyncDirtyNew},
	}
	blobs := []BlobRecord{
		{ItemID: "f-root-inh", BlobKey: "k-root", DiskSize: 100, State: BlobHydrated, LastAccess: old, UpdatedAt: old},
		{ItemID: "f-alice", BlobKey: "k-alice", DiskSize: 120, State: BlobHydrated, LastAccess: old, UpdatedAt: old},
		{ItemID: "f-dirty", BlobKey: "k-dirty", DiskSize: 150, State: BlobHydrated, LastAccess: old, UpdatedAt: old},
		{ItemID: "local:l1", BlobKey: "k-loc", DiskSize: 70, State: BlobHydrated, LastAccess: old, UpdatedAt: old},
		{ItemID: "pending:p1", BlobKey: "k-pend", DiskSize: 80, State: BlobHydrated, LastAccess: old, UpdatedAt: old},
		{ItemID: "orphan-old", BlobKey: "k-orph-old", DiskSize: 40, State: BlobHydrated, LastAccess: old, UpdatedAt: old},
		{ItemID: "orphan-fresh", BlobKey: "k-orph-fresh", DiskSize: 30, State: BlobHydrated, LastAccess: now, UpdatedAt: now},
	}
	for i := range 100 {
		id := fmt.Sprintf("f-bulk-%03d", i)
		p := fmt.Sprintf("Bulk/file-%03d.bin", i)
		entries = append(entries, Entry{ItemID: id, Path: p, Name: path.Base(p), Size: 50, ModTime: now, SyncState: SyncClean})
		blobs = append(blobs, BlobRecord{ItemID: id, BlobKey: fmt.Sprintf("k-b-%03d", i), DiskSize: 50, State: BlobHydrated, LastAccess: old, UpdatedAt: old})
	}
	// Seed 4 uncached pinned files to verify CountPendingPinnedFiles (> 32 pins).
	for i := range 4 {
		id := fmt.Sprintf("f-pendpin-%d", i)
		p := fmt.Sprintf("PinDir-%02d/missing.bin", i)
		entries = append(entries, Entry{ItemID: id, Path: p, Name: "missing.bin", Size: 20, ModTime: now, SyncState: SyncClean})
	}
	if err := store.UpsertEntries(ctx, entries); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "d-rootvault", EncodeExplicitPermMode(0o700), "root", "root", 100); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "d-shared", EncodeExplicitPermMode(0o755), "alice", "users", 200); err != nil {
		t.Fatal(err)
	}
	for _, b := range blobs {
		if err := store.UpsertBlob(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	// Add 40 pin rules (> 32 threshold).
	for i := range 39 {
		if err := store.SetPin(ctx, fmt.Sprintf("PinDir-%02d", i), true); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.SetPin(ctx, "Bulk/file-005.bin", false); err != nil {
		t.Fatal(err)
	}

	// Singleflight: 12 concurrent cold GetCacheStats calls trigger exactly 1 scan.
	store.invalidateStatsCache()
	store.cacheStatsScans.Store(0)
	const callers = 12
	results := make([]CacheStats, callers)
	errs := make([]error, callers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = store.GetCacheStats(ctx)
		}(i)
	}
	close(start)
	wg.Wait()

	want := CacheStats{
		TotalBytes:             5590, // 100+120+150+70+80+40+30 + 100*50
		PinnedBytes:            50,   // Bulk/file-005.bin
		UnpinnedBytes:          5540,
		DirtyBytes:             230, // f-dirty (150) + pending:p1 (80)
		UnpinnedProtectedBytes: 400, // f-root-inh (100) + f-dirty (150) + local:l1 (70) + pending:p1 (80)
		BlobCount:              107,
	}
	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("caller %d error: %v", i, errs[i])
		}
		if results[i] != want {
			t.Fatalf("caller %d stats=%+v want=%+v", i, results[i], want)
		}
	}
	if scans := store.cacheStatsScans.Load(); scans != 1 {
		t.Fatalf("expected singleflight to execute 1 cache stats scan for %d concurrent callers, got %d", callers, scans)
	}

	// Verify ListEvictableBlobsLRU immunity & orphan age cutoff.
	evict, err := store.ListEvictableBlobsLRU(ctx)
	if err != nil {
		t.Fatal(err)
	}
	evictSet := make(map[string]bool, len(evict))
	for _, r := range evict {
		evictSet[r.ItemID] = true
	}
	for _, immune := range []string{"f-root-inh", "f-dirty", "local:l1", "pending:p1", "orphan-fresh", "Bulk/file-005.bin", "f-bulk-005"} {
		if evictSet[immune] {
			t.Fatalf("expected %s to be immune from eviction", immune)
		}
	}
	for _, allowed := range []string{"f-alice", "orphan-old", "f-bulk-000", "f-bulk-099"} {
		if !evictSet[allowed] {
			t.Fatalf("expected %s to be evictable", allowed)
		}
	}

	// Verify CountPendingPinnedFiles and ListPendingPinnedFiles with > 32 pins.
	pending, err := store.CountPendingPinnedFiles(ctx)
	if err != nil || pending != 4 {
		t.Fatalf("expected CountPendingPinnedFiles=4 with 40 pins, got %d err=%v", pending, err)
	}
	pendingList, err := store.ListPendingPinnedFiles(ctx)
	if err != nil || len(pendingList) != 4 {
		t.Fatalf("expected ListPendingPinnedFiles len=4 with 40 pins, got %d err=%v", len(pendingList), err)
	}
	for i := range 4 {
		wantPath := fmt.Sprintf("PinDir-%02d/missing.bin", i)
		if pendingList[i].Path != wantPath {
			t.Fatalf("pendingList[%d].Path=%q want %q", i, pendingList[i].Path, wantPath)
		}
	}

	// Verify renaming a root-owned directory refreshes ownerOverrides for GetCacheStats & LRU.
	if _, err := store.RenameEntry(ctx, "d-rootvault", "", "RootVaultRenamed"); err != nil {
		t.Fatal(err)
	}
	postRename, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if postRename.UnpinnedProtectedBytes != want.UnpinnedProtectedBytes {
		t.Fatalf("expected protected bytes=%d after renaming RootVault, got %d", want.UnpinnedProtectedBytes, postRename.UnpinnedProtectedBytes)
	}
	evict2, err := store.ListEvictableBlobsLRU(ctx)
	if err != nil {
		t.Fatal(err)
	}
	evictSet2 := make(map[string]bool, len(evict2))
	for _, r := range evict2 {
		evictSet2[r.ItemID] = true
	}
	if evictSet2["f-root-inh"] || !evictSet2["f-alice"] {
		t.Fatalf("post-rename LRU mismatch: f-root-inh evictable=%v, f-alice evictable=%v", evictSet2["f-root-inh"], evictSet2["f-alice"])
	}
}

func TestEmptyDirRenameAndDeleteAvoidFullReadCacheInvalidationAndParentRewarm(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "empty-dir-cache.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-parent", Path: "Parent", Name: "Parent", IsDir: true, ModTime: now},
		{ItemID: "f-sib", ParentID: "d-parent", Path: "Parent/keep.txt", Name: "keep.txt", Size: 10, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-nonempty", ParentID: "d-parent", Path: "Parent/NonEmpty", Name: "NonEmpty", IsDir: true, ModTime: now},
		{ItemID: "f-child", ParentID: "d-nonempty", Path: "Parent/NonEmpty/child.txt", Name: "child.txt", Size: 5, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// Warm GetCacheStats and Parent's directory cache (via a lookup miss in Parent).
	if _, err := store.GetCacheStats(ctx); err != nil {
		t.Fatal(err)
	}
	statsGenBefore := store.statsGen.Load()
	if _, _, err := store.LookupChild(ctx, "Parent/nope", "Parent/nope.rclonelink"); err != nil {
		t.Fatal(err)
	}
	rcBefore := store.ReadCacheStats()

	// Create, rename, and delete an empty dir inside Parent -> zero full invalidations,
	// zero extra parent dir-warm queries, and statsGen remains unchanged.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-empty", ParentID: "d-parent", Path: "Parent/EmptyA", Name: "EmptyA", IsDir: true, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RenameEntry(ctx, "d-empty", "d-parent", "Parent/EmptyB"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.LookupChild(ctx, "Parent/still-nope", "Parent/still-nope.rclonelink"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "d-empty"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.LookupChild(ctx, "Parent/also-nope", "Parent/also-nope.rclonelink"); err != nil {
		t.Fatal(err)
	}

	rcAfterEmpty := store.ReadCacheStats()
	if rcAfterEmpty.Invalidations != rcBefore.Invalidations {
		t.Fatalf("expected 0 read-cache invalidations for empty dir create/rename/rmdir, got %d -> %d", rcBefore.Invalidations, rcAfterEmpty.Invalidations)
	}
	if rcAfterEmpty.DirWarmQueries != rcBefore.DirWarmQueries {
		t.Fatalf("expected 0 parent dir re-warms for empty dir lifecycle, got %d -> %d", rcBefore.DirWarmQueries, rcAfterEmpty.DirWarmQueries)
	}
	if store.statsGen.Load() != statsGenBefore {
		t.Fatalf("expected statsGen unchanged (%d) for empty dir lifecycle, got %d", statsGenBefore, store.statsGen.Load())
	}
	// Sibling must remain cached and readable.
	if sib, _, err := store.LookupChild(ctx, "Parent/keep.txt", "Parent/keep.txt.rclonelink"); err != nil || sib == nil {
		t.Fatalf("expected sibling Parent/keep.txt intact, got %+v err=%v", sib, err)
	}

	// Small non-empty directory rename uses subtree-scoped eviction without global invalidation
	// while keeping cascaded descendants consistent and unrelated siblings cached.
	if _, err := store.RenameEntry(ctx, "d-nonempty", "d-parent", "Parent/NonEmptyMoved"); err != nil {
		t.Fatal(err)
	}
	rcAfterNonEmpty := store.ReadCacheStats()
	if rcAfterNonEmpty.Invalidations != rcAfterEmpty.Invalidations {
		t.Fatalf("expected small non-empty dir rename to avoid full read-cache invalidation, got %d -> %d", rcAfterEmpty.Invalidations, rcAfterNonEmpty.Invalidations)
	}
	if ch, err := store.GetByPath(ctx, "Parent/NonEmptyMoved/child.txt"); err != nil || ch == nil {
		t.Fatalf("expected cascaded descendant at Parent/NonEmptyMoved/child.txt, got %+v err=%v", ch, err)
	}
	if old, err := store.GetByPath(ctx, "Parent/NonEmpty/child.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected old descendant path evicted, got %+v err=%v", old, err)
	}
	if sib, _, err := store.LookupChild(ctx, "Parent/keep.txt", "Parent/keep.txt.rclonelink"); err != nil || sib == nil {
		t.Fatalf("expected sibling Parent/keep.txt intact after non-empty dir rename, got %+v err=%v", sib, err)
	}
}

func TestDeferredIncrementalStatsCoalescesRepeatedMutationsAndReconcilesExactly(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-pin", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-pin", ParentID: "d-pin", Path: "Pinned/p.bin", Name: "p.bin", Size: 10, ModTime: now, SyncState: SyncClean, QuickXorHash: "h1"},
		{ItemID: "d-work", Path: "Work", Name: "Work", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "pending:w1", ParentID: "d-work", Path: "Work/w1.bin", Name: "w1.bin", Size: 0, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "f-del", ParentID: "d-work", Path: "Work/del.bin", Name: "del.bin", Size: 50, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f-del", BlobKey: "k-del", DiskSize: 50, State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}

	// Warm both caches.
	if _, err := store.GetCacheStats(ctx); err != nil {
		t.Fatal(err)
	}
	if cnt, err := store.CountPendingPinnedFiles(ctx); err != nil || cnt != 1 {
		t.Fatalf("expected 1 pending pinned file, got %d err=%v", cnt, err)
	}
	scansBefore := store.cacheStatsScans.Load()

	// Perform repeated mutations on the same items without reading stats.
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "pending:w1", BlobKey: "k-w1", DiskSize: 20, State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdateEntrySize(ctx, "pending:w1", 40, true); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FinalizeWriterClose(ctx, "pending:w1", 64, now.Add(time.Second), true, false); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryModTime(ctx, "pending:w1", now.Add(2*time.Second), true); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f-pin", BlobKey: "k-pin", DiskSize: 10, QuickXorHash: "h1", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := store.RebindItemID(ctx, "pending:w1", Entry{
		ItemID: "drive#w1", ParentID: "d-work", Path: "Work/w1.bin", Name: "w1.bin",
		Size: 64, ModTime: now.Add(2 * time.Second), SyncState: SyncClean, RemoteSize: 64,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "f-del"); err != nil {
		t.Fatal(err)
	}

	store.statsCacheMu.Lock()
	csWarm := store.cacheStatsValid
	ppWarm := store.pendingPinValid
	dirtyLen := len(store.dirtyStatsBaseline)
	store.statsCacheMu.Unlock()
	if !csWarm || !ppWarm || dirtyLen == 0 {
		t.Fatalf("expected warm deferred state, got csWarm=%v ppWarm=%v dirtyLen=%d", csWarm, ppWarm, dirtyLen)
	}

	// Reconcile via GetCacheStats & CountPendingPinnedFiles -> zero full scans!
	gotCS, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotPP, err := store.CountPendingPinnedFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := store.cacheStatsScans.Load(); got != scansBefore {
		t.Fatalf("expected 0 full cacheStatsScans after deferred reconcile, got %d -> %d", scansBefore, got)
	}
	store.statsCacheMu.Lock()
	dirtyAfter := len(store.dirtyStatsBaseline)
	store.statsCacheMu.Unlock()
	if dirtyAfter != 0 {
		t.Fatalf("expected dirtyStatsBaseline cleared after reconcile, got %d", dirtyAfter)
	}

	coldCS, err := store.computeCacheStats(ctx, store.readDB)
	if err != nil {
		t.Fatal(err)
	}
	coldPP, err := store.computePendingPinnedFiles(ctx, store.readDB)
	if err != nil {
		t.Fatal(err)
	}
	if gotCS != coldCS || gotPP != coldPP {
		t.Fatalf("deferred reconcile drift: got cs=%+v pp=%d, cold cs=%+v pp=%d", gotCS, gotPP, coldCS, coldPP)
	}

	// Concurrent writers + concurrent stats readers must converge with zero drift.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			itemID := fmt.Sprintf("f-conc-%d", id)
			path := fmt.Sprintf("Work/c-%d.bin", id)
			for iter := range 25 {
				sz := int64((iter + 1) * 10)
				if e := store.UpsertEntries(ctx, []Entry{
					{ItemID: itemID, ParentID: "d-work", Path: path, Name: fmt.Sprintf("c-%d.bin", id), Size: sz, ModTime: now, SyncState: SyncDirtyContent},
				}); e != nil {
					errCh <- e
					return
				}
				if e := store.UpsertBlob(ctx, BlobRecord{ItemID: itemID, BlobKey: "k-" + itemID, DiskSize: sz, State: BlobHydrated, LastAccess: now, UpdatedAt: now}); e != nil {
					errCh <- e
					return
				}
			}
		}(g)
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				if _, e := store.GetCacheStats(ctx); e != nil {
					errCh <- e
					return
				}
				if _, e := store.CountPendingPinnedFiles(ctx); e != nil {
					errCh <- e
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	finalCS, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	finalPP, err := store.CountPendingPinnedFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantCS, err := store.computeCacheStats(ctx, store.readDB)
	if err != nil {
		t.Fatal(err)
	}
	wantPP, err := store.computePendingPinnedFiles(ctx, store.readDB)
	if err != nil {
		t.Fatal(err)
	}
	if finalCS != wantCS || finalPP != wantPP {
		t.Fatalf("concurrent reconcile drift: got cs=%+v pp=%d, want cs=%+v pp=%d", finalCS, finalPP, wantCS, wantPP)
	}
}

func TestTombstoneMirrorServesBarrierAndAncestorWithoutSQLite(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-top", Path: "Top", Name: "Top", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-sub", ParentID: "d-top", Path: "Top/Sub", Name: "Sub", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-file", ParentID: "d-sub", Path: "Top/Sub/a.txt", Name: "a.txt", Size: 5, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-dirty", ParentID: "d-top", Path: "Top/dirty.txt", Name: "dirty.txt", Size: 5, ModTime: now, SyncState: SyncDirtyContent},
	}); err != nil {
		t.Fatal(err)
	}

	if err := store.DeleteAndTombstone(ctx, "f-file"); err != nil {
		t.Fatal(err)
	}
	// Verify file barrier disambiguates pre-delete vs post-delete generation.
	bOld, err := store.CheckTombstoneBarrier(ctx, "Top/Sub/a.txt", "d-sub", 1)
	if err != nil || bOld != TombstoneAbortedByNewerDelete {
		t.Fatalf("expected TombstoneAbortedByNewerDelete for old gen, got %v err=%v", bOld, err)
	}
	nextGen, _ := store.NextGeneration(ctx)
	bNew, err := store.CheckTombstoneBarrier(ctx, "Top/Sub/a.txt", "d-sub", nextGen)
	if err != nil || bNew != TombstoneWaitForOlderPurge {
		t.Fatalf("expected TombstoneWaitForOlderPurge for newer gen, got %v err=%v", bNew, err)
	}
	bUnrelated, err := store.CheckTombstoneBarrier(ctx, "Other/x.txt", "d-other", 1)
	if err != nil || bUnrelated != TombstoneNone {
		t.Fatalf("expected TombstoneNone for unrelated path, got %v err=%v", bUnrelated, err)
	}
	if cnt, err := store.CountPendingMutations(ctx, nil); err != nil || cnt != 2 {
		t.Fatalf("expected 2 pending mutations (1 dirty + 1 tombstone), got %d err=%v", cnt, err)
	}

	// Delete parent directory -> ancestor check matches by parentID and nested path.
	if err := store.DeleteAndTombstone(ctx, "d-sub"); err != nil {
		t.Fatal(err)
	}
	if anc, err := store.HasTombstoneAncestor(ctx, "Elsewhere/x.txt", "d-sub"); err != nil || !anc {
		t.Fatalf("expected HasTombstoneAncestor=true by parentID, got %v err=%v", anc, err)
	}
	if anc, err := store.HasTombstoneAncestor(ctx, "Top/Sub/Deep/x.txt", "d-other"); err != nil || !anc {
		t.Fatalf("expected HasTombstoneAncestor=true by nested path, got %v err=%v", anc, err)
	}
	if anc, err := store.HasTombstoneAncestor(ctx, "Top/Sub", "d-top"); err != nil || anc {
		t.Fatalf("expected HasTombstoneAncestor=false for dir itself, got %v err=%v", anc, err)
	}

	store.tombstoneMu.RLock()
	idLen, pathLen, dirLen := len(store.tombByID), len(store.tombByPath), len(store.tombDirByPath)
	store.tombstoneMu.RUnlock()
	if idLen != 1 || pathLen != 1 || dirLen != 1 {
		t.Fatalf("expected coalesced mirror (1,1,1), got id=%d path=%d dir=%d", idLen, pathLen, dirLen)
	}

	// Clear tombstone and confirm mirror empties completely.
	if err := store.DeleteTombstone(ctx, "d-sub"); err != nil {
		t.Fatal(err)
	}
	if !store.hasNoTombstones() {
		t.Fatal("expected hasNoTombstones() == true after deleting d-sub tombstone")
	}
	store.tombstoneMu.RLock()
	idLen, pathLen, dirLen = len(store.tombByID), len(store.tombByPath), len(store.tombDirByPath)
	store.tombstoneMu.RUnlock()
	if idLen != 0 || pathLen != 0 || dirLen != 0 {
		t.Fatalf("expected empty mirror after clear, got id=%d path=%d dir=%d", idLen, pathLen, dirLen)
	}

	// Two tombstones sharing the same path_lower with distinct item_ids and generations:
	// deleting the higher-gen item_id must fall back tombByPath to the lower-gen entry.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f-dup-1", ParentID: "d-top", Path: "Top/shared.txt", Name: "shared.txt", Size: 5, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "f-dup-1"); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f-dup-2", ParentID: "d-top", Path: "Top/shared.txt", Name: "shared.txt", Size: 5, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "f-dup-2"); err != nil {
		t.Fatal(err)
	}
	tombs, err := store.ListTombstones(ctx)
	if err != nil || len(tombs) != 2 {
		t.Fatalf("expected 2 shared-path tombstones, got len=%d err=%v", len(tombs), err)
	}
	lowTomb, highTomb := tombs[0], tombs[1]
	if lowTomb.Generation > highTomb.Generation {
		lowTomb, highTomb = highTomb, lowTomb
	}
	if err := store.DeleteTombstone(ctx, highTomb.ItemID); err != nil {
		t.Fatal(err)
	}
	store.tombstoneMu.RLock()
	pathGen, ok := store.tombByPath["top/shared.txt"]
	store.tombstoneMu.RUnlock()
	if !ok || pathGen != lowTomb.Generation {
		t.Fatalf("expected tombByPath[top/shared.txt]=%d (ok=true), got %d (ok=%v)", lowTomb.Generation, pathGen, ok)
	}
	// Generation strictly between low and high must now wait for older purge (not abort).
	bMid, err := store.CheckTombstoneBarrier(ctx, "Top/shared.txt", "d-top", lowTomb.Generation+1)
	if err != nil || bMid != TombstoneWaitForOlderPurge {
		t.Fatalf("expected TombstoneWaitForOlderPurge after removing higher gen, got %v err=%v", bMid, err)
	}
	if err := store.DeleteTombstone(ctx, lowTomb.ItemID); err != nil {
		t.Fatal(err)
	}
	if !store.hasNoTombstones() {
		t.Fatal("expected hasNoTombstones() == true after removing both shared-path tombstones")
	}

	// Concurrent DeleteAndTombstone + DeleteTombstone + CheckTombstoneBarrier must leave
	// the incremental mirror consistent with SQLite ListTombstones.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	const nItems = 30
	for i := range nItems {
		id := fmt.Sprintf("f-conc-%02d", i)
		p := fmt.Sprintf("Top/conc-%02d.txt", i)
		if err := store.UpsertEntries(ctx, []Entry{
			{ItemID: id, ParentID: "d-top", Path: p, Name: fmt.Sprintf("conc-%02d.txt", i), Size: 4, ModTime: now, SyncState: SyncClean},
		}); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)
		for i := range nItems {
			id := fmt.Sprintf("f-conc-%02d", i)
			if e := store.DeleteAndTombstone(ctx, id); e != nil {
				errCh <- e
				return
			}
			if i%2 == 0 {
				if e := store.DeleteTombstone(ctx, id); e != nil {
					errCh <- e
					return
				}
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			p := fmt.Sprintf("Top/conc-%02d.txt", i%nItems)
			if _, e := store.CheckTombstoneBarrier(ctx, p, "d-top", 1); e != nil {
				errCh <- e
				return
			}
			select {
			case <-done:
				return
			default:
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
	dbTombs, err := store.ListTombstones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	store.tombstoneMu.RLock()
	if len(store.tombByID) != len(dbTombs) || int(store.tombstoneCount.Load()) != len(dbTombs) {
		gotIDs, gotCnt := len(store.tombByID), store.tombstoneCount.Load()
		store.tombstoneMu.RUnlock()
		t.Fatalf("mirror count mismatch: byID=%d count=%d sqlite=%d", gotIDs, gotCnt, len(dbTombs))
	}
	for _, tm := range dbTombs {
		me, exists := store.tombByID[tm.ItemID]
		if !exists || me.gen != tm.Generation || me.pathLower != strings.ToLower(NormalizePath(tm.RemotePath)) || me.isDir != tm.IsDir {
			store.tombstoneMu.RUnlock()
			t.Fatalf("mirror entry mismatch for %s: mirror=%+v exists=%v sqlite=%+v", tm.ItemID, me, exists, tm)
		}
	}
	store.tombstoneMu.RUnlock()
}

func TestDeferredStatsNoCrossCachePingPongUnderConcurrentPolling(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-pin", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-pin", ParentID: "d-pin", Path: "Pinned/p.bin", Name: "p.bin", Size: 10, ModTime: now, SyncState: SyncClean, QuickXorHash: "h1"},
		{ItemID: "d-work", Path: "Work", Name: "Work", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-1", ParentID: "d-work", Path: "Work/f1.bin", Name: "f1.bin", Size: 100, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Warm GetCacheStats while leaving CountPendingPinnedFiles cold; mutate f-1 so
	// dirtyStatsBaseline is non-empty; calling CountPendingPinnedFiles must NOT invalidate
	// GetCacheStats.
	if _, err := store.GetCacheStats(ctx); err != nil {
		t.Fatal(err)
	}
	scansBefore := store.cacheStatsScans.Load()
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f-1", BlobKey: "k-1", DiskSize: 100, State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if cnt, err := store.CountPendingPinnedFiles(ctx); err != nil || cnt != 1 {
		t.Fatalf("CountPendingPinnedFiles: cnt=%d err=%v", cnt, err)
	}
	store.statsCacheMu.Lock()
	csStillValid := store.cacheStatsValid
	store.statsCacheMu.Unlock()
	if !csStillValid {
		t.Fatal("expected cacheStatsValid to remain true after cold CountPendingPinnedFiles reconciled dirty baselines")
	}
	gotCS, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := store.cacheStatsScans.Load(); got != scansBefore {
		t.Fatalf("expected 0 extra full cacheStatsScans after cross-cache poll, got %d -> %d", scansBefore, got)
	}
	coldCS, err := store.computeCacheStats(ctx, store.readDB)
	if err != nil {
		t.Fatal(err)
	}
	if gotCS != coldCS {
		t.Fatalf("cross-cache reconcile drift: got %+v, cold %+v", gotCS, coldCS)
	}

	// 2. Concurrent single-item writes + repeated GetCacheStats/CountPendingPinnedFiles polls
	// must stay on the deferred incremental path with zero full-scan fallbacks.
	scansBefore = store.cacheStatsScans.Load()
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := range 2 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			itemID := fmt.Sprintf("f-pp-%d", id)
			path := fmt.Sprintf("Work/pp-%d.bin", id)
			for iter := range 30 {
				sz := int64((iter + 1) * 16)
				if e := store.UpsertEntries(ctx, []Entry{
					{ItemID: itemID, ParentID: "d-work", Path: path, Name: fmt.Sprintf("pp-%d.bin", id), Size: sz, ModTime: now, SyncState: SyncDirtyContent},
				}); e != nil {
					errCh <- e
					return
				}
				if e := store.UpsertBlob(ctx, BlobRecord{ItemID: itemID, BlobKey: "k-" + itemID, DiskSize: sz, State: BlobHydrated, LastAccess: now, UpdatedAt: now}); e != nil {
					errCh <- e
					return
				}
			}
		}(g)
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 30 {
				if _, e := store.GetCacheStats(ctx); e != nil {
					errCh <- e
					return
				}
				if _, e := store.CountPendingPinnedFiles(ctx); e != nil {
					errCh <- e
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	finalCS, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	finalPP, err := store.CountPendingPinnedFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := store.cacheStatsScans.Load(); got != scansBefore {
		t.Fatalf("expected 0 full cacheStatsScans during single-item churn, got %d -> %d", scansBefore, got)
	}
	wantCS, err := store.computeCacheStats(ctx, store.readDB)
	if err != nil {
		t.Fatal(err)
	}
	wantPP, err := store.computePendingPinnedFiles(ctx, store.readDB)
	if err != nil {
		t.Fatal(err)
	}
	if finalCS != wantCS || finalPP != wantPP {
		t.Fatalf("concurrent poll drift: got cs=%+v pp=%d, want cs=%+v pp=%d", finalCS, finalPP, wantCS, wantPP)
	}
}

func TestDeferredStatsBatchedReconcileMultiChunk(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-pin", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-work", Path: "Work", Name: "Work", IsDir: true, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	assertMatchesFresh := func(label string) {
		t.Helper()
		gotCS, err := store.GetCacheStats(ctx)
		if err != nil {
			t.Fatalf("%s: GetCacheStats: %v", label, err)
		}
		gotPP, err := store.CountPendingPinnedFiles(ctx)
		if err != nil {
			t.Fatalf("%s: CountPendingPinnedFiles: %v", label, err)
		}
		fresh, err := OpenSQLite(dbPath)
		if err != nil {
			t.Fatalf("%s: OpenSQLite fresh: %v", label, err)
		}
		defer fresh.Close()
		wantCS, err := fresh.GetCacheStats(ctx)
		if err != nil {
			t.Fatalf("%s: fresh GetCacheStats: %v", label, err)
		}
		wantPP, err := fresh.CountPendingPinnedFiles(ctx)
		if err != nil {
			t.Fatalf("%s: fresh CountPendingPinnedFiles: %v", label, err)
		}
		if gotCS != wantCS || gotPP != wantPP {
			t.Fatalf("%s: stats drift: got cs=%+v pp=%d, want cs=%+v pp=%d", label, gotCS, gotPP, wantCS, wantPP)
		}
		store.statsCacheMu.Lock()
		dirtyLen := len(store.dirtyStatsBaseline)
		store.statsCacheMu.Unlock()
		if dirtyLen != 0 {
			t.Fatalf("%s: expected dirtyStatsBaseline drained, got %d", label, dirtyLen)
		}
	}

	// Warm both caches.
	assertMatchesFresh("initial")
	scansBefore := store.cacheStatsScans.Load()

	// Case 1: 1 dirty ID.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f-single", ParentID: "d-pin", Path: "Pinned/single.bin", Name: "single.bin", Size: 128, ModTime: now, SyncState: SyncClean, QuickXorHash: "h1"},
	}); err != nil {
		t.Fatal(err)
	}
	assertMatchesFresh("batch-1")

	// Case 2: 50 dirty IDs (mix of created, updated, deleted, and blob-only).
	for i := range 50 {
		id := fmt.Sprintf("f-50-%02d", i)
		parent, dir := "d-work", "Work"
		if i%3 == 0 {
			parent, dir = "d-pin", "Pinned"
		}
		if err := store.UpsertEntries(ctx, []Entry{
			{ItemID: id, ParentID: parent, Path: fmt.Sprintf("%s/%s.bin", dir, id), Name: id + ".bin", Size: int64(100 + i), ModTime: now, SyncState: SyncClean, QuickXorHash: "h1"},
		}); err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			if err := store.UpsertBlob(ctx, BlobRecord{ItemID: id, BlobKey: "k-" + id, DiskSize: int64(100 + i), QuickXorHash: "h1", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
		}
		if i%5 == 0 {
			if err := store.DeleteByID(ctx, id); err != nil {
				t.Fatal(err)
			}
		}
		if i%7 == 0 {
			// Blob-only orphan row (no matching entry).
			orphanID := fmt.Sprintf("local:orphan-50-%02d", i)
			if err := store.UpsertBlob(ctx, BlobRecord{ItemID: orphanID, BlobKey: "k-" + orphanID, DiskSize: int64(50 + i), State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
		}
	}
	assertMatchesFresh("batch-50")

	// Case 3: 300 dirty IDs (> statsReconcileBatchSize=256 multi-chunk).
	for i := range 300 {
		id := fmt.Sprintf("f-300-%03d", i)
		parent, dir := "d-work", "Work"
		syncSt := SyncClean
		if i%2 == 0 {
			parent, dir = "d-pin", "Pinned"
		}
		if i%4 == 0 {
			syncSt = SyncDirtyContent
		}
		if err := store.UpsertEntries(ctx, []Entry{
			{ItemID: id, ParentID: parent, Path: fmt.Sprintf("%s/%s.bin", dir, id), Name: id + ".bin", Size: int64(200 + i), ModTime: now, SyncState: syncSt, QuickXorHash: "h2"},
		}); err != nil {
			t.Fatal(err)
		}
		if i%3 != 0 {
			if err := store.UpsertBlob(ctx, BlobRecord{ItemID: id, BlobKey: "k-" + id, DiskSize: int64(200 + i), QuickXorHash: "h2", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
		}
		if i%10 == 0 {
			if err := store.UpsertEntries(ctx, []Entry{
				{ItemID: id, ParentID: parent, Path: fmt.Sprintf("%s/%s.bin", dir, id), Name: id + ".bin", Size: int64(500 + i), ModTime: now, SyncState: SyncDirtyContent, QuickXorHash: "h3"},
			}); err != nil {
				t.Fatal(err)
			}
		}
		if i%11 == 0 {
			if err := store.DeleteByID(ctx, id); err != nil {
				t.Fatal(err)
			}
		}
		if i%25 == 0 {
			orphanID := fmt.Sprintf("pending:orphan-300-%03d", i)
			if err := store.UpsertBlob(ctx, BlobRecord{ItemID: orphanID, BlobKey: "k-" + orphanID, DiskSize: int64(75 + i), State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
		}
	}
	assertMatchesFresh("batch-300")

	if got := store.cacheStatsScans.Load(); got != scansBefore {
		t.Fatalf("expected 0 extra full cacheStatsScans across batched reconciles, got %d -> %d", scansBefore, got)
	}
}

func TestDeferredStatsZeroPingPongUnderConcurrentWritesAndPolling(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	var seed []Entry
	seed = append(seed,
		Entry{ItemID: "d-pin", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now, SyncState: SyncClean},
		Entry{ItemID: "d-work", Path: "Work", Name: "Work", IsDir: true, ModTime: now, SyncState: SyncClean},
	)
	for i := range 20 {
		id := fmt.Sprintf("f-seed-pin-%02d", i)
		seed = append(seed, Entry{
			ItemID: id, ParentID: "d-pin", Path: fmt.Sprintf("Pinned/%s.bin", id), Name: id + ".bin",
			Size: 64, ModTime: now, SyncState: SyncClean, QuickXorHash: "h0",
		})
	}
	if err := store.UpsertEntries(ctx, seed); err != nil {
		t.Fatal(err)
	}

	// Warm ONLY cacheStats (leave pendingPin cold).
	if _, err := store.GetCacheStats(ctx); err != nil {
		t.Fatal(err)
	}
	store.statsCacheMu.Lock()
	if !store.cacheStatsValid || store.pendingPinValid {
		store.statsCacheMu.Unlock()
		t.Fatal("expected cacheStats warm and pendingPin cold at test start")
	}
	store.statsCacheMu.Unlock()

	done := make(chan struct{})
	errCh := make(chan error, 8)
	var writerWG sync.WaitGroup
	var pollerWG sync.WaitGroup

	// Continuous concurrent single-file writers.
	for g := range 2 {
		writerWG.Add(1)
		go func(id int) {
			defer writerWG.Done()
			for iter := range 60 {
				itemID := fmt.Sprintf("f-zp-%d-%02d", id, iter%12)
				parent, dir := "d-work", "Work"
				syncSt := SyncDirtyContent
				if iter%3 == 0 {
					parent, dir = "d-pin", "Pinned"
					syncSt = SyncClean
				}
				sz := int64((iter + 1) * 32)
				if e := store.UpsertEntries(ctx, []Entry{{
					ItemID: itemID, ParentID: parent, Path: fmt.Sprintf("%s/%s.bin", dir, itemID), Name: itemID + ".bin",
					Size: sz, ModTime: now, SyncState: syncSt, QuickXorHash: "hz",
				}}); e != nil {
					errCh <- e
					return
				}
				if e := store.UpsertBlob(ctx, BlobRecord{
					ItemID: itemID, BlobKey: "k-" + itemID, DiskSize: sz,
					QuickXorHash: "hz", State: BlobHydrated, LastAccess: now, UpdatedAt: now,
				}); e != nil {
					errCh <- e
					return
				}
			}
		}(g)
	}

	// Repeated concurrent polling of BOTH GetCacheStats and CountPendingPinnedFiles.
	for range 2 {
		pollerWG.Add(1)
		go func() {
			defer pollerWG.Done()
			for {
				if _, e := store.GetCacheStats(ctx); e != nil {
					errCh <- e
					return
				}
				if _, e := store.CountPendingPinnedFiles(ctx); e != nil {
					errCh <- e
					return
				}
				select {
				case <-done:
					return
				default:
				}
			}
		}()
	}

	writerWG.Wait()
	close(done)
	pollerWG.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	if scans := store.cacheStatsScans.Load(); scans > 2 {
		t.Fatalf("expected cacheStatsScans <= 2 (zero ping-pong), got %d", scans)
	}

	gotCS, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotPP, err := store.CountPendingPinnedFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	wantCS, err := fresh.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantPP, err := fresh.CountPendingPinnedFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if gotCS != wantCS || gotPP != wantPP {
		t.Fatalf("final stats drift: got cs=%+v pp=%d, want cs=%+v pp=%d", gotCS, gotPP, wantCS, wantPP)
	}
}

func TestDeleteEmptyLocalDirSkipsTombstoneMirrorReload(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f-active", Path: "Other/active.txt", Name: "active.txt", Size: 10, ModTime: now, SyncState: SyncClean},
		{ItemID: "local:empty-dir", Path: "EmptyLocal", Name: "EmptyLocal", IsDir: true, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "f-active"); err != nil {
		t.Fatal(err)
	}

	// Place a temporary sentinel key in the RAM mirror; a full reload from SQLite would wipe it.
	const sentinelKey = "__no_reload_sentinel__"
	store.tombstoneMu.Lock()
	store.tombByID[sentinelKey] = tombMirrorEntry{pathLower: sentinelKey, gen: 1}
	store.tombstoneMu.Unlock()

	if err := store.DeleteAndTombstone(ctx, "local:empty-dir"); err != nil {
		t.Fatal(err)
	}

	store.tombstoneMu.Lock()
	_, preserved := store.tombByID[sentinelKey]
	delete(store.tombByID, sentinelKey)
	store.tombstoneMu.Unlock()
	if !preserved {
		t.Fatal("expected DeleteAndTombstone on empty local dir with 0 coalesced tombstones to skip full mirror reload")
	}

	tombs, err := store.ListTombstones(ctx)
	if err != nil || len(tombs) != 1 || tombs[0].ItemID != "f-active" {
		t.Fatalf("expected unrelated tombstone f-active preserved, got %+v err=%v", tombs, err)
	}
}

func TestRemoteTrashEmptyFastPathTracksMutations(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if !store.remoteTrashLoaded.Load() || store.remoteTrashCount.Load() != 0 {
		t.Fatalf("expected remoteTrashLoaded=true count=0 on fresh DB, got loaded=%v count=%d",
			store.remoteTrashLoaded.Load(), store.remoteTrashCount.Load())
	}
	if _, err := store.GetRemoteTrashByRemoteID(ctx, "remote-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on empty fast path, got %v", err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertRemoteTrash(ctx, RemoteTrashRecord{
		LocalItemID:  "local:trash-1",
		RemoteItemID: "remote-1",
		RemotePath:   "Docs/old.txt",
		TrashedAt:    now,
		ExpiresAt:    now.Add(24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if store.remoteTrashCount.Load() != 1 {
		t.Fatalf("expected remoteTrashCount=1 after upsert, got %d", store.remoteTrashCount.Load())
	}
	rec, err := store.GetRemoteTrashByRemoteID(ctx, "remote-1")
	if err != nil || rec == nil || rec.LocalItemID != "local:trash-1" {
		t.Fatalf("expected remote-1 lookup hit, got rec=%+v err=%v", rec, err)
	}

	if err := store.DeleteRemoteTrash(ctx, "local:trash-1"); err != nil {
		t.Fatal(err)
	}
	if store.remoteTrashCount.Load() != 0 {
		t.Fatalf("expected remoteTrashCount=0 after delete, got %d", store.remoteTrashCount.Load())
	}
	if _, err := store.GetRemoteTrashByRemoteID(ctx, "remote-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestWriteThroughCachePreservesBlobAcrossModTimeAndPermUpdates(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f-wt", Path: "Docs/wt.txt", Name: "wt.txt", Size: 42, ModTime: now, SyncState: SyncClean, QuickXorHash: "h1"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID: "f-wt", BlobKey: "k-wt", DiskSize: 42, QuickXorHash: "h1", State: BlobHydrated, LastAccess: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	// Prime idCache + pathCache.
	if _, _, err := store.GetEntryWithBlobByID(ctx, "f-wt"); err != nil {
		t.Fatal(err)
	}
	missesBefore := store.readCacheMisses.Load()

	// Update modtime and permissions -> must update cache in place without evicting blob.
	newMT := now.Add(2 * time.Minute)
	if _, err := store.UpdateEntryModTime(ctx, "f-wt", newMT, true); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "f-wt", 0o755, "user1", "grp1", newMT.UnixNano()); err != nil {
		t.Fatal(err)
	}

	e, b, err := store.GetEntryWithBlobByID(ctx, "f-wt")
	if err != nil || e == nil || b == nil {
		t.Fatalf("GetEntryWithBlobByID: e=%+v b=%+v err=%v", e, b, err)
	}
	if got := store.readCacheMisses.Load(); got != missesBefore {
		t.Fatalf("expected 0 cache misses after write-through updates, got %d -> %d", missesBefore, got)
	}
	if !e.ModTime.Equal(newMT) || e.SyncState != SyncDirtyMeta || e.PermMode != 0o755 || e.PermOwner != "user1" || e.PermGroup != "grp1" {
		t.Fatalf("unexpected updated cached entry: %+v", e)
	}
	if b.BlobKey != "k-wt" || b.DiskSize != 42 || b.State != BlobHydrated {
		t.Fatalf("expected blob preserved in cache, got %+v", b)
	}

	// Path cache must also reflect the updated entry with 0 misses.
	ep, err := store.GetByPath(ctx, "Docs/wt.txt")
	if err != nil || ep == nil || ep.PermMode != 0o755 || !ep.ModTime.Equal(newMT) {
		t.Fatalf("unexpected path-cached entry: %+v err=%v", ep, err)
	}
}

func TestDeleteAndTombstoneReloadsCachedPinsAndInvalidatesStats(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-p", Path: "PinnedDir", Name: "PinnedDir", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-p", Path: "PinnedDir/a.txt", Name: "a.txt", Size: 100, ModTime: now, SyncState: SyncClean, QuickXorHash: "h1"},
		{ItemID: "f-single", Path: "Single.txt", Name: "Single.txt", Size: 200, ModTime: now, SyncState: SyncClean, QuickXorHash: "h2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "PinnedDir", true); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Single.txt", false); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f-p", BlobKey: "kp", DiskSize: 100, QuickXorHash: "h1", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f-single", BlobKey: "ks", DiskSize: 200, QuickXorHash: "h2", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}

	// Prime stats and pending-pin caches.
	csBefore, err := store.GetCacheStats(ctx)
	if err != nil || csBefore.PinnedBytes != 300 {
		t.Fatalf("expected PinnedBytes=300 before delete, got %+v err=%v", csBefore, err)
	}

	// Delete both pinned items locally via DeleteAndTombstone.
	if err := store.DeleteAndTombstone(ctx, "f-single"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "dir-p"); err != nil {
		t.Fatal(err)
	}

	// Recreate files at the exact same paths.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-p2", Path: "PinnedDir", Name: "PinnedDir", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-p2", Path: "PinnedDir/a.txt", Name: "a.txt", Size: 150, ModTime: now, SyncState: SyncClean, QuickXorHash: "h3"},
		{ItemID: "f-single2", Path: "Single.txt", Name: "Single.txt", Size: 250, ModTime: now, SyncState: SyncClean, QuickXorHash: "h4"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{ItemID: "f-single2", BlobKey: "ks2", DiskSize: 250, QuickXorHash: "h4", State: BlobHydrated, LastAccess: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}

	// Deleted pin rules must NOT remain active in RAM (H-3).
	pendingCount, err := store.CountPendingPinnedFiles(ctx)
	if err != nil || pendingCount != 0 {
		t.Fatalf("expected CountPendingPinnedFiles=0 after recreating deleted pinned paths, got %d err=%v", pendingCount, err)
	}
	pendingList, err := store.ListPendingPinnedFiles(ctx)
	if err != nil || len(pendingList) != 0 {
		t.Fatalf("expected ListPendingPinnedFiles empty, got %+v err=%v", pendingList, err)
	}
	csAfter, err := store.GetCacheStats(ctx)
	if err != nil || csAfter.PinnedBytes != 0 {
		t.Fatalf("expected PinnedBytes=0 after recreating deleted pinned paths, got %+v err=%v", csAfter, err)
	}
	evictable, err := store.ListEvictableBlobsLRU(ctx)
	if err != nil {
		t.Fatal(err)
	}
	foundSingle2 := false
	for _, b := range evictable {
		if b.ItemID == "f-single2" {
			foundSingle2 = true
		}
	}
	if !foundSingle2 {
		t.Fatalf("expected recreated f-single2 to be evictable after old pin deleted")
	}
}

func TestIncrementalStatsZeroDriftUnderConcurrentWritersAndScans(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "stats-drift.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	var init []Entry
	for i := range 20 {
		id := fmt.Sprintf("f-%d", i)
		init = append(init, Entry{
			ItemID: id, Path: fmt.Sprintf("Dir/%s.bin", id), Name: id + ".bin",
			Size: 100, ModTime: now, SyncState: SyncClean, QuickXorHash: "h0",
		})
	}
	if err := store.UpsertEntries(ctx, init); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		id := fmt.Sprintf("f-%d", i)
		if err := store.UpsertBlob(ctx, BlobRecord{
			ItemID: id, BlobKey: "k-" + id, DiskSize: 100, QuickXorHash: "h0",
			State: BlobHydrated, LastAccess: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.SetPin(ctx, "Dir/f-0.bin", false); err != nil {
		t.Fatal(err)
	}
	_, _ = store.GetCacheStats(ctx)
	_, _ = store.CountPendingPinnedFiles(ctx)

	var wg sync.WaitGroup
	// Concurrent blob size updates (same itemIDs repeatedly).
	for w := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 40 {
				id := fmt.Sprintf("f-%d", (i+worker)%10)
				sz := int64(100 + (i+1)*17 + worker*3)
				_ = store.UpdateEntrySize(ctx, id, sz, true)
			}
		}(w)
	}
	// Concurrent pin toggles + cache stats + pending pin count reads.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 30 {
			if i%2 == 0 {
				_ = store.SetPin(ctx, "Dir/f-1.bin", false)
			} else {
				_ = store.RemovePin(ctx, "Dir/f-1.bin")
			}
			_, _ = store.GetCacheStats(ctx)
			_, _ = store.CountPendingPinnedFiles(ctx)
		}
	}()
	// Concurrent modtime + perm updates + reads (M-1).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 40 {
			_, _ = store.UpdateEntryModTime(ctx, "f-2", now.Add(time.Duration(i)*time.Second), true)
			_, _ = store.UpdateEntryPermissions(ctx, "f-2", uint32(0o600+(i%8)), "user1", "grp1", now.Add(time.Duration(i)*time.Millisecond).UnixNano())
			_, _ = store.GetByID(ctx, "f-2")
			_, _ = store.GetByPath(ctx, "Dir/f-2.bin")
		}
	}()
	wg.Wait()

	gotCS, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotPP, err := store.CountPendingPinnedFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotE2, err := store.GetByID(ctx, "f-2")
	if err != nil {
		t.Fatal(err)
	}

	// Open a fresh store against the same SQLite DB and verify exact agreement.
	fresh, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()

	wantCS, err := fresh.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantPP, err := fresh.CountPendingPinnedFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantE2, err := fresh.GetByID(ctx, "f-2")
	if err != nil {
		t.Fatal(err)
	}

	if gotCS != wantCS {
		t.Fatalf("CacheStats drift detected: got %+v, want %+v", gotCS, wantCS)
	}
	if gotPP != wantPP {
		t.Fatalf("PendingPinCount drift detected: got %d, want %d", gotPP, wantPP)
	}
	if gotE2.PermMode != wantE2.PermMode || !gotE2.ModTime.Equal(wantE2.ModTime) || gotE2.SyncState != wantE2.SyncState {
		t.Fatalf("cached entry mismatch after concurrent updates: got %+v, want %+v", gotE2, wantE2)
	}
}

func TestRenameEmptyDirOverRootOwnedEmptyDirRefreshesOwnerAndEvictsID(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "rename-disp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-src", Path: "SrcDir", Name: "SrcDir", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "dir-dst", Path: "DstDir", Name: "DstDir", IsDir: true, ModTime: now, SyncState: SyncClean, PermOwner: "root", PermUpdatedNs: now.UnixNano()},
	}); err != nil {
		t.Fatal(err)
	}
	// Prime idCache with dir-dst.
	if _, err := store.GetByID(ctx, "dir-dst"); err != nil {
		t.Fatal(err)
	}

	if _, err := store.RenameEntry(ctx, "dir-src", "root", "DstDir"); err != nil {
		t.Fatal(err)
	}

	// Displaced dir-dst must be evicted from idCache.
	if _, err := store.GetByID(ctx, "dir-dst"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for displaced dir-dst, got %v", err)
	}

	// ownerOverrides must no longer mark dstdir as root-owned.
	store.pinsMu.RLock()
	hasRoot := store.hasRootOwnerCached
	_, stillInMap := store.ownerOverrides["dstdir"]
	store.pinsMu.RUnlock()
	if hasRoot || stillInMap {
		t.Fatalf("expected dstdir root override cleared after displacement, hasRoot=%v stillInMap=%v", hasRoot, stillInMap)
	}
}

func TestRebindItemIDCollidingDirInvalidatesDescendants(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "rebind-collide.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:dir1", Path: "NewName", Name: "NewName", IsDir: true, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "remote-dir1", Path: "OldName", Name: "OldName", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "child-1", Path: "OldName/file.txt", Name: "file.txt", ParentID: "remote-dir1", Size: 10, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	// Prime pathCache with old child path.
	if _, err := store.GetByPath(ctx, "OldName/file.txt"); err != nil {
		t.Fatal(err)
	}

	if err := store.RebindItemID(ctx, "pending:dir1", Entry{
		ItemID: "remote-dir1", Path: "NewName", Name: "NewName", IsDir: true, ModTime: now, SyncState: SyncClean,
	}); err != nil {
		t.Fatal(err)
	}

	// Stale old descendant path must be gone from pathCache.
	if e, err := store.GetByPath(ctx, "OldName/file.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for cascaded old path, got %+v err=%v", e, err)
	}
	// New cascaded descendant path must be visible.
	if e, err := store.GetByPath(ctx, "NewName/file.txt"); err != nil || e == nil || e.ItemID != "child-1" {
		t.Fatalf("expected child-1 at NewName/file.txt, got %+v err=%v", e, err)
	}
}

func TestRenameNonEmptyDirSubtreeEvictionPreservesUnrelatedCache(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-a", Path: "dir-a", Name: "dir-a", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "file-a", Path: "dir-a/file.txt", Name: "file.txt", ParentID: "dir-a", Size: 5, ModTime: now, SyncState: SyncClean},
		{ItemID: "churn-a", Path: "churn-a", Name: "churn-a", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "churn-c", Path: "churn-a/c.bin", Name: "c.bin", ParentID: "churn-a", Size: 1, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// Warm dir-a/file.txt via LookupChild so dir-a is in warmedDirsCur and pathCache.
	if e, _, err := store.LookupChild(ctx, "dir-a/file.txt", "dir-a/file.txt.rclonelink"); err != nil || e == nil || e.ItemID != "file-a" {
		t.Fatalf("LookupChild(dir-a/file.txt): got %+v err=%v", e, err)
	}
	warmBefore := store.dirWarmQueries.Load()
	invBefore := store.readCacheInvalidations.Load()
	hitsBefore := store.readCacheHits.Load()

	// Rename unrelated non-empty directory churn-a -> churn-b.
	if _, err := store.RenameEntry(ctx, "churn-a", "root", "churn-b"); err != nil {
		t.Fatalf("RenameEntry: %v", err)
	}
	if got := store.readCacheInvalidations.Load(); got != invBefore {
		t.Fatalf("expected subtree eviction without global invalidation, invalidations %d -> %d", invBefore, got)
	}

	// Unrelated dir-a/file.txt must still be served from cache without re-warming.
	if e, _, err := store.LookupChild(ctx, "dir-a/file.txt", "dir-a/file.txt.rclonelink"); err != nil || e == nil || e.ItemID != "file-a" {
		t.Fatalf("LookupChild(dir-a/file.txt) after rename: got %+v err=%v", e, err)
	}
	if got := store.dirWarmQueries.Load(); got != warmBefore {
		t.Fatalf("expected dir-a not to re-warm, dirWarmQueries %d -> %d", warmBefore, got)
	}
	if got := store.readCacheHits.Load(); got <= hitsBefore {
		t.Fatalf("expected cache hit on unrelated file, hits %d -> %d", hitsBefore, got)
	}

	// Moved child must be visible at churn-b/c.bin and absent at churn-a/c.bin.
	if e, _, err := store.LookupChild(ctx, "churn-b/c.bin", "churn-b/c.bin.rclonelink"); err != nil || e == nil || e.ItemID != "churn-c" {
		t.Fatalf("LookupChild(churn-b/c.bin): got %+v err=%v", e, err)
	}
	if e, _, err := store.LookupChild(ctx, "churn-a/c.bin", "churn-a/c.bin.rclonelink"); err != nil || e != nil {
		t.Fatalf("expected nil for churn-a/c.bin, got %+v err=%v", e, err)
	}
}

func TestOrigMovesFastPathTracksLifecycle(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if !store.origMovesLoaded.Load() || store.origMovesNonZero.Load() {
		t.Fatalf("expected origMovesLoaded=true origMovesNonZero=false initially, got loaded=%v nonZero=%v",
			store.origMovesLoaded.Load(), store.origMovesNonZero.Load())
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-1", Path: "old-dir", Name: "old-dir", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "file-1", Path: "old-dir/doc.txt", Name: "doc.txt", ParentID: "dir-1", Size: 12, ModTime: now, SyncState: SyncDirtyMeta},
		{ItemID: "file-2", Path: "plain.txt", Name: "plain.txt", ParentID: "root", Size: 3, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// File rename flips origMovesNonZero=true and is visible to blocker/under queries.
	movedFile, err := store.RenameEntry(ctx, "file-2", "root", "renamed.txt")
	if err != nil {
		t.Fatal(err)
	}
	if !store.origMovesNonZero.Load() {
		t.Fatalf("expected origMovesNonZero=true after file RenameEntry")
	}
	blockers, err := store.ListPendingMoveBlockers(ctx, "plain.txt", "other")
	if err != nil || len(blockers) != 1 || blockers[0].ItemID != "file-2" {
		t.Fatalf("ListPendingMoveBlockers(plain.txt): got %+v err=%v", blockers, err)
	}
	under, err := store.ListPendingMovesUnder(ctx, "plain.txt", false)
	if err != nil || len(under) != 1 || under[0].ItemID != "file-2" {
		t.Fatalf("ListPendingMovesUnder(plain.txt): got %+v err=%v", under, err)
	}

	// Clearing the only file move via MarkEntrySyncedClean resets origMovesNonZero=false.
	ok, err := store.MarkEntrySyncedClean(ctx, movedFile.ItemID, movedFile.Generation, movedFile.SyncState, time.Time{}, -1, "")
	if err != nil || !ok {
		t.Fatalf("MarkEntrySyncedClean(file-2): ok=%v err=%v", ok, err)
	}
	if store.origMovesNonZero.Load() {
		t.Fatalf("expected origMovesNonZero=false after clearing last pending move")
	}

	// Dir rename with child sets orig_path on both dir and child.
	movedDir, err := store.RenameEntry(ctx, "dir-1", "root", "new-dir")
	if err != nil {
		t.Fatal(err)
	}
	if !store.origMovesNonZero.Load() {
		t.Fatalf("expected origMovesNonZero=true after dir RenameEntry")
	}
	dirUnder, err := store.ListPendingMovesUnder(ctx, "old-dir", true)
	if err != nil || len(dirUnder) != 2 {
		t.Fatalf("ListPendingMovesUnder(old-dir, true): got %d entries err=%v", len(dirUnder), err)
	}

	// Clean dir, clear child orig_path via UpdateEntryOrigPath, and verify fast path resets.
	if ok, err := store.MarkEntrySyncedClean(ctx, movedDir.ItemID, movedDir.Generation, movedDir.SyncState, time.Time{}, -1, ""); err != nil || !ok {
		t.Fatalf("MarkEntrySyncedClean(dir-1): ok=%v err=%v", ok, err)
	}
	if !store.origMovesNonZero.Load() {
		t.Fatalf("expected origMovesNonZero=true while child still has orig_path")
	}
	if err := store.UpdateEntryOrigPath(ctx, "file-1", "old-dir/doc.txt", ""); err != nil {
		t.Fatalf("UpdateEntryOrigPath: %v", err)
	}
	if store.origMovesNonZero.Load() {
		t.Fatalf("expected origMovesNonZero=false after clearing child orig_path")
	}
}

func TestUpsertBlobPreservesIDCacheEntry(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "blob-1", Path: "b.bin", Name: "b.bin", ParentID: "root", Size: 100, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID:       "blob-1",
		BlobKey:      "key-1",
		DiskSize:     100,
		QuickXorHash: "hash-a",
		State:        BlobHydrated,
		LastAccess:   now,
		UpdatedAt:    now,
	}); err != nil {
		t.Fatal(err)
	}

	// Warm idCache.
	e, rec, err := store.GetEntryWithBlobByID(ctx, "blob-1")
	if err != nil || e == nil || rec == nil || rec.QuickXorHash != "hash-a" {
		t.Fatalf("initial GetEntryWithBlobByID: e=%+v rec=%+v err=%v", e, rec, err)
	}
	hitsBefore := store.readCacheHits.Load()
	missesBefore := store.readCacheMisses.Load()

	// Update blob and verify idCache stays warm with the updated BlobRecord.
	if err := store.UpsertBlob(ctx, BlobRecord{
		ItemID:       "blob-1",
		BlobKey:      "key-1",
		DiskSize:     200,
		QuickXorHash: "hash-b",
		State:        BlobStale,
		LastAccess:   now.Add(time.Second),
		UpdatedAt:    now.Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	e2, rec2, err := store.GetEntryWithBlobByID(ctx, "blob-1")
	if err != nil || e2 == nil || rec2 == nil {
		t.Fatalf("post-UpsertBlob GetEntryWithBlobByID: e=%+v rec=%+v err=%v", e2, rec2, err)
	}
	if rec2.DiskSize != 200 || rec2.QuickXorHash != "hash-b" || rec2.State != BlobStale {
		t.Fatalf("expected updated blob in idCache, got %+v", rec2)
	}
	if store.readCacheHits.Load() <= hitsBefore {
		t.Fatalf("expected idCache hit after UpsertBlob, hits %d -> %d", hitsBefore, store.readCacheHits.Load())
	}
	if store.readCacheMisses.Load() != missesBefore {
		t.Fatalf("expected no idCache miss after UpsertBlob, misses %d -> %d", missesBefore, store.readCacheMisses.Load())
	}
}

func TestOrigMovesFastPathSurvivesCleanChildDirtiedAfterDirClean(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-c", Path: "old-dir", Name: "old-dir", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "child-c", Path: "old-dir/doc.txt", Name: "doc.txt", ParentID: "dir-c", Size: 10, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	movedDir, err := store.RenameEntry(ctx, "dir-c", "root", "new-dir")
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := store.MarkEntrySyncedClean(ctx, movedDir.ItemID, movedDir.Generation, movedDir.SyncState, time.Time{}, -1, ""); err != nil || !ok {
		t.Fatalf("MarkEntrySyncedClean(dir-c): ok=%v err=%v", ok, err)
	}
	// Clean child still carries cascaded orig_path_lower='old-dir/doc.txt', so fast path must stay armed.
	if !store.origMovesNonZero.Load() {
		t.Fatalf("expected origMovesNonZero=true while clean child still carries cascaded orig_path")
	}

	// Dirtied child must be visible to both blocker and under queries.
	if err := store.UpdateEntrySize(ctx, "child-c", 20, true); err != nil {
		t.Fatalf("UpdateEntrySize(child-c): %v", err)
	}
	blockers, err := store.ListPendingMoveBlockers(ctx, "old-dir/doc.txt", "other")
	if err != nil || len(blockers) != 1 || blockers[0].ItemID != "child-c" {
		t.Fatalf("ListPendingMoveBlockers(old-dir/doc.txt): got %+v err=%v", blockers, err)
	}
	under, err := store.ListPendingMovesUnder(ctx, "old-dir", true)
	if err != nil || len(under) != 1 || under[0].ItemID != "child-c" {
		t.Fatalf("ListPendingMovesUnder(old-dir, true): got %+v err=%v", under, err)
	}

	// Clearing the child's orig_path allows the fast path to return to false.
	if err := store.UpdateEntryOrigPath(ctx, "child-c", "old-dir/doc.txt", ""); err != nil {
		t.Fatalf("UpdateEntryOrigPath(child-c): %v", err)
	}
	if store.origMovesNonZero.Load() {
		t.Fatalf("expected origMovesNonZero=false after clearing last orig_path")
	}
}

func TestCaseCollidingSiblingsAndDirsInMetadb(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-res", ParentID: "root", Path: "res", Name: "res", IsDir: true, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "f-lower", ParentID: "dir-res", Path: "res/4c.xml", Name: "4c.xml", Size: 2756, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "f-upper", ParentID: "dir-res", Path: "res/4C.xml", Name: "4C.xml", Size: 112, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "dir-Res", ParentID: "root", Path: "Res", Name: "Res", IsDir: true, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "f-Res-a", ParentID: "dir-Res", Path: "Res/a.txt", Name: "a.txt", Size: 1, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "f-res-b", ParentID: "dir-res", Path: "res/b.txt", Name: "b.txt", Size: 2, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}

	eLower, err := store.GetByPath(ctx, "res/4c.xml")
	if err != nil || eLower.ItemID != "f-lower" || eLower.Size != 2756 {
		t.Fatalf("GetByPath(res/4c.xml): %+v err=%v", eLower, err)
	}
	eUpper, err := store.GetByPath(ctx, "res/4C.xml")
	if err != nil || eUpper.ItemID != "f-upper" || eUpper.Size != 112 {
		t.Fatalf("GetByPath(res/4C.xml): %+v err=%v", eUpper, err)
	}
	if eLower.RemotePath != "res/4c.xml" {
		t.Fatalf("expected clean remote path for first file, got %q", eLower.RemotePath)
	}
	wantUpperRemote := "res/" + EncodeCaseSegment("4C.xml", false)
	if eUpper.RemotePath != wantUpperRemote {
		t.Fatalf("expected encoded remote path %q, got %q", wantUpperRemote, eUpper.RemotePath)
	}

	// Colliding directory child inherits parent's encoded remote path.
	dirUpper, err := store.GetByPath(ctx, "Res")
	if err != nil {
		t.Fatal(err)
	}
	wantDirRemote := EncodeCaseSegment("Res", true)
	if dirUpper.RemotePath != wantDirRemote {
		t.Fatalf("expected encoded dir remote path %q, got %q", wantDirRemote, dirUpper.RemotePath)
	}
	childUpper, err := store.GetByPath(ctx, "Res/a.txt")
	if err != nil || childUpper.RemotePath != wantDirRemote+"/a.txt" {
		t.Fatalf("expected child to inherit encoded parent remote path, got %+v err=%v", childUpper, err)
	}

	// Deleting res/4c.xml leaves res/4C.xml intact.
	if err := store.DeleteAndTombstone(ctx, "f-lower"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetByPath(ctx, "res/4c.xml"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected res/4c.xml deleted, got err=%v", err)
	}
	if still, err := store.GetByPath(ctx, "res/4C.xml"); err != nil || still.ItemID != "f-upper" {
		t.Fatalf("expected res/4C.xml intact, got %+v err=%v", still, err)
	}

	// Renaming res -> res2 cascades both Path and RemotePath on res/4C.xml and res/b.txt.
	if _, err := store.RenameEntry(ctx, "dir-res", "root", "res2"); err != nil {
		t.Fatal(err)
	}
	moved, err := store.GetByPath(ctx, "res2/4C.xml")
	if err != nil || moved.ItemID != "f-upper" || moved.RemotePath != "res2/"+EncodeCaseSegment("4C.xml", false) {
		t.Fatalf("unexpected cascaded moved entry: %+v err=%v", moved, err)
	}
	// Res/a.txt is unaffected.
	if untouched, err := store.GetByPath(ctx, "Res/a.txt"); err != nil || untouched.ItemID != "f-Res-a" {
		t.Fatalf("expected Res/a.txt untouched, got %+v err=%v", untouched, err)
	}

	// Atomic replace (rename temp file over existing exact-case target) keeps clean remote path.
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f-4c-orig", ParentID: "dir-res", Path: "res2/4c.xml", Name: "4c.xml", Size: 10, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "f-4c-tmp", ParentID: "dir-res", Path: "res2/.4c.xml.tmp", Name: ".4c.xml.tmp", Size: 20, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}
	// Delete the colliding upper-case sibling first? No — even with res2/4C.xml present,
	// replacing res2/4c.xml must keep the clean remote path res2/4c.xml (no .odmnt-case- suffix).
	replaced, err := store.RenameEntry(ctx, "f-4c-tmp", "dir-res", "res2/4c.xml")
	if err != nil {
		t.Fatal(err)
	}
	if replaced.RemotePath != "res2/4c.xml" {
		t.Fatalf("expected atomic replace to keep clean remote path res2/4c.xml, got %q", replaced.RemotePath)
	}
}

func TestRebindItemIDPreservesConcurrentRename(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-sub", ParentID: "root", Path: "Sub", Name: "Sub", IsDir: true, ModTime: now, SyncState: SyncDirtyNew},
		{ItemID: "pending:1", ParentID: "dir-sub", Path: "Sub/created.txt", Name: "created.txt", Size: 12, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}

	before, err := store.GetByID(ctx, "pending:1")
	if err != nil {
		t.Fatalf("GetByID(pending:1): %v", err)
	}

	// Simulate a concurrent ancestor rename committed between upload read and RebindItemID.
	if _, err := store.RenameEntry(ctx, "dir-sub", "root", "SubRenamed"); err != nil {
		t.Fatal(err)
	}

	// Rebind with the stale pre-rename path and stale generation (as syncworker.uploadOne does).
	if err := store.RebindItemID(ctx, "pending:1", Entry{
		ItemID:     "remote-1",
		ParentID:   "dir-sub",
		Path:       "Sub/created.txt",
		RemotePath: "Sub/created.txt",
		Name:       "created.txt",
		Size:       12,
		ModTime:    now,
		SyncState:  SyncClean,
		Generation: before.Generation,
	}); err != nil {
		t.Fatalf("RebindItemID: %v", err)
	}

	got, err := store.GetByPath(ctx, "SubRenamed/created.txt")
	if err != nil {
		t.Fatalf("GetByPath(SubRenamed/created.txt): %v", err)
	}
	if got.ItemID != "remote-1" || got.SyncState != SyncDirtyMeta || got.OrigPath != "Sub/created.txt" {
		t.Fatalf("unexpected rebound entry: %+v", got)
	}
	if _, err := store.GetByPath(ctx, "Sub/created.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected stale path Sub/created.txt to be absent, got err=%v", err)
	}
}

func TestMigrateLegacySchemaToCaseSensitive(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `
CREATE TABLE entries (
	item_id        TEXT PRIMARY KEY,
	parent_id      TEXT NOT NULL DEFAULT '',
	path           TEXT NOT NULL,
	path_lower     TEXT NOT NULL UNIQUE,
	dir_lower      TEXT NOT NULL,
	name           TEXT NOT NULL,
	is_dir         INTEGER NOT NULL,
	size           INTEGER NOT NULL DEFAULT 0,
	mod_time_ns    INTEGER NOT NULL,
	quick_xor_hash TEXT NOT NULL DEFAULT '',
	etag           TEXT NOT NULL DEFAULT '',
	sync_state     TEXT NOT NULL DEFAULT 'clean',
	remote_hash    TEXT NOT NULL DEFAULT '',
	remote_size    INTEGER NOT NULL DEFAULT 0,
	orig_path      TEXT NOT NULL DEFAULT '',
	orig_path_lower TEXT NOT NULL DEFAULT '',
	generation     INTEGER NOT NULL DEFAULT 1,
	perm_mode      INTEGER NOT NULL DEFAULT 0,
	perm_owner     TEXT NOT NULL DEFAULT '',
	perm_group     TEXT NOT NULL DEFAULT '',
	perm_updated_ns INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE pins (
	path_lower   TEXT PRIMARY KEY,
	path         TEXT NOT NULL,
	recursive    INTEGER NOT NULL DEFAULT 1,
	pinned_at_ns INTEGER NOT NULL
);
INSERT INTO entries (item_id, parent_id, path, path_lower, dir_lower, name, is_dir, size, mod_time_ns)
VALUES ('f1', 'root', 'Docs/Note.txt', 'docs/note.txt', 'docs', 'Note.txt', 0, 42, 1700000000000000000);
INSERT INTO pins (path_lower, path, recursive, pinned_at_ns)
VALUES ('docs', 'Docs', 1, 1700000000000000000);
`); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	_ = db.Close()

	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite migration failed: %v", err)
	}
	defer store.Close()

	e, err := store.GetByPath(ctx, "Docs/Note.txt")
	if err != nil || e.ItemID != "f1" || e.RemotePath != "Docs/Note.txt" {
		t.Fatalf("migrated entry mismatch: %+v err=%v", e, err)
	}
	if _, err := store.GetByPath(ctx, "docs/note.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected case-sensitive miss after migration, got err=%v", err)
	}
	direct, inherited, err := store.IsPinned(ctx, "Docs/Note.txt")
	if err != nil || direct || !inherited {
		t.Fatalf("expected inherited pin after migration, got direct=%v inherited=%v err=%v", direct, inherited, err)
	}
}

func TestDeleteAndTombstoneCoalesceMirrorConsistency(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-other", ParentID: "root", Path: "Other", Name: "Other", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-other-gone", ParentID: "d-other", Path: "Other/gone.txt", Name: "gone.txt", Size: 1, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-keep", ParentID: "root", Path: "Keep", Name: "Keep", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-keep", ParentID: "d-keep", Path: "Keep/file.txt", Name: "file.txt", Size: 1, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-tree", ParentID: "root", Path: "Tree", Name: "Tree", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-a", ParentID: "d-tree", Path: "Tree/a", Name: "a", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-a1", ParentID: "d-a", Path: "Tree/a/1.txt", Name: "1.txt", Size: 1, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-b", ParentID: "d-tree", Path: "Tree/b", Name: "b", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-b1", ParentID: "d-b", Path: "Tree/b/1.txt", Name: "1.txt", Size: 1, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-c", ParentID: "d-tree", Path: "Tree/c", Name: "c", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-c1", ParentID: "d-c", Path: "Tree/c/1.txt", Name: "1.txt", Size: 1, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// Delete unrelated file so tombstones remain non-empty throughout coalescing.
	if err := store.DeleteAndTombstone(ctx, "f-other-gone"); err != nil {
		t.Fatal(err)
	}
	// Delete files and subfolders under Tree, exercising coalescedTombs == true.
	for _, id := range []string{"f-a1", "f-b1", "f-c1", "d-a", "d-b", "d-c"} {
		if err := store.DeleteAndTombstone(ctx, id); err != nil {
			t.Fatalf("DeleteAndTombstone(%s): %v", id, err)
		}
	}
	// Rename Tree -> TreeMoved before deleting Tree to also exercise remoteLower != curRemLower.
	if _, err := store.RenameEntry(ctx, "d-tree", "root", "TreeMoved"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAndTombstone(ctx, "d-tree"); err != nil {
		t.Fatalf("DeleteAndTombstone(d-tree): %v", err)
	}

	tombs, err := store.ListTombstones(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tombs) != 2 {
		t.Fatalf("expected 2 tombstones (Other/gone.txt and Tree), got %d: %+v", len(tombs), tombs)
	}
	gotIDs := map[string]bool{tombs[0].ItemID: true, tombs[1].ItemID: true}
	if !gotIDs["f-other-gone"] || !gotIDs["d-tree"] {
		t.Fatalf("unexpected tombstone IDs: %+v", tombs)
	}

	// Verify RAM mirror agrees with SQLite for barrier and ancestor checks.
	if barrier, err := store.CheckTombstoneBarrier(ctx, "Tree/a/1.txt", "d-a", 1); err != nil || barrier != TombstoneAbortedByNewerDelete {
		t.Fatalf("expected Tree/a/1.txt aborted by ancestor tombstone Tree, got barrier=%v err=%v", barrier, err)
	}
	if barrier, err := store.CheckTombstoneBarrier(ctx, "Keep/file.txt", "d-keep", 1); err != nil || barrier != TombstoneNone {
		t.Fatalf("expected Keep/file.txt unblocked, got barrier=%v err=%v", barrier, err)
	}
	if barrier, err := store.CheckTombstoneBarrier(ctx, "Other/gone.txt", "d-other", 1); err != nil || barrier != TombstoneAbortedByNewerDelete {
		t.Fatalf("expected Other/gone.txt tombstone present, got barrier=%v err=%v", barrier, err)
	}
	if has, err := store.HasTombstoneAncestor(ctx, "Tree/a/1.txt", "d-a"); err != nil || !has {
		t.Fatalf("expected Tree/a/1.txt covered by coalesced Tree tombstone, got has=%v err=%v", has, err)
	}
}

func TestDeleteDirWithHiddenPermPreservesStatsAndReadCache(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Verify ownerOverridesSQL uses the dedicated partial index idx_entries_perm_owner.
	rows, err := store.readDB.QueryContext(ctx, "EXPLAIN QUERY PLAN "+ownerOverridesSQL)
	if err != nil {
		t.Fatal(err)
	}
	var plan strings.Builder
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		plan.WriteString(detail)
		plan.WriteByte('\n')
	}
	rows.Close()
	if !strings.Contains(plan.String(), "idx_entries_perm_owner") {
		t.Fatalf("expected ownerOverridesSQL to use idx_entries_perm_owner, got plan:\n%s", plan.String())
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-keep", ParentID: "root", Path: "Keep", Name: "Keep", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-keep", ParentID: "d-keep", Path: "Keep/file.txt", Name: "file.txt", Size: 10, ModTime: now, SyncState: SyncClean},
		{ItemID: "d-perm", ParentID: "root", Path: "DirWithPerm", Name: "DirWithPerm", IsDir: true, ModTime: now, SyncState: SyncClean},
		{ItemID: "f-perm", ParentID: "d-perm", Path: "DirWithPerm/.odmnt.perm", Name: ".odmnt.perm", Size: 40, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// Warm read cache and cache stats.
	if _, err := store.GetByPath(ctx, "Keep/file.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetCacheStats(ctx); err != nil {
		t.Fatal(err)
	}
	invBefore := store.ReadCacheStats().Invalidations
	store.statsCacheMu.Lock()
	fullGenBefore := store.statsFullGen
	store.statsCacheMu.Unlock()

	// Deleting DirWithPerm (containing only .odmnt.perm, no perm_owner override)
	// must NOT wipe the global read cache or force a full cache-stats rescan.
	if err := store.DeleteAndTombstone(ctx, "d-perm"); err != nil {
		t.Fatal(err)
	}
	if got := store.ReadCacheStats().Invalidations; got != invBefore {
		t.Fatalf("expected no full read-cache invalidation, before=%d after=%d", invBefore, got)
	}
	store.statsCacheMu.Lock()
	fullGenAfter := store.statsFullGen
	statsValidAfter := store.cacheStatsValid
	store.statsCacheMu.Unlock()
	if fullGenAfter != fullGenBefore || !statsValidAfter {
		t.Fatalf("expected statsFullGen unchanged and cacheStatsValid=true, before=%d after=%d valid=%v", fullGenBefore, fullGenAfter, statsValidAfter)
	}
	if got, err := store.GetByPath(ctx, "Keep/file.txt"); err != nil || got.ItemID != "f-keep" {
		t.Fatalf("expected Keep/file.txt still accessible, got %+v err=%v", got, err)
	}
}

func TestEvictableBlobsLRUUsesPartialIndexWithoutTempSort(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	rows, err := store.readDB.QueryContext(ctx, `EXPLAIN QUERY PLAN
SELECT b.item_id, b.blob_key, b.disk_size, b.quick_xor_hash, b.state, b.last_access_ns, b.updated_at_ns,
       e.item_id IS NOT NULL, COALESCE(e.path, ''), COALESCE(e.sync_state, ''), COALESCE(e.perm_owner, '')
FROM blobs b
LEFT JOIN entries e ON e.item_id = b.item_id
WHERE b.state IN ('hydrated', 'stale')
ORDER BY b.last_access_ns ASC`)
	if err != nil {
		t.Fatal(err)
	}
	var plan strings.Builder
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		plan.WriteString(detail)
		plan.WriteByte('\n')
	}
	rows.Close()
	planStr := plan.String()
	if !strings.Contains(planStr, "idx_blobs_evict_lru") {
		t.Fatalf("expected ListEvictableBlobsLRU to use idx_blobs_evict_lru, got plan:\n%s", planStr)
	}
	if strings.Contains(planStr, "USE TEMP B-TREE FOR ORDER BY") {
		t.Fatalf("expected ListEvictableBlobsLRU to avoid TEMP B-TREE sort, got plan:\n%s", planStr)
	}
}

func TestCollapseDisjointPins(t *testing.T) {
	// Root recursive pin collapses everything.
	disjoint, hasRoot := collapseDisjointPins([]PinRule{
		{Path: "Docs", Recursive: true},
		{Path: "", Recursive: true},
	})
	if !hasRoot || len(disjoint) != 0 {
		t.Fatalf("expected hasRoot=true disjoint=empty, got hasRoot=%v disjoint=%+v", hasRoot, disjoint)
	}

	// Overlapping ancestors, hyphen-vs-slash ASCII ordering ("a" < "a-c" < "a/b"),
	// exact-under-recursive, and duplicates must collapse cleanly.
	disjoint, hasRoot = collapseDisjointPins([]PinRule{
		{Path: "a", Recursive: true},
		{Path: "a", Recursive: false},
		{Path: "a", Recursive: true},
		{Path: "a-c", Recursive: true},
		{Path: "a/b", Recursive: true},
		{Path: "a/b/file.txt", Recursive: false},
		{Path: "a-c/sub", Recursive: false},
		{Path: "b/exact.txt", Recursive: false},
		{Path: "", Recursive: false},
	})
	if hasRoot {
		t.Fatalf("expected hasRoot=false")
	}
	want := []PinRule{
		{Path: "a", Recursive: true},
		{Path: "a-c", Recursive: true},
		{Path: "b/exact.txt", Recursive: false},
	}
	if len(disjoint) != len(want) {
		t.Fatalf("got %+v, want %+v", disjoint, want)
	}
	for i := range want {
		if disjoint[i] != want[i] {
			t.Fatalf("index %d: got %+v, want %+v", i, disjoint[i], want[i])
		}
	}
}

func TestCreateEntryWithBlobAtomic(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "dir-1", Path: "Docs", Name: "Docs", IsDir: true, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	entry := Entry{
		ItemID:       "pending:new-1",
		ParentID:     "dir-1",
		Path:         "Docs/hello.txt",
		Name:         "hello.txt",
		IsDir:        false,
		Size:         0,
		ModTime:      now,
		QuickXorHash: "emptyqxh",
		SyncState:    SyncDirtyNew,
		Generation:   1,
	}
	blob := BlobRecord{
		ItemID:       "pending:new-1",
		BlobKey:      "blob-key-1",
		DiskSize:     0,
		QuickXorHash: "emptyqxh",
		State:        BlobHydrated,
		LastAccess:   now,
		UpdatedAt:    now,
	}
	if err := store.CreateEntryWithBlob(ctx, entry, blob); err != nil {
		t.Fatalf("CreateEntryWithBlob: %v", err)
	}

	gotEntry, err := store.GetByID(ctx, entry.ItemID)
	if err != nil || gotEntry.Path != "Docs/hello.txt" {
		t.Fatalf("GetByID: got=%+v err=%v", gotEntry, err)
	}
	gotBlob, err := store.GetBlob(ctx, entry.ItemID)
	if err != nil || gotBlob.BlobKey != "blob-key-1" {
		t.Fatalf("GetBlob: got=%+v err=%v", gotBlob, err)
	}
	ce, cb, err := store.GetEntryWithBlobByID(ctx, entry.ItemID)
	if err != nil || ce == nil || cb == nil || cb.BlobKey != "blob-key-1" {
		t.Fatalf("GetEntryWithBlobByID: entry=%+v blob=%+v err=%v", ce, cb, err)
	}

	// FinalizeWriterClose updates cached entry size and blob DiskSize in place.
	if _, err := store.FinalizeWriterClose(ctx, entry.ItemID, 2048, now.Add(time.Second), true, false); err != nil {
		t.Fatalf("FinalizeWriterClose: %v", err)
	}
	ce, cb, err = store.GetEntryWithBlobByID(ctx, entry.ItemID)
	if err != nil || ce.Size != 2048 || cb == nil || cb.DiskSize != 2048 {
		t.Fatalf("expected updated cache (size=2048, disk=2048), got entry=%+v blob=%+v err=%v", ce, cb, err)
	}

	// UpdateEntryPermissions cache-warm fast path.
	upd, err := store.UpdateEntryPermissions(ctx, entry.ItemID, 0o755, "user", "group", now.Add(2*time.Second).UnixNano())
	if err != nil || upd.PermMode != 0o755 || upd.PermOwner != "user" {
		t.Fatalf("UpdateEntryPermissions: got=%+v err=%v", upd, err)
	}
	ce, err = store.GetByID(ctx, entry.ItemID)
	if err != nil || ce.PermMode != 0o755 || ce.PermOwner != "user" || ce.Size != 2048 {
		t.Fatalf("expected cached perms and size preserved, got=%+v err=%v", ce, err)
	}
}

func TestPermModeSpecialKindRoundTrip(t *testing.T) {
	fifoInherited := WithSpecialKind(0, KindFIFO)
	if KindOfPermMode(fifoInherited) != KindFIFO {
		t.Fatalf("expected KindFIFO, got %v", KindOfPermMode(fifoInherited))
	}
	if m, explicit := DecodeExplicitPermMode(fifoInherited); explicit || m != 0 {
		t.Fatalf("expected kind-only PermMode not explicit, got (%o, %v)", m, explicit)
	}

	sockExplicit := WithSpecialKind(EncodeExplicitPermMode(0o750), KindSocket)
	if KindOfPermMode(sockExplicit) != KindSocket {
		t.Fatalf("expected KindSocket, got %v", KindOfPermMode(sockExplicit))
	}
	if m, explicit := DecodeExplicitPermMode(sockExplicit); !explicit || m != 0o750 {
		t.Fatalf("expected (0750, true), got (%o, %v)", m, explicit)
	}

	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "f-fifo", Path: "pipe.fifo", Name: "pipe.fifo", ModTime: now, SyncState: SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "f-fifo", fifoInherited, "", "", now.UnixNano()); err != nil {
		t.Fatal(err)
	}
	got, err := store.GetByID(ctx, "f-fifo")
	if err != nil {
		t.Fatal(err)
	}
	if got.Kind() != KindFIFO {
		t.Fatalf("expected persisted KindFIFO, got %v (raw=%#x)", got.Kind(), got.PermMode)
	}
	if _, explicit := got.ExplicitMode(); explicit {
		t.Fatalf("expected inherited mode for kind-only FIFO, got raw=%#x", got.PermMode)
	}
	ovs, err := store.ListPermissionOverrides(ctx)
	if err != nil || len(ovs) != 1 || KindOfPermMode(ovs[0].PermMode) != KindFIFO {
		t.Fatalf("expected KindFIFO in ListPermissionOverrides, got %+v err=%v", ovs, err)
	}
}

func TestRebindItemIDRefusesToClobberReplacementWhenOldDeleted(t *testing.T) {
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:old", Path: "doc.txt", Name: "doc.txt", Size: 10, ModTime: now, SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}
	// Simulate os.replace displacing pending:old with pending:new at doc.txt.
	if err := store.DeleteByID(ctx, "pending:old"); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "pending:new", Path: "doc.txt", Name: "doc.txt", Size: 20, ModTime: now.Add(time.Second), SyncState: SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}

	err = store.RebindItemID(ctx, "pending:old", Entry{
		ItemID:    "drive#old",
		Path:      "doc.txt",
		Name:      "doc.txt",
		Size:      10,
		ModTime:   now,
		SyncState: SyncClean,
	})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound when oldItemID was deleted/displaced, got %v", err)
	}

	got, err := store.GetByPath(ctx, "doc.txt")
	if err != nil {
		t.Fatalf("GetByPath(doc.txt): %v", err)
	}
	if got.ItemID != "pending:new" || got.Size != 20 {
		t.Fatalf("replacement entry was clobbered: got %+v", got)
	}
}
