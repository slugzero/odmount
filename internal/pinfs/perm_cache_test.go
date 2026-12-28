package pinfs

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/test/mockremote"
)

type countingPermStore struct {
	metadb.Store
	listCalls   atomic.Int64
	updateCalls atomic.Int64
}

func (c *countingPermStore) ListPermissionOverrides(ctx context.Context) ([]metadb.PermOverride, error) {
	c.listCalls.Add(1)
	return c.Store.ListPermissionOverrides(ctx)
}

func (c *countingPermStore) UpdateEntryPermissions(ctx context.Context, itemID string, permMode uint32, permOwner, permGroup string, updatedAtNs int64) (*metadb.Entry, error) {
	c.updateCalls.Add(1)
	return c.Store.UpdateEntryPermissions(ctx, itemID, permMode, permOwner, permGroup, updatedAtNs)
}

func assertPermMatchesReload(t *testing.T, ctx context.Context, pfs *Fs, label string, paths ...string) {
	t.Helper()
	type snap struct {
		mode  uint32
		owner string
		group string
	}
	before := make(map[string]snap, len(paths))
	for _, p := range paths {
		isDir := false
		if e, err := pfs.store.GetByPath(ctx, p); err == nil && e != nil {
			isDir = e.IsDir
		}
		eff := pfs.ResolvePermissions(p, isDir, nil)
		before[p] = snap{mode: eff.Mode, owner: eff.Owner, group: eff.Group}
	}
	beforeRoot := pfs.hasAnyRootOverrideInRAM()

	if err := pfs.ReloadPermCache(ctx); err != nil {
		t.Fatalf("%s: ReloadPermCache: %v", label, err)
	}
	afterRoot := pfs.hasAnyRootOverrideInRAM()
	if beforeRoot != afterRoot {
		t.Fatalf("%s: hasAnyRootOverrideInRAM mismatch: incremental=%v reload=%v", label, beforeRoot, afterRoot)
	}
	for _, p := range paths {
		isDir := false
		if e, err := pfs.store.GetByPath(ctx, p); err == nil && e != nil {
			isDir = e.IsDir
		}
		eff := pfs.ResolvePermissions(p, isDir, nil)
		after := snap{mode: eff.Mode, owner: eff.Owner, group: eff.Group}
		if before[p] != after {
			t.Fatalf("%s: ResolvePermissions(%q) mismatch: incremental=%+v reload=%+v", label, p, before[p], after)
		}
	}
}

func TestIncrementalPermCacheAvoidsFullReloads(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()
	cs := &countingPermStore{Store: rawStore}

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), cs, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("onedrive", true)
	pfs, err := New(ctx, Config{
		Name:           "onedrive",
		Store:          cs,
		Cache:          cache,
		Upstream:       remote,
		Online:         false,
		Bootstrapped:   true,
		DefaultUID:     1000,
		DefaultGID:     1000,
		HasExplicitIDs: true,
		AllowOther:     true,
		DeleteDelay:    time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	check := func(label string, paths ...string) {
		t.Helper()
		if got := cs.listCalls.Load(); got != 0 {
			t.Fatalf("%s: expected 0 ListPermissionOverrides calls after startup, got %d", label, got)
		}
		assertPermMatchesReload(t, ctx, pfs, label, paths...)
		cs.listCalls.Store(0)
	}

	cs.listCalls.Store(0)
	cs.updateCalls.Store(0)

	// 1. Dir ChmodEntry & ChownEntry.
	projDir, err := pfs.MkdirLocal(ctx, "Proj")
	if err != nil {
		t.Fatal(err)
	}
	subDir, err := pfs.MkdirLocal(ctx, "Proj/Sub")
	if err != nil {
		t.Fatal(err)
	}
	script := writeDirtyLocalFile(t, ctx, pfs, "Proj/Sub/run.sh", []byte("#!/bin/sh\n"))
	plain := writeDirtyLocalFile(t, ctx, pfs, "Proj/plain.txt", []byte("hi"))

	// No-op chmod/chown on default entries must not write to SQLite.
	defaultUID, defaultGID := uint32(1000), uint32(1000)
	if _, err := pfs.ChmodEntry(ctx, plain.ItemID, DefaultBaseFileMode); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChmodEntry(ctx, subDir.ItemID, DefaultBaseDirMode); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChownEntry(ctx, plain.ItemID, &defaultUID, &defaultGID); err != nil {
		t.Fatal(err)
	}
	if got := cs.updateCalls.Load(); got != 0 {
		t.Fatalf("expected 0 UpdateEntryPermissions calls on no-op chmod/chown, got %d", got)
	}
	if ov, err := rawStore.ListPermissionOverrides(ctx); err != nil || len(ov) != 0 {
		t.Fatalf("expected 0 overrides after no-op chmod/chown, got %+v err=%v", ov, err)
	}

	rootUID := uint32(0)
	if _, err := pfs.ChmodEntry(ctx, projDir.ItemID, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChownEntry(ctx, projDir.ItemID, &rootUID, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChmodEntry(ctx, script.ItemID, 0o755); err != nil {
		t.Fatal(err)
	}
	check("dir chmod+chown+script", "Proj", "Proj/Sub", "Proj/Sub/run.sh", "Proj/plain.txt")

	// Reverting an overridden file back to inherited must still persist an LWW revert tombstone.
	if _, err := pfs.ChmodEntry(ctx, script.ItemID, 0o600); err != nil {
		t.Fatal(err)
	}
	gotScript, err := rawStore.GetByID(ctx, script.ItemID)
	if err != nil {
		t.Fatal(err)
	}
	if gotScript.PermMode != 0 || gotScript.PermUpdatedNs == 0 {
		t.Fatalf("expected LWW revert tombstone (PermMode=0, PermUpdatedNs>0), got %+v", gotScript)
	}
	check("script revert tombstone", "Proj", "Proj/Sub", "Proj/Sub/run.sh")

	// 2. Dir rename (including nested overrides) & case-only rename.
	if _, err := pfs.RenameEntryAsync(ctx, "Proj", "ProjMoved"); err != nil {
		t.Fatal(err)
	}
	check("dir rename", "Proj", "ProjMoved", "ProjMoved/Sub", "ProjMoved/Sub/run.sh", "ProjMoved/plain.txt")

	if _, err := pfs.RenameEntryAsync(ctx, "ProjMoved", "projmoved"); err != nil {
		t.Fatal(err)
	}
	check("dir case-only rename", "ProjMoved", "projmoved", "projmoved/Sub/run.sh")

	// 3. File rename & overwrite of an overridden target.
	target := writeDirtyLocalFile(t, ctx, pfs, "other.sh", []byte("x"))
	if _, err := pfs.ChmodEntry(ctx, target.ItemID, 0o751); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.RenameEntryAsync(ctx, "projmoved/Sub/run.sh", "projmoved/Sub/renamed.sh"); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.RenameEntryAsync(ctx, "projmoved/plain.txt", "other.sh"); err != nil {
		t.Fatal(err)
	}
	check("file rename+overwrite", "projmoved/Sub/run.sh", "projmoved/Sub/renamed.sh", "projmoved/plain.txt", "other.sh")

	// 4. Remote .odmnt.perm reconcile, pending perm apply, and remote .odmnt.perm delete.
	pfs.SetOnline(true)
	now := time.Now().UTC()
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d-rem", Path: "Rem", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-rem1", ParentID: "d-rem", Path: "Rem/a.sh", Name: "a.sh", Size: 5, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	pfBytes, err := MarshalPermFile(PermFile{
		Version: 1,
		Self:    &PermRule{Mode: "0750", UpdatedAt: now.UnixNano()},
		Entries: map[string]PermRule{
			"a.sh": {Mode: "0755", UpdatedAt: now.UnixNano()},
			"b.sh": {Mode: "0700", UpdatedAt: now.UnixNano()},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	remote.SeedFile("Rem/.odmnt.perm", pfBytes, now)
	if err := pfs.ReconcileRemotePermFile(ctx, metadb.Entry{
		ItemID:    "f-rem-perm",
		ParentID:  "d-rem",
		Path:      "Rem/.odmnt.perm",
		Name:      PermMetaFileName,
		Size:      int64(len(pfBytes)),
		ModTime:   now,
		SyncState: metadb.SyncClean,
	}); err != nil {
		t.Fatal(err)
	}
	check("ReconcileRemotePermFile", "Rem", "Rem/a.sh", "Rem/b.sh")

	lateEntry := metadb.Entry{ItemID: "f-rem2", ParentID: "d-rem", Path: "Rem/b.sh", Name: "b.sh", Size: 5, ModTime: now, SyncState: metadb.SyncClean}
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{lateEntry}); err != nil {
		t.Fatal(err)
	}
	pfs.ApplyPendingPermForNewEntries(ctx, []metadb.Entry{lateEntry})
	check("ApplyPendingPermForNewEntries", "Rem", "Rem/a.sh", "Rem/b.sh")

	pfs.HandleRemotePermFileDeleted(ctx, "Rem/.odmnt.perm")
	check("HandleRemotePermFileDeleted", "Rem", "Rem/a.sh", "Rem/b.sh")

	// 5. RemoveEntryAsync & RmDir.
	pfs.SetOnline(false)
	remFile, err := rawStore.GetByPath(ctx, "Rem/a.sh")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChmodEntry(ctx, remFile.ItemID, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := pfs.RemoveEntryAsync(ctx, remFile.ItemID); err != nil {
		t.Fatal(err)
	}
	check("RemoveEntryAsync", "Rem/a.sh")

	if err := pfs.Purge(ctx, "projmoved"); err != nil {
		t.Fatal(err)
	}
	check("Purge dir", "projmoved", "projmoved/Sub", "projmoved/Sub/renamed.sh")

	emptyPriv, err := pfs.MkdirLocal(ctx, "EmptyPriv")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChmodEntry(ctx, emptyPriv.ItemID, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := pfs.Rmdir(ctx, "EmptyPriv"); err != nil {
		t.Fatal(err)
	}
	check("Rmdir", "EmptyPriv")
}

func TestPermDirCountFastPathDeleteAndRenameSubtree(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), rawStore, 0)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := New(ctx, Config{
		Name:   "test",
		Store:  rawStore,
		Cache:  cache,
		Online: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	pfs.putPermCacheEntry(metadb.Entry{Path: "A/sub/f.txt", PermMode: metadb.EncodeExplicitPermMode(0o755), PermUpdatedNs: now.UnixNano()})
	pfs.putPermCacheEntry(metadb.Entry{Path: "B/dir", IsDir: true, PermMode: metadb.EncodeExplicitPermMode(0o700), PermUpdatedNs: now.UnixNano()})
	pfs.putPermCacheEntry(metadb.Entry{Path: "Keep/x.txt", PermMode: metadb.EncodeExplicitPermMode(0o600), PermUpdatedNs: now.UnixNano()})

	checkCount := func(label string, dir string, want int) {
		t.Helper()
		pfs.permMu.RLock()
		got := pfs.permDirCount[dir]
		pfs.permMu.RUnlock()
		if got != want {
			t.Fatalf("%s: permDirCount[%q] = %d, want %d", label, dir, got, want)
		}
	}

	checkCount("init", "A", 1)
	checkCount("init", "A/sub", 1)
	checkCount("init", "B", 1)
	checkCount("init", "Keep", 1)

	// Re-updating an existing key must not double-count ancestors.
	pfs.putPermCacheEntry(metadb.Entry{Path: "A/sub/f.txt", PermMode: metadb.EncodeExplicitPermMode(0o700), PermUpdatedNs: now.UnixNano() + 1})
	checkCount("update", "A", 1)
	checkCount("update", "A/sub", 1)

	// Deleting an override-free directory (O(1) path) leaves everything else intact.
	pfs.deletePermCacheSubtree("EmptyDir")
	checkCount("delete EmptyDir", "Keep", 1)

	// Deleting B/dir (no descendant overrides) removes B/dir and decrements B to 0.
	pfs.deletePermCacheSubtree("B/dir")
	checkCount("delete B/dir", "B", 0)
	pfs.permMu.RLock()
	_, bExists := pfs.permMap["B/dir"]
	pfs.permMu.RUnlock()
	if bExists {
		t.Fatalf("expected B/dir removed from permMap")
	}

	// Renaming A -> A2 moves descendant overrides and updates permDirCount.
	pfs.renamePermCacheSubtree("A", "A2")
	checkCount("rename A->A2", "A", 0)
	checkCount("rename A->A2", "A2", 1)
	checkCount("rename A->A2", "A2/sub", 1)

	// Deleting non-empty subtree A2 removes A2/sub/f.txt and clears counts.
	pfs.deletePermCacheSubtree("A2")
	checkCount("delete A2", "A2", 0)
	checkCount("delete A2", "A2/sub", 0)
	checkCount("delete A2", "Keep", 1)

	// Single-file delete decrements Keep to 0.
	pfs.deletePermCachePath("Keep/x.txt")
	checkCount("delete Keep/x.txt", "Keep", 0)

	// ReloadPermCache rebuilds permDirCount from SQLite.
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d-rel", Path: "Rel", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-rel", ParentID: "d-rel", Path: "Rel/a.txt", Name: "a.txt", Size: 1, ModTime: now, SyncState: metadb.SyncClean, PermMode: metadb.EncodeExplicitPermMode(0o755), PermUpdatedNs: now.UnixNano()},
	}); err != nil {
		t.Fatal(err)
	}
	if err := pfs.ReloadPermCache(ctx); err != nil {
		t.Fatal(err)
	}
	checkCount("reload", "Rel", 1)
}

func TestPermSpecialFileFIFOAndLocalSocket(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od-special", true)
	pfs, err := New(ctx, Config{
		Name:         "od-special",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	// 1. Unknown and "socket" types must be sanitized away when unmarshaling remote JSON.
	parsed, err := UnmarshalPermFile([]byte(`{
		"version": 1,
		"entries": {
			"p.fifo": {"type": "fifo", "updated_at": 100},
			"s.sock": {"type": "socket", "updated_at": 100},
			"b.dev":  {"type": "blockdev", "updated_at": 100}
		}
	}`))
	if err != nil {
		t.Fatalf("UnmarshalPermFile: %v", err)
	}
	if parsed.Entries["p.fifo"].Type != "fifo" || parsed.Entries["p.fifo"].IsAllInherited() {
		t.Fatalf("expected p.fifo type=fifo active rule, got %+v", parsed.Entries["p.fifo"])
	}
	if parsed.Entries["s.sock"].Type != "" || !parsed.Entries["s.sock"].Inherit {
		t.Fatalf("expected s.sock type sanitized to inherit, got %+v", parsed.Entries["s.sock"])
	}
	if parsed.Entries["b.dev"].Type != "" || !parsed.Entries["b.dev"].Inherit {
		t.Fatalf("expected b.dev type sanitized to inherit, got %+v", parsed.Entries["b.dev"])
	}

	// 2. FIFO entry with inherited mode emits type="fifo" in .odmnt.perm, and chmod/chown preserve kind.
	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "dir-sp", Path: "Special", Name: "Special", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-fifo", ParentID: "dir-sp", Path: "Special/pipe.fifo", Name: "pipe.fifo", Size: 0, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	marked, err := pfs.MarkSpecialKind(ctx, "f-fifo", metadb.KindFIFO)
	if err != nil || marked.Kind() != metadb.KindFIFO {
		t.Fatalf("MarkSpecialKind: got=%+v err=%v", marked, err)
	}
	chmodded, err := pfs.ChmodEntry(ctx, "f-fifo", 0o640)
	if err != nil || chmodded.Kind() != metadb.KindFIFO {
		t.Fatalf("expected ChmodEntry to preserve KindFIFO, got=%+v err=%v", chmodded, err)
	}
	if m, exp := chmodded.ExplicitMode(); !exp || m != 0o640 {
		t.Fatalf("expected explicit 0640 after chmod, got (%o, %v)", m, exp)
	}

	// 3. Local socket is local-only, SyncClean, omitted from .odmnt.perm and dirty queue,
	//    and never reset when remote .odmnt.perm is deleted.
	sock, err := pfs.CreateLocalSocket(ctx, "Special/app.sock", 0o755, 0, 0, false)
	if err != nil {
		t.Fatalf("CreateLocalSocket: %v", err)
	}
	if !IsLocalEntry(*sock) || sock.SyncState != metadb.SyncClean || sock.Kind() != metadb.KindSocket {
		t.Fatalf("unexpected socket entry: %+v", sock)
	}

	pf, err := pfs.buildLocalPermFile(ctx, "Special", true)
	if err != nil {
		t.Fatalf("buildLocalPermFile: %v", err)
	}
	if pf.Entries["pipe.fifo"].Type != "fifo" {
		t.Fatalf("expected pipe.fifo type=fifo in .odmnt.perm, got %+v", pf.Entries)
	}
	if _, hasSock := pf.Entries["app.sock"]; hasSock {
		t.Fatalf("did not expect local socket app.sock in .odmnt.perm: %+v", pf.Entries)
	}
	dirty, err := store.ListDirtyEntries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range dirty {
		if d.ItemID == sock.ItemID {
			t.Fatalf("local socket must never be queued in dirty entries: %+v", d)
		}
	}

	pfs.HandleRemotePermFileDeleted(ctx, "Special/"+PermMetaFileName)
	sockAfter, err := store.GetByID(ctx, sock.ItemID)
	if err != nil || sockAfter.Kind() != metadb.KindSocket {
		t.Fatalf("expected local socket preserved on remote .odmnt.perm delete, got %+v err=%v", sockAfter, err)
	}
}
