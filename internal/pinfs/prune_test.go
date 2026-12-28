package pinfs

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/pkg/ipc"
	"github.com/SlugZero/odmount/test/mockremote"
)

func TestPruneRemoteSuppressed(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 0)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od-prune", true)
	pfs, err := New(ctx, Config{
		Name:           "od-prune",
		Store:          store,
		Cache:          cache,
		Upstream:       remote,
		Online:         true,
		WriteBack:      -1,
		DefaultUID:     1000,
		DefaultGID:     1000,
		HasExplicitIDs: true,
		SyncRootFiles:  false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)

	// Seed remote files:
	// - .odignore (must never be pruned)
	// - app/keep.py (normal synced file, must never be pruned)
	// - app/__pycache__/cached.pyc (ignored, cached locally)
	// - app/__pycache__/uncached.pyc (ignored, remote-only)
	// - app/root_secret.txt (root-owned, cached locally)
	// - app/root_uncached.txt (root-owned, remote-only)
	ignBytes := []byte("__pycache__/\n*.pyc\n")
	seedID := func(relPath string, data []byte) string {
		id, _ := remote.SeedFile(relPath, data, now)
		return id
	}
	ignID := seedID(".odignore", ignBytes)
	keepID := seedID("app/keep.py", []byte("print(1)"))
	pycCachedID := seedID("app/__pycache__/cached.pyc", []byte("cached-pyc"))
	pycUncachedID := seedID("app/__pycache__/uncached.pyc", []byte("uncached-pyc"))
	rootCachedID := seedID("app/root_secret.txt", []byte("secret-data"))
	rootUncachedID := seedID("app/root_uncached.txt", []byte("root-remote"))

	if _, err := cache.PutStream(ctx, ignID, bytes.NewReader(ignBytes), int64(len(ignBytes)), ""); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.PutStream(ctx, pycCachedID, bytes.NewReader([]byte("cached-pyc")), 10, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.PutStream(ctx, rootCachedID, bytes.NewReader([]byte("secret-data")), 11, ""); err != nil {
		t.Fatal(err)
	}

	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: ignID, Path: ".odignore", Name: ".odignore", Size: int64(len(ignBytes)), ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "d-app", Path: "app", Name: "app", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: keepID, ParentID: "d-app", Path: "app/keep.py", Name: "keep.py", Size: 8, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "d-pyc", ParentID: "d-app", Path: "app/__pycache__", Name: "__pycache__", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: pycCachedID, ParentID: "d-pyc", Path: "app/__pycache__/cached.pyc", Name: "cached.pyc", Size: 10, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: pycUncachedID, ParentID: "d-pyc", Path: "app/__pycache__/uncached.pyc", Name: "uncached.pyc", Size: 12, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: rootCachedID, ParentID: "d-app", Path: "app/root_secret.txt", Name: "root_secret.txt", Size: 11, ModTime: now, SyncState: metadb.SyncClean, PermOwner: "root", PermUpdatedNs: now.UnixNano()},
		{ItemID: rootUncachedID, ParentID: "d-app", Path: "app/root_uncached.txt", Name: "root_uncached.txt", Size: 11, ModTime: now, SyncState: metadb.SyncClean, PermOwner: "root", PermUpdatedNs: now.UnixNano()},
	}); err != nil {
		t.Fatal(err)
	}
	if err := pfs.ReloadIgnoreCache(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. Dry-run by default: matches 4 files (2 cached, 2 uncached), deletes nothing.
	//    d-pyc is NOT included because uncached.pyc is skipped without IncludeUncached.
	dry, err := pfs.PruneRemoteSuppressed(ctx, ipc.PruneRemoteRequest{Apply: false})
	if err != nil {
		t.Fatalf("dry-run PruneRemoteSuppressed: %v", err)
	}
	if dry.Applied {
		t.Fatal("expected Applied=false for dry-run")
	}
	if dry.MatchedCount != 4 || dry.CachedCount != 2 || dry.UncachedCount != 2 || dry.SkippedUncached != 2 {
		t.Fatalf("unexpected dry-run summary: %+v", dry)
	}
	if _, err := remote.NewObject(ctx, "app/__pycache__/cached.pyc"); err != nil {
		t.Fatalf("dry-run must not delete remote cached.pyc: %v", err)
	}

	// 2. Offline Apply returns ENETUNREACH.
	pfs.SetOnline(false)
	if _, err := pfs.PruneRemoteSuppressed(ctx, ipc.PruneRemoteRequest{Apply: true}); !errors.Is(err, syscall.ENETUNREACH) {
		t.Fatalf("expected ENETUNREACH on offline apply, got %v", err)
	}
	pfs.SetOnline(true)

	// 3. Apply --only root (without IncludeUncached): deletes root_secret.txt remotely, keeps local: copy,
	//    skips root_uncached.txt, leaves ignored files untouched.
	resRoot, err := pfs.PruneRemoteSuppressed(ctx, ipc.PruneRemoteRequest{Only: "root", Apply: true})
	if err != nil {
		t.Fatalf("apply root: %v", err)
	}
	if resRoot.DeletedFiles != 1 || resRoot.KeptLocalFiles != 1 || resRoot.SkippedUncached != 1 || resRoot.ErrorCount != 0 {
		t.Fatalf("unexpected root apply summary: %+v", resRoot)
	}
	if _, err := remote.NewObject(ctx, "app/root_secret.txt"); err == nil {
		t.Fatal("expected app/root_secret.txt deleted remotely")
	}
	if _, err := remote.NewObject(ctx, "app/root_uncached.txt"); err != nil {
		t.Fatalf("expected uncached app/root_uncached.txt preserved remotely: %v", err)
	}
	localRoot, err := store.GetByPath(ctx, "app/root_secret.txt")
	if err != nil {
		t.Fatalf("expected app/root_secret.txt still in metadb: %v", err)
	}
	if !strings.HasPrefix(localRoot.ItemID, blobcache.LocalItemPrefix) || localRoot.SyncState != metadb.SyncClean {
		t.Fatalf("expected rebound local: SyncClean entry, got id=%q state=%q", localRoot.ItemID, localRoot.SyncState)
	}
	if !cache.HasValidBlob(ctx, localRoot.ItemID, "") {
		t.Fatal("expected local blob preserved after rebind to local:")
	}

	// 4. Apply --only ignored --include-uncached: deletes both cached.pyc (kept local:) and uncached.pyc (removed),
	//    rebinds __pycache__ dir to local: because cached.pyc lives inside it, and keeps .odignore / keep.py intact.
	resIgn, err := pfs.PruneRemoteSuppressed(ctx, ipc.PruneRemoteRequest{Only: "ignored", IncludeUncached: true, Apply: true})
	if err != nil {
		t.Fatalf("apply ignored: %v", err)
	}
	if resIgn.DeletedFiles != 2 || resIgn.KeptLocalFiles != 1 || resIgn.DeletedDirs != 1 || resIgn.ErrorCount != 0 {
		t.Fatalf("unexpected ignored apply summary: %+v", resIgn)
	}
	if _, err := remote.NewObject(ctx, "app/__pycache__/cached.pyc"); err == nil {
		t.Fatal("expected app/__pycache__/cached.pyc deleted remotely")
	}
	if _, err := remote.NewObject(ctx, "app/__pycache__/uncached.pyc"); err == nil {
		t.Fatal("expected app/__pycache__/uncached.pyc deleted remotely")
	}
	if _, err := store.GetByPath(ctx, "app/__pycache__/uncached.pyc"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected uncached.pyc removed from metadb, got err=%v", err)
	}
	localPyc, err := store.GetByPath(ctx, "app/__pycache__/cached.pyc")
	if err != nil || !strings.HasPrefix(localPyc.ItemID, blobcache.LocalItemPrefix) {
		t.Fatalf("expected cached.pyc rebound to local:, got entry=%+v err=%v", localPyc, err)
	}
	localPycDir, err := store.GetByPath(ctx, "app/__pycache__")
	if err != nil || !strings.HasPrefix(localPycDir.ItemID, blobcache.LocalItemPrefix) {
		t.Fatalf("expected __pycache__ rebound to local:, got entry=%+v err=%v", localPycDir, err)
	}
	if _, err := remote.NewObject(ctx, ".odignore"); err != nil {
		t.Fatalf("expected .odignore preserved remotely: %v", err)
	}
	if _, err := remote.NewObject(ctx, "app/keep.py"); err != nil {
		t.Fatalf("expected app/keep.py preserved remotely: %v", err)
	}

	// 5. Reject combining Detach and IncludeUncached.
	if _, err := pfs.PruneRemoteSuppressed(ctx, ipc.PruneRemoteRequest{Detach: true, IncludeUncached: true, Apply: true}); err == nil {
		t.Fatal("expected error when combining Detach and IncludeUncached")
	}

	// 6. Apply --only root --detach: downloads uncached app/root_uncached.txt first,
	//    deletes remote copy, and rebinds to local: SyncClean with valid local blob.
	detDry, err := pfs.PruneRemoteSuppressed(ctx, ipc.PruneRemoteRequest{Only: "root", Detach: true, Apply: false})
	if err != nil {
		t.Fatalf("detach dry-run: %v", err)
	}
	if len(detDry.Items) != 1 || detDry.Items[0].Action != "detach_remote" {
		t.Fatalf("expected 1 detach_remote item in dry-run, got %+v", detDry.Items)
	}
	detRes, err := pfs.PruneRemoteSuppressed(ctx, ipc.PruneRemoteRequest{Only: "root", Detach: true, Apply: true})
	if err != nil {
		t.Fatalf("detach apply: %v", err)
	}
	if detRes.HydratedFiles != 1 || detRes.DeletedFiles != 1 || detRes.KeptLocalFiles != 1 || detRes.ErrorCount != 0 {
		t.Fatalf("unexpected detach apply summary: %+v", detRes)
	}
	if _, err := remote.NewObject(ctx, "app/root_uncached.txt"); err == nil {
		t.Fatal("expected app/root_uncached.txt deleted remotely after detach")
	}
	detached, err := store.GetByPath(ctx, "app/root_uncached.txt")
	if err != nil || !strings.HasPrefix(detached.ItemID, blobcache.LocalItemPrefix) || detached.SyncState != metadb.SyncClean {
		t.Fatalf("expected detached local: SyncClean entry, got entry=%+v err=%v", detached, err)
	}
	if !cache.HasValidBlob(ctx, detached.ItemID, "") {
		t.Fatal("expected downloaded local blob preserved after detach")
	}
}

func TestPruneRemotePureDirPurgeAndProgress(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 0)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od-prune-prog", true)
	pfs, err := New(ctx, Config{
		Name:      "od-prune-prog",
		Store:     store,
		Cache:     cache,
		Upstream:  remote,
		Online:    true,
		WriteBack: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	ignBytes := []byte("__pycache__/\n")
	ignID, _ := remote.SeedFile(".odignore", ignBytes, now)
	idA, _ := remote.SeedFile("pure/__pycache__/a.pyc", []byte("aaa"), now)
	idB, _ := remote.SeedFile("pure/__pycache__/b.pyc", []byte("bbbb"), now)
	idKeep, _ := remote.SeedFile("pure/keep.py", []byte("ok"), now)

	if _, err := cache.PutStream(ctx, ignID, bytes.NewReader(ignBytes), int64(len(ignBytes)), ""); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: ignID, Path: ".odignore", Name: ".odignore", Size: int64(len(ignBytes)), ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "d-pure", Path: "pure", Name: "pure", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: idKeep, ParentID: "d-pure", Path: "pure/keep.py", Name: "keep.py", Size: 2, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "d-pyc", ParentID: "d-pure", Path: "pure/__pycache__", Name: "__pycache__", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: idA, ParentID: "d-pyc", Path: "pure/__pycache__/a.pyc", Name: "a.pyc", Size: 3, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: idB, ParentID: "d-pyc", Path: "pure/__pycache__/b.pyc", Name: "b.pyc", Size: 4, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := pfs.ReloadIgnoreCache(ctx); err != nil {
		t.Fatal(err)
	}

	var events []struct {
		done, total int
		path        string
		isDir       bool
		action      string
	}
	res, err := pfs.PruneRemoteSuppressedWithProgress(ctx, ipc.PruneRemoteRequest{
		Only:            "ignored",
		IncludeUncached: true,
		Apply:           true,
	}, func(it ipc.PruneRemoteItem, done, total int) {
		events = append(events, struct {
			done, total int
			path        string
			isDir       bool
			action      string
		}{done, total, it.Path, it.IsDir, it.Action})
	})
	if err != nil {
		t.Fatalf("PruneRemoteSuppressedWithProgress: %v", err)
	}
	if res.DeletedDirs != 1 || res.DeletedFiles != 2 || res.MatchedBytes != 7 || res.ErrorCount != 0 {
		t.Fatalf("unexpected summary: %+v", res)
	}
	if len(events) != 1 || events[0].done != 1 || events[0].total != 1 || !events[0].isDir || events[0].path != "pure/__pycache__" || events[0].action != "deleted" {
		t.Fatalf("expected single pure-dir Purge progress event, got %+v", events)
	}
	if _, err := remote.NewObject(ctx, "pure/__pycache__/a.pyc"); err == nil {
		t.Fatal("expected pure/__pycache__/a.pyc deleted remotely")
	}
	if _, err := remote.NewObject(ctx, "pure/__pycache__/b.pyc"); err == nil {
		t.Fatal("expected pure/__pycache__/b.pyc deleted remotely")
	}
	if _, err := remote.NewObject(ctx, "pure/keep.py"); err != nil {
		t.Fatalf("expected pure/keep.py preserved remotely: %v", err)
	}
	if _, err := store.GetByPath(ctx, "pure/__pycache__"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected pure/__pycache__ deleted from metadb, got %v", err)
	}
	if _, err := store.GetByPath(ctx, "pure/__pycache__/a.pyc"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected pure/__pycache__/a.pyc deleted from metadb, got %v", err)
	}
}
