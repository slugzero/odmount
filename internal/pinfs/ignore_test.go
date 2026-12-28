package pinfs

import (
	"bytes"
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/test/mockremote"
)

func TestParseAndMatchIgnoreRules(t *testing.T) {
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
	pfs, err := New(ctx, Config{Name: "od", Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	rootRules := `
# comment line
   
__pycache__/
*.pyc
!keep.pyc
.~lock.*
/build
src/*.tmp
**/cache/**
a/**/b
\#hashfile
\!bangfile
trailing\ 
*
`
	// Write a first set without trailing '*' for normal rule tests.
	normalRules := `
# comment line
   
__pycache__/
*.pyc
!keep.pyc
.~lock.*
/build
src/*.tmp
**/cache/**
a/**/b
\#hashfile
\!bangfile
trailing 
`
	putTestFile := func(relPath string, data []byte) metadb.Entry {
		t.Helper()
		obj, err := pfs.Put(ctx, bytes.NewReader(data), &staticObjectInfo{
			remote:  relPath,
			size:    int64(len(data)),
			modTime: time.Now().UTC(),
		})
		if err != nil {
			t.Fatalf("Put(%s): %v", relPath, err)
		}
		return obj.(*Object).entry
	}

	putTestFile(".odignore", []byte(normalRules))
	putTestFile("sub/.odignore", []byte("!important.pyc\nlocalonly.txt\n"))

	cases := []struct {
		path  string
		isDir bool
		want  bool
	}{
		{"__pycache__", true, true},
		{"__pycache__", false, false},
		{"proj/__pycache__/mod.cpython-312.pyc", false, true},
		{"proj/__pycache__/data.txt", false, true},
		{"foo.pyc", false, true},
		{"proj/bar.pyc", false, true},
		{"keep.pyc", false, false},
		{"proj/keep.pyc", false, false},
		{".~lock.doc.odt#", false, true},
		{"build", false, true},
		{"build", true, true},
		{"build/out.o", false, true},
		{"proj/build", false, false},
		{"src/a.tmp", false, true},
		{"other/src/a.tmp", false, false},
		{"src/dir/a.tmp", false, false},
		{"x/cache/y/z", false, true},
		{"cache/y", false, true},
		{"a/b", false, true},
		{"a/x/y/b", false, true},
		{"#hashfile", false, true},
		{"!bangfile", false, true},
		{"trailing", false, true},
		// Nested .odignore overrides
		{"sub/important.pyc", false, false},
		{"sub/other.pyc", false, true},
		{"sub/localonly.txt", false, true},
		{"localonly.txt", false, false},
		// Control files never ignored
		{".odignore", false, false},
		{"sub/.odignore", false, false},
		{".odmnt.perm", false, false},
		{"sub/.odmnt.perm", false, false},
	}
	for _, tc := range cases {
		if got := pfs.IsIgnoredPath(tc.path, tc.isDir); got != tc.want {
			t.Errorf("IsIgnoredPath(%q, isDir=%v) = %v, want %v", tc.path, tc.isDir, got, tc.want)
		}
	}

	// Self-protection under wildcard '*'
	putTestFile(".odignore", []byte(rootRules))
	if pfs.IsIgnoredPath(".odignore", false) {
		t.Fatal(".odignore must never be ignored even by '*'")
	}
	if pfs.IsIgnoredPath("sub/.odignore", false) {
		t.Fatal("nested .odignore must never be ignored even by '*'")
	}
	if pfs.IsIgnoredPath(".odmnt.perm", false) {
		t.Fatal(".odmnt.perm must never be ignored even by '*'")
	}
	if !pfs.IsIgnoredPath("anything.txt", false) {
		t.Fatal("expected anything.txt ignored by '*'")
	}
}

func TestIgnoreLocalOnlyUploadPermAndHydration(t *testing.T) {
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
	remote := mockremote.New("od", true)
	pfs, err := New(ctx, Config{
		Name:      "od",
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

	// 1. Seed a pinned remote tree containing both an ignored file and a normal file.
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	remote.SeedFile("Pinned/__pycache__/cached.pyc", []byte("pyc"), now)
	remote.SeedFile("Pinned/keep.py", []byte("print(1)"), now)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d-pin", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "d-pyc", ParentID: "d-pin", Path: "Pinned/__pycache__", Name: "__pycache__", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-pyc", ParentID: "d-pyc", Path: "Pinned/__pycache__/cached.pyc", Name: "cached.pyc", Size: 3, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-keep", ParentID: "d-pin", Path: "Pinned/keep.py", Name: "keep.py", Size: 8, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// Write root .odignore locally and flush: .odignore itself MUST upload.
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("__pycache__/\n*.pyc\n")), &staticObjectInfo{
		remote: ".odignore", size: int64(len("__pycache__/\n*.pyc\n")), modTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.NewObject(ctx, ".odignore"); err != nil {
		t.Fatalf("expected .odignore uploaded to remote: %v", err)
	}

	// 2. HydratePinned must skip Pinned/__pycache__/cached.pyc and download Pinned/keep.py.
	hydrated, err := pfs.HydratePinned(ctx)
	if err != nil {
		t.Fatalf("HydratePinned: %v", err)
	}
	if hydrated != 1 {
		t.Fatalf("expected exactly 1 hydrated file (keep.py), got %d", hydrated)
	}
	if cache.HasValidBlob(ctx, "f-pyc", "") {
		t.Fatal("expected ignored remote file cached.pyc to stay unhydrated")
	}
	if !cache.HasValidBlob(ctx, "f-keep", "") {
		t.Fatal("expected non-ignored remote file keep.py to be hydrated")
	}
	// Existing remote ignored file must NOT be deleted remotely.
	if _, err := remote.NewObject(ctx, "Pinned/__pycache__/cached.pyc"); err != nil {
		t.Fatalf("expected existing remote ignored file preserved: %v", err)
	}

	// 3. Local creation of ignored dir/file stays local-only, queued==0, excluded from .odmnt.perm.
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("bytecode")), &staticObjectInfo{
		remote: "app/__pycache__/mod.pyc", size: 8, modTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("script")), &staticObjectInfo{
		remote: "app/main.py", size: 6, modTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	// Also set an explicit perm override on an ignored file to verify it's omitted from .odmnt.perm.
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("ignored")), &staticObjectInfo{
		remote: "app/temp.pyc", size: 7, modTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	tempEntry, err := store.GetByPath(ctx, "app/temp.pyc")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, tempEntry.ItemID, metadb.EncodeExplicitPermMode(0o755), "", "", now.UnixNano()); err != nil {
		t.Fatal(err)
	}
	pf, err := pfs.buildLocalPermFile(ctx, "app", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := pf.Entries["temp.pyc"]; exists {
		t.Fatal("expected ignored file temp.pyc excluded from .odmnt.perm")
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.NewObject(ctx, "app/main.py"); err != nil {
		t.Fatalf("expected app/main.py uploaded: %v", err)
	}
	if _, err := remote.NewObject(ctx, "app/__pycache__/mod.pyc"); err == nil {
		t.Fatal("expected app/__pycache__/mod.pyc NOT uploaded")
	}
	if _, err := remote.NewObject(ctx, "app/temp.pyc"); err == nil {
		t.Fatal("expected app/temp.pyc NOT uploaded")
	}
	if _, queued := pfs.TransferQueueSnapshot(ctx); queued != 0 {
		t.Fatalf("expected TransferQueueSnapshot queued=0 for ignored dirty files, got %d", queued)
	}

	// 4. Moving an ignored file out of the ignored dir / renaming it queues upload.
	if _, err := pfs.RenameEntryAsync(ctx, "app/temp.pyc", "app/temp.py"); err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.NewObject(ctx, "app/temp.py"); err != nil {
		t.Fatalf("expected renamed app/temp.py uploaded: %v", err)
	}

	// 5. Editing .odignore to remove '*.pyc' and '__pycache__/' allows previously ignored file to upload.
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("")), &staticObjectInfo{
		remote: ".odignore", size: 0, modTime: now.Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.NewObject(ctx, "app/__pycache__/mod.pyc"); err != nil {
		t.Fatalf("expected app/__pycache__/mod.pyc uploaded after removing ignore rule: %v", err)
	}
}

func TestIgnoreFileDeleteReloadsCache(t *testing.T) {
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
	pfs, err := New(ctx, Config{Name: "od", Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	obj, err := pfs.Put(ctx, bytes.NewReader([]byte("*.log\n")), &staticObjectInfo{
		remote: ".odignore", size: 6, modTime: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !pfs.IsIgnoredPath("app/debug.log", false) {
		t.Fatal("expected app/debug.log ignored before delete")
	}
	if err := pfs.RemoveEntryAsync(ctx, obj.(*Object).entry.ItemID); err != nil {
		t.Fatal(err)
	}
	if pfs.HasIgnoreRules() {
		t.Fatal("expected HasIgnoreRules()=false after deleting .odignore")
	}
	if pfs.IsIgnoredPath("app/debug.log", false) {
		t.Fatal("expected app/debug.log not ignored after deleting .odignore")
	}
}

func TestIgnoreLocalRemoveSkipsRemoteTombstone(t *testing.T) {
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
	remote := mockremote.New("od-detach-rm", true)
	pfs, err := New(ctx, Config{
		Name:      "od-detach-rm",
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
	remID, _ := remote.SeedFile("app/debug.log", []byte("log-data"), now)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d-app", Path: "app", Name: "app", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: remID, ParentID: "d-app", Path: "app/debug.log", Name: "debug.log", Size: 8, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("*.log\n")), &staticObjectInfo{
		remote: ".odignore", size: 6, modTime: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pfs.RemoveEntryAsync(ctx, remID); err != nil {
		t.Fatalf("RemoveEntryAsync: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetByPath(ctx, "app/debug.log"); err == nil {
		t.Fatal("expected app/debug.log removed locally from metadb")
	}
	if _, err := remote.NewObject(ctx, "app/debug.log"); err != nil {
		t.Fatalf("expected remote app/debug.log untouched on OneDrive after detached local rm: %v", err)
	}
}

type countingPendingPinStore struct {
	metadb.Store
	listCalls atomic.Int64
}

func (c *countingPendingPinStore) ListPendingPinnedFiles(ctx context.Context) ([]metadb.Entry, error) {
	c.listCalls.Add(1)
	return c.Store.ListPendingPinnedFiles(ctx)
}

func TestPendingPinCountSkipsIgnoredAndCaches(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })
	store := &countingPendingPinStore{Store: rawStore}
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), rawStore, 0)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od-pin-cnt", true)
	pfs, err := New(ctx, Config{
		Name:      "od-pin-cnt",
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
	if err := rawStore.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	remote.SeedFile("Pinned/__pycache__/a.pyc", []byte("pyc"), now)
	remote.SeedFile("Pinned/keep1.py", []byte("print(1)"), now)
	remote.SeedFile("Pinned/keep2.py", []byte("print(2)"), now)
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d-pin", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "d-pyc", ParentID: "d-pin", Path: "Pinned/__pycache__", Name: "__pycache__", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-pyc", ParentID: "d-pyc", Path: "Pinned/__pycache__/a.pyc", Name: "a.pyc", Size: 3, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-keep1", ParentID: "d-pin", Path: "Pinned/keep1.py", Name: "keep1.py", Size: 8, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-keep2", ParentID: "d-pin", Path: "Pinned/keep2.py", Name: "keep2.py", Size: 8, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("__pycache__/\n*.pyc\n")), &staticObjectInfo{
		remote: ".odignore", size: 19, modTime: now,
	}); err != nil {
		t.Fatal(err)
	}

	// Before hydration: raw SQLite count is 3, filtered PendingPinCount is 2 (1 list scan).
	store.listCalls.Store(0)
	if got, err := pfs.PendingPinCount(ctx); err != nil || got != 2 {
		t.Fatalf("expected PendingPinCount=2 before hydration, got %d err=%v", got, err)
	}
	if calls := store.listCalls.Load(); calls != 1 {
		t.Fatalf("expected 1 ListPendingPinnedFiles call, got %d", calls)
	}

	// Hydrate keep1.py (raw drops 3 -> 2): PendingPinCount must return 1 with ZERO extra list scans!
	if _, err := cache.PutStream(ctx, "f-keep1", bytes.NewReader([]byte("print(1)")), 8, ""); err != nil {
		t.Fatal(err)
	}
	if got, err := pfs.PendingPinCount(ctx); err != nil || got != 1 {
		t.Fatalf("expected PendingPinCount=1 after keep1 hydrated, got %d err=%v", got, err)
	}
	if calls := store.listCalls.Load(); calls != 1 {
		t.Fatalf("expected cached ignored count (still 1 list scan) after keep1 hydrated, got %d", calls)
	}

	// Hydrate keep2.py (raw drops 2 -> 1): PendingPinCount must return 0 with ZERO extra list scans!
	if _, err := cache.PutStream(ctx, "f-keep2", bytes.NewReader([]byte("print(2)")), 8, ""); err != nil {
		t.Fatal(err)
	}
	if raw, err := rawStore.CountPendingPinnedFiles(ctx); err != nil || raw != 1 {
		t.Fatalf("expected raw CountPendingPinnedFiles=1, got %d err=%v", raw, err)
	}
	if got, err := pfs.PendingPinCount(ctx); err != nil || got != 0 {
		t.Fatalf("expected PendingPinCount=0 after keep2 hydrated, got %d err=%v", got, err)
	}
	if calls := store.listCalls.Load(); calls != 1 {
		t.Fatalf("expected cached ignored count (still 1 list scan) after keep2 hydrated, got %d", calls)
	}

	// Same-rawCount replacement (delete ignored a.pyc, add new non-ignored new.py) + InvalidatePendingPinCount.
	if err := rawStore.DeleteByID(ctx, "f-pyc"); err != nil {
		t.Fatal(err)
	}
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "f-new", ParentID: "d-pin", Path: "Pinned/new.py", Name: "new.py", Size: 5, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	pfs.InvalidatePendingPinCount()
	if got, err := pfs.PendingPinCount(ctx); err != nil || got != 1 {
		t.Fatalf("expected PendingPinCount=1 after same-rawCount invalidation, got %d err=%v", got, err)
	}
	if calls := store.listCalls.Load(); calls != 2 {
		t.Fatalf("expected 2 ListPendingPinnedFiles calls after invalidation, got %d", calls)
	}
}

type staticObjectInfo struct {
	remote  string
	size    int64
	modTime time.Time
}

func (s *staticObjectInfo) String() string                    { return s.remote }
func (s *staticObjectInfo) Remote() string                    { return s.remote }
func (s *staticObjectInfo) ModTime(context.Context) time.Time { return s.modTime }
func (s *staticObjectInfo) Size() int64                       { return s.size }
func (s *staticObjectInfo) Hash(context.Context, hash.Type) (string, error) {
	return "", nil
}
func (s *staticObjectInfo) Storable() bool { return true }
func (s *staticObjectInfo) Fs() fs.Info    { return nil }

func BenchmarkIsIgnoredPath(b *testing.B) {
	ctx := context.Background()
	tmp := b.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 0)
	if err != nil {
		b.Fatal(err)
	}
	pfs, err := New(ctx, Config{Name: "od", Store: store, Cache: cache, Online: false})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(pfs.Shutdown)

	b.Run("NoRules", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_ = pfs.IsIgnoredPath("projects/webapp/src/components/Button.tsx", false)
		}
	})

	rules := `__pycache__/
*.pyc
*.pyo
.venv/
node_modules/
dist/
target/
.DS_Store
Thumbs.db
*.swp
.~lock.*
/build
src/*.tmp
**/cache/**
*.log
`
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte(rules)), &staticObjectInfo{
		remote: ".odignore", size: int64(len(rules)), modTime: time.Now().UTC(),
	}); err != nil {
		b.Fatal(err)
	}

	var sink atomic.Bool
	b.Run("Root15Rules_NoMatch", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			sink.Store(pfs.IsIgnoredPath("projects/webapp/src/components/Button.tsx", false))
		}
	})
	b.Run("Root15Rules_Match", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			sink.Store(pfs.IsIgnoredPath("projects/py/pkg/__pycache__/mod.cpython-312.pyc", false))
		}
	})
}
