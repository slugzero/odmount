package pinfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/test/mockremote"
)

func setupPinFSTest(t *testing.T, online bool) (*Fs, *mockremote.Fs, metadb.Store, *blobcache.Manager) {
	t.Helper()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	remote := mockremote.New("test", online)
	pfs, err := New(context.Background(), Config{
		Name:        "odmnt-test",
		Store:       store,
		Cache:       cache,
		Upstream:    remote,
		Online:      online,
		DeleteDelay: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("pinfs.New: %v", err)
	}
	t.Cleanup(func() { pfs.Shutdown() })
	return pfs, remote, store, cache
}

func TestColdOfflineBootOfflineWritesAndAutoSyncOnReconnect(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "meta.db")
	cacheDir := filepath.Join(tmp, "cache")
	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)

	// Session 1: Online bootstrap + pin a folder + hydrate
	{
		store, err := metadb.OpenSQLite(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		cache, err := blobcache.NewManager(cacheDir, store, 10*1024*1024)
		if err != nil {
			t.Fatal(err)
		}
		remote.SeedFile("Docs/Pinned.txt", []byte("offline available!"), now)
		remote.SeedFile("Docs/Obsolete.txt", []byte("deleted while offline"), now)
		remote.SeedFile("Videos/CloudOnly.mp4", []byte("cloud only content"), now)

		pfs, err := New(ctx, Config{Store: store, Cache: cache, Upstream: remote, Online: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := pfs.BootstrapWalk(ctx); err != nil {
			t.Fatalf("BootstrapWalk: %v", err)
		}
		if err := store.SetDeltaToken(ctx, "delta-tok-1"); err != nil {
			t.Fatal(err)
		}
		if err := store.SetPin(ctx, "Docs", true); err != nil {
			t.Fatal(err)
		}
		n, err := pfs.HydratePinned(ctx)
		if err != nil || n != 2 {
			t.Fatalf("HydratePinned: n=%d err=%v", n, err)
		}
		pfs.Shutdown()
		_ = store.Close()
	}

	// Session 2: Cold boot completely OFFLINE (Upstream == nil!)
	store2, err := metadb.OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()
	cache2, err := blobcache.NewManager(cacheDir, store2, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote.SetOnline(false)
	remote.ResetCalls()

	pfs2, err := New(ctx, Config{
		Store:       store2,
		Cache:       cache2,
		Upstream:    nil,
		Online:      false,
		DeleteDelay: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("cold offline pinfs.New failed: %v", err)
	}
	defer pfs2.Shutdown()

	pfs2.SetUpstream(remote, false)

	// 1. Directory traversal works completely offline
	rootEntries, err := pfs2.List(ctx, "")
	if err != nil || len(rootEntries) != 2 {
		t.Fatalf("offline root List failed: len=%d err=%v", len(rootEntries), err)
	}

	// 2. Pinned file reads succeed offline (including RangeOption)
	pinnedObj, err := pfs2.NewObject(ctx, "Docs/Pinned.txt")
	if err != nil {
		t.Fatalf("offline NewObject pinned: %v", err)
	}
	rc, err := pinnedObj.Open(ctx, &fs.RangeOption{Start: 8, End: 16})
	if err != nil {
		t.Fatalf("offline Open pinned range: %v", err)
	}
	rangeBytes, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(rangeBytes) != "available" {
		t.Fatalf("unexpected range read: %q", string(rangeBytes))
	}

	// 3. Uncached file metadata is visible, but Open returns ENETUNREACH immediately
	cloudObj, err := pfs2.NewObject(ctx, "Videos/CloudOnly.mp4")
	if err != nil {
		t.Fatalf("offline NewObject uncached should succeed from metadb: %v", err)
	}
	if _, err := cloudObj.Open(ctx); !errors.Is(err, syscall.ENETUNREACH) {
		t.Fatalf("expected ENETUNREACH for uncached offline file, got %v", err)
	}

	// 4. Offline mutations (Mkdir, Put, Remove) succeed locally with ZERO network calls!
	if err := pfs2.Mkdir(ctx, "OfflineDir"); err != nil {
		t.Fatalf("offline Mkdir failed: %v", err)
	}
	srcInfo := object.NewStaticObjectInfo("OfflineDir/Note.txt", now, 11, true, nil, nil)
	if _, err := pfs2.Put(ctx, bytes.NewReader([]byte("offline-new")), srcInfo); err != nil {
		t.Fatalf("offline Put failed: %v", err)
	}
	obsoleteObj, err := pfs2.NewObject(ctx, "Docs/Obsolete.txt")
	if err != nil {
		t.Fatal(err)
	}
	if err := obsoleteObj.Remove(ctx); err != nil {
		t.Fatalf("offline Remove failed: %v", err)
	}
	if calls := remote.RemoteCalls(); calls != 0 {
		t.Fatalf("expected ZERO remote network calls while offline, got %d", calls)
	}

	// 5. Reconnect online: queued offline Mkdir, Put, and Tombstone drain automatically!
	remote.SetOnline(true)
	pfs2.SetOnline(true)
	if err := pfs2.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations on reconnect: %v", err)
	}
	if !remote.HasDir("OfflineDir") {
		t.Fatal("expected OfflineDir created on remote after reconnect")
	}
	if data, ok := remote.ReadSeededFile("OfflineDir/Note.txt"); !ok || string(data) != "offline-new" {
		t.Fatalf("expected offline file uploaded on reconnect, ok=%v data=%q", ok, data)
	}
	if _, ok := remote.ReadSeededFile("Docs/Obsolete.txt"); ok {
		t.Fatal("expected offline-deleted Docs/Obsolete.txt removed on remote after reconnect")
	}
}

func TestOnlineWriteMoveAndOnDemandCaching(t *testing.T) {
	ctx := context.Background()
	pfs, remote, _, cache := setupPinFSTest(t, true)

	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("FolderA/hello.txt", []byte("on-demand content"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	obj, err := pfs.NewObject(ctx, "FolderA/hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := obj.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(data) != "on-demand content" {
		t.Fatalf("unexpected content: %q", string(data))
	}

	remote.SetOnline(false)
	pfs.SetOnline(false)
	rc2, err := obj.Open(ctx)
	if err != nil {
		t.Fatalf("expected on-demand cached file to remain readable offline: %v", err)
	}
	data2, _ := io.ReadAll(rc2)
	_ = rc2.Close()
	if string(data2) != "on-demand content" {
		t.Fatalf("offline cached content mismatch: %q", string(data2))
	}

	remote.SetOnline(true)
	pfs.SetOnline(true)

	payload := []byte("freshly written")
	info := object.NewStaticObjectInfo("Project/note.md", now, int64(len(payload)), true, nil, nil)
	created, err := pfs.Put(ctx, bytes.NewReader(payload), info)
	if err != nil {
		t.Fatalf("online Put: %v", err)
	}
	if !cache.HasValidBlob(ctx, created.(fs.IDer).ID(), "") {
		t.Fatal("expected newly Put file to be cached immediately without re-download")
	}

	moved, err := pfs.Move(ctx, created, "Project/note-renamed.md")
	if err != nil {
		t.Fatalf("Move: %v", err)
	}
	if err := pfs.DirMove(ctx, pfs, "Project", "Project2026"); err != nil {
		t.Fatalf("DirMove: %v", err)
	}
	relocated, err := pfs.NewObject(ctx, "Project2026/note-renamed.md")
	if err != nil {
		t.Fatalf("NewObject after DirMove: %v", err)
	}
	if relocated.(fs.IDer).ID() != moved.(fs.IDer).ID() {
		t.Fatal("expected itemID preserved across DirMove")
	}
	if err := relocated.Remove(ctx); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := pfs.NewObject(ctx, "Project2026/note-renamed.md"); !errors.Is(err, fs.ErrorObjectNotFound) {
		t.Fatalf("expected object removed locally immediately, got %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	if _, ok := remote.ReadSeededFile("Project2026/note-renamed.md"); ok {
		t.Fatal("expected remote copy deleted after tombstone flush")
	}
}

func TestDirtyQuickXorHashNoOpSkipAvoidsRedundantUpload(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	orig := []byte("Unchanged file content for QuickXorHash check")
	remote.SeedFile("Docs/Report.txt", orig, now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	entry, err := store.GetByPath(ctx, "Docs/Report.txt")
	if err != nil {
		t.Fatal(err)
	}
	// Open writable OS FD (simulating an editor opening O_RDWR, rewriting identical bytes, and closing).
	fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenLocalFD O_RDWR: %v", err)
	}
	remote.ResetCalls()

	if _, err := fh.WriteAt(orig, 0); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, entry.ItemID, int64(len(orig)), now)

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	if remote.PutCalls() != 0 {
		t.Fatalf("expected 0 PutCalls when QuickXorHash did not change, got %d", remote.PutCalls())
	}
	after, err := store.GetByPath(ctx, "Docs/Report.txt")
	if err != nil || after.IsDirty() {
		t.Fatalf("expected entry reset to SyncClean after hash match, got %+v err=%v", after, err)
	}
}

func TestRmRfFolderTombstoneCoalescesToSinglePurgeAndCancelsUploads(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	pfs.SetDeleteDelay(250 * time.Millisecond)
	pfs.SetWriteBack(50 * time.Millisecond)

	now := time.Now().UTC().Truncate(time.Second)
	for d := range 5 {
		for f := range 10 {
			p := fmt.Sprintf("BigTree/sub-%02d/file-%02d.txt", d, f)
			remote.SeedFile(p, []byte(fmt.Sprintf("payload-%d-%d", d, f)), now)
		}
	}
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	// Also create a new local dirty file inside BigTree that hasn't finished uploading yet!
	slowEntry, err := pfs.CreateFileLocal(ctx, "BigTree/sub-00/slow.bin", true, now)
	if err != nil {
		t.Fatal(err)
	}
	fh, _, err := pfs.OpenLocalFD(ctx, slowEntry.ItemID, os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fh.Write(bytes.Repeat([]byte("X"), 256*1024))
	_ = fh.Close()
	remote.SetPutChunkDelay(40 * time.Millisecond)
	pfs.OnWriterClosed(ctx, slowEntry.ItemID, 256*1024, now)

	// Wait until slow.bin upload actually enters activeUploads.
	for range 50 {
		if len(pfs.ActiveUploads()) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	remote.ResetCalls()

	// Simulate /bin/rm -rf BigTree: unlink every child file, rmdir every sub-XX, then rmdir BigTree!
	rmStart := time.Now()
	_ = pfs.RemoveEntryAsync(ctx, slowEntry.ItemID)
	for d := range 5 {
		subDir := fmt.Sprintf("BigTree/sub-%02d", d)
		for f := range 10 {
			p := fmt.Sprintf("%s/file-%02d.txt", subDir, f)
			if e, gErr := store.GetByPath(ctx, p); gErr == nil {
				if err := pfs.RemoveEntryAsync(ctx, e.ItemID); err != nil {
					t.Fatalf("unlink %s: %v", p, err)
				}
			}
		}
		if err := pfs.Rmdir(ctx, subDir); err != nil {
			t.Fatalf("rmdir %s: %v", subDir, err)
		}
	}
	if err := pfs.Rmdir(ctx, "BigTree"); err != nil {
		t.Fatalf("rmdir BigTree: %v", err)
	}
	rmElapsed := time.Since(rmStart)
	// Verify zero synchronous remote delete calls happened during the local rm -rf pass
	// (pure-Go modernc.org/sqlite takes ~40ms normally and ~1s under -race instrumentation).
	if remote.RemoveCalls() != 0 || remote.PurgeCalls() != 0 {
		t.Fatalf("expected 0 synchronous remote delete/purge calls during local rm -rf, got remove=%d purge=%d", remote.RemoveCalls(), remote.PurgeCalls())
	}
	if rmElapsed > 3*time.Second {
		t.Fatalf("expected non-blocking local rm -rf of 56 nodes, took %v", rmElapsed)
	}

	// Recreate BigTree immediately with a brand-new file BEFORE tombstone flush finishes!
	remote.SetPutChunkDelay(-1)
	if err := pfs.Mkdir(ctx, "BigTree"); err != nil {
		t.Fatalf("recreate Mkdir BigTree: %v", err)
	}
	newFile, err := pfs.CreateFileLocal(ctx, "BigTree/reborn.txt", true, now)
	if err != nil {
		t.Fatal(err)
	}
	nfh, _, err := pfs.OpenLocalFD(ctx, newFile.ItemID, os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = nfh.Write([]byte("fresh generation"))
	_ = nfh.Close()
	pfs.OnWriterClosed(ctx, newFile.ItemID, int64(len("fresh generation")), now)

	// Flush all pending tombstones & recreated items!
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	// Proof 1: Zero individual Object.Remove calls — the entire old 50-file tree was deleted by 1 Purge!
	if remote.RemoveCalls() != 0 {
		t.Fatalf("expected 0 per-file RemoveCalls thanks to folder tombstone coalescing, got %d", remote.RemoveCalls())
	}
	if remote.PurgeCalls() != 1 {
		t.Fatalf("expected exactly 1 PurgeCall for BigTree, got %d", remote.PurgeCalls())
	}
	// Proof 2: Old files and aborted upload are gone on remote, while recreated BigTree/reborn.txt survived!
	if _, ok := remote.ReadSeededFile("BigTree/sub-00/file-00.txt"); ok {
		t.Fatal("expected old subtree purged on remote")
	}
	if _, ok := remote.ReadSeededFile("BigTree/sub-00/slow.bin"); ok {
		t.Fatal("expected cancelled slow.bin upload NOT present on remote")
	}
	if got, ok := remote.ReadSeededFile("BigTree/reborn.txt"); !ok || string(got) != "fresh generation" {
		t.Fatalf("expected recreated BigTree/reborn.txt synced cleanly, ok=%v got=%q", ok, got)
	}
}

func TestFlushMkdirsForPathDoesNotBlockOnUnrelatedDirs(t *testing.T) {
	ctx := context.Background()
	pfs, remote, _, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Existing/a.txt", []byte("hello"), now)
	remote.SeedDir("Target", now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	remote.SetMkdirDelay(100 * time.Millisecond)
	for i := range 20 {
		if err := pfs.Mkdir(ctx, fmt.Sprintf("Bulk/dir-%02d", i)); err != nil {
			t.Fatalf("Mkdir Bulk/dir-%02d: %v", i, err)
		}
	}

	// Put into Bulk/dir-19 syncs its own ancestors directly when needed without waiting 2.0s.
	putStart := time.Now()
	if err := pfs.FlushMkdirsForPath(ctx, "Bulk/dir-19"); err != nil {
		t.Fatalf("FlushMkdirsForPath: %v", err)
	}
	if elapsed := time.Since(putStart); elapsed >= 700*time.Millisecond {
		t.Fatalf("FlushMkdirsForPath waited behind unrelated dirs: took %v", elapsed)
	}
	if !remote.HasDir("Bulk/dir-19") {
		t.Fatal("expected Bulk/dir-19 created upstream")
	}

	remote.SetMkdirDelay(-1)
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, desc)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func writeDirtyLocalFile(t *testing.T, ctx context.Context, pfs *Fs, relPath string, payload []byte) *metadb.Entry {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	entry, err := pfs.CreateFileLocal(ctx, relPath, true, now)
	if err != nil {
		t.Fatalf("CreateFileLocal(%s): %v", relPath, err)
	}
	fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenLocalFD(%s): %v", relPath, err)
	}
	if _, err := fh.Write(payload); err != nil {
		_ = fh.Close()
		t.Fatalf("Write(%s): %v", relPath, err)
	}
	if err := fh.Close(); err != nil {
		t.Fatalf("Close(%s): %v", relPath, err)
	}
	pfs.OnWriterClosed(ctx, entry.ItemID, int64(len(payload)), now)
	return entry
}

func TestParallelUploadWorkersDefaultFour(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("parallel-test", true)
	remote.SetPutChunkDelay(60 * time.Millisecond)

	var maxObservedActive atomic.Int32
	var pfsPtr atomic.Pointer[Fs]
	pfs, err := New(ctx, Config{
		Name:      "odmnt-parallel",
		Store:     store,
		Cache:     cache,
		Upstream:  remote,
		Online:    false,
		WriteBack: 10 * time.Millisecond,
		OnTransferUpdate: func() {
			curFs := pfsPtr.Load()
			if curFs == nil {
				return
			}
			n := int32(len(curFs.ActiveUploads()))
			for {
				cur := maxObservedActive.Load()
				if n <= cur || maxObservedActive.CompareAndSwap(cur, n) {
					break
				}
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	pfsPtr.Store(pfs)
	pfs.SetOnline(true)
	t.Cleanup(func() { pfs.Shutdown() })

	const totalFiles = 7
	payload := bytes.Repeat([]byte("P"), 64*1024) // 4 chunks of 16 KiB per file
	for i := range totalFiles {
		writeDirtyLocalFile(t, ctx, pfs, fmt.Sprintf("Batch/file-%02d.bin", i), payload)
	}

	// Wait until all 4 default workers are actively streaming bytes in parallel.
	waitForCondition(t, 3*time.Second, "4 concurrent upload workers active", func() bool {
		uploads := pfs.ActiveUploads()
		if len(uploads) > DefaultUploadWorkers {
			t.Fatalf("expected at most %d concurrent uploads, saw %d", DefaultUploadWorkers, len(uploads))
		}
		streaming := 0
		for _, u := range uploads {
			if u.UploadedBytes > 0 {
				streaming++
			}
		}
		return len(uploads) == DefaultUploadWorkers && streaming == DefaultUploadWorkers
	})

	// Let remaining uploads finish at full speed and verify peak never exceeded 4.
	remote.SetPutChunkDelay(-1)
	waitForCondition(t, 3*time.Second, "all 7 queued uploads finished", func() bool {
		uploads, queued := pfs.TransferQueueSnapshot(ctx)
		return len(uploads) == 0 && queued == 0
	})

	if peak := int(maxObservedActive.Load()); peak != DefaultUploadWorkers {
		t.Fatalf("expected peak upload concurrency == %d, got %d", DefaultUploadWorkers, peak)
	}
	for i := range totalFiles {
		p := fmt.Sprintf("Batch/file-%02d.bin", i)
		got, ok := remote.ReadSeededFile(p)
		if !ok || !bytes.Equal(got, payload) {
			t.Fatalf("expected %s uploaded cleanly (ok=%v len=%d)", p, ok, len(got))
		}
		e, gErr := store.GetByPath(ctx, p)
		if gErr != nil || e.IsDirty() {
			t.Fatalf("expected %s clean in metadb, got %+v err=%v", p, e, gErr)
		}
	}
}

func TestOnlineOfflineOnlineTransitionResumesUploadsImmediately(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	pfs.SetWriteBack(10 * time.Millisecond)

	// Simulate half-open TCP sockets stalling for 30s per chunk while online.
	remote.SetPutChunkDelay(30 * time.Second)
	payload := bytes.Repeat([]byte("R"), 64*1024)
	for i := range DefaultUploadWorkers {
		writeDirtyLocalFile(t, ctx, pfs, fmt.Sprintf("Transition/in-flight-%d.bin", i), payload)
	}

	// Wait until all 4 workers are inside upstream.Put blocked on the 30s chunk delay.
	waitForCondition(t, 3*time.Second, "all 4 uploads mid-stream before offline drop", func() bool {
		uploads := pfs.ActiveUploads()
		if len(uploads) != DefaultUploadWorkers {
			return false
		}
		for _, u := range uploads {
			if u.UploadedBytes == 0 {
				return false
			}
		}
		return true
	})

	// Transition online -> offline: all 4 stuck uploads MUST abort within milliseconds (not 30s!).
	offlineStart := time.Now()
	remote.SetOnline(false)
	pfs.SetOnline(false)

	waitForCondition(t, 1*time.Second, "in-flight uploads aborted promptly on offline transition", func() bool {
		return len(pfs.ActiveUploads()) == 0
	})
	if elapsed := time.Since(offlineStart); elapsed > 500*time.Millisecond {
		t.Fatalf("expected immediate upload abort on SetOnline(false), took %v", elapsed)
	}

	// Verify all 4 interrupted files remain dirty in metadb, and write a 5th file while offline.
	for i := range DefaultUploadWorkers {
		e, err := store.GetByPath(ctx, fmt.Sprintf("Transition/in-flight-%d.bin", i))
		if err != nil || !e.IsDirty() {
			t.Fatalf("expected interrupted file %d to stay dirty while offline, got %+v err=%v", i, e, err)
		}
	}
	writeDirtyLocalFile(t, ctx, pfs, "Transition/created-while-offline.bin", []byte("offline-edit"))

	// Transition offline -> online mimicking Syncer.SyncOnce (holding writeback briefly for /delta,
	// then releasing hold) WITHOUT calling FlushPendingMutations manually!
	remote.SetPutChunkDelay(-1)
	remote.SetOnline(true)
	pfs.SetHoldWriteback(true)
	pfs.SetOnline(true)
	pfs.SetHoldWriteback(false)

	// Background workers must automatically wake up, clear retry backoffs, and sync all 5 files!
	waitForCondition(t, 3*time.Second, "automatic upload resumption after offline->online transition", func() bool {
		uploads, queued := pfs.TransferQueueSnapshot(ctx)
		return len(uploads) == 0 && queued == 0
	})

	for i := range DefaultUploadWorkers {
		p := fmt.Sprintf("Transition/in-flight-%d.bin", i)
		if got, ok := remote.ReadSeededFile(p); !ok || !bytes.Equal(got, payload) {
			t.Fatalf("expected %s automatically re-uploaded after reconnect (ok=%v)", p, ok)
		}
	}
	if got, ok := remote.ReadSeededFile("Transition/created-while-offline.bin"); !ok || string(got) != "offline-edit" {
		t.Fatalf("expected offline-created file uploaded after reconnect, got ok=%v %q", ok, got)
	}
}

func TestUploadStallWatchdogAbortsAndRetriesStalledStream(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("stall-test", true)
	// First Put attempt reads chunk #1 and stalls for 15s without reading chunk #2.
	remote.SetPutChunkDelay(15 * time.Second)

	pfs, err := New(ctx, Config{
		Name:               "odmnt-stall",
		Store:              store,
		Cache:              cache,
		Upstream:           remote,
		Online:             true,
		WriteBack:          10 * time.Millisecond,
		UploadStallTimeout: 80 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pfs.Shutdown() })

	payload := bytes.Repeat([]byte("S"), 32*1024) // 2 chunks of 16 KiB
	writeDirtyLocalFile(t, ctx, pfs, "Watchdog/stalled.bin", payload)

	// Wait until attempt #1 has entered Put and read its first 16 KiB chunk (now stuck for 15s).
	waitForCondition(t, 2*time.Second, "first upload attempt stalled after chunk 1", func() bool {
		uploads := pfs.ActiveUploads()
		return len(uploads) == 1 && uploads[0].UploadedBytes > 0
	})

	// Clear delay for subsequent Put connections while attempt #1 remains blocked in its 15s select.
	remote.SetPutChunkDelay(-1)

	start := time.Now()
	waitForCondition(t, 3*time.Second, "stall watchdog abort + automatic retry completion", func() bool {
		uploads, queued := pfs.TransferQueueSnapshot(ctx)
		return len(uploads) == 0 && queued == 0
	})
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		t.Fatalf("expected watchdog to abort stalled 15s upload quickly, took %v", elapsed)
	}
	if calls := remote.PutCalls(); calls < 2 {
		t.Fatalf("expected at least 2 PutCalls (1 stalled + 1 retry), got %d", calls)
	}
	if got, ok := remote.ReadSeededFile("Watchdog/stalled.bin"); !ok || !bytes.Equal(got, payload) {
		t.Fatalf("expected Watchdog/stalled.bin uploaded cleanly on retry, ok=%v len=%d", ok, len(got))
	}
}

func TestWorkersStreamIndependentlyWithoutBatchBarrier(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	pfs.SetWriteBack(5 * time.Millisecond)

	// Seed an unrelated folder and delete it with a long 15s delete-coalesce delay
	// to prove pending tombstones on unrelated paths never block file upload workers!
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("UnrelatedOldDir/legacy.txt", []byte("old"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	pfs.SetDeleteDelay(15 * time.Second)
	if err := pfs.Purge(ctx, "UnrelatedOldDir"); err != nil {
		t.Fatalf("Purge UnrelatedOldDir: %v", err)
	}

	// Pin 3 of the 4 default upload workers indefinitely inside upstream.Put!
	const pinnedWorkers = DefaultUploadWorkers - 1 // 3 blocked workers, leaving only 1 free worker
	startedChs := make([]<-chan struct{}, pinnedWorkers)
	releases := make([]func(), pinnedWorkers)
	slowPayload := bytes.Repeat([]byte("L"), 64*1024)

	for i := range pinnedWorkers {
		p := fmt.Sprintf("Slow/pinned-%d.bin", i)
		startedChs[i], releases[i] = remote.BlockPutPath(p)
		defer releases[i]()
		writeDirtyLocalFile(t, ctx, pfs, p, slowPayload)
	}

	for i := range pinnedWorkers {
		select {
		case <-startedChs[i]:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for slow worker %d to enter Put", i)
		}
	}

	// While 3 workers are completely frozen mid-upload AND UnrelatedOldDir sits in its
	// 15s tombstone coalesce window, queue 20 small files across new subdirectories!
	// If workers waited for each other in batches of 4, ZERO (or at most 1) of these
	// 20 files could finish while the 3 slow workers remain blocked.
	const fastFiles = 20
	for i := range fastFiles {
		p := fmt.Sprintf("Fast/sub-%02d/item-%02d.txt", i%4, i)
		payload := []byte(fmt.Sprintf("independent-payload-%02d", i))
		writeDirtyLocalFile(t, ctx, pfs, p, payload)
	}

	waitForCondition(t, 4*time.Second, "single free worker drains all 20 fast files while 3 sibling workers stay blocked", func() bool {
		for i := range fastFiles {
			p := fmt.Sprintf("Fast/sub-%02d/item-%02d.txt", i%4, i)
			if _, ok := remote.ReadSeededFile(p); !ok {
				return false
			}
			e, err := store.GetByPath(ctx, p)
			if err != nil || e.IsDirty() {
				return false
			}
		}
		return true
	})

	// Confirm the 3 slow workers are STILL in-flight (proving zero batch barrier!).
	if active := len(pfs.ActiveUploads()); active < pinnedWorkers {
		t.Fatalf("expected %d slow workers still active, got %d", pinnedWorkers, active)
	}

	// Now release the 3 slow uploads and flush the delayed tombstone.
	for i := range pinnedWorkers {
		releases[i]()
	}
	pfs.SetDeleteDelay(0)
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	for i := range pinnedWorkers {
		p := fmt.Sprintf("Slow/pinned-%d.bin", i)
		if got, ok := remote.ReadSeededFile(p); !ok || !bytes.Equal(got, slowPayload) {
			t.Fatalf("expected %s uploaded after release (ok=%v len=%d)", p, ok, len(got))
		}
	}
	if _, ok := remote.ReadSeededFile("UnrelatedOldDir/legacy.txt"); ok {
		t.Fatal("expected UnrelatedOldDir purged after flush")
	}
}

func TestPermissionsInheritanceRoundtripRmdirAndRootSyncGuard(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od", true)
	pfs, err := New(ctx, Config{
		Name:           "od-perm-test",
		Store:          store,
		Cache:          cache,
		Upstream:       remote,
		Online:         true,
		Bootstrapped:   true,
		WriteBack:      10 * time.Millisecond,
		DeleteDelay:    10 * time.Millisecond,
		DefaultUID:     1000,
		DefaultGID:     1000,
		HasExplicitIDs: true,
		AllowOther:     true,
		SyncRootFiles:  false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	// 1. Folder inheritance: chmod 0700 .ssh -> subdirs inherit 0700, files inherit 0600 (0700 & 0666)
	// with zero per-file entries in .ssh/.odmnt.perm!
	sshDir, err := pfs.MkdirLocal(ctx, ".ssh")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChmodEntry(ctx, sshDir.ItemID, 0o700); err != nil {
		t.Fatalf("ChmodEntry .ssh: %v", err)
	}
	subDir, err := pfs.MkdirLocal(ctx, ".ssh/keys")
	if err != nil {
		t.Fatal(err)
	}
	writeDirtyLocalFile(t, ctx, pfs, ".ssh/id_ed25519", []byte("private-key"))
	writeDirtyLocalFile(t, ctx, pfs, ".ssh/keys/work_ed25519", []byte("work-key"))

	if eff := pfs.ResolvePermissions(".ssh", true, nil); eff.Mode != 0o700 {
		t.Fatalf("expected .ssh mode 0700, got %04o", eff.Mode)
	}
	if eff := pfs.ResolvePermissions(subDir.Path, true, nil); eff.Mode != 0o700 {
		t.Fatalf("expected .ssh/keys inherited mode 0700, got %04o", eff.Mode)
	}
	if eff := pfs.ResolvePermissions(".ssh/id_ed25519", false, nil); eff.Mode != 0o600 {
		t.Fatalf("expected .ssh/id_ed25519 inherited file mode 0600, got %04o", eff.Mode)
	}
	if eff := pfs.ResolvePermissions(".ssh/keys/work_ed25519", false, nil); eff.Mode != 0o600 {
		t.Fatalf("expected .ssh/keys/work_ed25519 inherited file mode 0600, got %04o", eff.Mode)
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	permRaw, ok := remote.ReadSeededFile(".ssh/.odmnt.perm")
	if !ok {
		t.Fatal("expected .ssh/.odmnt.perm uploaded to OneDrive")
	}
	parsedSSHPerm, err := UnmarshalPermFile(permRaw)
	if err != nil {
		t.Fatalf("UnmarshalPermFile: %v", err)
	}
	if parsedSSHPerm.Self == nil || parsedSSHPerm.Self.Mode != "0700" || len(parsedSSHPerm.Entries) != 0 {
		t.Fatalf("expected only self=0700 and 0 per-file entries in .ssh/.odmnt.perm, got %+v", parsedSSHPerm)
	}
	if _, ok := remote.ReadSeededFile(".ssh/keys/.odmnt.perm"); ok {
		t.Fatal("expected NO .odmnt.perm in .ssh/keys because all attributes are inherited")
	}

	// 2. Per-file executable override + revert cleanup: reverting the sole override removes .odmnt.perm!
	writeDirtyLocalFile(t, ctx, pfs, "bin/deploy.sh", []byte("#!/bin/sh\necho ok\n"))
	deployEntry, err := store.GetByPath(ctx, "bin/deploy.sh")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChmodEntry(ctx, deployEntry.ItemID, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := remote.ReadSeededFile("bin/.odmnt.perm"); !ok {
		t.Fatal("expected bin/.odmnt.perm uploaded for 0755 script")
	}

	// Revert deploy.sh back to inherited 0644 -> bin/.odmnt.perm must be deleted from OneDrive!
	deployEntry, _ = store.GetByPath(ctx, "bin/deploy.sh")
	if _, err := pfs.ChmodEntry(ctx, deployEntry.ItemID, 0o644); err != nil {
		t.Fatal(err)
	}
	pfs.SetDeleteDelay(0)
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := remote.ReadSeededFile("bin/.odmnt.perm"); ok {
		t.Fatal("expected bin/.odmnt.perm deleted from OneDrive once all overrides reverted to inherited defaults")
	}

	// 3. rmdir on an otherwise-empty directory containing only hidden .odmnt.perm must succeed!
	emptyPriv, err := pfs.MkdirLocal(ctx, "EmptyPrivate")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChmodEntry(ctx, emptyPriv.ItemID, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := remote.ReadSeededFile("EmptyPrivate/.odmnt.perm"); !ok {
		t.Fatal("expected EmptyPrivate/.odmnt.perm uploaded")
	}
	emptyPriv, _ = store.GetByPath(ctx, "EmptyPrivate")
	if err := pfs.RemoveEntryAsync(ctx, emptyPriv.ItemID); err != nil {
		t.Fatalf("expected rmdir on EmptyPrivate (only hidden .odmnt.perm) to succeed, got: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := remote.ReadSeededFile("EmptyPrivate/.odmnt.perm"); ok {
		t.Fatal("expected EmptyPrivate purged from OneDrive")
	}

	// 4. Root-owned files & folders stay strictly local-only when SyncRootFiles == false!
	rootUID := uint32(0)
	rootDir, err := pfs.MkdirLocal(ctx, "RootEtc")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChownEntry(ctx, rootDir.ItemID, &rootUID, &rootUID); err != nil {
		t.Fatal(err)
	}
	writeDirtyLocalFile(t, ctx, pfs, "RootEtc/shadow.bak", []byte("root-only-secret"))

	// Also place a root-owned file inside normal synced folder "bin/" (created by root caller):
	rootToolEntry, err := pfs.CreateFileLocal(ctx, "bin/root-tool.sh", true, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	rootToolEntry, err = pfs.ApplyInitialPermissions(ctx, rootToolEntry, 0o700, true, 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	fhRT, _, err := pfs.OpenLocalFD(ctx, rootToolEntry.ItemID, os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fhRT.Write([]byte("root-tool")); err != nil {
		_ = fhRT.Close()
		t.Fatal(err)
	}
	_ = fhRT.Close()
	pfs.OnWriterClosed(ctx, rootToolEntry.ItemID, int64(len("root-tool")), time.Now().UTC())

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations with blocked root files: %v", err)
	}
	if _, queued := pfs.TransferQueueSnapshot(ctx); queued != 0 {
		t.Fatalf("expected 0 queued transfers when only blocked root files remain local, got %d", queued)
	}
	if _, ok := remote.ReadSeededFile("RootEtc/shadow.bak"); ok {
		t.Fatal("SECURITY VIOLATION: root-owned RootEtc/shadow.bak leaked to OneDrive!")
	}
	if _, ok := remote.ReadSeededFile("bin/root-tool.sh"); ok {
		t.Fatal("SECURITY VIOLATION: root-owned bin/root-tool.sh leaked to OneDrive!")
	}
	if _, ok := remote.ReadSeededFile("bin/.odmnt.perm"); ok {
		t.Fatal("expected root-owned entry excluded from uploaded bin/.odmnt.perm")
	}

	// Now chown RootEtc and bin/root-tool.sh from root (0) -> mount user (1000): both must upload!
	userUID := uint32(1000)
	rootDir, _ = store.GetByPath(ctx, "RootEtc")
	if _, err := pfs.ChownEntry(ctx, rootDir.ItemID, &userUID, &userUID); err != nil {
		t.Fatal(err)
	}
	rootTool, err := store.GetByPath(ctx, "bin/root-tool.sh")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChownEntry(ctx, rootTool.ItemID, &userUID, &userUID); err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if got, ok := remote.ReadSeededFile("RootEtc/shadow.bak"); !ok || string(got) != "root-only-secret" {
		t.Fatalf("expected RootEtc/shadow.bak uploaded after chown to user 1000, ok=%v got=%q", ok, got)
	}
	if got, ok := remote.ReadSeededFile("bin/root-tool.sh"); !ok || string(got) != "root-tool" {
		t.Fatalf("expected bin/root-tool.sh uploaded after chown to user 1000, ok=%v got=%q", ok, got)
	}

	// 5. Cold BootstrapWalk onto a fresh second machine restores all permissions from .odmnt.perm!
	store2, err := metadb.OpenSQLite(filepath.Join(tmp, "meta2.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()
	cache2, err := blobcache.NewManager(filepath.Join(tmp, "cache2"), store2, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	pfs2, err := New(ctx, Config{
		Name:           "od-perm-test-2",
		Store:          store2,
		Cache:          cache2,
		Upstream:       remote,
		Online:         true,
		DefaultUID:     1000,
		DefaultGID:     1000,
		HasExplicitIDs: true,
		AllowOther:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs2.Shutdown()

	if err := pfs2.BootstrapWalk(ctx); err != nil {
		t.Fatalf("BootstrapWalk on machine 2: %v", err)
	}
	if eff := pfs2.ResolvePermissions(".ssh", true, nil); eff.Mode != 0o700 {
		t.Fatalf("machine 2 expected .ssh 0700, got %04o", eff.Mode)
	}
	if eff := pfs2.ResolvePermissions(".ssh/keys/work_ed25519", false, nil); eff.Mode != 0o600 {
		t.Fatalf("machine 2 expected .ssh/keys/work_ed25519 inherited 0600, got %04o", eff.Mode)
	}
	if eff := pfs2.ResolvePermissions("bin/root-tool.sh", false, nil); eff.Mode != 0o700 {
		t.Fatalf("machine 2 expected bin/root-tool.sh 0700, got %04o", eff.Mode)
	}
}

func TestRenamedEditedFileDoesNotDeleteNewFileAtOldPath(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od", true)
	pfs, err := New(ctx, Config{
		Name:          "od-c2-h1",
		Store:         store,
		Cache:         cache,
		Upstream:      remote,
		Online:        true,
		Bootstrapped:  true,
		DeleteDelay:   -1,
		UploadWorkers: 1, // deterministic path_lower claim order (a.txt before b.txt)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("a.txt", []byte("old"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	a, err := store.GetByPath(ctx, "a.txt")
	if err != nil {
		t.Fatal(err)
	}
	fh, _, err := pfs.OpenLocalFD(ctx, a.ItemID, os.O_RDONLY)
	if err != nil {
		t.Fatalf("hydrate: %v", err)
	}
	_ = fh.Close()

	pfs.SetOnline(false)
	remote.SetOnline(false)

	if _, err := pfs.RenameEntryAsync(ctx, "a.txt", "b.txt"); err != nil {
		t.Fatal(err)
	}
	b, err := store.GetByPath(ctx, "b.txt")
	if err != nil {
		t.Fatal(err)
	}
	wh, _, err := pfs.OpenLocalFD(ctx, b.ItemID, os.O_RDWR|os.O_APPEND)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wh.Write([]byte("+x")); err != nil {
		t.Fatal(err)
	}
	_ = wh.Close()
	pfs.OnWriterClosed(ctx, b.ItemID, int64(len("old+x")), now.Add(time.Minute))

	writeDirtyLocalFile(t, ctx, pfs, "a.txt", []byte("new"))

	remote.SetOnline(true)
	pfs.SetOnline(true)
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	if got, ok := remote.ReadSeededFile("b.txt"); !ok || !bytes.Equal(got, []byte("old+x")) {
		t.Fatalf("remote b.txt: ok=%v got=%q", ok, got)
	}
	if got, ok := remote.ReadSeededFile("a.txt"); !ok || !bytes.Equal(got, []byte("new")) {
		t.Fatalf("remote a.txt: ok=%v got=%q", ok, got)
	}
}

func TestRenameOnlyAndDirMoveRecreateAndSwapCycle(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	remote.SeedFile("a.txt", []byte("orig-a"), now)
	remote.SeedFile("D/existing.txt", []byte("inside-d"), now)
	remote.SeedFile("swap1.txt", []byte("content-1"), now)
	remote.SeedFile("swap2.txt", []byte("content-2"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	pfs.SetOnline(false)
	remote.SetOnline(false)

	// 1. Rename-only + recreate at old path.
	if _, err := pfs.RenameEntryAsync(ctx, "a.txt", "b.txt"); err != nil {
		t.Fatal(err)
	}
	writeDirtyLocalFile(t, ctx, pfs, "a.txt", []byte("fresh-a"))

	// 2. Directory move + recreate at old path with a new file.
	if _, err := pfs.RenameEntryAsync(ctx, "D", "E"); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.MkdirLocal(ctx, "D"); err != nil {
		t.Fatal(err)
	}
	writeDirtyLocalFile(t, ctx, pfs, "D/new.txt", []byte("new-in-d"))

	// 3. Two-file swap cycle via temp name.
	if _, err := pfs.RenameEntryAsync(ctx, "swap1.txt", "swap.tmp"); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.RenameEntryAsync(ctx, "swap2.txt", "swap1.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.RenameEntryAsync(ctx, "swap.tmp", "swap2.txt"); err != nil {
		t.Fatal(err)
	}

	remote.SetOnline(true)
	pfs.SetOnline(true)
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	for path, want := range map[string]string{
		"a.txt":          "fresh-a",
		"b.txt":          "orig-a",
		"E/existing.txt": "inside-d",
		"D/new.txt":      "new-in-d",
		"swap1.txt":      "content-2",
		"swap2.txt":      "content-1",
	} {
		got, ok := remote.ReadSeededFile(path)
		if !ok || string(got) != want {
			t.Errorf("remote %s: ok=%v got=%q want=%q", path, ok, got, want)
		}
	}
	if _, err := store.GetByPath(ctx, "swap.tmp"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected swap.tmp absent locally, got err=%v", err)
	}
}

func TestDeleteRemoteFileIfMatchesSkipsChangedItemID(t *testing.T) {
	ctx := context.Background()
	pfs, remote, _, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	oldID, _ := remote.SeedFile("orig.txt", []byte("replacement"), now)
	// Wrong expected ID must leave remote file untouched.
	if err := pfs.deleteRemoteFileIfMatches(ctx, remote, "orig.txt", "other-item-id"); err != nil {
		t.Fatalf("deleteRemoteFileIfMatches mismatch: %v", err)
	}
	if got, ok := remote.ReadSeededFile("orig.txt"); !ok || string(got) != "replacement" {
		t.Fatalf("expected orig.txt preserved on ID mismatch, ok=%v got=%q", ok, got)
	}
	// Matching expected ID must delete remote file.
	if err := pfs.deleteRemoteFileIfMatches(ctx, remote, "orig.txt", oldID); err != nil {
		t.Fatalf("deleteRemoteFileIfMatches match: %v", err)
	}
	if _, ok := remote.ReadSeededFile("orig.txt"); ok {
		t.Fatal("expected orig.txt deleted when item ID matched")
	}
}

func TestMoveOutThenRmdirParentKeepsFile(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od", true)
	pfs, err := New(ctx, Config{
		Name:          "od-h2",
		Store:         store,
		Cache:         cache,
		Upstream:      remote,
		Online:        true,
		Bootstrapped:  true,
		DeleteDelay:   -1,
		UploadWorkers: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("D/f.txt", []byte("precious, never hydrated"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	pfs.SetOnline(false)
	remote.SetOnline(false)
	if _, err := pfs.MkdirLocal(ctx, "X"); err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.RenameEntryAsync(ctx, "D/f.txt", "X/f.txt"); err != nil {
		t.Fatal(err)
	}
	if err := pfs.Rmdir(ctx, "D"); err != nil {
		t.Fatalf("rmdir D: %v", err)
	}
	remote.SetMkdirDelay(300 * time.Millisecond)

	remote.SetOnline(true)
	pfs.SetOnline(true)
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	got, ok := remote.ReadSeededFile("X/f.txt")
	if !ok || !bytes.Equal(got, []byte("precious, never hydrated")) {
		t.Fatalf("X/f.txt missing or corrupted on OneDrive: ok=%v got=%q", ok, got)
	}
	if remote.HasDir("D") {
		t.Fatal("expected D to be purged from OneDrive after X/f.txt moved out")
	}
}

func TestPendingMoveVanishedRemoteSourceWithoutBlobDoesNotSpin(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("D/f.txt", []byte("never-hydrated"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	pfs.SetOnline(false)
	remote.SetOnline(false)
	if _, err := pfs.RenameEntryAsync(ctx, "D/f.txt", "X/f.txt"); err != nil {
		t.Fatal(err)
	}
	// Delete source remotely out-of-band while offline.
	remote.SetOnline(true)
	if err := remote.Purge(ctx, "D"); err != nil {
		t.Fatal(err)
	}

	pfs.SetOnline(true)
	flushCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("expected clean completion without spin loop, got: %v", err)
	}
	if _, err := store.GetByPath(ctx, "X/f.txt"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected stale vanished move entry removed locally, got err=%v", err)
	}
}

func TestBootstrapWalkAndLazyListPreserveLocallyRenamedEditedFile(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("a.txt", []byte("remote-v1"), now)

	pfs, err := New(ctx, Config{
		Name:         "od-h4",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: false, // unbootstrapped so lazy List/NewObject also run
		DeleteDelay:  -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	origEntry, err := store.GetByPath(ctx, "a.txt")
	if err != nil {
		t.Fatal(err)
	}
	fh, _, err := pfs.OpenLocalFD(ctx, origEntry.ItemID, os.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()

	// Pause writeback and perform a local rename + edit offline.
	pfs.SetOnline(false)
	remote.SetOnline(false)
	if _, err := pfs.RenameEntryAsync(ctx, "a.txt", "b.txt"); err != nil {
		t.Fatal(err)
	}
	wh, _, err := pfs.OpenLocalFD(ctx, origEntry.ItemID, os.O_RDWR|os.O_TRUNC)
	if err != nil {
		t.Fatal(err)
	}
	edited := []byte("local-edit-after-rename")
	if _, err := wh.Write(edited); err != nil {
		_ = wh.Close()
		t.Fatal(err)
	}
	_ = wh.Close()
	pfs.OnWriterClosed(ctx, origEntry.ItemID, int64(len(edited)), now.Add(time.Minute))

	// Hold writeback while online so discovery runs against remote still showing a.txt.
	pfs.SetHoldWriteback(true)
	remote.SetOnline(true)
	pfs.SetOnline(true)
	pfs.SetBootstrapped(false)

	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatalf("second BootstrapWalk: %v", err)
	}
	if _, err := pfs.List(ctx, ""); err != nil {
		t.Fatalf("lazy List: %v", err)
	}
	if _, err := pfs.NewObject(ctx, "a.txt"); !errors.Is(err, fs.ErrorObjectNotFound) {
		t.Fatalf("expected lazy NewObject(a.txt) skipped while moved away, got err=%v", err)
	}

	got, err := store.GetByID(ctx, origEntry.ItemID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Path != "b.txt" || !got.IsDirty() || got.OrigPath != "a.txt" {
		t.Fatalf("H-4 REGRESSION: discovery overwrote local rename/edit: %+v", got)
	}
	if _, err := store.GetByPath(ctx, "a.txt"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected old path a.txt not resurrected locally, err=%v", err)
	}

	// Verify local blob still contains edited bytes.
	rfh, _, err := pfs.OpenLocalFD(ctx, origEntry.ItemID, os.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(rfh)
	_ = rfh.Close()
	if err != nil || !bytes.Equal(data, edited) {
		t.Fatalf("local edited blob corrupted: %q err=%v", data, err)
	}
}

func TestHashUnchangedSkipRespectsConcurrentWrite(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, cache := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)
	orig := []byte("same-bytes-content")
	remote.SeedFile("same.txt", orig, now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	entry, err := store.GetByPath(ctx, "same.txt")
	if err != nil {
		t.Fatal(err)
	}
	// Hydrate and mark dirty_content with unchanged bytes, while simulating a concurrent
	// open writer that modifies the file right before the hash-unchanged commit.
	fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	// Mark hash verified at current epoch before reopening writer.
	_ = fh.Close()
	pfs.SetHoldWriteback(true)

	fresh, err := store.GetByID(ctx, entry.ItemID)
	if err != nil {
		t.Fatal(err)
	}
	blobRec, startEpoch, err := cache.EnsureFreshBlobHash(ctx, fresh.ItemID)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a writer modifying the blob concurrently after EnsureFreshBlobHash!
	wh, _, err := pfs.OpenLocalFD(ctx, fresh.ItemID, os.O_RDWR|os.O_TRUNC)
	if err != nil {
		t.Fatal(err)
	}
	newBytes := []byte("brand-new-concurrent-edit")
	if _, err := wh.Write(newBytes); err != nil {
		_ = wh.Close()
		t.Fatal(err)
	}
	_ = wh.Close()
	pfs.OnWriterClosed(ctx, fresh.ItemID, int64(len(newBytes)), now.Add(time.Minute))

	if !cache.WasModifiedSince(blobRec.BlobKey, startEpoch) {
		t.Fatal("expected WasModifiedSince to report concurrent write")
	}

	// Release writeback and flush; the new bytes MUST reach OneDrive (not be marked clean!).
	pfs.SetHoldWriteback(false)
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	got, ok := remote.ReadSeededFile("same.txt")
	if !ok || !bytes.Equal(got, newBytes) {
		t.Fatalf("expected concurrent write uploaded to OneDrive, ok=%v got=%q want=%q", ok, got, newBytes)
	}
}

func TestUploadStallInvokesReconnectCallbackAndUsesMonotonicClock(t *testing.T) {
	// Verify uploadTracker uses monotonic offsets and resets on markActivity().
	tr := &uploadTracker{startedAt: time.Now()}
	time.Sleep(15 * time.Millisecond)
	if idle := tr.idleDuration(); idle < 10*time.Millisecond {
		t.Fatalf("expected idleDuration >= 10ms, got %v", idle)
	}
	tr.markActivity()
	if idle := tr.idleDuration(); idle >= 10*time.Millisecond {
		t.Fatalf("expected idleDuration reset after markActivity, got %v", idle)
	}

	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("stall-cb", true)
	remote.SetPutChunkDelay(15 * time.Second)

	var stallCalled atomic.Int32
	pfs, err := New(ctx, Config{
		Name:               "odmnt-stall-cb",
		Store:              store,
		Cache:              cache,
		Upstream:           remote,
		Online:             true,
		WriteBack:          10 * time.Millisecond,
		UploadStallTimeout: 60 * time.Millisecond,
		OnUploadStall: func() {
			stallCalled.Add(1)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	payload := bytes.Repeat([]byte("R"), 32*1024)
	writeDirtyLocalFile(t, ctx, pfs, "Watchdog/callback.bin", payload)

	waitForCondition(t, 2*time.Second, "OnUploadStall callback invoked", func() bool {
		return stallCalled.Load() >= 1
	})

	remote.SetPutChunkDelay(-1)
	waitForCondition(t, 3*time.Second, "upload retry succeeds after stall", func() bool {
		uploads, queued := pfs.TransferQueueSnapshot(ctx)
		return len(uploads) == 0 && queued == 0
	})
	if got, ok := remote.ReadSeededFile("Watchdog/callback.bin"); !ok || !bytes.Equal(got, payload) {
		t.Fatalf("expected Watchdog/callback.bin uploaded cleanly, ok=%v len=%d", ok, len(got))
	}
}

func TestUploadStallTriggersSingleReconnectPerSession(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("stall-dedup", true)
	remote.SetPutChunkDelay(5 * time.Second)

	var (
		stallCalled atomic.Int32
		pfs         *Fs
	)
	reconnected := make(chan struct{})
	var reconnectOnce sync.Once
	pfs, err = New(ctx, Config{
		Name:               "odmnt-stall-dedup",
		Store:              store,
		Cache:              cache,
		Upstream:           remote,
		Online:             true,
		UploadWorkers:      3,
		WriteBack:          10 * time.Millisecond,
		UploadStallTimeout: 60 * time.Millisecond,
		OnUploadStall: func() {
			stallCalled.Add(1)
			reconnectOnce.Do(func() {
				pfs.SetOnline(false)
				remote.SetPutChunkDelay(-1)
				pfs.SetOnline(true)
				close(reconnected)
			})
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	payload := bytes.Repeat([]byte("S"), 32*1024)
	paths := []string{"Dedup/a.bin", "Dedup/b.bin", "Dedup/c.bin"}
	for _, rel := range paths {
		writeDirtyLocalFile(t, ctx, pfs, rel, payload)
	}

	select {
	case <-reconnected:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for stall reconnect")
	}

	waitForCondition(t, 3*time.Second, "all 3 files uploaded after single reconnect", func() bool {
		uploads, queued := pfs.TransferQueueSnapshot(ctx)
		return len(uploads) == 0 && queued == 0
	})

	if got := stallCalled.Load(); got != 1 {
		t.Fatalf("expected OnUploadStall invoked exactly once for stalled session, got %d", got)
	}
	for _, rel := range paths {
		if data, ok := remote.ReadSeededFile(rel); !ok || !bytes.Equal(data, payload) {
			t.Fatalf("expected %s uploaded cleanly, ok=%v len=%d", rel, ok, len(data))
		}
	}
}

func TestMoveOntoUnexpectedRemoteFilePreservesBothAsConflict(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	remote.SeedFile("a.txt", []byte("from-a"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	pfs.SetOnline(false)
	remote.SetOnline(false)
	if _, err := pfs.RenameEntryAsync(ctx, "a.txt", "b.txt"); err != nil {
		t.Fatal(err)
	}

	// Out-of-band file created on another device at destination b.txt.
	remote.SetOnline(true)
	remote.SeedFile("b.txt", []byte("created-on-other-device"), now.Add(time.Minute))

	pfs.SetOnline(true)
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	if got, ok := remote.ReadSeededFile("b.txt"); !ok || string(got) != "created-on-other-device" {
		t.Fatalf("expected remote b.txt preserved, ok=%v got=%q", ok, got)
	}
	conflicts, err := store.ListConflicts(ctx)
	if err != nil || len(conflicts) != 1 {
		t.Fatalf("expected 1 conflict record, got %+v err=%v", conflicts, err)
	}
	if cfData, ok := remote.ReadSeededFile(conflicts[0].ConflictPath); !ok || string(cfData) != "from-a" {
		t.Fatalf("expected conflict copy %s on OneDrive holding from-a, ok=%v got=%q", conflicts[0].ConflictPath, ok, cfData)
	}
}

func TestPreUploadRemoteHashCheckForksConflictInsteadOfOverwriting(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	remote.SeedFile("notes.txt", []byte("v1"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	entry, err := store.GetByPath(ctx, "notes.txt")
	if err != nil {
		t.Fatal(err)
	}
	// Hydrate locally and edit with writeback held.
	pfs.SetHoldWriteback(true)
	fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, os.O_RDWR|os.O_TRUNC)
	if err != nil {
		t.Fatal(err)
	}
	localEdit := []byte("local-v2")
	if _, err := fh.Write(localEdit); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, entry.ItemID, int64(len(localEdit)), now.Add(time.Minute))

	// Another device edits notes.txt on OneDrive BEFORE our /delta poll sees it.
	cloudEdit := []byte("cloud-v2")
	remote.SeedFile("notes.txt", cloudEdit, now.Add(2*time.Minute))

	pfs.SetHoldWriteback(false)
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	if got, ok := remote.ReadSeededFile("notes.txt"); !ok || !bytes.Equal(got, cloudEdit) {
		t.Fatalf("expected remote notes.txt to retain cloud-v2, ok=%v got=%q", ok, got)
	}
	conflicts, err := store.ListConflicts(ctx)
	if err != nil || len(conflicts) != 1 {
		t.Fatalf("expected 1 tracked conflict record, got %+v err=%v", conflicts, err)
	}
	if cfData, ok := remote.ReadSeededFile(conflicts[0].ConflictPath); !ok || !bytes.Equal(cfData, localEdit) {
		t.Fatalf("expected conflict copy %s uploaded with local-v2, ok=%v got=%q", conflicts[0].ConflictPath, ok, cfData)
	}
}

func TestResolveItemIDAliasPreventsErrNotFoundAcrossRebind(t *testing.T) {
	ctx := context.Background()
	pfs, _, store, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	created := writeDirtyLocalFile(t, ctx, pfs, "rebind/item.txt", []byte("hello"))
	oldPendingID := created.ItemID
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}

	after, err := store.GetByPath(ctx, "rebind/item.txt")
	if err != nil || after.ItemID == oldPendingID {
		t.Fatalf("expected pending ID rebound to remote ID, old=%s after=%+v err=%v", oldPendingID, after, err)
	}

	// Operations invoked with the stale pending ID must still resolve transparently via alias.
	newMod := now.Add(10 * time.Minute)
	if err := pfs.SetEntryModTime(ctx, oldPendingID, newMod); err != nil {
		t.Fatalf("SetEntryModTime with stale pending ID failed: %v", err)
	}
	if _, err := pfs.ChmodEntry(ctx, oldPendingID, 0o700); err != nil {
		t.Fatalf("ChmodEntry with stale pending ID failed: %v", err)
	}
	pfs.OnWriterClosed(ctx, oldPendingID, 5, newMod)

	reloaded, err := store.GetByID(ctx, after.ItemID)
	if err != nil {
		t.Fatal(err)
	}
	if !reloaded.ModTime.Equal(newMod) {
		t.Fatalf("expected modtime updated on rebound entry, got %v want %v", reloaded.ModTime, newMod)
	}
	if m, ok := reloaded.ExplicitMode(); !ok || m != 0o700 {
		t.Fatalf("expected mode 0700 on rebound entry, got ok=%v mode=%04o", ok, m)
	}
}

func TestActiveDownloadsTrackedAcrossFetchAndRangeStream(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	payload := bytes.Repeat([]byte("0123456789"), 100) // 1000 bytes
	remote.SeedFile("Media/clip.bin", payload, now)
	remote.SeedFile("Media/.odmnt.perm", []byte(`{"version":1}`), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	entry, err := store.GetByPath(ctx, "Media/clip.bin")
	if err != nil {
		t.Fatal(err)
	}

	// 1. FetchRemoteStream tracks progress until Close.
	rc, err := pfs.FetchRemoteStream(ctx, *entry)
	if err != nil {
		t.Fatal(err)
	}
	dls := pfs.ActiveDownloads()
	if len(dls) != 1 || dls[0].Path != "Media/clip.bin" || dls[0].TotalBytes != 1000 || dls[0].DownloadedBytes != 0 {
		t.Fatalf("unexpected active downloads on open: %+v", dls)
	}
	buf := make([]byte, 250)
	n, err := io.ReadFull(rc, buf)
	if err != nil || n != 250 {
		t.Fatalf("ReadFull: n=%d err=%v", n, err)
	}
	dls = pfs.ActiveDownloads()
	if len(dls) != 1 || dls[0].DownloadedBytes != 250 {
		t.Fatalf("expected 250 downloaded bytes, got %+v", dls)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
	if dls := pfs.ActiveDownloads(); len(dls) != 0 {
		t.Fatalf("expected no active downloads after close, got %+v", dls)
	}

	// 2. OpenRemoteRangeStream with non-zero offset initializes DownloadedBytes to offset.
	rangeRC, err := pfs.OpenRemoteRangeStream(ctx, *entry, 400, 300)
	if err != nil {
		t.Fatal(err)
	}
	dls = pfs.ActiveDownloads()
	if len(dls) != 1 || dls[0].DownloadedBytes != 400 || dls[0].TotalBytes != 1000 {
		t.Fatalf("unexpected range download state on open: %+v", dls)
	}
	rb := make([]byte, 100)
	if _, err := io.ReadFull(rangeRC, rb); err != nil {
		t.Fatal(err)
	}
	dls = pfs.ActiveDownloads()
	if len(dls) != 1 || dls[0].DownloadedBytes != 500 {
		t.Fatalf("expected 500 downloaded bytes after reading 100 from offset 400, got %+v", dls)
	}
	_ = rangeRC.Close()
	if dls := pfs.ActiveDownloads(); len(dls) != 0 {
		t.Fatalf("expected no active downloads after range close, got %+v", dls)
	}

	// 3. Hidden .odmnt.perm downloads must not appear in ActiveDownloads.
	permRC, err := pfs.FetchRemoteStream(ctx, metadb.Entry{
		ItemID: "perm-1",
		Path:   "Media/.odmnt.perm",
		Name:   ".odmnt.perm",
		Size:   13,
	})
	if err != nil {
		t.Fatal(err)
	}
	if dls := pfs.ActiveDownloads(); len(dls) != 0 {
		t.Fatalf("expected hidden .odmnt.perm excluded from ActiveDownloads, got %+v", dls)
	}
	_ = permRC.Close()
}

func TestWriteLocalPermBlobConcurrentWithUploadRebind(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od", true)
	pfs, err := New(ctx, Config{
		Name:         "odmnt-perm-rebind-stress",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    1 * time.Millisecond,
		DeleteDelay:  5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	vault, err := pfs.MkdirLocal(ctx, "Vault")
	if err != nil {
		t.Fatal(err)
	}
	fileEntry := writeDirtyLocalFile(t, ctx, pfs, "Vault/a.txt", []byte("secret"))

	var wantDirMode, wantFileMode uint32
	for i := range 24 {
		wantDirMode = 0o700
		wantFileMode = 0o600
		if i%2 == 1 {
			wantDirMode = 0o750
			wantFileMode = 0o700
		}
		if _, err := pfs.ChmodEntry(ctx, vault.ItemID, wantDirMode); err != nil {
			t.Fatalf("iter %d ChmodEntry(Vault): %v", i, err)
		}
		if _, err := pfs.ChmodEntry(ctx, fileEntry.ItemID, wantFileMode); err != nil {
			t.Fatalf("iter %d ChmodEntry(Vault/a.txt): %v", i, err)
		}
		if i%3 == 0 {
			time.Sleep(1 * time.Millisecond)
		}
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations failed (possible .odmnt.perm rebind race): %v", err)
	}

	raw, ok := remote.ReadSeededFile("Vault/.odmnt.perm")
	if !ok {
		t.Fatal("expected Vault/.odmnt.perm uploaded to remote")
	}
	pf, err := UnmarshalPermFile(raw)
	if err != nil {
		t.Fatalf("UnmarshalPermFile: %v", err)
	}
	if pf.Self == nil || pf.Self.Mode != FormatModeOctal(wantDirMode) {
		t.Fatalf("unexpected Vault self perm: got %+v want %s", pf.Self, FormatModeOctal(wantDirMode))
	}
	if r, exists := pf.Entries["a.txt"]; !exists || r.Mode != FormatModeOctal(wantFileMode) {
		t.Fatalf("unexpected Vault/a.txt perm: got %+v (exists=%v) want %s", r, exists, FormatModeOctal(wantFileMode))
	}
	if eff := pfs.ResolvePermissions("Vault/a.txt", false, nil); eff.Mode != wantFileMode {
		t.Fatalf("unexpected resolved Vault/a.txt mode: got %04o want %04o", eff.Mode, wantFileMode)
	}
}

func TestWriterCloseUpdatesBlobSizeBeforeUploadAndFlushesEvictOverQuota(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 500)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("quota", false)
	pfs, err := New(ctx, Config{
		Name:        "quota",
		Store:       store,
		Cache:       cache,
		Upstream:    remote,
		Online:      false,
		WriteBack:   time.Hour,
		DeleteDelay: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	writeViaFUSEFlow := func(relPath string, data []byte) string {
		t.Helper()
		entry, err := pfs.CreateFileLocal(ctx, relPath, true, time.Now().UTC())
		if err != nil {
			t.Fatalf("CreateLocalFile(%s): %v", relPath, err)
		}
		fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, syscall.O_RDWR)
		if err != nil {
			t.Fatalf("OpenLocalFD(%s): %v", relPath, err)
		}
		if _, err := fh.Write(data); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		pfs.OnWriterClosed(ctx, entry.ItemID, int64(len(data)), time.Now().UTC())
		return entry.ItemID
	}

	_ = writeViaFUSEFlow("Docs/f1.bin", bytes.Repeat([]byte("A"), 400))
	time.Sleep(2 * time.Millisecond)
	_ = writeViaFUSEFlow("Docs/f2.bin", bytes.Repeat([]byte("B"), 400))

	// Cache stats must already report 800 B BEFORE any upload starts (not 0 B!).
	stBefore, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stBefore.UnpinnedBytes != 800 || stBefore.UnpinnedProtectedBytes != 800 {
		t.Fatalf("expected 800 unpinned/protected bytes immediately after writer close, got %+v", stBefore)
	}

	// Bring online and flush uploads: once clean, FlushPendingMutations runs EnforceQuota and evicts f1 down to <= 500 B.
	remote.SetOnline(true)
	pfs.SetOnline(true)
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	stAfter, err := store.GetCacheStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stAfter.UnpinnedBytes > 500 {
		t.Fatalf("expected unpinned cache trimmed to <= 500 B after uploads completed, got %+v", stAfter)
	}
}

type barrierOpenFs struct {
	*mockremote.Fs
	onOpen func()
}

func (b *barrierOpenFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	obj, err := b.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &barrierOpenObj{Object: obj, onOpen: b.onOpen}, nil
}

type barrierOpenObj struct {
	fs.Object
	onOpen func()
}

func (o *barrierOpenObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if o.onOpen != nil {
		o.onOpen()
	}
	return o.Object.Open(ctx, options...)
}

func TestPinFSHydratePinnedParallelTransfers(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 0)
	if err != nil {
		t.Fatal(err)
	}

	const workers = 3
	baseRemote := mockremote.New("od-hydrate-par", true)
	now := time.Now().UTC().Truncate(time.Second)
	for i := range 6 {
		baseRemote.SeedFile(fmt.Sprintf("Pinned/f%d.bin", i), bytes.Repeat([]byte{byte('0' + i)}, 64), now)
	}

	var (
		mu          sync.Mutex
		entered     int
		barrierHit  bool
		allEntered  = make(chan struct{})
		releaseOpen = make(chan struct{})
	)
	remote := &barrierOpenFs{
		Fs: baseRemote,
		onOpen: func() {
			mu.Lock()
			entered++
			if !barrierHit && entered == workers {
				barrierHit = true
				close(allEntered)
			}
			mu.Unlock()
			<-releaseOpen
		},
	}

	pfs, err := New(ctx, Config{
		Name:          "od-hydrate-par",
		Store:         store,
		Cache:         cache,
		Upstream:      remote,
		Online:        true,
		UploadWorkers: workers,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct {
		n   int
		err error
	}, 1)
	go func() {
		n, hErr := pfs.HydratePinned(ctx)
		done <- struct {
			n   int
			err error
		}{n: n, err: hErr}
	}()

	select {
	case <-allEntered:
	case <-time.After(3 * time.Second):
		close(releaseOpen)
		t.Fatalf("timed out waiting for %d concurrent HydratePinned downloads", workers)
	}

	if active := len(pfs.ActiveDownloads()); active != workers {
		close(releaseOpen)
		t.Fatalf("expected %d active downloads at barrier, got %d", workers, active)
	}

	close(releaseOpen)
	res := <-done
	if res.err != nil || res.n != 6 {
		t.Fatalf("HydratePinned returned n=%d err=%v; want n=6 err=nil", res.n, res.err)
	}
	for i := range 6 {
		entry, gErr := store.GetByPath(ctx, fmt.Sprintf("Pinned/f%d.bin", i))
		if gErr != nil || !cache.HasValidBlob(ctx, entry.ItemID, entry.QuickXorHash) {
			t.Fatalf("expected Pinned/f%d.bin hydrated, entry=%+v err=%v", i, entry, gErr)
		}
	}
}

type fakeWebURLResolver struct {
	mu      sync.Mutex
	lastID  string
	url     string
	err     error
	callCnt int
}

func (f *fakeWebURLResolver) FetchWebURL(_ context.Context, remoteItemID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastID = remoteItemID
	f.callCnt++
	return f.url, f.err
}

func TestResolveWebURLFlushesDirtyAndRejectsOfflineOrLocalOnly(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	remote.SeedFile("Docs/Clean.docx", []byte("clean-bytes"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	resolver := &fakeWebURLResolver{url: "https://contoso-my.sharepoint.com/personal/user/Docs/Clean.docx?web=1"}
	pfs.SetWebURLResolver(resolver)

	// 1. Clean synced entry resolves immediately.
	gotURL, gotEntry, err := pfs.ResolveWebURL(ctx, "Docs/Clean.docx")
	if err != nil || gotURL != resolver.url || gotEntry == nil {
		t.Fatalf("ResolveWebURL(clean) = %q, %+v, %v", gotURL, gotEntry, err)
	}

	// 2. Dirty newly created entry is flushed & rebound before FetchWebURL is called.
	created, err := pfs.CreateFileLocal(ctx, "Docs/New.docx", true, now)
	if err != nil {
		t.Fatal(err)
	}
	fh, _, err := pfs.OpenLocalFD(ctx, created.ItemID, os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fh.Write([]byte("new-docx-payload"))
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, created.ItemID, int64(len("new-docx-payload")), now)

	resolver.url = "https://contoso-my.sharepoint.com/personal/user/Docs/New.docx?web=1"
	gotURL, gotEntry, err = pfs.ResolveWebURL(ctx, "Docs/New.docx")
	if err != nil || gotURL != resolver.url {
		t.Fatalf("ResolveWebURL(dirty new) = %q, %v", gotURL, err)
	}
	if strings.HasPrefix(gotEntry.ItemID, blobcache.PendingItemPrefix) {
		t.Fatalf("expected dirty pending item rebound before webUrl lookup, got %q", gotEntry.ItemID)
	}

	// 3. Local-only entry (.Trash-<uid>/...) returns ErrLocalOnly.
	if err := store.UpsertEntries(ctx, []metadb.Entry{{
		ItemID:    "local:trash-1",
		Path:      ".Trash-1000/files/Trash.docx",
		Name:      "Trash.docx",
		Size:      10,
		ModTime:   now,
		SyncState: metadb.SyncClean,
	}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := pfs.ResolveWebURL(ctx, ".Trash-1000/files/Trash.docx"); !errors.Is(err, ErrLocalOnly) {
		t.Fatalf("expected ErrLocalOnly for local:* entry, got %v", err)
	}

	// 4. Offline returns syscall.ENETUNREACH.
	pfs.SetOnline(false)
	if _, _, err := pfs.ResolveWebURL(ctx, "Docs/Clean.docx"); !errors.Is(err, syscall.ENETUNREACH) {
		t.Fatalf("expected ENETUNREACH offline, got %v", err)
	}
}

type blockingStatsStore struct {
	metadb.Store
	arm       atomic.Bool
	enteredCh chan struct{}
	enterOnce sync.Once
	releaseCh chan struct{}
}

func (s *blockingStatsStore) GetCacheStats(ctx context.Context) (metadb.CacheStats, error) {
	if s.arm.Load() {
		s.enterOnce.Do(func() { close(s.enteredCh) })
		select {
		case <-s.releaseCh:
		case <-ctx.Done():
			return metadb.CacheStats{}, ctx.Err()
		}
	}
	return s.Store.GetCacheStats(ctx)
}

func TestCreateAndOpenLocalFDPreventsPrematureZeroByteUploadAndRebindRace(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("race", true)
	pfs, err := New(ctx, Config{
		Name:        "race",
		Store:       store,
		Cache:       cache,
		Upstream:    remote,
		Online:      true,
		WriteBack:   time.Millisecond,
		DeleteDelay: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC()

	// Part A: CreateAndOpenLocalFD holds writer refcount before publishing row,
	// so background workers must not upload a 0-byte file while fh is open.
	fh, created, isNew, err := pfs.CreateAndOpenLocalFD(ctx, "race/new.bin", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, now)
	if err != nil {
		t.Fatalf("CreateAndOpenLocalFD: %v", err)
	}
	if !isNew {
		t.Fatal("expected created=true for brand-new file")
	}
	if !cache.HasOpenWriters(ctx, created.ItemID) {
		t.Fatal("expected HasOpenWriters=true immediately upon return from CreateAndOpenLocalFD")
	}
	pfs.TriggerSync()
	time.Sleep(15 * time.Millisecond)
	if _, ok := remote.ReadSeededFile("race/new.bin"); ok {
		t.Fatal("background worker uploaded 0-byte file while writer handle was still open")
	}
	payload := []byte("payload")
	if _, err := fh.Write(payload); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	if err := fh.Close(); err != nil {
		t.Fatal(err)
	}
	pfs.OnWriterClosed(ctx, created.ItemID, int64(len(payload)), now)
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	if got, ok := remote.ReadSeededFile("race/new.bin"); !ok || string(got) != string(payload) {
		t.Fatalf("expected remote payload %q, got ok=%v %q", payload, ok, got)
	}

	// Part B: O_TRUNC with a stale pre-rebind pending:* Entry succeeds cleanly
	// without ErrNotFound, stray blob row, or unlinking the live .blob file.
	staleEntry, err := pfs.CreateFileLocal(ctx, "race/rebind.bin", true, now)
	if err != nil {
		t.Fatal(err)
	}
	oldID := staleEntry.ItemID
	if !strings.HasPrefix(oldID, blobcache.PendingItemPrefix) {
		t.Fatalf("expected pending item ID, got %q", oldID)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations(rebind): %v", err)
	}
	newEntry, err := store.GetByPath(ctx, "race/rebind.bin")
	if err != nil {
		t.Fatal(err)
	}
	if newEntry.ItemID == oldID {
		t.Fatalf("expected pending ID %q to rebind after upload", oldID)
	}

	wfh, updated, err := pfs.OpenLocalFDWithEntry(ctx, staleEntry, nil, os.O_WRONLY|os.O_TRUNC)
	if err != nil {
		t.Fatalf("OpenLocalFDWithEntry(stale pre-rebind O_TRUNC): %v", err)
	}
	if updated.ItemID != newEntry.ItemID {
		_ = wfh.Close()
		t.Fatalf("expected rebound ItemID %q, got %q", newEntry.ItemID, updated.ItemID)
	}
	if _, err := wfh.Write([]byte("after-rebind")); err != nil {
		_ = wfh.Close()
		t.Fatal(err)
	}
	if err := wfh.Close(); err != nil {
		t.Fatal(err)
	}
	pfs.OnWriterClosed(ctx, updated.ItemID, int64(len("after-rebind")), now)

	if rec, gErr := store.GetBlob(ctx, oldID); gErr == nil && rec != nil {
		t.Fatalf("expected no stray blob row for stale ID %q, got %+v", oldID, rec)
	}
	if !cache.HasValidBlob(ctx, newEntry.ItemID, "") {
		t.Fatalf("expected live blob for rebound ID %q to remain intact", newEntry.ItemID)
	}
}

func TestOpenLocalFDDownloadDoesNotBlockOnSyncQuotaScan(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })
	store := &blockingStatsStore{
		Store:     rawStore,
		enteredCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
	}
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 500)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("async-quota", true)
	pfs, err := New(ctx, Config{
		Name:        "async-quota",
		Store:       store,
		Cache:       cache,
		Upstream:    remote,
		Online:      true,
		WriteBack:   time.Hour,
		DeleteDelay: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		select {
		case <-store.releaseCh:
		default:
			close(store.releaseCh)
		}
		pfs.Shutdown()
	})

	// Wait for the startup quota check to complete before seeding over-quota files.
	deadline := time.Now().Add(2 * time.Second)
	for pfs.quotaCheckActive.Load() {
		if time.Now().After(deadline) {
			t.Fatal("startup quota check did not finish in time")
		}
		time.Sleep(time.Millisecond)
	}

	now := time.Now().UTC().Truncate(time.Second)
	pOld1 := bytes.Repeat([]byte("1"), 400)
	pOld2 := bytes.Repeat([]byte("2"), 400)
	pNew1 := bytes.Repeat([]byte("3"), 400)
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "old1", Path: "old1.bin", Name: "old1.bin", Size: 400, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "old2", Path: "old2.bin", Name: "old2.bin", Size: 400, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "new1", Path: "new1.bin", Name: "new1.bin", Size: 400, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	remote.SeedFile("new1.bin", pNew1, now)
	// Seed old1/old2 directly without triggering PutStream quota checks so we start over quota.
	for _, s := range []struct {
		id   string
		data []byte
		at   time.Time
	}{
		{"old1", pOld1, now.Add(-2 * time.Hour)},
		{"old2", pOld2, now.Add(-1 * time.Hour)},
	} {
		bp, rec, bErr := cache.EnsureWritableBlob(ctx, s.id, true)
		if bErr != nil {
			t.Fatal(bErr)
		}
		if wErr := os.WriteFile(bp, s.data, 0o600); wErr != nil {
			t.Fatal(wErr)
		}
		h, _, hErr := blobcache.ComputeQuickXorHash(bytes.NewReader(s.data))
		if hErr != nil {
			t.Fatal(hErr)
		}
		rec.DiskSize = int64(len(s.data))
		rec.QuickXorHash = h
		rec.State = metadb.BlobHydrated
		rec.LastAccess = s.at
		rec.UpdatedAt = s.at
		if uErr := rawStore.UpsertBlob(ctx, *rec); uErr != nil {
			t.Fatal(uErr)
		}
	}
	pfs.quotaMu.Lock()
	if pfs.quotaTimer != nil {
		pfs.quotaTimer.Stop()
		pfs.quotaTimer = nil
	}
	pfs.quotaExcludeID = ""
	pfs.quotaMu.Unlock()
	pfs.lastQuotaRunNs.Store(0)
	store.arm.Store(true)

	openCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	fh, _, err := pfs.OpenLocalFD(openCtx, "new1", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenLocalFD blocked or failed: %v", err)
	}
	_ = fh.Close()

	// Confirm the async quota worker actually started and hit the blocked GetCacheStats.
	select {
	case <-store.enteredCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected async quota worker to call GetCacheStats after PutStream")
	}

	// Unblock the async quota worker and verify it trims cache to <= 500 B while keeping new1.
	close(store.releaseCh)
	deadline = time.Now().Add(2 * time.Second)
	for {
		st, sErr := rawStore.GetCacheStats(ctx)
		if sErr == nil && st.UnpinnedBytes <= 500 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected async quota worker to trim unpinned bytes <= 500, got %+v err=%v", st, sErr)
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !cache.HasValidBlob(ctx, "new1", "") {
		t.Fatal("expected newly downloaded new1 to survive async quota eviction")
	}
}

type rebindOnRenameStore struct {
	metadb.Store
	targetID string
	once     sync.Once
	onRebind func(oldID string)
}

func (s *rebindOnRenameStore) RenameEntry(ctx context.Context, itemID, newParentID, newPath string) (*metadb.Entry, error) {
	if itemID == s.targetID && s.onRebind != nil {
		triggered := false
		s.once.Do(func() {
			triggered = true
			s.onRebind(itemID)
		})
		if triggered {
			return nil, metadb.ErrNotFound
		}
	}
	return s.Store.RenameEntry(ctx, itemID, newParentID, newPath)
}

func (s *rebindOnRenameStore) RenameEntryAtomic(ctx context.Context, itemID, newParentID, newPath string, suppressDisplacedTombstone bool) (*metadb.Entry, *metadb.Entry, bool, error) {
	if itemID == s.targetID && s.onRebind != nil {
		triggered := false
		s.once.Do(func() {
			triggered = true
			s.onRebind(itemID)
		})
		if triggered {
			return nil, nil, false, metadb.ErrNotFound
		}
	}
	return s.Store.RenameEntryAtomic(ctx, itemID, newParentID, newPath, suppressDisplacedTombstone)
}

func TestRenameEntryAsyncSurvivesConcurrentItemIDRebind(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })
	wrap := &rebindOnRenameStore{Store: rawStore}
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), wrap, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := New(ctx, Config{
		Name:        "rename-rebind",
		Store:       wrap,
		Cache:       cache,
		Online:      false,
		WriteBack:   time.Hour,
		DeleteDelay: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	fh, created, _, err := pfs.CreateAndOpenLocalFD(ctx, "dir/tmp.bin", os.O_RDWR|os.O_CREATE|os.O_TRUNC, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("hello")); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, created.ItemID, 5, now)

	const remoteID = "drive#remote-123"
	wrap.targetID = created.ItemID
	wrap.onRebind = func(oldID string) {
		committed := *created
		committed.ItemID = remoteID
		committed.Size = 5
		committed.SyncState = metadb.SyncClean
		committed.RemoteSize = 5
		committed.OrigPath = ""
		if rErr := pfs.rebindItemID(ctx, oldID, committed); rErr != nil {
			t.Errorf("rebindItemID: %v", rErr)
		}
	}

	moved, err := pfs.RenameEntryAsync(ctx, "dir/tmp.bin", "dir/final.bin")
	if err != nil {
		t.Fatalf("RenameEntryAsync failed across concurrent rebind: %v", err)
	}
	if moved.ItemID != remoteID || moved.Path != "dir/final.bin" {
		t.Fatalf("unexpected moved entry: %+v", moved)
	}
	if moved.SyncState != metadb.SyncDirtyMeta || moved.OrigPath != "dir/tmp.bin" {
		t.Fatalf("expected SyncDirtyMeta with OrigPath=dir/tmp.bin, got %+v", moved)
	}
}

func TestPermFileSyncCoalescesRapidBurstAndFlushesOnDemand(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("perm-coalesce", true)
	pfs, err := New(ctx, Config{
		Name:         "perm-coalesce",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    time.Hour,
		DeleteDelay:  -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	dir, err := pfs.MkdirLocal(ctx, "BurstDir")
	if err != nil {
		t.Fatal(err)
	}
	f1 := writeDirtyLocalFile(t, ctx, pfs, "BurstDir/a.sh", []byte("#!/bin/sh\n"))
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	putsBefore := remote.PutCalls()

	// 20 rapid chmod mutations must be coalesced instead of rewriting .odmnt.perm synchronously 20 times.
	var wantMode uint32
	for i := range 20 {
		wantMode = 0o755
		if i%2 == 1 {
			wantMode = 0o700
		}
		if _, err := pfs.ChmodEntry(ctx, f1.ItemID, wantMode); err != nil {
			t.Fatalf("ChmodEntry(%d): %v", i, err)
		}
	}
	if _, err := pfs.ChmodEntry(ctx, dir.ItemID, 0o750); err != nil {
		t.Fatalf("ChmodEntry(dir): %v", err)
	}
	if !pfs.hasPendingPermDirs() {
		t.Fatal("expected BurstDir queued in dirtyPermDirs prior to debounce/flush")
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	if pfs.hasPendingPermDirs() {
		t.Fatal("expected dirtyPermDirs empty after FlushPendingMutations")
	}
	if got := remote.PutCalls() - putsBefore; got != 1 {
		t.Fatalf("expected exactly 1 coalesced .odmnt.perm upload, got %d", got)
	}
	raw, ok := remote.ReadSeededFile("BurstDir/.odmnt.perm")
	if !ok {
		t.Fatal("expected BurstDir/.odmnt.perm uploaded after FlushPendingMutations")
	}
	pf, err := UnmarshalPermFile(raw)
	if err != nil {
		t.Fatal(err)
	}
	if pf.Self == nil || pf.Self.Mode != "0750" {
		t.Fatalf("expected self=0750, got %+v", pf.Self)
	}
	if r, ok := pf.Entries["a.sh"]; !ok || r.Mode != FormatModeOctal(wantMode) {
		t.Fatalf("expected a.sh=%s, got ok=%v %+v", FormatModeOctal(wantMode), ok, r)
	}
}

type countingDirtyScanStore struct {
	metadb.Store
	dirtyPageCalls atomic.Int64
	tombListCalls  atomic.Int64
}

func (s *countingDirtyScanStore) ListDirtyFilesPage(ctx context.Context, afterPathLower string, limit int) ([]metadb.Entry, error) {
	s.dirtyPageCalls.Add(1)
	return s.Store.ListDirtyFilesPage(ctx, afterPathLower, limit)
}

func (s *countingDirtyScanStore) ListTombstones(ctx context.Context) ([]metadb.Tombstone, error) {
	s.tombListCalls.Add(1)
	return s.Store.ListTombstones(ctx)
}

func TestClaimNextFileTaskAvoidsRedundantDirtyScansWhileSettling(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })
	wrap := &countingDirtyScanStore{Store: rawStore}
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), wrap, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("spin-check", true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Settle/del.bin", []byte("bye"), now)
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d-settle", Path: "Settle", Name: "Settle", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-del", ParentID: "d-settle", Path: "Settle/del.bin", Name: "del.bin", Size: 3, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	pfs, err := New(ctx, Config{
		Name:         "spin-check",
		Store:        wrap,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    5 * time.Second,
		DeleteDelay:  5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	// Wait deterministically for the startup initial scan to finish before resetting counters.
	deadline := time.Now().Add(2 * time.Second)
	for {
		pfs.queueMu.Lock()
		busy := pfs.structureBusy
		scanned := pfs.dbFullyScannedGen >= pfs.dirtyQueueGen.Load()
		pfs.queueMu.Unlock()
		if !busy && scanned && wrap.tombListCalls.Load() >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("startup scan did not finish in time (busy=%v scanned=%v tombCalls=%d)", busy, scanned, wrap.tombListCalls.Load())
		}
		time.Sleep(time.Millisecond)
	}
	wrap.dirtyPageCalls.Store(0)
	wrap.tombListCalls.Store(0)

	// Queue a tombstone (deleteReadyAt = now + 500ms) and 20 dirty files with SetEntryModTime.
	if err := pfs.RemoveEntryAsync(ctx, "f-del"); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		rel := fmt.Sprintf("Settle/f-%02d.bin", i)
		fh, e, _, cErr := pfs.CreateAndOpenLocalFD(ctx, rel, os.O_RDWR|os.O_CREATE|os.O_TRUNC, now)
		if cErr != nil {
			t.Fatal(cErr)
		}
		if _, wErr := fh.Write([]byte("data")); wErr != nil {
			_ = fh.Close()
			t.Fatal(wErr)
		}
		_ = fh.Close()
		pfs.OnWriterClosed(ctx, e.ItemID, 4, now)
		if sErr := pfs.SetEntryModTime(ctx, e.ItemID, now.Add(time.Second)); sErr != nil {
			t.Fatal(sErr)
		}
	}
	// Nudging workers while all items are still settling must not spin-scan SQLite.
	for range 5 {
		pfs.wakeAllFileWorkers()
		pfs.wakeStructureWorker()
		time.Sleep(5 * time.Millisecond)
	}
	if got := wrap.dirtyPageCalls.Load(); got > 2 {
		t.Fatalf("expected <= 2 ListDirtyFilesPage calls during settle window, got %d", got)
	}
	if got := wrap.tombListCalls.Load(); got != 0 {
		t.Fatalf("expected 0 ListTombstones calls before deleteReadyAt, got %d", got)
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	for i := range 20 {
		rel := fmt.Sprintf("Settle/f-%02d.bin", i)
		if data, ok := remote.ReadSeededFile(rel); !ok || string(data) != "data" {
			t.Fatalf("expected %s uploaded with 'data', got ok=%v %q", rel, ok, data)
		}
	}
}

func TestOwnerMapAndRootBlockedParityAndMutations(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d-pub", Path: "Pub", Name: "Pub", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-pub", ParentID: "d-pub", Path: "Pub/a.txt", Name: "a.txt", Size: 1, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "d-root", Path: "RootVault", Name: "RootVault", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-child", ParentID: "d-root", Path: "RootVault/secret.txt", Name: "secret.txt", Size: 1, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-override", ParentID: "d-root", Path: "RootVault/shared.txt", Name: "shared.txt", Size: 1, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	pfs, err := New(ctx, Config{
		Name:           "owner-parity",
		Store:          store,
		Cache:          cache,
		AllowOther:     true,
		HasExplicitIDs: true,
		DefaultUID:     1000,
		DefaultGID:     1000,
		WriteBack:      time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	assertParity := func(label string, entry metadb.Entry, wantBlocked bool) {
		t.Helper()
		eff := pfs.ResolvePermissions(entry.Path, entry.IsDir, &entry)
		wantFromResolve := !pfs.syncRootFiles && eff.IsRootOwned() && (eff.HasExplicitOwner || (pfs.hasExplicitIDs && pfs.defaultUID == 0))
		if wantFromResolve != wantBlocked {
			t.Fatalf("%s: ResolvePermissions blocked=%v, want %v (eff=%+v)", label, wantFromResolve, wantBlocked, eff)
		}
		if got := pfs.IsBlockedRootEntry(entry); got != wantBlocked {
			t.Fatalf("%s: IsBlockedRootEntry=%v, want %v", label, got, wantBlocked)
		}
		if got := pfs.IsBlockedRootPath(ctx, entry.Path, entry.IsDir); got != wantBlocked {
			t.Fatalf("%s: IsBlockedRootPath=%v, want %v", label, got, wantBlocked)
		}
	}

	// Mode-only chmod overrides populate permMap while leaving ownerMap empty and rootOwnerCount == 0.
	if _, err := pfs.ChmodEntry(ctx, "f-pub", 0o600); err != nil {
		t.Fatal(err)
	}
	if got := pfs.rootOwnerCount.Load(); got != 0 {
		t.Fatalf("expected rootOwnerCount=0 after mode-only chmod, got %d", got)
	}
	pfs.permMu.RLock()
	ownerLen := len(pfs.ownerMap)
	permLen := len(pfs.permMap)
	pfs.permMu.RUnlock()
	if permLen != 1 || ownerLen != 0 {
		t.Fatalf("expected permMap=1 ownerMap=0, got permMap=%d ownerMap=%d", permLen, ownerLen)
	}
	fPub, _ := store.GetByID(ctx, "f-pub")
	assertParity("mode-only file", *fPub, false)

	// Chown RootVault to UID 0: rootOwnerCount becomes 1 and blocks dir + nested children.
	rootUID := uint32(0)
	nonRootUID := uint32(1000)
	dRoot, err := pfs.ChownEntry(ctx, "d-root", &rootUID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := pfs.rootOwnerCount.Load(); got != 1 {
		t.Fatalf("expected rootOwnerCount=1 after chown dir root, got %d", got)
	}
	assertParity("root dir", *dRoot, true)
	fChild, _ := store.GetByID(ctx, "f-child")
	assertParity("child inside root dir", *fChild, true)

	// Non-root child override inside RootVault unblocks that child while sibling stays blocked.
	fOver, err := pfs.ChownEntry(ctx, "f-override", &nonRootUID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := pfs.rootOwnerCount.Load(); got != 1 {
		t.Fatalf("expected rootOwnerCount=1 with non-root child override, got %d", got)
	}
	assertParity("non-root child in root dir", *fOver, false)
	assertParity("sibling in root dir", *fChild, true)

	// Fresh inherited entry (mode-only, newer PermUpdatedNs) reverting non-root override inside RootVault => blocked.
	revertedChild := *fOver
	revertedChild.PermMode = metadb.EncodeExplicitPermMode(0o600)
	revertedChild.PermOwner = ""
	revertedChild.PermUpdatedNs = fOver.PermUpdatedNs + 10
	if eff := pfs.ResolvePermissions(revertedChild.Path, false, &revertedChild); !eff.IsRootOwned() || !eff.HasExplicitOwner {
		t.Fatalf("fresh mode-only entry inside root dir: ResolvePermissions=%+v, want root", eff)
	}
	if !pfs.IsBlockedRootEntry(revertedChild) {
		t.Fatalf("fresh mode-only entry inside root dir: IsBlockedRootEntry=false, want true")
	}
	// Persist the revert to SQLite without updating permMap yet to verify IsBlockedRootPath also returns true.
	if _, err := store.UpdateEntryPermissions(ctx, revertedChild.ItemID, revertedChild.PermMode, "", "", revertedChild.PermUpdatedNs); err != nil {
		t.Fatal(err)
	}
	if !pfs.IsBlockedRootPath(ctx, revertedChild.Path, false) {
		t.Fatalf("fresh mode-only entry inside root dir: IsBlockedRootPath=false, want true")
	}
	// Restore fOver in SQLite so subsequent ReloadPermCache sees the non-root override.
	if _, err := store.UpdateEntryPermissions(ctx, fOver.ItemID, fOver.PermMode, fOver.PermOwner, fOver.PermGroup, revertedChild.PermUpdatedNs+10); err != nil {
		t.Fatal(err)
	}
	fOver, _ = store.GetByID(ctx, "f-override")
	pfs.putPermCacheEntry(*fOver)

	// Stale entry carrying PermOwner="root" must not override a newer mode-only revert stored in permMap.
	if _, err := pfs.ChownEntry(ctx, "f-pub", &rootUID, nil); err != nil {
		t.Fatal(err)
	}
	stalePubRoot, _ := store.GetByID(ctx, "f-pub")
	if got := pfs.rootOwnerCount.Load(); got != 2 {
		t.Fatalf("expected rootOwnerCount=2 after chown f-pub root, got %d", got)
	}
	// Simulate a newer mode-only revert in permMap (owner cleared, timestamp bumped).
	newerRevertNs := stalePubRoot.PermUpdatedNs + 100
	if _, err := store.UpdateEntryPermissions(ctx, "f-pub", metadb.EncodeExplicitPermMode(0o600), "", "", newerRevertNs); err != nil {
		t.Fatal(err)
	}
	freshPub, _ := store.GetByID(ctx, "f-pub")
	pfs.putPermCacheEntry(*freshPub)
	if got := pfs.rootOwnerCount.Load(); got != 1 {
		t.Fatalf("expected rootOwnerCount=1 after reverting f-pub owner, got %d", got)
	}
	// Check stale entry directly against IsBlockedRootEntry and ResolvePermissions.
	effStale := pfs.ResolvePermissions(stalePubRoot.Path, false, stalePubRoot)
	if effStale.IsRootOwned() {
		t.Fatalf("expected ResolvePermissions to reject stale root entry, got %+v", effStale)
	}
	if pfs.IsBlockedRootEntry(*stalePubRoot) {
		t.Fatalf("expected IsBlockedRootEntry to reject stale root entry")
	}

	// ReloadPermCache rebuilds ownerMap and rootOwnerCount accurately.
	pfs.permMu.Lock()
	pfs.clearPermOverridesLocked()
	pfs.permMu.Unlock()
	if got := pfs.rootOwnerCount.Load(); got != 0 {
		t.Fatalf("expected rootOwnerCount=0 after clear, got %d", got)
	}
	if err := pfs.ReloadPermCache(ctx); err != nil {
		t.Fatal(err)
	}
	if got := pfs.rootOwnerCount.Load(); got != 1 {
		t.Fatalf("expected rootOwnerCount=1 after ReloadPermCache, got %d", got)
	}
	assertParity("after reload root dir", *dRoot, true)
	assertParity("after reload non-root override", *fOver, false)

	// Subtree rename preserves ownerMap and rootOwnerCount.
	pfs.SyncPermCacheRename("RootVault", "MovedVault", true)
	if got := pfs.rootOwnerCount.Load(); got != 1 {
		t.Fatalf("expected rootOwnerCount=1 after subtree rename, got %d", got)
	}
	oldChild := *fChild
	newChild := *fChild
	newChild.Path = "MovedVault/secret.txt"
	if pfs.IsBlockedRootEntry(oldChild) {
		t.Fatalf("old path should no longer be blocked after subtree rename")
	}
	if !pfs.IsBlockedRootEntry(newChild) {
		t.Fatalf("new path should remain blocked after subtree rename")
	}
	newOverride := *fOver
	newOverride.Path = "MovedVault/shared.txt"
	if pfs.IsBlockedRootEntry(newOverride) {
		t.Fatalf("non-root child override should remain unblocked after subtree rename")
	}

	// Subtree delete drops rootOwnerCount back to 0 and clears ownerMap entries.
	pfs.SyncPermCacheDelete("MovedVault", true)
	if got := pfs.rootOwnerCount.Load(); got != 0 {
		t.Fatalf("expected rootOwnerCount=0 after subtree delete, got %d", got)
	}
	if pfs.IsBlockedRootEntry(newChild) {
		t.Fatalf("deleted subtree path should no longer be blocked")
	}

	// File-level SyncPermCacheRename updates rootOwnerCount cleanly when overwriting a root entry.
	fPubEntry := *fPub
	fPubEntry.PermOwner = "root"
	fPubEntry.PermUpdatedNs = newerRevertNs + 10
	pfs.putPermCacheEntry(fPubEntry)
	if got := pfs.rootOwnerCount.Load(); got != 1 {
		t.Fatalf("expected rootOwnerCount=1 after root file entry, got %d", got)
	}
	pfs.SyncPermCacheRename("Pub/a.txt", "Pub/b.txt", false)
	if got := pfs.rootOwnerCount.Load(); got != 1 {
		t.Fatalf("expected rootOwnerCount=1 after file rename, got %d", got)
	}
	movedFile := fPubEntry
	movedFile.Path = "Pub/b.txt"
	if !pfs.IsBlockedRootEntry(movedFile) {
		t.Fatalf("renamed root file should stay blocked")
	}
	pfs.SyncPermCacheDelete("Pub/b.txt", false)
	if got := pfs.rootOwnerCount.Load(); got != 0 {
		t.Fatalf("expected rootOwnerCount=0 after file delete, got %d", got)
	}

	// HasExplicitIDs=true, DefaultUID=0: blocked when SyncRootFiles=false, unblocked when true.
	for _, syncRoot := range []bool{false, true} {
		subTmp := t.TempDir()
		subStore, sErr := metadb.OpenSQLite(filepath.Join(subTmp, "meta.db"))
		if sErr != nil {
			t.Fatal(sErr)
		}
		subCache, cErr := blobcache.NewManager(filepath.Join(subTmp, "cache"), subStore, 10*1024*1024)
		if cErr != nil {
			_ = subStore.Close()
			t.Fatal(cErr)
		}
		subFS, nErr := New(ctx, Config{
			Name:           "default-root",
			Store:          subStore,
			Cache:          subCache,
			HasExplicitIDs: true,
			DefaultUID:     0,
			DefaultGID:     0,
			SyncRootFiles:  syncRoot,
		})
		if nErr != nil {
			_ = subStore.Close()
			t.Fatal(nErr)
		}
		e := metadb.Entry{ItemID: "f-def", Path: "plain.txt", Name: "plain.txt"}
		want := !syncRoot
		if got := subFS.IsBlockedRootEntry(e); got != want {
			subFS.Shutdown()
			_ = subStore.Close()
			t.Fatalf("SyncRootFiles=%v: IsBlockedRootEntry=%v, want %v", syncRoot, got, want)
		}
		if got := subFS.hasAnyRootOverrideInRAM(); !got {
			subFS.Shutdown()
			_ = subStore.Close()
			t.Fatalf("expected hasAnyRootOverrideInRAM=true for explicit defaultUID=0")
		}
		subFS.Shutdown()
		_ = subStore.Close()
	}
}

func TestDelayedScheduleCoalescesWakeupsAndPreemptsEarlierDeadline(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("coalesce-check", true)
	now := time.Now().UTC().Truncate(time.Second)

	pfs, err := New(ctx, Config{
		Name:           "coalesce-check",
		Store:          store,
		Cache:          cache,
		Upstream:       remote,
		Online:         true,
		Bootstrapped:   true,
		AllowOther:     true,
		HasExplicitIDs: true,
		DefaultUID:     1000,
		DefaultGID:     1000,
		WriteBack:      5 * time.Second,
		DeleteDelay:    5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	// Wait for startup initial scan across all workers to finish before resetting fileTaskScans.
	deadline := time.Now().Add(2 * time.Second)
	for {
		pfs.queueMu.Lock()
		busy := pfs.structureBusy
		scanned := pfs.dbFullyScannedGen >= pfs.dirtyQueueGen.Load()
		pfs.queueMu.Unlock()
		if !busy && scanned && pfs.fileTaskScans.Load() >= int64(pfs.uploadWorkers) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("startup scan did not finish in time (busy=%v scanned=%v scans=%d)", busy, scanned, pfs.fileTaskScans.Load())
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond)
	pfs.fileTaskScans.Store(0)

	// 1. Queue 50 delayed files: delayed wakeups must coalesce instead of scanning O(N^2).
	for i := range 50 {
		rel := fmt.Sprintf("Burst/f-%02d.bin", i)
		fh, e, _, cErr := pfs.CreateAndOpenLocalFD(ctx, rel, os.O_RDWR|os.O_CREATE|os.O_TRUNC, now)
		if cErr != nil {
			t.Fatal(cErr)
		}
		if _, wErr := fh.Write([]byte("payload")); wErr != nil {
			_ = fh.Close()
			t.Fatal(wErr)
		}
		_ = fh.Close()
		pfs.OnWriterClosed(ctx, e.ItemID, 7, now)
	}
	time.Sleep(50 * time.Millisecond)
	if scans := pfs.fileTaskScans.Load(); scans > 2 {
		t.Fatalf("expected <= 2 claimNextFileTask scans during settle window for 50 delayed files, got %d", scans)
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	// 2. Shorter-delay preemption: schedule A at 5s, then B at 30ms; B must upload promptly.
	writeAndClose := func(rel, body string) *metadb.Entry {
		t.Helper()
		fh, e, _, cErr := pfs.CreateAndOpenLocalFD(ctx, rel, os.O_RDWR|os.O_CREATE|os.O_TRUNC, now)
		if cErr != nil {
			t.Fatal(cErr)
		}
		if _, wErr := fh.Write([]byte(body)); wErr != nil {
			_ = fh.Close()
			t.Fatal(wErr)
		}
		_ = fh.Close()
		pfs.OnWriterClosed(ctx, e.ItemID, int64(len(body)), now)
		updated, err := store.GetByID(ctx, e.ItemID)
		if err != nil {
			t.Fatal(err)
		}
		return updated
	}

	pfs.SetWriteBack(5 * time.Second)
	eA := writeAndClose("Preempt/slow.txt", "slow")

	pfs.SetWriteBack(30 * time.Millisecond)
	_ = writeAndClose("Preempt/fast.txt", "fast")

	waitDeadline := time.Now().Add(1500 * time.Millisecond)
	for {
		if data, ok := remote.ReadSeededFile("Preempt/fast.txt"); ok && string(data) == "fast" {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("shorter-delay file Preempt/fast.txt did not preempt 5s timer and upload in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, ok := remote.ReadSeededFile("Preempt/slow.txt"); ok {
		t.Fatalf("expected Preempt/slow.txt to still be waiting on its 5s delay")
	}

	// 3. Mid-settle chown root: file sits in candidateQueue, gets chowned to root before settle expires,
	// must NEVER upload; chown back to non-root must allow it to upload.
	pfs.SetWriteBack(150 * time.Millisecond)
	eRoot := writeAndClose("MidSettle/guarded.txt", "secret")

	rootUID := uint32(0)
	nonRootUID := uint32(1000)
	if _, err := pfs.ChownEntry(ctx, eRoot.ItemID, &rootUID, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(250 * time.Millisecond)
	if _, ok := remote.ReadSeededFile("MidSettle/guarded.txt"); ok {
		t.Fatalf("mid-settle root-chowned file must never upload")
	}
	// Restore slow.txt delay to 0 so FlushPendingMutations finishes promptly.
	pfs.scheduleDirtyEntry(*eA, 0)
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := remote.ReadSeededFile("MidSettle/guarded.txt"); ok {
		t.Fatalf("root-chowned file must remain local-only even after FlushPendingMutations")
	}

	if _, err := pfs.ChownEntry(ctx, eRoot.ItemID, &nonRootUID, nil); err != nil {
		t.Fatal(err)
	}
	restoreDeadline := time.Now().Add(2 * time.Second)
	for {
		if data, ok := remote.ReadSeededFile("MidSettle/guarded.txt"); ok && string(data) == "secret" {
			break
		}
		if time.Now().After(restoreDeadline) {
			t.Fatalf("file did not upload after restoring non-root ownership")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestIsLocalOnlyPathEdgeCases(t *testing.T) {
	cases := []struct {
		path string
		want bool
	}{
		{".Trash-1000", true},
		{".trash-0/files/a", true},
		{"/.Trash-1000/info", true},
		{"./.Trash-1000/a", true},
		{"\r\n.Trash-1000/a", true},
		{"  .Trash-1000/a", false},
		{".Trash-1000\\a", true},
		{"dir-00/file.bin", false},
		{".Trash-", false},
		{".Trash-abc", false},
		{".Trash-1000x", false},
		{".trash-1000a/b", false},
		{"foo/.Trash-1000/a", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := IsLocalOnlyPath(tc.path); got != tc.want {
			t.Errorf("IsLocalOnlyPath(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}
}

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestDownloadQueueAndTransferLogging(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("dl-log-test", true)
	var logBuf lockedLogBuffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	pfs, err := New(ctx, Config{
		Name:          "dl-log-test",
		Store:         store,
		Cache:         cache,
		Upstream:      remote,
		Online:        true,
		Bootstrapped:  true,
		UploadWorkers: 2,
		WriteBack:     time.Hour,
		DeleteDelay:   -1,
		Logger:        logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	pinPayload := bytes.Repeat([]byte("P"), 128)
	pinQXH, _, _ := blobcache.ComputeQuickXorHash(bytes.NewReader(pinPayload))
	hydPayload := bytes.Repeat([]byte("H"), 96)
	hydQXH, _, _ := blobcache.ComputeQuickXorHash(bytes.NewReader(hydPayload))
	rngPayload := bytes.Repeat([]byte("R"), 200)
	rngQXH, _, _ := blobcache.ComputeQuickXorHash(bytes.NewReader(rngPayload))

	remote.SeedFile("SecretDir/pinned.bin", pinPayload, now)
	remote.SeedFile("SecretDir/private.bin", hydPayload, now)
	remote.SeedFile("SecretDir/range.bin", rngPayload, now)
	remote.SeedFile("SecretDir/"+PermMetaFileName, []byte(`{"version":1}`), now)

	if err := store.SetPin(ctx, "SecretDir/pinned.bin", false); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d-sec", Path: "SecretDir", Name: "SecretDir", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-pin", ParentID: "d-sec", Path: "SecretDir/pinned.bin", Name: "pinned.bin", Size: int64(len(pinPayload)), ModTime: now, QuickXorHash: pinQXH, SyncState: metadb.SyncClean},
		{ItemID: "f-hyd", ParentID: "d-sec", Path: "SecretDir/private.bin", Name: "private.bin", Size: int64(len(hydPayload)), ModTime: now, QuickXorHash: hydQXH, SyncState: metadb.SyncClean},
		{ItemID: "f-rng", ParentID: "d-sec", Path: "SecretDir/range.bin", Name: "range.bin", Size: int64(len(rngPayload)), ModTime: now, QuickXorHash: rngQXH, SyncState: metadb.SyncClean},
		{ItemID: "f-miss", ParentID: "d-sec", Path: "SecretDir/missing.bin", Name: "missing.bin", Size: 42, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-perm", ParentID: "d-sec", Path: "SecretDir/" + PermMetaFileName, Name: PermMetaFileName, Size: 13, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Pin hydration logs queue start + download start/completed (source=pin).
	if n, err := pfs.HydratePinned(ctx); err != nil || n != 1 {
		t.Fatalf("HydratePinned: n=%d err=%v", n, err)
	}

	// 2. Interactive on-demand hydration logs source=hydrate.
	fh, _, err := pfs.OpenLocalFD(ctx, "f-hyd", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenLocalFD: %v", err)
	}
	_ = fh.Close()

	// 3. Range stream logs source=range.
	rngEntry, err := store.GetByID(ctx, "f-rng")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := pfs.OpenRemoteRangeStream(ctx, *rngEntry, 50, 100)
	if err != nil {
		t.Fatalf("OpenRemoteRangeStream: %v", err)
	}
	if _, err := io.ReadAll(rc); err != nil {
		t.Fatal(err)
	}
	_ = rc.Close()

	// 4. Missing remote object logs "download failed" at ERROR level.
	missEntry, err := store.GetByID(ctx, "f-miss")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.FetchRemoteStream(ctx, *missEntry); err == nil {
		t.Fatal("expected error fetching missing remote object")
	}

	// 5. Hidden .odmnt.perm downloads must emit zero log lines.
	beforePerm := logBuf.String()
	permEntry, err := store.GetByID(ctx, "f-perm")
	if err != nil {
		t.Fatal(err)
	}
	prc, err := pfs.FetchRemoteStream(ctx, *permEntry)
	if err != nil {
		t.Fatalf("FetchRemoteStream perm: %v", err)
	}
	_, _ = io.ReadAll(prc)
	_ = prc.Close()
	if afterPerm := logBuf.String(); afterPerm != beforePerm {
		t.Fatalf("expected zero log lines for hidden .odmnt.perm download, got:\n%s", strings.TrimPrefix(afterPerm, beforePerm))
	}

	logs := logBuf.String()
	for _, want := range []string{
		`msg="download queue started" pending_pins=1 workers=1`,
		`msg="download started"`,
		`source=pin`,
		`active_downloads=`,
		`msg="download completed"`,
		`downloaded_bytes=128`,
		`source=hydrate`,
		`downloaded_bytes=96`,
		`source=range`,
		`downloaded_bytes=150`,
		`level=ERROR`,
		`msg="download failed"`,
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("expected log output to contain %q, got:\n%s", want, logs)
		}
	}
	for _, secret := range []string{
		"SecretDir",
		"pinned.bin",
		"private.bin",
		"range.bin",
		"missing.bin",
		PermMetaFileName,
	} {
		if strings.Contains(logs, secret) {
			t.Errorf("privacy violation: Info/Error logs must not contain path %q, got:\n%s", secret, logs)
		}
	}
}

func TestDriveQuotaRefreshAndOfflinePersistence(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("quota-test", true)
	pfs, err := New(ctx, Config{
		Name:         "quota-test",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    time.Hour,
		DeleteDelay:  -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	if _, ok := pfs.DriveQuota(); ok {
		t.Fatal("expected no DriveQuota before first refresh")
	}

	const (
		giB   = int64(1024 * 1024 * 1024)
		total = 100 * giB
		used  = 25 * giB
		free  = 75 * giB
	)
	remote.SetQuota(&fs.Usage{
		Total: fs.NewUsageValue(total),
		Used:  fs.NewUsageValue(used),
		Free:  fs.NewUsageValue(free),
	})
	if err := pfs.RefreshDriveQuota(ctx); err != nil {
		t.Fatalf("RefreshDriveQuota: %v", err)
	}
	got, ok := pfs.DriveQuota()
	if !ok || got != (DriveQuota{Total: total, Used: used, Free: free}) {
		t.Fatalf("DriveQuota() = %+v, ok=%v; want total=%d used=%d free=%d", got, ok, total, used, free)
	}

	// Empty SharePoint-style usage must not clobber cached quota.
	remote.SetQuota(&fs.Usage{})
	if err := pfs.RefreshDriveQuota(ctx); err != nil {
		t.Fatalf("RefreshDriveQuota empty: %v", err)
	}
	got, ok = pfs.DriveQuota()
	if !ok || got != (DriveQuota{Total: total, Used: used, Free: free}) {
		t.Fatalf("expected cached quota preserved after empty usage, got %+v ok=%v", got, ok)
	}

	// Reopen a fresh Fs offline on the same metadb.Store -> persisted quota available immediately.
	pfsOffline, err := New(ctx, Config{
		Name:         "quota-test",
		Store:        store,
		Cache:        cache,
		Online:       false,
		Bootstrapped: true,
		WriteBack:    time.Hour,
		DeleteDelay:  -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfsOffline.Shutdown)

	offlineQ, ok := pfsOffline.DriveQuota()
	if !ok || offlineQ != (DriveQuota{Total: total, Used: used, Free: free}) {
		t.Fatalf("offline DriveQuota() = %+v, ok=%v; want total=%d used=%d free=%d", offlineQ, ok, total, used, free)
	}
}

func TestSetHoldWritebackConcurrentWithBeginWritebackHold(t *testing.T) {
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
	pfs, err := New(ctx, Config{
		Name:     "hold-race-test",
		Store:    store,
		Cache:    cache,
		Upstream: mockremote.New("hold-race-test", true),
		Online:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := range 200 {
				pfs.SetHoldWriteback(i%2 == 0)
			}
		}()
		go func() {
			defer wg.Done()
			for range 200 {
				release := pfs.BeginWritebackHold()
				release()
			}
		}()
	}
	wg.Wait()
}

func TestNewTreatsPopulatedStoreWithoutDeltaTokenAsBootstrapped(t *testing.T) {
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

	// Empty store with no delta_token must start unbootstrapped.
	pfsEmpty, err := New(ctx, Config{Name: "empty", Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	if pfsEmpty.IsBootstrapped() {
		pfsEmpty.Shutdown()
		t.Fatal("expected empty store without delta_token to start unbootstrapped")
	}
	pfsEmpty.Shutdown()

	// Populated store with cleared delta_token must start bootstrapped so Lookups stay local.
	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d1", Path: "Docs", Name: "Docs", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	pfsPopulated, err := New(ctx, Config{Name: "populated", Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfsPopulated.Shutdown)
	if !pfsPopulated.IsBootstrapped() {
		t.Fatal("expected populated store without delta_token to start bootstrapped")
	}

	// Populated store with an in-progress delta_next_link (and empty delta_token) must start unbootstrapped.
	if err := store.SetState(ctx, metadb.StateKeyDeltaNextLink, "https://graph.local/delta?page=2"); err != nil {
		t.Fatal(err)
	}
	pfsPartial, err := New(ctx, Config{Name: "partial", Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfsPartial.Shutdown)
	if pfsPartial.IsBootstrapped() {
		t.Fatal("expected store with delta_next_link and no delta_token to start unbootstrapped")
	}
}

type countingListRemote struct {
	*mockremote.Fs
	calls   atomic.Int64
	entered chan struct{}
	release chan struct{}
}

func (c *countingListRemote) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if c.calls.Add(1) == 1 && c.entered != nil {
		close(c.entered)
	}
	if c.release != nil {
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c.Fs.List(ctx, dir)
}

func TestEnsureDirListedMemoizesAndCoalesces(t *testing.T) {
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
	baseRemote := mockremote.New("od-lazy", true)
	baseRemote.SeedFile("hello.txt", []byte("hi"), time.Now().UTC().Truncate(time.Second))
	remote := &countingListRemote{
		Fs:      baseRemote,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}

	pfs, err := New(ctx, Config{
		Name:         "od-lazy",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	const callers = 10
	type result struct {
		fetched bool
		err     error
	}
	results := make(chan result, callers)
	for range callers {
		go func() {
			fetched, lErr := pfs.EnsureDirListed(ctx, "")
			results <- result{fetched: fetched, err: lErr}
		}()
	}

	<-remote.entered
	// Give other goroutines a brief moment to join the in-flight request.
	time.Sleep(25 * time.Millisecond)
	close(remote.release)

	fetchedCount := 0
	for range callers {
		res := <-results
		if res.err != nil {
			t.Fatalf("EnsureDirListed error: %v", res.err)
		}
		if res.fetched {
			fetchedCount++
		}
	}
	if got := remote.calls.Load(); got != 1 {
		t.Fatalf("expected 1 coalesced upstream.List call, got %d", got)
	}
	if fetchedCount != callers {
		t.Fatalf("expected all %d coalesced callers to observe fetched=true, got %d", callers, fetchedCount)
	}

	// Sequential call within TTL must hit the memoized entry without calling upstream.List.
	fetched, err := pfs.EnsureDirListed(ctx, "")
	if err != nil || fetched {
		t.Fatalf("expected memoized (false, nil), got (%v, %v)", fetched, err)
	}
	if got := remote.calls.Load(); got != 1 {
		t.Fatalf("expected upstream.List count to remain 1, got %d", got)
	}

	// SetBootstrapped(true) clears lazyListedDirs and makes EnsureDirListed a no-op.
	pfs.SetBootstrapped(true)
	fetched, err = pfs.EnsureDirListed(ctx, "")
	if err != nil || fetched {
		t.Fatalf("expected bootstrapped no-op (false, nil), got (%v, %v)", fetched, err)
	}
	if got := remote.calls.Load(); got != 1 {
		t.Fatalf("expected upstream.List count to remain 1 after bootstrap, got %d", got)
	}
}

type purgeThresholdWrapperFs struct {
	*mockremote.Fs
	mu         sync.Mutex
	tooLarge   map[string]bool
	failErr    map[string]error
	purgeCalls []string
}

func (w *purgeThresholdWrapperFs) Features() *fs.Features {
	feat := *w.Fs.Features()
	feat.Purge = func(ctx context.Context, dir string) error {
		w.mu.Lock()
		w.purgeCalls = append(w.purgeCalls, dir)
		if err, ok := w.failErr[dir]; ok {
			w.mu.Unlock()
			return err
		}
		isTooLarge := w.tooLarge[dir]
		w.mu.Unlock()
		if isTooLarge {
			return errors.New("notSupported: tooManyResources: The attempted operation is prohibited because it exceeds the list view threshold.")
		}
		return w.Fs.Purge(ctx, dir)
	}
	return &feat
}

func TestPurgeRemoteDirTooManyResourcesFallback(t *testing.T) {
	ctx := context.Background()
	pfs, remote, _, _ := setupPinFSTest(t, true)
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	for _, p := range []string{
		"bigdir/root.txt",
		"bigdir/small_sub/a.txt",
		"bigdir/small_sub/b.txt",
		"bigdir/huge_sub/mid.txt",
		"bigdir/huge_sub/leaf/c.txt",
		"other/keep.txt",
	} {
		if _, err := remote.Put(ctx, bytes.NewBufferString("data"), object.NewStaticObjectInfo(p, now, 4, true, nil, nil)); err != nil {
			t.Fatalf("remote.Put(%s): %v", p, err)
		}
	}

	wrapped := &purgeThresholdWrapperFs{
		Fs: remote,
		tooLarge: map[string]bool{
			"bigdir":          true,
			"bigdir/huge_sub": true,
		},
		failErr: map[string]error{
			"other":        errors.New("internalServerError: transient backend error"),
			"already-gone": errors.New("itemNotFound: The resource could not be found."),
		},
	}

	if err := pfs.purgeRemoteDir(ctx, wrapped, "already-gone"); err != nil {
		t.Fatalf("expected nil when Purge returns Graph itemNotFound, got %v", err)
	}
	if !isRemoteNotFound(errors.New("itemNotFound: The resource could not be found.")) || isRemoteNotFound(nil) || isRemoteNotFound(errors.New("internalServerError")) {
		t.Fatal("unexpected isRemoteNotFound classification")
	}

	if err := pfs.purgeRemoteDir(ctx, wrapped, "bigdir"); err != nil {
		t.Fatalf("purgeRemoteDir(bigdir) unexpected error: %v", err)
	}

	// Verify bigdir and all descendants are gone from remote.
	if _, err := remote.List(ctx, "bigdir"); !errors.Is(err, fs.ErrorDirNotFound) {
		t.Fatalf("expected bigdir to be deleted (ErrorDirNotFound), got err=%v", err)
	}

	// Verify subdirectories below threshold were purged in a single Purge call each.
	wrapped.mu.Lock()
	calls := append([]string(nil), wrapped.purgeCalls...)
	wrapped.mu.Unlock()
	gotCalls := make(map[string]int, len(calls))
	for _, c := range calls {
		gotCalls[c]++
	}
	for _, want := range []string{"bigdir", "bigdir/small_sub", "bigdir/huge_sub", "bigdir/huge_sub/leaf"} {
		if gotCalls[want] != 1 {
			t.Fatalf("expected Purge(%q) called once, got calls=%v", want, calls)
		}
	}

	// Verify non-tooManyResources errors are returned directly without falling back.
	err := pfs.purgeRemoteDir(ctx, wrapped, "other")
	if err == nil || !strings.Contains(err.Error(), "internalServerError") {
		t.Fatalf("expected internalServerError from purgeRemoteDir(other), got %v", err)
	}
	if _, err := remote.NewObject(ctx, "other/keep.txt"); err != nil {
		t.Fatalf("expected other/keep.txt to remain untouched on non-threshold error, got %v", err)
	}
}

type idOverrideObject struct {
	fs.Object
	id string
}

func (o *idOverrideObject) ID() string { return o.id }

type rebindOnPutFs struct {
	fs.Fs
	remoteID string
	once     sync.Once
	mu       sync.Mutex
	afterPut func(ro fs.Object)
}

func (f *rebindOnPutFs) setAfterPut(fn func(ro fs.Object)) {
	f.mu.Lock()
	f.afterPut = fn
	f.mu.Unlock()
}

func (f *rebindOnPutFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	ro, err := f.Fs.Put(ctx, in, src, options...)
	if err != nil {
		return nil, err
	}
	wrapped := &idOverrideObject{Object: ro, id: f.remoteID}
	f.once.Do(func() {
		f.mu.Lock()
		fn := f.afterPut
		f.mu.Unlock()
		if fn != nil {
			fn(wrapped)
		}
	})
	return wrapped, nil
}

func TestUploadSurvivesConcurrentDeltaRebindDuringPut(t *testing.T) {
	for _, tc := range []struct {
		name         string
		notifyRebind bool
	}{
		{name: "with_notify", notifyRebind: true},
		{name: "before_notify", notifyRebind: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tmp := t.TempDir()

			store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })

			cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
			if err != nil {
				t.Fatal(err)
			}

			remote := mockremote.New("od-rebind-put", true)
			remoteID := "drive#remote-" + tc.name
			var pfs *Fs
			wrapped := &rebindOnPutFs{
				Fs:       remote,
				remoteID: remoteID,
			}

			pfs, err = New(ctx, Config{
				Name:         "od-rebind-put",
				Store:        store,
				Cache:        cache,
				Upstream:     wrapped,
				Online:       true,
				Bootstrapped: true,
				WriteBack:    10 * time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pfs.Shutdown)

			now := time.Now().UTC().Truncate(time.Second)
			payload := []byte("important pdf bytes for " + tc.name)
			fh, created, _, err := pfs.CreateAndOpenLocalFD(ctx, "report.pdf", os.O_RDWR|os.O_CREATE|os.O_TRUNC, now)
			if err != nil {
				t.Fatal(err)
			}
			pendingID := created.ItemID
			if _, err := fh.Write(payload); err != nil {
				_ = fh.Close()
				t.Fatal(err)
			}
			_ = fh.Close()
			wrapped.setAfterPut(func(_ fs.Object) {
				// Simulate /delta seeing the just-uploaded file on OneDrive and rebinding
				// pendingID -> remoteID (SyncClean) before Put() returns to handleFileUpload.
				cur, gErr := store.GetByID(ctx, pendingID)
				if gErr != nil {
					t.Errorf("GetByID(pendingID) inside afterPut: %v", gErr)
					return
				}
				rebound := *cur
				rebound.ItemID = remoteID
				rebound.SyncState = metadb.SyncClean
				rebound.OrigPath = ""
				rebound.Size = int64(len(payload))
				rebound.RemoteSize = int64(len(payload))
				if rErr := store.RebindItemID(ctx, pendingID, rebound); rErr != nil {
					t.Errorf("RebindItemID inside afterPut: %v", rErr)
					return
				}
				if tc.notifyRebind {
					pfs.NotifyItemIDRebound(pendingID, remoteID)
				}
			})

			pfs.OnWriterClosed(ctx, pendingID, int64(len(payload)), now)

			if err := pfs.FlushPendingMutations(ctx); err != nil {
				t.Fatalf("FlushPendingMutations: %v", err)
			}

			// The remote object must NOT have been deleted by ro.Remove.
			ro, err := remote.NewObject(ctx, "report.pdf")
			if err != nil {
				t.Fatalf("expected report.pdf to remain on remote after concurrent delta rebind, got err=%v", err)
			}
			rc, err := ro.Open(ctx)
			if err != nil {
				t.Fatal(err)
			}
			gotBytes, _ := io.ReadAll(rc)
			_ = rc.Close()
			if !bytes.Equal(gotBytes, payload) {
				t.Fatalf("remote payload mismatch: got %q, want %q", gotBytes, payload)
			}

			entry, err := store.GetByPath(ctx, "report.pdf")
			if err != nil {
				t.Fatalf("GetByPath(report.pdf): %v", err)
			}
			if entry.ItemID != remoteID || entry.SyncState != metadb.SyncClean {
				t.Fatalf("expected clean entry with ItemID=%s, got %+v", remoteID, entry)
			}
		})
	}
}

type slowFirstPutFs struct {
	fs.Fs
	calls    atomic.Int32
	started  chan struct{}
	release  chan struct{}
	mu       sync.Mutex
	putErrs  []error
	putSizes []int
}

func (f *slowFirstPutFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	n := f.calls.Add(1)
	if n == 1 {
		close(f.started)
		// Read first chunk slowly so the concurrent O_TRUNC cancels this upload.
		buf := make([]byte, 16)
		var out bytes.Buffer
		if k, rErr := in.Read(buf); k > 0 {
			out.Write(buf[:k])
		} else if rErr != nil {
			f.mu.Lock()
			f.putErrs = append(f.putErrs, rErr)
			f.mu.Unlock()
			return nil, rErr
		}
		<-f.release
		_, rErr := io.Copy(&out, in)
		if rErr != nil {
			f.mu.Lock()
			f.putErrs = append(f.putErrs, rErr)
			f.mu.Unlock()
			return nil, rErr
		}
		f.mu.Lock()
		f.putSizes = append(f.putSizes, out.Len())
		f.mu.Unlock()
		return f.Fs.Put(ctx, bytes.NewReader(out.Bytes()), src, options...)
	}
	data, err := io.ReadAll(in)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.putSizes = append(f.putSizes, len(data))
	f.mu.Unlock()
	return f.Fs.Put(ctx, bytes.NewReader(data), src, options...)
}

func TestRapidOTruncOverwriteNoTruncatedUploadOrSelfConflict(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od-rapid-trunc", true)
	wrapped := &slowFirstPutFs{
		Fs:      remote,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	pfs, err := New(ctx, Config{
		Name:         "od-rapid-trunc",
		Store:        store,
		Cache:        cache,
		Upstream:     wrapped,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	v1 := []byte(`{"count": 1, "payload": "` + strings.Repeat("a", 200) + `"}` + "\n")
	v2 := []byte(`{"count": 2, "payload": "` + strings.Repeat("b", 400) + `"}` + "\n")

	// Write v1 and wait for the slow first upload to start reading.
	fh1, created, _, err := pfs.CreateAndOpenLocalFD(ctx, "state.json", os.O_RDWR|os.O_CREATE|os.O_TRUNC, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh1.Write(v1); err != nil {
		_ = fh1.Close()
		t.Fatal(err)
	}
	_ = fh1.Close()
	pfs.OnWriterClosed(ctx, created.ItemID, int64(len(v1)), now)

	select {
	case <-wrapped.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first upload to start")
	}

	// Overwrite with O_TRUNC while the first upload is mid-stream.
	fh2, _, err := pfs.OpenLocalFD(ctx, created.ItemID, os.O_RDWR|os.O_TRUNC)
	if err != nil {
		close(wrapped.release)
		t.Fatal(err)
	}
	if _, err := fh2.Write(v2); err != nil {
		_ = fh2.Close()
		close(wrapped.release)
		t.Fatal(err)
	}
	_ = fh2.Close()
	pfs.OnWriterClosed(ctx, created.ItemID, int64(len(v2)), now.Add(time.Second))
	close(wrapped.release)

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	// Verify the final remote object equals complete v2 and no conflicts exist.
	gotRemote, ok := remote.ReadSeededFile("state.json")
	if !ok || !bytes.Equal(gotRemote, v2) {
		t.Fatalf("remote content mismatch: ok=%v len=%d want=%d", ok, len(gotRemote), len(v2))
	}
	conflicts, err := store.ListConflicts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(conflicts) != 0 {
		t.Fatalf("expected 0 conflicts, got %+v", conflicts)
	}
	// Verify the interrupted first upload errored out instead of committing a truncated prefix.
	wrapped.mu.Lock()
	errs := append([]error(nil), wrapped.putErrs...)
	wrapped.mu.Unlock()
	if len(errs) == 0 {
		t.Fatal("expected first interrupted upload to abort with error")
	}
	// Verify local blob also matches complete v2.
	cur, err := store.GetByPath(ctx, "state.json")
	if err != nil {
		t.Fatalf("GetByPath(state.json): %v", err)
	}
	rf, err := cache.OpenRead(ctx, cur.ItemID, "")
	if err != nil {
		t.Fatalf("OpenRead local: %v", err)
	}
	gotLocal, _ := io.ReadAll(rf)
	_ = rf.Close()
	if !bytes.Equal(gotLocal, v2) {
		t.Fatalf("local content mismatch: got %q, want %q", gotLocal, v2)
	}
}

func TestRenameEntryAsyncPreservesWriteBackForDirtyContent(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od-rename-wb", true)
	pfs, err := New(ctx, Config{
		Name:         "od-rename-wb",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	fh, created, _, err := pfs.CreateAndOpenLocalFD(ctx, "tmp.json", os.O_RDWR|os.O_CREATE|os.O_TRUNC, now)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"ok": true}` + "\n")
	if _, err := fh.Write(payload); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, created.ItemID, int64(len(payload)), now)

	// Renaming a dirty-new file (atomic save pattern) must preserve WriteBack settle delay.
	before := time.Now()
	moved, err := pfs.RenameEntryAsync(ctx, "tmp.json", "target.json")
	if err != nil {
		t.Fatalf("RenameEntryAsync(tmp->target): %v", err)
	}
	pfs.schedMu.Lock()
	readyAt, hasDelay := pfs.dirtyReadyAt[moved.ItemID]
	pfs.schedMu.Unlock()
	if !hasDelay || readyAt.Before(before.Add(time.Second)) {
		t.Fatalf("expected WriteBack delay preserved for %s rename, got hasDelay=%v readyAt=%v", moved.SyncState, hasDelay, readyAt)
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	if _, err := remote.NewObject(ctx, "target.json"); err != nil {
		t.Fatalf("expected target.json uploaded after flush: %v", err)
	}

	// Renaming a clean file (pure SyncDirtyMeta move) must schedule with delay=0.
	moved2, err := pfs.RenameEntryAsync(ctx, "target.json", "moved.json")
	if err != nil {
		t.Fatalf("RenameEntryAsync(target->moved): %v", err)
	}
	pfs.schedMu.Lock()
	readyAt2, hasDelay2 := pfs.dirtyReadyAt[moved2.ItemID]
	pfs.schedMu.Unlock()
	if hasDelay2 && !readyAt2.IsZero() {
		t.Fatalf("expected zero delay for %s metadata move, got readyAt=%v", moved2.SyncState, readyAt2)
	}
}
