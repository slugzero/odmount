package pinfs

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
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

type spyDownloadFs struct {
	*mockremote.Fs
	newObjectCalls atomic.Int64
	flushCalls     atomic.Int64
	openStarted    chan struct{}
	openRelease    chan struct{}
	startOnce      sync.Once
}

func (s *spyDownloadFs) DirCacheFlush() {
	s.flushCalls.Add(1)
}

func (s *spyDownloadFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	s.newObjectCalls.Add(1)
	obj, err := s.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &spyDownloadObj{Object: obj, parent: s}, nil
}

type spyDownloadObj struct {
	fs.Object
	parent *spyDownloadFs
}

func (o *spyDownloadObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if o.parent.openStarted != nil {
		o.parent.startOnce.Do(func() { close(o.parent.openStarted) })
	}
	if o.parent.openRelease != nil {
		select {
		case <-o.parent.openRelease:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return o.Object.Open(ctx, options...)
}

func TestDownloadUsesDedicatedUpstream(t *testing.T) {
	ctx := context.Background()
	pfs, uploadRemote, store, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	uploadRemote.SeedFile("Docs/a.txt", []byte("alpha"), now)
	uploadRemote.SeedFile("Docs/b.txt", []byte("beta"), now)
	uploadRemote.SeedFile("Docs/c.txt", []byte("gamma"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	dlRemote := &spyDownloadFs{Fs: mockremote.New("dl-mock", true)}
	dlRemote.SeedFile("Docs/a.txt", []byte("alpha"), now)
	dlRemote.SeedFile("Docs/b.txt", []byte("beta"), now)
	dlRemote.SeedFile("Docs/c.txt", []byte("gamma"), now)
	pfs.SetDownloadUpstream(dlRemote)

	// Re-sync entry hashes against dlRemote? Wait: mockremote computes identical QuickXorHash for same bytes.
	uploadRemote.ResetCalls()
	dlRemote.ResetCalls()

	// 1. OpenLocalFD uses DownloadUpstream.
	entryA := mustGetByPath(t, store, "Docs/a.txt")
	fh, _, err := pfs.OpenLocalFD(ctx, entryA.ItemID, syscall.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenLocalFD: %v", err)
	}
	_ = fh.Close()

	// 2. OpenRemoteRangeStream uses DownloadUpstream.
	entryB := mustGetByPath(t, store, "Docs/b.txt")
	rc, err := pfs.OpenRemoteRangeStream(ctx, entryB, 0, -1)
	if err != nil {
		t.Fatalf("OpenRemoteRangeStream: %v", err)
	}
	_, _ = io.ReadAll(rc)
	_ = rc.Close()

	// 3. FetchRemoteStream uses DownloadUpstream.
	entryC := mustGetByPath(t, store, "Docs/c.txt")
	rc2, err := pfs.FetchRemoteStream(ctx, entryC)
	if err != nil {
		t.Fatalf("FetchRemoteStream: %v", err)
	}
	_, _ = io.ReadAll(rc2)
	_ = rc2.Close()

	if uploadRemote.RemoteCalls() != 0 {
		t.Fatalf("expected 0 calls on upload Upstream during downloads, got %d", uploadRemote.RemoteCalls())
	}
	if dlRemote.newObjectCalls.Load() != 3 {
		t.Fatalf("expected 3 NewObject calls on DownloadUpstream, got %d", dlRemote.newObjectCalls.Load())
	}

	// 4. Upload uses Upstream, NOT DownloadUpstream.
	dlCallsBefore := dlRemote.RemoteCalls()
	info := object.NewStaticObjectInfo("Docs/up.txt", now, 6, true, nil, nil)
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("upload")), info); err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if got, ok := uploadRemote.ReadSeededFile("Docs/up.txt"); !ok || string(got) != "upload" {
		t.Fatalf("expected upload on Upstream, ok=%v got=%q", ok, got)
	}
	if dlRemote.RemoteCalls() != dlCallsBefore {
		t.Fatalf("expected no upload traffic on DownloadUpstream, before=%d after=%d", dlCallsBefore, dlRemote.RemoteCalls())
	}
}

func TestInteractiveDownloadPausesNewUploadsAndResumesAfterGrace(t *testing.T) {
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

	uploadRemote := mockremote.New("up-mock", true)
	now := time.Now().UTC().Truncate(time.Second)
	uploadRemote.SeedFile("Cloud/read.bin", []byte("download-payload"), now)

	dlRemote := &spyDownloadFs{
		Fs:          mockremote.New("dl-mock", true),
		openStarted: make(chan struct{}),
		openRelease: make(chan struct{}),
	}
	dlRemote.SeedFile("Cloud/read.bin", []byte("download-payload"), now)

	pfs, err := New(ctx, Config{
		Name:                  "dl-prio",
		Store:                 store,
		Cache:                 cache,
		Upstream:              uploadRemote,
		Online:                true,
		WriteBack:             10 * time.Millisecond,
		DeleteDelay:           -1,
		DownloadPriorityGrace: 80 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)
	pfs.SetDownloadUpstream(dlRemote)

	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	readEntry := mustGetByPath(t, store, "Cloud/read.bin")

	// Start a blocking interactive download.
	dlDone := make(chan error, 1)
	go func() {
		fh, _, oErr := pfs.OpenLocalFD(ctx, readEntry.ItemID, syscall.O_RDONLY)
		if fh != nil {
			_ = fh.Close()
		}
		dlDone <- oErr
	}()
	select {
	case <-dlRemote.openStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for interactive download to start")
	}

	// Queue a dirty upload while the interactive download is active.
	uploadRemote.ResetCalls()
	info := object.NewStaticObjectInfo("Docs/queued.txt", now, 6, true, nil, nil)
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("queued")), info); err != nil {
		t.Fatal(err)
	}

	// Give background workers time that would normally suffice for WriteBack (10ms).
	time.Sleep(100 * time.Millisecond)
	if _, ok := uploadRemote.ReadSeededFile("Docs/queued.txt"); ok {
		t.Fatal("expected new background upload paused while interactive download is active")
	}

	// Release the interactive download and confirm upload resumes automatically after grace window.
	close(dlRemote.openRelease)
	if err := <-dlDone; err != nil {
		t.Fatalf("interactive download failed: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got, ok := uploadRemote.ReadSeededFile("Docs/queued.txt"); ok && string(got) == "queued" {
			goto uploaded
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("expected queued upload to resume automatically after download grace period")

uploaded:
	// Verify FlushPendingMutations bypasses download priority even during an active download.
	dlRemote2 := &spyDownloadFs{
		Fs:          mockremote.New("dl-mock-2", true),
		openStarted: make(chan struct{}),
		openRelease: make(chan struct{}),
	}
	uploadRemote.SeedFile("Cloud/read2.bin", []byte("download-2"), now)
	dlRemote2.SeedFile("Cloud/read2.bin", []byte("download-2"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	read2Entry := mustGetByPath(t, store, "Cloud/read2.bin")
	pfs.SetDownloadUpstream(dlRemote2)

	dl2Done := make(chan error, 1)
	go func() {
		fh, _, oErr := pfs.OpenLocalFD(ctx, read2Entry.ItemID, syscall.O_RDONLY)
		if fh != nil {
			_ = fh.Close()
		}
		dl2Done <- oErr
	}()
	select {
	case <-dlRemote2.openStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for second interactive download")
	}

	info2 := object.NewStaticObjectInfo("Docs/flushed.txt", now, 7, true, nil, nil)
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("flushed")), info2); err != nil {
		t.Fatal(err)
	}
	flushCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("FlushPendingMutations must bypass download priority: %v", err)
	}
	if got, ok := uploadRemote.ReadSeededFile("Docs/flushed.txt"); !ok || string(got) != "flushed" {
		t.Fatalf("expected flushed file uploaded during active download, ok=%v got=%q", ok, got)
	}
	close(dlRemote2.openRelease)
	if err := <-dl2Done; err != nil {
		t.Fatalf("second interactive download failed: %v", err)
	}
}

func TestFlushPendingMutationsReturnsImmediatelyAfterShutdown(t *testing.T) {
	ctx := context.Background()
	pfs, _, _, _ := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	info := object.NewStaticObjectInfo("Docs/pending.txt", now, 7, true, nil, nil)
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("pending")), info); err != nil {
		t.Fatal(err)
	}
	pfs.Shutdown()

	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	err := pfs.FlushPendingMutations(flushCtx)
	elapsed := time.Since(start)
	if err != context.Canceled {
		t.Fatalf("expected context.Canceled after Shutdown, got %v", err)
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("expected immediate return after Shutdown, took %v", elapsed)
	}
}
