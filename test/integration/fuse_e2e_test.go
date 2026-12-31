//go:build linux

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/onedrive/api"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/control"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/mount"
	"github.com/SlugZero/odmount/internal/pinfs"
	"github.com/SlugZero/odmount/internal/syncer"
	"github.com/SlugZero/odmount/pkg/ipc"
	"github.com/SlugZero/odmount/test/mockgraph"
	"github.com/SlugZero/odmount/test/mockremote"
)

func skipIfFUSEUnavailable(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		return
	}
	msg := err.Error()
	if strings.Contains(msg, "fusermount") || strings.Contains(msg, "operation not permitted") || strings.Contains(msg, "Function not implemented") {
		t.Skipf("FUSE mount not permitted in current sandbox/container namespace: %v", err)
	}
	t.Fatalf("mount.Mount failed: %v", err)
}

func TestEndToEndFUSEOfflineBootOfflineWritesLiveReconnectDeltaAndDump(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skipf("/dev/fuse not available: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "meta.db")
	cacheDir := filepath.Join(tmp, "cache")
	mountDir := filepath.Join(tmp, "mnt")
	sockPath := filepath.Join(tmp, "odmntd.sock")

	now := time.Now().UTC().Truncate(time.Second)
	pinnedV1 := []byte("Contract Version 1 (readable offline)")
	cloudVideo := []byte("MP4 stream data from the cloud")

	graphSrv := mockgraph.NewServer("drive-e2e", 10)
	defer graphSrv.Close()
	remote := mockremote.New("onedrive", true)
	remote.IDPrefix = graphSrv.DriveID + "#"

	graphSrv.UpsertFolder("dir-proj", "root-id", "Projects", now)
	graphSrv.UpsertFolder("dir-vid", "root-id", "Videos", now)
	graphSrv.UpsertFile("file-contract", "dir-proj", "Contract.txt", pinnedV1, now)
	graphSrv.UpsertFile("file-video", "dir-vid", "Demo.mp4", cloudVideo, now)

	remote.SeedFile("Projects/Contract.txt", pinnedV1, now)
	remote.SeedFile("Videos/Demo.mp4", cloudVideo, now)

	// Phase 1: Initial online bootstrap & pin hydration
	{
		store1, err := metadb.OpenSQLite(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		cache1, err := blobcache.NewManager(cacheDir, store1, 50*1024*1024)
		if err != nil {
			t.Fatal(err)
		}
		pfs1, err := pinfs.New(ctx, pinfs.Config{Store: store1, Cache: cache1})
		if err != nil {
			t.Fatal(err)
		}
		if err := store1.SetPin(ctx, "Projects", true); err != nil {
			t.Fatal(err)
		}
		sy1 := syncer.New(syncer.Config{
			PinFS: pfs1,
			Connector: &fixedConnector{conn: &syncer.RemoteConnection{
				Upstream: remote,
				Delta: &syncer.HTTPGraphDeltaClient{
					HTTPClient:   http.DefaultClient,
					GraphBaseURL: graphSrv.BaseURL(),
					DriveID:      graphSrv.DriveID,
				},
			}},
		})
		if err := sy1.SyncOnce(ctx); err != nil {
			t.Fatalf("Phase 1 bootstrap SyncOnce: %v", err)
		}
		pfs1.Shutdown()
		_ = store1.Close()
	}

	// Phase 2: Cold reboot completely OFFLINE — mount FUSE BEFORE network exists!
	remote.SetOnline(false)
	remote.ResetCalls()

	store, err := metadb.OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(cacheDir, store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:                  "onedrive",
		Store:                 store,
		Cache:                 cache,
		Upstream:              nil,
		Online:                false,
		DeleteDelay:           30 * time.Millisecond,
		DownloadPriorityGrace: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pfs.Shutdown() })

	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint:  mountDir,
		AttrTimeout: 50 * time.Millisecond,
		WriteBack:   80 * time.Millisecond,
	})
	skipIfFUSEUnavailable(t, err)
	t.Cleanup(func() { _ = mounted.Unmount() })

	conn := &fixedConnector{
		offline: true,
		conn: &syncer.RemoteConnection{
			Upstream: remote,
			Delta: &syncer.HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		},
	}
	sy := syncer.New(syncer.Config{PinFS: pfs, Connector: conn})

	ctrlSrv := control.NewServer(control.Config{
		Version:    "e2e-test",
		Remote:     "onedrive:",
		MountPoint: mountDir,
		CacheDir:   cacheDir,
		SocketPath: sockPath,
		UIAddr:     "127.0.0.1:0",
		PinFS:      pfs,
		Syncer:     sy,
	}, nil)
	ctrlCtx, ctrlCancel := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- ctrlSrv.Run(ctrlCtx) }()
	t.Cleanup(func() {
		ctrlCancel()
		<-ctrlDone
	})

	cli := ipc.NewClient(sockPath)
	for range 50 {
		if _, err := cli.Status(ctx); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Verify 2A: Directory tree is immediately browsable offline via FUSE!
	topDirs, err := os.ReadDir(mountDir)
	if err != nil || len(topDirs) != 2 {
		t.Fatalf("offline os.ReadDir failed: entries=%d err=%v", len(topDirs), err)
	}

	// Verify 2B: Pinned file reads cleanly from opaque cache via FUSE while offline!
	gotPinned, err := os.ReadFile(filepath.Join(mountDir, "Projects", "Contract.txt"))
	if err != nil || !bytes.Equal(gotPinned, pinnedV1) {
		t.Fatalf("offline pinned file read failed: got=%q err=%v", gotPinned, err)
	}

	// Verify 2C: Uncached file returns ENETUNREACH via FUSE while offline!
	_, err = os.ReadFile(filepath.Join(mountDir, "Videos", "Demo.mp4"))
	if !errors.Is(err, syscall.ENETUNREACH) {
		t.Fatalf("expected syscall.ENETUNREACH reading uncached file offline, got: %v", err)
	}

	// Verify 2D: Local offline writes & mkdirs succeed immediately with 0 network calls!
	offlineNote := []byte("Written offline on the train!")
	if err := os.Mkdir(filepath.Join(mountDir, "OfflineDrafts"), 0o755); err != nil {
		t.Fatalf("offline Mkdir failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(mountDir, "OfflineDrafts", "Idea.txt"), offlineNote, 0o644); err != nil {
		t.Fatalf("offline WriteFile failed: %v", err)
	}
	readOfflineNote, err := os.ReadFile(filepath.Join(mountDir, "OfflineDrafts", "Idea.txt"))
	if err != nil || !bytes.Equal(readOfflineNote, offlineNote) {
		t.Fatalf("offline read-back of newly written file failed: got=%q err=%v", readOfflineNote, err)
	}
	if remote.RemoteCalls() != 0 {
		t.Fatalf("expected 0 remote calls during offline FUSE phase, got %d", remote.RemoteCalls())
	}

	// Phase 3: Network comes ONLINE without remounting!
	remote.SetOnline(true)
	conn.offline = false
	if err := cli.Sync(ctx); err != nil {
		t.Fatalf("cli.Sync on reconnect failed: %v", err)
	}

	// Wait deterministically until both the remote has the uploaded bytes AND
	// metadb has committed SyncClean with the rebound non-pending ItemID.
	waitUploadedAndRebound := func(rel string, expected []byte) *metadb.Entry {
		t.Helper()
		var uploaded []byte
		var ok bool
		var entry *metadb.Entry
		var dbErr error
		for range 200 {
			uploaded, ok = remote.ReadSeededFile(rel)
			entry, dbErr = store.GetByPath(ctx, rel)
			if ok && bytes.Equal(uploaded, expected) &&
				dbErr == nil && entry != nil && entry.SyncState == metadb.SyncClean &&
				!strings.HasPrefix(entry.ItemID, blobcache.PendingItemPrefix) {
				return entry
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s upload and ItemID rebind: ok=%v got=%q dbErr=%v entry=%+v", rel, ok, uploaded, dbErr, entry)
		return nil
	}

	// Wait deterministically for offline queued folder & file to upload and rebind on reconnect
	ideaEntry := waitUploadedAndRebound("OfflineDrafts/Idea.txt", offlineNote)

	// Verify 3A-lazy: open(O_RDONLY) + fstat + close on an uncached remote file downloads nothing (e.g. rsync basis open).
	remote.ResetCalls()
	videoPath := filepath.Join(mountDir, "Videos", "Demo.mp4")
	vf, err := os.Open(videoPath)
	if err != nil {
		t.Fatalf("online lazy Open(Demo.mp4) failed: %v", err)
	}
	if st, sErr := vf.Stat(); sErr != nil || st.Size() != int64(len(cloudVideo)) {
		_ = vf.Close()
		t.Fatalf("online lazy Stat(Demo.mp4) failed: st=%v err=%v", st, sErr)
	}
	if err := vf.Close(); err != nil {
		t.Fatalf("online lazy Close(Demo.mp4) failed: %v", err)
	}
	if remote.RemoteCalls() != 0 {
		t.Fatalf("expected 0 remote calls for open+fstat+close without read, got %d", remote.RemoteCalls())
	}

	// Verify 3A: Previously uncached cloud file now streams & hydrates on demand via FUSE Read!
	gotVideo, err := os.ReadFile(videoPath)
	if err != nil || !bytes.Equal(gotVideo, cloudVideo) {
		t.Fatalf("online on-demand FUSE read failed: got=%q err=%v", gotVideo, err)
	}

	// Verify 3B: Writing a new file through FUSE uploads to OneDrive AND caches locally!
	noteContent := []byte("New note written directly via FUSE!")
	if err := os.WriteFile(filepath.Join(mountDir, "Note.md"), noteContent, 0o644); err != nil {
		t.Fatalf("online FUSE WriteFile failed: %v", err)
	}
	noteEntry := waitUploadedAndRebound("Note.md", noteContent)

	// Verify 3C: Cloud updates pinned file -> /delta sync invalidates kernel cache & re-hydrates Version 2!
	pinnedV2 := []byte("Contract Version 2 - updated from OneDrive Delta!")
	graphSrv.UpsertFile("file-contract", "dir-proj", "Contract.txt", pinnedV2, now.Add(2*time.Minute))
	remote.SeedFile("Projects/Contract.txt", pinnedV2, now.Add(2*time.Minute))

	graphSrv.UpsertFile(strings.TrimPrefix(noteEntry.ItemID, graphSrv.DriveID+"#"), "root-id", "Note.md", noteContent, now.Add(time.Minute))
	graphSrv.UpsertFolder("dir-offline-drafts", "root-id", "OfflineDrafts", now.Add(time.Minute))
	graphSrv.UpsertFile(strings.TrimPrefix(ideaEntry.ItemID, graphSrv.DriveID+"#"), "dir-offline-drafts", "Idea.txt", offlineNote, now.Add(time.Minute))

	if err := cli.Sync(ctx); err != nil {
		t.Fatalf("cli.Sync after cloud update failed: %v", err)
	}
	pinnedPath := filepath.Join(mountDir, "Projects", "Contract.txt")
	sizeVisible := false
	for range 200 {
		if st, sErr := os.Stat(pinnedPath); sErr == nil && st.Size() == int64(len(pinnedV2)) {
			sizeVisible = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !sizeVisible {
		t.Fatal("updated file size never became visible through FUSE after delta sync")
	}
	gotPinnedV2, err := os.ReadFile(pinnedPath)
	if err != nil || !bytes.Equal(gotPinnedV2, pinnedV2) {
		t.Fatalf("expected updated v2 content through FUSE after delta sync, got %q err=%v", gotPinnedV2, err)
	}

	// Phase 4: Drop offline again -> all 4 files remain readable offline & dumpable!
	remote.SetOnline(false)
	pfs.SetOnline(false)

	for rel, expected := range map[string][]byte{
		"Projects/Contract.txt":  pinnedV2,
		"Videos/Demo.mp4":        cloudVideo,
		"Note.md":                noteContent,
		"OfflineDrafts/Idea.txt": offlineNote,
	} {
		b, err := os.ReadFile(filepath.Join(mountDir, filepath.FromSlash(rel)))
		if err != nil || !bytes.Equal(b, expected) {
			t.Fatalf("Phase 4 offline read of %s failed: got=%q err=%v", rel, b, err)
		}
	}

	dumpTarget := filepath.Join(tmp, "emergency-dump")
	dumpRes, err := cli.Dump(ctx, ipc.DumpRequest{
		SourcePath:  "/",
		TargetDir:   dumpTarget,
		OfflineOnly: true,
	})
	if err != nil {
		t.Fatalf("offline cli.Dump failed: %v", err)
	}
	if dumpRes.FilesExportedFromCache != 4 || dumpRes.FilesSkippedOffline != 0 {
		t.Fatalf("unexpected offline dump stats: %+v", dumpRes)
	}
}

type fixedConnector struct {
	offline bool
	conn    *syncer.RemoteConnection
}

func (fc *fixedConnector) Connect(_ context.Context) (*syncer.RemoteConnection, error) {
	if fc.offline {
		return nil, syscall.ENETUNREACH
	}
	return fc.conn, nil
}

func TestFUSECopyPreservingModTimeDuringSlowUpload(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skipf("/dev/fuse not available: %v", err)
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

	remote := mockremote.New("onedrive", true)
	remote.PutChunkDelay = 25 * time.Millisecond
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:                "onedrive",
		Store:               store,
		Cache:               cache,
		Upstream:            remote,
		Online:              true,
		Bootstrapped:        true,
		MaxAutoHydrateBytes: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pfs.Shutdown() })
	if err := pfs.Mkdir(ctx, "Videos"); err != nil {
		t.Fatal(err)
	}

	mountDir := filepath.Join(tmp, "mnt")
	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint:  mountDir,
		AttrTimeout: 50 * time.Millisecond,
		WriteBack:   80 * time.Millisecond,
	})
	skipIfFUSEUnavailable(t, err)
	t.Cleanup(func() { _ = mounted.Unmount() })

	ctrlCtx, ctrlCancel := context.WithCancel(ctx)
	sockPath := filepath.Join(tmp, "odmntd.sock")
	ctrlSrv := control.NewServer(control.Config{
		Version:    "e2e-upload-visibility",
		Remote:     "onedrive:",
		MountPoint: mountDir,
		CacheDir:   filepath.Join(tmp, "cache"),
		SocketPath: sockPath,
		PinFS:      pfs,
	}, nil)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- ctrlSrv.Run(ctrlCtx) }()
	t.Cleanup(func() {
		ctrlCancel()
		<-ctrlDone
	})

	cli := ipc.NewClient(sockPath)
	for range 50 {
		if _, sErr := cli.Status(ctx); sErr == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	payload := bytes.Repeat([]byte("MP4VIDEO"), 16*1024) // 128 KiB -> 8 chunks * 25ms = 200ms stream

	writeAndPreserveMtime := func(dst, remoteRel, expectedBaseName string, waitBeforeUtimens time.Duration) {
		t.Helper()
		f, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatalf("OpenFile %s: %v", dst, err)
		}
		if _, err := f.Write(payload); err != nil {
			_ = f.Close()
			t.Fatalf("Write %s: %v", dst, err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close %s: %v", dst, err)
		}

		entries, lErr := cli.ListEntries(ctx, "Videos")
		if lErr != nil {
			t.Fatalf("ListEntries during staged upload: %v", lErr)
		}
		foundInUI := false
		for _, e := range entries {
			if e.Name == expectedBaseName {
				foundInUI = true
				if e.Hydration != ipc.StateQueuedUpload && e.Hydration != ipc.StateUploading {
					t.Fatalf("expected %s state queued or uploading before finish, got %q", expectedBaseName, e.Hydration)
				}
			}
		}
		if !foundInUI {
			t.Fatalf("newly added file %s missing from WebUI /v1/entries while queued/uploading: %+v", expectedBaseName, entries)
		}

		time.Sleep(waitBeforeUtimens)
		origMtime := time.Date(2026, 11, 29, 22, 12, 35, 135065317, time.UTC)
		if err := os.Chtimes(dst, origMtime, origMtime); err != nil {
			t.Fatalf("Chtimes %s: %v", dst, err)
		}

		var uploaded []byte
		var ok bool
		sawActiveUploadInStatus := false
		for range 200 {
			if st, sErr := cli.Status(ctx); sErr == nil && (st.ActiveUploads > 0 || st.QueuedUploads > 0) {
				sawActiveUploadInStatus = true
			}
			uploaded, ok = remote.ReadSeededFile(remoteRel)
			if ok && bytes.Equal(uploaded, payload) {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !ok || !bytes.Equal(uploaded, payload) {
			t.Fatalf("%s upload failed when mtime was preserved after close (got %d bytes, ok=%v)", remoteRel, len(uploaded), ok)
		}
		if !sawActiveUploadInStatus {
			t.Fatalf("expected /v1/status to report active or queued uploads during transfer of %s", remoteRel)
		}
	}

	writeAndPreserveMtime(filepath.Join(mountDir, "Videos", "ClipBeforeWriteback.mp4"), "Videos/ClipBeforeWriteback.mp4", "ClipBeforeWriteback.mp4", 5*time.Millisecond)
	writeAndPreserveMtime(filepath.Join(mountDir, "Videos", "Flow.mp4"), "Videos/Flow.mp4", "Flow.mp4", 130*time.Millisecond)
}

func TestFUSEFolderCopyWithSymlinksAndNonBlockingMkdir(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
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

	remote := mockremote.New("onedrive", true)
	remote.MkdirDelay = 120 * time.Millisecond

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "onedrive",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pfs.Shutdown() })

	mountDir := filepath.Join(tmp, "mnt")
	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint:  mountDir,
		AttrTimeout: 50 * time.Millisecond,
		WriteBack:   60 * time.Millisecond,
	})
	skipIfFUSEUnavailable(t, err)
	t.Cleanup(func() { _ = mounted.Unmount() })

	start := time.Now()
	base := filepath.Join(mountDir, "ProjectCopy")
	if err := os.Mkdir(base, 0o755); err != nil {
		t.Fatalf("Mkdir ProjectCopy: %v", err)
	}
	for i := range 9 {
		sub := filepath.Join(base, fmt.Sprintf("sub-%02d", i))
		if err := os.Mkdir(sub, 0o755); err != nil {
			t.Fatalf("Mkdir %s: %v", sub, err)
		}
	}
	if err := os.WriteFile(filepath.Join(base, "sub-00", "readme.txt"), []byte("hello meld"), 0o644); err != nil {
		t.Fatalf("WriteFile readme.txt: %v", err)
	}
	linkPath := filepath.Join(base, "latest")
	if err := os.Symlink("sub-00/readme.txt", linkPath); err != nil {
		t.Fatalf("Symlink failed: %v", err)
	}
	elapsedLocal := time.Since(start)
	if elapsedLocal >= 600*time.Millisecond {
		t.Fatalf("expected non-blocking local folder+file+symlink copy (< 600ms despite 1.2s upstream Mkdir RTT), took %v", elapsedLocal)
	}

	fi, err := os.Lstat(linkPath)
	if err != nil {
		t.Fatalf("Lstat symlink: %v", err)
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected ModeSymlink on %s, got %v", linkPath, fi.Mode())
	}
	gotTarget, err := os.Readlink(linkPath)
	if err != nil || gotTarget != "sub-00/readme.txt" {
		t.Fatalf("Readlink mismatch: got %q err=%v", gotTarget, err)
	}
	derefBytes, err := os.ReadFile(linkPath)
	if err != nil || string(derefBytes) != "hello meld" {
		t.Fatalf("unexpected dereferenced content: %q err=%v", derefBytes, err)
	}

	syncedAll := false
	for range 250 {
		_, hasFile := remote.ReadSeededFile("ProjectCopy/sub-00/readme.txt")
		linkBytes, hasLink := remote.ReadSeededFile("ProjectCopy/latest.rclonelink")
		if hasFile && hasLink && string(linkBytes) == "sub-00/readme.txt" && remote.HasDir("ProjectCopy/sub-08") {
			syncedAll = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !syncedAll {
		t.Fatalf("expected empty folders, file, and .rclonelink to finish syncing in background")
	}

	// Switch offline: creating a new symlink offline now ALSO works locally and syncs on reconnect!
	remote.SetOnline(false)
	pfs.SetOnline(false)
	offlineLink := filepath.Join(base, "offline-link")
	if err := os.Symlink("sub-00/readme.txt", offlineLink); err != nil {
		t.Fatalf("expected offline Symlink to succeed locally, got %v", err)
	}
	offlineTarget, err := os.Readlink(offlineLink)
	if err != nil || offlineTarget != "sub-00/readme.txt" {
		t.Fatalf("expected offline symlink readable immediately, got target=%q err=%v", offlineTarget, err)
	}
}

func TestFUSEKernelFlockPosixLocksHashSkipAndFastRmRfPurge(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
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

	remote := mockremote.New("onedrive", true)
	now := time.Now().UTC().Truncate(time.Second)
	origBytes := []byte("lock-and-hash-skip-payload")
	remote.SeedFile("lockfile.dat", origBytes, now)
	for d := range 4 {
		for f := range 15 {
			remote.SeedFile(fmt.Sprintf("NodeModules/pkg-%02d/index-%02d.js", d, f), []byte("module.exports = {};"), now)
		}
	}

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:        "onedrive",
		Store:       store,
		Cache:       cache,
		Upstream:    remote,
		Online:      true,
		DeleteDelay: 120 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pfs.Shutdown() })
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	mountDir := filepath.Join(tmp, "mnt")
	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint:  mountDir,
		AttrTimeout: 50 * time.Millisecond,
		WriteBack:   40 * time.Millisecond,
	})
	skipIfFUSEUnavailable(t, err)
	t.Cleanup(func() { _ = mounted.Unmount() })

	// 1. Real kernel flock(2) across two open file descriptors on the FUSE mount!
	lockTarget := filepath.Join(mountDir, "lockfile.dat")
	f1, err := os.OpenFile(lockTarget, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open f1: %v", err)
	}
	defer f1.Close()
	f2, err := os.OpenFile(lockTarget, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open f2: %v", err)
	}
	defer f2.Close()

	if err := syscall.Flock(int(f1.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("Flock f1 LOCK_EX: %v", err)
	}
	if err := syscall.Flock(int(f2.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("expected EWOULDBLOCK on conflicting FUSE flock f2, got %v", err)
	}
	_ = syscall.Flock(int(f1.Fd()), syscall.LOCK_UN)
	_ = f1.Close()
	_ = f2.Close()

	// 2. Rewrite identical bytes -> QuickXorHash check skips redundant Put upload!
	remote.ResetCalls()
	if err := os.WriteFile(lockTarget, origBytes, 0o644); err != nil {
		t.Fatalf("WriteFile identical bytes: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if remote.PutCalls() != 0 {
		t.Fatalf("expected 0 PutCalls when rewritten bytes have identical QuickXorHash, got %d", remote.PutCalls())
	}

	// 3. Fast `rm -rf` (`os.RemoveAll`) on 60-file nested folder coalesces into 1 Purge!
	remote.ResetCalls()
	rmStart := time.Now()
	if err := os.RemoveAll(filepath.Join(mountDir, "NodeModules")); err != nil {
		t.Fatalf("os.RemoveAll NodeModules: %v", err)
	}
	if elapsed := time.Since(rmStart); elapsed > 500*time.Millisecond {
		t.Fatalf("expected local os.RemoveAll of 65 FUSE nodes in < 500ms, took %v", elapsed)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if remote.RemoveCalls() != 0 || remote.PurgeCalls() != 1 {
		t.Fatalf("expected 0 RemoveCalls and 1 PurgeCall for rm -rf NodeModules, got remove=%d purge=%d", remote.RemoveCalls(), remote.PurgeCalls())
	}
}

func TestFUSEPermissionsInheritanceAndRoundTrip(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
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

	remote := mockremote.New("onedrive", true)
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "onedrive",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		DeleteDelay:  20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pfs.Shutdown() })

	mountDir := filepath.Join(tmp, "mnt")
	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint:  mountDir,
		AttrTimeout: 50 * time.Millisecond,
		WriteBack:   30 * time.Millisecond,
	})
	skipIfFUSEUnavailable(t, err)
	t.Cleanup(func() { _ = mounted.Unmount() })

	sshDir := filepath.Join(mountDir, ".ssh")
	if err := os.Mkdir(sshDir, 0o700); err != nil {
		t.Fatalf("Mkdir .ssh: %v", err)
	}
	if err := os.Chmod(sshDir, 0o700); err != nil {
		t.Fatalf("Chmod .ssh 0700: %v", err)
	}
	keyPath := filepath.Join(sshDir, "id_ed25519")
	if err := os.WriteFile(keyPath, []byte("ssh-private-key"), 0o644); err != nil {
		t.Fatalf("WriteFile key: %v", err)
	}
	scriptPath := filepath.Join(mountDir, "build.sh")
	if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatalf("WriteFile build.sh: %v", err)
	}

	fiKey, err := os.Stat(keyPath)
	if err != nil || fiKey.Mode().Perm() != 0o600 {
		t.Fatalf("expected .ssh/id_ed25519 to inherit 0600, got %v err=%v", fiKey.Mode().Perm(), err)
	}
	fiScript, err := os.Stat(scriptPath)
	if err != nil || fiScript.Mode().Perm() != 0o755 {
		t.Fatalf("expected build.sh mode 0755, got %v err=%v", fiScript.Mode().Perm(), err)
	}

	entries, err := os.ReadDir(sshDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, de := range entries {
		if de.Name() == ".odmnt.perm" {
			t.Fatal("hidden .odmnt.perm must not appear in os.ReadDir")
		}
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}

	// Verify rmdir succeeds on an empty chmodded folder containing only hidden .odmnt.perm.
	tmpPriv := filepath.Join(mountDir, "TmpPriv")
	if err := os.Mkdir(tmpPriv, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(tmpPriv, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(tmpPriv); err != nil {
		t.Fatalf("expected rmdir TmpPriv to ignore hidden .odmnt.perm, got %v", err)
	}
}

func TestFUSECaseSensitiveSiblingsAndDirectoriesRoundTrip(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "meta.db")
	cacheDir := filepath.Join(tmp, "cache")
	mountDir := filepath.Join(tmp, "mnt")

	store, err := metadb.OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cache, err := blobcache.NewManager(cacheDir, store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("case-mock", true)
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "case-test",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    50 * time.Millisecond,
		DeleteDelay:  -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint:  mountDir,
		AttrTimeout: 50 * time.Millisecond,
		WriteBack:   30 * time.Millisecond,
	})
	skipIfFUSEUnavailable(t, err)
	t.Cleanup(func() { _ = mounted.Unmount() })

	// 1. Create res/4c.xml (2756 B) and res/4C.xml (112 B).
	resDir := filepath.Join(mountDir, "res")
	if err := os.Mkdir(resDir, 0o755); err != nil {
		t.Fatalf("Mkdir res: %v", err)
	}
	lowerData := bytes.Repeat([]byte("a"), 2756)
	upperData := bytes.Repeat([]byte("B"), 112)
	lowerPath := filepath.Join(resDir, "4c.xml")
	upperPath := filepath.Join(resDir, "4C.xml")
	if err := os.WriteFile(lowerPath, lowerData, 0o644); err != nil {
		t.Fatalf("WriteFile 4c.xml: %v", err)
	}
	if err := os.WriteFile(upperPath, upperData, 0o644); err != nil {
		t.Fatalf("WriteFile 4C.xml: %v", err)
	}

	// Both must appear in ReadDir with distinct inodes and exact contents.
	entries, err := os.ReadDir(resDir)
	if err != nil {
		t.Fatalf("ReadDir res: %v", err)
	}
	found := make(map[string]bool)
	for _, de := range entries {
		found[de.Name()] = true
	}
	if !found["4c.xml"] || !found["4C.xml"] {
		t.Fatalf("expected both 4c.xml and 4C.xml in ReadDir, got %v", found)
	}
	fiL, err := os.Stat(lowerPath)
	if err != nil {
		t.Fatal(err)
	}
	fiU, err := os.Stat(upperPath)
	if err != nil {
		t.Fatal(err)
	}
	if fiL.Sys().(*syscall.Stat_t).Ino == fiU.Sys().(*syscall.Stat_t).Ino {
		t.Fatalf("expected distinct st_ino for 4c.xml and 4C.xml")
	}
	gotL, err := os.ReadFile(lowerPath)
	if err != nil || !bytes.Equal(gotL, lowerData) {
		t.Fatalf("ReadFile 4c.xml mismatch: len=%d err=%v", len(gotL), err)
	}
	gotU, err := os.ReadFile(upperPath)
	if err != nil || !bytes.Equal(gotU, upperData) {
		t.Fatalf("ReadFile 4C.xml mismatch: len=%d err=%v", len(gotU), err)
	}

	// 2. Create colliding directories Res/a.txt and res/b.txt.
	upperResDir := filepath.Join(mountDir, "Res")
	if err := os.Mkdir(upperResDir, 0o755); err != nil {
		t.Fatalf("Mkdir Res: %v", err)
	}
	if err := os.WriteFile(filepath.Join(upperResDir, "a.txt"), []byte("upper-dir"), 0o644); err != nil {
		t.Fatalf("WriteFile Res/a.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(resDir, "b.txt"), []byte("lower-dir"), 0o644); err != nil {
		t.Fatalf("WriteFile res/b.txt: %v", err)
	}

	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	// Verify case-insensitive mockremote holds distinct clean + encoded files & dirs.
	enc4C := "res/" + metadb.EncodeCaseSegment("4C.xml", false)
	encRes := metadb.EncodeCaseSegment("Res", true)
	if r, ok := remote.ReadSeededFile("res/4c.xml"); !ok || !bytes.Equal(r, lowerData) {
		t.Fatalf("remote res/4c.xml missing or mismatched: ok=%v len=%d", ok, len(r))
	}
	if r, ok := remote.ReadSeededFile(enc4C); !ok || !bytes.Equal(r, upperData) {
		t.Fatalf("remote %s missing or mismatched: ok=%v len=%d", enc4C, ok, len(r))
	}
	if r, ok := remote.ReadSeededFile(encRes + "/a.txt"); !ok || string(r) != "upper-dir" {
		t.Fatalf("remote %s/a.txt missing or mismatched: ok=%v got=%q", encRes, ok, string(r))
	}
	if r, ok := remote.ReadSeededFile("res/b.txt"); !ok || string(r) != "lower-dir" {
		t.Fatalf("remote res/b.txt missing or mismatched: ok=%v got=%q", ok, string(r))
	}

	// 3. Deleting res/4c.xml leaves res/4C.xml intact locally and remotely.
	if err := os.Remove(lowerPath); err != nil {
		t.Fatalf("Remove res/4c.xml: %v", err)
	}
	if err := pfs.FlushPendingMutations(flushCtx); err != nil {
		t.Fatalf("FlushPendingMutations after delete: %v", err)
	}
	if got, err := os.ReadFile(upperPath); err != nil || !bytes.Equal(got, upperData) {
		t.Fatalf("expected res/4C.xml intact after deleting res/4c.xml, len=%d err=%v", len(got), err)
	}
	if r, ok := remote.ReadSeededFile(enc4C); !ok || !bytes.Equal(r, upperData) {
		t.Fatalf("expected remote %s intact after deleting res/4c.xml, ok=%v len=%d", enc4C, ok, len(r))
	}

	// 4. Fresh /delta sync decodes encoded remote names back to exact local case-sensitive paths.
	gSrv := mockgraph.NewServer("drive-case-1", 10)
	defer gSrv.Close()
	now := time.Now().UTC().Truncate(time.Second)
	gSrv.UpsertFolder("d-res", "root-id", "res", now)
	gSrv.UpsertFolder("d-Res", "root-id", metadb.EncodeCaseSegment("Res", true), now)
	gSrv.UpsertFile("f-4C", "d-res", metadb.EncodeCaseSegment("4C.xml", false), upperData, now)
	gSrv.UpsertFile("f-a", "d-Res", "a.txt", []byte("upper-dir"), now)

	tmp2 := t.TempDir()
	store2, err := metadb.OpenSQLite(filepath.Join(tmp2, "meta2.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()
	cache2, err := blobcache.NewManager(filepath.Join(tmp2, "cache2"), store2, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	pfs2, err := pinfs.New(ctx, pinfs.Config{Name: "case-sync", Store: store2, Cache: cache2, Online: false, Bootstrapped: true, DeleteDelay: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs2.Shutdown()

	deltaClient := &syncer.HTTPGraphDeltaClient{
		HTTPClient:   gSrv.HTTPServer.Client(),
		GraphBaseURL: gSrv.BaseURL(),
		DriveID:      gSrv.DriveID,
	}
	sy := syncer.New(syncer.Config{
		PinFS: pfs2,
		Connector: &fixedConnector{conn: &syncer.RemoteConnection{
			Upstream: remote,
			Delta:    deltaClient,
		}},
		PollInterval: time.Hour,
	})
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	dec4C, err := store2.GetByPath(ctx, "res/4C.xml")
	if err != nil || dec4C.ItemID != "drive-case-1#f-4C" || dec4C.RemotePath != enc4C {
		t.Fatalf("decoded res/4C.xml mismatch: %+v err=%v", dec4C, err)
	}
	decA, err := store2.GetByPath(ctx, "Res/a.txt")
	if err != nil || decA.ItemID != "drive-case-1#f-a" || decA.RemotePath != encRes+"/a.txt" {
		t.Fatalf("decoded Res/a.txt mismatch: %+v err=%v", decA, err)
	}
}

func TestFUSESpecialFilesFIFOAndLocalSocket(t *testing.T) {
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
	remote := mockremote.New("od-special-e2e", true)
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "od-special-e2e",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	mntDir := filepath.Join(tmp, "mnt")
	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint: mntDir,
		WriteBack:  10 * time.Millisecond,
	})
	skipIfFUSEUnavailable(t, err)
	t.Cleanup(func() { _ = mounted.Unmount() })

	// 1. FIFO: mkfifo, exchange bytes through kernel pipe, verify 0-byte remote file + .odmnt.perm type="fifo".
	fifoPath := filepath.Join(mntDir, "pipe.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o640); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}
	st, err := os.Lstat(fifoPath)
	if err != nil || st.Mode()&os.ModeNamedPipe == 0 {
		t.Fatalf("expected ModeNamedPipe, got st=%v err=%v", st, err)
	}

	readDone := make(chan string, 1)
	go func() {
		rf, oErr := os.OpenFile(fifoPath, os.O_RDONLY, 0)
		if oErr != nil {
			readDone <- "ERR:" + oErr.Error()
			return
		}
		defer rf.Close()
		data, rErr := io.ReadAll(rf)
		if rErr != nil {
			readDone <- "ERR:" + rErr.Error()
			return
		}
		readDone <- string(data)
	}()
	wf, err := os.OpenFile(fifoPath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open FIFO writer: %v", err)
	}
	if _, err := wf.WriteString("hello-fifo"); err != nil {
		_ = wf.Close()
		t.Fatalf("write FIFO: %v", err)
	}
	_ = wf.Close()
	if got := <-readDone; got != "hello-fifo" {
		t.Fatalf("FIFO read mismatch: got %q, want %q", got, "hello-fifo")
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	ro, err := remote.NewObject(ctx, "pipe.fifo")
	if err != nil || ro.Size() != 0 {
		t.Fatalf("expected 0-byte pipe.fifo on mock remote, got obj=%v err=%v", ro, err)
	}
	permObj, err := remote.NewObject(ctx, pinfs.PermMetaFileName)
	if err != nil {
		t.Fatalf("expected %s on mock remote: %v", pinfs.PermMetaFileName, err)
	}
	prc, err := permObj.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	permData, _ := io.ReadAll(prc)
	_ = prc.Close()
	if !strings.Contains(string(permData), `"type": "fifo"`) {
		t.Fatalf("expected .odmnt.perm to contain \"type\": \"fifo\", got:\n%s", string(permData))
	}

	// 2. Unix socket: listen + dial round-trip locally; never uploaded to mock remote.
	sockPath := filepath.Join(mntDir, "app.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("net.Listen unix: %v", err)
	}
	defer ln.Close()
	sst, err := os.Lstat(sockPath)
	if err != nil || sst.Mode()&os.ModeSocket == 0 {
		t.Fatalf("expected ModeSocket, got st=%v err=%v", sst, err)
	}
	srvDone := make(chan error, 1)
	go func() {
		conn, aErr := ln.Accept()
		if aErr != nil {
			srvDone <- aErr
			return
		}
		defer conn.Close()
		buf := make([]byte, 4)
		if _, rErr := io.ReadFull(conn, buf); rErr != nil {
			srvDone <- rErr
			return
		}
		_, wErr := conn.Write([]byte("pong"))
		srvDone <- wErr
	}()
	c, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("net.Dial unix: %v", err)
	}
	if _, err := c.Write([]byte("ping")); err != nil {
		_ = c.Close()
		t.Fatal(err)
	}
	respBuf := make([]byte, 4)
	if _, err := io.ReadFull(c, respBuf); err != nil {
		_ = c.Close()
		t.Fatal(err)
	}
	_ = c.Close()
	if string(respBuf) != "pong" {
		t.Fatalf("socket reply mismatch: got %q, want pong", string(respBuf))
	}
	if err := <-srvDone; err != nil {
		t.Fatalf("socket server error: %v", err)
	}
	if _, err := remote.NewObject(ctx, "app.sock"); err == nil {
		t.Fatal("expected local socket app.sock NOT present on mock remote")
	}

	// 3. Device node returns EPERM.
	devPath := filepath.Join(mntDir, "dev.null")
	if err := syscall.Mknod(devPath, syscall.S_IFCHR|0o600, 0); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("expected EPERM for S_IFCHR mknod, got %v", err)
	}

	_ = os.Remove(fifoPath)
	_ = os.Remove(sockPath)
}

func TestFUSEAtomicReplaceUnderConcurrentReadsAndDelta(t *testing.T) {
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

	remote := mockremote.New("od-atomic-replace", true)
	now := time.Now().UTC().Truncate(time.Second)
	initial := []byte(`{"n": 0}` + "\n")
	remote.SeedFile("test_atomic.json", initial, now)

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "od-atomic-replace",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	// Seed root and remote entry so initial target is backed by a synced remote item ID.
	initHash, _, _ := blobcache.ComputeQuickXorHash(bytes.NewReader(initial))
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "root-id", ParentID: "-", Path: "", RemotePath: "", Name: "", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "id-init", ParentID: "root-id", Path: "test_atomic.json", RemotePath: "test_atomic.json", Name: "test_atomic.json", IsDir: false, Size: int64(len(initial)), ModTime: now, QuickXorHash: initHash, RemoteHash: initHash, RemoteSize: int64(len(initial)), SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetDeltaToken(ctx, "https://graph.local/delta?token=init"); err != nil {
		t.Fatal(err)
	}

	mntDir := filepath.Join(tmp, "mnt")
	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint: mntDir,
		WriteBack:  10 * time.Millisecond,
	})
	skipIfFUSEUnavailable(t, err)
	t.Cleanup(func() { _ = mounted.Unmount() })

	// Warm initial read so cache is hydrated.
	targetPath := filepath.Join(mntDir, "test_atomic.json")
	if got, err := os.ReadFile(targetPath); err != nil || string(got) != string(initial) {
		t.Fatalf("initial read failed: got=%q err=%v", got, err)
	}

	var stop atomic.Bool
	var (
		errMu       sync.Mutex
		readErrors  []string
		writeErrors []string
		readsOK     atomic.Int64
	)
	var wg sync.WaitGroup

	// Concurrent reader loop.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			data, rErr := os.ReadFile(targetPath)
			if rErr != nil {
				errMu.Lock()
				readErrors = append(readErrors, rErr.Error())
				errMu.Unlock()
				continue
			}
			if !bytes.HasPrefix(data, []byte(`{"n": `)) {
				errMu.Lock()
				readErrors = append(readErrors, fmt.Sprintf("corrupt payload: %q", string(data)))
				errMu.Unlock()
				continue
			}
			readsOK.Add(1)
		}
	}()

	// Concurrent writer loop doing write-temp + os.Rename (POSIX os.replace) 50 times.
	const iterations = 50
	for i := 1; i < iterations; i++ {
		tmpPath := targetPath + ".tmp"
		payload := []byte(fmt.Sprintf("{\"n\": %d}\n", i))
		if wErr := os.WriteFile(tmpPath, payload, 0o644); wErr != nil {
			errMu.Lock()
			writeErrors = append(writeErrors, fmt.Sprintf("write %d: %v", i, wErr))
			errMu.Unlock()
			continue
		}
		if rErr := os.Rename(tmpPath, targetPath); rErr != nil {
			errMu.Lock()
			writeErrors = append(writeErrors, fmt.Sprintf("rename %d: %v", i, rErr))
			errMu.Unlock()
			continue
		}
		// Mid-test: simulate a /delta poll returning the displaced old remote ID.
		if i == 10 {
			sy := syncer.New(syncer.Config{
				PinFS: pfs,
				Connector: &fixedConnector{conn: &syncer.RemoteConnection{
					Upstream: remote,
					Delta: &testDeltaFetcher{
						resp: &api.DeltaResponse{
							DeltaLink: "https://graph.local/delta?token=mid",
							Value: []api.Item{
								{ID: "root-id", Name: "root", Folder: &api.FolderFacet{}, LastModifiedDateTime: api.Timestamp(now)},
								{
									ID:                   "id-init",
									Name:                 "test_atomic.json",
									Size:                 int64(len(initial)),
									File:                 &api.FileFacet{Hashes: api.HashesType{QuickXorHash: initHash}},
									LastModifiedDateTime: api.Timestamp(now),
									ParentReference:      &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"},
								},
							},
						},
					},
				}},
			})
			_ = sy.SyncOnce(ctx)
		}
	}
	stop.Store(true)
	wg.Wait()

	if len(writeErrors) > 0 {
		t.Fatalf("write errors (%d): %v", len(writeErrors), writeErrors[:min(10, len(writeErrors))])
	}
	if len(readErrors) > 0 {
		t.Fatalf("read errors (%d): %v", len(readErrors), readErrors[:min(10, len(readErrors))])
	}
	if readsOK.Load() == 0 {
		t.Fatal("expected at least one successful concurrent read")
	}

	// Verify no conflict files exist locally.
	entries, err := os.ReadDir(mntDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), ".conflict-") {
			t.Fatalf("unexpected conflict file: %s", e.Name())
		}
	}

	wantFinal := fmt.Sprintf("{\"n\": %d}\n", iterations-1)
	gotLocal, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatalf("final local read failed: %v", err)
	}
	if string(gotLocal) != wantFinal {
		t.Fatalf("final local content mismatch: got %q, want %q", gotLocal, wantFinal)
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	ro, err := remote.NewObject(ctx, "test_atomic.json")
	if err != nil {
		t.Fatalf("remote test_atomic.json missing: %v", err)
	}
	rc, err := ro.Open(ctx)
	if err != nil {
		t.Fatalf("remote Open: %v", err)
	}
	gotRemote, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(gotRemote) != wantFinal {
		t.Fatalf("final remote content mismatch: got %q, want %q", gotRemote, wantFinal)
	}
}

type testDeltaFetcher struct {
	resp *api.DeltaResponse
}

func (f *testDeltaFetcher) FetchPage(_ context.Context, _ string) (*api.DeltaResponse, error) {
	return f.resp, nil
}

func TestFUSERapidSequentialOTruncOverwritesNoSelfConflictOrTruncation(t *testing.T) {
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

	remote := mockremote.New("od-rapid-fuse", true)
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "od-rapid-fuse",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
		WriteBack:    10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	mntDir := filepath.Join(tmp, "mnt")
	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint: mntDir,
		WriteBack:  10 * time.Millisecond,
	})
	skipIfFUSEUnavailable(t, err)
	t.Cleanup(func() { _ = mounted.Unmount() })

	targetPath := filepath.Join(mntDir, "test_rapid_overwrite.json")
	items := make(map[string]map[string]any)
	const steps = 25

	for i := 1; i < steps; i++ {
		items[fmt.Sprintf("key_%04d", i)] = map[string]any{
			"index":   i,
			"payload": strings.Repeat("x", 200),
		}
		raw, mErr := json.MarshalIndent(map[string]any{
			"count": len(items),
			"items": items,
		}, "", "  ")
		if mErr != nil {
			t.Fatal(mErr)
		}
		raw = append(raw, '\n')
		if wErr := os.WriteFile(targetPath, raw, 0o644); wErr != nil {
			t.Fatalf("step %d write failed: %v", i, wErr)
		}

		got, rErr := os.ReadFile(targetPath)
		if rErr != nil {
			t.Fatalf("step %d read failed: %v", i, rErr)
		}
		var parsed struct {
			Count int `json:"count"`
		}
		if jErr := json.Unmarshal(got, &parsed); jErr != nil {
			t.Fatalf("step %d invalid JSON (len=%d): %v", i, len(got), jErr)
		}
		if parsed.Count != i {
			t.Fatalf("step %d stale count: got %d, want %d", i, parsed.Count, i)
		}
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	entries, err := os.ReadDir(mntDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), ".conflict-") {
			t.Fatalf("unexpected self-conflict file: %s", e.Name())
		}
	}

	gotLocal, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatal(err)
	}
	var parsedLocal struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(gotLocal, &parsedLocal); err != nil {
		t.Fatalf("final local JSON invalid: %v", err)
	}
	if parsedLocal.Count != steps-1 {
		t.Fatalf("final local count mismatch: got %d, want %d", parsedLocal.Count, steps-1)
	}

	ro, err := remote.NewObject(ctx, "test_rapid_overwrite.json")
	if err != nil {
		t.Fatalf("remote object missing: %v", err)
	}
	rc, err := ro.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotRemote, _ := io.ReadAll(rc)
	_ = rc.Close()
	var parsedRemote struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(gotRemote, &parsedRemote); err != nil {
		t.Fatalf("final remote JSON invalid: %v", err)
	}
	if parsedRemote.Count != steps-1 {
		t.Fatalf("final remote count mismatch: got %d, want %d", parsedRemote.Count, steps-1)
	}
}
