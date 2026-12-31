//go:build linux

package mount

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/rclone/rclone/fs"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/pinfs"
	"github.com/SlugZero/odmount/internal/profiler"
	"github.com/SlugZero/odmount/internal/webui"
	"github.com/SlugZero/odmount/pkg/ipc"
	"github.com/SlugZero/odmount/test/mockremote"
)

func setupMountNodeTest(t *testing.T, online bool) (*fsRoot, *odNode, *pinfs.Fs, *mockremote.Fs) {
	t.Helper()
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

	remote := mockremote.New("od", online)
	pfs, err := pinfs.New(context.Background(), pinfs.Config{
		Name:         "odmnt-mount-test",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       online,
		Bootstrapped: true,
		WriteBack:    20 * time.Millisecond,
		DeleteDelay:  20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pfs.Shutdown() })

	rootState := newFSRoot(context.Background(), pfs)
	t.Cleanup(rootState.mountCancel)
	rootNode := rootState.newNode("root", "", true, false, 0, time.Now().UTC())
	return rootState, rootNode, pfs, remote
}

func TestLocalBlobHandleDirectReadWriteFlockAndOFDLocks(t *testing.T) {
	ctx := context.Background()
	rootState, _, pfs, remote := setupMountNodeTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	remote.SeedFile("Shared/db.sqlite", []byte("initial-header-0123456789"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	entry, err := pfs.Store().GetByPath(ctx, "Shared/db.sqlite")
	if err != nil {
		t.Fatal(err)
	}
	fileNode := rootState.newNode(entry.ItemID, entry.Path, false, false, entry.Size, entry.ModTime)

	// Open two independent handles (reader/writer A and writer B) on the SAME local blob inode!
	fhA, flagsA, errno := fileNode.Open(ctx, uint32(syscall.O_RDWR))
	if errno != 0 {
		t.Fatalf("Open handle A failed: %v", errno)
	}
	if flagsA&fuse.FOPEN_KEEP_CACHE == 0 {
		t.Fatalf("expected FOPEN_KEEP_CACHE on local blob handle, got flags=%#x", flagsA)
	}
	lbA := fhA.(*localBlobHandle)
	defer lbA.Release(ctx)

	fhB, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDWR))
	if errno != 0 {
		t.Fatalf("Open handle B failed: %v", errno)
	}
	lbB := fhB.(*localBlobHandle)
	defer lbB.Release(ctx)

	// 1. BSD flock(2) via FUSE_LK_FLOCK: exclusive lock on A blocks non-blocking lock on B!
	exFlock := &fuse.FileLock{Typ: syscall.F_WRLCK}
	if errno := lbA.Setlk(ctx, 101, exFlock, fuse.FUSE_LK_FLOCK); errno != 0 {
		t.Fatalf("Setlk flock LOCK_EX on A failed: %v", errno)
	}
	if errno := lbB.Setlk(ctx, 202, exFlock, fuse.FUSE_LK_FLOCK); errno != syscall.EAGAIN && errno != syscall.EWOULDBLOCK {
		t.Fatalf("expected EAGAIN/EWOULDBLOCK on conflicting flock from B, got %v", errno)
	}
	unFlock := &fuse.FileLock{Typ: syscall.F_UNLCK}
	if errno := lbA.Setlk(ctx, 101, unFlock, fuse.FUSE_LK_FLOCK); errno != 0 {
		t.Fatalf("unlock flock on A failed: %v", errno)
	}
	if errno := lbB.Setlk(ctx, 202, exFlock, fuse.FUSE_LK_FLOCK); errno != 0 {
		t.Fatalf("expected B to acquire flock after A unlocked, got %v", errno)
	}
	_ = lbB.Setlk(ctx, 202, unFlock, fuse.FUSE_LK_FLOCK)

	// 2. POSIX byte-range fcntl(2) lock (Linux OFD locks): range [0..7] locked on A conflicts on B,
	// while non-overlapping range [8..15] succeeds on B!
	range0 := &fuse.FileLock{Start: 0, End: 7, Typ: syscall.F_WRLCK}
	if errno := lbA.Setlk(ctx, 101, range0, 0); errno != 0 {
		t.Fatalf("OFD Setlk [0..7] on A failed: %v", errno)
	}
	if errno := lbB.Setlk(ctx, 202, range0, 0); errno != syscall.EAGAIN && errno != syscall.EWOULDBLOCK {
		t.Fatalf("expected EAGAIN on overlapping OFD byte-range [0..7] from B, got %v", errno)
	}
	range1 := &fuse.FileLock{Start: 8, End: 15, Typ: syscall.F_WRLCK}
	if errno := lbB.Setlk(ctx, 202, range1, 0); errno != 0 {
		t.Fatalf("expected non-overlapping OFD byte-range [8..15] on B to succeed, got %v", errno)
	}

	var probeOut fuse.FileLock
	if errno := lbB.Getlk(ctx, 202, range0, 0, &probeOut); errno != 0 || probeOut.Typ != syscall.F_WRLCK {
		t.Fatalf("expected Getlk on B to report conflicting F_WRLCK on [0..7], errno=%v out=%+v", errno, probeOut)
	}

	// 3. Write through handle A is immediately visible on handle B via shared kernel inode!
	newPayload := []byte("direct-pwrite-shared-inode!")
	nWritten, errno := lbA.Write(ctx, newPayload, 0)
	if errno != 0 || int(nWritten) != len(newPayload) {
		t.Fatalf("Write on A failed: n=%d errno=%v", nWritten, errno)
	}
	readBuf := make([]byte, len(newPayload))
	rr, errno := lbB.Read(ctx, readBuf, 0)
	if errno != 0 {
		t.Fatalf("Read on B failed: %v", errno)
	}
	gotSlice, st := rr.Bytes(readBuf)
	if st != fuse.OK || !bytes.Equal(gotSlice, newPayload) {
		t.Fatalf("shared-inode read mismatch: st=%v got=%q", st, gotSlice)
	}

	// Normalized attributes must report regular file mode 0644 (not internal 0600 cache mode) and updated size.
	var attrOut fuse.AttrOut
	if errno := lbB.Getattr(ctx, &attrOut); errno != 0 {
		t.Fatalf("Getattr: %v", errno)
	}
	if attrOut.Mode != (syscall.S_IFREG|defaultFileMode) || attrOut.Size != uint64(len(newPayload)) {
		t.Fatalf("unexpected Getattr: mode=%#o size=%d", attrOut.Mode, attrOut.Size)
	}
}

func TestOfflineSymlinksReaddirAndUncachedGuard(t *testing.T) {
	ctx := context.Background()
	rootState, rootNode, pfs, remote := setupMountNodeTest(t, false) // OFFLINE!
	now := time.Now().UTC().Truncate(time.Second)

	// Seed an uncached cloud-only entry directly in metadb
	if err := pfs.Store().UpsertEntries(ctx, []metadb.Entry{{
		ItemID:    "drive#cloud-1",
		Path:      "CloudOnly.bin",
		Name:      "CloudOnly.bin",
		Size:      4096,
		ModTime:   now,
		SyncState: metadb.SyncClean,
	}}); err != nil {
		t.Fatal(err)
	}

	// 1. Opening uncached file offline returns ENETUNREACH
	cloudNode := rootState.newNode("drive#cloud-1", "CloudOnly.bin", false, false, 4096, now)
	if _, _, errno := cloudNode.Open(ctx, uint32(syscall.O_RDONLY)); errno != syscall.ENETUNREACH {
		t.Fatalf("expected ENETUNREACH opening uncached file offline, got %v", errno)
	}

	// 2. Creating a symlink & reading it back works completely OFFLINE, and syncs as .rclonelink on reconnect!
	entry, err := pfs.CreateFileLocal(ctx, "target.txt", true, now)
	if err != nil {
		t.Fatal(err)
	}
	fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, syscall.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fh.Write([]byte("offline target"))
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, entry.ItemID, 14, now)

	linkRel := "latest.rclonelink"
	linkEntry, err := pfs.CreateFileLocal(ctx, linkRel, true, now)
	if err != nil {
		t.Fatal(err)
	}
	lfh, _, err := pfs.OpenLocalFD(ctx, linkEntry.ItemID, syscall.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = lfh.Write([]byte("target.txt"))
	_ = lfh.Close()
	pfs.OnWriterClosed(ctx, linkEntry.ItemID, 10, now)

	ds, errno := rootNode.Readdir(ctx)
	if errno != 0 {
		t.Fatalf("Readdir: %v", errno)
	}
	defer ds.Close()
	sawSymlink := false
	for ds.HasNext() {
		de, e := ds.Next()
		if e != 0 {
			t.Fatalf("DirStream.Next: %v", e)
		}
		if de.Name == "latest" && de.Mode == syscall.S_IFLNK {
			sawSymlink = true
		}
		if de.Name == "latest.rclonelink" {
			t.Fatal("raw .rclonelink suffix must not leak into POSIX Readdir")
		}
	}
	if !sawSymlink {
		t.Fatal("expected POSIX symlink 'latest' in Readdir")
	}

	linkNode := rootState.newNode(linkEntry.ItemID, linkRel, false, true, 10, now)
	linkTarget, errno := linkNode.Readlink(ctx)
	if errno != 0 || string(linkTarget) != "target.txt" {
		t.Fatalf("offline Readlink failed: target=%q errno=%v", linkTarget, errno)
	}

	// Reconnect and verify both target.txt and latest.rclonelink upload to OneDrive!
	remote.SetOnline(true)
	pfs.SetOnline(true)
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}
	if got, ok := remote.ReadSeededFile("latest.rclonelink"); !ok || string(got) != "target.txt" {
		t.Fatalf("expected latest.rclonelink uploaded on reconnect, ok=%v got=%q", ok, got)
	}
}

func TestMeldCopyFlushSetattrAsyncReleaseAndLeadingSpaceFolder(t *testing.T) {
	ctx := context.Background()
	rootState, _, pfs, remote := setupMountNodeTest(t, true)

	// Exact folder pattern with leading space reported from Meld copies:
	albumRel := "Media/Albums/Sample Artist/ Leading Space Album [1001] [2022]"
	dirEntry, err := pfs.MkdirLocal(ctx, albumRel)
	if err != nil {
		t.Fatalf("MkdirLocal(%q): %v", albumRel, err)
	}
	if dirEntry.Path != albumRel || dirEntry.Name != " Leading Space Album [1001] [2022]" {
		t.Fatalf("expected leading space preserved in folder name, got path=%q name=%q", dirEntry.Path, dirEntry.Name)
	}
	dirNode := rootState.newNode(dirEntry.ItemID, dirEntry.Path, true, false, 0, dirEntry.ModTime)

	// Original 2022 timestamp WITH sub-second nanoseconds (Meld compares mtimes at 100ns resolution!).
	origMtime := time.Date(2022, 5, 10, 14, 30, 12, 482910374, time.UTC)
	utimeIn := fuse.SetAttrIn{}
	utimeIn.Valid = fuse.FATTR_MTIME | fuse.FATTR_ATIME
	utimeIn.Mtime = uint64(origMtime.Unix())
	utimeIn.Mtimensec = uint32(origMtime.Nanosecond())
	utimeIn.Atime = utimeIn.Mtime
	utimeIn.Atimensec = utimeIn.Mtimensec

	// 1. Simulate Meld / shutil.copy2 / g_file_copy across 8 tracks where close(fd) runs
	// Flush synchronously, utimensat + chmod + stat run IMMEDIATELY, and FUSE Release
	// arrives asynchronously AFTER utimensat!
	for i := range 8 {
		trackName := fmt.Sprintf("%02d - Track.flac", i+1)
		trackRel := albumRel + "/" + trackName
		payload := bytes.Repeat([]byte(fmt.Sprintf("FLAC-DATA-%02d-", i+1)), 1024)

		created, cErr := pfs.CreateFileLocal(ctx, trackRel, true, time.Now().UTC())
		if cErr != nil {
			t.Fatalf("CreateFileLocal(%s): %v", trackRel, cErr)
		}
		fileNode := rootState.newNode(created.ItemID, created.Path, false, false, 0, created.ModTime)

		fh, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDWR))
		if errno != 0 {
			t.Fatalf("Open writable(%s): %v", trackRel, errno)
		}
		lbh := fh.(*localBlobHandle)

		if n, wErrno := lbh.Write(ctx, payload, 0); wErrno != 0 || int(n) != len(payload) {
			t.Fatalf("Write(%s): n=%d errno=%v", trackRel, n, wErrno)
		}

		// close(fd) step A: synchronous Flush BEFORE async Release!
		if errno := lbh.Flush(ctx); errno != 0 {
			t.Fatalf("Flush(%s): %v", trackRel, errno)
		}

		// Immediately after close(fd) returns (before Release!), SQLite and live node MUST already have full size!
		midEntry, gErr := pfs.Store().GetByPath(ctx, trackRel)
		if gErr != nil || midEntry.Size != int64(len(payload)) {
			t.Fatalf("expected non-zero size %d in SQLite immediately after Flush, got %+v err=%v", len(payload), midEntry, gErr)
		}

		// Meld copystat step: utimensat(path, origMtime) + chmod(path, 0644) while Release is still pending!
		var attrAfterUtime fuse.AttrOut
		if errno := fileNode.Setattr(ctx, nil, &utimeIn, &attrAfterUtime); errno != 0 {
			t.Fatalf("Setattr utimensat(%s): %v", trackRel, errno)
		}
		if attrAfterUtime.Size != uint64(len(payload)) {
			t.Fatalf("Setattr clobbered size to %d (expected %d)", attrAfterUtime.Size, len(payload))
		}
		if attrAfterUtime.Mtime != uint64(origMtime.Unix()) || attrAfterUtime.Mtimensec != uint32(origMtime.Nanosecond()) {
			t.Fatalf("Setattr mtime mismatch: got %d.%09d", attrAfterUtime.Mtime, attrAfterUtime.Mtimensec)
		}

		modeIn := fuse.SetAttrIn{}
		modeIn.Valid = fuse.FATTR_MODE
		modeIn.Mode = 0o644
		var attrAfterChmod fuse.AttrOut
		if errno := fileNode.Setattr(ctx, nil, &modeIn, &attrAfterChmod); errno != 0 {
			t.Fatalf("Setattr chmod(%s): %v", trackRel, errno)
		}
		if attrAfterChmod.Size != uint64(len(payload)) {
			t.Fatalf("chmod Setattr saw 0B/wrong size %d (expected %d)", attrAfterChmod.Size, len(payload))
		}

		// Delayed async FUSE Release arrives AFTER utimensat & chmod!
		if errno := lbh.Release(ctx); errno != 0 {
			t.Fatalf("Release(%s): %v", trackRel, errno)
		}

		// Verify neither Size nor preserved nanosecond ModTime was clobbered by Release!
		var statOut fuse.AttrOut
		if errno := fileNode.Getattr(ctx, nil, &statOut); errno != 0 {
			t.Fatalf("Getattr stat(%s): %v", trackRel, errno)
		}
		if statOut.Size != uint64(len(payload)) {
			t.Fatalf("track %s arrived with wrong size after Release: got %d, want %d", trackName, statOut.Size, len(payload))
		}
		if statOut.Mtime != uint64(origMtime.Unix()) || statOut.Mtimensec != uint32(origMtime.Nanosecond()) {
			t.Fatalf("Release overwrote preserved mtime on %s: got %d.%09d, want %d.%09d",
				trackName, statOut.Mtime, statOut.Mtimensec, origMtime.Unix(), origMtime.Nanosecond())
		}

		// Also verify open(O_RDONLY) + fstat(fd) returns the exact same preserved nanosecond mtime!
		roFH, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDONLY))
		if errno != 0 {
			t.Fatalf("Open O_RDONLY(%s): %v", trackRel, errno)
		}
		var fstatOut fuse.AttrOut
		if errno := fileNode.Getattr(ctx, roFH, &fstatOut); errno != 0 {
			t.Fatalf("Getattr fstat(%s): %v", trackRel, errno)
		}
		_ = roFH.(*localBlobHandle).Release(ctx)
		if fstatOut.Size != uint64(len(payload)) || fstatOut.Mtime != uint64(origMtime.Unix()) || fstatOut.Mtimensec != uint32(origMtime.Nanosecond()) {
			t.Fatalf("fstat mismatch on %s: size=%d mtime=%d.%09d",
				trackName, fstatOut.Size, fstatOut.Mtime, fstatOut.Mtimensec)
		}
	}

	// 2. Simulate GLib g_file_replace atomic overwrite via ".goutputstream-XXXXXX" -> Flush -> Rename -> utimensat -> delayed Release!
	tmpRel := albumRel + "/.goutputstream-MELD99"
	overwritePayload := bytes.Repeat([]byte("OVERWRITTEN-FLAC-"), 1500)
	tmpEntry, err := pfs.CreateFileLocal(ctx, tmpRel, true, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	tmpNode := rootState.newNode(tmpEntry.ItemID, tmpEntry.Path, false, false, 0, tmpEntry.ModTime)
	tmpFH, _, errno := tmpNode.Open(ctx, uint32(syscall.O_RDWR))
	if errno != 0 {
		t.Fatalf("Open tmp: %v", errno)
	}
	tmpLB := tmpFH.(*localBlobHandle)
	if _, errno := tmpLB.Write(ctx, overwritePayload, 0); errno != 0 {
		t.Fatalf("Write tmp: %v", errno)
	}
	if errno := tmpLB.Flush(ctx); errno != 0 {
		t.Fatalf("Flush tmp: %v", errno)
	}
	if errno := dirNode.Rename(ctx, ".goutputstream-MELD99", dirNode, "01 - Track.flac", 0); errno != 0 {
		t.Fatalf("Rename .goutputstream -> 01 - Track.flac: %v", errno)
	}
	var renAttr fuse.AttrOut
	if errno := tmpNode.Setattr(ctx, nil, &utimeIn, &renAttr); errno != 0 {
		t.Fatalf("Setattr after rename: %v", errno)
	}
	if errno := tmpLB.Release(ctx); errno != 0 {
		t.Fatalf("delayed Release after rename: %v", errno)
	}

	// 3. Flush all uploads to OneDrive and verify non-zero payloads + preserved nanosecond mtimes!
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	got01, ok := remote.ReadSeededFile(albumRel + "/01 - Track.flac")
	if !ok || !bytes.Equal(got01, overwritePayload) {
		t.Fatalf("expected overwritten 01 - Track.flac uploaded cleanly, ok=%v len=%d", ok, len(got01))
	}
	db01, err := pfs.Store().GetByPath(ctx, albumRel+"/01 - Track.flac")
	if err != nil || db01.Size != int64(len(overwritePayload)) || !db01.ModTime.Equal(origMtime) {
		t.Fatalf("expected exact size=%d and nanosecond mtime=%v after upload, got %+v err=%v",
			len(overwritePayload), origMtime, db01, err)
	}
}

func TestFUSEPermissionsChmodChownHiddenPermMetaAndRootCaller(t *testing.T) {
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
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:           "odmnt-fuse-perm-test",
		Store:          store,
		Cache:          cache,
		Upstream:       remote,
		Online:         true,
		Bootstrapped:   true,
		WriteBack:      500 * time.Millisecond,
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

	rootState := newFSRoot(ctx, pfs)
	rootNode := rootState.newNode("root", "", true, false, 0, time.Now().UTC())

	userCtx := fuse.NewContext(ctx, &fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 1000}})
	rootCtx := fuse.NewContext(ctx, &fuse.Caller{Owner: fuse.Owner{Uid: 0, Gid: 0}})

	// 1. Direct creation/mkdir of ".odmnt.perm" via FUSE must be rejected with EPERM.
	var dummyOut fuse.EntryOut
	if _, _, _, errno := rootNode.Create(userCtx, ".odmnt.perm", uint32(syscall.O_CREAT|syscall.O_RDWR), 0o644, &dummyOut); errno != syscall.EPERM {
		t.Fatalf("expected EPERM creating .odmnt.perm directly, got %v", errno)
	}
	if _, errno := rootNode.Mkdir(userCtx, ".odmnt.perm", 0o755, &dummyOut); errno != syscall.EPERM {
		t.Fatalf("expected EPERM mkdir .odmnt.perm, got %v", errno)
	}

	// 2. Create directory Vault, chmod 0700 via Setattr, and verify standard Create(mode=0644) inside
	// inherits 0600 while executable Create(mode=0755) gets 0700!
	vaultEntry, err := pfs.MkdirLocal(userCtx, "Vault")
	if err != nil {
		t.Fatal(err)
	}
	vaultNode := rootState.newNode(vaultEntry.ItemID, vaultEntry.Path, true, false, 0, vaultEntry.ModTime)

	chmod700 := fuse.SetAttrIn{}
	chmod700.Valid = fuse.FATTR_MODE
	chmod700.Mode = 0o700
	var vaultAttr fuse.AttrOut
	if errno := vaultNode.Setattr(userCtx, nil, &chmod700, &vaultAttr); errno != 0 {
		t.Fatalf("Setattr chmod 0700 Vault: %v", errno)
	}
	if vaultAttr.Mode != (syscall.S_IFDIR | 0o700) {
		t.Fatalf("expected Vault mode S_IFDIR|0700, got %#o", vaultAttr.Mode)
	}

	// Simulate standard open("Vault/config", O_CREAT|O_RDWR, 0666) under umask 022 => mode=0644.
	cfgEntry, err := pfs.CreateFileLocal(userCtx, "Vault/config", true, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	cfgEntry, err = pfs.ApplyInitialPermissions(userCtx, cfgEntry, 0o644, true, 1000, 1000, true)
	if err != nil {
		t.Fatal(err)
	}
	cfgNode := rootState.newNode(cfgEntry.ItemID, cfgEntry.Path, false, false, 0, cfgEntry.ModTime)
	var cfgAttr fuse.AttrOut
	if errno := cfgNode.Getattr(userCtx, nil, &cfgAttr); errno != 0 {
		t.Fatal(errno)
	}
	if cfgAttr.Mode != (syscall.S_IFREG|0o600) || cfgAttr.Uid != 1000 || cfgAttr.Gid != 1000 {
		t.Fatalf("expected Vault/config inherited 0600 uid=1000 gid=1000, got mode=%#o uid=%d gid=%d",
			cfgAttr.Mode, cfgAttr.Uid, cfgAttr.Gid)
	}

	// 3. Verify Vault/.odmnt.perm exists in SQLite/OneDrive after flush but is completely invisible in FUSE Readdir & Lookup!
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetByPath(ctx, "Vault/.odmnt.perm"); err != nil {
		t.Fatalf("expected Vault/.odmnt.perm in metadb: %v", err)
	}
	if _, _, err := vaultNode.resolveChildEntry(userCtx, ".odmnt.perm"); err == nil {
		t.Fatal("expected resolveChildEntry(.odmnt.perm) to return not-found in FUSE")
	}
	ds, errno := vaultNode.Readdir(userCtx)
	if errno != 0 {
		t.Fatalf("Readdir Vault: %v", errno)
	}
	defer ds.Close()
	for ds.HasNext() {
		de, e := ds.Next()
		if e != 0 {
			t.Fatal(e)
		}
		if de.Name == ".odmnt.perm" {
			t.Fatal(".odmnt.perm leaked into FUSE Readdir!")
		}
	}

	// 4. Root caller (Uid=0, Gid=0) creates a file under Vault: visible with Uid=0 locally, blocked from upload!
	rootEntry, err := pfs.CreateFileLocal(rootCtx, "Vault/root-token", true, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	callerUID, callerGID, hasCaller := callerFromContext(rootCtx)
	rootEntry, err = pfs.ApplyInitialPermissions(rootCtx, rootEntry, 0o600, true, callerUID, callerGID, hasCaller)
	if err != nil {
		t.Fatal(err)
	}
	rootFileNode := rootState.newNode(rootEntry.ItemID, rootEntry.Path, false, false, 0, rootEntry.ModTime)
	var rootFileAttr fuse.AttrOut
	if errno := rootFileNode.Getattr(rootCtx, nil, &rootFileAttr); errno != 0 {
		t.Fatal(errno)
	}
	if rootFileAttr.Uid != 0 || rootFileAttr.Gid != 0 {
		t.Fatalf("expected root-created file to report Uid=0 Gid=0 with --allow-other, got uid=%d gid=%d",
			rootFileAttr.Uid, rootFileAttr.Gid)
	}

	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := remote.ReadSeededFile("Vault/config"); !ok {
		t.Fatal("expected non-root Vault/config uploaded to OneDrive")
	}
	if _, ok := remote.ReadSeededFile("Vault/root-token"); ok {
		t.Fatal("SECURITY VIOLATION: root-created Vault/root-token uploaded to OneDrive with SyncRootFiles=false!")
	}
}

func TestResolveLivePathAndRawBridgeLifecycleNoPanic(t *testing.T) {
	ctx := context.Background()
	rootState, rootNode, pfs, remote := setupMountNodeTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	payload := []byte("hello live path")
	remote.SeedFile("Docs/readme.txt", payload, now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	rawFS := fusefs.NewNodeFS(rootNode, &fusefs.Options{
		UID: rootState.uid,
		GID: rootState.gid,
	})
	rootState.setMountedRoot(rootNode)

	// a. Cold concurrent Lookup (mirrors ReadDirPlus calling Lookup on fresh unattached nodes).
	const workers = 8
	var wg sync.WaitGroup
	docsNodeIDs := make([]uint64, workers)
	docsStatuses := make([]fuse.Status, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var out fuse.EntryOut
			docsStatuses[idx] = rawFS.Lookup(nil, &fuse.InHeader{NodeId: 1}, "Docs", &out)
			docsNodeIDs[idx] = out.NodeId
		}(i)
	}
	wg.Wait()
	var docsNodeID uint64
	for i := range workers {
		if docsStatuses[i] != fuse.OK || docsNodeIDs[i] == 0 {
			t.Fatalf("worker %d Lookup(Docs) failed: status=%v nodeID=%d", i, docsStatuses[i], docsNodeIDs[i])
		}
		docsNodeID = docsNodeIDs[i]
	}

	var fileOut fuse.EntryOut
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: docsNodeID}, "readme.txt", &fileOut); st != fuse.OK {
		t.Fatalf("Lookup(Docs/readme.txt) failed: %v", st)
	}
	if fileOut.Attr.Size != uint64(len(payload)) {
		t.Fatalf("Lookup(Docs/readme.txt) size=%d, want %d", fileOut.Attr.Size, len(payload))
	}

	// b. Mkdir, Create (+ Release), and Symlink via rawFS.
	var mkdirOut fuse.EntryOut
	if st := rawFS.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: 1}, Mode: 0o755}, "Sub", &mkdirOut); st != fuse.OK {
		t.Fatalf("Mkdir(Sub) failed: %v", st)
	}

	var createOut fuse.CreateOut
	if st := rawFS.Create(nil, &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: mkdirOut.NodeId},
		Flags:    uint32(syscall.O_CREAT | syscall.O_RDWR),
		Mode:     0o644,
	}, "created.txt", &createOut); st != fuse.OK {
		t.Fatalf("Create(Sub/created.txt) failed: %v", st)
	}
	rawFS.Release(nil, &fuse.ReleaseIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
	})

	var symOut fuse.EntryOut
	if st := rawFS.Symlink(nil, &fuse.InHeader{NodeId: mkdirOut.NodeId}, "created.txt", "link.txt", &symOut); st != fuse.OK {
		t.Fatalf("Symlink(Sub/link.txt) failed: %v", st)
	}

	// c. Live path updates across parent folder rename.
	if st := rawFS.Rename(nil, &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: 1}, Newdir: 1}, "Sub", "SubRenamed"); st != fuse.OK {
		t.Fatalf("Rename(Sub -> SubRenamed) failed: %v", st)
	}

	// Look up the live odNodes through the go-fuse inode tree so the assertion is
	// immune to background provisional->permanent itemID rebinds during the test.
	subInode := rootNode.EmbeddedInode().GetChild("SubRenamed")
	if subInode == nil {
		t.Fatal("expected SubRenamed child inode after rename")
	}
	createdInode := subInode.GetChild("created.txt")
	linkInode := subInode.GetChild("link.txt")
	if createdInode == nil || linkInode == nil {
		t.Fatalf("expected live child inodes for created=%v link=%v", createdInode != nil, linkInode != nil)
	}
	createdNode := createdInode.Operations().(*odNode)
	linkNode := linkInode.Operations().(*odNode)
	if got := createdNode.resolveLivePath(); got != "SubRenamed/created.txt" {
		t.Fatalf("createdNode.resolveLivePath() = %q, want %q", got, "SubRenamed/created.txt")
	}
	if got := linkNode.resolveLivePath(); got != "SubRenamed/link.txt.rclonelink" {
		t.Fatalf("linkNode.resolveLivePath() = %q, want %q", got, "SubRenamed/link.txt.rclonelink")
	}

	// d. Unattached and unlinked fallback.
	detached := &odNode{root: rootState, ino: 99999, relPath: "detached/file.txt"}
	if got := detached.resolveLivePath(); got != "detached/file.txt" {
		t.Fatalf("detached.resolveLivePath() = %q, want %q", got, "detached/file.txt")
	}

	if st := rawFS.Unlink(nil, &fuse.InHeader{NodeId: mkdirOut.NodeId}, "created.txt"); st != fuse.OK {
		t.Fatalf("Unlink(SubRenamed/created.txt) failed: %v", st)
	}
	if got := createdNode.resolveLivePath(); got == "" || strings.Contains(got, ".go-fuse.") {
		t.Fatalf("unlinked createdNode.resolveLivePath() = %q, want clean non-empty path without .go-fuse.", got)
	}
}

func TestRawBridgeChownRootAndChmodZeroPreserved(t *testing.T) {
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
	remote := mockremote.New("test", true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Document.docx", []byte("docx-bytes"), now)

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:           "test",
		Store:          store,
		Cache:          cache,
		Upstream:       remote,
		Online:         true,
		WriteBack:      time.Hour,
		DeleteDelay:    -1,
		DefaultUID:     1000,
		DefaultGID:     1000,
		HasExplicitIDs: true,
		AllowOther:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	rootState := newFSRoot(ctx, pfs)
	rootNode := rootState.newNode("root", "", true, false, 0, now)
	rawFS := fusefs.NewNodeFS(rootNode, buildFuseOptions("test", 5*time.Second, Options{AllowOther: true}))
	rootState.setMountedRoot(rootNode)

	var lookOut fuse.EntryOut
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: 1}, "Document.docx", &lookOut); st != fuse.OK {
		t.Fatalf("Lookup(Document.docx) failed: %v", st)
	}
	if lookOut.Attr.Uid != 1000 || lookOut.Attr.Gid != 1000 || lookOut.Attr.Mode&0o777 != 0o644 {
		t.Fatalf("unexpected initial attrs: uid=%d gid=%d mode=%o", lookOut.Attr.Uid, lookOut.Attr.Gid, lookOut.Attr.Mode&0o777)
	}

	// sudo chown root:root Document.docx
	var setOut fuse.AttrOut
	chownIn := fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: lookOut.NodeId},
			Valid:    fuse.FATTR_UID | fuse.FATTR_GID,
			Owner:    fuse.Owner{Uid: 0, Gid: 0},
		},
	}
	if st := rawFS.SetAttr(nil, &chownIn, &setOut); st != fuse.OK {
		t.Fatalf("SetAttr(chown 0:0) failed: %v", st)
	}
	if setOut.Attr.Uid != 0 || setOut.Attr.Gid != 0 {
		t.Fatalf("SetAttr(chown 0:0) clobbered owner/group: uid=%d gid=%d, want 0:0", setOut.Attr.Uid, setOut.Attr.Gid)
	}
	var getOut fuse.AttrOut
	if st := rawFS.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: lookOut.NodeId}}, &getOut); st != fuse.OK {
		t.Fatalf("GetAttr after chown 0:0 failed: %v", st)
	}
	if getOut.Attr.Uid != 0 || getOut.Attr.Gid != 0 {
		t.Fatalf("GetAttr after chown 0:0 clobbered owner/group: uid=%d gid=%d, want 0:0", getOut.Attr.Uid, getOut.Attr.Gid)
	}

	// chmod 000 Document.docx
	chmodIn := fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: lookOut.NodeId},
			Valid:    fuse.FATTR_MODE,
			Mode:     0o000,
		},
	}
	if st := rawFS.SetAttr(nil, &chmodIn, &setOut); st != fuse.OK {
		t.Fatalf("SetAttr(chmod 000) failed: %v", st)
	}
	if setOut.Attr.Mode&0o777 != 0o000 {
		t.Fatalf("SetAttr(chmod 000) clobbered mode: %o, want 0", setOut.Attr.Mode&0o777)
	}
	if st := rawFS.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: lookOut.NodeId}}, &getOut); st != fuse.OK {
		t.Fatalf("GetAttr after chmod 000 failed: %v", st)
	}
	if getOut.Attr.Mode&0o777 != 0o000 {
		t.Fatalf("GetAttr after chmod 000 clobbered mode: %o, want 0", getOut.Attr.Mode&0o777)
	}
}

func TestVirtualXDGVolumeInfoAndIconAtRoot(t *testing.T) {
	ctx := context.Background()
	rootState, rootNode, pfs, _ := setupMountNodeTest(t, false)
	now := time.Now().UTC().Truncate(time.Second)

	// Seed a legacy cloud .xdg-volume-info and a normal file to verify hiding + override.
	if err := pfs.Store().UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "legacy-xdg", Path: ".xdg-volume-info", Name: ".xdg-volume-info", Size: 20, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "normal-doc", Path: "notes.txt", Name: "notes.txt", Size: 5, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	rawFS := fusefs.NewNodeFS(rootNode, buildFuseOptions("test", 5*time.Second, Options{}))
	rootState.setMountedRoot(rootNode)

	readVirtual := func(name string) []byte {
		t.Helper()
		var lookOut fuse.EntryOut
		if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: 1}, name, &lookOut); st != fuse.OK {
			t.Fatalf("Lookup(%s) failed: %v", name, st)
		}
		var openOut fuse.OpenOut
		if st := rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: lookOut.NodeId}, Flags: uint32(syscall.O_RDONLY)}, &openOut); st != fuse.OK {
			t.Fatalf("Open(%s) failed: %v", name, st)
		}
		buf := make([]byte, lookOut.Attr.Size+64)
		res, st := rawFS.Read(nil, &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: lookOut.NodeId},
			Fh:       openOut.Fh,
			Offset:   0,
			Size:     uint32(len(buf)),
		}, buf)
		if st != fuse.OK {
			t.Fatalf("Read(%s) failed: %v", name, st)
		}
		data, st := res.Bytes(buf)
		if st != fuse.OK {
			t.Fatalf("res.Bytes(%s) failed: %v", name, st)
		}
		rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: lookOut.NodeId}, Fh: openOut.Fh})
		return append([]byte(nil), data...)
	}

	// 1. Default label uses remote name before account is known.
	got := string(readVirtual(".xdg-volume-info"))
	if !strings.Contains(got, "Name=odmnt-mount-test\n") || !strings.Contains(got, "IconFile=.odmnt-icon.png\n") {
		t.Fatalf("unexpected default .xdg-volume-info: %q", got)
	}

	// 2. Setting OneDrive account name updates .xdg-volume-info to "<remote> (<account>)".
	pfs.SetAccountName(ctx, "user@example.com")
	got = string(readVirtual(".xdg-volume-info"))
	if !strings.Contains(got, "Name=odmnt-mount-test (user@example.com)\n") {
		t.Fatalf("unexpected .xdg-volume-info after SetAccountName: %q", got)
	}

	// 3. Explicit VolumeName overrides auto label.
	customState := newFSRoot(ctx, pfs, "Work Drive")
	if label := customState.volumeLabel(); label != "Work Drive" {
		t.Fatalf("volumeLabel() = %q, want %q", label, "Work Drive")
	}

	// 4. Embedded icon is served as valid PNG bytes.
	iconData := readVirtual(".odmnt-icon.png")
	if len(iconData) != len(webui.IconPNG) || !bytes.Equal(iconData[:8], []byte("\x89PNG\r\n\x1a\n")) {
		t.Fatalf("unexpected .odmnt-icon.png payload: len=%d want=%d", len(iconData), len(webui.IconPNG))
	}

	// 5. Readdir at root hides both virtual files (including legacy cloud .xdg-volume-info).
	stream, errno := rootNode.Readdir(ctx)
	if errno != 0 {
		t.Fatalf("Readdir root: %v", errno)
	}
	var names []string
	for stream.HasNext() {
		de, _ := stream.Next()
		names = append(names, de.Name)
	}
	for _, n := range names {
		if n == ".xdg-volume-info" || n == ".odmnt-icon.png" {
			t.Fatalf("Readdir at root must hide %q, got %v", n, names)
		}
	}

	// 6. Mutations targeting virtual files at root return EPERM.
	var dummyOut fuse.EntryOut
	if _, _, _, errno := rootNode.Create(ctx, ".xdg-volume-info", uint32(syscall.O_CREAT|syscall.O_RDWR), 0o644, &dummyOut); errno != syscall.EPERM {
		t.Fatalf("expected EPERM creating /.xdg-volume-info, got %v", errno)
	}
	if errno := rootNode.Unlink(ctx, ".xdg-volume-info"); errno != syscall.EPERM {
		t.Fatalf("expected EPERM unlinking /.xdg-volume-info, got %v", errno)
	}
	if errno := rootNode.Rename(ctx, "notes.txt", rootNode, ".odmnt-icon.png", 0); errno != syscall.EPERM {
		t.Fatalf("expected EPERM renaming onto /.odmnt-icon.png, got %v", errno)
	}
}

func TestInvalidateKernelPathNeverDropsLiveDirectoryDentry(t *testing.T) {
	ctx := context.Background()
	rootState, rootNode, pfs, _ := setupMountNodeTest(t, false)
	now := time.Now().UTC().Truncate(time.Second)

	if err := pfs.Store().UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "dir-projects", Path: "Projects", Name: "Projects", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "dir-repo", ParentID: "dir-projects", Path: "Projects/MyRepo", Name: "MyRepo", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "dir-sub", ParentID: "dir-repo", Path: "Projects/MyRepo/sub", Name: "sub", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "file-1", ParentID: "dir-sub", Path: "Projects/MyRepo/sub/file.txt", Name: "file.txt", Size: 5, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	rawFS := fusefs.NewNodeFS(rootNode, buildFuseOptions("test", 5*time.Second, Options{}))
	rootState.setMountedRoot(rootNode)

	lookup := func(parentID uint64, name string) uint64 {
		t.Helper()
		var out fuse.EntryOut
		if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: parentID}, name, &out); st != fuse.OK {
			t.Fatalf("Lookup(%d, %q) failed: %v", parentID, name, st)
		}
		return out.NodeId
	}

	projectsID := lookup(1, "Projects")
	repoID := lookup(projectsID, "MyRepo")
	subID := lookup(repoID, "sub")
	_ = lookup(subID, "file.txt")

	projectsIno := rootNode.EmbeddedInode().GetChild("Projects")
	repoIno := projectsIno.GetChild("MyRepo")
	subIno := repoIno.GetChild("sub")
	fileIno := subIno.GetChild("file.txt")

	type contentCall struct {
		ino *fusefs.Inode
		off int64
		sz  int64
	}
	type entryCall struct {
		parent *fusefs.Inode
		name   string
	}
	var notifyMu sync.Mutex
	var contentCalls []contentCall
	var entryCalls []entryCall
	reset := func() {
		notifyMu.Lock()
		contentCalls = nil
		entryCalls = nil
		notifyMu.Unlock()
	}
	rootState.notifyContentFn = func(ino *fusefs.Inode, off, sz int64) {
		notifyMu.Lock()
		contentCalls = append(contentCalls, contentCall{ino: ino, off: off, sz: sz})
		notifyMu.Unlock()
	}
	rootState.notifyEntryFn = func(parent *fusefs.Inode, name string) {
		notifyMu.Lock()
		entryCalls = append(entryCalls, entryCall{parent: parent, name: name})
		notifyMu.Unlock()
	}

	hasContent := func(target *fusefs.Inode, off, sz int64) bool {
		notifyMu.Lock()
		defer notifyMu.Unlock()
		for _, c := range contentCalls {
			if c.ino == target && c.off == off && c.sz == sz {
				return true
			}
		}
		return false
	}
	hasEntry := func(parent *fusefs.Inode, name string) bool {
		notifyMu.Lock()
		defer notifyMu.Unlock()
		for _, c := range entryCalls {
			if c.parent == parent && c.name == name {
				return true
			}
		}
		return false
	}

	// 1. Live directory /delta update: invalidates only that dir, never recurses into descendants.
	reset()
	rootState.invalidateKernelPath("Projects/MyRepo", fs.EntryDirectory)
	if len(entryCalls) != 0 {
		t.Fatalf("expected 0 NotifyEntry calls for live directory update, got %+v", entryCalls)
	}
	if !hasContent(repoIno, -1, 0) {
		t.Fatalf("expected NotifyContent(-1, 0) on MyRepo, got %+v", contentCalls)
	}
	if hasContent(subIno, -1, 0) || hasContent(fileIno, -1, 0) {
		t.Fatalf("normal live dir /delta must not recursively invalidate descendants, got %+v", contentCalls)
	}
	reset()
	rootState.invalidateKernelPath("", fs.EntryDirectory)
	if len(entryCalls) != 0 || !hasContent(rootNode.EmbeddedInode(), -1, 0) || hasContent(repoIno, -1, 0) || hasContent(fileIno, -1, 0) {
		t.Fatalf("root /delta must not recursively invalidate descendants, got content=%+v entry=%+v", contentCalls, entryCalls)
	}

	// 1b. Remote .odmnt.perm subtree change DOES recursively invalidate descendants with 0 NotifyEntry.
	reset()
	rootState.invalidateKernelPermSubtree("Projects/MyRepo")
	if len(entryCalls) != 0 {
		t.Fatalf("expected 0 NotifyEntry calls for perm subtree invalidation, got %+v", entryCalls)
	}
	if !hasContent(repoIno, -1, 0) || !hasContent(subIno, -1, 0) || !hasContent(fileIno, -1, 0) {
		t.Fatalf("expected NotifyContent(-1, 0) on MyRepo, sub, and file.txt, got %+v", contentCalls)
	}
	reset()
	rootState.invalidateKernelPermSubtree("")
	if len(entryCalls) != 0 || !hasContent(rootNode.EmbeddedInode(), -1, 0) || !hasContent(repoIno, -1, 0) || !hasContent(subIno, -1, 0) || !hasContent(fileIno, -1, 0) {
		t.Fatalf("expected root perm subtree invalidation to recurse without NotifyEntry, got content=%+v entry=%+v", contentCalls, entryCalls)
	}
	t.Cleanup(func() {
		rootState.mountCancel()
		rootState.bgWG.Wait()
	})
	reset()
	pfs.HandleRemotePermFileDeleted(ctx, "Projects/MyRepo/.odmnt.perm")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hasContent(repoIno, -1, 0) && hasContent(subIno, -1, 0) && hasContent(fileIno, -1, 0) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	notifyMu.Lock()
	gotEntries := len(entryCalls)
	gotContentCopy := append([]contentCall(nil), contentCalls...)
	gotEntryCopy := append([]entryCall(nil), entryCalls...)
	notifyMu.Unlock()
	if gotEntries != 0 || !hasContent(repoIno, -1, 0) || !hasContent(subIno, -1, 0) || !hasContent(fileIno, -1, 0) {
		t.Fatalf("expected HandleRemotePermFileDeleted to recursively invalidate MyRepo subtree without NotifyEntry, got content=%+v entry=%+v", gotContentCopy, gotEntryCopy)
	}

	// 2. Recursive attr invalidation (chmod/chown on parent dir): must NOT call NotifyEntry.
	reset()
	rootState.invalidateDescendantAttrs(projectsIno)
	if len(entryCalls) != 0 {
		t.Fatalf("expected 0 NotifyEntry calls in invalidateDescendantAttrs, got %+v", entryCalls)
	}
	if !hasContent(repoIno, -1, 0) || !hasContent(subIno, -1, 0) || !hasContent(fileIno, -1, 0) {
		t.Fatalf("expected NotifyContent(-1, 0) on descendants, got %+v", contentCalls)
	}

	// 3. Regular file update: flushes content & attributes, invalidates parent dir cache, and notifies entry.
	reset()
	rootState.invalidateKernelPath("Projects/MyRepo/sub/file.txt", fs.EntryObject)
	if !hasContent(fileIno, 0, 0) || !hasContent(subIno, 0, 0) || !hasEntry(subIno, "file.txt") {
		t.Fatalf("expected NotifyContent(file, 0, 0), NotifyContent(sub, 0, 0), and NotifyEntry(sub, file.txt), got content=%+v entry=%+v", contentCalls, entryCalls)
	}

	// 4. Deleted directory: must drop parent dir cache and stale dentry via NotifyEntry.
	if err := pfs.Store().DeleteByID(ctx, "dir-sub"); err != nil {
		t.Fatal(err)
	}
	reset()
	rootState.invalidateKernelPath("Projects/MyRepo/sub", fs.EntryDirectory)
	if !hasContent(repoIno, 0, 0) || !hasEntry(repoIno, "sub") {
		t.Fatalf("expected NotifyContent(MyRepo, 0, 0) and NotifyEntry(MyRepo, sub) for deleted directory, got content=%+v entry=%+v", contentCalls, entryCalls)
	}

	// 5. Uncached / negative dentry for a newly created remote directory: must invalidate parent dir cache and call NotifyEntry.
	reset()
	rootState.invalidateKernelPath("Projects/NewDir", fs.EntryDirectory)
	if !hasContent(projectsIno, 0, 0) || !hasEntry(projectsIno, "NewDir") {
		t.Fatalf("expected NotifyContent(Projects, 0, 0) and NotifyEntry(Projects, NewDir) for uncached entry, got content=%+v entry=%+v", contentCalls, entryCalls)
	}
}

func TestChangeNotifyIsNonBlocking(t *testing.T) {
	rootState, rootNode, pfs, _ := setupMountNodeTest(t, false)
	t.Cleanup(func() {
		rootState.mountCancel()
		rootState.bgWG.Wait()
	})

	entered := make(chan struct{})
	release := make(chan struct{})
	delivered := make(chan string, 1)
	var once sync.Once
	rootState.notifyContentFn = func(_ *fusefs.Inode, _, _ int64) {}
	rootState.notifyEntryFn = func(_ *fusefs.Inode, name string) {
		once.Do(func() { close(entered) })
		<-release
		delivered <- name
	}
	rootState.setMountedRoot(rootNode)

	// Must return immediately even while the kernel NotifyEntry call is blocked.
	done := make(chan struct{})
	go func() {
		pfs.NotifyVFS("foo.txt", fs.EntryObject)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("NotifyVFS blocked waiting for synchronous kernel NotifyEntry")
	}

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("async notify worker did not invoke notifyEntryFn")
	}
	close(release)

	select {
	case got := <-delivered:
		if got != "foo.txt" {
			t.Fatalf("expected delivered entry %q, got %q", "foo.txt", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("async notify worker did not finish after release")
	}
}

func TestFUSEHandlersIgnoreSpuriousInterruptAndPreserveCaller(t *testing.T) {
	rootState, rootNode, pfs, remote := setupMountNodeTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	remote.SeedFile("Repo/config", []byte("[core]\n\tbare = false\n"), now)
	if err := pfs.BootstrapWalk(context.Background()); err != nil {
		t.Fatal(err)
	}
	repoEntry, err := pfs.Store().GetByPath(context.Background(), "Repo")
	if err != nil {
		t.Fatal(err)
	}
	fileEntry, err := pfs.Store().GetByPath(context.Background(), "Repo/config")
	if err != nil {
		t.Fatal(err)
	}

	// Build a cancelled per-request FUSE context simulating FUSE_INTERRUPT from SIGALRM/SIGURG/SIGCHLD.
	cancelledCtx, cancelReq := context.WithCancel(context.Background())
	cancelReq()
	caller := &fuse.Caller{Owner: fuse.Owner{Uid: 1234, Gid: 5678}}
	cancelledFuseCtx := fuse.NewContext(cancelledCtx, caller)

	// 1. requestCtx ignores per-request cancellation while preserving caller identity.
	reqCtx := rootState.requestCtx(cancelledFuseCtx)
	if reqCtx.Err() != nil {
		t.Fatalf("expected requestCtx to ignore per-request cancellation, got %v", reqCtx.Err())
	}
	gotCaller, ok := fuse.FromContext(reqCtx)
	if !ok || gotCaller == nil || gotCaller.Uid != 1234 || gotCaller.Gid != 5678 {
		t.Fatalf("expected caller 1234:5678 preserved, got ok=%v caller=%+v", ok, gotCaller)
	}

	// Attach root node into go-fuse inode tree so Lookup can call NewInode.
	rawFS := fusefs.NewNodeFS(rootNode, buildFuseOptions("test", 5*time.Second, Options{}))
	rootState.setMountedRoot(rootNode)

	// 2. Lookup, Readdir, Getattr, and on-demand Open must all succeed instead of returning EINTR.
	var lookOut fuse.EntryOut
	if _, errno := rootNode.Lookup(cancelledFuseCtx, "Repo", &lookOut); errno != 0 {
		t.Fatalf("Lookup(Repo) with cancelled FUSE ctx failed: %v", errno)
	}
	if st := rawFS.Lookup(cancelledFuseCtx.Done(), &fuse.InHeader{NodeId: 1}, "Repo", &lookOut); st != fuse.OK {
		t.Fatalf("rawFS.Lookup(Repo) with closed cancel chan failed: %v", st)
	}
	repoNode := rootState.newNode(repoEntry.ItemID, repoEntry.Path, true, false, 0, repoEntry.ModTime)
	ds, errno := repoNode.Readdir(cancelledFuseCtx)
	if errno != 0 {
		t.Fatalf("Readdir(Repo) with cancelled FUSE ctx failed: %v", errno)
	}
	ds.Close()

	fileNode := rootState.newNode(fileEntry.ItemID, fileEntry.Path, false, false, fileEntry.Size, fileEntry.ModTime)
	var attrOut fuse.AttrOut
	if errno := fileNode.Getattr(cancelledFuseCtx, nil, &attrOut); errno != 0 {
		t.Fatalf("Getattr(Repo/config) with cancelled FUSE ctx failed: %v", errno)
	}
	fh, _, errno := fileNode.Open(cancelledFuseCtx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("Open(Repo/config) with cancelled FUSE ctx failed: %v", errno)
	}
	if rel, ok := fh.(fusefs.FileReleaser); ok {
		_ = rel.Release(cancelledFuseCtx)
	}

	// 3. Cancelling the mount context (daemon shutdown/unmount) DOES cancel requestCtx.
	rootState.mountCancel()
	if err := rootState.requestCtx(context.Background()).Err(); err != context.Canceled {
		t.Fatalf("expected requestCtx cancelled after mountCancel, got %v", err)
	}
}

func TestMountProfilerRecordsFUSEOps(t *testing.T) {
	ctx := context.Background()
	rootState, rootNode, pfs, remote := setupMountNodeTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Docs/note.txt", []byte("hello profiler"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	prof := profiler.New()
	defer prof.Close()
	rootState.prof = prof

	_ = fusefs.NewNodeFS(rootNode, buildFuseOptions("test", 5*time.Second, Options{Profiler: prof}))
	rootState.setMountedRoot(rootNode)

	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}

	var out fuse.EntryOut
	if _, errno := rootNode.Lookup(ctx, "Docs", &out); errno != 0 {
		t.Fatalf("Lookup(Docs) failed: %v", errno)
	}
	if _, errno := rootNode.Lookup(ctx, "DoesNotExist", &out); errno != syscall.ENOENT {
		t.Fatalf("expected ENOENT for missing entry, got %v", errno)
	}

	entry, err := pfs.Store().GetByPath(ctx, "Docs/note.txt")
	if err != nil {
		t.Fatal(err)
	}
	fileNode := rootState.newNode(entry.ItemID, entry.Path, false, false, entry.Size, entry.ModTime)
	fh, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("Open failed: %v", errno)
	}
	if rel, ok := fh.(fusefs.FileReleaser); ok {
		if errno := rel.Release(ctx); errno != 0 {
			t.Fatalf("Release failed: %v", errno)
		}
	}

	// Mknod must record Mknod without double-counting Create or Handle.Release.
	if _, errno := rootNode.Mknod(ctx, "empty.txt", 0o644, 0, &out); errno != 0 {
		t.Fatalf("Mknod failed: %v", errno)
	}

	_, rep, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}

	byOp := make(map[string]ipc.ProfileOpStat, len(rep.FUSEOps))
	for _, op := range rep.FUSEOps {
		byOp[op.Op] = op
	}
	if lk, ok := byOp["Lookup"]; !ok || lk.Count != 2 || lk.NotFound != 1 || lk.Errors != 0 {
		t.Fatalf("unexpected Lookup stat: %+v (all: %+v)", lk, rep.FUSEOps)
	}
	if op, ok := byOp["Open"]; !ok || op.Count != 1 {
		t.Fatalf("unexpected Open stat: %+v (all: %+v)", op, rep.FUSEOps)
	}
	if rel, ok := byOp["Handle.Release"]; !ok || rel.Count != 1 {
		t.Fatalf("expected Handle.Release count=1 (no double-count from Mknod), got %+v", rel)
	}
	if mk, ok := byOp["Mknod"]; !ok || mk.Count != 1 {
		t.Fatalf("unexpected Mknod stat: %+v", mk)
	}
	if cr, ok := byOp["Create"]; ok {
		t.Fatalf("did not expect Create to be double-counted from Mknod, got %+v", cr)
	}
}

func TestMountOptimizedOpenLookupNegativeTimeoutAndConcurrency(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })

	prof := profiler.New()
	t.Cleanup(prof.Close)
	store := metadb.WrapProfiled(rawStore, prof)

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Docs/note.txt", []byte("hello fast open"), now)
	remote.SeedFile("Docs/link.rclonelink", []byte("note.txt"), now)

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "odmnt-opt-test",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. Verify NegativeTimeout is configured and matches AttrTimeout.
	wantTimeout := 3 * time.Second
	opts := buildFuseOptions("test", wantTimeout, Options{})
	if opts.NegativeTimeout == nil || *opts.NegativeTimeout != wantTimeout {
		t.Fatalf("expected NegativeTimeout=%v, got %v", wantTimeout, opts.NegativeTimeout)
	}

	rootState := newFSRoot(ctx, pfs)
	t.Cleanup(rootState.mountCancel)
	rootState.prof = prof
	rootNode := rootState.newNode("root", "", true, false, 0, now)
	_ = fusefs.NewNodeFS(rootNode, opts)
	rootState.setMountedRoot(rootNode)

	// Hydrate note.txt once so the profiled Open hits the cached fast path.
	entry, err := store.GetByPath(ctx, "Docs/note.txt")
	if err != nil {
		t.Fatal(err)
	}
	fileNode := rootState.newNode(entry.ItemID, entry.Path, false, false, entry.Size, entry.ModTime)
	warmFH, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("warmup Open failed: %v", errno)
	}
	if _, rErrno := warmFH.(fusefs.FileReader).Read(ctx, make([]byte, 1), 0); rErrno != 0 {
		t.Fatalf("warmup Read failed: %v", rErrno)
	}
	_ = warmFH.(fusefs.FileReleaser).Release(ctx)

	var out fuse.EntryOut
	if _, errno := rootNode.Lookup(ctx, "Docs", &out); errno != 0 {
		t.Fatalf("Lookup(Docs) failed: %v", errno)
	}
	docsEntry, _ := store.GetByPath(ctx, "Docs")
	docsNode := rootState.newNode(docsEntry.ItemID, docsEntry.Path, true, false, 0, docsEntry.ModTime)

	// 2. Profile cached Open + missing Lookup + symlink Lookup + hidden .rclonelink Lookup.
	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	fh, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("cached Open failed: %v", errno)
	}
	_ = fh.(fusefs.FileReleaser).Release(ctx)

	if _, errno := docsNode.Lookup(ctx, "missing.txt", &out); errno != syscall.ENOENT {
		t.Fatalf("expected ENOENT for missing.txt, got %v", errno)
	}
	if _, errno := docsNode.Lookup(ctx, "link", &out); errno != 0 || (out.Attr.Mode&syscall.S_IFLNK) == 0 {
		t.Fatalf("expected symlink lookup for link, errno=%v mode=%#o", errno, out.Attr.Mode)
	}
	if _, errno := docsNode.Lookup(ctx, "link.rclonelink", &out); errno != syscall.ENOENT {
		t.Fatalf("expected ENOENT for direct link.rclonelink lookup, got %v", errno)
	}
	_, rep, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}

	dbByOp := make(map[string]ipc.ProfileOpStat, len(rep.DBOps))
	for _, op := range rep.DBOps {
		dbByOp[op.Op] = op
	}
	if got := dbByOp["GetEntryWithBlobByID"]; got.Count != 1 {
		t.Fatalf("expected exactly 1 GetEntryWithBlobByID for cached Open, got %+v (all: %+v)", got, rep.DBOps)
	}
	if got, ok := dbByOp["GetByID"]; ok {
		t.Fatalf("expected 0 GetByID calls for cached Open, got %+v", got)
	}
	if got, ok := dbByOp["GetBlob"]; ok {
		t.Fatalf("expected 0 GetBlob calls for cached Open, got %+v", got)
	}
	if got := dbByOp["LookupChild"]; got.Count != 3 || got.NotFound != 1 {
		t.Fatalf("expected 3 LookupChild calls (1 not found), got %+v (all: %+v)", got, rep.DBOps)
	}
	if got, ok := dbByOp["GetByPath"]; ok {
		t.Fatalf("expected 0 GetByPath calls for Lookup, got %+v", got)
	}

	// 3. Concurrent fsRoot.newNode + inodeNumber stress test under -race.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 100 {
				itemID := fmt.Sprintf("item-%d", (i+id)%10)
				rel := fmt.Sprintf("Docs/%s", itemID)
				n := rootState.newNode(itemID, rel, false, false, int64(i), now)
				if ino := rootState.inodeNumber(itemID, rel); ino != n.ino {
					t.Errorf("inode mismatch for %s: got %d want %d", itemID, ino, n.ino)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestFSRootShardedRebindAndDefaultAttrTimeout(t *testing.T) {
	if defaultAttrTimeout != 1*time.Hour {
		t.Fatalf("expected defaultAttrTimeout=1h, got %v", defaultAttrTimeout)
	}

	ctx := context.Background()
	rootState, _, pfs, _ := setupMountNodeTest(t, false)
	otherRoot := newFSRoot(ctx, pfs)
	t.Cleanup(otherRoot.mountCancel)
	now := time.Now().UTC().Truncate(time.Second)

	// Two independent fsRoot instances (simulating daemon restart) must produce identical non-reserved st_ino.
	ino1 := rootState.inodeNumber("perm-item-abc", "Docs/abc.txt")
	ino2 := otherRoot.inodeNumber("perm-item-abc", "Docs/abc.txt")
	if ino1 < minDynamicIno || ino1 != ino2 {
		t.Fatalf("expected stable deterministic inode >= %d across restarts, got ino1=%d ino2=%d", minDynamicIno, ino1, ino2)
	}

	// Find two pairs: one hashing to different shards, one hashing to the same shard.
	var diffA, diffB, sameA, sameB string
	byShard := make(map[int]string)
	for i := range 500 {
		cand := fmt.Sprintf("item-shard-%d", i)
		s := fsRootShardIdx(cand)
		if prev, ok := byShard[s]; ok && sameA == "" {
			sameA, sameB = prev, cand
		}
		if diffA == "" {
			diffA = cand
		} else if diffB == "" && s != fsRootShardIdx(diffA) {
			diffB = cand
		}
		byShard[s] = cand
		if diffB != "" && sameB != "" {
			break
		}
	}
	if diffB == "" || sameB == "" {
		t.Fatal("failed to construct same/different shard test IDs")
	}

	// Pre-seed nodes and verify rebind preserves inode numbers & updates itemIDs.
	for _, pair := range [][2]string{{diffA, diffB}, {sameA, sameB}} {
		oldID, newID := pair[0], pair[1]
		if err := pfs.Store().UpsertEntries(ctx, []metadb.Entry{
			{ItemID: oldID, ParentID: "root", Path: oldID + ".txt", Name: oldID + ".txt", Size: 10, ModTime: now, SyncState: metadb.SyncDirtyNew},
		}); err != nil {
			t.Fatal(err)
		}
		n := rootState.newNode(oldID, oldID+".txt", false, false, 10, now)
		origIno := n.ino
		if err := pfs.Store().RebindItemID(ctx, oldID, metadb.Entry{
			ItemID: newID, ParentID: "root", Path: oldID + ".txt", Name: oldID + ".txt", Size: 10, ModTime: now, SyncState: metadb.SyncClean,
		}); err != nil {
			t.Fatal(err)
		}
		rootState.rebindItemID(oldID, newID)
		if got := n.getItemID(); got != newID {
			t.Fatalf("expected node itemID updated to %q, got %q", newID, got)
		}
		if gotIno := rootState.inodeNumber(newID, oldID+".txt"); gotIno != origIno {
			t.Fatalf("expected stable inode %d across rebind, got %d", origIno, gotIno)
		}
		if gotNode := rootState.getNodeByID(newID); gotNode != n {
			t.Fatalf("expected getNodeByID(%q) to return rebound node", newID)
		}
	}

	// Concurrent rebinds + lookups across shards under -race (no deadlocks).
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 30 {
				oldID := fmt.Sprintf("pending:g%d-%d", id, i)
				newID := fmt.Sprintf("real:g%d-%d", id, i)
				p := fmt.Sprintf("f-g%d-%d.txt", id, i)
				if err := pfs.Store().UpsertEntries(ctx, []metadb.Entry{
					{ItemID: oldID, ParentID: "root", Path: p, Name: p, Size: 5, ModTime: now, SyncState: metadb.SyncDirtyNew},
				}); err != nil {
					t.Errorf("UpsertEntries: %v", err)
					return
				}
				n := rootState.newNode(oldID, p, false, false, 5, now)
				if err := pfs.Store().RebindItemID(ctx, oldID, metadb.Entry{
					ItemID: newID, ParentID: "root", Path: p, Name: p, Size: 5, ModTime: now, SyncState: metadb.SyncClean,
				}); err != nil {
					t.Errorf("RebindItemID: %v", err)
					return
				}
				rootState.rebindItemID(oldID, newID)
				if got := rootState.getNodeByID(newID); got != n {
					t.Errorf("missing rebound node %s", newID)
				}
			}
		}(g)
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				id := fmt.Sprintf("item-bg-%d", i%16)
				_ = rootState.newNode(id, id+".txt", false, false, int64(i), now)
				_ = rootState.inodeNumber(id, id+".txt")
			}
		}()
	}
	wg.Wait()
}

func TestReaddirWarmsReadDirPlusLookupsAndOpens(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })

	prof := profiler.New()
	t.Cleanup(prof.Close)
	store := metadb.WrapProfiled(rawStore, prof)

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 50*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)
	for _, name := range []string{"a.txt", "b.txt", "c.txt"} {
		remote.SeedFile("Docs/"+name, []byte("payload-"+name), now)
	}
	remote.SeedFile("Docs/sym.rclonelink", []byte("a.txt"), now)

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "odmnt-readdir-warm-test",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	rootState := newFSRoot(ctx, pfs)
	t.Cleanup(rootState.mountCancel)
	rootState.prof = prof
	rootNode := rootState.newNode("root", "", true, false, 0, now)
	_ = fusefs.NewNodeFS(rootNode, buildFuseOptions("test", defaultAttrTimeout, Options{Profiler: prof}))
	rootState.setMountedRoot(rootNode)

	// Hydrate all 3 regular files first.
	for _, name := range []string{"a.txt", "b.txt", "c.txt"} {
		e, err := store.GetByPath(ctx, "Docs/"+name)
		if err != nil {
			t.Fatal(err)
		}
		fn := rootState.newNode(e.ItemID, e.Path, false, false, e.Size, e.ModTime)
		fh, _, errno := fn.Open(ctx, uint32(syscall.O_RDONLY))
		if errno != 0 {
			t.Fatalf("warmup Open(%s) failed: %v", name, errno)
		}
		if _, rErrno := fh.(fusefs.FileReader).Read(ctx, make([]byte, 1), 0); rErrno != 0 {
			t.Fatalf("warmup Read(%s) failed: %v", name, rErrno)
		}
		_ = fh.(fusefs.FileReleaser).Release(ctx)
	}

	var out fuse.EntryOut
	docsIno, errno := rootNode.Lookup(ctx, "Docs", &out)
	if errno != 0 {
		t.Fatalf("Lookup(Docs) failed: %v", errno)
	}
	docsNode := docsIno.Operations().(*odNode)

	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	ds, errno := docsNode.Readdir(ctx)
	if errno != 0 {
		t.Fatalf("Readdir(Docs) failed: %v", errno)
	}
	ds.Close()

	for _, name := range []string{"a.txt", "b.txt", "c.txt", "sym"} {
		if _, errno := docsNode.Lookup(ctx, name, &out); errno != 0 {
			t.Fatalf("Lookup(%s) failed: %v", name, errno)
		}
		if name == "sym" && (out.Attr.Mode&syscall.S_IFLNK) == 0 {
			t.Fatalf("expected S_IFLNK for sym, got mode=%#o", out.Attr.Mode)
		}
	}
	for _, name := range []string{"a.txt", "b.txt", "c.txt"} {
		e, _ := store.GetByPath(ctx, "Docs/"+name)
		fn := rootState.newNode(e.ItemID, e.Path, false, false, e.Size, e.ModTime)
		fh, _, errno := fn.Open(ctx, uint32(syscall.O_RDONLY))
		if errno != 0 {
			t.Fatalf("Open(%s) failed: %v", name, errno)
		}
		_ = fh.(fusefs.FileReleaser).Release(ctx)
	}

	_, rep, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	dbByOp := make(map[string]ipc.ProfileOpStat, len(rep.DBOps))
	for _, op := range rep.DBOps {
		dbByOp[op.Op] = op
	}
	if got := dbByOp["ListChildrenWithBlobs"]; got.Count != 1 {
		t.Fatalf("expected ListChildrenWithBlobs=1, got %+v (all: %+v)", got, rep.DBOps)
	}
	if _, ok := dbByOp["GetByID"]; ok {
		t.Fatalf("unexpected GetByID during warmed Readdir+Lookup+Open: %+v", dbByOp["GetByID"])
	}
	if _, ok := dbByOp["GetBlob"]; ok {
		t.Fatalf("unexpected GetBlob during warmed Readdir+Lookup+Open: %+v", dbByOp["GetBlob"])
	}
}

func TestColdLookupWarmsOpenWithoutSecondDBQuery(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "meta.db")
	cacheDir := filepath.Join(tmp, "cache")
	now := time.Now().UTC().Truncate(time.Second)

	remote := mockremote.New("od", true)
	want := []byte("cold lookup warms idCache payload")
	remote.SeedFile("Docs/cold.txt", want, now)

	store, err := metadb.OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	prof := profiler.New()
	t.Cleanup(prof.Close)
	pStore := metadb.WrapProfiled(store, prof)

	cache, err := blobcache.NewManager(cacheDir, pStore, 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "odmnt-cold-lookup-warm-test",
		Store:        pStore,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	// Hydrate the blob using a separate rootState so coldStore starts completely cold.
	warmRoot := newFSRoot(ctx, pfs)
	t.Cleanup(warmRoot.mountCancel)
	warmRootNode := warmRoot.newNode("root", "", true, false, 0, now)
	_ = fusefs.NewNodeFS(warmRootNode, buildFuseOptions("test", defaultAttrTimeout, Options{}))
	warmRoot.setMountedRoot(warmRootNode)
	var out fuse.EntryOut
	warmDocsIno, errno := warmRootNode.Lookup(ctx, "Docs", &out)
	if errno != 0 {
		t.Fatalf("warmup Lookup(Docs) failed: %v", errno)
	}
	warmFileIno, errno := warmDocsIno.Operations().(*odNode).Lookup(ctx, "cold.txt", &out)
	if errno != 0 {
		t.Fatalf("warmup Lookup(cold.txt) failed: %v", errno)
	}
	warmFH, _, errno := warmFileIno.Operations().(*odNode).Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("warmup Open(cold.txt) failed: %v", errno)
	}
	if _, rErrno := warmFH.(fusefs.FileReader).Read(ctx, make([]byte, 1), 0); rErrno != 0 {
		t.Fatalf("warmup Read(cold.txt) failed: %v", rErrno)
	}
	_ = warmFH.(fusefs.FileReleaser).Release(ctx)

	// Open a fresh SQLiteStore with completely cold read caches (no prior Readdir).
	coldStore, err := metadb.OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer coldStore.Close()
	coldPStore := metadb.WrapProfiled(coldStore, prof)
	coldCache, err := blobcache.NewManager(cacheDir, coldPStore, 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	coldPFS, err := pinfs.New(ctx, pinfs.Config{
		Name:         "odmnt-cold-lookup-warm-test-2",
		Store:        coldPStore,
		Cache:        coldCache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coldPFS.Shutdown)

	rootState := newFSRoot(ctx, coldPFS)
	t.Cleanup(rootState.mountCancel)
	rootState.prof = prof
	rootNode := rootState.newNode("root", "", true, false, 0, now)
	_ = fusefs.NewNodeFS(rootNode, buildFuseOptions("odmnt:test", defaultAttrTimeout, Options{Profiler: prof}))
	rootState.setMountedRoot(rootNode)

	docsIno, errno := rootNode.Lookup(ctx, "Docs", &out)
	if errno != 0 {
		t.Fatalf("Lookup(Docs) failed: %v", errno)
	}
	docsNode := docsIno.Operations().(*odNode)

	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	fileIno, errno := docsNode.Lookup(ctx, "cold.txt", &out)
	if errno != 0 {
		t.Fatalf("Lookup(cold.txt) failed: %v", errno)
	}
	fileNode := fileIno.Operations().(*odNode)
	fh, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("Open(cold.txt) failed: %v", errno)
	}
	buf := make([]byte, len(want))
	rr, errno := fh.(fusefs.FileReader).Read(ctx, buf, 0)
	if errno != 0 {
		t.Fatalf("Read(cold.txt) failed: %v", errno)
	}
	got, st := rr.Bytes(buf)
	if st != fuse.OK || string(got) != string(want) {
		t.Fatalf("Read got=%q status=%v want=%q", string(got), st, string(want))
	}
	_ = fh.(fusefs.FileReleaser).Release(ctx)

	_, rep, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	dbByOp := make(map[string]ipc.ProfileOpStat, len(rep.DBOps))
	for _, op := range rep.DBOps {
		dbByOp[op.Op] = op
	}
	if got := dbByOp["LookupChild"]; got.Count != 1 {
		t.Fatalf("expected LookupChild=1, got %+v (all: %+v)", got, rep.DBOps)
	}
	if got := dbByOp["GetEntryWithBlobByID"]; got.Count != 1 {
		t.Fatalf("expected GetEntryWithBlobByID=1 (RAM hit), got %+v (all: %+v)", got, rep.DBOps)
	}
	if _, ok := dbByOp["GetBlob"]; ok {
		t.Fatalf("unexpected GetBlob after cold Lookup warmed idCache: %+v", dbByOp["GetBlob"])
	}
}

func TestKernelCacheOptionsOpendirHandleAndReadOnlyNoFlush(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()
	prof := profiler.New()
	t.Cleanup(prof.Close)
	store := metadb.WrapProfiled(rawStore, prof)
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Docs/one.txt", []byte("one"), now)
	remote.SeedFile("Docs/two.txt", []byte("two"), now)
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "odmnt-kcache-test",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	fuseOpts := buildFuseOptions("odmnt:test", defaultAttrTimeout, Options{})
	if !fuseOpts.ExplicitDataCacheControl || !fuseOpts.EnableSymlinkCaching || fuseOpts.MaxBackground != 64 {
		t.Fatalf("unexpected kernel cache flags: ExplicitDataCacheControl=%v EnableSymlinkCaching=%v MaxBackground=%d",
			fuseOpts.ExplicitDataCacheControl, fuseOpts.EnableSymlinkCaching, fuseOpts.MaxBackground)
	}
	if *fuseOpts.EntryTimeout != 1*time.Hour || *fuseOpts.AttrTimeout != 1*time.Hour || *fuseOpts.NegativeTimeout != 1*time.Hour {
		t.Fatalf("expected 1h timeouts, got entry=%v attr=%v neg=%v",
			*fuseOpts.EntryTimeout, *fuseOpts.AttrTimeout, *fuseOpts.NegativeTimeout)
	}

	rootState := newFSRoot(ctx, pfs)
	t.Cleanup(rootState.mountCancel)
	rootState.prof = prof
	rootNode := rootState.newNode("root", "", true, false, 0, now)
	_ = fusefs.NewNodeFS(rootNode, fuseOpts)
	rootState.setMountedRoot(rootNode)

	var out fuse.EntryOut
	docsIno, errno := rootNode.Lookup(ctx, "Docs", &out)
	if errno != 0 {
		t.Fatalf("Lookup(Docs) failed: %v", errno)
	}
	docsNode := docsIno.Operations().(*odNode)

	// OpendirHandle must NOT hit SQLite until Readdirent is called.
	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	dh, dFlags, errno := docsNode.OpendirHandle(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("OpendirHandle failed: %v", errno)
	}
	wantDirFlags := uint32(fuse.FOPEN_KEEP_CACHE | fuse.FOPEN_CACHE_DIR)
	if dFlags != wantDirFlags {
		t.Fatalf("OpendirHandle flags = %#x, want %#x", dFlags, wantDirFlags)
	}
	_, repBefore, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range repBefore.DBOps {
		if op.Op == "ListChildrenWithBlobs" && op.Count != 0 {
			t.Fatalf("OpendirHandle queried DB before Readdirent: %+v", op)
		}
	}

	// Lazy Readdirent + Seekdir + Releasedir returns all entries accurately.
	dirH := dh.(*odDirHandle)
	var names []string
	for {
		de, rErrno := dirH.Readdirent(ctx)
		if rErrno != 0 {
			t.Fatalf("Readdirent failed: %v", rErrno)
		}
		if de == nil {
			break
		}
		names = append(names, de.Name)
	}
	if len(names) != 2 || names[0] != "one.txt" || names[1] != "two.txt" {
		t.Fatalf("unexpected Readdirent names: %v", names)
	}
	if errno := dirH.Seekdir(ctx, 1); errno != 0 {
		t.Fatalf("Seekdir(1) failed: %v", errno)
	}
	de, errno := dirH.Readdirent(ctx)
	if errno != 0 || de == nil || de.Name != "two.txt" {
		t.Fatalf("after Seekdir(1) expected two.txt, got de=%+v errno=%v", de, errno)
	}
	dirH.Releasedir(ctx, 0)

	// Open flags: O_RDONLY sets FOPEN_NOFLUSH; O_RDWR omits FOPEN_NOFLUSH.
	fileIno, errno := docsNode.Lookup(ctx, "one.txt", &out)
	if errno != 0 {
		t.Fatalf("Lookup(one.txt) failed: %v", errno)
	}
	fileNode := fileIno.Operations().(*odNode)

	roFH, roFlags, errno := fileNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("Open(O_RDONLY) failed: %v", errno)
	}
	_ = roFH.(fusefs.FileReleaser).Release(ctx)
	if roFlags&fuse.FOPEN_KEEP_CACHE == 0 || roFlags&fuse.FOPEN_NOFLUSH == 0 {
		t.Fatalf("expected FOPEN_KEEP_CACHE|FOPEN_NOFLUSH on O_RDONLY, got %#x", roFlags)
	}

	rwFH, rwFlags, errno := fileNode.Open(ctx, uint32(syscall.O_RDWR))
	if errno != 0 {
		t.Fatalf("Open(O_RDWR) failed: %v", errno)
	}
	_ = rwFH.(fusefs.FileReleaser).Release(ctx)
	if rwFlags&fuse.FOPEN_KEEP_CACHE == 0 || rwFlags&fuse.FOPEN_NOFLUSH != 0 {
		t.Fatalf("expected FOPEN_KEEP_CACHE without FOPEN_NOFLUSH on O_RDWR, got %#x", rwFlags)
	}
}

func TestLazyReadOnlyHandleAvoidsOSOpenAndUnwrittenFlushSkipsDB(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()
	prof := profiler.New()
	t.Cleanup(prof.Close)
	store := metadb.WrapProfiled(rawStore, prof)
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)
	want := []byte("lazy mount read payload")
	remote.SeedFile("Docs/lazy.txt", want, now)

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "odmnt-lazy-mount-test",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	rootState := newFSRoot(ctx, pfs)
	t.Cleanup(rootState.mountCancel)
	rootState.prof = prof
	rootNode := rootState.newNode("root", "", true, false, 0, now)
	_ = fusefs.NewNodeFS(rootNode, buildFuseOptions("odmnt:test", defaultAttrTimeout, Options{Profiler: prof}))
	rootState.setMountedRoot(rootNode)

	var out fuse.EntryOut
	docsIno, errno := rootNode.Lookup(ctx, "Docs", &out)
	if errno != 0 {
		t.Fatalf("Lookup(Docs) failed: %v", errno)
	}
	docsNode := docsIno.Operations().(*odNode)
	fileIno, errno := docsNode.Lookup(ctx, "lazy.txt", &out)
	if errno != 0 {
		t.Fatalf("Lookup(lazy.txt) failed: %v", errno)
	}
	fileNode := fileIno.Operations().(*odNode)

	// 1st open + read hydrates and marks blob verifiedOnDisk.
	fh1, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("warmup Open failed: %v", errno)
	}
	if _, rErrno := fh1.(fusefs.FileReader).Read(ctx, make([]byte, 1), 0); rErrno != 0 {
		t.Fatalf("warmup Read failed: %v", rErrno)
	}
	_ = fh1.(fusefs.FileReleaser).Release(ctx)

	// 2nd read-only open returns a lazy handle with no OS FD yet.
	fh2, flags2, errno := fileNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("2nd Open failed: %v", errno)
	}
	lbh := fh2.(*localBlobHandle)
	if lbh.cacheH.File != nil || lbh.lb.Load() != nil {
		t.Fatal("expected lazy read-only handle without materialized OS FD on 2nd Open")
	}
	if flags2&fuse.FOPEN_NOFLUSH == 0 || flags2&fuse.FOPEN_KEEP_CACHE == 0 {
		t.Fatalf("expected FOPEN_KEEP_CACHE|FOPEN_NOFLUSH, got %#x", flags2)
	}

	// Getattr works without materializing the OS FD.
	var attrOut fuse.AttrOut
	if errno := lbh.Getattr(ctx, &attrOut); errno != 0 {
		t.Fatalf("lazy Getattr failed: %v", errno)
	}
	if attrOut.Size != uint64(len(want)) {
		t.Fatalf("lazy Getattr size=%d want %d", attrOut.Size, len(want))
	}
	if lbh.lb.Load() != nil {
		t.Fatal("lazy Getattr must not materialize OS FD")
	}

	// Read materializes OS FD on demand and returns exact bytes.
	buf := make([]byte, len(want))
	rr, errno := lbh.Read(ctx, buf, 0)
	if errno != 0 {
		t.Fatalf("lazy Read failed: %v", errno)
	}
	got, st := rr.Bytes(buf)
	if st != fuse.OK || string(got) != string(want) {
		t.Fatalf("lazy Read got=%q st=%v want=%q", got, st, want)
	}
	if lbh.lb.Load() == nil {
		t.Fatal("expected Read to materialize LoopbackFile")
	}
	_ = lbh.Release(ctx)

	// Creating an empty file and calling Flush without writing skips UpdateEntrySize.
	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	_, cfh, _, errno := docsNode.Create(ctx, "empty.txt", uint32(syscall.O_RDWR|syscall.O_CREAT), 0o644, &out)
	if errno != 0 {
		t.Fatalf("Create(empty.txt) failed: %v", errno)
	}
	if errno := cfh.(fusefs.FileFlusher).Flush(ctx); errno != 0 {
		t.Fatalf("Flush(empty.txt) failed: %v", errno)
	}
	_ = cfh.(fusefs.FileReleaser).Release(ctx)
	_, repEmpty, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range repEmpty.DBOps {
		if op.Op == "UpdateEntrySize" && op.Count != 0 {
			t.Fatalf("expected 0 UpdateEntrySize calls on unwritten Flush, got %+v", op)
		}
	}

	// Writing bytes and calling Flush DOES persist via UpdateEntrySize.
	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	_, wfh, _, errno := docsNode.Create(ctx, "nonempty.txt", uint32(syscall.O_RDWR|syscall.O_CREAT), 0o644, &out)
	if errno != 0 {
		t.Fatalf("Create(nonempty.txt) failed: %v", errno)
	}
	if _, errno := wfh.(fusefs.FileWriter).Write(ctx, []byte("hi"), 0); errno != 0 {
		t.Fatalf("Write(nonempty.txt) failed: %v", errno)
	}
	if errno := wfh.(fusefs.FileFlusher).Flush(ctx); errno != 0 {
		t.Fatalf("Flush(nonempty.txt) failed: %v", errno)
	}
	_ = wfh.(fusefs.FileReleaser).Release(ctx)
	_, repWritten, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	sawUpdate := false
	for _, op := range repWritten.DBOps {
		if op.Op == "UpdateEntrySize" && op.Count == 1 {
			sawUpdate = true
		}
	}
	if !sawUpdate {
		t.Fatalf("expected UpdateEntrySize=1 on written Flush, got %+v", repWritten.DBOps)
	}
}

func TestGetattrUsesRefreshPathWithoutBridgeWalk(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "odmnt-getattr-path-test",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	want := []byte("hello")
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{
			ItemID:   "dir-a",
			Path:     "DirA",
			Name:     "DirA",
			IsDir:    true,
			ModTime:  now,
			PermMode: metadb.EncodeExplicitPermMode(0o750),
		},
		{
			ItemID:   "dir-b",
			Path:     "DirB",
			Name:     "DirB",
			IsDir:    true,
			ModTime:  now,
			PermMode: metadb.EncodeExplicitPermMode(0o700),
		},
		{
			ItemID:  "id-a",
			Path:    "DirA/a.txt",
			Name:    "a.txt",
			IsDir:   false,
			Size:    int64(len(want)),
			ModTime: now,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.PutStream(ctx, "id-a", bytes.NewReader(want), int64(len(want)), ""); err != nil {
		t.Fatal(err)
	}
	if err := pfs.ReloadPermCache(ctx); err != nil {
		t.Fatal(err)
	}

	rootState := newFSRoot(ctx, pfs)
	t.Cleanup(rootState.mountCancel)
	rootNode := rootState.newNode("root", "", true, false, 0, now)
	_ = fusefs.NewNodeFS(rootNode, buildFuseOptions("odmnt:test", defaultAttrTimeout, Options{}))
	rootState.setMountedRoot(rootNode)

	var rootOut fuse.AttrOut
	if errno := rootNode.Getattr(ctx, nil, &rootOut); errno != 0 {
		t.Fatalf("root Getattr failed: %v", errno)
	}
	if rootOut.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		t.Fatalf("expected root S_IFDIR, got mode %#o", rootOut.Mode)
	}

	var entryOut fuse.EntryOut
	dirAIno, errno := rootNode.Lookup(ctx, "DirA", &entryOut)
	if errno != 0 {
		t.Fatalf("Lookup(DirA) failed: %v", errno)
	}
	dirANode := dirAIno.Operations().(*odNode)
	aIno, errno := dirANode.Lookup(ctx, "a.txt", &entryOut)
	if errno != 0 {
		t.Fatalf("Lookup(DirA/a.txt) failed: %v", errno)
	}
	aNode := aIno.Operations().(*odNode)

	var attrOut fuse.AttrOut
	if errno := aNode.Getattr(ctx, nil, &attrOut); errno != 0 {
		t.Fatalf("initial Getattr failed: %v", errno)
	}
	if got := attrOut.Mode & 0o777; got != 0o640 {
		t.Fatalf("initial mode=%#o want 0640 (inherited from DirA)", got)
	}

	// Move id-a in metadb to DirB/a.txt without moving aNode in go-fuse's inode tree:
	// resolveLivePath() still reports "DirA/a.txt", whereas refreshFromDB() returns "DirB/a.txt".
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{
			ItemID:  "id-a",
			Path:    "DirB/a.txt",
			Name:    "a.txt",
			IsDir:   false,
			Size:    int64(len(want)),
			ModTime: now,
		},
	}); err != nil {
		t.Fatal(err)
	}

	if errno := aNode.Getattr(ctx, nil, &attrOut); errno != 0 {
		t.Fatalf("post-move Getattr failed: %v", errno)
	}
	if got := attrOut.Mode & 0o777; got != 0o600 {
		t.Fatalf("post-move mode=%#o want 0600 (from refreshFromDB path DirB/a.txt)", got)
	}

	// Lazy read-only handle Getattr uses refreshFromDB path without materializing OS FD.
	fh, _, errno := aNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("Open failed: %v", errno)
	}
	lbh := fh.(*localBlobHandle)
	defer func() { _ = lbh.Release(ctx) }()
	if errno := lbh.Getattr(ctx, &attrOut); errno != 0 {
		t.Fatalf("lazy handle Getattr failed: %v", errno)
	}
	if got := attrOut.Mode & 0o777; got != 0o600 {
		t.Fatalf("lazy handle mode=%#o want 0600", got)
	}
	if lbh.lb.Load() != nil {
		t.Fatal("lazy handle Getattr must not materialize OS FD")
	}

	// Materialize OS FD via Read; Getattr still uses refreshFromDB path and exact size.
	buf := make([]byte, len(want))
	if _, errno := lbh.Read(ctx, buf, 0); errno != 0 {
		t.Fatalf("Read failed: %v", errno)
	}
	if lbh.lb.Load() == nil {
		t.Fatal("expected Read to materialize LoopbackFile")
	}
	if errno := lbh.Getattr(ctx, &attrOut); errno != 0 {
		t.Fatalf("materialized handle Getattr failed: %v", errno)
	}
	if got := attrOut.Mode & 0o777; got != 0o600 {
		t.Fatalf("materialized handle mode=%#o want 0600", got)
	}
	if attrOut.Size != uint64(len(want)) {
		t.Fatalf("materialized handle size=%d want %d", attrOut.Size, len(want))
	}
}

func TestConcurrentLookupSameItemIDInitializesInodeOnce(t *testing.T) {
	ctx := context.Background()
	rootState, rootNode, pfs, remote := setupMountNodeTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	payload := []byte("concurrent inode init")
	remote.SeedFile("Shared/data.bin", payload, now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	rawFS := fusefs.NewNodeFS(rootNode, &fusefs.Options{
		UID: rootState.uid,
		GID: rootState.gid,
	})
	rootState.setMountedRoot(rootNode)

	const workers = 16
	var wg sync.WaitGroup
	start := make(chan struct{})
	dirIDs := make([]uint64, workers)
	dirStatuses := make([]fuse.Status, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			var out fuse.EntryOut
			dirStatuses[idx] = rawFS.Lookup(nil, &fuse.InHeader{NodeId: 1}, "Shared", &out)
			dirIDs[idx] = out.NodeId
		}(i)
	}
	close(start)
	wg.Wait()

	dirID := dirIDs[0]
	for i := range workers {
		if dirStatuses[i] != fuse.OK || dirIDs[i] == 0 || dirIDs[i] != dirID {
			t.Fatalf("worker %d dir Lookup status=%v nodeID=%d want %d", i, dirStatuses[i], dirIDs[i], dirID)
		}
	}

	start2 := make(chan struct{})
	fileIDs := make([]uint64, workers)
	fileStatuses := make([]fuse.Status, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start2
			var out fuse.EntryOut
			fileStatuses[idx] = rawFS.Lookup(nil, &fuse.InHeader{NodeId: dirID}, "data.bin", &out)
			fileIDs[idx] = out.NodeId
		}(i)
	}
	close(start2)
	wg.Wait()

	fileID := fileIDs[0]
	for i := range workers {
		if fileStatuses[i] != fuse.OK || fileIDs[i] == 0 || fileIDs[i] != fileID {
			t.Fatalf("worker %d file Lookup status=%v nodeID=%d want %d", i, fileStatuses[i], fileIDs[i], fileID)
		}
	}

	entry, err := pfs.Store().GetByPath(ctx, "Shared/data.bin")
	if err != nil {
		t.Fatal(err)
	}
	node := rootState.getNodeByID(entry.ItemID)
	if node == nil || node.attachedInode == nil || node.attachedInode != node.EmbeddedInode() {
		t.Fatalf("expected attachedInode == EmbeddedInode() for %q", entry.ItemID)
	}
}

func TestLazyHydrateOnFirstReadSkipsDownloadForOpenFstatClose(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10<<20)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	want := []byte("remote payload for lazy hydration test")
	rwWant := []byte("remote payload for eager rw open")
	remote := mockremote.New("onedrive", true)
	remote.SeedFile("Docs/basis.txt", want, now)
	remote.SeedFile("Docs/edit.txt", rwWant, now)

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:     "onedrive",
		Store:    store,
		Cache:    cache,
		Upstream: remote,
		Online:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	rootState := newFSRoot(ctx, pfs)
	t.Cleanup(rootState.mountCancel)
	rootNode := rootState.newNode("root", "", true, false, 0, now)
	_ = fusefs.NewNodeFS(rootNode, buildFuseOptions("odmnt:test", defaultAttrTimeout, Options{}))
	rootState.setMountedRoot(rootNode)

	var out fuse.EntryOut
	docsIno, errno := rootNode.Lookup(ctx, "Docs", &out)
	if errno != 0 {
		t.Fatalf("Lookup(Docs) failed: %v", errno)
	}
	docsNode := docsIno.Operations().(*odNode)
	basisIno, errno := docsNode.Lookup(ctx, "basis.txt", &out)
	if errno != 0 {
		t.Fatalf("Lookup(basis.txt) failed: %v", errno)
	}
	basisNode := basisIno.Operations().(*odNode)
	editIno, errno := docsNode.Lookup(ctx, "edit.txt", &out)
	if errno != 0 {
		t.Fatalf("Lookup(edit.txt) failed: %v", errno)
	}
	editNode := editIno.Operations().(*odNode)

	basisEntry, err := store.GetByPath(ctx, "Docs/basis.txt")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Online Open(O_RDONLY) -> Getattr -> Flush -> Fsync -> Release performs 0 downloads.
	remote.ResetCalls()
	fh1, flags1, errno := basisNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("lazy Open(O_RDONLY) failed: %v", errno)
	}
	if flags1&fuse.FOPEN_KEEP_CACHE == 0 || flags1&fuse.FOPEN_NOFLUSH == 0 {
		t.Fatalf("expected FOPEN_KEEP_CACHE|FOPEN_NOFLUSH, got %#x", flags1)
	}
	lbh1 := fh1.(*localBlobHandle)
	if lbh1.cacheH != nil || lbh1.lb.Load() != nil {
		t.Fatal("expected unhydrated lazy handle with no cacheH or LoopbackFile on Open")
	}
	var attrOut fuse.AttrOut
	if errno := lbh1.Getattr(ctx, &attrOut); errno != 0 || attrOut.Size != uint64(len(want)) {
		t.Fatalf("lazy Getattr failed: errno=%v size=%d want=%d", errno, attrOut.Size, len(want))
	}
	if errno := lbh1.Flush(ctx); errno != 0 {
		t.Fatalf("lazy Flush failed: %v", errno)
	}
	if errno := lbh1.Fsync(ctx, 0); errno != 0 {
		t.Fatalf("lazy Fsync failed: %v", errno)
	}
	if errno := lbh1.Release(ctx); errno != 0 {
		t.Fatalf("lazy Release failed: %v", errno)
	}
	if remote.RemoteCalls() != 0 {
		t.Fatalf("expected 0 remote calls for Open+Getattr+Flush+Fsync+Release, got %d", remote.RemoteCalls())
	}
	if _, bErr := store.GetBlob(ctx, basisEntry.ItemID); !errors.Is(bErr, metadb.ErrNotFound) {
		t.Fatalf("expected Docs/basis.txt to remain uncached, got err=%v", bErr)
	}

	// 2. Offline Open(O_RDONLY) on an uncached remote file still returns ENETUNREACH immediately.
	pfs.SetOnline(false)
	if _, _, errno := basisNode.Open(ctx, uint32(syscall.O_RDONLY)); errno != syscall.ENETUNREACH {
		t.Fatalf("expected ENETUNREACH opening uncached file offline, got %v", errno)
	}
	pfs.SetOnline(true)

	// 3. Online Open(O_RDONLY) -> Read hydrates on first Read and serves subsequent Reads locally.
	fh2, _, errno := basisNode.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("2nd lazy Open(O_RDONLY) failed: %v", errno)
	}
	lbh2 := fh2.(*localBlobHandle)
	buf := make([]byte, len(want))
	rr, errno := lbh2.Read(ctx, buf, 0)
	if errno != 0 {
		t.Fatalf("lazy hydrate Read failed: %v", errno)
	}
	got, st := rr.Bytes(buf)
	if st != fuse.OK || !bytes.Equal(got, want) {
		t.Fatalf("lazy hydrate Read got=%q st=%v want=%q", got, st, want)
	}
	callsAfterFirstRead := remote.RemoteCalls()
	if callsAfterFirstRead == 0 {
		t.Fatal("expected remote download call on first Read of uncached file")
	}
	if lbh2.lb.Load() == nil {
		t.Fatal("expected LoopbackFile materialized after first Read")
	}
	rr2, errno := lbh2.Read(ctx, buf, 0)
	if errno != 0 {
		t.Fatalf("2nd Read failed: %v", errno)
	}
	got2, st2 := rr2.Bytes(buf)
	if st2 != fuse.OK || !bytes.Equal(got2, want) {
		t.Fatalf("2nd Read got=%q st=%v want=%q", got2, st2, want)
	}
	if remote.RemoteCalls() != callsAfterFirstRead {
		t.Fatalf("expected no additional remote calls on 2nd Read, got %d -> %d", callsAfterFirstRead, remote.RemoteCalls())
	}
	if errno := lbh2.Release(ctx); errno != 0 {
		t.Fatalf("2nd Release failed: %v", errno)
	}

	// 4. Non-truncating writable Open(O_RDWR) on an uncached remote file still hydrates eagerly.
	remote.ResetCalls()
	rwFH, _, errno := editNode.Open(ctx, uint32(syscall.O_RDWR))
	if errno != 0 {
		t.Fatalf("Open(O_RDWR) failed: %v", errno)
	}
	rwLBH := rwFH.(*localBlobHandle)
	if rwLBH.lb.Load() == nil || remote.RemoteCalls() == 0 {
		t.Fatalf("expected eager hydration on Open(O_RDWR), lb=%v remoteCalls=%d", rwLBH.lb.Load(), remote.RemoteCalls())
	}
	_ = rwLBH.Release(ctx)
}

func TestStatfsReportsDriveQuotaAndFallback(t *testing.T) {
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
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "statfs-test",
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
	t.Cleanup(pfs.Shutdown)

	rootState := newFSRoot(ctx, pfs)
	t.Cleanup(rootState.mountCancel)
	root := rootState.newNode("root", "", true, false, 0, time.Now().UTC())

	// 1. No cached quota -> falls back to local cache-dir statfs (non-zero blocks, 4 KiB block size).
	var fallback fuse.StatfsOut
	if errno := root.Statfs(ctx, &fallback); errno != 0 {
		t.Fatalf("fallback Statfs errno=%v", errno)
	}
	if fallback.Blocks == 0 || fallback.Bsize != statfsBlockSize || fallback.Frsize != statfsBlockSize {
		t.Fatalf("unexpected fallback Statfs: %+v", fallback)
	}

	// 2. Cached cloud quota -> exact Total/4096 and Free/4096.
	const giB = int64(1024 * 1024 * 1024)
	pfs.SetDriveQuota(ctx, pinfs.DriveQuota{
		Total: 1024 * giB,
		Used:  300 * giB,
		Free:  724 * giB,
	})
	var out fuse.StatfsOut
	if errno := root.Statfs(ctx, &out); errno != 0 {
		t.Fatalf("quota Statfs errno=%v", errno)
	}
	wantBlocks := uint64(1024*giB) / statfsBlockSize
	wantFree := uint64(724*giB) / statfsBlockSize
	if out.Blocks != wantBlocks || out.Bfree != wantFree || out.Bavail != wantFree || out.Bsize != statfsBlockSize {
		t.Fatalf("quota Statfs = %+v; want Blocks=%d Bfree=%d Bavail=%d Bsize=%d", out, wantBlocks, wantFree, wantFree, statfsBlockSize)
	}

	// 3. Over-quota (Used > Total) -> Bfree == 0, Bavail == 0.
	pfs.SetDriveQuota(ctx, pinfs.DriveQuota{
		Total: 100 * giB,
		Used:  110 * giB,
		Free:  0,
	})
	var overOut fuse.StatfsOut
	if errno := root.Statfs(ctx, &overOut); errno != 0 {
		t.Fatalf("over-quota Statfs errno=%v", errno)
	}
	if overOut.Blocks != uint64(100*giB)/statfsBlockSize || overOut.Bfree != 0 || overOut.Bavail != 0 {
		t.Fatalf("over-quota Statfs = %+v; want Bfree=0 Bavail=0", overOut)
	}

	// 4. Free < Total - Used (e.g. recycle-bin overhead) -> Bfree reflects Total-Used, Bavail reflects Free.
	pfs.SetDriveQuota(ctx, pinfs.DriveQuota{
		Total: 100 * giB,
		Used:  20 * giB,
		Free:  70 * giB,
	})
	var trashOut fuse.StatfsOut
	if errno := root.Statfs(ctx, &trashOut); errno != 0 {
		t.Fatalf("trash-overhead Statfs errno=%v", errno)
	}
	wantBfree := uint64(80*giB) / statfsBlockSize
	wantBavail := uint64(70*giB) / statfsBlockSize
	if trashOut.Bfree != wantBfree || trashOut.Bavail != wantBavail {
		t.Fatalf("trash-overhead Statfs = %+v; want Bfree=%d Bavail=%d", trashOut, wantBfree, wantBavail)
	}
}

func TestOnForgetEvictsNodeFromFSRootMaps(t *testing.T) {
	ctx := context.Background()
	rootState, rootNode, pfs, remote := setupMountNodeTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	remote.SeedFile("Docs/ephemeral.txt", []byte("temp"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	rawFS := fusefs.NewNodeFS(rootNode, &fusefs.Options{
		UID: rootState.uid,
		GID: rootState.gid,
	})
	rootState.setMountedRoot(rootNode)

	var dirOut fuse.EntryOut
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: 1}, "Docs", &dirOut); st != fuse.OK {
		t.Fatalf("Lookup(Docs) status=%v", st)
	}
	var fileOut fuse.EntryOut
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: dirOut.NodeId}, "ephemeral.txt", &fileOut); st != fuse.OK {
		t.Fatalf("Lookup(ephemeral.txt) status=%v", st)
	}

	entry, err := pfs.Store().GetByPath(ctx, "Docs/ephemeral.txt")
	if err != nil {
		t.Fatal(err)
	}
	if got := rootState.getNodeByID(entry.ItemID); got == nil {
		t.Fatalf("expected node %q registered in fsRoot before Forget", entry.ItemID)
	}

	// Simulate kernel FUSE_FORGET for the file.
	rawFS.Forget(fileOut.NodeId, 1)

	if got := rootState.getNodeByID(entry.ItemID); got != nil {
		t.Fatalf("expected node %q evicted from fsRoot after Forget, got %p", entry.ItemID, got)
	}

	// Re-looking up the file creates a fresh node with the same deterministic inode number.
	var fileOut2 fuse.EntryOut
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: dirOut.NodeId}, "ephemeral.txt", &fileOut2); st != fuse.OK {
		t.Fatalf("2nd Lookup(ephemeral.txt) status=%v", st)
	}
	if fileOut2.Attr.Ino != fileOut.Attr.Ino {
		t.Fatalf("expected stable ino %d after Forget+Lookup, got %d", fileOut.Attr.Ino, fileOut2.Attr.Ino)
	}
	if got := rootState.getNodeByID(entry.ItemID); got == nil {
		t.Fatalf("expected node %q re-registered after 2nd Lookup", entry.ItemID)
	}
}

func TestLazyHydrateHandleUsesLiveReboundItemID(t *testing.T) {
	ctx := context.Background()
	rootState, rootNode, pfs, remote := setupMountNodeTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	want := []byte("rebound lazy read payload")
	remote.SeedFile("Docs/rebind.txt", want, now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	rawFS := fusefs.NewNodeFS(rootNode, &fusefs.Options{
		UID: rootState.uid,
		GID: rootState.gid,
	})
	rootState.setMountedRoot(rootNode)

	var dirOut, fileOut fuse.EntryOut
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: 1}, "Docs", &dirOut); st != fuse.OK {
		t.Fatalf("Lookup(Docs) status=%v", st)
	}
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: dirOut.NodeId}, "rebind.txt", &fileOut); st != fuse.OK {
		t.Fatalf("Lookup(rebind.txt) status=%v", st)
	}

	entry, err := pfs.Store().GetByPath(ctx, "Docs/rebind.txt")
	if err != nil {
		t.Fatal(err)
	}
	node := rootState.getNodeByID(entry.ItemID)
	if node == nil {
		t.Fatalf("expected node for %q", entry.ItemID)
	}

	// Open lazily while uncached.
	fh, _, errno := node.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		t.Fatalf("lazy Open failed: %v", errno)
	}
	lbh := fh.(*localBlobHandle)
	defer lbh.Release(ctx)

	// Rebind item_id in metadb + node before first Read.
	rebound := *entry
	rebound.ItemID = "real-id-after-rebind"
	if err := pfs.Store().RebindItemID(ctx, entry.ItemID, rebound); err != nil {
		t.Fatal(err)
	}
	node.setItemID(rebound.ItemID)

	buf := make([]byte, len(want))
	rr, rErrno := lbh.Read(ctx, buf, 0)
	if rErrno != 0 {
		t.Fatalf("lazy Read after rebind failed: %v", rErrno)
	}
	data, st := rr.Bytes(buf)
	if st != fuse.OK || string(data) != string(want) {
		t.Fatalf("lazy Read data=%q status=%v want=%q", string(data), st, string(want))
	}
}

func TestFillAttrPreservesPre1970ModTime(t *testing.T) {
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
	pfs, err := pinfs.New(ctx, pinfs.Config{Store: store, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)
	root := newFSRoot(ctx, pfs)
	t.Cleanup(root.mountCancel)
	node := root.newNode("pre1970-1", "dmesg-02.log", false, false, 128, time.Unix(-3600, 0).UTC())

	pre1970 := time.Unix(-3600, 123456789).UTC()
	var attr fuse.Attr
	node.fillAttrWithPath(&attr, "dmesg-02.log", 128, pre1970)
	if got := int64(attr.Mtime); got != -3600 {
		t.Fatalf("attr.Mtime signed=%d, want -3600", got)
	}
	if attr.Mtimensec != 123456789 {
		t.Fatalf("attr.Mtimensec=%d, want 123456789", attr.Mtimensec)
	}
	if got := int64(attr.Atime); got != -3600 {
		t.Fatalf("attr.Atime signed=%d, want -3600", got)
	}
	if got := int64(attr.Ctime); got != -3600 {
		t.Fatalf("attr.Ctime signed=%d, want -3600", got)
	}
}

func TestMknodSpecialFilesAndKindFlipIno(t *testing.T) {
	ctx := context.Background()
	rootState, rootNode, pfs, _ := setupMountNodeTest(t, false)
	t.Cleanup(func() {
		rootState.mountCancel()
		rootState.bgWG.Wait()
	})
	_ = fusefs.NewNodeFS(rootNode, buildFuseOptions("test", 5*time.Second, Options{}))
	rootState.setMountedRoot(rootNode)

	// 1. Device nodes (chr, blk, or rdev != 0) return EPERM.
	var out fuse.EntryOut
	if _, errno := rootNode.Mknod(ctx, "chrdev", syscall.S_IFCHR|0o600, 0, &out); errno != syscall.EPERM {
		t.Fatalf("expected EPERM for S_IFCHR, got %v", errno)
	}
	if _, errno := rootNode.Mknod(ctx, "blkdev", syscall.S_IFBLK|0o600, 0, &out); errno != syscall.EPERM {
		t.Fatalf("expected EPERM for S_IFBLK, got %v", errno)
	}
	if _, errno := rootNode.Mknod(ctx, "rdevfile", syscall.S_IFREG|0o644, 1, &out); errno != syscall.EPERM {
		t.Fatalf("expected EPERM for rdev != 0, got %v", errno)
	}

	// 2. S_IFMT == 0 still creates a regular empty file.
	if _, errno := rootNode.Mknod(ctx, "plain.txt", 0o644, 0, &out); errno != 0 {
		t.Fatalf("Mknod plain.txt failed: %v", errno)
	}
	if out.Attr.Mode&syscall.S_IFMT != syscall.S_IFREG {
		t.Fatalf("expected S_IFREG for S_IFMT==0, got mode=%#o", out.Attr.Mode)
	}

	// 3. FIFO creates a KindFIFO entry with S_IFIFO attr and readdir mode.
	var fifoOut fuse.EntryOut
	if _, errno := rootNode.Mknod(ctx, "pipe.fifo", syscall.S_IFIFO|0o640, 0, &fifoOut); errno != 0 {
		t.Fatalf("Mknod pipe.fifo failed: %v", errno)
	}
	if fifoOut.Attr.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		t.Fatalf("expected S_IFIFO, got mode=%#o", fifoOut.Attr.Mode)
	}
	fifoEntry, err := pfs.Store().GetByPath(ctx, "pipe.fifo")
	if err != nil || fifoEntry.Kind() != metadb.KindFIFO {
		t.Fatalf("expected persisted KindFIFO, got %+v err=%v", fifoEntry, err)
	}

	// 4. Socket creates a local-only KindSocket entry with S_IFSOCK attr and no dirty state.
	var sockOut fuse.EntryOut
	if _, errno := rootNode.Mknod(ctx, "app.sock", syscall.S_IFSOCK|0o755, 0, &sockOut); errno != 0 {
		t.Fatalf("Mknod app.sock failed: %v", errno)
	}
	if sockOut.Attr.Mode&syscall.S_IFMT != syscall.S_IFSOCK {
		t.Fatalf("expected S_IFSOCK, got mode=%#o", sockOut.Attr.Mode)
	}
	sockEntry, err := pfs.Store().GetByPath(ctx, "app.sock")
	if err != nil || sockEntry.Kind() != metadb.KindSocket || !pinfs.IsLocalEntry(*sockEntry) || sockEntry.SyncState != metadb.SyncClean {
		t.Fatalf("unexpected socket entry: %+v err=%v", sockEntry, err)
	}

	// 5. Readdir reports S_IFIFO and S_IFSOCK.
	ds, errno := rootNode.Readdir(ctx)
	if errno != 0 {
		t.Fatalf("Readdir failed: %v", errno)
	}
	modes := make(map[string]uint32)
	for ds.HasNext() {
		de, _ := ds.Next()
		modes[de.Name] = de.Mode
	}
	if modes["pipe.fifo"] != syscall.S_IFIFO {
		t.Fatalf("expected Readdir pipe.fifo mode S_IFIFO, got %#o", modes["pipe.fifo"])
	}
	if modes["app.sock"] != syscall.S_IFSOCK {
		t.Fatalf("expected Readdir app.sock mode S_IFSOCK, got %#o", modes["app.sock"])
	}

	// 6. Kind flip (regular -> FIFO) yields a distinct st_ino.
	regNode := rootState.newNodeWithKind("id-flip", "flip", false, false, metadb.KindRegular, 0, time.Now().UTC())
	fifoNode := rootState.newNodeWithKind("id-flip", "flip", false, false, metadb.KindFIFO, 0, time.Now().UTC())
	if regNode.ino == fifoNode.ino {
		t.Fatalf("expected distinct st_ino on kind flip, both got %d", regNode.ino)
	}

	// 7. Unlinking socket leaves no tombstone; unlinking FIFO removes it cleanly.
	if errno := rootNode.Unlink(ctx, "app.sock"); errno != 0 {
		t.Fatalf("Unlink app.sock failed: %v", errno)
	}
	if tombs, _ := pfs.Store().ListTombstones(ctx); len(tombs) != 0 {
		t.Fatalf("expected 0 tombstones after unlinking local socket, got %+v", tombs)
	}
	if errno := rootNode.Unlink(ctx, "pipe.fifo"); errno != 0 {
		t.Fatalf("Unlink pipe.fifo failed: %v", errno)
	}
}

func TestDelayedWriterReleaseDoesNotClobberNewerWriteSize(t *testing.T) {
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

	remote := mockremote.New("od-delayed-release", true)
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "od-delayed-release",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       false,
		Bootstrapped: true,
		WriteBack:    10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	rootState := newFSRoot(ctx, pfs)
	created, err := pfs.CreateFileLocal(ctx, "rapid.json", true, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	fileNode := rootState.newNode(created.ItemID, created.Path, false, false, 0, created.ModTime)

	// Writer 1: O_TRUNC, write 1086 bytes, Flush (Release delayed!).
	fh1Raw, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDWR|syscall.O_TRUNC))
	if errno != 0 {
		t.Fatalf("Open fh1: %v", errno)
	}
	fh1 := fh1Raw.(*localBlobHandle)
	if _, errno := fh1.Write(ctx, bytes.Repeat([]byte("a"), 1086), 0); errno != 0 {
		t.Fatalf("Write fh1: %v", errno)
	}
	if errno := fh1.Flush(ctx); errno != 0 {
		t.Fatalf("Flush fh1: %v", errno)
	}

	// Writer 2: O_TRUNC, write 3500 bytes, Flush, Release BEFORE fh1.Release runs!
	fh2Raw, _, errno := fileNode.Open(ctx, uint32(syscall.O_RDWR|syscall.O_TRUNC))
	if errno != 0 {
		t.Fatalf("Open fh2: %v", errno)
	}
	fh2 := fh2Raw.(*localBlobHandle)
	if _, errno := fh2.Write(ctx, bytes.Repeat([]byte("b"), 3500), 0); errno != 0 {
		t.Fatalf("Write fh2: %v", errno)
	}
	if errno := fh2.Flush(ctx); errno != 0 {
		t.Fatalf("Flush fh2: %v", errno)
	}
	if errno := fh2.Release(ctx); errno != 0 {
		t.Fatalf("Release fh2: %v", errno)
	}

	// Delayed async Release from writer 1 arrives AFTER writer 2 completed.
	if errno := fh1.Release(ctx); errno != 0 {
		t.Fatalf("delayed Release fh1: %v", errno)
	}

	var attr fuse.AttrOut
	if errno := fileNode.Getattr(ctx, nil, &attr); errno != 0 {
		t.Fatalf("Getattr after delayed Release: %v", errno)
	}
	if attr.Size != 3500 {
		t.Fatalf("delayed Release clobbered node size: got %d, want 3500", attr.Size)
	}
	dbEntry, err := pfs.Store().GetByPath(ctx, "rapid.json")
	if err != nil {
		t.Fatalf("GetByPath(rapid.json): %v", err)
	}
	if dbEntry.Size != 3500 {
		t.Fatalf("delayed Release clobbered DB size: got %d, want 3500", dbEntry.Size)
	}
}
