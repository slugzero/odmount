package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/onedrive/api"
	"github.com/rclone/rclone/fs"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/pinfs"
	"github.com/SlugZero/odmount/test/mockgraph"
	"github.com/SlugZero/odmount/test/mockremote"
)

type staticConnector struct {
	mu   sync.Mutex
	err  error
	conn *RemoteConnection
}

func (sc *staticConnector) Connect(_ context.Context) (*RemoteConnection, error) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.err != nil {
		return nil, sc.err
	}
	return sc.conn, nil
}

func TestGraphDeltaPaginationPinRehydration429And410Resync(t *testing.T) {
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

	// Start pinfs completely offline!
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:   "odmnt-delta-test",
		Store:  store,
		Cache:  cache,
		Online: false,
	})
	if err != nil {
		t.Fatal(err)
	}

	var notifyMu sync.Mutex
	var notifiedPaths []string
	pfs.ChangeNotify(ctx, func(rel string, _ fs.EntryType) {
		notifyMu.Lock()
		notifiedPaths = append(notifiedPaths, rel)
		notifyMu.Unlock()
	}, make(chan time.Duration))

	// Setup mock Graph server (page size = 2 to exercise @odata.nextLink pagination!)
	// and companion mockremote holding the actual file bytes for hydration.
	graphSrv := mockgraph.NewServer("drive-abc", 2)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)

	now := time.Now().UTC().Truncate(time.Second)
	v1Bytes := []byte("Version 1 pinned")
	otherBytes := []byte("Unpinned file")

	graphSrv.UpsertFolder("dir-proj", "root-id", "Projects", now)
	graphSrv.UpsertFile("file-pin", "dir-proj", "Roadmap.md", v1Bytes, now)
	graphSrv.UpsertFile("file-other", "root-id", "Temp.txt", otherBytes, now)

	remote.SeedFile("Projects/Roadmap.md", v1Bytes, now)
	remote.SeedFile("Temp.txt", otherBytes, now)

	// Pre-pin "Projects" BEFORE first sync so SyncOnce should hydrate Roadmap.md automatically!
	if err := store.SetPin(ctx, "Projects", true); err != nil {
		t.Fatal(err)
	}

	conn := &staticConnector{
		err: errors.New("simulated boot offline"),
		conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		},
	}

	sy := New(Config{
		PinFS:     pfs,
		Connector: conn,
	})

	// 1. First SyncOnce while offline fails gracefully; pinfs remains offline and usable
	if err := sy.SyncOnce(ctx); err == nil || pfs.IsOnline() {
		t.Fatalf("expected offline failure, got online=%v err=%v", pfs.IsOnline(), err)
	}

	// 2. Network comes online (with a simulated 429 Retry-After throttle on first request!)
	conn.mu.Lock()
	conn.err = nil
	conn.mu.Unlock()
	graphSrv.InjectThrottle429(1)

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("initial SyncOnce after 429 retry failed: %v", err)
	}
	if !pfs.IsOnline() || !pfs.IsBootstrapped() {
		t.Fatalf("expected pinfs online & bootstrapped, got online=%v bootstrapped=%v", pfs.IsOnline(), pfs.IsBootstrapped())
	}

	// Verify multi-page delta populated tree AND auto-hydrated pinned file (normalized ID = driveID#itemID)!
	if !cache.HasValidBlob(ctx, "drive-abc#file-pin", "") {
		t.Fatal("expected pinned file Projects/Roadmap.md (drive-abc#file-pin) to be auto-hydrated")
	}
	if cache.HasValidBlob(ctx, "drive-abc#file-other", "") {
		t.Fatal("unpinned file Temp.txt should NOT be proactively hydrated")
	}

	tok1, err := store.GetDeltaToken(ctx)
	if err != nil || tok1 == "" {
		t.Fatalf("expected persisted deltaLink, got %q err=%v", tok1, err)
	}

	// 3. Incremental remote update on pinned file + folder rename + deletion!
	v2Bytes := []byte("Version 2 updated from cloud!")
	graphSrv.UpsertFile("file-pin", "dir-proj", "Roadmap.md", v2Bytes, now.Add(time.Minute))
	remote.SeedFile("Projects/Roadmap.md", v2Bytes, now.Add(time.Minute))

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("incremental SyncOnce failed: %v", err)
	}

	// Verify VFS ChangeNotify fired AND pinned blob was re-hydrated with Version 2!
	notifyMu.Lock()
	gotNotifies := len(notifiedPaths)
	notifyMu.Unlock()
	if gotNotifies == 0 {
		t.Fatal("expected VFS ChangeNotify callback on incremental delta change")
	}

	fh, err := cache.OpenRead(ctx, "drive-abc#file-pin", "")
	if err != nil {
		t.Fatalf("OpenRead after incremental re-hydration: %v", err)
	}
	buf := make([]byte, 128)
	n, _ := fh.Read(buf)
	_ = fh.Close()
	if string(buf[:n]) != string(v2Bytes) {
		t.Fatalf("expected re-hydrated v2 content, got %q", string(buf[:n]))
	}

	// 4. Simulate 410 Gone token expiry + remote deletion while offline -> full resync prunes Temp.txt!
	graphSrv.DeleteItem("file-other")
	graphSrv.ExpireTokens()

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce 410 Gone recovery failed: %v", err)
	}
	if _, err := store.GetByPath(ctx, "Temp.txt"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected Temp.txt pruned during 410 full resync, got err=%v", err)
	}
	if _, err := store.GetByPath(ctx, "Projects/Roadmap.md"); err != nil {
		t.Fatalf("expected live entry preserved across 410 resync, got err=%v", err)
	}
}

func TestOneNotePackageAndChildrenAreFilteredAndStaleEntriesPruned(t *testing.T) {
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

	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od", Store: store, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	graphSrv := mockgraph.NewServer("drive-on", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)

	graphSrv.UpsertFolder("dir-docs", "root-id", "Documents", now)
	graphSrv.UpsertOneNotePackage("on-nb", "dir-docs", "Test Notebook", now)
	graphSrv.UpsertFile("on-sec", "on-nb", "New Section.one", []byte("onenote"), now)
	graphSrv.UpsertFile("doc-ok", "dir-docs", "Letter.txt", []byte("normal"), now)
	remote.SeedFile("Documents/Letter.txt", []byte("normal"), now)

	// Pre-populate a stale OneNote entry in metadb (e.g. if seen in a delta update)
	// and sync from scratch to verify OneNote packages and their children are filtered.
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "drive-on#root-id", Path: "", IsDir: true, ModTime: now},
		{ItemID: "drive-on#dir-docs", ParentID: "drive-on#root-id", Path: "Documents", IsDir: true, ModTime: now},
		{ItemID: "drive-on#on-nb", ParentID: "drive-on#dir-docs", Path: "Documents/Test Notebook", IsDir: true, ModTime: now},
	}); err != nil {
		t.Fatal(err)
	}

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}

	if _, err := store.GetByPath(ctx, "Documents/Test Notebook"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected stale OneNote notebook to be pruned, got err=%v", err)
	}
	if _, err := store.GetByPath(ctx, "Documents/Test Notebook/New Section.one"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected OneNote section child to be filtered, got err=%v", err)
	}
	if _, err := store.GetByPath(ctx, "Documents/Letter.txt"); err != nil {
		t.Fatalf("expected regular file Documents/Letter.txt to remain, got err=%v", err)
	}
}

func TestNormalizeRemoteSpecWithSpacesAndBareNames(t *testing.T) {
	cases := map[string]string{
		"":                        "onedrive:",
		"onedrive":                "onedrive:",
		"onedrive:":               "onedrive:",
		"My OneDrive":             "My OneDrive:",
		"My OneDrive:":            "My OneDrive:",
		"My OneDrive:Videos/2026": "My OneDrive:Videos/2026",
		"  OneDrive Personal  ":   "OneDrive Personal:",
	}
	for in, want := range cases {
		if got := NormalizeRemoteSpec(in); got != want {
			t.Fatalf("NormalizeRemoteSpec(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestOfflineConflictForksLocalEditUploadsConflictCopyAndTracksRecord(t *testing.T) {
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

	graphSrv := mockgraph.NewServer("drive-conf", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)
	remote.IDPrefix = graphSrv.DriveID + "#"

	now := time.Now().UTC().Truncate(time.Second)
	baseBytes := []byte("Base version v1")
	graphSrv.UpsertFolder("dir-proj", "root-id", "Projects", now)
	graphSrv.UpsertFile("file-doc", "dir-proj", "Specification.md", baseBytes, now)
	remote.SeedFile("Projects/Specification.md", baseBytes, now)

	if err := store.SetPin(ctx, "Projects", true); err != nil {
		t.Fatal(err)
	}

	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od", Store: store, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})

	// 1. Initial sync & pin hydration
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("initial SyncOnce: %v", err)
	}

	// 2. Go offline and edit Projects/Specification.md locally!
	remote.SetOnline(false)
	pfs.SetOnline(false)

	entry, err := store.GetByPath(ctx, "Projects/Specification.md")
	if err != nil {
		t.Fatal(err)
	}
	localEdit := []byte("Local offline edit by User A")
	fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, 2 /* O_RDWR */)
	if err != nil {
		t.Fatalf("offline OpenLocalFD: %v", err)
	}
	_ = fh.Truncate(0)
	if _, err := fh.WriteAt(localEdit, 0); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, entry.ItemID, int64(len(localEdit)), now.Add(time.Minute))

	// 3. Simultaneously, User B modifies Projects/Specification.md in OneDrive!
	cloudEdit := []byte("Concurrent cloud edit by User B")
	graphSrv.UpsertFile("file-doc", "dir-proj", "Specification.md", cloudEdit, now.Add(2*time.Minute))
	remote.SeedFile("Projects/Specification.md", cloudEdit, now.Add(2*time.Minute))

	// 4. Reconnect & SyncOnce -> transitions pfs online while holding writeback until /delta
	// detects the conflict, forks local edit to .conflict-*, records in DB, and uploads!
	remote.SetOnline(true)
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("reconnect SyncOnce: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	conflicts, err := store.ListConflicts(ctx)
	if err != nil || len(conflicts) != 1 {
		t.Fatalf("expected 1 tracked conflict record, got %+v err=%v", conflicts, err)
	}
	cf := conflicts[0]
	if cf.OriginalPath != "Projects/Specification.md" {
		t.Fatalf("unexpected conflict OriginalPath: %+v", cf)
	}

	// Verify ConflictPath was uploaded to OneDrive with User A's bytes, while OriginalPath holds User B's bytes!
	uploadedConflict, ok := remote.ReadSeededFile(cf.ConflictPath)
	if !ok || !bytes.Equal(uploadedConflict, localEdit) {
		t.Fatalf("expected conflict file %s uploaded to OneDrive with local bytes, ok=%v got=%q", cf.ConflictPath, ok, uploadedConflict)
	}
	remoteMain, ok := remote.ReadSeededFile("Projects/Specification.md")
	if !ok || !bytes.Equal(remoteMain, cloudEdit) {
		t.Fatalf("expected main file on OneDrive to retain cloud bytes, ok=%v got=%q", ok, remoteMain)
	}
}

func TestDeltaDecodesOneDriveLeadingSpaceNamesAndPreservesNanosecondMtime(t *testing.T) {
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

	graphSrv := mockgraph.NewServer("drive-music", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)
	remote.IDPrefix = graphSrv.DriveID + "#"

	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od", Store: store, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})

	// Seed an already-uploaded local entry with a leading-space album name, colons/question marks,
	// and a preserved sub-second nanosecond timestamp (as produced by Meld copy + upload).
	localAlbumPath := "Media/Albums/Sample Artist/ Leading Space Album [1001] [2022]"
	localTrackPath := localAlbumPath + "/01 - What Is Happening?.flac"
	trackBytes := []byte("flac-audio-payload-2022")
	preciseMtime := time.Date(2022, 5, 10, 14, 30, 12, 741852963, time.UTC)

	// Graph stores Rclone's encoded names ("␠" for leading space, "？" for "?") and whole-second timestamps!
	coarseMtime := preciseMtime.Truncate(time.Second)
	graphSrv.UpsertFolder("dir-media", "root-id", "Media", coarseMtime)
	graphSrv.UpsertFolder("dir-albums", "dir-media", "Albums", coarseMtime)
	graphSrv.UpsertFolder("dir-artist", "dir-albums", "Sample Artist", coarseMtime)
	graphSrv.UpsertFolder("dir-album", "dir-artist", "␠Leading Space Album [1001] [2022]", coarseMtime)
	graphSrv.UpsertFile("file-t1", "dir-album", "01 - What Is Happening？.flac", trackBytes, coarseMtime)

	qxh, _, err := blobcache.ComputeQuickXorHash(bytes.NewReader(trackBytes))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{
			ItemID:    graphSrv.DriveID + "#dir-album",
			ParentID:  graphSrv.DriveID + "#dir-artist",
			Path:      localAlbumPath,
			Name:      " Leading Space Album [1001] [2022]",
			IsDir:     true,
			ModTime:   preciseMtime,
			SyncState: metadb.SyncClean,
		},
		{
			ItemID:       graphSrv.DriveID + "#file-t1",
			ParentID:     graphSrv.DriveID + "#dir-album",
			Path:         localTrackPath,
			Name:         "01 - What Is Happening?.flac",
			IsDir:        false,
			Size:         int64(len(trackBytes)),
			ModTime:      preciseMtime,
			QuickXorHash: qxh,
			RemoteHash:   qxh,
			RemoteSize:   int64(len(trackBytes)),
			SyncState:    metadb.SyncClean,
		},
	}); err != nil {
		t.Fatal(err)
	}

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}

	// Verify /delta decoded "␠Leading Space..." and "？" back to standard POSIX names and kept nanosecond ModTime!
	gotAlbum, err := store.GetByPath(ctx, localAlbumPath)
	if err != nil {
		t.Fatalf("expected leading-space album path preserved after /delta, got err=%v", err)
	}
	if gotAlbum.Name != " Leading Space Album [1001] [2022]" {
		t.Fatalf("unexpected album Name after /delta: %q", gotAlbum.Name)
	}

	gotTrack, err := store.GetByPath(ctx, localTrackPath)
	if err != nil {
		t.Fatalf("expected decoded track path preserved after /delta, got err=%v", err)
	}
	if !gotTrack.ModTime.Equal(preciseMtime) {
		t.Fatalf("expected nanosecond ModTime %v preserved across whole-second /delta sync, got %v", preciseMtime, gotTrack.ModTime)
	}
}

func TestDeltaPermFileConflictFreeLWWMergeSameAndDifferentFiles(t *testing.T) {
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

	graphSrv := mockgraph.NewServer("drive-perm", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)
	remote.IDPrefix = graphSrv.DriveID + "#"

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:        "od",
		Store:       store,
		Cache:       cache,
		Upstream:    remote,
		Online:      true,
		WriteBack:   5 * time.Millisecond,
		DeleteDelay: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})

	now := time.Now().UTC().Truncate(time.Second)
	b1 := []byte("#!/bin/sh\necho deploy\n")
	b2 := []byte("#!/bin/sh\necho backup\n")

	remote.SeedFile("ops/deploy.sh", b1, now)
	remote.SeedFile("ops/backup.sh", b2, now)
	graphSrv.UpsertFolder("dir-ops", "root-id", "ops", now)
	graphSrv.UpsertFile("f-deploy", "dir-ops", "deploy.sh", b1, now)
	graphSrv.UpsertFile("f-backup", "dir-ops", "backup.sh", b2, now)

	// Initial online sync populates ops/deploy.sh and ops/backup.sh.
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("initial SyncOnce: %v", err)
	}

	// Switch offline and modify permissions locally on Machine B:
	// - deploy.sh @ t=200 -> 0700 (NEWER than Machine A's t=100 -> 0755 on the SAME file!)
	// - backup.sh @ t=150 -> 0755 (OLDER than Machine A's t=300 -> 0750 on the SAME file!)
	remote.SetOnline(false)
	pfs.SetOnline(false)

	deployEntry, err := store.GetByPath(ctx, "ops/deploy.sh")
	if err != nil {
		t.Fatal(err)
	}
	backupEntry, err := store.GetByPath(ctx, "ops/backup.sh")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, deployEntry.ItemID, metadb.EncodeExplicitPermMode(0o700), "", "", 200); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, backupEntry.ItemID, metadb.EncodeExplicitPermMode(0o755), "", "", 150); err != nil {
		t.Fatal(err)
	}
	_ = pfs.ReloadPermCache(ctx)
	// Trigger local dirty ops/.odmnt.perm generation while offline:
	if _, err := pfs.ChmodEntry(ctx, deployEntry.ItemID, 0o700); err != nil {
		t.Fatal(err)
	}
	// Pin exact deterministic timestamps (t=200 for deploy.sh, t=150 for backup.sh) in SQLite:
	_, _ = store.UpdateEntryPermissions(ctx, deployEntry.ItemID, metadb.EncodeExplicitPermMode(0o700), "", "", 200)
	_, _ = store.UpdateEntryPermissions(ctx, backupEntry.ItemID, metadb.EncodeExplicitPermMode(0o755), "", "", 150)
	_ = pfs.ReloadPermCache(ctx)

	// Meanwhile on OneDrive (Machine A), ops/.odmnt.perm was updated with:
	// - self: 0750 @ t=120
	// - deploy.sh: 0755 @ t=100 (older than local t=200 -> local 0700 MUST win!)
	// - backup.sh: 0750 @ t=300 (newer than local t=150 -> remote 0750 MUST win!)
	remotePermPayload, err := pinfs.MarshalPermFile(pinfs.PermFile{
		Version: 1,
		Self:    &pinfs.PermRule{Mode: "0750", UpdatedAt: 120},
		Entries: map[string]pinfs.PermRule{
			"deploy.sh": {Mode: "0755", UpdatedAt: 100},
			"backup.sh": {Mode: "0750", UpdatedAt: 300},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	remote.SetOnline(true)
	remote.SeedFile("ops/.odmnt.perm", remotePermPayload, now.Add(time.Minute))
	graphSrv.UpsertFile("f-ops-perm", "dir-ops", ".odmnt.perm", remotePermPayload, now.Add(time.Minute))

	// Reconnect and run /delta SyncOnce + flush merged .odmnt.perm writeback!
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("reconnect SyncOnce: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	// 1. ZERO conflict files (.odmnt.perm.conflict-*) may ever be created!
	conflicts, err := store.ListConflicts(ctx)
	if err != nil || len(conflicts) != 0 {
		t.Fatalf("expected 0 conflicts on .odmnt.perm LWW merge, got %+v err=%v", conflicts, err)
	}

	// 2. Verify exact LWW winners locally:
	if eff := pfs.ResolvePermissions("ops", true, nil); eff.Mode != 0o750 {
		t.Fatalf("expected ops dir mode 0750 from remote self rule, got %04o", eff.Mode)
	}
	if eff := pfs.ResolvePermissions("ops/deploy.sh", false, nil); eff.Mode != 0o700 {
		t.Fatalf("expected ops/deploy.sh local newer t=200 (0700) to beat remote t=100 (0755), got %04o", eff.Mode)
	}
	if eff := pfs.ResolvePermissions("ops/backup.sh", false, nil); eff.Mode != 0o750 {
		t.Fatalf("expected ops/backup.sh remote newer t=300 (0750) to beat local t=150 (0755), got %04o", eff.Mode)
	}

	// 3. Verify merged .odmnt.perm was uploaded back to OneDrive with both winners!
	uploadedRaw, ok := remote.ReadSeededFile("ops/.odmnt.perm")
	if !ok {
		t.Fatal("expected merged ops/.odmnt.perm uploaded back to OneDrive")
	}
	uploadedPF, err := pinfs.UnmarshalPermFile(uploadedRaw)
	if err != nil {
		t.Fatal(err)
	}
	if uploadedPF.Entries["deploy.sh"].Mode != "0700" || uploadedPF.Entries["backup.sh"].Mode != "0750" {
		t.Fatalf("unexpected merged remote .odmnt.perm entries: %+v", uploadedPF.Entries)
	}
}

func TestRemoteFolderDeletePreservesDirtyLocalChildren(t *testing.T) {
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

	graphSrv := mockgraph.NewServer("drive-h5", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)
	remote.IDPrefix = graphSrv.DriveID + "#"

	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od-h5", Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})

	now := time.Now().UTC().Truncate(time.Second)
	graphSrv.UpsertFolder("dir-work", "root-id", "Work", now)
	graphSrv.UpsertFile("file-old", "dir-work", "old.txt", []byte("old"), now)
	remote.SeedFile("Work/old.txt", []byte("old"), now)

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("initial SyncOnce: %v", err)
	}

	// Go offline and create a new unsynced file inside Work/.
	remote.SetOnline(false)
	pfs.SetOnline(false)
	entry, err := pfs.CreateFileLocal(ctx, "Work/local-draft.txt", true, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, 2 /* O_RDWR */)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("unsynced local work")
	if _, err := fh.Write(payload); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, entry.ItemID, int64(len(payload)), now.Add(time.Minute))

	// Another device deletes Work/ on OneDrive.
	graphSrv.DeleteItem("dir-work")
	_ = remote.Purge(ctx, "Work")

	// Reconnect, sync /delta, and flush queued uploads.
	remote.SetOnline(true)
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("reconnect SyncOnce: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	if got, err := store.GetByPath(ctx, "Work/local-draft.txt"); err != nil || got == nil {
		t.Fatalf("dirty local file Work/local-draft.txt lost: err=%v", err)
	}
	if _, err := store.GetByPath(ctx, "Work/old.txt"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected clean remotely deleted sibling Work/old.txt removed locally, err=%v", err)
	}
	if uploaded, ok := remote.ReadSeededFile("Work/local-draft.txt"); !ok || !bytes.Equal(uploaded, payload) {
		t.Fatalf("expected Work/local-draft.txt re-uploaded to OneDrive, ok=%v got=%q", ok, uploaded)
	}
}

func TestFullResyncPrunePreservesDirtyLocalChildren(t *testing.T) {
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

	graphSrv := mockgraph.NewServer("drive-h6", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)
	remote.IDPrefix = graphSrv.DriveID + "#"

	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od-h6", Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})

	now := time.Now().UTC().Truncate(time.Second)
	graphSrv.UpsertFolder("dir-proj", "root-id", "Proj", now)
	graphSrv.UpsertFile("file-1", "dir-proj", "readme.txt", []byte("v1"), now)
	remote.SeedFile("Proj/readme.txt", []byte("v1"), now)

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("initial SyncOnce: %v", err)
	}

	remote.SetOnline(false)
	pfs.SetOnline(false)
	entry, err := pfs.CreateFileLocal(ctx, "Proj/offline-note.txt", true, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, 2 /* O_RDWR */)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("offline note")
	if _, err := fh.Write(payload); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, entry.ItemID, int64(len(payload)), now.Add(time.Minute))

	// Remote folder is deleted AND delta token expires (410 Gone -> full resync).
	graphSrv.DeleteItem("dir-proj")
	graphSrv.DeleteItem("file-1")
	_ = remote.Purge(ctx, "Proj")
	graphSrv.ExpireTokens()

	remote.SetOnline(true)
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("410 resync SyncOnce: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	if got, err := store.GetByPath(ctx, "Proj/offline-note.txt"); err != nil || got == nil {
		t.Fatalf("dirty local file Proj/offline-note.txt lost during 410 resync: err=%v", err)
	}
	if _, err := store.GetByPath(ctx, "Proj/readme.txt"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected clean remotely deleted sibling Proj/readme.txt removed locally, err=%v", err)
	}
	if uploaded, ok := remote.ReadSeededFile("Proj/offline-note.txt"); !ok || !bytes.Equal(uploaded, payload) {
		t.Fatalf("expected Proj/offline-note.txt re-uploaded to OneDrive, ok=%v got=%q", ok, uploaded)
	}
}

type funcConnector struct {
	fn func(ctx context.Context) (*RemoteConnection, error)
}

func (fc *funcConnector) Connect(ctx context.Context) (*RemoteConnection, error) {
	return fc.fn(ctx)
}

func TestUploadStallRebuildsUpstreamTransportAndResumes(t *testing.T) {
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

	staleRemote := mockremote.New("stale", true)
	staleRemote.SetPutChunkDelay(15 * time.Second) // simulates half-open dead HTTP/2 socket after suspend/resume
	freshRemote := mockremote.New("fresh", true)

	var connectCount atomic.Int32
	var closedFirst atomic.Bool

	pfs, err := pinfs.New(context.Background(), pinfs.Config{
		Name:               "od-stall-reset",
		Store:              store,
		Cache:              cache,
		Online:             false,
		Bootstrapped:       true,
		WriteBack:          10 * time.Millisecond,
		UploadStallTimeout: 80 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	sy := New(Config{
		PinFS:         pfs,
		PollInterval:  10 * time.Second,
		RetryInterval: 50 * time.Millisecond,
		Connector: &funcConnector{fn: func(_ context.Context) (*RemoteConnection, error) {
			n := connectCount.Add(1)
			if n == 1 {
				return &RemoteConnection{
					Upstream: staleRemote,
					Close:    func() { closedFirst.Store(true) },
				}, nil
			}
			return &RemoteConnection{
				Upstream: freshRemote,
			}, nil
		}},
	})

	runCtx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		_ = sy.Run(runCtx)
	}()
	defer func() {
		cancel()
		<-runDone
	}()

	deadline := time.Now().Add(2 * time.Second)
	for !pfs.IsOnline() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !pfs.IsOnline() {
		t.Fatal("expected initial connect to bring pinfs online")
	}

	payload := bytes.Repeat([]byte("Z"), 32*1024)
	entry, err := pfs.CreateFileLocal(context.Background(), "resume.bin", true, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	fh, _, err := pfs.OpenLocalFD(context.Background(), entry.ItemID, 2 /* O_RDWR */)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write(payload); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(context.Background(), entry.ItemID, int64(len(payload)), time.Now().UTC())

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		uploads, queued := pfs.TransferQueueSnapshot(context.Background())
		if closedFirst.Load() && connectCount.Load() >= 2 && len(uploads) == 0 && queued == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	if !closedFirst.Load() {
		t.Fatal("expected stalled connection's Close() to be invoked")
	}
	if connectCount.Load() < 2 {
		t.Fatalf("expected fresh Connect() after upload stall, got %d", connectCount.Load())
	}
	if got, ok := freshRemote.ReadSeededFile("resume.bin"); !ok || !bytes.Equal(got, payload) {
		t.Fatalf("expected resume.bin uploaded to fresh transport, ok=%v len=%d", ok, len(got))
	}
}

type failingDelta struct {
	err error
}

func (fd *failingDelta) FetchPage(_ context.Context, _ string) (*api.DeltaResponse, error) {
	return nil, fd.err
}

func TestSyncFailureDropsCachedConnectionForFreshReconnect(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od-drop", Store: store, Cache: cache, Online: false, Bootstrapped: true})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	var connectCount atomic.Int32
	var closedFirst atomic.Bool
	sy := New(Config{
		PinFS: pfs,
		Connector: &funcConnector{fn: func(_ context.Context) (*RemoteConnection, error) {
			n := connectCount.Add(1)
			if n == 1 {
				return &RemoteConnection{
					Upstream: mockremote.New("r1", true),
					Delta:    &failingDelta{err: errors.New("simulated network reset")},
					Close:    func() { closedFirst.Store(true) },
				}, nil
			}
			return &RemoteConnection{
				Upstream: mockremote.New("r2", true),
			}, nil
		}},
	})

	if err := sy.SyncOnce(ctx); err == nil {
		t.Fatal("expected first SyncOnce to fail")
	}
	if !closedFirst.Load() {
		t.Fatal("expected handleSyncFailure to close and drop cached connection")
	}
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("expected second SyncOnce to reconnect cleanly, got %v", err)
	}
	if connectCount.Load() != 2 {
		t.Fatalf("expected 2 Connect calls, got %d", connectCount.Load())
	}
}

func TestDeltaConflictCancelsInFlightUploadBeforeForking(t *testing.T) {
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

	graphSrv := mockgraph.NewServer("drive-m8", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)
	remote.IDPrefix = graphSrv.DriveID + "#"

	now := time.Now().UTC().Truncate(time.Second)
	graphSrv.UpsertFolder("dir-p", "root-id", "Projects", now)
	graphSrv.UpsertFile("file-doc", "dir-p", "doc.txt", []byte("base-v1"), now)
	remote.SeedFile("Projects/doc.txt", []byte("base-v1"), now)
	if err := store.SetPin(ctx, "Projects", true); err != nil {
		t.Fatal(err)
	}

	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od-m8", Store: store, Cache: cache, WriteBack: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}

	// Block upload of Projects/doc.txt so it is actively in-flight when /delta arrives.
	started, release := remote.BlockPutPath("Projects/doc.txt")
	defer release()

	entry, err := store.GetByPath(ctx, "Projects/doc.txt")
	if err != nil {
		t.Fatal(err)
	}
	localEdit := []byte("local-edit-while-uploading")
	fh, _, err := pfs.OpenLocalFD(ctx, entry.ItemID, 2 /* O_RDWR */)
	if err != nil {
		t.Fatal(err)
	}
	_ = fh.Truncate(0)
	if _, err := fh.WriteAt(localEdit, 0); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, entry.ItemID, int64(len(localEdit)), now.Add(time.Minute))

	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight Put to start")
	}

	// Remote edit arrives via /delta while Put is blocked.
	cloudEdit := []byte("cloud-edit-wins-original")
	graphSrv.UpsertFile("file-doc", "dir-p", "doc.txt", cloudEdit, now.Add(2*time.Minute))
	remote.SeedFile("Projects/doc.txt", cloudEdit, now.Add(2*time.Minute))

	// Run SyncOnce in a goroutine; release the blocked Put right after /delta starts cancelling.
	syncDone := make(chan error, 1)
	go func() {
		syncDone <- sy.SyncOnce(ctx)
	}()
	// Wait briefly until the upload is aborted, then release mockremote's blocker.
	deadline := time.Now().Add(2 * time.Second)
	for len(pfs.ActiveUploads()) > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	release()
	if err := <-syncDone; err != nil {
		t.Fatalf("SyncOnce during in-flight upload: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	conflicts, err := store.ListConflicts(ctx)
	if err != nil || len(conflicts) != 1 {
		t.Fatalf("expected 1 conflict record, got %+v err=%v", conflicts, err)
	}
	if got, ok := remote.ReadSeededFile("Projects/doc.txt"); !ok || !bytes.Equal(got, cloudEdit) {
		t.Fatalf("expected remote original to retain cloud edit, ok=%v got=%q", ok, got)
	}
	if got, ok := remote.ReadSeededFile(conflicts[0].ConflictPath); !ok || !bytes.Equal(got, localEdit) {
		t.Fatalf("expected conflict copy %s uploaded with local edit, ok=%v got=%q", conflicts[0].ConflictPath, ok, got)
	}
}

func TestRemoteEditToUncachedLocallyRenamedFilePreservesRename(t *testing.T) {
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

	graphSrv := mockgraph.NewServer("drive-m9", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)
	remote.IDPrefix = graphSrv.DriveID + "#"

	now := time.Now().UTC().Truncate(time.Second)
	graphSrv.UpsertFile("file-r", "root-id", "old.txt", []byte("v1"), now)
	remote.SeedFile("old.txt", []byte("v1"), now)

	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od-m9", Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}

	// Go offline and rename uncached old.txt -> new.txt.
	remote.SetOnline(false)
	pfs.SetOnline(false)
	if _, err := pfs.RenameEntryAsync(ctx, "old.txt", "new.txt"); err != nil {
		t.Fatal(err)
	}

	// Another device edits old.txt remotely to "v2".
	graphSrv.UpsertFile("file-r", "root-id", "old.txt", []byte("v2"), now.Add(time.Minute))
	remote.SeedFile("old.txt", []byte("v2"), now.Add(time.Minute))

	remote.SetOnline(true)
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("reconnect SyncOnce: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations: %v", err)
	}

	if got, ok := remote.ReadSeededFile("new.txt"); !ok || string(got) != "v2" {
		t.Fatalf("expected renamed new.txt with updated remote content v2, ok=%v got=%q", ok, got)
	}
	if _, ok := remote.ReadSeededFile("old.txt"); ok {
		t.Fatal("expected old.txt moved away on OneDrive")
	}
}

func TestGraphRestoreItemAndDeltaCleansRemoteTrashRef(t *testing.T) {
	ctx := context.Background()
	var gotPath, gotMethod string
	var gotBody map[string]any
	restoreStatus := http.StatusOK

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		if restoreStatus == http.StatusNotFound {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{
			"id": "file-123",
			"name": "restored.txt",
			"size": 42,
			"eTag": "etag-9",
			"parentReference": {"driveId": "drive-test-1", "id": "parent-99"},
			"file": {"hashes": {"quickXorHash": ""}}
		}`)
	}))
	defer srv.Close()

	client := &HTTPGraphDeltaClient{
		HTTPClient:   srv.Client(),
		GraphBaseURL: srv.URL,
		DriveID:      "drive-test-1",
		DriveType:    "personal",
	}

	// 1. Personal restore posts to /restore with parentReference + name.
	restored, err := client.RestoreItem(ctx, "drive-test-1#file-123", "drive-test-1#parent-99", "restored.txt")
	if err != nil {
		t.Fatalf("RestoreItem: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/v1.0/drives/drive-test-1/items/file-123/restore" {
		t.Fatalf("unexpected request: %s %s", gotMethod, gotPath)
	}
	if gotBody["name"] != "restored.txt" {
		t.Fatalf("expected name=restored.txt in body, got %+v", gotBody)
	}
	if pr, ok := gotBody["parentReference"].(map[string]any); !ok || pr["id"] != "parent-99" {
		t.Fatalf("expected parentReference.id=parent-99, got %+v", gotBody)
	}
	if restored.ItemID != "drive-test-1#file-123" || restored.Size != 42 {
		t.Fatalf("unexpected restored entry: %+v", restored)
	}

	// 2. 404 maps to fs.ErrorObjectNotFound.
	restoreStatus = http.StatusNotFound
	if _, err := client.RestoreItem(ctx, "drive-test-1#gone", "", ""); !errors.Is(err, fs.ErrorObjectNotFound) {
		t.Fatalf("expected ErrorObjectNotFound on 404, got %v", err)
	}

	// 3. Business drive returns EOPNOTSUPP without issuing HTTP request.
	gotPath = ""
	bizClient := &HTTPGraphDeltaClient{
		HTTPClient:   srv.Client(),
		GraphBaseURL: srv.URL,
		DriveID:      "drive-biz-1",
		DriveType:    "business",
	}
	if _, err := bizClient.RestoreItem(ctx, "drive-biz-1#file-1", "", ""); !errors.Is(err, syscall.EOPNOTSUPP) {
		t.Fatalf("expected EOPNOTSUPP for business drive, got %v", err)
	}
	if gotPath != "" {
		t.Fatalf("business restore should not send HTTP request, got %s", gotPath)
	}

	// 4. Syncer auto-sets 93d retention for business and cleans stale remote_trash when /delta shows item live again.
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	graphSrv := mockgraph.NewServer("drive-trash", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)
	remote.IDPrefix = graphSrv.DriveID + "#"
	now := time.Now().UTC().Truncate(time.Second)

	content := []byte("restored-on-web")
	graphSrv.UpsertFile("web-restored", "root-id", "back.txt", content, now)
	if _, err := cache.PutStream(ctx, "local:tr1", bytes.NewReader(content), int64(len(content)), ""); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "local:tr1", Path: ".Trash-1000/files/back.txt", Name: "back.txt", Size: int64(len(content)), ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "local:ti1", Path: ".Trash-1000/info/back.txt.trashinfo", Name: "back.txt.trashinfo", ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRemoteTrash(ctx, metadb.RemoteTrashRecord{
		LocalItemID:  "local:tr1",
		RemoteItemID: "drive-trash#web-restored",
		RemotePath:   "back.txt",
		TrashedAt:    now,
		ExpiresAt:    now.Add(30 * 24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od-trash", Store: store, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream:  remote,
			DriveType: "business",
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got := pfs.TrashRetention(); got != pinfs.DefaultBusinessTrashRetention {
		t.Fatalf("expected 93d retention for business drive, got %v", got)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/files/back.txt"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected stale trash placeholder removed after /delta saw item live, err=%v", err)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/info/back.txt.trashinfo"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected matching .trashinfo removed after /delta saw item live, err=%v", err)
	}
	if !cache.HasValidBlob(ctx, "drive-trash#web-restored", "") {
		t.Fatal("expected cached trash blob transferred onto web-restored remote item id with zero download")
	}
}

func TestFetchAccountNameAndPersist(t *testing.T) {
	ctx := context.Background()

	// 1. /drives/{driveId} returns both displayName and email -> prefers displayName.
	srvDrive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1.0/drives/") {
			_, _ = w.Write([]byte(`{"owner":{"user":{"email":"owner@example.com","displayName":"Jane Doe"}}}`))
			return
		}
		t.Errorf("unexpected request to %s when drive owner returned displayName", r.URL.Path)
		http.NotFound(w, r)
	}))
	defer srvDrive.Close()

	cDrive := &HTTPGraphDeltaClient{HTTPClient: srvDrive.Client(), GraphBaseURL: srvDrive.URL, DriveID: "drive-test-1"}
	got, err := cDrive.FetchAccountName(ctx)
	if err != nil || got != "Jane Doe" {
		t.Fatalf("FetchAccountName (drive displayName) = %q, %v; want Jane Doe", got, err)
	}

	// 2. /drives/{driveId} returns only email, /me returns displayName + UPN -> prefers /me displayName.
	srvMeDisplay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/v1.0/drives/"):
			_, _ = w.Write([]byte(`{"owner":{"user":{"email":"owner@example.com"}}}`))
		case r.URL.Path == "/v1.0/me":
			_, _ = w.Write([]byte(`{"userPrincipalName":"user@example.com","displayName":"Jane Doe"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srvMeDisplay.Close()

	cMeDisplay := &HTTPGraphDeltaClient{HTTPClient: srvMeDisplay.Client(), GraphBaseURL: srvMeDisplay.URL, DriveID: "drive-test-2"}
	got, err = cMeDisplay.FetchAccountName(ctx)
	if err != nil || got != "Jane Doe" {
		t.Fatalf("FetchAccountName (/me displayName) = %q, %v; want Jane Doe", got, err)
	}

	// 3. No displayName anywhere, /drives/{driveId} returns email and /me returns 403 -> falls back to owner.user.email.
	srvDriveEmailFallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/v1.0/drives/"):
			_, _ = w.Write([]byte(`{"owner":{"user":{"email":"owner@example.com"}}}`))
		case r.URL.Path == "/v1.0/me":
			http.Error(w, "forbidden", http.StatusForbidden)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srvDriveEmailFallback.Close()

	cDriveEmail := &HTTPGraphDeltaClient{HTTPClient: srvDriveEmailFallback.Client(), GraphBaseURL: srvDriveEmailFallback.URL, DriveID: "drive-test-3"}
	got, err = cDriveEmail.FetchAccountName(ctx)
	if err != nil || got != "owner@example.com" {
		t.Fatalf("FetchAccountName (drive email fallback) = %q, %v; want owner@example.com", got, err)
	}

	// 4. Empty drive owner, /me returns only userPrincipalName -> falls back to UPN.
	srvMeUPN := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/v1.0/drives/"):
			_, _ = w.Write([]byte(`{"owner":{"user":{}}}`))
		case r.URL.Path == "/v1.0/me":
			_, _ = w.Write([]byte(`{"userPrincipalName":"user@example.com"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srvMeUPN.Close()

	cMeUPN := &HTTPGraphDeltaClient{HTTPClient: srvMeUPN.Client(), GraphBaseURL: srvMeUPN.URL, DriveID: "drive-test-4"}
	got, err = cMeUPN.FetchAccountName(ctx)
	if err != nil || got != "user@example.com" {
		t.Fatalf("FetchAccountName (/me UPN fallback) = %q, %v; want user@example.com", got, err)
	}

	// 5. SyncOnce persists resolved account name into metadb so cold offline pinfs loads it immediately.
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
	graphSrv := mockgraph.NewServer("drive-acct", 10)
	defer graphSrv.Close()
	remote := mockremote.New("od", true)
	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od:", Store: store, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Account:  cMeDisplay,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if pfs.AccountName() != "Jane Doe" {
		t.Fatalf("pfs.AccountName() = %q, want Jane Doe", pfs.AccountName())
	}

	pfsOffline, err := pinfs.New(ctx, pinfs.Config{Name: "od:", Store: store, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer pfsOffline.Shutdown()
	if pfsOffline.AccountName() != "Jane Doe" {
		t.Fatalf("expected cold offline pinfs to reload persisted account name, got %q", pfsOffline.AccountName())
	}
}

func TestFetchWebURLPersonalAndSharePointNormalization(t *testing.T) {
	ctx := context.Background()

	responses := map[string]string{
		"personal-1": `{"id":"personal-1","name":"Report.docx","webUrl":"https://1drv.ms/w/c/example123"}`,
		"sp-raw":     `{"id":"sp-raw","name":"Budget.xlsx","webUrl":"https://contoso-my.sharepoint.com/personal/user/Documents/Budget.xlsx"}`,
		"sp-doc":     `{"id":"sp-doc","name":"Deck.pptx","webUrl":"https://contoso-my.sharepoint.com/:p:/r/personal/user/_layouts/15/Doc.aspx?sourcedoc=%7B123%7D"}`,
		"bad-http":   `{"id":"bad-http","name":"Evil.docx","webUrl":"http://example.com/Evil.docx"}`,
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for id, body := range responses {
			if strings.HasSuffix(r.URL.Path, "/items/"+id) {
				if r.URL.Query().Get("$select") != "id,name,webUrl" {
					t.Errorf("unexpected $select=%q", r.URL.Query().Get("$select"))
				}
				_, _ = w.Write([]byte(body))
				return
			}
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	c := &HTTPGraphDeltaClient{HTTPClient: srv.Client(), GraphBaseURL: srv.URL, DriveID: "drive-test-1"}

	// 1. Personal 1drv.ms URL returned untouched.
	got, err := c.FetchWebURL(ctx, "drive-test-1#personal-1")
	if err != nil || got != "https://1drv.ms/w/c/example123" {
		t.Fatalf("FetchWebURL(personal-1) = %q, %v", got, err)
	}

	// 2. Direct SharePoint Office file URL gets web=1 appended.
	got, err = c.FetchWebURL(ctx, "drive-test-1#sp-raw")
	if err != nil || got != "https://contoso-my.sharepoint.com/personal/user/Documents/Budget.xlsx?web=1" {
		t.Fatalf("FetchWebURL(sp-raw) = %q, %v", got, err)
	}

	// 3. SharePoint /_layouts/15/Doc.aspx URL preserved untouched.
	wantDoc := "https://contoso-my.sharepoint.com/:p:/r/personal/user/_layouts/15/Doc.aspx?sourcedoc=%7B123%7D"
	got, err = c.FetchWebURL(ctx, "drive-test-1#sp-doc")
	if err != nil || got != wantDoc {
		t.Fatalf("FetchWebURL(sp-doc) = %q, %v; want %q", got, err, wantDoc)
	}

	// 4. Non-https scheme rejected.
	if _, err := c.FetchWebURL(ctx, "drive-test-1#bad-http"); err == nil {
		t.Fatal("expected non-https webUrl to be rejected")
	}

	// 5. Missing item returns metadb.ErrNotFound.
	if _, err := c.FetchWebURL(ctx, "drive-test-1#missing"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected metadb.ErrNotFound, got %v", err)
	}
}

type countingListPermStore struct {
	metadb.Store
	listCalls atomic.Int64
}

func (c *countingListPermStore) ListPermissionOverrides(ctx context.Context) ([]metadb.PermOverride, error) {
	c.listCalls.Add(1)
	return c.Store.ListPermissionOverrides(ctx)
}

func TestDeltaSyncUpdatesPermCacheWithoutFullReload(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()
	cs := &countingListPermStore{Store: rawStore}

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), cs, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	graphSrv := mockgraph.NewServer("drive-perm-sync", 10)
	defer graphSrv.Close()
	remote := mockremote.New("onedrive", true)
	remote.IDPrefix = graphSrv.DriveID + "#"

	permPayload, err := pinfs.MarshalPermFile(pinfs.PermFile{
		Version: 1,
		Self:    &pinfs.PermRule{Mode: "0700", UpdatedAt: now.UnixNano()},
		Entries: map[string]pinfs.PermRule{
			"run.sh": {Mode: "0755", UpdatedAt: now.UnixNano()},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	graphSrv.UpsertFolder("d-ops", "root-id", "ops", now)
	graphSrv.UpsertFile("f-run", "d-ops", "run.sh", []byte("#!/bin/sh\n"), now)
	graphSrv.UpsertFile("f-del", "d-ops", "gone.sh", []byte("bye"), now)
	graphSrv.UpsertFile("f-perm", "d-ops", ".odmnt.perm", permPayload, now)
	remote.SeedFile("ops/run.sh", []byte("#!/bin/sh\n"), now)
	remote.SeedFile("ops/gone.sh", []byte("bye"), now)
	remote.SeedFile("ops/.odmnt.perm", permPayload, now)

	pfs, err := pinfs.New(ctx, pinfs.Config{Store: cs, Cache: cache, Upstream: remote, Online: true})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &HTTPGraphDeltaClient{
				HTTPClient:   http.DefaultClient,
				GraphBaseURL: graphSrv.BaseURL(),
				DriveID:      graphSrv.DriveID,
			},
		}},
	})

	cs.listCalls.Store(0)
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("initial SyncOnce: %v", err)
	}
	// Initial full resync calls pruneUnseenEntries once (which reloads perm cache once).
	if got := cs.listCalls.Load(); got > 1 {
		t.Fatalf("expected at most 1 ListPermissionOverrides call during initial full resync, got %d", got)
	}
	if m := pfs.ResolvePermissions("ops", true, nil).Mode; m != 0o700 {
		t.Fatalf("expected ops mode 0700 after delta sync, got %04o", m)
	}
	if m := pfs.ResolvePermissions("ops/run.sh", false, nil).Mode; m != 0o755 {
		t.Fatalf("expected ops/run.sh mode 0755 after delta sync, got %04o", m)
	}

	// Give gone.sh an override, then run an incremental delta with a remote dir rename + file delete.
	goneEntry, err := rawStore.GetByPath(ctx, "ops/gone.sh")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pfs.ChmodEntry(ctx, goneEntry.ItemID, 0o751); err != nil {
		t.Fatal(err)
	}
	graphSrv.DeleteItem("f-del")
	graphSrv.UpsertFolder("d-ops", "root-id", "ops-renamed", now.Add(time.Minute))
	graphSrv.UpsertFile("f-run", "d-ops", "run-renamed.sh", []byte("#!/bin/sh\n"), now.Add(time.Minute))

	cs.listCalls.Store(0)
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("incremental SyncOnce: %v", err)
	}
	if got := cs.listCalls.Load(); got != 0 {
		t.Fatalf("expected 0 ListPermissionOverrides calls during incremental delta sync, got %d", got)
	}

	rels := []string{"ops", "ops/run.sh", "ops/gone.sh", "ops-renamed", "ops-renamed/run-renamed.sh"}
	gotModes := make(map[string]uint32, len(rels))
	for _, rel := range rels {
		isDir := rel == "ops" || rel == "ops-renamed"
		gotModes[rel] = pfs.ResolvePermissions(rel, isDir, nil).Mode
	}
	if err := pfs.ReloadPermCache(ctx); err != nil {
		t.Fatal(err)
	}
	for _, rel := range rels {
		isDir := rel == "ops" || rel == "ops-renamed"
		want := pfs.ResolvePermissions(rel, isDir, nil).Mode
		if gotModes[rel] != want {
			t.Fatalf("ResolvePermissions(%q) mismatch: incremental=%04o reload=%04o", rel, gotModes[rel], want)
		}
	}
}

func TestSyncOnceRefreshesAndThrottlesDriveQuota(t *testing.T) {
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
	remote := mockremote.New("sync-quota", true)
	const giB = int64(1024 * 1024 * 1024)
	remote.SetQuota(&fs.Usage{
		Total: fs.NewUsageValue(500 * giB),
		Used:  fs.NewUsageValue(120 * giB),
		Free:  fs.NewUsageValue(380 * giB),
	})

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:        "sync-quota",
		Store:       store,
		Cache:       cache,
		Online:      false,
		WriteBack:   time.Hour,
		DeleteDelay: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{
			conn: &RemoteConnection{Upstream: remote},
		},
		PollInterval:  time.Hour,
		RetryInterval: time.Hour,
	})

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("first SyncOnce: %v", err)
	}
	got, ok := pfs.DriveQuota()
	want := pinfs.DriveQuota{Total: 500 * giB, Used: 120 * giB, Free: 380 * giB}
	if !ok || got != want {
		t.Fatalf("after 1st SyncOnce DriveQuota = %+v ok=%v; want %+v", got, ok, want)
	}

	// Change remote quota and confirm immediate 2nd SyncOnce stays throttled within quotaRefreshInterval.
	remote.SetQuota(&fs.Usage{
		Total: fs.NewUsageValue(500 * giB),
		Used:  fs.NewUsageValue(200 * giB),
		Free:  fs.NewUsageValue(300 * giB),
	})
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("second SyncOnce: %v", err)
	}
	got2, ok2 := pfs.DriveQuota()
	if !ok2 || got2 != want {
		t.Fatalf("expected throttled DriveQuota %+v after immediate 2nd SyncOnce, got %+v ok=%v", want, got2, ok2)
	}
}

type staticDeltaFetcher struct {
	pages []*api.DeltaResponse
	idx   int
}

func (f *staticDeltaFetcher) FetchPage(_ context.Context, _ string) (*api.DeltaResponse, error) {
	if f.idx >= len(f.pages) {
		return &api.DeltaResponse{}, nil
	}
	p := f.pages[f.idx]
	f.idx++
	return p, nil
}

func TestRunDeltaCycleDirRenameAndReuseInSamePage(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "drv#d1", Path: "Old", Name: "Old", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetDeltaToken(ctx, "https://graph.microsoft.com/v1.0/me/drive/root/delta?token=1"); err != nil {
		t.Fatal(err)
	}

	pfs, err := pinfs.New(ctx, pinfs.Config{Store: store, Cache: cache, Upstream: mockremote.New("od", true), Online: true})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	// Single delta page renames d1 from "Old" -> "New" AND creates new dir d2 at "Old".
	folderFacet := &api.FolderFacet{}
	fetcher := &staticDeltaFetcher{
		pages: []*api.DeltaResponse{{
			DeltaLink: "https://graph.microsoft.com/v1.0/me/drive/root/delta?token=2",
			Value: []api.Item{
				{
					ID:              "d1",
					Name:            "New",
					Folder:          folderFacet,
					ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"},
				},
				{
					ID:              "d2",
					Name:            "Old",
					Folder:          folderFacet,
					ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"},
				},
			},
		}},
	}
	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: mockremote.New("od", true),
			Delta:    fetcher,
		}},
	})
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}

	gotNew, err := store.GetByPath(ctx, "New")
	if err != nil || gotNew == nil || !gotNew.IsDir {
		t.Fatalf("expected dir at New, got %+v err=%v", gotNew, err)
	}
	gotOld, err := store.GetByPath(ctx, "Old")
	if err != nil || gotOld == nil || !gotOld.IsDir {
		t.Fatalf("expected dir at Old, got %+v err=%v", gotOld, err)
	}
	if gotNew.ItemID == gotOld.ItemID {
		t.Fatalf("expected distinct item IDs for New and Old, both %q", gotNew.ItemID)
	}
}

func TestFetchPageTimesOutAndReleasesWritebackHold(t *testing.T) {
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
	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od", Store: store, Cache: cache, Online: false, Bootstrapped: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	// Simulate a wedged HTTP/2 /delta request that never responds until canceled.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	deltaClient := &HTTPGraphDeltaClient{
		HTTPClient:   srv.Client(),
		GraphBaseURL: srv.URL,
		DriveID:      "drv-timeout",
		PageTimeout:  80 * time.Millisecond,
	}
	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: mockremote.New("od", true),
			Delta:    deltaClient,
		}},
	})

	start := time.Now()
	err = sy.SyncOnce(ctx)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("SyncOnce took too long to time out: %s", elapsed)
	}
	if pfs.IsOnline() {
		t.Fatalf("expected pinfs offline after /delta timeout")
	}
	if sy.IsSyncing() {
		t.Fatalf("expected IsSyncing()=false after /delta timeout")
	}
}

type upsertCountingStore struct {
	metadb.Store
	upserts int
}

func (s *upsertCountingStore) UpsertEntries(ctx context.Context, entries []metadb.Entry) error {
	s.upserts += len(entries)
	return s.Store.UpsertEntries(ctx, entries)
}

type scriptedDeltaFetcher struct {
	fn func(link string) (*api.DeltaResponse, error)
}

func (f *scriptedDeltaFetcher) FetchPage(_ context.Context, link string) (*api.DeltaResponse, error) {
	return f.fn(link)
}

func TestDeltaFullResyncSkipsUnchangedUpsertsAndCheckpointsNextLink(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })
	store := &upsertCountingStore{Store: rawStore}
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), rawStore, 0)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od", Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	folderFacet := &api.FolderFacet{}
	fileFacet := &api.FileFacet{Hashes: api.HashesType{QuickXorHash: ""}}
	page1 := &api.DeltaResponse{
		NextLink: "https://graph.local/delta?page=2",
		Value: []api.Item{
			{ID: "root-id", Name: "root", Folder: folderFacet, LastModifiedDateTime: api.Timestamp(now)},
			{ID: "f1", Name: "a.txt", Size: 10, LastModifiedDateTime: api.Timestamp(now), File: fileFacet, ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
		},
	}
	page2 := &api.DeltaResponse{
		DeltaLink: "https://graph.local/delta?token=final",
		Value: []api.Item{
			{ID: "f2", Name: "b.txt", Size: 20, LastModifiedDateTime: api.Timestamp(now), File: fileFacet, ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
		},
	}

	// 1. First full resync fails on page 2: page 1 item & nextLink checkpoint must be saved.
	failOnPage2 := true
	fetcher := &scriptedDeltaFetcher{
		fn: func(link string) (*api.DeltaResponse, error) {
			if link == "" {
				return page1, nil
			}
			if link == page1.NextLink {
				if failOnPage2 {
					return nil, errors.New("simulated disconnect")
				}
				return page2, nil
			}
			return nil, fmt.Errorf("unexpected link: %s", link)
		},
	}
	sy := New(Config{
		PinFS:     pfs,
		Connector: &staticConnector{conn: &RemoteConnection{Upstream: mockremote.New("od", true), Delta: fetcher}},
	})
	if err := sy.SyncOnce(ctx); err == nil {
		t.Fatal("expected error on simulated page 2 disconnect")
	}
	savedNext, err := rawStore.GetState(ctx, stateKeyDeltaNextLink)
	if err != nil || savedNext != page1.NextLink {
		t.Fatalf("expected delta_next_link=%q, got %q err=%v", page1.NextLink, savedNext, err)
	}

	// 2. Resume: must pick up at page 2, keep page 1 item (no premature prune), and clear delta_next_link.
	failOnPage2 = false
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("resume SyncOnce: %v", err)
	}
	if _, err := rawStore.GetByPath(ctx, "a.txt"); err != nil {
		t.Fatalf("expected page-1 item a.txt preserved across resumed resync: %v", err)
	}
	if _, err := rawStore.GetByPath(ctx, "b.txt"); err != nil {
		t.Fatalf("expected page-2 item b.txt present: %v", err)
	}
	if cleared, _ := rawStore.GetState(ctx, stateKeyDeltaNextLink); cleared != "" {
		t.Fatalf("expected delta_next_link cleared after completion, got %q", cleared)
	}
	if tok, _ := rawStore.GetDeltaToken(ctx); tok != page2.DeltaLink {
		t.Fatalf("expected delta_token=%q, got %q", page2.DeltaLink, tok)
	}

	// 3. Subsequent full resync with identical unchanged items must skip UpsertEntries for them.
	if err := rawStore.SetDeltaToken(ctx, ""); err != nil {
		t.Fatal(err)
	}
	store.upserts = 0
	fetcher.fn = func(link string) (*api.DeltaResponse, error) {
		return &api.DeltaResponse{
			DeltaLink: page2.DeltaLink,
			Value: []api.Item{
				{ID: "root-id", Name: "root", Folder: folderFacet, LastModifiedDateTime: api.Timestamp(now)},
				{ID: "f1", Name: "a.txt", Size: 10, LastModifiedDateTime: api.Timestamp(now), File: fileFacet, ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
				{ID: "f2", Name: "b.txt", Size: 20, LastModifiedDateTime: api.Timestamp(now), File: fileFacet, ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
			},
		}, nil
	}
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("unchanged full resync SyncOnce: %v", err)
	}
	// Only the root row (mountRelPath == "") may be upserted; a.txt and b.txt must be skipped.
	if store.upserts > 1 {
		t.Fatalf("expected unchanged files skipped during full resync (<=1 root upsert), got %d upserts", store.upserts)
	}
}

func TestHTTPGraphDeltaClientFetchPageQueryParams(t *testing.T) {
	ctx := context.Background()
	var gotPath, gotRawQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotRawQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"value":[]}`))
	}))
	t.Cleanup(srv.Close)

	client := &HTTPGraphDeltaClient{
		HTTPClient:   srv.Client(),
		GraphBaseURL: srv.URL,
		DriveID:      "drive-1",
	}

	if _, err := client.FetchPage(ctx, ""); err != nil {
		t.Fatalf("FetchPage empty link: %v", err)
	}
	if gotPath != "/v1.0/drives/drive-1/root/delta" {
		t.Fatalf("got path %q, want /v1.0/drives/drive-1/root/delta", gotPath)
	}
	wantQuery := "$top=1000&$select=id,name,size,eTag,file,folder,deleted,parentReference,fileSystemInfo,lastModifiedDateTime,remoteItem,package,root"
	if gotRawQuery != wantQuery {
		t.Fatalf("got raw query %q, want %q", gotRawQuery, wantQuery)
	}

	if _, err := client.FetchPage(ctx, srv.URL+"/custom?token=abc"); err != nil {
		t.Fatalf("FetchPage explicit link: %v", err)
	}
	if gotPath != "/custom" || gotRawQuery != "token=abc" {
		t.Fatalf("expected explicit link preserved verbatim, got path=%q query=%q", gotPath, gotRawQuery)
	}
}

func TestHTTPGraphDeltaClientRetriesTransient5xx(t *testing.T) {
	ctx := context.Background()
	statuses := []int{
		http.StatusGatewayTimeout,
		http.StatusBadGateway,
		http.StatusInternalServerError,
		http.StatusOK,
	}
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		idx := calls
		calls++
		if idx >= len(statuses) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		code := statuses[idx]
		if code != http.StatusOK {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(code)
			_, _ = fmt.Fprintf(w, `{"error":{"code":"Transient%d"}}`, code)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"value":[],"@odata.deltaLink":"https://graph.local/delta?token=ok"}`))
	}))
	t.Cleanup(srv.Close)

	client := &HTTPGraphDeltaClient{
		HTTPClient:   srv.Client(),
		GraphBaseURL: srv.URL,
		DriveID:      "drive-1",
	}

	resp, err := client.FetchPage(ctx, "")
	if err != nil {
		t.Fatalf("expected FetchPage to recover after transient 5xx, got: %v", err)
	}
	if calls != 4 {
		t.Fatalf("expected 4 requests (504, 502, 500, 200), got %d", calls)
	}
	if resp.DeltaLink != "https://graph.local/delta?token=ok" {
		t.Fatalf("unexpected delta link: %q", resp.DeltaLink)
	}

	// Exhausting all 5 attempts on HTTP 504 returns an explicit error.
	calls = 0
	srvFail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(http.StatusGatewayTimeout)
		_, _ = w.Write([]byte(`{"error":{"code":"UnknownError"}}`))
	}))
	t.Cleanup(srvFail.Close)
	clientFail := &HTTPGraphDeltaClient{
		HTTPClient:   srvFail.Client(),
		GraphBaseURL: srvFail.URL,
		DriveID:      "drive-1",
	}
	_, err = clientFail.FetchPage(ctx, "")
	if err == nil {
		t.Fatal("expected error after exhausting 504 retries")
	}
	if calls != 5 {
		t.Fatalf("expected 5 attempts on persistent 504, got %d", calls)
	}
	if !strings.Contains(err.Error(), "HTTP 504") || !strings.Contains(err.Error(), "after 5 attempts") {
		t.Fatalf("unexpected exhausted 504 error: %v", err)
	}
}

func TestDeltaResyncCheckpointsEveryPageAndTracksProgress(t *testing.T) {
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
	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od", Store: rawStore, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	folderFacet := &api.FolderFacet{}
	fileFacet := &api.FileFacet{}
	page1 := &api.DeltaResponse{
		NextLink: "https://graph.local/delta?page=2",
		Value: []api.Item{
			{ID: "root-id", Name: "root", Folder: folderFacet, LastModifiedDateTime: api.Timestamp(now)},
			{ID: "f1", Name: "a.txt", Size: 10, LastModifiedDateTime: api.Timestamp(now), File: fileFacet, ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
		},
	}
	page2 := &api.DeltaResponse{
		NextLink: "https://graph.local/delta?page=3",
		Value: []api.Item{
			{ID: "f2", Name: "b.txt", Size: 20, LastModifiedDateTime: api.Timestamp(now), File: fileFacet, ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
		},
	}
	page3 := &api.DeltaResponse{
		DeltaLink: "https://graph.local/delta?token=done",
		Value: []api.Item{
			{ID: "f3", Name: "c.txt", Size: 30, LastModifiedDateTime: api.Timestamp(now), File: fileFacet, ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
		},
	}

	var sy *Syncer
	var page2MidPages, page2MidItems int64
	var page2SavedNext string
	failPage3 := true
	fetcher := &scriptedDeltaFetcher{
		fn: func(link string) (*api.DeltaResponse, error) {
			switch link {
			case "":
				return page1, nil
			case page1.NextLink:
				return page2, nil
			case page2.NextLink:
				page2MidPages, page2MidItems = sy.SyncProgress()
				page2SavedNext, _ = rawStore.GetState(ctx, metadb.StateKeyDeltaNextLink)
				if failPage3 {
					return nil, errors.New("simulated page 3 failure")
				}
				return page3, nil
			default:
				return nil, fmt.Errorf("unexpected link: %s", link)
			}
		},
	}
	sy = New(Config{
		PinFS:     pfs,
		Connector: &staticConnector{conn: &RemoteConnection{Upstream: mockremote.New("od", true), Delta: fetcher}},
	})

	if err := sy.SyncOnce(ctx); err == nil {
		t.Fatal("expected error on simulated page 3 failure")
	}
	if page2SavedNext != page2.NextLink {
		t.Fatalf("expected page 2 nextLink checkpointed (%q), got %q", page2.NextLink, page2SavedNext)
	}
	if page2MidPages != 2 || page2MidItems != 3 {
		t.Fatalf("expected mid-cycle progress (pages=2, items=3), got (pages=%d, items=%d)", page2MidPages, page2MidItems)
	}
	if rawP, _ := rawStore.GetState(ctx, stateKeyDeltaSyncPages); rawP != "2" {
		t.Fatalf("expected persisted delta_sync_pages=2, got %q", rawP)
	}
	if rawI, _ := rawStore.GetState(ctx, stateKeyDeltaSyncItems); rawI != "3" {
		t.Fatalf("expected persisted delta_sync_items=3, got %q", rawI)
	}
	if p, it := sy.SyncProgress(); p != 0 || it != 0 {
		t.Fatalf("expected SyncProgress reset to (0,0) after failure, got (%d,%d)", p, it)
	}

	page2MidPages, page2MidItems = 0, 0
	failPage3 = false
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("resume SyncOnce: %v", err)
	}
	if page2MidPages != 2 || page2MidItems != 3 {
		t.Fatalf("expected resumed cycle to seed cumulative progress (pages=2, items=3), got (pages=%d, items=%d)", page2MidPages, page2MidItems)
	}
	if rawP, _ := rawStore.GetState(ctx, stateKeyDeltaSyncPages); rawP != "" {
		t.Fatalf("expected delta_sync_pages cleared after completion, got %q", rawP)
	}
	if rawI, _ := rawStore.GetState(ctx, stateKeyDeltaSyncItems); rawI != "" {
		t.Fatalf("expected delta_sync_items cleared after completion, got %q", rawI)
	}
	if p, it := sy.SyncProgress(); p != 0 || it != 0 {
		t.Fatalf("expected SyncProgress reset to (0,0) after completion, got (%d,%d)", p, it)
	}
}

type parallelPermRemote struct {
	*mockremote.Fs
	mu            sync.Mutex
	curConcurrent int
	maxConcurrent int
	openCalls     int
}

func (r *parallelPermRemote) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	obj, err := r.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &parallelPermObj{Object: obj, remote: r}, nil
}

type parallelPermObj struct {
	fs.Object
	remote *parallelPermRemote
}

func (o *parallelPermObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	o.remote.mu.Lock()
	o.remote.openCalls++
	o.remote.curConcurrent++
	if o.remote.curConcurrent > o.remote.maxConcurrent {
		o.remote.maxConcurrent = o.remote.curConcurrent
	}
	o.remote.mu.Unlock()
	defer func() {
		o.remote.mu.Lock()
		o.remote.curConcurrent--
		o.remote.mu.Unlock()
	}()
	time.Sleep(15 * time.Millisecond)
	return o.Object.Open(ctx, options...)
}

func TestDeltaReconcilesRemotePermFilesInParallel(t *testing.T) {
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
	pfs, err := pinfs.New(ctx, pinfs.Config{Name: "od", Store: rawStore, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	permPayload := []byte(`{"version":1,"self":{"mode":"0700","updated_ns":1}}`)
	baseRemote := mockremote.New("od", true)
	const dirCount = 16
	folderFacet := &api.FolderFacet{}
	fileFacet := &api.FileFacet{}
	items := []api.Item{
		{ID: "root-id", Name: "root", Folder: folderFacet, LastModifiedDateTime: api.Timestamp(now)},
	}
	for i := range dirCount {
		dirName := fmt.Sprintf("d%02d", i)
		dirID := fmt.Sprintf("dir-%02d", i)
		permID := fmt.Sprintf("perm-%02d", i)
		baseRemote.SeedFile(dirName+"/"+pinfs.PermMetaFileName, permPayload, now)
		items = append(items,
			api.Item{ID: dirID, Name: dirName, Folder: folderFacet, LastModifiedDateTime: api.Timestamp(now), ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
			api.Item{ID: permID, Name: pinfs.PermMetaFileName, Size: int64(len(permPayload)), LastModifiedDateTime: api.Timestamp(now), File: fileFacet, ParentReference: &api.ItemReference{ID: dirID, Path: "/drives/drv/root:/" + dirName}},
		)
	}
	// Duplicate entry for d00/.odmnt.perm in the same page must be deduplicated.
	items = append(items, api.Item{
		ID: "perm-00-dup", Name: pinfs.PermMetaFileName, Size: int64(len(permPayload)), LastModifiedDateTime: api.Timestamp(now), File: fileFacet,
		ParentReference: &api.ItemReference{ID: "dir-00", Path: "/drives/drv/root:/d00"},
	})

	wrappedRemote := &parallelPermRemote{Fs: baseRemote}
	fetcher := &scriptedDeltaFetcher{
		fn: func(link string) (*api.DeltaResponse, error) {
			return &api.DeltaResponse{
				DeltaLink: "https://graph.local/delta?token=done",
				Value:     items,
			}, nil
		},
	}
	sy := New(Config{
		PinFS:     pfs,
		Connector: &staticConnector{conn: &RemoteConnection{Upstream: wrappedRemote, Delta: fetcher}},
	})
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}

	wrappedRemote.mu.Lock()
	maxConc := wrappedRemote.maxConcurrent
	calls := wrappedRemote.openCalls
	wrappedRemote.mu.Unlock()
	if maxConc < 2 {
		t.Fatalf("expected parallel .odmnt.perm fetches (maxConcurrent >= 2), got %d", maxConc)
	}
	if calls != dirCount {
		t.Fatalf("expected deduplicated %d Open calls, got %d", dirCount, calls)
	}
	for i := range dirCount {
		dirName := fmt.Sprintf("d%02d", i)
		e, gErr := rawStore.GetByPath(ctx, dirName)
		if gErr != nil {
			t.Fatalf("GetByPath(%s): %v", dirName, gErr)
		}
		if e.PermMode&0o7777 != 0o700 {
			t.Fatalf("dir %s: expected PermMode bits 0700, got %o", dirName, e.PermMode)
		}
	}
}

type blockingOpenRemote struct {
	*mockremote.Fs
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (r *blockingOpenRemote) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	obj, err := r.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &blockingOpenObj{Object: obj, remote: r}, nil
}

type blockingOpenObj struct {
	fs.Object
	remote *blockingOpenRemote
}

func (o *blockingOpenObj) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if o.Remote() == "Pinned/slow.bin" {
		o.remote.once.Do(func() { close(o.remote.entered) })
		select {
		case <-o.remote.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return o.Object.Open(ctx, options...)
}

func TestSyncOnceReleasesWritebackHoldBeforePinHydration(t *testing.T) {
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
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:      "od-hold",
		Store:     rawStore,
		Cache:     cache,
		Online:    false,
		WriteBack: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	// Pin a remote file that will block during HydratePinned.
	now := time.Now().UTC().Truncate(time.Second)
	if err := rawStore.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "dir-pin", Path: "Pinned", Name: "Pinned", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-slow", ParentID: "dir-pin", Path: "Pinned/slow.bin", Name: "slow.bin", Size: 4, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// Queue a local offline file write that must upload while HydratePinned is still blocked.
	fh, entry, _, err := pfs.CreateAndOpenLocalFD(ctx, "local.txt", 0o2, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("offline-data")); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	_ = fh.Close()
	pfs.OnWriterClosed(ctx, entry.ItemID, int64(len("offline-data")), now)

	baseRemote := mockremote.New("od-hold", true)
	baseRemote.SeedFile("Pinned/slow.bin", []byte("slow"), now)
	wrappedRemote := &blockingOpenRemote{
		Fs:      baseRemote,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	releaseRemote := func() {
		releaseOnce.Do(func() { close(wrappedRemote.release) })
	}
	t.Cleanup(releaseRemote)

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: wrappedRemote,
			Delta: &scriptedDeltaFetcher{
				fn: func(_ string) (*api.DeltaResponse, error) {
					return &api.DeltaResponse{
						DeltaLink: "https://graph.local/delta?token=ok",
						Value: []api.Item{
							{ID: "root-id", Name: "root", Folder: &api.FolderFacet{}, LastModifiedDateTime: api.Timestamp(now)},
							{ID: "dir-pin", Name: "Pinned", Folder: &api.FolderFacet{}, LastModifiedDateTime: api.Timestamp(now), ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
							{ID: "f-slow", Name: "slow.bin", Size: 4, File: &api.FileFacet{}, LastModifiedDateTime: api.Timestamp(now), ParentReference: &api.ItemReference{ID: "dir-pin", Path: "/drives/drv/root:/Pinned"}},
						},
					}, nil
				},
			},
		}},
	})

	syncDone := make(chan error, 1)
	go func() {
		syncDone <- sy.SyncOnce(ctx)
	}()

	select {
	case <-wrappedRemote.entered:
	case <-time.After(2 * time.Second):
		releaseRemote()
		t.Fatal("timed out waiting for HydratePinned to open Pinned/slow.bin")
	}

	if sy.IsSyncing() {
		t.Fatal("expected IsSyncing()=false during HydratePinned")
	}
	if pages, items := sy.SyncProgress(); pages != 0 || items != 0 {
		t.Fatalf("expected SyncProgress()=(0, 0) during HydratePinned, got (%d, %d)", pages, items)
	}
	if sy.LastSyncTime().IsZero() {
		t.Fatal("expected LastSyncTime() to be set before HydratePinned")
	}

	// While HydratePinned is STILL blocked, local.txt must upload.
	deadline := time.Now().Add(2 * time.Second)
	uploaded := false
	for time.Now().Before(deadline) {
		if _, oErr := baseRemote.NewObject(ctx, "local.txt"); oErr == nil {
			uploaded = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	releaseRemote()

	if err := <-syncDone; err != nil {
		t.Fatalf("SyncOnce returned error: %v", err)
	}
	if !uploaded {
		t.Fatal("expected local.txt to upload BEFORE HydratePinned completed (writeback hold was held across pin hydration)")
	}
}

func TestSyncOnceHydratesRemoteOdignoreBeforePinHydration(t *testing.T) {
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
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:   "od-ign",
		Store:  rawStore,
		Cache:  cache,
		Online: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	if err := rawStore.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od-ign", true)
	remote.SeedFile(".odignore", []byte("__pycache__/\n*.pyc\n"), now)
	remote.SeedFile("Pinned/__pycache__/a.pyc", []byte("pyc"), now)
	remote.SeedFile("Pinned/keep.py", []byte("print(1)"), now)

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &scriptedDeltaFetcher{
				fn: func(_ string) (*api.DeltaResponse, error) {
					return &api.DeltaResponse{
						DeltaLink: "https://graph.local/delta?token=ok",
						Value: []api.Item{
							{ID: "root-id", Name: "root", Folder: &api.FolderFacet{}, LastModifiedDateTime: api.Timestamp(now)},
							{ID: "f-ign", Name: ".odignore", Size: int64(len("__pycache__/\n*.pyc\n")), File: &api.FileFacet{}, LastModifiedDateTime: api.Timestamp(now), ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
							{ID: "dir-pin", Name: "Pinned", Folder: &api.FolderFacet{}, LastModifiedDateTime: api.Timestamp(now), ParentReference: &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"}},
							{ID: "dir-pyc", Name: "__pycache__", Folder: &api.FolderFacet{}, LastModifiedDateTime: api.Timestamp(now), ParentReference: &api.ItemReference{ID: "dir-pin", Path: "/drives/drv/root:/Pinned"}},
							{ID: "f-pyc", Name: "a.pyc", Size: 3, File: &api.FileFacet{}, LastModifiedDateTime: api.Timestamp(now), ParentReference: &api.ItemReference{ID: "dir-pyc", Path: "/drives/drv/root:/Pinned/__pycache__"}},
							{ID: "f-keep", Name: "keep.py", Size: 8, File: &api.FileFacet{}, LastModifiedDateTime: api.Timestamp(now), ParentReference: &api.ItemReference{ID: "dir-pin", Path: "/drives/drv/root:/Pinned"}},
						},
					}, nil
				},
			},
		}},
	})

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	pycEntry, err := rawStore.GetByPath(ctx, "Pinned/__pycache__/a.pyc")
	if err != nil {
		t.Fatalf("expected Pinned/__pycache__/a.pyc in metadb: %v", err)
	}
	keepEntry, err := rawStore.GetByPath(ctx, "Pinned/keep.py")
	if err != nil {
		t.Fatalf("expected Pinned/keep.py in metadb: %v", err)
	}
	if cache.HasValidBlob(ctx, pycEntry.ItemID, "") {
		t.Fatal("expected Pinned/__pycache__/a.pyc skipped by remote .odignore during HydratePinned")
	}
	if !cache.HasValidBlob(ctx, keepEntry.ItemID, "") {
		t.Fatal("expected Pinned/keep.py hydrated during HydratePinned")
	}
}

func TestDeltaSkipsTombstonedRemoteItemNoFalseConflict(t *testing.T) {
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

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:   "od-tomb-delta",
		Store:  store,
		Cache:  cache,
		Online: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pfs.Shutdown)

	now := time.Now().UTC().Truncate(time.Second)
	oldContent := []byte(`{"n": 0}` + "\n")
	newContent := []byte(`{"n": 1}` + "\n")
	oldHash, _, _ := blobcache.ComputeQuickXorHash(bytes.NewReader(oldContent))
	newHash, _, _ := blobcache.ComputeQuickXorHash(bytes.NewReader(newContent))

	// Seed root + existing synced remote file catalog.json (id-old).
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "root-id", ParentID: "-", Path: "", RemotePath: "", Name: "", IsDir: true, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "id-old", ParentID: "root-id", Path: "catalog.json", RemotePath: "catalog.json", Name: "catalog.json", IsDir: false, Size: int64(len(oldContent)), ModTime: now, QuickXorHash: oldHash, RemoteHash: oldHash, RemoteSize: int64(len(oldContent)), SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}

	// Create pending replacement temp file catalog.json.tmp (SyncDirtyNew).
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "pending:tmp-1", ParentID: "root-id", Path: "catalog.json.tmp", RemotePath: "catalog.json.tmp", Name: "catalog.json.tmp", IsDir: false, Size: int64(len(newContent)), ModTime: now, QuickXorHash: newHash, SyncState: metadb.SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}

	// Atomically replace catalog.json with catalog.json.tmp -> tombstones id-old.
	moved, displaced, tombCreated, err := store.RenameEntryAtomic(ctx, "pending:tmp-1", "root-id", "catalog.json", false)
	if err != nil {
		t.Fatalf("RenameEntryAtomic: %v", err)
	}
	if !tombCreated || displaced == nil || displaced.ItemID != "id-old" {
		t.Fatalf("expected displaced id-old with tombstone, got displaced=%v tombCreated=%v", displaced, tombCreated)
	}
	if moved == nil || moved.Path != "catalog.json" || moved.ItemID != "pending:tmp-1" {
		t.Fatalf("unexpected moved entry: %+v", moved)
	}
	if tomb, err := store.HasPendingTombstoneForID(ctx, "id-old"); err != nil || !tomb {
		t.Fatalf("expected pending tombstone for id-old, got tomb=%v err=%v", tomb, err)
	}

	// Seed an existing delta_token so SyncOnce runs an incremental /delta poll (not a full resync).
	if err := store.SetDeltaToken(ctx, "https://graph.local/delta?token=before-replace"); err != nil {
		t.Fatal(err)
	}

	// Simulate /delta still returning the displaced remote id-old before its tombstone flushes.
	remote := mockremote.New("od-tomb-delta", true)
	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &scriptedDeltaFetcher{
				fn: func(_ string) (*api.DeltaResponse, error) {
					return &api.DeltaResponse{
						DeltaLink: "https://graph.local/delta?token=after-replace",
						Value: []api.Item{
							{ID: "root-id", Name: "root", Folder: &api.FolderFacet{}, LastModifiedDateTime: api.Timestamp(now)},
							{
								ID:                   "id-old",
								Name:                 "catalog.json",
								Size:                 int64(len(oldContent)),
								File:                 &api.FileFacet{Hashes: api.HashesType{QuickXorHash: oldHash}},
								LastModifiedDateTime: api.Timestamp(now),
								ParentReference:      &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"},
							},
						},
					}, nil
				},
			},
		}},
	})

	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}

	// catalog.json must still point to the replacement pending:tmp-1 with zero conflicts.
	cur, err := store.GetByPath(ctx, "catalog.json")
	if err != nil {
		t.Fatalf("catalog.json missing after delta: %v", err)
	}
	if cur.ItemID != "pending:tmp-1" {
		t.Fatalf("expected catalog.json to remain pending:tmp-1, got %s", cur.ItemID)
	}
	conflicts, err := store.ListConflicts(ctx)
	if err != nil {
		t.Fatalf("ListConflicts: %v", err)
	}
	if len(conflicts) != 0 {
		t.Fatalf("expected 0 conflicts, got %+v", conflicts)
	}
	children, err := store.ListChildren(ctx, "")
	if err != nil {
		t.Fatalf("ListChildren: %v", err)
	}
	for _, ch := range children {
		if strings.Contains(ch.Name, ".conflict-") {
			t.Fatalf("unexpected conflict file in metadb: %s", ch.Name)
		}
	}
}

func TestDeltaSkipsRecentSelfUploadHashNoSelfConflict(t *testing.T) {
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

	remote := mockremote.New("od-self-echo", true)
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "od-self-echo",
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

	now := time.Now().UTC().Truncate(time.Second)
	v1 := []byte(`{"count": 1}` + "\n")
	v2 := []byte(`{"count": 2, "extra": "newer"}` + "\n")
	v1Hash, _, _ := blobcache.ComputeQuickXorHash(bytes.NewReader(v1))

	// Create and upload v1 so v1's hash is recorded as a recent self-upload.
	fh1, created, _, err := pfs.CreateAndOpenLocalFD(ctx, "scan_ignore.json", 0o2|0o100|0o1000, now) // O_RDWR|O_CREATE|O_TRUNC
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh1.Write(v1); err != nil {
		_ = fh1.Close()
		t.Fatal(err)
	}
	_ = fh1.Close()
	pfs.OnWriterClosed(ctx, created.ItemID, int64(len(v1)), now)
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations v1: %v", err)
	}

	// Overwrite locally with v2 (now dirty locally) while simulating a delayed /delta echo of v1.
	entryAfterV1, err := store.GetByPath(ctx, "scan_ignore.json")
	if err != nil {
		t.Fatal(err)
	}
	fh2, _, err := pfs.OpenLocalFD(ctx, entryAfterV1.ItemID, 0o2|0o1000) // O_RDWR|O_TRUNC
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh2.Write(v2); err != nil {
		_ = fh2.Close()
		t.Fatal(err)
	}
	_ = fh2.Close()
	// Intentionally set a different RemoteHash (simulating an older base revision) so only
	// IsRecentSelfUploadHash protects against the self-conflict echo.
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{
			ItemID:     entryAfterV1.ItemID,
			ParentID:   entryAfterV1.ParentID,
			Path:       entryAfterV1.Path,
			RemotePath: entryAfterV1.RemotePath,
			Name:       entryAfterV1.Name,
			Size:       int64(len(v2)),
			ModTime:    now.Add(time.Second),
			SyncState:  metadb.SyncDirtyContent,
			RemoteHash: "0000000000000000000000000000000000000001",
			RemoteSize: 5,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetDeltaToken(ctx, "https://graph.local/delta?token=before-echo"); err != nil {
		t.Fatal(err)
	}

	sy := New(Config{
		PinFS: pfs,
		Connector: &staticConnector{conn: &RemoteConnection{
			Upstream: remote,
			Delta: &scriptedDeltaFetcher{
				fn: func(_ string) (*api.DeltaResponse, error) {
					return &api.DeltaResponse{
						DeltaLink: "https://graph.local/delta?token=after-echo",
						Value: []api.Item{
							{ID: "root-id", Name: "root", Folder: &api.FolderFacet{}, LastModifiedDateTime: api.Timestamp(now)},
							{
								ID:                   entryAfterV1.ItemID,
								Name:                 "scan_ignore.json",
								Size:                 int64(len(v1)),
								File:                 &api.FileFacet{Hashes: api.HashesType{QuickXorHash: v1Hash}},
								LastModifiedDateTime: api.Timestamp(now),
								ParentReference:      &api.ItemReference{ID: "root-id", Path: "/drives/drv/root:"},
							},
						},
					}, nil
				},
			},
		}},
	})
	if err := sy.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}

	conflicts, err := store.ListConflicts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(conflicts) != 0 {
		t.Fatalf("expected 0 self-conflicts, got %+v", conflicts)
	}
	// Verify local dirty v2 was preserved and intact.
	rf, err := cache.OpenRead(ctx, entryAfterV1.ItemID, "")
	if err != nil {
		t.Fatal(err)
	}
	gotLocal, _ := io.ReadAll(rf)
	_ = rf.Close()
	if !bytes.Equal(gotLocal, v2) {
		t.Fatalf("expected local v2 preserved, got %q", gotLocal)
	}
}
