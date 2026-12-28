package blobcache

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/onedrive/quickxorhash"

	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/profiler"
	"github.com/SlugZero/odmount/pkg/ipc"
)

func mustQuickXorHex(data []byte) string {
	h := quickxorhash.New()
	_, _ = h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

func TestBlobPathShardingAndHashNormalization(t *testing.T) {
	layout := NewLayout("/var/cache/odmnt")

	if _, err := layout.BlobPath(""); err == nil {
		t.Fatal("expected error for empty itemID")
	}

	p1, err := layout.BlobPath("01ABCDEF123456!789")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	p2, err := layout.BlobPath("01ABCDEF123456!789")
	if err != nil || p1 != p2 {
		t.Fatalf("expected deterministic path, got %q vs %q (err=%v)", p1, p2, err)
	}
	if !strings.HasPrefix(p1, "/var/cache/odmnt/blobs/") || !strings.HasSuffix(p1, ".blob") || strings.Contains(p1, "01ABCDEF") {
		t.Fatalf("unexpected opaque blob path format: %q", p1)
	}

	// Verify base64 (Graph API) and 40-char hex (Rclone) normalize identically
	sample := []byte("hello ODmount QuickXorHash")
	h := quickxorhash.New()
	_, _ = h.Write(sample)
	rawBytes := h.Sum(nil)
	hexStr := hex.EncodeToString(rawBytes)
	b64Str := base64.StdEncoding.EncodeToString(rawBytes)

	n1, err := NormalizeQuickXorHash(strings.ToUpper(hexStr))
	if err != nil || n1 != hexStr {
		t.Fatalf("hex normalize failed: %q err=%v", n1, err)
	}
	n2, err := NormalizeQuickXorHash(b64Str)
	if err != nil || n2 != hexStr {
		t.Fatalf("base64 normalize failed: got %q want %q err=%v", n2, hexStr, err)
	}
}

func TestAtomicPutVerificationAndCrashTmpCleanup(t *testing.T) {
	ctx := context.Background()
	tmpRoot := t.TempDir()
	cacheDir := filepath.Join(tmpRoot, "cache")
	store, err := metadb.OpenSQLite(filepath.Join(tmpRoot, "meta.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer store.Close()

	// Pre-plant a leftover crash file in tmp/
	orphan := filepath.Join(cacheDir, "tmp", "ingest-orphan.part")
	if err := os.MkdirAll(filepath.Dir(orphan), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(orphan, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(cacheDir, store, 0)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected crash orphan in tmp/ to be cleaned on startup, err=%v", err)
	}

	payload := []byte("verified OneDrive file")
	validHash := mustQuickXorHex(payload)

	// Bad hash must reject atomically without creating blob file or DB record
	_, err = mgr.PutStream(ctx, "item-1", bytes.NewReader(payload), int64(len(payload)), strings.Repeat("0", 40))
	if !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("expected ErrHashMismatch, got %v", err)
	}
	blobPath, _ := mgr.Layout().BlobPath("item-1")
	if _, err := os.Stat(blobPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupt upload must never enter blobs/, stat err=%v", err)
	}

	// Bad size must reject atomically
	_, err = mgr.PutStream(ctx, "item-1", bytes.NewReader(payload), int64(len(payload)+5), validHash)
	if !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("expected ErrSizeMismatch, got %v", err)
	}

	// Valid upload commits atomically and can be read back
	rec, err := mgr.PutStream(ctx, "item-1", bytes.NewReader(payload), int64(len(payload)), validHash)
	if err != nil {
		t.Fatalf("valid PutStream failed: %v", err)
	}
	if rec.DiskSize != int64(len(payload)) || rec.QuickXorHash != validHash {
		t.Fatalf("unexpected BlobRecord: %+v", rec)
	}

	fh, err := mgr.OpenRead(ctx, "item-1", validHash)
	if err != nil {
		t.Fatalf("OpenRead: %v", err)
	}
	gotBytes, err := io.ReadAll(fh)
	_ = fh.Close()
	if err != nil || !bytes.Equal(gotBytes, payload) {
		t.Fatalf("read mismatch: got %q err=%v", gotBytes, err)
	}

	// Asking for a newer remote hash must report ErrNotCached (stale detection)
	if _, err := mgr.OpenRead(ctx, "item-1", strings.Repeat("a", 40)); !errors.Is(err, ErrNotCached) {
		t.Fatalf("expected ErrNotCached when remote hash changed, got %v", err)
	}
}

func TestPinImmuneLRUEvictionOpenHandleProtectionAndDump(t *testing.T) {
	ctx := context.Background()
	tmpRoot := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmpRoot, "meta.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	dataPinned := bytes.Repeat([]byte("P"), 400)
	dataOld := bytes.Repeat([]byte("O"), 400)
	dataOpen := bytes.Repeat([]byte("R"), 400)
	dataNew := bytes.Repeat([]byte("N"), 400)
	dataCloudOnly := []byte("cloud-only content downloaded during full dump")

	entries := []metadb.Entry{
		{ItemID: "dir-pin", Path: "Important", IsDir: true, ModTime: now},
		{ItemID: "id-pinned", Path: "Important/contract.pdf", Size: int64(len(dataPinned)), ModTime: now, QuickXorHash: mustQuickXorHex(dataPinned)},
		{ItemID: "id-old", Path: "Cache/old.bin", Size: int64(len(dataOld)), ModTime: now, QuickXorHash: mustQuickXorHex(dataOld)},
		{ItemID: "id-open", Path: "Cache/open.bin", Size: int64(len(dataOpen)), ModTime: now, QuickXorHash: mustQuickXorHex(dataOpen)},
		{ItemID: "id-new", Path: "Cache/new.bin", Size: int64(len(dataNew)), ModTime: now, QuickXorHash: mustQuickXorHex(dataNew)},
		{ItemID: "id-cloud", Path: "Archive/remote.txt", Size: int64(len(dataCloudOnly)), ModTime: now, QuickXorHash: mustQuickXorHex(dataCloudOnly)},
	}
	if err := store.UpsertEntries(ctx, entries); err != nil {
		t.Fatalf("UpsertEntries: %v", err)
	}
	if err := store.SetPin(ctx, "Important", true); err != nil {
		t.Fatalf("SetPin: %v", err)
	}

	// Unpinned quota = 600 bytes (pinned 400 B goes strictly on top; at most one 400 B unpinned blob fits)
	mgr, err := NewManager(filepath.Join(tmpRoot, "cache"), store, 600)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// 1. Background Pin Hydrator populates Important/contract.pdf automatically
	hydrated, err := mgr.HydratePinned(ctx, func(_ context.Context, e metadb.Entry) (io.ReadCloser, error) {
		if e.ItemID == "id-pinned" {
			return io.NopCloser(bytes.NewReader(dataPinned)), nil
		}
		return nil, errors.New("unexpected fetch")
	})
	if err != nil || hydrated != 1 {
		t.Fatalf("HydratePinned: count=%d err=%v", hydrated, err)
	}

	// Re-running HydratePinned when up-to-date must do 0 downloads
	hydrated, err = mgr.HydratePinned(ctx, func(_ context.Context, _ metadb.Entry) (io.ReadCloser, error) {
		t.Fatal("should not re-download already hydrated pinned file")
		return nil, nil
	})
	if err != nil || hydrated != 0 {
		t.Fatalf("expected 0 re-hydrations, got %d err=%v", hydrated, err)
	}

	// Manual EvictPath on pinned folder MUST fail with ErrPinned
	if _, err := mgr.EvictPath(ctx, "Important"); !errors.Is(err, ErrPinned) {
		t.Fatalf("expected ErrPinned when evicting pinned folder, got %v", err)
	}

	// 2. Insert id-open first and hold an active ReadHandle on it BEFORE crossing the 1000-byte quota!
	if _, err := mgr.PutStream(ctx, "id-open", bytes.NewReader(dataOpen), 400, mustQuickXorHex(dataOpen)); err != nil {
		t.Fatal(err)
	}
	openHandle, err := mgr.OpenRead(ctx, "id-open", "")
	if err != nil {
		t.Fatal(err)
	}
	// Backdate id-pinned (oldest) and id-open (second oldest)
	_ = store.TouchBlob(ctx, "id-pinned", now.Add(-2*time.Hour))
	_ = store.TouchBlob(ctx, "id-open", now.Add(-90*time.Minute))

	// Insert id-old (unpinned = 800 > 600): id-open is open, id-old is excludeItemID -> both remain!
	if _, err := mgr.PutStream(ctx, "id-old", bytes.NewReader(dataOld), 400, mustQuickXorHex(dataOld)); err != nil {
		t.Fatal(err)
	}
	_ = store.TouchBlob(ctx, "id-old", now.Add(-60*time.Minute))

	// 3. Put id-new -> unpinned reaches 1200 > 600 quota -> EnforceQuota frees id-old (400 B), leaving
	// id-pinned (on top of cap), id-open (open), and id-new (just ingested).
	if _, err := mgr.PutStream(ctx, "id-new", bytes.NewReader(dataNew), 400, mustQuickXorHex(dataNew)); err != nil {
		t.Fatal(err)
	}

	if !mgr.HasValidBlob(ctx, "id-pinned", "") {
		t.Fatal("Pin Immunity Invariant broken: id-pinned was evicted!")
	}
	if mgr.HasValidBlob(ctx, "id-old", "") {
		t.Fatal("expected oldest closed unpinned blob id-old to be evicted")
	}
	_ = openHandle.Close()
	if !mgr.HasValidBlob(ctx, "id-open", "") {
		t.Fatal("open handle protection broken: id-open was evicted while open!")
	}

	// Now that id-open is closed, enforcing quota (unpinned 800 -> <= 600) evicts id-open while keeping id-pinned & id-new.
	freed, err := mgr.EnforceQuota(ctx)
	if err != nil || freed != 400 {
		t.Fatalf("EnforceQuota after close: freed=%d err=%v", freed, err)
	}
	if !mgr.HasValidBlob(ctx, "id-pinned", "") || !mgr.HasValidBlob(ctx, "id-new", "") || mgr.HasValidBlob(ctx, "id-open", "") {
		t.Fatal("unexpected post-eviction blob state")
	}

	// 4. Test Offline-Only Dump vs Online Full Dump
	offlineDumpDir := filepath.Join(tmpRoot, "dump-offline")
	dStats, err := mgr.Dump(ctx, "/", offlineDumpDir, true, nil)
	if err != nil {
		t.Fatalf("offline Dump: %v", err)
	}
	if dStats.FilesFromCache != 2 || dStats.FilesFromRemote != 0 || dStats.FilesSkipped != 3 {
		t.Fatalf("unexpected offline DumpStats: %+v", dStats)
	}
	exportedPinned, err := os.ReadFile(filepath.Join(offlineDumpDir, "Important", "contract.pdf"))
	if err != nil || !bytes.Equal(exportedPinned, dataPinned) {
		t.Fatalf("offline dump of pinned file mismatch: err=%v", err)
	}

	onlineDumpDir := filepath.Join(tmpRoot, "dump-online")
	dStats, err = mgr.Dump(ctx, "Archive", onlineDumpDir, false, func(_ context.Context, e metadb.Entry) (io.ReadCloser, error) {
		if e.ItemID == "id-cloud" {
			return io.NopCloser(bytes.NewReader(dataCloudOnly)), nil
		}
		return nil, errors.New("unexpected remote fetch")
	})
	if err != nil {
		t.Fatalf("online Dump: %v", err)
	}
	if dStats.FilesFromRemote != 1 || dStats.FilesFromCache != 0 {
		t.Fatalf("unexpected online DumpStats: %+v", dStats)
	}
	exportedCloud, err := os.ReadFile(filepath.Join(onlineDumpDir, "remote.txt"))
	if err != nil || !bytes.Equal(exportedCloud, dataCloudOnly) {
		t.Fatalf("online dump content mismatch: err=%v", err)
	}
}

func TestDirtyImmunityDirectOSFileWriteAndRebindStability(t *testing.T) {
	ctx := context.Background()
	tmpRoot := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmpRoot, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	mgr, err := NewManager(filepath.Join(tmpRoot, "cache"), store, 500)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	const pendingID = "pending:local-create-1"
	if err := store.UpsertEntries(ctx, []metadb.Entry{{
		ItemID:    pendingID,
		Path:      "Drafts/report.txt",
		Size:      0,
		ModTime:   now,
		SyncState: metadb.SyncDirtyNew,
	}}); err != nil {
		t.Fatal(err)
	}

	blobPath, _, err := mgr.EnsureWritableBlob(ctx, pendingID, true)
	if err != nil {
		t.Fatalf("EnsureWritableBlob: %v", err)
	}
	wh, err := mgr.OpenOSFile(ctx, pendingID, "", os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenOSFile O_RDWR: %v", err)
	}
	if !mgr.HasOpenWriters(ctx, pendingID) {
		t.Fatal("expected HasOpenWriters=true while writable handle is open")
	}
	payload := bytes.Repeat([]byte("D"), 600) // exceeds 500B quota!
	if _, err := wh.WriteAt(payload, 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	// Rebind provisional ID to real OneDrive ID WHILE the OS handle is still open!
	if err := store.RebindItemID(ctx, pendingID, metadb.Entry{
		ItemID:    "drive#report-99",
		Path:      "Drafts/report.txt",
		Size:      int64(len(payload)),
		ModTime:   now,
		SyncState: metadb.SyncDirtyContent,
	}); err != nil {
		t.Fatalf("RebindItemID: %v", err)
	}
	if !mgr.HasOpenWriters(ctx, "drive#report-99") {
		t.Fatal("expected open writer refcount preserved across RebindItemID via stable blobKey")
	}
	if err := wh.Close(); err != nil {
		t.Fatalf("Close writable handle: %v", err)
	}
	if mgr.HasOpenWriters(ctx, "drive#report-99") {
		t.Fatal("expected HasOpenWriters=false after Close")
	}

	// RefreshBlobHash computes QuickXorHash from the directly written OS file.
	rec, err := mgr.RefreshBlobHash(ctx, "drive#report-99")
	if err != nil || rec.DiskSize != 600 || rec.QuickXorHash != mustQuickXorHex(payload) {
		t.Fatalf("RefreshBlobHash mismatch: %+v err=%v", rec, err)
	}

	// Dirty Immunity: neither EnforceQuota (600 > 500) nor EvictPath may evict an unsynced dirty file!
	freed, err := mgr.EnforceQuota(ctx)
	if err != nil || freed != 0 {
		t.Fatalf("expected dirty file immune from EnforceQuota, freed=%d err=%v", freed, err)
	}
	if _, err := mgr.EvictPath(ctx, "Drafts"); !errors.Is(err, ErrDirty) {
		t.Fatalf("expected ErrDirty from EvictPath on unsynced file, got %v", err)
	}
	if _, stErr := os.Stat(blobPath); stErr != nil {
		t.Fatalf("expected physical blob path unchanged after RebindItemID: %v", stErr)
	}
}

func TestBlobWriteEpochSkipsRedundantRehashAndDetectsConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	store, err := metadb.OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	mgr, err := NewManager(filepath.Join(t.TempDir(), "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	initial := []byte("initial verified payload")
	putRec, err := mgr.PutStream(ctx, "item-epoch-1", bytes.NewReader(initial), int64(len(initial)), "")
	if err != nil {
		t.Fatalf("PutStream: %v", err)
	}

	// EnsureFreshBlobHash reuses the verified PutStream hash & epoch without re-hashing.
	rec1, ep1, err := mgr.EnsureFreshBlobHash(ctx, "item-epoch-1")
	if err != nil || rec1.QuickXorHash != putRec.QuickXorHash {
		t.Fatalf("EnsureFreshBlobHash mismatch: %+v err=%v", rec1, err)
	}
	if mgr.WasModifiedSince(rec1.BlobKey, ep1) {
		t.Fatal("expected WasModifiedSince=false when no writer touched the blob")
	}

	// Read-only open/close MUST NOT advance writeEpoch!
	rh, err := mgr.OpenOSFile(ctx, "item-epoch-1", "", os.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	_ = rh.Close()
	if mgr.WasModifiedSince(rec1.BlobKey, ep1) {
		t.Fatal("expected WasModifiedSince=false after read-only open/close")
	}

	// Writable open immediately marks the blob modified relative to ep1, and EnsureFreshBlobHash
	// after close computes the updated QuickXorHash and establishes a new clean epoch ep2.
	wh, err := mgr.OpenOSFile(ctx, "item-epoch-1", "", os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	if !mgr.WasModifiedSince(rec1.BlobKey, ep1) {
		t.Fatal("expected WasModifiedSince=true while writable FD is open")
	}
	updated := []byte("updated payload written via OS FD during upload")
	if _, err := wh.WriteAt(updated, 0); err != nil {
		_ = wh.Close()
		t.Fatal(err)
	}
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}
	if !mgr.WasModifiedSince(rec1.BlobKey, ep1) {
		t.Fatal("expected WasModifiedSince=true after writable FD closed")
	}

	rec2, ep2, err := mgr.EnsureFreshBlobHash(ctx, "item-epoch-1")
	if err != nil || rec2.QuickXorHash != mustQuickXorHex(updated) {
		t.Fatalf("EnsureFreshBlobHash after write mismatch: %+v err=%v", rec2, err)
	}
	if ep2 <= ep1 || mgr.WasModifiedSince(rec2.BlobKey, ep2) {
		t.Fatalf("expected clean new epoch ep2 > ep1 (%d vs %d)", ep2, ep1)
	}
}

func TestUnpinnedOnlyQuotaPinnedOnTopAndDirtyCountsTowardCap(t *testing.T) {
	ctx := context.Background()
	store, err := metadb.OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "huge-pin", Path: "Pinned/big.bin", Name: "big.bin", Size: 1000, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "clean-1", Path: "Cloud/c1.bin", Name: "c1.bin", Size: 300, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "clean-2", Path: "Cloud/c2.bin", Name: "c2.bin", Size: 300, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "dirty-1", Path: "Cloud/d1.bin", Name: "d1.bin", Size: 400, ModTime: now, SyncState: metadb.SyncDirtyContent},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}

	// Unpinned cap = 600 B; huge-pin (1000 B) sits completely on top.
	mgr, err := NewManager(filepath.Join(t.TempDir(), "cache"), store, 600)
	if err != nil {
		t.Fatal(err)
	}
	put := func(id string, sz int, age time.Duration) {
		t.Helper()
		data := bytes.Repeat([]byte{byte(len(id))}, sz)
		if _, err := mgr.PutStream(ctx, id, bytes.NewReader(data), int64(sz), mustQuickXorHex(data)); err != nil {
			t.Fatalf("PutStream(%s): %v", id, err)
		}
		_ = store.TouchBlob(ctx, id, now.Add(-age))
	}

	put("huge-pin", 1000, 3*time.Hour)
	put("clean-1", 300, 2*time.Hour)
	put("clean-2", 300, 1*time.Hour)

	// Even though total = 1600 > 600, unpinned = 600 <= 600 -> nothing may be evicted!
	freed, err := mgr.EnforceQuota(ctx)
	if err != nil || freed != 0 {
		t.Fatalf("expected 0 freed when pinned exceeds cap but unpinned fits, freed=%d err=%v", freed, err)
	}
	if !mgr.HasValidBlob(ctx, "clean-1", "") || !mgr.HasValidBlob(ctx, "clean-2", "") {
		t.Fatal("pinned bytes must not evict unpinned blobs within the unpinned cap")
	}

	// Adding an unpinned dirty blob (400 B) pushes unpinned to 1000 > 600 -> clean-1 & clean-2 are evicted,
	// while dirty-1 and huge-pin remain untouched.
	put("dirty-1", 400, 10*time.Minute)
	if mgr.HasValidBlob(ctx, "clean-1", "") || mgr.HasValidBlob(ctx, "clean-2", "") {
		t.Fatal("expected clean unpinned blobs evicted when unpinned dirty blob pushes unpinned over cap")
	}
	if !mgr.HasValidBlob(ctx, "huge-pin", "") || !mgr.HasValidBlob(ctx, "dirty-1", "") {
		t.Fatal("expected pinned and dirty blobs retained")
	}
}

func TestHydratePinnedParallelWorkersAndDeduplication(t *testing.T) {
	ctx := context.Background()
	store, err := metadb.OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now().UTC().Truncate(time.Second)
	payloads := make(map[string][]byte, 8)
	entries := []metadb.Entry{{ItemID: "dir-p", Path: "Pinned", IsDir: true, ModTime: now}}
	for i := range 8 {
		id := fmt.Sprintf("pin-%d", i)
		data := bytes.Repeat([]byte{byte('A' + i)}, 128)
		payloads[id] = data
		entries = append(entries, metadb.Entry{
			ItemID:       id,
			Path:         fmt.Sprintf("Pinned/file-%d.bin", i),
			Size:         int64(len(data)),
			ModTime:      now,
			QuickXorHash: mustQuickXorHex(data),
		})
	}
	if err := store.UpsertEntries(ctx, entries); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(filepath.Join(t.TempDir(), "cache"), store, 0)
	if err != nil {
		t.Fatal(err)
	}

	const workers = 4
	var (
		mu         sync.Mutex
		inFlight   int
		peak       int
		fetchCount = make(map[string]int)
		firstBatch = true
	)
	fourEntered := make(chan struct{})
	releaseGate := make(chan struct{})

	fetchFn := func(_ context.Context, e metadb.Entry) (io.ReadCloser, error) {
		mu.Lock()
		inFlight++
		if inFlight > peak {
			peak = inFlight
		}
		fetchCount[e.ItemID]++
		shouldSignal := firstBatch && inFlight == workers
		if shouldSignal {
			firstBatch = false
			close(fourEntered)
		}
		mu.Unlock()

		<-releaseGate

		mu.Lock()
		inFlight--
		mu.Unlock()
		return io.NopCloser(bytes.NewReader(payloads[e.ItemID])), nil
	}

	type result struct {
		n   int
		err error
	}
	res1 := make(chan result, 1)
	go func() {
		n, err := mgr.HydratePinnedConcurrent(ctx, workers, fetchFn)
		res1 <- result{n: n, err: err}
	}()

	select {
	case <-fourEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for 4 concurrent pin hydration fetches")
	}

	// Launch a second overlapping hydration call while the first 4 items are in flight.
	res2 := make(chan result, 1)
	go func() {
		n, err := mgr.HydratePinnedConcurrent(ctx, workers, fetchFn)
		res2 <- result{n: n, err: err}
	}()

	// Release the gate once all 8 slots are claimed or overlap has started.
	close(releaseGate)

	r1 := <-res1
	r2 := <-res2
	if r1.err != nil || r2.err != nil {
		t.Fatalf("unexpected hydration errors: r1=%+v r2=%+v", r1, r2)
	}
	if r1.n+r2.n != 8 {
		t.Fatalf("expected total hydrated count 8 across overlapping calls, got %d + %d", r1.n, r2.n)
	}
	if peak < workers {
		t.Fatalf("expected peak concurrency >= %d, got %d", workers, peak)
	}
	for id := range payloads {
		if got := fetchCount[id]; got != 1 {
			t.Fatalf("item %s fetched %d times, want exactly 1 (deduplication)", id, got)
		}
		if !mgr.HasValidBlob(ctx, id, "") {
			t.Fatalf("expected %s hydrated in cache", id)
		}
	}

	// Subsequent call must perform 0 fetches.
	n3, err := mgr.HydratePinnedConcurrent(ctx, workers, func(_ context.Context, _ metadb.Entry) (io.ReadCloser, error) {
		t.Fatal("unexpected fetch after all pinned files are hydrated")
		return nil, nil
	})
	if err != nil || n3 != 0 {
		t.Fatalf("expected 0 hydrations on follow-up call, got n=%d err=%v", n3, err)
	}
}

func TestHydratePinnedSkipsAlreadyHydratedWithZeroGetBlob(t *testing.T) {
	ctx := context.Background()
	rawStore, err := metadb.OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()

	prof := profiler.New()
	defer prof.Close()
	store := metadb.WrapProfiled(rawStore, prof)

	mgr, err := NewManager(filepath.Join(t.TempDir(), "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	data1 := []byte("alpha-data")
	data2 := []byte("beta-data")
	h1, h2 := mustQuickXorHex(data1), mustQuickXorHex(data2)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "p1", ParentID: "root", Path: "Pinned/1.txt", Name: "1.txt", Size: int64(len(data1)), ModTime: now, QuickXorHash: h1, SyncState: metadb.SyncClean},
		{ItemID: "p2", ParentID: "root", Path: "Pinned/2.txt", Name: "2.txt", Size: int64(len(data2)), ModTime: now, QuickXorHash: h2, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PutStream(ctx, "p1", bytes.NewReader(data1), int64(len(data1)), h1); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PutStream(ctx, "p2", bytes.NewReader(data2), int64(len(data2)), h2); err != nil {
		t.Fatal(err)
	}

	// Start profiling: already-hydrated follow-up must issue 0 GetBlob and 0 fetch calls.
	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	n, err := mgr.HydratePinnedConcurrent(ctx, 2, func(_ context.Context, _ metadb.Entry) (io.ReadCloser, error) {
		t.Fatal("unexpected fetch when all pinned files are already hydrated")
		return nil, nil
	})
	if err != nil || n != 0 {
		t.Fatalf("expected 0 hydrations, got n=%d err=%v", n, err)
	}
	_, rep, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range rep.DBOps {
		if op.Op == "GetBlob" {
			t.Fatalf("expected 0 GetBlob calls on hydrated HydratePinnedConcurrent, got %+v", op)
		}
		if op.Op == "ListPinnedFiles" {
			t.Fatalf("did not expect ListPinnedFiles on HydratePinnedConcurrent, got %+v", op)
		}
	}

	// Change hash of p2 only -> selective re-hydration fetches only p2.
	data2v2 := []byte("beta-data-v2")
	h2v2 := mustQuickXorHex(data2v2)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "p2", ParentID: "root", Path: "Pinned/2.txt", Name: "2.txt", Size: int64(len(data2v2)), ModTime: now.Add(time.Second), QuickXorHash: h2v2, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	var fetched []string
	n, err = mgr.HydratePinnedConcurrent(ctx, 2, func(_ context.Context, e metadb.Entry) (io.ReadCloser, error) {
		fetched = append(fetched, e.ItemID)
		return io.NopCloser(bytes.NewReader(data2v2)), nil
	})
	if err != nil || n != 1 || len(fetched) != 1 || fetched[0] != "p2" {
		t.Fatalf("expected selective re-hydration of [p2], got n=%d fetched=%v err=%v", n, fetched, err)
	}
}

func TestOpenOSFileWithRecordAndConcurrentOpenEvict(t *testing.T) {
	ctx := context.Background()
	rawStore, err := metadb.OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()

	prof := profiler.New()
	defer prof.Close()
	store := metadb.WrapProfiled(rawStore, prof)

	mgr, err := NewManager(filepath.Join(t.TempDir(), "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	data := []byte("concurrent-open-data")
	rec, err := mgr.PutStream(ctx, "c1", bytes.NewReader(data), int64(len(data)), "")
	if err != nil {
		t.Fatal(err)
	}

	// OpenOSFileWithRecord must skip GetBlob.
	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	h, err := mgr.OpenOSFileWithRecord(ctx, *rec, rec.QuickXorHash, os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenOSFileWithRecord: %v", err)
	}
	_ = h.Close()
	_, rep, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range rep.DBOps {
		if op.Op == "GetBlob" {
			t.Fatalf("expected 0 GetBlob calls from OpenOSFileWithRecord, got %+v", op)
		}
	}

	// Missing disk file returns ErrNotCached and deletes DB row.
	bp, err := mgr.Layout().BlobPathForKey(rec.BlobKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(bp); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.OpenOSFileWithRecord(ctx, *rec, "", os.O_RDONLY); !errors.Is(err, ErrNotCached) {
		t.Fatalf("expected ErrNotCached for missing disk blob, got %v", err)
	}
	if _, err := store.GetBlob(ctx, "c1"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected DB blob row deleted after ENOENT, got %v", err)
	}

	// Race stress: concurrent OpenOSFile + Close vs RemoveBlob.
	if _, err := mgr.PutStream(ctx, "race-1", bytes.NewReader(data), int64(len(data)), ""); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				fh, oErr := mgr.OpenOSFile(ctx, "race-1", "", os.O_RDONLY)
				if oErr == nil {
					_, _ = fh.File.Stat()
					_ = fh.Close()
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 30 {
			_ = mgr.RemoveBlob(ctx, "race-1")
		}
	}()
	wg.Wait()
}

func TestEnforceQuotaFlushesTouchesOnlyWhenOverQuota(t *testing.T) {
	ctx := context.Background()
	rawStore, err := metadb.OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()

	prof := profiler.New()
	defer prof.Close()
	store := metadb.WrapProfiled(rawStore, prof)

	mgr, err := NewManager(filepath.Join(t.TempDir(), "cache"), store, 1000)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	d1 := bytes.Repeat([]byte("a"), 400)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "u1", ParentID: "root", Path: "u1.bin", Name: "u1.bin", Size: 400, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PutStream(ctx, "u1", bytes.NewReader(d1), 400, ""); err != nil {
		t.Fatal(err)
	}
	// Open to enqueue a pending touch in RAM.
	h, err := mgr.OpenRead(ctx, "u1", "")
	if err != nil {
		t.Fatal(err)
	}
	_ = h.Close()

	// Under quota (400 <= 1000): EnforceQuota must NOT call TouchBlobsBatch.
	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	if freed, err := mgr.EnforceQuota(ctx); err != nil || freed != 0 {
		t.Fatalf("EnforceQuota under quota: freed=%d err=%v", freed, err)
	}
	_, rep, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range rep.DBOps {
		if op.Op == "TouchBlobsBatch" {
			t.Fatalf("expected under-quota EnforceQuota to skip TouchBlobsBatch, got %+v", op)
		}
	}

	// Add u2 (400) and u3 (400) -> 1200 > 1000. Touch u1 so u2 is oldest and gets evicted!
	d2 := bytes.Repeat([]byte("b"), 400)
	d3 := bytes.Repeat([]byte("c"), 400)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "u2", ParentID: "root", Path: "u2.bin", Name: "u2.bin", Size: 400, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "u3", ParentID: "root", Path: "u3.bin", Name: "u3.bin", Size: 400, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	// Backdate u1 and u2 so the RAM touch on u1 determines LRU order.
	old := now.Add(-time.Hour)
	_ = store.TouchBlob(ctx, "u1", old)
	if _, err := mgr.PutStream(ctx, "u2", bytes.NewReader(d2), 400, ""); err != nil {
		t.Fatal(err)
	}
	_ = store.TouchBlob(ctx, "u2", old.Add(time.Minute))
	// Queue a fresh RAM touch for u1 (NOT flushed yet).
	h, err = mgr.OpenRead(ctx, "u1", "")
	if err != nil {
		t.Fatal(err)
	}
	_ = h.Close()

	// Putting u3 pushes total to 1200 > 1000; enforceQuota flushes touches first, so u2 (not u1!) is evicted.
	if _, err := mgr.PutStream(ctx, "u3", bytes.NewReader(d3), 400, ""); err != nil {
		t.Fatal(err)
	}
	if !mgr.HasValidBlob(ctx, "u1", "") {
		t.Fatal("expected recently touched u1 to survive LRU eviction")
	}
	if mgr.HasValidBlob(ctx, "u2", "") {
		t.Fatal("expected oldest untouched u2 to be evicted")
	}
}

func TestOpenLazyReadOnlyWithRecordEvictionImmunityAndMaterialize(t *testing.T) {
	ctx := context.Background()
	store, err := metadb.OpenSQLite(filepath.Join(t.TempDir(), "lazy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	mgr, err := NewManager(t.TempDir(), store, 10<<20)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	payload := []byte("lazy read-only blob content")
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "lz-1", ParentID: "root", Path: "lz1.txt", Name: "lz1.txt", Size: int64(len(payload)), ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	rec, err := mgr.PutStream(ctx, "lz-1", bytes.NewReader(payload), int64(len(payload)), "")
	if err != nil {
		t.Fatal(err)
	}

	// Simulate fresh daemon restart (verifiedOnDisk empty): 1st open verifies on disk.
	mgr.mu.Lock()
	delete(mgr.verifiedOnDisk, rec.BlobKey)
	mgr.mu.Unlock()

	h1, err := mgr.OpenLazyReadOnlyWithRecord(ctx, *rec, rec.QuickXorHash)
	if err != nil {
		t.Fatalf("1st OpenLazyReadOnlyWithRecord: %v", err)
	}
	if h1.File == nil {
		t.Fatal("expected 1st OpenLazyReadOnlyWithRecord to materialize & verify on disk")
	}
	_ = h1.Close()

	// 2nd open returns lazy tracked handle with File == nil.
	h2, err := mgr.OpenLazyReadOnlyWithRecord(ctx, *rec, rec.QuickXorHash)
	if err != nil {
		t.Fatalf("2nd OpenLazyReadOnlyWithRecord: %v", err)
	}
	if h2.File != nil {
		t.Fatal("expected 2nd OpenLazyReadOnlyWithRecord to skip os.OpenFile")
	}

	// While lazy handle is open, RemoveBlob must return ErrBlobInUse.
	if err := mgr.RemoveBlob(ctx, "lz-1"); !errors.Is(err, ErrBlobInUse) {
		t.Fatalf("expected ErrBlobInUse while lazy handle is open, got %v", err)
	}

	// MaterializeOSFile opens on demand and reads exact bytes.
	f, err := h2.MaterializeOSFile()
	if err != nil {
		t.Fatalf("MaterializeOSFile: %v", err)
	}
	got, err := io.ReadAll(f)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("MaterializeOSFile read got=%q err=%v want=%q", got, err, payload)
	}
	_ = h2.Close()

	// After Close, RemoveBlob succeeds and clears verifiedOnDisk.
	if err := mgr.RemoveBlob(ctx, "lz-1"); err != nil {
		t.Fatalf("RemoveBlob after close: %v", err)
	}
	if _, err := mgr.OpenLazyReadOnlyWithRecord(ctx, *rec, rec.QuickXorHash); !errors.Is(err, ErrNotCached) {
		t.Fatalf("expected ErrNotCached after RemoveBlob, got %v", err)
	}

	// Verify 200 touches stay buffered below touchFlushBatchThreshold and flush cleanly via FlushTouches.
	rec2, err := mgr.PutStream(ctx, "lz-1", bytes.NewReader(payload), int64(len(payload)), "")
	if err != nil {
		t.Fatal(err)
	}
	mgr.mu.Lock()
	mgr.pendingTouches = make(map[string]time.Time)
	mgr.lastTouchFlush = time.Now()
	mgr.touchFlushing = false
	mgr.mu.Unlock()
	for i := range 200 {
		mgr.mu.Lock()
		fl := mgr.recordTouchLocked(fmt.Sprintf("item-%d", i))
		mgr.mu.Unlock()
		if fl {
			t.Fatalf("unexpected async flush triggered at touch %d (threshold=%d)", i+1, touchFlushBatchThreshold)
		}
	}
	if err := mgr.FlushTouches(ctx); err != nil {
		t.Fatalf("FlushTouches: %v", err)
	}
	_ = rec2
}

func TestWaitTouchesDrainsAsyncFlush(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	mgr, err := NewManager(filepath.Join(tmp, "cache"), store, 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("wait touches test")
	if _, err := mgr.PutStream(ctx, "wt-1", bytes.NewReader(payload), int64(len(payload)), ""); err != nil {
		t.Fatal(err)
	}
	mgr.mu.Lock()
	mgr.pendingTouches["wt-1"] = time.Now().UTC()
	mgr.touchFlushing = true
	mgr.mu.Unlock()

	mgr.spawnAsyncTouchFlush()
	mgr.WaitTouches()

	mgr.mu.Lock()
	flushing := mgr.touchFlushing
	remaining := len(mgr.pendingTouches)
	mgr.mu.Unlock()
	if flushing || remaining != 0 {
		t.Fatalf("expected async touch flush drained: flushing=%v remaining=%d", flushing, remaining)
	}
}

type countingLRUStore struct {
	metadb.Store
	lruCalls atomic.Int64
}

func (c *countingLRUStore) ListEvictableBlobsLRU(ctx context.Context) ([]metadb.BlobRecord, error) {
	c.lruCalls.Add(1)
	return c.Store.ListEvictableBlobsLRU(ctx)
}

func TestPutStreamSkipsLRUScanWhenAllUnpinnedProtectedOrZeroFreed(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()
	cs := &countingLRUStore{Store: rawStore}

	// Cap = 500 bytes.
	mgr, err := NewManager(filepath.Join(tmp, "cache"), cs, 500)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	// Case A: all unpinned bytes are dirty/protected (> 500 B) -> 0 LRU scans.
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d1", Path: "d1.bin", Name: "d1.bin", Size: 400, ModTime: now, SyncState: metadb.SyncDirtyNew},
		{ItemID: "d2", Path: "d2.bin", Name: "d2.bin", Size: 400, ModTime: now, SyncState: metadb.SyncDirtyNew},
		{ItemID: "c1", Path: "c1.bin", Name: "c1.bin", Size: 400, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "c2", Path: "c2.bin", Name: "c2.bin", Size: 400, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "c3", Path: "c3.bin", Name: "c3.bin", Size: 400, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("A"), 400)
	if _, err := mgr.PutStream(ctx, "d1", bytes.NewReader(payload), 400, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PutStream(ctx, "d2", bytes.NewReader(payload), 400, ""); err != nil {
		t.Fatal(err)
	}
	if got := cs.lruCalls.Load(); got != 0 {
		t.Fatalf("expected 0 ListEvictableBlobsLRU calls when all unpinned bytes are protected, got %d", got)
	}

	// Case B: clean unpinned blob held open -> 1st EnforceQuota/PutStream with no evictable
	// non-excluded candidate scans once (freed=0), 2nd immediate PutStream backs off (stays 1),
	// and explicit EnforceQuota after close evicts c1.
	if _, err := mgr.PutStream(ctx, "c1", bytes.NewReader(payload), 400, ""); err != nil {
		t.Fatal(err)
	}
	h1, err := mgr.OpenRead(ctx, "c1", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PutStream(ctx, "c2", bytes.NewReader(payload), 400, ""); err != nil {
		t.Fatal(err)
	}
	h2, err := mgr.OpenRead(ctx, "c2", "")
	if err != nil {
		t.Fatal(err)
	}
	mgr.quotaMu.Lock()
	mgr.lastZeroFreeAt = time.Time{}
	mgr.quotaMu.Unlock()
	cs.lruCalls.Store(0)
	// Put dirty entries (not in candidates) while c1/c2 are both open so !skippedExcluded holds.
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "d3", Path: "d3.bin", Name: "d3.bin", Size: 10, ModTime: now, SyncState: metadb.SyncDirtyNew},
		{ItemID: "d4", Path: "d4.bin", Name: "d4.bin", Size: 10, ModTime: now, SyncState: metadb.SyncDirtyNew},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.PutStream(ctx, "d3", bytes.NewReader([]byte("0123456789")), 10, ""); err != nil {
		t.Fatal(err)
	}
	if got := cs.lruCalls.Load(); got != 1 {
		t.Fatalf("expected 1 ListEvictableBlobsLRU call on first zero-free PutStream, got %d", got)
	}
	if _, err := mgr.PutStream(ctx, "d4", bytes.NewReader([]byte("0123456789")), 10, ""); err != nil {
		t.Fatal(err)
	}
	if got := cs.lruCalls.Load(); got != 1 {
		t.Fatalf("expected PutStream backoff to skip repeat ListEvictableBlobsLRU, got %d", got)
	}
	_ = h1.Close()
	_ = h2.Close()

	// Explicit EnforceQuota bypasses best-effort backoff and evicts c1.
	freed, err := mgr.EnforceQuota(ctx)
	if err != nil || freed == 0 {
		t.Fatalf("expected explicit EnforceQuota to bypass backoff and free bytes, freed=%d err=%v", freed, err)
	}
	if mgr.HasValidBlob(ctx, "c1", "") {
		t.Fatal("expected c1 evicted after handle closed and explicit EnforceQuota ran")
	}
}

type countingGetBlobStore struct {
	*metadb.SQLiteStore
	getBlobCalls atomic.Int64
}

func (c *countingGetBlobStore) GetBlob(ctx context.Context, itemID string) (*metadb.BlobRecord, error) {
	c.getBlobCalls.Add(1)
	return c.SQLiteStore.GetBlob(ctx, itemID)
}

func TestHasOpenWritersRAMFastPathAndRebind(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()
	cs := &countingGetBlobStore{SQLiteStore: rawStore}

	mgr, err := NewManager(filepath.Join(tmp, "cache"), cs, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := rawStore.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "pending:a", Path: "a.bin", Name: "a.bin", Size: 4, ModTime: now, SyncState: metadb.SyncDirtyNew},
		{ItemID: "pending:b", Path: "b.bin", Name: "b.bin", Size: 4, ModTime: now, SyncState: metadb.SyncDirtyNew},
		{ItemID: "other", Path: "other.bin", Name: "other.bin", Size: 4, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := mgr.EnsureWritableBlob(ctx, "pending:a", true); err != nil {
		t.Fatal(err)
	}
	_, recB, err := mgr.EnsureWritableBlob(ctx, "pending:b", true)
	if err != nil {
		t.Fatal(err)
	}

	// Open handle on pending:a and verify zero GetBlob calls for both true and false lookups.
	whA, err := mgr.OpenOSFile(ctx, "pending:a", "", os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	cs.getBlobCalls.Store(0)
	if !mgr.HasOpenWriters(ctx, "pending:a") {
		t.Fatal("expected HasOpenWriters(pending:a)=true")
	}
	if mgr.HasOpenWriters(ctx, "other") {
		t.Fatal("expected HasOpenWriters(other)=false")
	}
	if got := cs.getBlobCalls.Load(); got != 0 {
		t.Fatalf("expected 0 GetBlob calls on RAM fast path, got %d", got)
	}

	// Rebind pending:a -> drive#a while open; both IDs stay true and other stays false with 0 GetBlob calls.
	if err := rawStore.RebindItemID(ctx, "pending:a", metadb.Entry{
		ItemID: "drive#a", Path: "a.bin", Name: "a.bin", Size: 4, ModTime: now, SyncState: metadb.SyncDirtyContent,
	}); err != nil {
		t.Fatal(err)
	}
	cs.getBlobCalls.Store(0)
	if !mgr.HasOpenWriters(ctx, "drive#a") {
		t.Fatal("expected HasOpenWriters(drive#a)=true after rebind")
	}
	if !mgr.HasOpenWriters(ctx, "pending:a") {
		t.Fatal("expected HasOpenWriters(pending:a)=true via recent rebind alias")
	}
	if mgr.HasOpenWriters(ctx, "other") {
		t.Fatal("expected HasOpenWriters(other)=false after rebind")
	}
	if got := cs.getBlobCalls.Load(); got != 0 {
		t.Fatalf("expected 0 GetBlob calls after rebind, got %d", got)
	}
	if err := whA.Close(); err != nil {
		t.Fatal(err)
	}
	if mgr.HasAnyOpenWriters() {
		t.Fatal("expected HasAnyOpenWriters=false after closing whA")
	}

	// Late OpenOSFileWithRecord using stale BlobRecord{ItemID: "pending:b"} after RebindItemID.
	if err := rawStore.RebindItemID(ctx, "pending:b", metadb.Entry{
		ItemID: "drive#b", Path: "b.bin", Name: "b.bin", Size: 4, ModTime: now, SyncState: metadb.SyncDirtyContent,
	}); err != nil {
		t.Fatal(err)
	}
	whB, err := mgr.OpenOSFileWithRecord(ctx, *recB, "", os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	cs.getBlobCalls.Store(0)
	if !mgr.HasOpenWriters(ctx, "drive#b") {
		t.Fatal("expected HasOpenWriters(drive#b)=true for late open with stale BlobRecord")
	}
	if got := cs.getBlobCalls.Load(); got != 0 {
		t.Fatalf("expected 0 GetBlob calls for stale-record open, got %d", got)
	}
	if err := whB.Close(); err != nil {
		t.Fatal(err)
	}
	if mgr.HasAnyOpenWriters() {
		t.Fatal("expected HasAnyOpenWriters=false after closing whB")
	}
	mgr.mu.Lock()
	itemsLen := len(mgr.writerItems)
	byBlobLen := len(mgr.writerItemByBlob)
	mgr.mu.Unlock()
	if itemsLen != 0 || byBlobLen != 0 {
		t.Fatalf("expected writer maps empty after close, got writerItems=%d writerItemByBlob=%d", itemsLen, byBlobLen)
	}

	// Verify metadb.WrapProfiled preserves rebindObserver (0 GetBlob calls).
	profWrapped := metadb.WrapProfiled(cs, profiler.New())
	profMgr, err := NewManager(filepath.Join(tmp, "cache-prof"), profWrapped, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := profMgr.EnsureWritableBlob(ctx, "drive#a", true); err != nil {
		t.Fatal(err)
	}
	whP, err := profMgr.OpenOSFile(ctx, "drive#a", "", os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	cs.getBlobCalls.Store(0)
	if !profMgr.HasOpenWriters(ctx, "drive#a") || profMgr.HasOpenWriters(ctx, "other") {
		t.Fatal("unexpected HasOpenWriters result through WrapProfiled")
	}
	if got := cs.getBlobCalls.Load(); got != 0 {
		t.Fatalf("expected 0 GetBlob calls through WrapProfiled, got %d", got)
	}
	_ = whP.Close()
}

func TestDumpCreatesFIFOAndSkipsSocket(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	mgr, err := NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{
			ItemID: "f-fifo", Path: "pipe.fifo", Name: "pipe.fifo", ModTime: now, SyncState: metadb.SyncClean,
			PermMode: metadb.WithSpecialKind(metadb.EncodeExplicitPermMode(0o640), metadb.KindFIFO), PermUpdatedNs: now.UnixNano(),
		},
		{
			ItemID: "local:sock-1", Path: "app.sock", Name: "app.sock", ModTime: now, SyncState: metadb.SyncClean,
			PermMode: metadb.WithSpecialKind(0, metadb.KindSocket), PermUpdatedNs: now.UnixNano(),
		},
	}); err != nil {
		t.Fatal(err)
	}

	target := filepath.Join(tmp, "export")
	stats, err := mgr.Dump(ctx, "", target, true, nil)
	if err != nil {
		t.Fatalf("Dump: %v", err)
	}
	if stats.FilesFromCache != 1 || stats.FilesSkipped != 1 {
		t.Fatalf("expected FilesFromCache=1 FilesSkipped=1, got %+v", stats)
	}
	st, err := os.Lstat(filepath.Join(target, "pipe.fifo"))
	if err != nil {
		t.Fatalf("Lstat exported pipe.fifo: %v", err)
	}
	if st.Mode()&os.ModeNamedPipe == 0 {
		t.Fatalf("expected exported pipe.fifo to be a FIFO, got mode=%v", st.Mode())
	}
	if _, err := os.Lstat(filepath.Join(target, "app.sock")); !os.IsNotExist(err) {
		t.Fatalf("expected local socket skipped during Dump, got err=%v", err)
	}
}
