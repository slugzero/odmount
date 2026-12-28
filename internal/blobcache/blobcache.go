// Package blobcache manages the separate opaque local file cache, atomic writes,
// direct OS file handles for FUSE loopback, RAM-batched LRU tracking, background
// pin hydration, pin/dirty-immune LRU eviction, and directory tree dumps.
package blobcache

import (
	"bytes"
	"context"
	"crypto/sha256"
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
	"syscall"
	"time"

	"github.com/rclone/rclone/backend/onedrive/quickxorhash"

	"github.com/SlugZero/odmount/internal/metadb"
)

var (
	ErrEmptyItemID  = errors.New("blobcache: item ID must not be empty")
	ErrNotCached    = errors.New("blobcache: blob not cached locally")
	ErrHashMismatch = errors.New("blobcache: QuickXorHash mismatch")
	ErrSizeMismatch = errors.New("blobcache: file size mismatch")
	ErrPinned       = errors.New("blobcache: entry is pinned (unpin before evicting)")
	ErrDirty        = errors.New("blobcache: entry has unsynced local changes")
	ErrBlobInUse    = errors.New("blobcache: blob currently open")
)

const (
	// LocalItemPrefix marks item IDs of files that exist only on this machine
	// (for example the desktop trash folder).
	LocalItemPrefix = "local:"

	// PendingItemPrefix marks item IDs of newly created local files/folders
	// that have not yet received a permanent OneDrive item ID.
	PendingItemPrefix = "pending:"
)

// FetchFunc streams a remote file's content by metadata entry.
type FetchFunc func(ctx context.Context, entry metadb.Entry) (io.ReadCloser, error)

// Layout holds the directory paths inside the dedicated cache folder.
type Layout struct {
	RootDir       string
	BlobsDir      string
	TmpDir        string
	VFSStagingDir string
}

// NewLayout returns the structured subdirectories inside rootDir.
func NewLayout(rootDir string) Layout {
	return Layout{
		RootDir:       rootDir,
		BlobsDir:      filepath.Join(rootDir, "blobs"),
		TmpDir:        filepath.Join(rootDir, "tmp"),
		VFSStagingDir: filepath.Join(rootDir, "vfs-staging"),
	}
}

// EnsureDirs creates the cache subdirectories and wipes orphaned temp files from crashes.
func (l Layout) EnsureDirs() error {
	for _, dir := range []string{l.BlobsDir, l.TmpDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("blobcache: mkdir %s: %w", dir, err)
		}
	}
	entries, err := os.ReadDir(l.TmpDir)
	if err != nil {
		return fmt.Errorf("blobcache: readdir tmp: %w", err)
	}
	for _, e := range entries {
		_ = os.RemoveAll(filepath.Join(l.TmpDir, e.Name()))
	}
	return nil
}

// BlobKey computes the default hex SHA-256 storage key for an itemID.
func BlobKey(itemID string) (string, error) {
	if itemID == "" {
		return "", ErrEmptyItemID
	}
	sum := sha256.Sum256([]byte(itemID))
	return hex.EncodeToString(sum[:]), nil
}

// BlobPathForKey maps a stable 64-char hex blobKey to a two-level sharded file path:
// <rootDir>/blobs/<first2hex>/<blobKey>.blob
func (l Layout) BlobPathForKey(blobKey string) (string, error) {
	if len(blobKey) < 4 {
		return "", fmt.Errorf("blobcache: invalid blob key %q", blobKey)
	}
	return filepath.Join(l.BlobsDir, blobKey[:2], blobKey+".blob"), nil
}

// BlobPath maps an itemID to its default sharded opaque file path.
func (l Layout) BlobPath(itemID string) (string, error) {
	hexKey, err := BlobKey(itemID)
	if err != nil {
		return "", err
	}
	return l.BlobPathForKey(hexKey)
}

// NormalizeQuickXorHash normalizes either a 40-char hex QuickXorHash (Rclone format)
// or a 28-char base64 QuickXorHash (raw Microsoft Graph JSON format) to 40-char lowercase hex.
func NormalizeQuickXorHash(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	if len(raw) == 2*quickxorhash.Size {
		decoded, err := hex.DecodeString(raw)
		if err == nil && len(decoded) == quickxorhash.Size {
			return strings.ToLower(raw), nil
		}
	}
	decoded, err := base64.StdEncoding.DecodeString(raw)
	if err != nil || len(decoded) != quickxorhash.Size {
		return "", fmt.Errorf("blobcache: invalid QuickXorHash %q", raw)
	}
	return hex.EncodeToString(decoded), nil
}

// ComputeQuickXorHash computes the 40-char lowercase hex QuickXorHash of data.
func ComputeQuickXorHash(r io.Reader) (string, int64, error) {
	h := quickxorhash.New()
	n, err := io.Copy(h, r)
	if err != nil {
		return "", n, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// ReadHandle wraps an open *os.File from the opaque cache and tracks active handles
// by stable blobKey so the LRU cleaner never deletes an open blob under concurrent
// readers or writers, even if itemID is rebound from pending:* to a real OneDrive ID.
type ReadHandle struct {
	*os.File
	blobKey  string
	writable bool
	layout   Layout
	mgr      *Manager
	released atomic.Bool
}

// MaterializeOSFile ensures the underlying OS file descriptor is open (no-op when
// already opened, or lazily opens the verified read-only blob on demand).
func (h *ReadHandle) MaterializeOSFile() (*os.File, error) {
	if h.File != nil {
		return h.File, nil
	}
	blobPath, err := h.layout.BlobPathForKey(h.blobKey)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(blobPath, os.O_RDONLY, 0o600)
	if err != nil {
		return nil, err
	}
	h.File = f
	return f, nil
}

// BlobKey returns the physical blob key backing this open handle.
func (h *ReadHandle) BlobKey() string { return h.blobKey }

// Writable reports whether this handle was opened with write permissions.
func (h *ReadHandle) Writable() bool { return h.writable }

// ReleaseTracking decrements active handle counters without closing *os.File
// (used when ownership of *os.File has already been transferred to go-fuse LoopbackFile,
// which closes the descriptor itself on FUSE Release).
func (h *ReadHandle) ReleaseTracking() {
	if h.mgr != nil && h.released.CompareAndSwap(false, true) {
		h.mgr.releaseHandle(h.blobKey, h.writable)
	}
}

// Close closes the underlying file handle and decrements the active handle count.
func (h *ReadHandle) Close() error {
	var err error
	if h.File != nil {
		err = h.File.Close()
	}
	h.ReleaseTracking()
	return err
}

// DumpStats reports the outcome of a Dump operation.
type DumpStats struct {
	FilesFromCache  int
	FilesFromRemote int
	FilesSkipped    int
	BytesWritten    int64
}

const (
	// DefaultHydrateWorkers is the default number of concurrent pin hydration downloads.
	DefaultHydrateWorkers = 4

	touchFlushBatchThreshold = 4096
	touchFlushInterval       = 30 * time.Second
)

const maxRecentRebinds = 256

type rebindObserver interface {
	AddRebindHook(fn func(oldID, newID string))
	HasRebindInFlight() bool
}

// Manager coordinates atomic blob ingestion, direct OS-FD opens, RAM-batched LRU
// access timestamps, pin/dirty-immune LRU eviction, pin hydration, and tree dumps.
type Manager struct {
	layout        Layout
	store         metadb.Store
	maxCacheBytes int64
	rebindObs     rebindObserver

	mu                sync.Mutex
	inUse             map[string]int       // blobKey -> open reader+writer count
	writers           map[string]int       // blobKey -> open writer count
	writerItems       map[string]int       // current itemID -> open writer count
	writerItemByBlob  map[string]string    // active blobKey -> current itemID
	recentRebinds     map[string]string    // bounded recent oldID -> newID aliases
	recentRebindRing  []string             // FIFO eviction order for recentRebinds
	hydrating         map[string]struct{}  // itemID -> currently hydrating via HydratePinned
	writeEpochs       map[string]uint64    // blobKey -> monotonic mutation counter
	hashVerifiedEpoch map[string]uint64    // blobKey -> writeEpoch when SQLite hash/size was verified clean
	hashVerifiedKnown map[string]bool      // blobKey -> true once hashVerifiedEpoch is valid in this process
	verifiedOnDisk    map[string]struct{}  // blobKey -> confirmed present on disk in this process
	pendingTouches    map[string]time.Time // itemID -> latest access timestamp (flushed in batches)
	touchFlushing     bool
	touchWG           sync.WaitGroup
	quotaScheduler    func(excludeItemID string)
	quotaMu           sync.Mutex
	lastZeroFreeAt    time.Time
	lastTouchFlush    time.Time
	activeDownloads   atomic.Int32
	pinSkipFn         atomic.Pointer[func(metadb.Entry) bool]
}

// NewManager initializes the opaque cache directory (cleaning stale tmp/ files)
// and returns a ready Manager.
func NewManager(rootDir string, store metadb.Store, maxCacheBytes int64) (*Manager, error) {
	layout := NewLayout(rootDir)
	if err := layout.EnsureDirs(); err != nil {
		return nil, err
	}
	mgr := &Manager{
		layout:            layout,
		store:             store,
		maxCacheBytes:     maxCacheBytes,
		inUse:             make(map[string]int),
		writers:           make(map[string]int),
		writerItems:       make(map[string]int),
		writerItemByBlob:  make(map[string]string),
		recentRebinds:     make(map[string]string),
		hydrating:         make(map[string]struct{}),
		writeEpochs:       make(map[string]uint64),
		hashVerifiedEpoch: make(map[string]uint64),
		hashVerifiedKnown: make(map[string]bool),
		verifiedOnDisk:    make(map[string]struct{}),
		pendingTouches:    make(map[string]time.Time),
		lastTouchFlush:    time.Now(),
	}
	if obs, ok := store.(rebindObserver); ok {
		mgr.rebindObs = obs
		obs.AddRebindHook(mgr.onItemIDRebound)
	}
	return mgr, nil
}

// Layout returns the directory layout of the cache.
func (m *Manager) Layout() Layout {
	return m.layout
}

// MaxCacheBytes returns the configured quota for unpinned cached files.
func (m *Manager) MaxCacheBytes() int64 {
	return m.maxCacheBytes
}

// SetQuotaScheduler registers an optional asynchronous quota check callback
// invoked by PutStream instead of running enforceQuotaLocked synchronously.
func (m *Manager) SetQuotaScheduler(fn func(excludeItemID string)) {
	m.mu.Lock()
	m.quotaScheduler = fn
	m.mu.Unlock()
}

// SetPinSkipFunc registers an optional lock-free predicate that skips matching
// entries during pin hydration (e.g., entries excluded by .odignore).
func (m *Manager) SetPinSkipFunc(fn func(metadb.Entry) bool) {
	if fn == nil {
		m.pinSkipFn.Store(nil)
		return
	}
	m.pinSkipFn.Store(&fn)
}

// ActiveDownloads returns the number of currently running blob ingestions/hydrations.
func (m *Manager) ActiveDownloads() int {
	return int(m.activeDownloads.Load())
}

func (m *Manager) resolveKeyAndPath(ctx context.Context, itemID string) (blobKey string, blobPath string, existing *metadb.BlobRecord, err error) {
	if itemID == "" {
		return "", "", nil, ErrEmptyItemID
	}
	if rec, gErr := m.store.GetBlob(ctx, itemID); gErr == nil && rec.BlobKey != "" {
		p, pErr := m.layout.BlobPathForKey(rec.BlobKey)
		if pErr != nil {
			return "", "", nil, pErr
		}
		return rec.BlobKey, p, rec, nil
	}
	k, err := BlobKey(itemID)
	if err != nil {
		return "", "", nil, err
	}
	p, err := m.layout.BlobPathForKey(k)
	if err != nil {
		return "", "", nil, err
	}
	return k, p, nil, nil
}

// FlushTouches persists any buffered in-memory LRU timestamps to SQLite in one transaction.
func (m *Manager) FlushTouches(ctx context.Context) error {
	m.mu.Lock()
	if len(m.pendingTouches) == 0 {
		m.lastTouchFlush = time.Now()
		m.mu.Unlock()
		return nil
	}
	batch := m.pendingTouches
	m.pendingTouches = make(map[string]time.Time)
	m.lastTouchFlush = time.Now()
	m.mu.Unlock()

	return m.store.TouchBlobsBatch(ctx, batch)
}

func (m *Manager) recordTouchLocked(itemID string) (shouldAsyncFlush bool) {
	m.pendingTouches[itemID] = time.Now().UTC()
	if m.touchFlushing {
		return false
	}
	if len(m.pendingTouches) >= touchFlushBatchThreshold || time.Since(m.lastTouchFlush) >= touchFlushInterval {
		m.touchFlushing = true
		return true
	}
	return false
}

func (m *Manager) spawnAsyncTouchFlush() {
	m.touchWG.Add(1)
	go func() {
		defer m.touchWG.Done()
		defer func() {
			m.mu.Lock()
			m.touchFlushing = false
			m.mu.Unlock()
		}()
		// Best-effort: remaining touches stay buffered or flush on shutdown.
		_ = m.FlushTouches(context.Background())
	}()
}

// WaitTouches blocks until any in-flight asynchronous touch-flush goroutine completes.
func (m *Manager) WaitTouches() {
	m.touchWG.Wait()
}

// PutStream writes r to a temporary file, verifies expectedSize (when >= 0) and
// expectedQuickXorHash (when non-empty), atomically renames into blobs/, records
// metadata in SQLite, and triggers pin/dirty-immune LRU quota enforcement.
func (m *Manager) PutStream(ctx context.Context, itemID string, r io.Reader, expectedSize int64, expectedQuickXorHash string) (*metadb.BlobRecord, error) {
	blobKey, finalPath, _, err := m.resolveKeyAndPath(ctx, itemID)
	if err != nil {
		return nil, err
	}
	normExpectedHash, err := NormalizeQuickXorHash(expectedQuickXorHash)
	if err != nil {
		return nil, err
	}

	m.activeDownloads.Add(1)
	defer m.activeDownloads.Add(-1)

	tmpFile, err := os.CreateTemp(m.layout.TmpDir, "ingest-*.part")
	if err != nil {
		return nil, fmt.Errorf("blobcache: create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		_ = tmpFile.Close()
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := quickxorhash.New()
	written, err := io.Copy(io.MultiWriter(tmpFile, hasher), r)
	if err != nil {
		return nil, fmt.Errorf("blobcache: stream to temp file: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if expectedSize >= 0 && written != expectedSize {
		return nil, fmt.Errorf("%w: got %d bytes, expected %d", ErrSizeMismatch, written, expectedSize)
	}
	gotHash := hex.EncodeToString(hasher.Sum(nil))
	if normExpectedHash != "" && gotHash != normExpectedHash {
		return nil, fmt.Errorf("%w: got %s, expected %s", ErrHashMismatch, gotHash, normExpectedHash)
	}

	if err := tmpFile.Sync(); err != nil {
		return nil, fmt.Errorf("blobcache: fsync temp file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return nil, fmt.Errorf("blobcache: close temp file: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(finalPath), 0o700); err != nil {
		return nil, fmt.Errorf("blobcache: mkdir shard: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return nil, fmt.Errorf("blobcache: atomic rename: %w", err)
	}
	cleanupTmp = false

	now := time.Now().UTC()
	rec := metadb.BlobRecord{
		ItemID:       itemID,
		BlobKey:      blobKey,
		DiskSize:     written,
		QuickXorHash: gotHash,
		State:        metadb.BlobHydrated,
		LastAccess:   now,
		UpdatedAt:    now,
	}
	if err := m.store.UpsertBlob(ctx, rec); err != nil {
		return nil, fmt.Errorf("blobcache: record blob in metadb: %w", err)
	}
	m.recordVerifiedWriteLocked(blobKey)

	// Best-effort LRU cleanup if quota exceeded (never evicting the item just ingested).
	// Delegate asynchronously when a scheduler is registered; otherwise TryLock prevents
	// concurrent PutStream calls from piling up on quota scans.
	if m.maxCacheBytes > 0 {
		m.mu.Lock()
		sched := m.quotaScheduler
		m.mu.Unlock()
		if sched != nil {
			sched(itemID)
		} else if m.quotaMu.TryLock() {
			_, _ = m.enforceQuotaLocked(ctx, itemID, true)
			m.quotaMu.Unlock()
		}
	}

	return &rec, nil
}

// EnsureWritableBlob ensures a local backing blob file exists for itemID so FUSE
// can open a direct writable OS file descriptor on it. When truncate is true, an
// empty blob is created (or an existing blob truncated to 0 bytes) without network I/O.
var emptyQuickXorHash = func() string {
	h, _, _ := ComputeQuickXorHash(bytes.NewReader(nil))
	return h
}()

// EnsureWritableBlob ensures itemID has a writable local blob on disk and returns
// its path and record.
func (m *Manager) EnsureWritableBlob(ctx context.Context, itemID string, truncate bool) (string, *metadb.BlobRecord, error) {
	blobKey, blobPath, existing, err := m.resolveKeyAndPath(ctx, itemID)
	if err != nil {
		return "", nil, err
	}

	if existing != nil && existing.State == metadb.BlobHydrated {
		if _, stErr := os.Stat(blobPath); stErr == nil {
			if truncate {
				if err := os.Truncate(blobPath, 0); err != nil {
					return "", nil, err
				}
				now := time.Now().UTC()
				existing.DiskSize = 0
				existing.QuickXorHash = emptyQuickXorHash
				existing.LastAccess = now
				existing.UpdatedAt = now
				if err := m.store.UpsertBlob(ctx, *existing); err != nil {
					return "", nil, err
				}
				m.recordVerifiedWriteLocked(blobKey)
			}
			return blobPath, existing, nil
		}
	}

	if !truncate {
		return "", nil, ErrNotCached
	}

	if err := os.MkdirAll(filepath.Dir(blobPath), 0o700); err != nil {
		return "", nil, fmt.Errorf("blobcache: mkdir shard: %w", err)
	}
	f, err := os.OpenFile(blobPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return "", nil, fmt.Errorf("blobcache: create empty blob: %w", err)
	}
	_ = f.Close()

	now := time.Now().UTC()
	rec := metadb.BlobRecord{
		ItemID:       itemID,
		BlobKey:      blobKey,
		DiskSize:     0,
		QuickXorHash: emptyQuickXorHash,
		State:        metadb.BlobHydrated,
		LastAccess:   now,
		UpdatedAt:    now,
	}
	if err := m.store.UpsertBlob(ctx, rec); err != nil {
		return "", nil, err
	}
	m.recordVerifiedWriteLocked(blobKey)
	return blobPath, &rec, nil
}

// CreateNewWritableHandle creates and opens a brand-new empty local blob in a single
// os.OpenFile call without persisting to SQLite yet, so callers can commit the entry
// and blob atomically via Store.CreateEntryWithBlob.
func (m *Manager) CreateNewWritableHandle(_ context.Context, itemID string, osFlags int) (*ReadHandle, metadb.BlobRecord, error) {
	blobKey, err := BlobKey(itemID)
	if err != nil {
		return nil, metadb.BlobRecord{}, err
	}
	blobPath, err := m.layout.BlobPathForKey(blobKey)
	if err != nil {
		return nil, metadb.BlobRecord{}, err
	}
	if err := os.MkdirAll(filepath.Dir(blobPath), 0o700); err != nil {
		return nil, metadb.BlobRecord{}, fmt.Errorf("blobcache: mkdir shard: %w", err)
	}

	m.mu.Lock()
	m.inUse[blobKey]++
	resolvedID := m.resolveReboundItemIDLocked(itemID)
	prevBlobWriters := m.writers[blobKey]
	m.writers[blobKey] = prevBlobWriters + 1
	if prevID, exists := m.writerItemByBlob[blobKey]; exists && prevID != resolvedID && prevBlobWriters > 0 {
		if n := m.writerItems[prevID] - prevBlobWriters; n <= 0 {
			delete(m.writerItems, prevID)
		} else {
			m.writerItems[prevID] = n
		}
		m.writerItems[resolvedID] += prevBlobWriters
	}
	m.writerItemByBlob[blobKey] = resolvedID
	m.writerItems[resolvedID]++
	m.writeEpochs[blobKey]++
	delete(m.hashVerifiedKnown, blobKey)
	flushNow := m.recordTouchLocked(itemID)
	m.mu.Unlock()

	f, err := os.OpenFile(blobPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC|osFlags, 0o600)
	if err != nil {
		m.mu.Lock()
		m.inUse[blobKey]--
		if m.inUse[blobKey] <= 0 {
			delete(m.inUse, blobKey)
		}
		m.releaseWriterLocked(blobKey)
		m.mu.Unlock()
		return nil, metadb.BlobRecord{}, fmt.Errorf("blobcache: create writable blob: %w", err)
	}

	m.recordVerifiedWriteLocked(blobKey)
	if flushNow {
		m.spawnAsyncTouchFlush()
	}

	now := time.Now().UTC()
	rec := metadb.BlobRecord{
		ItemID:       itemID,
		BlobKey:      blobKey,
		DiskSize:     0,
		QuickXorHash: emptyQuickXorHash,
		State:        metadb.BlobHydrated,
		LastAccess:   now,
		UpdatedAt:    now,
	}
	return &ReadHandle{
		File:     f,
		blobKey:  blobKey,
		writable: true,
		layout:   m.layout,
		mgr:      m,
	}, rec, nil
}

// OpenOSFile opens a hydrated local blob directly with the requested OS flags
// (e.g. os.O_RDONLY or os.O_RDWR) without performing any SQLite write on the hot path.
func (m *Manager) OpenOSFile(ctx context.Context, itemID string, expectedQuickXorHash string, flags int) (*ReadHandle, error) {
	rec, err := m.store.GetBlob(ctx, itemID)
	if errors.Is(err, metadb.ErrNotFound) {
		return nil, ErrNotCached
	}
	if err != nil {
		return nil, err
	}
	return m.OpenOSFileWithRecord(ctx, *rec, expectedQuickXorHash, flags)
}

// OpenOSFileWithRecord opens a hydrated local blob using an already-loaded BlobRecord
// (skipping GetBlob), performing os.OpenFile outside m.mu so concurrent opens never
// serialize on filesystem syscalls while inUse refcounts still block concurrent eviction.
func (m *Manager) OpenOSFileWithRecord(ctx context.Context, rec metadb.BlobRecord, expectedQuickXorHash string, flags int) (*ReadHandle, error) {
	normExpected, err := NormalizeQuickXorHash(expectedQuickXorHash)
	if err != nil {
		return nil, err
	}
	if rec.State != metadb.BlobHydrated {
		return nil, ErrNotCached
	}
	if normExpected != "" && rec.QuickXorHash != "" && rec.QuickXorHash != normExpected {
		return nil, ErrNotCached
	}

	blobPath, err := m.layout.BlobPathForKey(rec.BlobKey)
	if err != nil {
		return nil, err
	}

	writable := (flags & (syscall.O_WRONLY | syscall.O_RDWR | syscall.O_APPEND | syscall.O_TRUNC | syscall.O_CREAT)) != 0
	blobKey := rec.BlobKey

	// Reserve inUse/writers refcounts BEFORE opening so eviction cannot unlink blobPath
	// while os.OpenFile runs unlocked.
	m.mu.Lock()
	m.inUse[blobKey]++
	if writable {
		itemID := m.resolveReboundItemIDLocked(rec.ItemID)
		prevBlobWriters := m.writers[blobKey]
		m.writers[blobKey] = prevBlobWriters + 1
		if prevID, exists := m.writerItemByBlob[blobKey]; exists && prevID != itemID && prevBlobWriters > 0 {
			if n := m.writerItems[prevID] - prevBlobWriters; n <= 0 {
				delete(m.writerItems, prevID)
			} else {
				m.writerItems[prevID] = n
			}
			m.writerItems[itemID] += prevBlobWriters
		}
		m.writerItemByBlob[blobKey] = itemID
		m.writerItems[itemID]++
		m.writeEpochs[blobKey]++
		delete(m.hashVerifiedKnown, blobKey)
	}
	flushNow := m.recordTouchLocked(rec.ItemID)
	m.mu.Unlock()

	f, err := os.OpenFile(blobPath, flags, 0o600)
	if err != nil {
		m.mu.Lock()
		m.inUse[blobKey]--
		if m.inUse[blobKey] <= 0 {
			delete(m.inUse, blobKey)
		}
		if writable {
			m.releaseWriterLocked(blobKey)
		}
		m.mu.Unlock()
		if errors.Is(err, os.ErrNotExist) {
			_ = m.store.DeleteBlob(ctx, rec.ItemID)
			return nil, ErrNotCached
		}
		return nil, err
	}

	m.mu.Lock()
	m.verifiedOnDisk[blobKey] = struct{}{}
	m.mu.Unlock()

	if flushNow {
		m.spawnAsyncTouchFlush()
	}

	return &ReadHandle{
		File:     f,
		blobKey:  blobKey,
		writable: writable,
		layout:   m.layout,
		mgr:      m,
	}, nil
}

// OpenLazyReadOnlyWithRecord returns a tracked read-only handle without calling
// os.OpenFile when rec.BlobKey has already been verified present on disk in this process.
// Eviction remains blocked by inUse while open; callers call MaterializeOSFile before Read.
func (m *Manager) OpenLazyReadOnlyWithRecord(ctx context.Context, rec metadb.BlobRecord, expectedQuickXorHash string) (*ReadHandle, error) {
	if rec.State != metadb.BlobHydrated {
		return nil, ErrNotCached
	}
	if expectedQuickXorHash != "" && rec.QuickXorHash != "" && !strings.EqualFold(rec.QuickXorHash, expectedQuickXorHash) {
		normExpected, err := NormalizeQuickXorHash(expectedQuickXorHash)
		if err != nil {
			return nil, err
		}
		if normExpected != "" && !strings.EqualFold(rec.QuickXorHash, normExpected) {
			return nil, ErrNotCached
		}
	}

	blobKey := rec.BlobKey
	m.mu.Lock()
	if _, ok := m.verifiedOnDisk[blobKey]; ok {
		m.inUse[blobKey]++
		flushNow := m.recordTouchLocked(rec.ItemID)
		m.mu.Unlock()
		if flushNow {
			m.spawnAsyncTouchFlush()
		}
		return &ReadHandle{
			blobKey:  blobKey,
			writable: false,
			layout:   m.layout,
			mgr:      m,
		}, nil
	}
	m.mu.Unlock()

	return m.OpenOSFileWithRecord(ctx, rec, expectedQuickXorHash, os.O_RDONLY)
}

// OpenRead opens a hydrated cached blob for reading. If expectedQuickXorHash is non-empty
// and differs from the cached blob's hash, OpenRead returns ErrNotCached so callers fetch fresh data.
func (m *Manager) OpenRead(ctx context.Context, itemID string, expectedQuickXorHash string) (*ReadHandle, error) {
	return m.OpenOSFile(ctx, itemID, expectedQuickXorHash, os.O_RDONLY)
}

func (m *Manager) releaseHandle(blobKey string, writable bool) {
	m.mu.Lock()
	m.inUse[blobKey]--
	if m.inUse[blobKey] <= 0 {
		delete(m.inUse, blobKey)
	}
	if writable {
		m.releaseWriterLocked(blobKey)
	}
	m.mu.Unlock()
}

func (m *Manager) recordVerifiedWriteLocked(blobKey string) {
	m.mu.Lock()
	m.verifiedOnDisk[blobKey] = struct{}{}
	m.writeEpochs[blobKey]++
	if m.writers[blobKey] == 0 {
		m.hashVerifiedEpoch[blobKey] = m.writeEpochs[blobKey]
		m.hashVerifiedKnown[blobKey] = true
	} else {
		delete(m.hashVerifiedKnown, blobKey)
	}
	m.mu.Unlock()
}

func (m *Manager) resolveReboundItemIDLocked(id string) string {
	cur := id
	for range 8 {
		next, ok := m.recentRebinds[cur]
		if !ok || next == "" || next == cur {
			break
		}
		cur = next
	}
	return cur
}

func (m *Manager) recordRecentRebindLocked(oldID, newID string) {
	if oldID == "" || newID == "" || oldID == newID {
		return
	}
	if _, exists := m.recentRebinds[oldID]; !exists {
		if len(m.recentRebindRing) >= maxRecentRebinds {
			evict := m.recentRebindRing[0]
			copy(m.recentRebindRing, m.recentRebindRing[1:])
			m.recentRebindRing[len(m.recentRebindRing)-1] = oldID
			delete(m.recentRebinds, evict)
		} else {
			m.recentRebindRing = append(m.recentRebindRing, oldID)
		}
	}
	m.recentRebinds[oldID] = newID
}

func (m *Manager) onItemIDRebound(oldID, newID string) {
	if oldID == "" || newID == "" || oldID == newID {
		return
	}
	m.mu.Lock()
	m.recordRecentRebindLocked(oldID, newID)
	if n := m.writerItems[oldID]; n > 0 {
		delete(m.writerItems, oldID)
		m.writerItems[newID] += n
		for blobKey, curID := range m.writerItemByBlob {
			if curID == oldID {
				m.writerItemByBlob[blobKey] = newID
			}
		}
	}
	m.mu.Unlock()
}

func (m *Manager) releaseWriterLocked(blobKey string) {
	m.writers[blobKey]--
	if curID := m.writerItemByBlob[blobKey]; curID != "" {
		m.writerItems[curID]--
		if m.writerItems[curID] <= 0 {
			delete(m.writerItems, curID)
		}
	}
	if m.writers[blobKey] <= 0 {
		delete(m.writers, blobKey)
		delete(m.writerItemByBlob, blobKey)
	}
	m.writeEpochs[blobKey]++
	delete(m.hashVerifiedKnown, blobKey)
}

// HasAnyOpenWriters reports in O(1) RAM whether any blob in the cache currently has an open writer.
func (m *Manager) HasAnyOpenWriters() bool {
	m.mu.Lock()
	any := len(m.writers) > 0
	m.mu.Unlock()
	return any
}

// HasOpenWriters reports whether any writable OS file handle is currently open for itemID.
// When the backing store exposes rebind hooks, lookups run in O(1) RAM with zero SQLite queries
// except during the brief window while an item_id rebind is actively committing.
func (m *Manager) HasOpenWriters(ctx context.Context, itemID string) bool {
	m.mu.Lock()
	if len(m.writers) == 0 {
		m.mu.Unlock()
		return false
	}
	if m.writerItems[itemID] > 0 {
		m.mu.Unlock()
		return true
	}
	if resolved := m.resolveReboundItemIDLocked(itemID); resolved != itemID && m.writerItems[resolved] > 0 {
		m.mu.Unlock()
		return true
	}
	obs := m.rebindObs
	m.mu.Unlock()

	if obs != nil && !obs.HasRebindInFlight() {
		return false
	}
	rec, err := m.store.GetBlob(ctx, itemID)
	if err != nil {
		return false
	}
	m.mu.Lock()
	w := m.writers[rec.BlobKey]
	m.mu.Unlock()
	return w > 0
}

// WasModifiedSince reports in O(1) RAM whether blobKey currently has an open writer
// or experienced any write/truncate/replace event since epoch was recorded.
func (m *Manager) WasModifiedSince(blobKey string, epoch uint64) bool {
	m.mu.Lock()
	modified := m.writers[blobKey] > 0 || m.writeEpochs[blobKey] != epoch
	m.mu.Unlock()
	return modified
}

// EnsureFreshBlobHash returns an up-to-date BlobRecord and its current writeEpoch,
// skipping full-file disk reads and SQLite writes whenever the stored QuickXorHash
// has already been verified at the current writeEpoch.
func (m *Manager) EnsureFreshBlobHash(ctx context.Context, itemID string) (*metadb.BlobRecord, uint64, error) {
	if rec, err := m.store.GetBlob(ctx, itemID); err == nil && rec.State == metadb.BlobHydrated && rec.QuickXorHash != "" {
		m.mu.Lock()
		ep := m.writeEpochs[rec.BlobKey]
		fresh := m.writers[rec.BlobKey] == 0 && m.hashVerifiedKnown[rec.BlobKey] && m.hashVerifiedEpoch[rec.BlobKey] == ep
		m.mu.Unlock()
		if fresh {
			if blobPath, pErr := m.layout.BlobPathForKey(rec.BlobKey); pErr == nil {
				if st, stErr := os.Stat(blobPath); stErr == nil && st.Size() == rec.DiskSize {
					return rec, ep, nil
				}
			}
		}
	}
	return m.refreshBlobHashWithEpoch(ctx, itemID)
}

// RefreshBlobHash recomputes the QuickXorHash and disk size of itemID's local blob
// and updates its BlobRecord in SQLite.
func (m *Manager) RefreshBlobHash(ctx context.Context, itemID string) (*metadb.BlobRecord, error) {
	rec, _, err := m.refreshBlobHashWithEpoch(ctx, itemID)
	return rec, err
}

func (m *Manager) refreshBlobHashWithEpoch(ctx context.Context, itemID string) (*metadb.BlobRecord, uint64, error) {
	fh, err := m.OpenRead(ctx, itemID, "")
	if err != nil {
		return nil, 0, err
	}
	defer fh.Close()

	blobKey := fh.BlobKey()
	m.mu.Lock()
	startEp := m.writeEpochs[blobKey]
	hadWriters := m.writers[blobKey] > 0
	m.mu.Unlock()

	gotHash, gotSize, err := ComputeQuickXorHash(fh)
	if err != nil {
		return nil, 0, err
	}
	now := time.Now().UTC()
	rec := metadb.BlobRecord{
		ItemID:       itemID,
		BlobKey:      blobKey,
		DiskSize:     gotSize,
		QuickXorHash: gotHash,
		State:        metadb.BlobHydrated,
		LastAccess:   now,
		UpdatedAt:    now,
	}
	if err := m.store.UpsertBlob(ctx, rec); err != nil {
		return nil, 0, err
	}

	m.mu.Lock()
	if !hadWriters && m.writers[blobKey] == 0 && m.writeEpochs[blobKey] == startEp {
		m.hashVerifiedEpoch[blobKey] = startEp
		m.hashVerifiedKnown[blobKey] = true
	}
	m.mu.Unlock()

	return &rec, startEp, nil
}

// CloneBlob duplicates an existing local blob from srcItemID into dstItemID
// (used to preserve local uncommitted edits into a conflict file without data loss).
func (m *Manager) CloneBlob(ctx context.Context, srcItemID, dstItemID string) (*metadb.BlobRecord, error) {
	fh, err := m.OpenRead(ctx, srcItemID, "")
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	return m.PutStream(ctx, dstItemID, fh, -1, "")
}

// TransferBlob atomically re-attaches srcItemID's local blob record to dstItemID
// without copying or re-downloading bytes, after verifying expectedQuickXorHash
// when non-empty. It intentionally skips synchronous LRU eviction so a freshly
// restored file larger than maxCacheBytes is not immediately dropped.
func (m *Manager) TransferBlob(ctx context.Context, srcItemID, dstItemID, expectedQuickXorHash string) (*metadb.BlobRecord, error) {
	if srcItemID == "" || dstItemID == "" {
		return nil, ErrEmptyItemID
	}
	normExpected, err := NormalizeQuickXorHash(expectedQuickXorHash)
	if err != nil {
		return nil, err
	}
	rec, _, err := m.EnsureFreshBlobHash(ctx, srcItemID)
	if err != nil {
		return nil, err
	}
	if normExpected != "" && !strings.EqualFold(rec.QuickXorHash, normExpected) {
		return nil, fmt.Errorf("%w: got %s, expected %s", ErrHashMismatch, rec.QuickXorHash, normExpected)
	}
	if srcItemID == dstItemID {
		return rec, nil
	}
	// Remove any distinct destination blob first so replacing the row does not orphan its .blob file.
	if oldDst, gErr := m.store.GetBlob(ctx, dstItemID); gErr == nil && oldDst != nil && oldDst.BlobKey != rec.BlobKey {
		_ = m.RemoveBlob(ctx, dstItemID)
	}
	if err := m.store.MoveBlob(ctx, srcItemID, dstItemID); err != nil {
		return nil, err
	}
	out := *rec
	out.ItemID = dstItemID
	return &out, nil
}

// HasValidBlob checks whether itemID is currently hydrated on disk with matching hash
// without mutating its LRU access timestamp.
func (m *Manager) HasValidBlob(ctx context.Context, itemID string, expectedQuickXorHash string) bool {
	normExpected, err := NormalizeQuickXorHash(expectedQuickXorHash)
	if err != nil {
		return false
	}
	rec, err := m.store.GetBlob(ctx, itemID)
	if err != nil || rec.State != metadb.BlobHydrated {
		return false
	}
	if normExpected != "" && rec.QuickXorHash != "" && rec.QuickXorHash != normExpected {
		return false
	}
	blobPath, err := m.layout.BlobPathForKey(rec.BlobKey)
	if err != nil {
		return false
	}
	st, err := os.Stat(blobPath)
	return err == nil && st.Size() == rec.DiskSize
}

// EnforceQuota evicts unpinned, clean, non-open blobs in LRU order until unpinned
// disk usage is at or below maxCacheBytes. All pinned blobs sit on top of the cap;
// pinned, dirty, local-only, and root-owned items are strictly immune.
func (m *Manager) EnforceQuota(ctx context.Context) (freedBytes int64, err error) {
	m.quotaMu.Lock()
	defer m.quotaMu.Unlock()
	return m.enforceQuotaLocked(ctx, "", false)
}

// EnforceQuotaBestEffort evicts unpinned, clean, non-open blobs in LRU order while
// excluding excludeItemID and honoring the zero-free backoff window.
func (m *Manager) EnforceQuotaBestEffort(ctx context.Context, excludeItemID string) (freedBytes int64, err error) {
	m.quotaMu.Lock()
	defer m.quotaMu.Unlock()
	return m.enforceQuotaLocked(ctx, excludeItemID, true)
}

func (m *Manager) enforceQuotaLocked(ctx context.Context, excludeItemID string, bestEffort bool) (freedBytes int64, err error) {
	if m.maxCacheBytes <= 0 {
		return 0, nil
	}

	stats, err := m.store.GetCacheStats(ctx)
	if err != nil {
		return 0, err
	}
	if stats.UnpinnedBytes <= m.maxCacheBytes {
		m.lastZeroFreeAt = time.Time{}
		return 0, nil
	}
	if stats.UnpinnedBytes <= stats.UnpinnedProtectedBytes {
		return 0, nil
	}
	if bestEffort && !m.lastZeroFreeAt.IsZero() && time.Since(m.lastZeroFreeAt) < 5*time.Second {
		return 0, nil
	}

	// Only flush buffered LRU timestamps when eviction is actually needed.
	_ = m.FlushTouches(ctx)

	needToFree := stats.UnpinnedBytes - m.maxCacheBytes
	candidates, err := m.store.ListEvictableBlobsLRU(ctx)
	if err != nil {
		return 0, err
	}

	skippedExcluded := false
	for _, cand := range candidates {
		if freedBytes >= needToFree {
			break
		}
		if excludeItemID != "" && cand.ItemID == excludeItemID {
			skippedExcluded = true
			continue
		}
		// Defense-in-depth double check: never evict a pinned or dirty item!
		pinned, err := m.store.IsItemPinned(ctx, cand.ItemID)
		if err != nil || pinned {
			continue
		}
		if entry, eErr := m.store.GetByID(ctx, cand.ItemID); eErr == nil && entry.IsDirty() {
			continue
		}

		removedSize, err := m.evictSingleIfUnused(ctx, cand)
		if errors.Is(err, ErrBlobInUse) {
			continue
		}
		if err != nil {
			return freedBytes, err
		}
		freedBytes += removedSize
	}
	if freedBytes > 0 {
		m.lastZeroFreeAt = time.Time{}
	} else if bestEffort && !skippedExcluded {
		m.lastZeroFreeAt = time.Now()
	}
	return freedBytes, nil
}

// RemoveBlob deletes the cached blob and its index record for itemID without any
// pin or dirty check (used when a file is explicitly unlinked/deleted).
func (m *Manager) RemoveBlob(ctx context.Context, itemID string) error {
	rec, err := m.store.GetBlob(ctx, itemID)
	if errors.Is(err, metadb.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = m.evictSingleIfUnused(ctx, *rec)
	return err
}

// RemoveBlobRecord removes a known blob record from disk and metadb without
// issuing a redundant GetBlob lookup first, preserving inUse eviction immunity.
func (m *Manager) RemoveBlobRecord(ctx context.Context, rec metadb.BlobRecord) error {
	_, err := m.evictSingleIfUnused(ctx, rec)
	return err
}

// SetBlobOwner updates the OS file ownership of a cached blob on disk when running as root
// (os.Geteuid() == 0) so local cache permissions align with FUSE ownership.
func (m *Manager) SetBlobOwner(ctx context.Context, itemID string, uid, gid uint32) error {
	if os.Geteuid() != 0 || itemID == "" {
		return nil
	}
	_, blobPath, _, err := m.resolveKeyAndPath(ctx, itemID)
	if err != nil {
		return err
	}
	if err := os.Chown(blobPath, int(uid), int(gid)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// EvictPath immediately frees local cached blobs under relPath.
// If any targeted file is currently pinned or has unsynced dirty edits, it returns
// ErrPinned or ErrDirty without deleting protected data.
func (m *Manager) EvictPath(ctx context.Context, relPath string) (freedBytes int64, err error) {
	entries, err := m.store.ListSubtree(ctx, relPath)
	if err != nil {
		return 0, err
	}
	if len(entries) == 0 {
		if single, err := m.store.GetByPath(ctx, relPath); err == nil && !single.IsDir {
			entries = []metadb.Entry{*single}
		}
	}

	// Pre-flight check: refuse to evict pinned, dirty, or root-owned files!
	for _, e := range entries {
		if e.IsDir {
			continue
		}
		if e.IsDirty() || m.isEntryRootOwned(ctx, e) {
			return 0, fmt.Errorf("%w: %s", ErrDirty, e.Path)
		}
		direct, inherited, err := m.store.IsPinned(ctx, e.Path)
		if err != nil {
			return 0, err
		}
		if direct || inherited {
			return 0, fmt.Errorf("%w: %s", ErrPinned, e.Path)
		}
	}

	for _, e := range entries {
		if e.IsDir || strings.HasPrefix(e.ItemID, LocalItemPrefix) || strings.HasPrefix(e.ItemID, PendingItemPrefix) {
			continue
		}
		rec, err := m.store.GetBlob(ctx, e.ItemID)
		if errors.Is(err, metadb.ErrNotFound) {
			continue
		}
		if err != nil {
			return freedBytes, err
		}
		n, err := m.evictSingleIfUnused(ctx, *rec)
		if err != nil {
			return freedBytes, err
		}
		freedBytes += n
	}
	return freedBytes, nil
}

func (m *Manager) evictSingleIfUnused(ctx context.Context, rec metadb.BlobRecord) (int64, error) {
	blobPath, err := m.layout.BlobPathForKey(rec.BlobKey)
	if err != nil {
		return 0, err
	}

	m.mu.Lock()
	if m.inUse[rec.BlobKey] > 0 {
		m.mu.Unlock()
		return 0, ErrBlobInUse
	}
	delete(m.pendingTouches, rec.ItemID)
	delete(m.verifiedOnDisk, rec.BlobKey)
	delete(m.writeEpochs, rec.BlobKey)
	delete(m.hashVerifiedEpoch, rec.BlobKey)
	delete(m.hashVerifiedKnown, rec.BlobKey)
	if err := os.Remove(blobPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		m.mu.Unlock()
		return 0, err
	}
	m.mu.Unlock()

	if err := m.store.DeleteBlob(ctx, rec.ItemID); err != nil {
		return 0, err
	}
	return rec.DiskSize, nil
}

// HydratePinned downloads all pinned files that are not yet cached (or whose cached
// QuickXorHash is outdated compared to metadb) using DefaultHydrateWorkers parallel
// workers. Dirty local files are never overwritten by hydration.
func (m *Manager) HydratePinned(ctx context.Context, fetchFn FetchFunc) (hydratedCount int, err error) {
	return m.HydratePinnedConcurrent(ctx, DefaultHydrateWorkers, fetchFn)
}

// HydratePinnedConcurrent downloads uncached or outdated pinned files across up to
// workers parallel goroutines with per-item deduplication across overlapping calls.
// Dirty local files are never overwritten by hydration.
func (m *Manager) HydratePinnedConcurrent(ctx context.Context, workers int, fetchFn FetchFunc) (hydratedCount int, err error) {
	if fetchFn == nil {
		return 0, errors.New("blobcache: fetchFn is required for HydratePinned")
	}
	if workers <= 0 {
		workers = DefaultHydrateWorkers
	}
	if pendingCount, err := m.store.CountPendingPinnedFiles(ctx); err == nil && pendingCount == 0 {
		return 0, nil
	}
	pending, err := m.store.ListPendingPinnedFiles(ctx)
	if err != nil {
		return 0, err
	}
	var skipFn func(metadb.Entry) bool
	if p := m.pinSkipFn.Load(); p != nil {
		skipFn = *p
	}
	if skipFn != nil && len(pending) > 0 {
		filtered := pending[:0]
		for _, e := range pending {
			if !skipFn(e) {
				filtered = append(filtered, e)
			}
		}
		pending = filtered
	}
	if len(pending) == 0 {
		return 0, nil
	}

	workerCount := min(workers, len(pending))
	workCtx, workCancel := context.WithCancel(ctx)
	defer workCancel()

	var (
		nextIdx  atomic.Int64
		hydrated atomic.Int64
		errMu    sync.Mutex
		errs     []error
		offline  bool
		wg       sync.WaitGroup
	)

	recordErr := func(e error, isOffline bool) {
		errMu.Lock()
		if isOffline {
			if !offline {
				offline = true
				errs = append(errs, e)
			}
		} else {
			errs = append(errs, e)
		}
		errMu.Unlock()
	}

	for range workerCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(pending) {
					return
				}
				entry := pending[idx]

				// Deduplicate concurrent hydration of the same itemID across workers & overlapping calls.
				m.mu.Lock()
				if _, busy := m.hydrating[entry.ItemID]; busy {
					m.mu.Unlock()
					continue
				}
				m.hydrating[entry.ItemID] = struct{}{}
				m.mu.Unlock()

				func() {
					defer func() {
						m.mu.Lock()
						delete(m.hydrating, entry.ItemID)
						m.mu.Unlock()
					}()

					if fresh, fErr := m.store.GetByID(workCtx, entry.ItemID); fErr == nil && fresh != nil {
						if fresh.IsDir || fresh.IsDirty() || strings.HasPrefix(fresh.ItemID, LocalItemPrefix) || strings.HasPrefix(fresh.ItemID, PendingItemPrefix) {
							return
						}
						if skipFn != nil && skipFn(*fresh) {
							return
						}
						entry = *fresh
					} else if errors.Is(fErr, metadb.ErrNotFound) {
						return
					}
					if m.HasValidBlob(workCtx, entry.ItemID, entry.QuickXorHash) {
						return
					}

					rc, fErr := fetchFn(workCtx, entry)
					if fErr != nil {
						if errors.Is(fErr, syscall.ENETUNREACH) {
							recordErr(fmt.Errorf("hydrate %q: %w", entry.Path, fErr), true)
							workCancel()
							return
						}
						if workCtx.Err() == nil {
							recordErr(fmt.Errorf("hydrate %q: %w", entry.Path, fErr), false)
						}
						return
					}
					_, putErr := m.PutStream(workCtx, entry.ItemID, rc, entry.Size, entry.QuickXorHash)
					_ = rc.Close()
					if putErr != nil {
						if workCtx.Err() == nil {
							recordErr(fmt.Errorf("hydrate commit %q: %w", entry.Path, putErr), false)
						}
						return
					}
					hydrated.Add(1)
				}()
			}
		}()
	}

	wg.Wait()
	if err := ctx.Err(); err != nil {
		errs = append(errs, err)
	}
	return int(hydrated.Load()), errors.Join(errs...)
}

// Dump exports the directory tree rooted at sourcePath into plain, human-readable
// files under targetDir. Hydrated local blobs (including uncommitted offline edits)
// are copied directly at disk speed; uncached files are fetched via fetchFn unless
// offlineOnly is true.
func (m *Manager) Dump(ctx context.Context, sourcePath, targetDir string, offlineOnly bool, fetchFn FetchFunc) (DumpStats, error) {
	var stats DumpStats
	sourceCanonical := metadb.NormalizePath(sourcePath)

	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return stats, fmt.Errorf("blobcache: create dump target: %w", err)
	}

	entries, err := m.store.ListSubtree(ctx, sourceCanonical)
	if err != nil {
		return stats, err
	}

	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		if strings.EqualFold(entry.Name, ".odmnt.perm") {
			continue
		}

		rel := entry.Path
		if sourceCanonical != "" {
			if strings.EqualFold(entry.Path, sourceCanonical) {
				if entry.IsDir {
					continue
				}
				rel = entry.Name
			} else if len(entry.Path) > len(sourceCanonical)+1 {
				rel = entry.Path[len(sourceCanonical)+1:]
			}
		}
		destPath := filepath.Join(targetDir, filepath.FromSlash(rel))

		if entry.IsDir {
			dirMode := os.FileMode(0o755)
			if mPerm, explicit := entry.ExplicitMode(); explicit {
				dirMode = os.FileMode(mPerm)
			}
			if err := os.MkdirAll(destPath, dirMode); err != nil {
				return stats, err
			}
			continue
		}

		if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
			return stats, err
		}

		fileMode := os.FileMode(0o644)
		if mPerm, explicit := entry.ExplicitMode(); explicit {
			fileMode = os.FileMode(mPerm)
		}

		if entry.Kind() == metadb.KindSocket {
			stats.FilesSkipped++
			continue
		}
		if entry.Kind() == metadb.KindFIFO {
			_ = os.Remove(destPath)
			if err := syscall.Mkfifo(destPath, uint32(fileMode&0o777)); err != nil {
				return stats, fmt.Errorf("dump mkfifo %q: %w", entry.Path, err)
			}
			_ = os.Chmod(destPath, fileMode&0o777)
			if !entry.ModTime.IsZero() {
				_ = os.Chtimes(destPath, entry.ModTime, entry.ModTime)
			}
			stats.FilesFromCache++
			continue
		}

		expectedHash := entry.QuickXorHash
		if entry.IsDirty() {
			expectedHash = ""
		}

		// Fast path: export directly from local opaque blob cache.
		if fh, err := m.OpenRead(ctx, entry.ItemID, expectedHash); err == nil {
			n, copyErr := writeFileAtomic(destPath, fh, entry.ModTime, fileMode)
			_ = fh.Close()
			if copyErr != nil {
				return stats, copyErr
			}
			stats.FilesFromCache++
			stats.BytesWritten += n
			continue
		}

		if offlineOnly || fetchFn == nil {
			stats.FilesSkipped++
			continue
		}

		rc, err := fetchFn(ctx, entry)
		if err != nil {
			return stats, fmt.Errorf("dump fetch %q: %w", entry.Path, err)
		}
		n, copyErr := writeFileAtomic(destPath, rc, entry.ModTime, fileMode)
		_ = rc.Close()
		if copyErr != nil {
			return stats, copyErr
		}
		stats.FilesFromRemote++
		stats.BytesWritten += n
	}

	return stats, nil
}

func (m *Manager) isEntryRootOwned(ctx context.Context, e metadb.Entry) bool {
	owner := strings.ToLower(strings.TrimSpace(e.PermOwner))
	if owner == "root" || owner == "0" {
		return true
	}
	if owner != "" {
		return false
	}
	ancs := metadb.AncestorPaths(e.Path)
	for i := len(ancs) - 1; i >= 0; i-- {
		anc, err := m.store.GetByPath(ctx, ancs[i])
		if err != nil || anc == nil {
			continue
		}
		ao := strings.ToLower(strings.TrimSpace(anc.PermOwner))
		if ao == "" {
			continue
		}
		return ao == "root" || ao == "0"
	}
	return false
}

func writeFileAtomic(destPath string, r io.Reader, modTime time.Time, mode os.FileMode) (int64, error) {
	tmp, err := os.CreateTemp(filepath.Dir(destPath), ".odmnt-dump-*.tmp")
	if err != nil {
		return 0, err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		_ = tmp.Close()
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()

	n, err := io.Copy(tmp, r)
	if err != nil {
		return n, err
	}
	if err := tmp.Close(); err != nil {
		return n, err
	}
	if err := os.Chmod(tmpName, mode); err != nil {
		return n, err
	}
	if !modTime.IsZero() {
		_ = os.Chtimes(tmpName, modTime, modTime)
	}
	if err := os.Rename(tmpName, destPath); err != nil {
		return n, err
	}
	ok = true
	return n, nil
}
