// Package metadb persists the OneDrive directory tree, pin rules, local blob
// index, sync queue state, tombstones, conflicts, and Microsoft Graph delta token
// in a pure-Go SQLite (WAL) database.
package metadb

import (
	"context"
	"errors"
	"path"
	"strings"
	"time"
)

var (
	// ErrNotFound is returned when an entry or blob record does not exist in SQLite.
	ErrNotFound = errors.New("metadb: not found")
	// ErrItemIDConflict is returned when RebindItemID would collide with another dirty entry.
	ErrItemIDConflict = errors.New("metadb: item ID conflict with another dirty entry")
)

// StateKeyDeltaNextLink stores the in-progress Graph /delta @odata.nextLink cursor during an initial/full resync.
const StateKeyDeltaNextLink = "delta_next_link"

// BlobState represents the local cache lifecycle state of an item's blob.
type BlobState string

const (
	BlobHydrated    BlobState = "hydrated"
	BlobDownloading BlobState = "downloading"
	BlobStale       BlobState = "stale"
)

// SyncState describes whether an entry matches OneDrive or has pending local mutations.
type SyncState string

const (
	SyncClean        SyncState = "clean"
	SyncDirtyNew     SyncState = "dirty_new"     // Created locally, not yet created/uploaded on OneDrive
	SyncDirtyContent SyncState = "dirty_content" // Existing remote file modified locally
	SyncDirtyMeta    SyncState = "dirty_meta"    // Renamed/moved or mtime changed locally without content rewrite
)

// NormalizeSyncState returns SyncClean for empty values.
func NormalizeSyncState(st SyncState) SyncState {
	switch st {
	case SyncDirtyNew, SyncDirtyContent, SyncDirtyMeta:
		return st
	default:
		return SyncClean
	}
}

// PermModeExplicitBit marks Entry.PermMode as explicitly set (rather than 0 = inherited),
// allowing explicit mode 0000 (encoded as 0x1000) to be distinguished from inherited 0.
const PermModeExplicitBit uint32 = 0x1000

const (
	// PermModeKindShift is the bit offset of the 2-bit SpecialKind field in Entry.PermMode.
	PermModeKindShift = 13
	// PermModeKindMask selects the 2-bit SpecialKind field in Entry.PermMode.
	PermModeKindMask uint32 = 0x3 << PermModeKindShift
)

// SpecialKind identifies a non-regular POSIX special file kind stored in Entry.PermMode.
type SpecialKind uint8

const (
	KindRegular SpecialKind = 0
	KindFIFO    SpecialKind = 1
	KindSocket  SpecialKind = 2
)

// KindOfPermMode extracts the SpecialKind encoded in a raw Entry.PermMode value.
func KindOfPermMode(raw uint32) SpecialKind {
	return SpecialKind((raw & PermModeKindMask) >> PermModeKindShift)
}

// WithSpecialKind returns raw with its special-file kind bits set to kind.
func WithSpecialKind(raw uint32, kind SpecialKind) uint32 {
	return (raw &^ PermModeKindMask) | ((uint32(kind) & 0x3) << PermModeKindShift)
}

// EncodeExplicitPermMode encodes a 9-bit POSIX mode (0000..0777) as an explicit PermMode value.
func EncodeExplicitPermMode(mode uint32) uint32 {
	return PermModeExplicitBit | (mode & 0o777)
}

// DecodeExplicitPermMode returns (mode & 0777, true) if raw encodes an explicit mode override,
// or (0, false) when only kind bits or 0 are set (inherit mode from parent directory).
func DecodeExplicitPermMode(raw uint32) (mode uint32, explicit bool) {
	base := raw &^ PermModeKindMask
	if base == 0 {
		return 0, false
	}
	return base & 0o777, true
}

// Entry represents a cached directory or file node in OneDrive.
// Paths use slash separators without leading or trailing slashes ("" is root).
type Entry struct {
	ItemID        string
	ParentID      string
	Path          string
	RemotePath    string // Actual OneDrive path (equals Path unless disambiguated by .odmnt-case-<6hex>)
	Name          string
	IsDir         bool
	Size          int64
	ModTime       time.Time
	QuickXorHash  string // Normalized 40-char lowercase hex when present
	ETag          string
	SyncState     SyncState
	RemoteHash    string // Last confirmed OneDrive QuickXorHash
	RemoteSize    int64  // Last confirmed OneDrive byte size
	OrigPath      string // Original remote path prior to a pending local move/rename
	Generation    int64  // Monotonic generation counter for delete/recreate disambiguation
	PermMode      uint32 // 0 = inherit from parent; otherwise PermModeExplicitBit | (mode & 0777)
	PermOwner     string // "" = inherit from parent; otherwise explicit owner username (or numeric UID)
	PermGroup     string // "" = inherit from parent; otherwise explicit group name (or numeric GID)
	PermUpdatedNs int64  // LWW Unix nanosecond timestamp of last permission/ownership rule update
}

// EffectiveRemotePath returns the OneDrive path for e (falling back to Path).
func (e Entry) EffectiveRemotePath() string {
	if e.RemotePath != "" {
		return e.RemotePath
	}
	return e.Path
}

// ExplicitMode decodes Entry.PermMode into (mode & 0777, true) when an explicit override is set.
func (e Entry) ExplicitMode() (uint32, bool) {
	return DecodeExplicitPermMode(e.PermMode)
}

// Kind extracts the POSIX SpecialKind encoded in Entry.PermMode.
func (e Entry) Kind() SpecialKind {
	return KindOfPermMode(e.PermMode)
}

// IsDirty reports whether e has uncommitted local changes awaiting OneDrive sync.
func (e Entry) IsDirty() bool {
	return NormalizeSyncState(e.SyncState) != SyncClean
}

// Tombstone tracks a deleted remote file or directory awaiting remote removal.
// Deleting an ancestor directory coalesces all descendant tombstones into a single
// directory tombstone so OneDrive deletes the whole subtree in one request.
type Tombstone struct {
	ItemID     string
	ParentID   string
	RemotePath string
	IsDir      bool
	Generation int64
	DeletedAt  time.Time
}

// TombstoneBarrier describes whether an entry is unaffected by pending remote deletions,
// invalidated by a newer ancestor deletion, or waiting for an older tombstone at the
// same/ancestor path to be purged before syncing its recreated generation.
type TombstoneBarrier int

const (
	TombstoneNone TombstoneBarrier = iota
	TombstoneAbortedByNewerDelete
	TombstoneWaitForOlderPurge
)

// ConflictRecord tracks an unresolved sync conflict where a file was modified both
// locally while offline/dirty and remotely on OneDrive.
type ConflictRecord struct {
	ID           string
	OriginalPath string
	ConflictPath string
	RemoteItemID string
	DetectedAt   time.Time
}

// PinRule represents an explicit pin rule set by the user via odmnt or the Web UI.
type PinRule struct {
	Path      string
	Recursive bool
	PinnedAt  time.Time
}

// RemoteTrashRecord links a local placeholder in .Trash-<uid>/files/... to an
// uncached item soft-deleted into OneDrive's recycle bin, tracking its retention window.
type RemoteTrashRecord struct {
	LocalItemID  string
	RemoteItemID string
	RemotePath   string
	IsDir        bool
	TrashedAt    time.Time
	ExpiresAt    time.Time
}

// BlobRecord tracks a locally cached opaque blob file on disk.
type BlobRecord struct {
	ItemID       string
	BlobKey      string
	DiskSize     int64
	QuickXorHash string
	State        BlobState
	LastAccess   time.Time
	UpdatedAt    time.Time
}

// CacheStats summarizes local blob disk usage.
type CacheStats struct {
	TotalBytes             int64 // Total disk bytes of all hydrated/stale blobs
	PinnedBytes            int64 // Blobs covered by a pin rule (excluded from LRU cap)
	UnpinnedBytes          int64 // TotalBytes - PinnedBytes (counted against LRU cap, incl. dirty & local)
	DirtyBytes             int64 // Total dirty bytes (pinned + unpinned)
	UnpinnedProtectedBytes int64 // Non-evictable unpinned bytes (dirty, local:*, pending:*, root-owned)
	BlobCount              int
}

// PermOverride holds the minimal per-path permission override fields loaded into pinfs's RAM map.
type PermOverride struct {
	PathLower     string
	IsDir         bool
	PermMode      uint32
	PermOwner     string
	PermGroup     string
	PermUpdatedNs int64
}

// Store defines the persistence contract required by pinfs, blobcache, mount, and syncer.
type Store interface {
	// Tree metadata operations
	GetByPath(ctx context.Context, relPath string) (*Entry, error)
	GetByRemotePath(ctx context.Context, remotePath string) (*Entry, error)
	LookupChild(ctx context.Context, childPath, linkPath string) (direct *Entry, link *Entry, err error)
	GetByID(ctx context.Context, itemID string) (*Entry, error)
	GetEntryWithBlobByID(ctx context.Context, itemID string) (*Entry, *BlobRecord, error)
	ListChildren(ctx context.Context, dirPath string) ([]Entry, error)
	ListChildrenWithBlobs(ctx context.Context, dirPath string, linkSuffix string) ([]Entry, error)
	ListSubtree(ctx context.Context, rootPath string) ([]Entry, error)
	UpsertEntries(ctx context.Context, entries []Entry) error
	// CreateEntryWithBlob inserts a new entry and its initial blob record in one atomic SQLite transaction.
	CreateEntryWithBlob(ctx context.Context, entry Entry, blob BlobRecord) error
	UpdateEntrySize(ctx context.Context, itemID string, size int64, markDirtyContent bool) error
	UpdateEntryModTime(ctx context.Context, itemID string, modTime time.Time, allowDirtyMeta bool) (*Entry, error)
	UpdateEntryPermissions(ctx context.Context, itemID string, permMode uint32, permOwner, permGroup string, updatedAtNs int64) (*Entry, error)
	ListPermissionOverrides(ctx context.Context) ([]PermOverride, error)
	ListIgnoreFiles(ctx context.Context) ([]Entry, error)
	FinalizeWriterClose(ctx context.Context, itemID string, size int64, writeModTime time.Time, updateModTime bool, isLocalOnly bool) (*Entry, error)
	MarkEntryTruncated(ctx context.Context, itemID string, modTime time.Time, emptyQuickXorHash string, bumpGeneration bool) (*Entry, error)
	MarkEntryDirtyContent(ctx context.Context, itemID string) error
	RecordHydratedRemoteMeta(ctx context.Context, itemID string, size int64, quickXorHash string, markDirtyContent bool) (*Entry, error)
	RenameEntry(ctx context.Context, itemID, newParentID, newPath string) (*Entry, error)
	RenameEntryAtomic(ctx context.Context, itemID, newParentID, newPath string, suppressDisplacedTombstone bool) (moved *Entry, displaced *Entry, tombCreated bool, err error)
	MarkEntrySyncedClean(ctx context.Context, itemID string, expectedGen int64, expectedSyncState SyncState, expectedModTime time.Time, size int64, quickXorHash string) (bool, error)
	PromoteEntryToDirtyNew(ctx context.Context, itemID string, expectedGen int64) (bool, error)
	DeleteByID(ctx context.Context, itemID string) error
	NextGeneration(ctx context.Context) (int64, error)

	// Dirty writeback, ID rebinding & hierarchical tombstones
	ListDirtyEntries(ctx context.Context) ([]Entry, error)
	ListDirtyDirectories(ctx context.Context) ([]Entry, error)
	ListDirtyFilesPage(ctx context.Context, afterPathLower string, limit int) ([]Entry, error)
	ListPendingMoveBlockers(ctx context.Context, targetPath string, excludeItemID string) ([]Entry, error)
	ListPendingMovesUnder(ctx context.Context, remotePath string, isDir bool) ([]Entry, error)
	UpdateEntryOrigPath(ctx context.Context, itemID string, expectedOrigPath, newOrigPath string) error
	CountPendingMutations(ctx context.Context, excludeItemIDs []string) (int, error)
	RebindItemID(ctx context.Context, oldItemID string, updated Entry) error
	DeleteAndTombstone(ctx context.Context, itemID string) error
	ListTombstones(ctx context.Context) ([]Tombstone, error)
	DeleteTombstone(ctx context.Context, itemID string) error
	HasTombstoneAncestor(ctx context.Context, remotePath string, parentID string) (bool, error)
	HasPendingTombstoneForID(ctx context.Context, itemID string) (bool, error)
	CheckTombstoneBarrier(ctx context.Context, entryPath string, parentID string, entryGeneration int64) (TombstoneBarrier, error)

	// Sync conflict tracking
	RecordConflict(ctx context.Context, rec ConflictRecord) error
	ListConflicts(ctx context.Context) ([]ConflictRecord, error)
	ResolveConflict(ctx context.Context, id string) error

	// Remote recycle-bin trash reference & retention tracking
	UpsertRemoteTrash(ctx context.Context, rec RemoteTrashRecord) error
	GetRemoteTrash(ctx context.Context, localItemID string) (*RemoteTrashRecord, error)
	GetRemoteTrashByRemoteID(ctx context.Context, remoteItemID string) (*RemoteTrashRecord, error)
	DeleteRemoteTrash(ctx context.Context, localItemID string) error
	ListExpiredRemoteTrash(ctx context.Context, now time.Time) ([]RemoteTrashRecord, error)
	CountRemoteTrash(ctx context.Context) (int, error)

	// Pinning & pin inheritance operations
	SetPin(ctx context.Context, relPath string, recursive bool) error
	RemovePin(ctx context.Context, relPath string) error
	IsPinned(ctx context.Context, relPath string) (direct bool, inherited bool, err error)
	IsItemPinned(ctx context.Context, itemID string) (bool, error)
	ListPins(ctx context.Context) ([]PinRule, error)
	ListPinnedFiles(ctx context.Context) ([]Entry, error)
	ListPendingPinnedFiles(ctx context.Context) ([]Entry, error)
	CountPendingPinnedFiles(ctx context.Context) (int, error)

	// Opaque blob index & LRU support
	GetBlob(ctx context.Context, itemID string) (*BlobRecord, error)
	UpsertBlob(ctx context.Context, rec BlobRecord) error
	MoveBlob(ctx context.Context, oldItemID, newItemID string) error
	TouchBlob(ctx context.Context, itemID string, accessedAt time.Time) error
	TouchBlobsBatch(ctx context.Context, touches map[string]time.Time) error
	DeleteBlob(ctx context.Context, itemID string) error
	GetCacheStats(ctx context.Context) (CacheStats, error)
	ListEvictableBlobsLRU(ctx context.Context) ([]BlobRecord, error)

	// Sync state (delta_token, drive_id, root_item_id, last_sync)
	GetState(ctx context.Context, key string) (string, error)
	SetState(ctx context.Context, key, value string) error
	GetDeltaToken(ctx context.Context) (string, error)
	SetDeltaToken(ctx context.Context, token string) error

	Close() error
}

// isCanonicalPath reports whether p is already normalized (no leading/trailing '/',
// no backslashes, CRLF, double slashes, or '.' / '..' path segments).
func isCanonicalPath(p string) bool {
	if p == "" || p[0] == '/' || p[len(p)-1] == '/' {
		return false
	}
	for i := range len(p) {
		c := p[i]
		if c == '\\' || c == '\r' || c == '\n' {
			return false
		}
		if c == '/' && p[i-1] == '/' {
			return false
		}
		if c == '.' && (i == 0 || p[i-1] == '/') {
			if i+1 == len(p) || p[i+1] == '/' {
				return false
			}
			if p[i+1] == '.' && (i+2 == len(p) || p[i+2] == '/') {
				return false
			}
		}
	}
	return true
}

// NormalizePath converts arbitrary user/VFS relative or slash-prefixed paths
// into canonical ODmount paths ("" for root, "a/b/c" without leading/trailing "/").
// Leading and trailing spaces inside segment names (valid in POSIX, e.g. " LeadingSpace")
// are strictly preserved.
func NormalizePath(p string) string {
	if p == "" || p == "/" || p == "." {
		return ""
	}
	if isCanonicalPath(p) {
		return p
	}
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.Trim(p, "\r\n")
	if p == "" || p == "/" || p == "." {
		return ""
	}
	cleaned := path.Clean("/" + p)
	cleaned = strings.TrimPrefix(cleaned, "/")
	if cleaned == "." {
		return ""
	}
	return cleaned
}

// SplitParentAndName splits a canonical path into its parent directory path and base name.
// For the root path "", parentDir is "-" (sentinel so root is not listed as its own child).
func SplitParentAndName(canonicalPath string) (parentDir string, name string) {
	canonicalPath = NormalizePath(canonicalPath)
	if canonicalPath == "" {
		return "-", ""
	}
	dir, base := path.Split(canonicalPath)
	dir = strings.TrimSuffix(dir, "/")
	return dir, base
}

// AncestorPaths returns all ancestor directory paths from "" (root) down to the immediate parent of canonicalPath.
func AncestorPaths(canonicalPath string) []string {
	canonicalPath = NormalizePath(canonicalPath)
	if canonicalPath == "" {
		return nil
	}
	parts := strings.Split(canonicalPath, "/")
	ancestors := make([]string, 0, len(parts))
	ancestors = append(ancestors, "") // root "" is ancestor of every non-root path
	for i := 1; i < len(parts); i++ {
		ancestors = append(ancestors, strings.Join(parts[:i], "/"))
	}
	return ancestors
}
