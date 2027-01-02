package metadb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "modernc.org/sqlite"
)

const (
	stateKeyDeltaToken = "delta_token"
	rootParentSentinel = "-"
)

// SQLiteStore implements Store backed by pure-Go modernc.org/sqlite in WAL mode.
// To eliminate SQLITE_BUSY errors from concurrent DEFERRED read-to-write transaction
// upgrades, mutations run on a single-connection IMMEDIATE writer pool (writeDB) while
// read queries run concurrently on a separate read-only WAL pool (readDB).
// Lock ordering: statsCacheMu, pinsMu, tombstoneMu, dirWarmMu, and per-shard
// pathCache/idCache mutexes are independent leaf locks and are never nested inside one another.
type SQLiteStore struct {
	writeDB    *sql.DB
	readDB     *sql.DB
	genCounter atomic.Int64

	closeCtx    context.Context
	closeCancel context.CancelFunc
	flightWG    sync.WaitGroup

	// Serializes tx.Commit() with post-commit stats baseline & read-cache updates so
	// concurrent writers always apply deltas and in-place refreshes in exact commit order.
	// Lock ordering: tombMutationMu -> commitMu -> writeDB -> leaf locks (statsCacheMu,
	// pinsMu, tombstoneMu, dirWarmMu, shard mutexes).
	commitMu sync.Mutex

	// Versioned in-memory caches for expensive aggregate read queries.
	// statsGen is incremented strictly AFTER every committed mutation to entries, blobs, or pins.
	statsGen            atomic.Uint64
	statsCacheMu        sync.Mutex
	statsFullGen        uint64
	cacheStatsValid     bool
	cacheStatsGen       uint64
	cacheStatsVal       CacheStats
	cacheStatsFlight    *cacheStatsFlight
	pendingPinValid     bool
	pendingPinGen       uint64
	pendingPinCount     int
	pendingPinFlight    *pendingPinFlight
	dirtyStatsBaseline  map[string]itemStatsContrib
	dirtyStatsEpoch     uint64
	dirtyStatsCleanGen  uint64
	inFlightStatsIDs    map[string]int
	inFlightStatsCount  int
	inFlightStatsZeroCh chan struct{}
	cacheStatsScans     atomic.Int64

	// Pin, root-owner & symlink RAM mirrors (protected by pinsMu).
	pinsMu             sync.RWMutex
	pinsLoaded         bool
	cachedPins         []PinRule
	ownerOverrides     map[string]ownerOverride
	hasRootOwnerCached bool
	symlinksLoaded     bool
	symlinkPaths       map[string]struct{}

	// Lock-free empty-tombstones fast path and incremental RAM mirror.
	// Strict lock ordering: tombMutationMu -> writeDB -> tombstoneMu (readers never take tombMutationMu).
	tombMutationMu   sync.Mutex
	tombstoneMu      sync.RWMutex
	tombstonesLoaded atomic.Bool
	tombstoneCount   atomic.Int64
	tombByID         map[string]tombMirrorEntry
	tombByPath       map[string]int64
	tombDirByPath    map[string]int64

	// Lock-free empty remote_trash fast path (updated on remote_trash mutations).
	remoteTrashLoaded atomic.Bool
	remoteTrashCount  atomic.Int64

	// Lock-free empty orig_path_lower fast path for pending move checks.
	origMovesLoaded  atomic.Bool
	origMovesNonZero atomic.Bool
	origMovesGen     atomic.Uint64

	// Post-commit item_id rebind observers (copy-on-write slice; lock-free notify).
	rebindHooksMu  sync.Mutex
	rebindHooks    []func(oldID, newID string)
	rebindHooksPtr atomic.Pointer[[]func(oldID, newID string)]
	rebindInFlight atomic.Int32

	// Bounded 64-shard write-through read caches for hot path and itemID lookups.
	readCacheEpoch         atomic.Uint64
	writeSeq               atomic.Uint64
	readCacheHits          atomic.Int64
	readCacheMisses        atomic.Int64
	readCacheInvalidations atomic.Int64
	dirWarmQueries         atomic.Int64
	dirWarmCoalesced       atomic.Int64
	pathCache              [readCacheShards]pathCacheShard
	idCache                [readCacheShards]idCacheShard

	// Singleflight parent-directory warming state (never held alongside shard locks).
	dirWarmMu      sync.Mutex
	dirWarmEpoch   uint64
	warmedDirsCur  map[string]struct{}
	warmedDirsPrev map[string]struct{}
	dirWarmFlights map[string]*dirWarmFlight

	// Pre-compiled statements to avoid modernc.org/sqlite SQL re-parsing on hot paths.
	stmtGetByPath                     *sql.Stmt
	stmtGetByRemotePath               *sql.Stmt
	stmtLookupChild                   *sql.Stmt
	stmtGetByID                       *sql.Stmt
	stmtGetEntryWithBlobByID          *sql.Stmt
	stmtGetEntryWithBlobByPath        *sql.Stmt
	stmtGetBlob                       *sql.Stmt
	stmtListChildren                  *sql.Stmt
	stmtListChildrenWithBlobs         *sql.Stmt
	stmtDirChildrenWithBlobs          *sql.Stmt
	stmtListDirtyDirectories          *sql.Stmt
	stmtListDirtyFilesPage            *sql.Stmt
	stmtListTombstones                *sql.Stmt
	stmtReadTombstonesMirror          *sql.Stmt
	stmtDeleteTombstone               *sql.Stmt
	stmtCheckTombBarrier              [5]*sql.Stmt
	stmtHasRootOwner                  *sql.Stmt
	stmtOwnerOverrides                *sql.Stmt
	stmtSymlinkPaths                  *sql.Stmt
	stmtGetRemoteTrashByRemoteID      *sql.Stmt
	stmtUpsertBlob                    *sql.Stmt
	stmtTouchBlob                     *sql.Stmt
	stmtDeleteBlob                    *sql.Stmt
	stmtReadItemStatsState            *sql.Stmt
	stmtWriteItemStatsState           *sql.Stmt
	stmtWriteSelectEntryFull          *sql.Stmt
	stmtWriteUpsertEntry              *sql.Stmt
	stmtWriteSelectEntryUpsertMeta    *sql.Stmt
	stmtWriteSelectDisplacedByPath    *sql.Stmt
	stmtWriteDeleteDisplacedByPath    *sql.Stmt
	stmtWriteUpdateEntrySize          *sql.Stmt
	stmtWriteUpdateBlobDiskSize       *sql.Stmt
	stmtWriteUpdateEntryModTime       *sql.Stmt
	stmtWriteSelectPermOwner          *sql.Stmt
	stmtWriteUpdateEntryPerms         *sql.Stmt
	stmtWriteUpdateSizeAndModTime     *sql.Stmt
	stmtWriteMarkEntryTruncated       *sql.Stmt
	stmtWriteRecordHydratedMeta       *sql.Stmt
	stmtWriteRenameSelect             *sql.Stmt
	stmtWriteRenameUpdate             *sql.Stmt
	stmtWriteDeleteEntryByID          *sql.Stmt
	stmtWriteDeleteRemoteTrashLocal   *sql.Stmt
	stmtWriteSelectDeleteMeta         *sql.Stmt
	stmtWriteDeleteSelectDescendants  *sql.Stmt
	stmtWriteDeleteSubtreeEntries     *sql.Stmt
	stmtWriteDeleteSubtreePins        *sql.Stmt
	stmtWriteDeleteSubtreeRemoteTrash *sql.Stmt
	stmtWriteCoalesceTombstones       *sql.Stmt
	stmtWriteInsertTombstone          *sql.Stmt
	stmtWriteDeletePinsByPath         *sql.Stmt
	stmtWriteRebindSelectOld          *sql.Stmt
	stmtWriteRebindSelectByPath       *sql.Stmt
	stmtWriteRebindCheckDirDisplace   *sql.Stmt
	stmtWriteRebindCheckCollide       *sql.Stmt
	stmtWriteRebindHasOldBlob         *sql.Stmt
	stmtWriteRebindMoveBlob           *sql.Stmt
	stmtWriteRebindReparent           *sql.Stmt
	stmtReadListSubtreeAll            *sql.Stmt
	stmtReadListSubtreePrefix         *sql.Stmt
	stmtReadListPendingMovesUnderFile *sql.Stmt
	stmtReadListPendingMovesUnderDir  *sql.Stmt
	stmtReadListPendingMoveBlockers   [4]*sql.Stmt
	stmtReadHasAnyOrigPath            *sql.Stmt
	stmtWriteUpdateEntryOrigPath      *sql.Stmt
	stmtWriteCascadeSelect            *sql.Stmt
	stmtWriteCascadeUpdate            *sql.Stmt
	stmtWriteLookupParentRemotePath   *sql.Stmt
	stmtWriteCheckRemotePathCollision *sql.Stmt
	stmtReadListPendingPinnedExact    *sql.Stmt
	stmtReadListPendingPinnedSubtree  *sql.Stmt
}

type cacheStatsFlight struct {
	done chan struct{}
	st   CacheStats
	err  error
}

type pendingPinFlight struct {
	done chan struct{}
	cnt  int
	err  error
}

type sqlQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

var _ Store = (*SQLiteStore)(nil)

const itemStatsStateSQL = `
SELECT e.item_id, e.path, e.is_dir, e.sync_state, e.quick_xor_hash, e.perm_owner,
       b.item_id, b.disk_size, b.quick_xor_hash, b.state
FROM (SELECT ? AS id) q
LEFT JOIN entries e ON e.item_id = q.id
LEFT JOIN blobs b ON b.item_id = q.id`

func (s *SQLiteStore) prepareStmts() error {
	type spec struct {
		db  *sql.DB
		dst **sql.Stmt
		sql string
	}
	specs := []spec{
		{s.readDB, &s.stmtGetByPath, `SELECT ` + entrySelectCols + ` FROM entries WHERE path = ?`},
		{s.readDB, &s.stmtGetByRemotePath, `SELECT ` + entrySelectCols + ` FROM entries WHERE remote_path_lower = ?`},
		{s.readDB, &s.stmtLookupChild, `SELECT ` + entrySelectCols + ` FROM entries WHERE path IN (?, ?)`},
		{s.readDB, &s.stmtGetByID, `SELECT ` + entrySelectCols + ` FROM entries WHERE item_id = ?`},
		{s.readDB, &s.stmtGetEntryWithBlobByID, `SELECT ` + entrySelectColsPrefixedE + `, b.item_id, b.blob_key, b.disk_size, b.quick_xor_hash, b.state, b.last_access_ns, b.updated_at_ns FROM entries e LEFT JOIN blobs b ON b.item_id = e.item_id WHERE e.item_id = ?`},
		{s.readDB, &s.stmtGetEntryWithBlobByPath, `SELECT ` + entrySelectColsPrefixedE + `, b.item_id, b.blob_key, b.disk_size, b.quick_xor_hash, b.state, b.last_access_ns, b.updated_at_ns FROM entries e LEFT JOIN blobs b ON b.item_id = e.item_id WHERE e.path = ?`},
		{s.readDB, &s.stmtGetBlob, `SELECT item_id, blob_key, disk_size, quick_xor_hash, state, last_access_ns, updated_at_ns FROM blobs WHERE item_id = ?`},
		{s.readDB, &s.stmtListChildren, `SELECT ` + entrySelectCols + ` FROM entries WHERE dir_path = ? ORDER BY is_dir DESC, name COLLATE NOCASE ASC`},
		{s.readDB, &s.stmtListChildrenWithBlobs, `SELECT ` + entrySelectColsPrefixedE + `, b.item_id, b.blob_key, b.disk_size, b.quick_xor_hash, b.state, b.last_access_ns, b.updated_at_ns FROM entries e LEFT JOIN blobs b ON b.item_id = e.item_id WHERE e.dir_path = ? ORDER BY e.is_dir DESC, e.name COLLATE NOCASE ASC`},
		{s.readDB, &s.stmtDirChildrenWithBlobs, `SELECT ` + entrySelectColsPrefixedE + `, b.item_id, b.blob_key, b.disk_size, b.quick_xor_hash, b.state, b.last_access_ns, b.updated_at_ns FROM entries e LEFT JOIN blobs b ON b.item_id = e.item_id WHERE e.dir_path = ? LIMIT ?`},
		{s.readDB, &s.stmtListDirtyDirectories, `SELECT ` + entrySelectCols + ` FROM entries WHERE sync_state != 'clean' AND is_dir = 1 AND path != '' ORDER BY path ASC`},
		{s.readDB, &s.stmtListDirtyFilesPage, `SELECT ` + entrySelectCols + ` FROM entries WHERE sync_state != 'clean' AND is_dir = 0 AND path > ? ORDER BY path ASC LIMIT ?`},
		{s.readDB, &s.stmtListTombstones, `SELECT item_id, parent_id, remote_path, is_dir, generation, deleted_at_ns FROM tombstones ORDER BY path_lower ASC`},
		{s.readDB, &s.stmtReadTombstonesMirror, `SELECT item_id, path_lower, is_dir, generation FROM tombstones`},
		{s.writeDB, &s.stmtDeleteTombstone, `DELETE FROM tombstones WHERE item_id = ?`},
		{s.readDB, &s.stmtCheckTombBarrier[0], `SELECT COUNT(*), COALESCE(MAX(generation), 0) FROM tombstones WHERE (? != '' AND item_id = ?) OR path_lower = ?`},
		{s.readDB, &s.stmtCheckTombBarrier[1], `SELECT COUNT(*), COALESCE(MAX(generation), 0) FROM tombstones WHERE (? != '' AND item_id = ?) OR path_lower = ? OR (is_dir = 1 AND path_lower IN (?))`},
		{s.readDB, &s.stmtCheckTombBarrier[2], `SELECT COUNT(*), COALESCE(MAX(generation), 0) FROM tombstones WHERE (? != '' AND item_id = ?) OR path_lower = ? OR (is_dir = 1 AND path_lower IN (?, ?))`},
		{s.readDB, &s.stmtCheckTombBarrier[3], `SELECT COUNT(*), COALESCE(MAX(generation), 0) FROM tombstones WHERE (? != '' AND item_id = ?) OR path_lower = ? OR (is_dir = 1 AND path_lower IN (?, ?, ?))`},
		{s.readDB, &s.stmtCheckTombBarrier[4], `SELECT COUNT(*), COALESCE(MAX(generation), 0) FROM tombstones WHERE (? != '' AND item_id = ?) OR path_lower = ? OR (is_dir = 1 AND path_lower IN (?, ?, ?, ?))`},
		{s.readDB, &s.stmtHasRootOwner, hasRootOwnerSQL},
		{s.readDB, &s.stmtOwnerOverrides, ownerOverridesSQL},
		{s.readDB, &s.stmtSymlinkPaths, symlinkPathsSQL},
		{s.readDB, &s.stmtGetRemoteTrashByRemoteID, `SELECT local_item_id, remote_item_id, remote_path, is_dir, trashed_at_ns, expires_at_ns FROM remote_trash WHERE remote_item_id = ? LIMIT 1`},
		{s.writeDB, &s.stmtUpsertBlob, `
INSERT INTO blobs (item_id, blob_key, disk_size, quick_xor_hash, state, last_access_ns, updated_at_ns)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(item_id) DO UPDATE SET
	blob_key       = excluded.blob_key,
	disk_size      = excluded.disk_size,
	quick_xor_hash = excluded.quick_xor_hash,
	state          = excluded.state,
	last_access_ns = excluded.last_access_ns,
	updated_at_ns  = excluded.updated_at_ns`},
		{s.writeDB, &s.stmtTouchBlob, `UPDATE blobs SET last_access_ns = ? WHERE item_id = ?`},
		{s.writeDB, &s.stmtDeleteBlob, `DELETE FROM blobs WHERE item_id = ?`},
		{s.readDB, &s.stmtReadItemStatsState, itemStatsStateSQL},
		{s.writeDB, &s.stmtWriteItemStatsState, itemStatsStateSQL},
		{s.writeDB, &s.stmtWriteSelectEntryFull, `SELECT ` + entrySelectCols + ` FROM entries WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteUpsertEntry, `
INSERT INTO entries (
	item_id, parent_id, path, dir_path, remote_path, remote_path_lower, name, is_dir, size, mod_time_ns,
	quick_xor_hash, etag, sync_state, remote_hash, remote_size, orig_path, orig_path_lower, generation,
	perm_mode, perm_owner, perm_group, perm_updated_ns
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(item_id) DO UPDATE SET
	parent_id         = excluded.parent_id,
	path              = excluded.path,
	dir_path          = excluded.dir_path,
	remote_path       = excluded.remote_path,
	remote_path_lower = excluded.remote_path_lower,
	name              = excluded.name,
	is_dir            = excluded.is_dir,
	size              = excluded.size,
	mod_time_ns       = excluded.mod_time_ns,
	quick_xor_hash    = excluded.quick_xor_hash,
	etag              = excluded.etag,
	sync_state        = excluded.sync_state,
	remote_hash       = excluded.remote_hash,
	remote_size       = excluded.remote_size,
	orig_path         = excluded.orig_path,
	orig_path_lower   = excluded.orig_path_lower,
	generation        = excluded.generation,
	perm_mode         = excluded.perm_mode,
	perm_owner        = excluded.perm_owner,
	perm_group        = excluded.perm_group,
	perm_updated_ns   = excluded.perm_updated_ns`},
		{s.writeDB, &s.stmtWriteSelectEntryUpsertMeta, `
SELECT path, remote_path, is_dir, generation, mod_time_ns, quick_xor_hash, size, perm_mode, perm_owner, perm_group, perm_updated_ns
FROM entries WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteSelectDisplacedByPath, `
SELECT item_id, is_dir, perm_mode, perm_owner, perm_group, perm_updated_ns
FROM entries WHERE path = ? AND item_id != ?`},
		{s.writeDB, &s.stmtWriteDeleteDisplacedByPath, `DELETE FROM entries WHERE path = ? AND item_id != ?`},
		{s.writeDB, &s.stmtWriteUpdateEntrySize, `
UPDATE entries
SET size = ?,
    sync_state = CASE
        WHEN ? = 1 AND is_dir = 0 AND sync_state = 'clean' THEN 'dirty_content'
        ELSE sync_state
    END
WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteUpdateBlobDiskSize, `
UPDATE blobs
SET disk_size = ?,
    quick_xor_hash = CASE WHEN disk_size != ? THEN '' ELSE quick_xor_hash END,
    updated_at_ns = ?
WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteUpdateEntryModTime, `
UPDATE entries
SET mod_time_ns = ?,
    sync_state = CASE
        WHEN ? = 1 AND is_dir = 0 AND sync_state = 'clean' THEN 'dirty_meta'
        ELSE sync_state
    END
WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteSelectPermOwner, `SELECT perm_owner FROM entries WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteUpdateEntryPerms, `
UPDATE entries
SET perm_mode = ?,
    perm_owner = ?,
    perm_group = ?,
    perm_updated_ns = ?
WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteUpdateSizeAndModTime, `
UPDATE entries
SET size = CASE WHEN ? >= 0 THEN ? ELSE size END,
    mod_time_ns = CASE WHEN ? = 1 THEN ? ELSE mod_time_ns END,
    sync_state = CASE
        WHEN ? = 1 THEN 'clean'
        WHEN sync_state = 'dirty_new' THEN 'dirty_new'
        ELSE 'dirty_content'
    END
WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteMarkEntryTruncated, `
UPDATE entries
SET size = 0,
    mod_time_ns = ?,
    quick_xor_hash = ?,
    generation = CASE WHEN ? > 0 THEN ? ELSE generation END,
    sync_state = CASE
        WHEN item_id LIKE 'local:%' THEN 'clean'
        WHEN is_dir = 0 AND sync_state = 'dirty_new' THEN 'dirty_new'
        WHEN is_dir = 0 THEN 'dirty_content'
        ELSE sync_state
    END
WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteRecordHydratedMeta, `
UPDATE entries
SET remote_size = CASE WHEN ? >= 0 THEN ? ELSE remote_size END,
    remote_hash = CASE WHEN ? != '' THEN ? ELSE remote_hash END,
    size = CASE WHEN sync_state IN ('clean', 'dirty_meta') AND ? >= 0 THEN ? ELSE size END,
    quick_xor_hash = CASE WHEN sync_state IN ('clean', 'dirty_meta') AND ? != '' THEN ? ELSE quick_xor_hash END,
    sync_state = CASE
        WHEN ? = 1 AND is_dir = 0 AND item_id NOT LIKE 'local:%' AND sync_state = 'clean' THEN 'dirty_content'
        ELSE sync_state
    END
WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteRenameSelect, `
SELECT path, remote_path, is_dir, sync_state, orig_path, perm_owner
FROM entries WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteRenameUpdate, `
UPDATE entries
SET parent_id = ?,
    path = ?,
    dir_path = ?,
    remote_path = ?,
    remote_path_lower = ?,
    name = ?,
    sync_state = ?,
    orig_path = ?,
    orig_path_lower = ?,
    generation = ?
WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteDeleteEntryByID, `DELETE FROM entries WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteDeleteRemoteTrashLocal, `DELETE FROM remote_trash WHERE local_item_id = ?`},
		{s.writeDB, &s.stmtWriteSelectDeleteMeta, `SELECT parent_id, path, remote_path, remote_path_lower, is_dir, sync_state, orig_path, perm_owner FROM entries WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteDeleteSelectDescendants, `SELECT item_id, parent_id, path, remote_path, is_dir, sync_state, orig_path, perm_owner FROM entries WHERE path > ? AND path < ?`},
		{s.writeDB, &s.stmtWriteDeleteSubtreeEntries, `DELETE FROM entries WHERE path = ? OR (path > ? AND path < ?)`},
		{s.writeDB, &s.stmtWriteDeleteSubtreePins, `DELETE FROM pins WHERE path = ? OR (path > ? AND path < ?)`},
		{s.writeDB, &s.stmtWriteDeleteSubtreeRemoteTrash, `DELETE FROM remote_trash WHERE local_item_id IN (SELECT item_id FROM entries WHERE path = ? OR (path > ? AND path < ?))`},
		{s.writeDB, &s.stmtWriteCoalesceTombstones, `DELETE FROM tombstones WHERE path_lower = ? OR (path_lower > ? AND path_lower < ?) RETURNING item_id, path_lower`},
		{s.writeDB, &s.stmtWriteInsertTombstone, `
INSERT INTO tombstones (item_id, parent_id, remote_path, path_lower, is_dir, generation, deleted_at_ns)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(item_id) DO UPDATE SET
	parent_id     = excluded.parent_id,
	remote_path   = excluded.remote_path,
	path_lower    = excluded.path_lower,
	is_dir        = excluded.is_dir,
	generation    = excluded.generation,
	deleted_at_ns = excluded.deleted_at_ns`},
		{s.writeDB, &s.stmtWriteDeletePinsByPath, `DELETE FROM pins WHERE path = ?`},
		{s.writeDB, &s.stmtWriteRebindSelectOld, `SELECT parent_id, path, remote_path, name, is_dir, size, mod_time_ns, sync_state, orig_path, generation, perm_mode, perm_owner, perm_group, perm_updated_ns FROM entries WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteRebindSelectByPath, `SELECT item_id, is_dir, perm_owner FROM entries WHERE path = ?`},
		{s.writeDB, &s.stmtWriteRebindCheckDirDisplace, `SELECT item_id FROM entries WHERE path = ? AND item_id NOT IN (?, ?)`},
		{s.writeDB, &s.stmtWriteRebindCheckCollide, `SELECT path, sync_state FROM entries WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteRebindHasOldBlob, `SELECT 1 FROM blobs WHERE item_id = ? LIMIT 1`},
		{s.writeDB, &s.stmtWriteRebindMoveBlob, `UPDATE blobs SET item_id = ? WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteRebindReparent, `UPDATE entries SET parent_id = ? WHERE parent_id = ?`},
		{s.readDB, &s.stmtReadListSubtreeAll, `SELECT ` + entrySelectCols + ` FROM entries WHERE path != '' ORDER BY path ASC`},
		{s.readDB, &s.stmtReadListSubtreePrefix, `SELECT ` + entrySelectCols + ` FROM entries WHERE path = ? OR (path > ? AND path < ?) ORDER BY path ASC`},
		{s.readDB, &s.stmtReadListPendingMovesUnderFile, `
SELECT ` + entrySelectCols + `
FROM entries
WHERE sync_state != 'clean'
  AND orig_path_lower != ''
  AND orig_path_lower = ?`},
		{s.readDB, &s.stmtReadListPendingMovesUnderDir, `
SELECT ` + entrySelectCols + `
FROM entries
WHERE sync_state != 'clean'
  AND orig_path_lower != ''
  AND orig_path_lower = ?
UNION ALL
SELECT ` + entrySelectCols + `
FROM entries
WHERE sync_state != 'clean'
  AND orig_path_lower != ''
  AND orig_path_lower > ? AND orig_path_lower < ?`},
		{s.readDB, &s.stmtReadListPendingMoveBlockers[0], `SELECT ` + entrySelectCols + ` FROM entries WHERE sync_state != 'clean' AND orig_path_lower != '' AND orig_path_lower IN (?) AND item_id != ?`},
		{s.readDB, &s.stmtReadListPendingMoveBlockers[1], `SELECT ` + entrySelectCols + ` FROM entries WHERE sync_state != 'clean' AND orig_path_lower != '' AND orig_path_lower IN (?,?) AND item_id != ?`},
		{s.readDB, &s.stmtReadListPendingMoveBlockers[2], `SELECT ` + entrySelectCols + ` FROM entries WHERE sync_state != 'clean' AND orig_path_lower != '' AND orig_path_lower IN (?,?,?) AND item_id != ?`},
		{s.readDB, &s.stmtReadListPendingMoveBlockers[3], `SELECT ` + entrySelectCols + ` FROM entries WHERE sync_state != 'clean' AND orig_path_lower != '' AND orig_path_lower IN (?,?,?,?) AND item_id != ?`},
		{s.readDB, &s.stmtReadHasAnyOrigPath, `SELECT EXISTS(SELECT 1 FROM entries WHERE sync_state != 'clean' AND orig_path_lower != '') OR EXISTS(SELECT 1 FROM entries WHERE sync_state = 'clean' AND orig_path_lower != '')`},
		{s.writeDB, &s.stmtWriteUpdateEntryOrigPath, `UPDATE entries SET orig_path = ?, orig_path_lower = ? WHERE item_id = ? AND orig_path_lower = ?`},
		{s.writeDB, &s.stmtWriteCascadeSelect, `SELECT item_id, path, remote_path, sync_state, orig_path FROM entries WHERE path > ? AND path < ?`},
		{s.writeDB, &s.stmtWriteCascadeUpdate, `UPDATE entries SET path = ?, dir_path = ?, remote_path = ?, remote_path_lower = ?, name = ?, orig_path = ?, orig_path_lower = ?, generation = ? WHERE item_id = ?`},
		{s.writeDB, &s.stmtWriteLookupParentRemotePath, `SELECT remote_path FROM entries WHERE path = ?`},
		{s.writeDB, &s.stmtWriteCheckRemotePathCollision, `SELECT item_id FROM entries WHERE remote_path_lower = ? AND item_id != ? LIMIT 1`},
		{s.readDB, &s.stmtReadListPendingPinnedExact, `SELECT ` + entrySelectColsPrefixedE + `
FROM entries e
LEFT JOIN blobs b ON b.item_id = e.item_id
WHERE e.path = ?
  AND e.is_dir = 0
  AND e.sync_state = 'clean'
  AND e.item_id NOT LIKE 'local:%'
  AND e.item_id NOT LIKE 'pending:%'` + pendingPinnedFilterSQL},
		{s.readDB, &s.stmtReadListPendingPinnedSubtree, `SELECT ` + entrySelectColsPrefixedE + `
FROM entries e
LEFT JOIN blobs b ON b.item_id = e.item_id
WHERE e.path > ? AND e.path < ?
  AND e.is_dir = 0
  AND e.sync_state = 'clean'
  AND e.item_id NOT LIKE 'local:%'
  AND e.item_id NOT LIKE 'pending:%'` + pendingPinnedFilterSQL},
	}
	for _, sp := range specs {
		stmt, err := sp.db.Prepare(sp.sql)
		if err != nil {
			s.closeStmts()
			return fmt.Errorf("metadb: prepare stmt: %w", err)
		}
		*sp.dst = stmt
	}
	return nil
}

func (s *SQLiteStore) closeStmts() {
	stmts := []*sql.Stmt{
		s.stmtGetByPath,
		s.stmtGetByRemotePath,
		s.stmtLookupChild,
		s.stmtGetByID,
		s.stmtGetEntryWithBlobByID,
		s.stmtGetEntryWithBlobByPath,
		s.stmtGetBlob,
		s.stmtListChildren,
		s.stmtListChildrenWithBlobs,
		s.stmtDirChildrenWithBlobs,
		s.stmtListDirtyDirectories,
		s.stmtListDirtyFilesPage,
		s.stmtListTombstones,
		s.stmtReadTombstonesMirror,
		s.stmtDeleteTombstone,
		s.stmtCheckTombBarrier[0],
		s.stmtCheckTombBarrier[1],
		s.stmtCheckTombBarrier[2],
		s.stmtCheckTombBarrier[3],
		s.stmtCheckTombBarrier[4],
		s.stmtHasRootOwner,
		s.stmtOwnerOverrides,
		s.stmtSymlinkPaths,
		s.stmtGetRemoteTrashByRemoteID,
		s.stmtUpsertBlob,
		s.stmtTouchBlob,
		s.stmtDeleteBlob,
		s.stmtReadItemStatsState,
		s.stmtWriteItemStatsState,
		s.stmtWriteSelectEntryFull,
		s.stmtWriteUpsertEntry,
		s.stmtWriteSelectEntryUpsertMeta,
		s.stmtWriteSelectDisplacedByPath,
		s.stmtWriteDeleteDisplacedByPath,
		s.stmtWriteUpdateEntrySize,
		s.stmtWriteUpdateBlobDiskSize,
		s.stmtWriteUpdateEntryModTime,
		s.stmtWriteSelectPermOwner,
		s.stmtWriteUpdateEntryPerms,
		s.stmtWriteUpdateSizeAndModTime,
		s.stmtWriteMarkEntryTruncated,
		s.stmtWriteRecordHydratedMeta,
		s.stmtWriteRenameSelect,
		s.stmtWriteRenameUpdate,
		s.stmtWriteDeleteEntryByID,
		s.stmtWriteDeleteRemoteTrashLocal,
		s.stmtWriteSelectDeleteMeta,
		s.stmtWriteDeleteSelectDescendants,
		s.stmtWriteDeleteSubtreeEntries,
		s.stmtWriteDeleteSubtreePins,
		s.stmtWriteDeleteSubtreeRemoteTrash,
		s.stmtWriteCoalesceTombstones,
		s.stmtWriteInsertTombstone,
		s.stmtWriteDeletePinsByPath,
		s.stmtWriteRebindSelectOld,
		s.stmtWriteRebindSelectByPath,
		s.stmtWriteRebindCheckDirDisplace,
		s.stmtWriteRebindCheckCollide,
		s.stmtWriteRebindHasOldBlob,
		s.stmtWriteRebindMoveBlob,
		s.stmtWriteRebindReparent,
		s.stmtReadListSubtreeAll,
		s.stmtReadListSubtreePrefix,
		s.stmtReadListPendingMovesUnderFile,
		s.stmtReadListPendingMovesUnderDir,
		s.stmtReadListPendingMoveBlockers[0],
		s.stmtReadListPendingMoveBlockers[1],
		s.stmtReadListPendingMoveBlockers[2],
		s.stmtReadListPendingMoveBlockers[3],
		s.stmtReadHasAnyOrigPath,
		s.stmtWriteUpdateEntryOrigPath,
		s.stmtWriteCascadeSelect,
		s.stmtWriteCascadeUpdate,
		s.stmtWriteLookupParentRemotePath,
		s.stmtWriteCheckRemotePathCollision,
		s.stmtReadListPendingPinnedExact,
		s.stmtReadListPendingPinnedSubtree,
	}
	for _, st := range stmts {
		if st != nil {
			_ = st.Close()
		}
	}
}

// OpenSQLite opens (or creates) the SQLite metadata database at dbPath and runs schema migrations.
func OpenSQLite(dbPath string) (*SQLiteStore, error) {
	if dbPath != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
			return nil, fmt.Errorf("metadb: create parent dir: %w", err)
		}
	}

	const commonPragmas = "_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&_pragma=cache_size(-8192)&_pragma=temp_store(MEMORY)"
	if dbPath == ":memory:" {
		memDSN := "file:metadb_mem?mode=memory&cache=shared&_txlock=immediate&_pragma=busy_timeout(10000)&_pragma=foreign_keys(1)&_pragma=cache_size(-8192)&_pragma=temp_store(MEMORY)"
		db, err := sql.Open("sqlite", memDSN)
		if err != nil {
			return nil, fmt.Errorf("metadb: open memory sqlite: %w", err)
		}
		db.SetMaxOpenConns(1)
		closeCtx, closeCancel := context.WithCancel(context.Background())
		s := &SQLiteStore{writeDB: db, readDB: db, closeCtx: closeCtx, closeCancel: closeCancel}
		s.statsGen.Store(1)
		s.initReadCache()
		if err := s.migrate(context.Background()); err != nil {
			closeCancel()
			_ = db.Close()
			return nil, err
		}
		if err := s.prepareStmts(); err != nil {
			closeCancel()
			_ = db.Close()
			return nil, err
		}
		s.refreshOrigMovesNonZero(context.Background())
		if err := s.reloadPinsAndRootOwner(context.Background()); err != nil {
			closeCancel()
			_ = db.Close()
			return nil, err
		}
		return s, nil
	}

	writeDSN := dbPath + "?_txlock=immediate&" + commonPragmas
	writeDB, err := sql.Open("sqlite", writeDSN)
	if err != nil {
		return nil, fmt.Errorf("metadb: open writer sqlite: %w", err)
	}
	writeDB.SetMaxOpenConns(1)

	closeCtx, closeCancel := context.WithCancel(context.Background())
	s := &SQLiteStore{writeDB: writeDB, readDB: writeDB, closeCtx: closeCtx, closeCancel: closeCancel}
	s.statsGen.Store(1)
	s.initReadCache()
	if err := s.migrate(context.Background()); err != nil {
		closeCancel()
		_ = writeDB.Close()
		return nil, err
	}

	const readPragmas = "_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&_pragma=cache_size(-16384)&_pragma=temp_store(MEMORY)"
	readDSN := dbPath + "?_pragma=query_only(1)&" + readPragmas
	readDB, err := sql.Open("sqlite", readDSN)
	if err != nil {
		closeCancel()
		_ = writeDB.Close()
		return nil, fmt.Errorf("metadb: open reader sqlite: %w", err)
	}
	readDB.SetMaxOpenConns(8)
	readDB.SetMaxIdleConns(8)
	s.readDB = readDB
	if err := s.prepareStmts(); err != nil {
		closeCancel()
		_ = readDB.Close()
		_ = writeDB.Close()
		return nil, err
	}
	s.refreshOrigMovesNonZero(context.Background())
	if err := s.reloadPinsAndRootOwner(context.Background()); err != nil {
		closeCancel()
		_ = readDB.Close()
		_ = writeDB.Close()
		return nil, err
	}
	return s, nil
}

func (s *SQLiteStore) migrate(ctx context.Context) error {
	const schema = `
CREATE TABLE IF NOT EXISTS entries (
	item_id           TEXT PRIMARY KEY,
	parent_id         TEXT NOT NULL DEFAULT '',
	path              TEXT NOT NULL UNIQUE,
	dir_path          TEXT NOT NULL DEFAULT '',
	remote_path       TEXT NOT NULL DEFAULT '',
	remote_path_lower TEXT NOT NULL DEFAULT '',
	name              TEXT NOT NULL,
	is_dir            INTEGER NOT NULL,
	size              INTEGER NOT NULL DEFAULT 0,
	mod_time_ns       INTEGER NOT NULL,
	quick_xor_hash    TEXT NOT NULL DEFAULT '',
	etag              TEXT NOT NULL DEFAULT '',
	sync_state        TEXT NOT NULL DEFAULT 'clean',
	remote_hash       TEXT NOT NULL DEFAULT '',
	remote_size       INTEGER NOT NULL DEFAULT 0,
	orig_path         TEXT NOT NULL DEFAULT '',
	orig_path_lower   TEXT NOT NULL DEFAULT '',
	generation        INTEGER NOT NULL DEFAULT 1,
	perm_mode         INTEGER NOT NULL DEFAULT 0,
	perm_owner        TEXT NOT NULL DEFAULT '',
	perm_group        TEXT NOT NULL DEFAULT '',
	perm_updated_ns   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS pins (
	path         TEXT PRIMARY KEY,
	recursive    INTEGER NOT NULL DEFAULT 1,
	pinned_at_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS blobs (
	item_id        TEXT PRIMARY KEY,
	blob_key       TEXT NOT NULL,
	disk_size      INTEGER NOT NULL DEFAULT 0,
	quick_xor_hash TEXT NOT NULL DEFAULT '',
	state          TEXT NOT NULL,
	last_access_ns INTEGER NOT NULL,
	updated_at_ns  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS tombstones (
	item_id        TEXT PRIMARY KEY,
	parent_id      TEXT NOT NULL DEFAULT '',
	remote_path    TEXT NOT NULL,
	path_lower     TEXT NOT NULL,
	is_dir         INTEGER NOT NULL,
	generation     INTEGER NOT NULL DEFAULT 1,
	deleted_at_ns  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tombstones_path_lower ON tombstones(path_lower);

CREATE TABLE IF NOT EXISTS conflicts (
	id                  TEXT PRIMARY KEY,
	original_path       TEXT NOT NULL,
	conflict_path       TEXT NOT NULL,
	conflict_path_lower TEXT NOT NULL DEFAULT '',
	remote_item_id      TEXT NOT NULL DEFAULT '',
	detected_at_ns      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_conflicts_detected ON conflicts(detected_at_ns DESC);

CREATE TABLE IF NOT EXISTS sync_state (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS remote_trash (
	local_item_id  TEXT PRIMARY KEY,
	remote_item_id TEXT NOT NULL,
	remote_path    TEXT NOT NULL,
	is_dir         INTEGER NOT NULL DEFAULT 0,
	trashed_at_ns  INTEGER NOT NULL,
	expires_at_ns  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_remote_trash_expires ON remote_trash(expires_at_ns);
CREATE INDEX IF NOT EXISTS idx_remote_trash_remote_id ON remote_trash(remote_item_id);
`
	if _, err := s.writeDB.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("metadb: migrate schema: %w", err)
	}

	// Additive column migrations and legacy case-insensitive schema rebuild.
	if err := s.ensureEntryColumns(ctx); err != nil {
		return err
	}
	if err := s.migrateCaseSensitiveSchema(ctx); err != nil {
		return err
	}
	if err := s.ensureConflictColumns(ctx); err != nil {
		return err
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_conflicts_path_lower ON conflicts(conflict_path_lower)`); err != nil {
		return fmt.Errorf("metadb: create conflicts_path_lower index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_dir_path ON entries(dir_path, name)`); err != nil {
		return fmt.Errorf("metadb: create dir_path index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_parent_id ON entries(parent_id)`); err != nil {
		return fmt.Errorf("metadb: create parent_id index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS idx_entries_remote_path_lower ON entries(remote_path_lower)`); err != nil {
		return fmt.Errorf("metadb: create unique remote_path_lower index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `DROP INDEX IF EXISTS idx_entries_sync_state`); err != nil {
		return fmt.Errorf("metadb: drop legacy sync_state index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_sync_state ON entries(sync_state, path)`); err != nil {
		return fmt.Errorf("metadb: create sync_state index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `DROP INDEX IF EXISTS idx_entries_dirty_order`); err != nil {
		return fmt.Errorf("metadb: drop legacy dirty_order index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_dirty_order ON entries(is_dir, path) WHERE sync_state != 'clean'`); err != nil {
		return fmt.Errorf("metadb: create partial dirty_order index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `DROP INDEX IF EXISTS idx_entries_perm_overrides`); err != nil {
		return fmt.Errorf("metadb: drop legacy perm_overrides index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_perm_overrides_cov ON entries(path, is_dir, perm_mode, perm_owner, perm_group, perm_updated_ns) WHERE perm_mode != 0 OR perm_owner != '' OR perm_group != '' OR perm_updated_ns != 0`); err != nil {
		return fmt.Errorf("metadb: create partial covering perm_overrides index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_odignore ON entries(path) WHERE is_dir = 0 AND LOWER(name) = '.odignore'`); err != nil {
		return fmt.Errorf("metadb: create partial odignore index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_perm_owner ON entries(path, is_dir, perm_owner) WHERE perm_owner != ''`); err != nil {
		return fmt.Errorf("metadb: create partial perm_owner index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_rclonelink ON entries(path) WHERE SUBSTR(path, -11) = '.rclonelink'`); err != nil {
		return fmt.Errorf("metadb: create partial rclonelink index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `DROP INDEX IF EXISTS idx_blobs_state_lru`); err != nil {
		return fmt.Errorf("metadb: drop legacy blobs state_lru index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_blobs_evict_lru ON blobs(last_access_ns) WHERE state IN ('hydrated', 'stale')`); err != nil {
		return fmt.Errorf("metadb: create partial blobs evict_lru index: %w", err)
	}
	if err := s.backfillOrigPathLower(ctx); err != nil {
		return err
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_orig_path_lower ON entries(orig_path_lower) WHERE sync_state != 'clean' AND orig_path_lower != ''`); err != nil {
		return fmt.Errorf("metadb: create partial orig_path_lower index: %w", err)
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_entries_clean_orig_path_lower ON entries(orig_path_lower) WHERE sync_state = 'clean' AND orig_path_lower != ''`); err != nil {
		return fmt.Errorf("metadb: create partial clean_orig_path_lower index: %w", err)
	}

	// Ensure a synthetic root entry always exists so cold offline mounts work immediately
	// even before the first online session or before explicit root insertion.
	nowNs := time.Now().UTC().UnixNano()
	_, err := s.writeDB.ExecContext(ctx, `
INSERT OR IGNORE INTO entries (item_id, parent_id, path, dir_path, remote_path, remote_path_lower, name, is_dir, size, mod_time_ns, sync_state, generation)
VALUES ('root', '', '', ?, '', '', '', 1, 0, ?, 'clean', 1)
`, rootParentSentinel, nowNs)
	if err != nil {
		return fmt.Errorf("metadb: ensure root entry: %w", err)
	}

	// Heal any pre-existing blobs rows left with stale disk_size = 0 before
	// FinalizeWriterClose/UpdateEntrySize updated blobs.disk_size on FUSE writes.
	if _, err := s.writeDB.ExecContext(ctx, `
UPDATE blobs
SET disk_size = (SELECT e.size FROM entries e WHERE e.item_id = blobs.item_id),
    quick_xor_hash = ''
WHERE disk_size = 0
  AND EXISTS (SELECT 1 FROM entries e WHERE e.item_id = blobs.item_id AND e.size > 0)
`); err != nil {
		return fmt.Errorf("metadb: backfill blob disk_size: %w", err)
	}

	var maxGen int64
	_ = s.writeDB.QueryRowContext(ctx, `
SELECT MAX(g) FROM (
	SELECT COALESCE(MAX(generation), 1) AS g FROM entries
	UNION ALL
	SELECT COALESCE(MAX(generation), 1) AS g FROM tombstones
)`).Scan(&maxGen)
	if nowNs > maxGen {
		maxGen = nowNs
	}
	s.genCounter.Store(maxGen)
	return nil
}

func (s *SQLiteStore) migrateCaseSensitiveSchema(ctx context.Context) error {
	hasLegacyCol := func(table string) bool {
		rows, err := s.writeDB.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
		if err != nil {
			return false
		}
		defer rows.Close()
		for rows.Next() {
			var (
				cid       int
				name, typ string
				notNull   int
				dflt      sql.NullString
				pk        int
			)
			if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
				return false
			}
			if name == "path_lower" {
				return true
			}
		}
		return false
	}

	needEntries := hasLegacyCol("entries")
	needPins := hasLegacyCol("pins")
	if !needEntries && !needPins {
		return nil
	}

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("metadb: begin case-sensitive migration: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if needEntries {
		if _, err := tx.ExecContext(ctx, `
CREATE TABLE entries_new (
	item_id           TEXT PRIMARY KEY,
	parent_id         TEXT NOT NULL DEFAULT '',
	path              TEXT NOT NULL UNIQUE,
	dir_path          TEXT NOT NULL DEFAULT '',
	remote_path       TEXT NOT NULL DEFAULT '',
	remote_path_lower TEXT NOT NULL DEFAULT '',
	name              TEXT NOT NULL,
	is_dir            INTEGER NOT NULL,
	size              INTEGER NOT NULL DEFAULT 0,
	mod_time_ns       INTEGER NOT NULL,
	quick_xor_hash    TEXT NOT NULL DEFAULT '',
	etag              TEXT NOT NULL DEFAULT '',
	sync_state        TEXT NOT NULL DEFAULT 'clean',
	remote_hash       TEXT NOT NULL DEFAULT '',
	remote_size       INTEGER NOT NULL DEFAULT 0,
	orig_path         TEXT NOT NULL DEFAULT '',
	orig_path_lower   TEXT NOT NULL DEFAULT '',
	generation        INTEGER NOT NULL DEFAULT 1,
	perm_mode         INTEGER NOT NULL DEFAULT 0,
	perm_owner        TEXT NOT NULL DEFAULT '',
	perm_group        TEXT NOT NULL DEFAULT '',
	perm_updated_ns   INTEGER NOT NULL DEFAULT 0
)`); err != nil {
			return fmt.Errorf("metadb: create entries_new: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO entries_new (
	item_id, parent_id, path, dir_path, remote_path, remote_path_lower, name, is_dir, size, mod_time_ns,
	quick_xor_hash, etag, sync_state, remote_hash, remote_size, orig_path, orig_path_lower, generation,
	perm_mode, perm_owner, perm_group, perm_updated_ns
)
SELECT
	item_id,
	parent_id,
	path,
	CASE
		WHEN path = '' THEN ?
		WHEN instr(path, '/') > 0 THEN substr(path, 1, length(path) - length(name) - 1)
		ELSE ''
	END,
	path,
	path_lower,
	name,
	is_dir,
	size,
	mod_time_ns,
	quick_xor_hash,
	etag,
	sync_state,
	remote_hash,
	remote_size,
	orig_path,
	orig_path_lower,
	generation,
	perm_mode,
	perm_owner,
	perm_group,
	perm_updated_ns
FROM entries`, rootParentSentinel); err != nil {
			return fmt.Errorf("metadb: copy entries to entries_new: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `DROP TABLE entries`); err != nil {
			return fmt.Errorf("metadb: drop legacy entries: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `ALTER TABLE entries_new RENAME TO entries`); err != nil {
			return fmt.Errorf("metadb: rename entries_new: %w", err)
		}
	}

	if needPins {
		if _, err := tx.ExecContext(ctx, `
CREATE TABLE pins_new (
	path         TEXT PRIMARY KEY,
	recursive    INTEGER NOT NULL DEFAULT 1,
	pinned_at_ns INTEGER NOT NULL
)`); err != nil {
			return fmt.Errorf("metadb: create pins_new: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
INSERT OR REPLACE INTO pins_new (path, recursive, pinned_at_ns)
SELECT path, recursive, pinned_at_ns FROM pins`); err != nil {
			return fmt.Errorf("metadb: copy pins to pins_new: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `DROP TABLE pins`); err != nil {
			return fmt.Errorf("metadb: drop legacy pins: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `ALTER TABLE pins_new RENAME TO pins`); err != nil {
			return fmt.Errorf("metadb: rename pins_new: %w", err)
		}
	}

	return tx.Commit()
}

func (s *SQLiteStore) ensureEntryColumns(ctx context.Context) error {
	rows, err := s.writeDB.QueryContext(ctx, `PRAGMA table_info(entries)`)
	if err != nil {
		return fmt.Errorf("metadb: inspect entries columns: %w", err)
	}
	have := make(map[string]bool)
	for rows.Next() {
		var (
			cid       int
			name, typ string
			notNull   int
			dflt      sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		have[strings.ToLower(name)] = true
	}
	rows.Close()

	additions := []struct {
		col string
		ddl string
	}{
		{"sync_state", `ALTER TABLE entries ADD COLUMN sync_state TEXT NOT NULL DEFAULT 'clean'`},
		{"remote_hash", `ALTER TABLE entries ADD COLUMN remote_hash TEXT NOT NULL DEFAULT ''`},
		{"remote_size", `ALTER TABLE entries ADD COLUMN remote_size INTEGER NOT NULL DEFAULT 0`},
		{"orig_path", `ALTER TABLE entries ADD COLUMN orig_path TEXT NOT NULL DEFAULT ''`},
		{"orig_path_lower", `ALTER TABLE entries ADD COLUMN orig_path_lower TEXT NOT NULL DEFAULT ''`},
		{"generation", `ALTER TABLE entries ADD COLUMN generation INTEGER NOT NULL DEFAULT 1`},
		{"perm_mode", `ALTER TABLE entries ADD COLUMN perm_mode INTEGER NOT NULL DEFAULT 0`},
		{"perm_owner", `ALTER TABLE entries ADD COLUMN perm_owner TEXT NOT NULL DEFAULT ''`},
		{"perm_group", `ALTER TABLE entries ADD COLUMN perm_group TEXT NOT NULL DEFAULT ''`},
		{"perm_updated_ns", `ALTER TABLE entries ADD COLUMN perm_updated_ns INTEGER NOT NULL DEFAULT 0`},
	}
	backfillRemote := false
	for _, a := range additions {
		if !have[a.col] {
			if _, err := s.writeDB.ExecContext(ctx, a.ddl); err != nil {
				return fmt.Errorf("metadb: add column %s: %w", a.col, err)
			}
			if a.col == "remote_hash" {
				backfillRemote = true
			}
		}
	}
	if backfillRemote {
		_, _ = s.writeDB.ExecContext(ctx, `UPDATE entries SET remote_hash = quick_xor_hash, remote_size = size WHERE sync_state = 'clean'`)
	}
	return nil
}

func (s *SQLiteStore) backfillOrigPathLower(ctx context.Context) error {
	rows, err := s.writeDB.QueryContext(ctx, `SELECT item_id, orig_path FROM entries WHERE orig_path != '' AND orig_path_lower = ''`)
	if err != nil {
		return fmt.Errorf("metadb: query orig_path backfill: %w", err)
	}
	type pair struct{ id, origLower string }
	var updates []pair
	for rows.Next() {
		var id, orig string
		if err := rows.Scan(&id, &orig); err != nil {
			rows.Close()
			return err
		}
		updates = append(updates, pair{id: id, origLower: strings.ToLower(NormalizePath(orig))})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, u := range updates {
		if _, err := s.writeDB.ExecContext(ctx, `UPDATE entries SET orig_path_lower = ? WHERE item_id = ?`, u.origLower, u.id); err != nil {
			return fmt.Errorf("metadb: backfill orig_path_lower: %w", err)
		}
	}
	return nil
}

func (s *SQLiteStore) ensureConflictColumns(ctx context.Context) error {
	rows, err := s.writeDB.QueryContext(ctx, `PRAGMA table_info(conflicts)`)
	if err != nil {
		return fmt.Errorf("metadb: inspect conflicts columns: %w", err)
	}
	hasLower := false
	for rows.Next() {
		var (
			cid       int
			name, typ string
			notNull   int
			dflt      sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if strings.EqualFold(name, "conflict_path_lower") {
			hasLower = true
		}
	}
	rows.Close()
	if !hasLower {
		if _, err := s.writeDB.ExecContext(ctx, `ALTER TABLE conflicts ADD COLUMN conflict_path_lower TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("metadb: add column conflict_path_lower: %w", err)
		}
	}

	bRows, err := s.writeDB.QueryContext(ctx, `SELECT id, conflict_path FROM conflicts WHERE conflict_path != '' AND conflict_path_lower = ''`)
	if err != nil {
		return fmt.Errorf("metadb: query conflicts backfill: %w", err)
	}
	type pair struct{ id, lower string }
	var updates []pair
	for bRows.Next() {
		var id, cp string
		if err := bRows.Scan(&id, &cp); err != nil {
			bRows.Close()
			return err
		}
		updates = append(updates, pair{id: id, lower: strings.ToLower(NormalizePath(cp))})
	}
	bRows.Close()
	if err := bRows.Err(); err != nil {
		return err
	}
	for _, u := range updates {
		if _, err := s.writeDB.ExecContext(ctx, `UPDATE conflicts SET conflict_path_lower = ? WHERE id = ?`, u.lower, u.id); err != nil {
			return fmt.Errorf("metadb: backfill conflict_path_lower: %w", err)
		}
	}
	return nil
}

// NextGeneration returns a strictly monotonic generation number across process restarts.
func (s *SQLiteStore) NextGeneration(_ context.Context) (int64, error) {
	return s.genCounter.Add(1), nil
}

// DBPoolStats returns sql.DBStats snapshots for the separate read and write pools.
func (s *SQLiteStore) DBPoolStats() (readStats, writeStats sql.DBStats) {
	if s.readDB != nil {
		readStats = s.readDB.Stats()
	}
	if s.writeDB != nil {
		writeStats = s.writeDB.Stats()
	}
	return readStats, writeStats
}

// Close closes prepared statements and the underlying SQLite database handles.
func (s *SQLiteStore) Close() error {
	if s.closeCancel != nil {
		s.closeCancel()
	}
	s.flightWG.Wait()
	s.closeStmts()
	var firstErr error
	if s.readDB != nil && s.readDB != s.writeDB {
		if err := s.readDB.Close(); err != nil {
			firstErr = err
		}
	}
	if s.writeDB != nil {
		if err := s.writeDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

const entrySelectCols = `item_id, parent_id, path, remote_path, name, is_dir, size, mod_time_ns, quick_xor_hash, etag, sync_state, remote_hash, remote_size, orig_path, generation, perm_mode, perm_owner, perm_group, perm_updated_ns`

const entrySelectColsPrefixedE = `e.item_id, e.parent_id, e.path, e.remote_path, e.name, e.is_dir, e.size, e.mod_time_ns, e.quick_xor_hash, e.etag, e.sync_state, e.remote_hash, e.remote_size, e.orig_path, e.generation, e.perm_mode, e.perm_owner, e.perm_group, e.perm_updated_ns`

// GetByPath performs a case-sensitive lookup of an entry by local relative path.
func (s *SQLiteStore) GetByPath(ctx context.Context, relPath string) (*Entry, error) {
	pKey := NormalizePath(relPath)
	if cached, exists, hit := s.getCachedPath(pKey); hit {
		if !exists {
			return nil, ErrNotFound
		}
		return cached, nil
	}
	seq := s.writeSeq.Load()
	ep := s.readCacheEpoch.Load()
	e, err := scanEntry(s.stmtGetByPath.QueryRowContext(ctx, pKey))
	if errors.Is(err, ErrNotFound) {
		s.putCachedPath(pKey, nil, seq, ep)
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	s.putCachedPath(pKey, e, seq, ep)
	return cloneEntryPtr(e), nil
}

// GetByRemotePath performs a case-insensitive lookup of an entry by OneDrive remote path.
func (s *SQLiteStore) GetByRemotePath(ctx context.Context, remotePath string) (*Entry, error) {
	rLower := strings.ToLower(NormalizePath(remotePath))
	e, err := scanEntry(s.stmtGetByRemotePath.QueryRowContext(ctx, rLower))
	if err != nil {
		return nil, err
	}
	return e, nil
}

func scanEntryWithOptionalBlob(row *sql.Row) (*Entry, *BlobRecord, error) {
	var (
		e            Entry
		isDir        int
		modNs        int64
		syncStr      string
		permMode     int64
		bItemID      sql.NullString
		bKey         sql.NullString
		bDiskSize    sql.NullInt64
		bHash        sql.NullString
		bState       sql.NullString
		bLastAccess  sql.NullInt64
		bUpdatedAtNs sql.NullInt64
	)
	err := row.Scan(
		&e.ItemID, &e.ParentID, &e.Path, &e.RemotePath, &e.Name, &isDir, &e.Size, &modNs,
		&e.QuickXorHash, &e.ETag, &syncStr, &e.RemoteHash, &e.RemoteSize, &e.OrigPath, &e.Generation,
		&permMode, &e.PermOwner, &e.PermGroup, &e.PermUpdatedNs,
		&bItemID, &bKey, &bDiskSize, &bHash, &bState, &bLastAccess, &bUpdatedAtNs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrNotFound
	}
	if err != nil {
		return nil, nil, err
	}
	e.IsDir = isDir != 0
	e.ModTime = time.Unix(0, modNs).UTC()
	e.SyncState = NormalizeSyncState(SyncState(syncStr))
	if permMode > 0 {
		e.PermMode = uint32(permMode)
	}
	var rec *BlobRecord
	if bItemID.Valid {
		rec = &BlobRecord{
			ItemID:       bItemID.String,
			BlobKey:      bKey.String,
			DiskSize:     bDiskSize.Int64,
			QuickXorHash: bHash.String,
			State:        BlobState(bState.String),
			LastAccess:   time.Unix(0, bLastAccess.Int64).UTC(),
			UpdatedAt:    time.Unix(0, bUpdatedAtNs.Int64).UTC(),
		}
	}
	return &e, rec, nil
}

// LookupChild looks up both childPath and its .rclonelink variant in a single SQL query.
// When the RAM symlink index confirms linkPath does not exist, it hits pathCache alone
// and on miss fetches the entry with its optional BlobRecord to warm both pathCache and idCache.
// Returns (nil, nil, nil) when neither exists.
func (s *SQLiteStore) LookupChild(ctx context.Context, childPath, linkPath string) (direct *Entry, link *Entry, err error) {
	cLower := NormalizePath(childPath)
	lLower := NormalizePath(linkPath)
	needLink := lLower != cLower && !s.definitelyNoSymlink(lLower)

	if !needLink {
		if cEntry, cExists, cHit := s.getCachedPath(cLower); cHit {
			if cExists {
				return cEntry, nil, nil
			}
			return nil, nil, nil
		}
		if e, resolved, wErr := s.warmDirForLookupMiss(ctx, cLower); wErr != nil {
			return nil, nil, wErr
		} else if resolved {
			return e, nil, nil
		}
		seq := s.writeSeq.Load()
		ep := s.readCacheEpoch.Load()
		e, rec, qErr := scanEntryWithOptionalBlob(s.stmtGetEntryWithBlobByPath.QueryRowContext(ctx, cLower))
		if errors.Is(qErr, ErrNotFound) {
			s.putCachedPath(cLower, nil, seq, ep)
			return nil, nil, nil
		}
		if qErr != nil {
			return nil, nil, qErr
		}
		s.putCachedEntryShared(cLower, e, rec, seq, ep)
		return cloneEntryPtr(e), nil, nil
	}

	cEntry, cExists, cHit := s.getCachedPath(cLower)
	lEntry, lExists, lHit := s.getCachedPath(lLower)
	if cHit && lHit {
		if cExists {
			direct = cEntry
		}
		if lExists {
			link = lEntry
		}
		return direct, link, nil
	}

	seq := s.writeSeq.Load()
	ep := s.readCacheEpoch.Load()
	rows, err := s.stmtLookupChild.QueryContext(ctx, cLower, lLower)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	for rows.Next() {
		e, sErr := scanEntry(rows)
		if sErr != nil {
			return nil, nil, sErr
		}
		pKey := e.Path
		switch {
		case pKey == cLower:
			direct = e
		case pKey == lLower:
			link = e
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	s.putCachedPath(cLower, direct, seq, ep)
	if lLower != cLower {
		s.putCachedPath(lLower, link, seq, ep)
	}
	return cloneEntryPtr(direct), cloneEntryPtr(link), nil
}

// GetByID fetches an entry by its immutable OneDrive item_id.
func (s *SQLiteStore) GetByID(ctx context.Context, itemID string) (*Entry, error) {
	if cached, _, exists, hit := s.getCachedID(itemID); hit {
		if !exists {
			return nil, ErrNotFound
		}
		return cached, nil
	}
	e, _, err := s.GetEntryWithBlobByID(ctx, itemID)
	return e, err
}

// GetEntryWithBlobByID fetches an entry and its optional blob record in a single LEFT JOIN query.
func (s *SQLiteStore) GetEntryWithBlobByID(ctx context.Context, itemID string) (*Entry, *BlobRecord, error) {
	if ce, cb, exists, hit := s.getCachedID(itemID); hit {
		if !exists {
			return nil, nil, ErrNotFound
		}
		return ce, cb, nil
	}
	seq := s.writeSeq.Load()
	ep := s.readCacheEpoch.Load()
	e, rec, err := scanEntryWithOptionalBlob(s.stmtGetEntryWithBlobByID.QueryRowContext(ctx, itemID))
	if errors.Is(err, ErrNotFound) {
		s.putCachedID(itemID, nil, nil, seq, ep)
		return nil, nil, ErrNotFound
	}
	if err != nil {
		return nil, nil, err
	}
	s.putCachedID(itemID, e, rec, seq, ep)
	return cloneEntryPtr(e), cloneBlobPtr(rec), nil
}

// ListChildren returns direct children of dirPath ("" for root) ordered by name.
func (s *SQLiteStore) ListChildren(ctx context.Context, dirPath string) ([]Entry, error) {
	dirKey := NormalizePath(dirPath)
	rows, err := s.stmtListChildren.QueryContext(ctx, dirKey)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

// ListChildrenWithBlobs returns direct children of dirPath ordered by name while
// fetching optional blob records in a single LEFT JOIN and warming pathCache + idCache
// (including negative .rclonelink entries) for immediate ReadDirPlus Lookup and Open hits.
func (s *SQLiteStore) ListChildrenWithBlobs(ctx context.Context, dirPath string, linkSuffix string) ([]Entry, error) {
	dirKey := NormalizePath(dirPath)
	seq := s.writeSeq.Load()
	ep := s.readCacheEpoch.Load()

	rows, err := s.stmtListChildrenWithBlobs.QueryContext(ctx, dirKey)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []Entry
	var blobs []*BlobRecord
	for rows.Next() {
		var (
			e            Entry
			isDir        int
			modNs        int64
			syncStr      string
			permMode     int64
			bItemID      sql.NullString
			bKey         sql.NullString
			bDiskSize    sql.NullInt64
			bHash        sql.NullString
			bState       sql.NullString
			bLastAccess  sql.NullInt64
			bUpdatedAtNs sql.NullInt64
		)
		if err := rows.Scan(
			&e.ItemID, &e.ParentID, &e.Path, &e.RemotePath, &e.Name, &isDir, &e.Size, &modNs,
			&e.QuickXorHash, &e.ETag, &syncStr, &e.RemoteHash, &e.RemoteSize, &e.OrigPath, &e.Generation,
			&permMode, &e.PermOwner, &e.PermGroup, &e.PermUpdatedNs,
			&bItemID, &bKey, &bDiskSize, &bHash, &bState, &bLastAccess, &bUpdatedAtNs,
		); err != nil {
			return nil, err
		}
		e.IsDir = isDir != 0
		e.ModTime = time.Unix(0, modNs).UTC()
		e.SyncState = NormalizeSyncState(SyncState(syncStr))
		if permMode > 0 {
			e.PermMode = uint32(permMode)
		}
		var rec *BlobRecord
		if bItemID.Valid {
			rec = &BlobRecord{
				ItemID:       bItemID.String,
				BlobKey:      bKey.String,
				DiskSize:     bDiskSize.Int64,
				QuickXorHash: bHash.String,
				State:        BlobState(bState.String),
				LastAccess:   time.Unix(0, bLastAccess.Int64).UTC(),
				UpdatedAt:    time.Unix(0, bUpdatedAtNs.Int64).UTC(),
			}
		}
		entries = append(entries, e)
		blobs = append(blobs, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if len(entries) > 0 && len(entries) <= 32768 {
		present := make(map[string]struct{}, len(entries))
		for i := range entries {
			present[entries[i].Path] = struct{}{}
		}
		for i := range entries {
			e := &entries[i]
			pKey := e.Path
			s.putCachedEntryShared(pKey, e, blobs[i], seq, ep)
			if linkSuffix == "" {
				continue
			}
			if !strings.HasSuffix(pKey, linkSuffix) {
				// Skip negative .rclonelink keys because symlinkPaths answers those in RAM.
				if linkSuffix != rclonelinkSuffix {
					linkPath := pKey + linkSuffix
					if _, exists := present[linkPath]; !exists {
						s.putCachedPath(linkPath, nil, seq, ep)
					}
				}
			} else {
				plainPath := strings.TrimSuffix(pKey, linkSuffix)
				if plainPath != "" {
					if _, exists := present[plainPath]; !exists {
						s.putCachedPath(plainPath, nil, seq, ep)
					}
				}
			}
		}
	}
	if len(entries) <= 32768 {
		s.markDirWarmed(dirKey, seq, ep)
	}
	return entries, nil
}

// ListSubtree returns rootPath itself (if non-root) and all recursive descendants ordered by path depth/name.
func (s *SQLiteStore) ListSubtree(ctx context.Context, rootPath string) ([]Entry, error) {
	canonical := NormalizePath(rootPath)

	var (
		rows *sql.Rows
		err  error
	)
	if canonical == "" {
		rows, err = s.stmtReadListSubtreeAll.QueryContext(ctx)
	} else {
		rows, err = s.stmtReadListSubtreePrefix.QueryContext(ctx, canonical, canonical+"/", canonical+"0")
		// Note: ASCII '/' is 0x2F and '0' is 0x30, so [prefix+"/", prefix+"0")
		// matches every "prefix/..." descendant without LIKE wildcard pitfalls.
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

// ListDirtyEntries returns all entries with uncommitted local changes ordered parent-before-child.
func (s *SQLiteStore) ListDirtyEntries(ctx context.Context) ([]Entry, error) {
	rows, err := s.readDB.QueryContext(ctx, `
SELECT `+entrySelectCols+`
FROM entries
WHERE sync_state != 'clean' AND is_dir IN (0, 1) AND path != ''
`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out, err := scanEntries(rows)
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Path < out[j].Path
	})
	return out, nil
}

// ListDirtyDirectories returns only dirty directory entries ordered parent-before-child.
func (s *SQLiteStore) ListDirtyDirectories(ctx context.Context) ([]Entry, error) {
	rows, err := s.stmtListDirtyDirectories.QueryContext(ctx)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

// ListDirtyFilesPage returns up to limit dirty non-directory entries strictly after
// afterPath in case-sensitive path order, backed by idx_entries_dirty_order.
func (s *SQLiteStore) ListDirtyFilesPage(ctx context.Context, afterPath string, limit int) ([]Entry, error) {
	if limit <= 0 {
		limit = 128
	}
	cursor := NormalizePath(afterPath)
	rows, err := s.stmtListDirtyFilesPage.QueryContext(ctx, cursor, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

// ListPendingMoveBlockers returns dirty entries whose pending remote source (orig_path)
// occupies targetPath or an ancestor directory of targetPath.
func (s *SQLiteStore) ListPendingMoveBlockers(ctx context.Context, targetPath string, excludeItemID string) ([]Entry, error) {
	if s.origMovesLoaded.Load() && !s.origMovesNonZero.Load() {
		return nil, nil
	}
	canonical := NormalizePath(targetPath)
	if canonical == "" {
		return nil, nil
	}
	targetLower := strings.ToLower(canonical)

	paths := []string{targetLower}
	for _, a := range AncestorPaths(canonical) {
		if a == "" {
			continue
		}
		paths = append(paths, strings.ToLower(a))
	}
	args := make([]any, 0, len(paths)+1)
	for _, p := range paths {
		args = append(args, p)
	}
	args = append(args, excludeItemID)

	var (
		rows *sql.Rows
		err  error
	)
	if len(paths) >= 1 && len(paths) <= len(s.stmtReadListPendingMoveBlockers) {
		rows, err = s.stmtReadListPendingMoveBlockers[len(paths)-1].QueryContext(ctx, args...)
	} else {
		placeholders := make([]string, len(paths))
		for i := range paths {
			placeholders[i] = "?"
		}
		q := fmt.Sprintf(`
SELECT `+entrySelectCols+`
FROM entries
WHERE sync_state != 'clean'
  AND orig_path_lower != ''
  AND orig_path_lower IN (%s)
  AND item_id != ?
`, strings.Join(placeholders, ","))
		rows, err = s.readDB.QueryContext(ctx, q, args...)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	entries, err := scanEntries(rows)
	if err != nil {
		return nil, err
	}
	filtered := entries[:0]
	for _, e := range entries {
		if strings.ToLower(NormalizePath(e.OrigPath)) == targetLower || e.IsDir {
			filtered = append(filtered, e)
		}
	}
	sort.Slice(filtered, func(i, j int) bool {
		return strings.ToLower(filtered[i].Path) < strings.ToLower(filtered[j].Path)
	})
	return filtered, nil
}

// ListPendingMovesUnder returns dirty entries whose pending remote source (orig_path)
// equals remotePath or (when isDir is true) resides beneath remotePath.
func (s *SQLiteStore) ListPendingMovesUnder(ctx context.Context, remotePath string, isDir bool) ([]Entry, error) {
	if s.origMovesLoaded.Load() && !s.origMovesNonZero.Load() {
		return nil, nil
	}
	canonical := NormalizePath(remotePath)
	if canonical == "" {
		return nil, nil
	}
	pLower := strings.ToLower(canonical)

	var (
		rows *sql.Rows
		err  error
	)
	if isDir {
		rows, err = s.stmtReadListPendingMovesUnderDir.QueryContext(ctx, pLower, pLower+"/", pLower+"0")
	} else {
		rows, err = s.stmtReadListPendingMovesUnderFile.QueryContext(ctx, pLower)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out, err := scanEntries(rows)
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		return strings.ToLower(out[i].Path) < strings.ToLower(out[j].Path)
	})
	return out, nil
}

// UpdateEntryOrigPath atomically updates orig_path and orig_path_lower for itemID
// when its current orig_path_lower matches expectedOrigPath.
func (s *SQLiteStore) UpdateEntryOrigPath(ctx context.Context, itemID string, expectedOrigPath, newOrigPath string) error {
	expectedLower := strings.ToLower(NormalizePath(expectedOrigPath))
	newCanon := NormalizePath(newOrigPath)
	newLower := strings.ToLower(newCanon)
	res, err := s.stmtWriteUpdateEntryOrigPath.ExecContext(ctx, newCanon, newLower, itemID, expectedLower)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	s.commitMu.Lock()
	if newLower != "" {
		s.markOrigMovesNonZeroLocked()
	}
	s.evictReadCache([]string{itemID}, nil)
	s.commitMu.Unlock()
	if newLower == "" && s.origMovesNonZero.Load() {
		s.refreshOrigMovesNonZero(ctx)
	}
	return nil
}

// CountPendingMutations counts queued dirty entries (excluding local-only .Trash-* paths
// and currently active excludeItemIDs) plus pending tombstones without scanning full rows.
func (s *SQLiteStore) CountPendingMutations(ctx context.Context, excludeItemIDs []string) (int, error) {
	var dirtyCount int
	err := s.readDB.QueryRowContext(ctx, `
SELECT COUNT(*)
FROM entries
WHERE sync_state != 'clean'
  AND is_dir IN (0, 1)
  AND path != ''
  AND LOWER(path) != '.trash'
  AND NOT (LOWER(path) >= '.trash-' AND LOWER(path) < '.trash.')
`).Scan(&dirtyCount)
	if err != nil {
		return 0, err
	}

	if len(excludeItemIDs) > 0 && dirtyCount > 0 {
		placeholders := make([]string, 0, len(excludeItemIDs))
		args := make([]any, 0, len(excludeItemIDs))
		for _, id := range excludeItemIDs {
			if id == "" {
				continue
			}
			placeholders = append(placeholders, "?")
			args = append(args, id)
		}
		if len(args) > 0 {
			var activeDirty int
			q := fmt.Sprintf(`SELECT COUNT(*) FROM entries WHERE sync_state != 'clean' AND item_id IN (%s)`,
				strings.Join(placeholders, ","))
			if aErr := s.readDB.QueryRowContext(ctx, q, args...).Scan(&activeDirty); aErr == nil {
				dirtyCount = max(dirtyCount-activeDirty, 0)
			}
		}
	}

	if s.tombstonesLoaded.Load() {
		return dirtyCount + int(s.tombstoneCount.Load()), nil
	}
	var tombCount int
	if tErr := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM tombstones`).Scan(&tombCount); tErr != nil {
		return dirtyCount, nil
	}
	return dirtyCount + tombCount, nil
}

// UpsertEntries inserts or updates entries atomically, including cascading path rewrites
// when an existing directory's path changes (e.g. local or cloud folder rename/move).
func (s *SQLiteStore) UpsertEntries(ctx context.Context, entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	canIncremental := len(entries) <= 256
	canPreload := canIncremental
	ownerChanged := false
	symlinkTouched := false
	var fileIDs []string
	var evictIDs []string
	var evictPaths []string
	var preloaded []upsertPreload
	if canIncremental {
		dispStmt := tx.StmtContext(ctx, s.stmtWriteSelectDisplacedByPath)
		defer dispStmt.Close()
		metaStmt := tx.StmtContext(ctx, s.stmtWriteSelectEntryUpsertMeta)
		defer metaStmt.Close()
		fileIDs = make([]string, 0, len(entries)*2)
		evictIDs = make([]string, 0, len(entries)*2)
		evictPaths = make([]string, 0, len(entries)*2)
		preloaded = make([]upsertPreload, len(entries))
		var seenIDs, seenPaths map[string]struct{}
		if len(entries) > 1 {
			seenIDs = make(map[string]struct{}, len(entries))
			seenPaths = make(map[string]struct{}, len(entries))
		}
		for i, e := range entries {
			canon := NormalizePath(e.Path)
			newOwner := strings.TrimSpace(e.PermOwner)
			if strings.HasSuffix(canon, rclonelinkSuffix) {
				symlinkTouched = true
			}
			if canon == "" {
				canPreload = false
			}
			if len(entries) > 1 && canPreload {
				if _, dup := seenIDs[e.ItemID]; dup {
					canPreload = false
				} else if _, dup := seenPaths[canon]; dup {
					canPreload = false
				} else {
					seenIDs[e.ItemID] = struct{}{}
					seenPaths[canon] = struct{}{}
				}
			}

			var (
				dispID    string
				dispIsDir int
				dispMode  int64
				dispOwner string
				dispGroup string
				dispUpd   int64
			)
			dispErr := dispStmt.QueryRowContext(ctx, canon, e.ItemID).Scan(&dispID, &dispIsDir, &dispMode, &dispOwner, &dispGroup, &dispUpd)
			hasDisp := dispErr == nil

			var (
				exPath       string
				exRemotePath string
				exIsDir      int
				exGen        int64
				exModNs      int64
				exQXH        string
				exSize       int64
				exMode       int64
				exOwner      string
				exGroup      string
				exUpd        int64
			)
			exErr := metaStmt.QueryRowContext(ctx, e.ItemID).Scan(&exPath, &exRemotePath, &exIsDir, &exGen, &exModNs, &exQXH, &exSize, &exMode, &exOwner, &exGroup, &exUpd)
			hasExisting := exErr == nil
			if hasExisting && strings.HasSuffix(exPath, rclonelinkSuffix) {
				symlinkTouched = true
			}
			if canPreload {
				if (dispErr != nil && !errors.Is(dispErr, sql.ErrNoRows)) ||
					(exErr != nil && !errors.Is(exErr, sql.ErrNoRows)) ||
					(hasExisting && exIsDir == 1 && exPath != "" && exPath != canon) {
					canPreload = false
				} else {
					preloaded[i] = upsertPreload{
						hasExisting:      hasExisting,
						oldPath:          exPath,
						oldRemotePath:    exRemotePath,
						oldIsDir:         exIsDir,
						oldGen:           exGen,
						oldModNs:         exModNs,
						oldQXH:           exQXH,
						oldSize:          exSize,
						oldPermMode:      exMode,
						oldPermOwner:     exOwner,
						oldPermGroup:     exGroup,
						oldPermUpdatedNs: exUpd,
						hasDisp:          hasDisp,
						dispID:           dispID,
						dispIsDir:        dispIsDir,
						dispMode:         dispMode,
						dispOwner:        dispOwner,
						dispGroup:        dispGroup,
						dispUpd:          dispUpd,
					}
				}
			}

			if newOwner != exOwner || (hasDisp && dispOwner != "") {
				ownerChanged = true
			}

			if e.IsDir || canon == "" {
				// Unchanged-path dir metadata updates or new empty dirs (without perm_owner)
				// cannot affect CacheStats, pendingPinCount, or unrelated cached paths.
				if hasDisp || (hasExisting && (exIsDir != 1 || exPath != canon || newOwner != exOwner)) || (!hasExisting && newOwner != "") {
					canIncremental = false
					canPreload = false
					break
				}
				evictIDs = append(evictIDs, e.ItemID)
				evictPaths = append(evictPaths, canon)
				continue
			}

			// File upsert: fall back if displacing/converting a dir or changing perm_owner.
			if (hasDisp && dispIsDir == 1) || (hasExisting && exIsDir == 1) || newOwner != exOwner || (hasDisp && dispOwner != "") {
				canIncremental = false
				canPreload = false
				break
			}
			fileIDs = append(fileIDs, e.ItemID)
			evictIDs = append(evictIDs, e.ItemID)
			evictPaths = append(evictPaths, canon)
			if hasExisting && exPath != canon {
				evictPaths = append(evictPaths, exPath)
			}
			if hasDisp {
				fileIDs = append(fileIDs, dispID)
				evictIDs = append(evictIDs, dispID)
			}
		}
	} else {
		ownerChanged = true
	}

	var snap *incrementalStatsSnap
	defer func() { s.releaseIncrementalStatsTx(snap) }()
	if canIncremental && len(fileIDs) > 0 {
		snap = s.beginIncrementalStatsTx(ctx, tx, fileIDs...)
	}
	var passPreload []upsertPreload
	if canPreload {
		passPreload = preloaded
	}
	if err := s.upsertEntriesTxWithPreload(ctx, tx, entries, passPreload); err != nil {
		return err
	}
	setsOrigPath := false
	for i := range entries {
		if NormalizePath(entries[i].OrigPath) != "" {
			setsOrigPath = true
			break
		}
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	if setsOrigPath {
		s.markOrigMovesNonZeroLocked()
	}
	if canIncremental {
		if len(fileIDs) > 0 {
			s.commitIncrementalStats(snap)
			if snap != nil {
				evictPaths = append(evictPaths, snap.paths...)
			}
		}
		s.evictReadCache(evictIDs, evictPaths)
		s.commitMu.Unlock()
		if symlinkTouched {
			s.refreshSymlinkPaths()
		}
	} else {
		s.invalidateStatsCache()
		s.invalidateReadCacheAll()
		s.commitMu.Unlock()
		if ownerChanged || s.hasRootOwnerLoaded() {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
		s.refreshSymlinkPaths()
	}
	if !setsOrigPath && s.origMovesNonZero.Load() {
		s.refreshOrigMovesNonZero(ctx)
	}
	return nil
}

// CreateEntryWithBlob inserts a new entry and its initial blob record in one atomic SQLite transaction.
func (s *SQLiteStore) CreateEntryWithBlob(ctx context.Context, entry Entry, blob BlobRecord) error {
	now := time.Now().UTC()
	if blob.LastAccess.IsZero() {
		blob.LastAccess = now
	}
	if blob.UpdatedAt.IsZero() {
		blob.UpdatedAt = now
	}
	canon := NormalizePath(entry.Path)
	blob.ItemID = entry.ItemID
	blob.QuickXorHash = strings.ToLower(blob.QuickXorHash)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	snap := s.beginIncrementalStatsTx(ctx, tx, entry.ItemID)
	defer s.releaseIncrementalStatsTx(snap)

	if err := s.upsertEntriesTxWithPreload(ctx, tx, []Entry{entry}, nil); err != nil {
		return err
	}
	blobStmt := tx.StmtContext(ctx, s.stmtUpsertBlob)
	if _, err := blobStmt.ExecContext(ctx,
		blob.ItemID, blob.BlobKey, blob.DiskSize, blob.QuickXorHash, string(blob.State),
		blob.LastAccess.UTC().UnixNano(), blob.UpdatedAt.UTC().UnixNano()); err != nil {
		_ = blobStmt.Close()
		return err
	}
	_ = blobStmt.Close()

	selStmt := tx.StmtContext(ctx, s.stmtWriteSelectEntryFull)
	updated, err := scanEntry(selStmt.QueryRowContext(ctx, entry.ItemID))
	_ = selStmt.Close()
	if err != nil {
		return err
	}

	evictIDs := []string{entry.ItemID}
	evictPaths := []string{canon}
	setsOrigPath := NormalizePath(updated.OrigPath) != ""
	symlinkTouched := strings.HasSuffix(canon, rclonelinkSuffix)

	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	if setsOrigPath {
		s.markOrigMovesNonZeroLocked()
	}
	s.commitIncrementalStats(snap)
	if snap != nil {
		evictPaths = append(evictPaths, snap.paths...)
	}
	s.evictReadCache(evictIDs, evictPaths)
	s.putCachedEntryShared(updated.Path, updated, &blob, s.writeSeq.Load(), s.readCacheEpoch.Load())
	s.commitMu.Unlock()
	if symlinkTouched {
		s.refreshSymlinkPaths()
	}
	return nil
}

// UpdateEntrySize atomically updates only an entry's byte size (and promotes clean -> dirty_content
// when markDirtyContent is true) without reading or overwriting mod_time_ns.
func (s *SQLiteStore) UpdateEntrySize(ctx context.Context, itemID string, size int64, markDirtyContent bool) error {
	if size < 0 {
		return nil
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	snap := s.beginIncrementalStatsTx(ctx, tx, itemID)
	defer s.releaseIncrementalStatsTx(snap)
	dirtyFlag := 0
	if markDirtyContent {
		dirtyFlag = 1
	}
	res, err := tx.StmtContext(ctx, s.stmtWriteUpdateEntrySize).ExecContext(ctx, size, dirtyFlag, itemID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	if _, err := tx.StmtContext(ctx, s.stmtWriteUpdateBlobDiskSize).ExecContext(ctx, size, size, time.Now().UTC().UnixNano(), itemID); err != nil {
		return err
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	s.commitIncrementalStats(snap)
	var paths []string
	if snap != nil {
		paths = snap.paths
	}
	s.evictReadCache([]string{itemID}, paths)
	s.commitMu.Unlock()
	return nil
}

// UpdateEntryModTime atomically updates only an entry's modification timestamp (and promotes
// clean -> dirty_meta on files when allowDirtyMeta is true) without touching size!
func (s *SQLiteStore) UpdateEntryModTime(ctx context.Context, itemID string, modTime time.Time, allowDirtyMeta bool) (*Entry, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	if modTime.IsZero() {
		modTime = time.Now().UTC()
	}
	snap := s.beginIncrementalStatsTx(ctx, tx, itemID)
	defer s.releaseIncrementalStatsTx(snap)
	dirtyFlag := 0
	if allowDirtyMeta {
		dirtyFlag = 1
	}
	res, err := tx.StmtContext(ctx, s.stmtWriteUpdateEntryModTime).ExecContext(ctx, modTime.UTC().UnixNano(), dirtyFlag, itemID)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, ErrNotFound
	}

	updated, err := scanEntry(tx.StmtContext(ctx, s.stmtWriteSelectEntryFull).QueryRowContext(ctx, itemID))
	if err != nil {
		return nil, err
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return nil, err
	}
	s.commitIncrementalStats(snap)
	s.updateCachedEntryInPlace(updated)
	s.commitMu.Unlock()
	return updated, nil
}

// UpdateEntryPermissions atomically updates only an entry's explicit POSIX mode/owner/group
// override columns and LWW timestamp without modifying size, mod_time_ns, or file sync_state
// (since permissions sync via the folder's .odmnt.perm file rather than re-uploading file bytes).
func (s *SQLiteStore) UpdateEntryPermissions(
	ctx context.Context,
	itemID string,
	permMode uint32,
	permOwner, permGroup string,
	updatedAtNs int64,
) (*Entry, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	newOwner := strings.TrimSpace(permOwner)
	newGroup := strings.TrimSpace(permGroup)
	if updatedAtNs <= 0 && (permMode != 0 || newOwner != "" || newGroup != "") {
		updatedAtNs = time.Now().UTC().UnixNano()
	}
	var (
		prevOwner string
		updated   *Entry
	)
	cached, _, exists, hit := s.getCachedID(itemID)
	if hit && exists && cached != nil {
		prevOwner = cached.PermOwner
	} else {
		permSelStmt := tx.StmtContext(ctx, s.stmtWriteSelectPermOwner)
		_ = permSelStmt.QueryRowContext(ctx, itemID).Scan(&prevOwner)
		_ = permSelStmt.Close()
	}
	updStmt := tx.StmtContext(ctx, s.stmtWriteUpdateEntryPerms)
	res, err := updStmt.ExecContext(ctx, int64(permMode), newOwner, newGroup, updatedAtNs, itemID)
	_ = updStmt.Close()
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, ErrNotFound
	}

	if hit && exists && cached != nil {
		updated = cloneEntryPtr(cached)
		updated.PermMode = permMode
		updated.PermOwner = newOwner
		updated.PermGroup = newGroup
		updated.PermUpdatedNs = updatedAtNs
	} else {
		selStmt := tx.StmtContext(ctx, s.stmtWriteSelectEntryFull)
		updated, err = scanEntry(selStmt.QueryRowContext(ctx, itemID))
		_ = selStmt.Close()
		if err != nil {
			return nil, err
		}
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return nil, err
	}
	if prevOwner != newOwner {
		s.invalidateStatsCache()
	}
	s.updateCachedEntryInPlace(updated)
	s.commitMu.Unlock()
	if prevOwner != newOwner {
		_, _ = s.refreshOwnerOverrides(ctx)
	}
	return updated, nil
}

// ListPermissionOverrides returns the minimal permission/ownership override fields
// for all entries carrying explicit overrides or LWW revert timestamps, served directly
// from the covering partial index idx_entries_perm_overrides_cov.
func (s *SQLiteStore) ListPermissionOverrides(ctx context.Context) ([]PermOverride, error) {
	rows, err := s.readDB.QueryContext(ctx, `
SELECT path, is_dir, perm_mode, perm_owner, perm_group, perm_updated_ns
FROM entries
WHERE perm_mode != 0 OR perm_owner != '' OR perm_group != '' OR perm_updated_ns != 0
ORDER BY path ASC
`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PermOverride
	for rows.Next() {
		var o PermOverride
		var isDir int
		var permMode int64
		if err := rows.Scan(&o.PathLower, &isDir, &permMode, &o.PermOwner, &o.PermGroup, &o.PermUpdatedNs); err != nil {
			return nil, err
		}
		o.IsDir = isDir != 0
		o.PermMode = uint32(permMode)
		out = append(out, o)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ListIgnoreFiles returns all non-directory .odignore entries ordered by path,
// served from the partial index idx_entries_odignore.
func (s *SQLiteStore) ListIgnoreFiles(ctx context.Context) ([]Entry, error) {
	rows, err := s.readDB.QueryContext(ctx, `
SELECT `+entrySelectCols+`
FROM entries
WHERE is_dir = 0 AND LOWER(name) = '.odignore'
ORDER BY path ASC
`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Entry
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// FinalizeWriterClose atomically commits the final byte size on writer close and only updates
// mod_time_ns when updateModTime is true (preventing late async FUSE Release callbacks from
// clobbering timestamps explicitly set via utimensat right after close).
func (s *SQLiteStore) FinalizeWriterClose(
	ctx context.Context,
	itemID string,
	size int64,
	writeModTime time.Time,
	updateModTime bool,
	isLocalOnly bool,
) (*Entry, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	applyMod := 0
	var modNs int64
	if updateModTime && !writeModTime.IsZero() {
		applyMod = 1
		modNs = writeModTime.UTC().UnixNano()
	}
	localFlag := 0
	if isLocalOnly {
		localFlag = 1
	}

	snap := s.beginIncrementalStatsTx(ctx, tx, itemID)
	defer s.releaseIncrementalStatsTx(snap)
	res, err := tx.StmtContext(ctx, s.stmtWriteUpdateSizeAndModTime).ExecContext(ctx, size, size, applyMod, modNs, localFlag, itemID)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, ErrNotFound
	}
	blobNow := time.Now().UTC()
	if size >= 0 && !isLocalOnly {
		if _, err := tx.StmtContext(ctx, s.stmtWriteUpdateBlobDiskSize).ExecContext(ctx, size, size, blobNow.UnixNano(), itemID); err != nil {
			return nil, err
		}
	}

	updated, err := scanEntry(tx.StmtContext(ctx, s.stmtWriteSelectEntryFull).QueryRowContext(ctx, itemID))
	if err != nil {
		return nil, err
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return nil, err
	}
	s.commitIncrementalStats(snap)
	s.updateCachedEntryInPlace(updated)
	if size >= 0 && !isLocalOnly {
		s.updateCachedBlobDiskSizeInPlace(itemID, size, blobNow)
	}
	s.commitMu.Unlock()
	return updated, nil
}

// MarkEntryTruncated atomically resets size to 0, updates mod_time_ns and empty hash,
// optionally bumps generation, and promotes clean/dirty_meta files to dirty_content
// without overwriting path, parent_id, orig_path, remote metadata, or permissions.
func (s *SQLiteStore) MarkEntryTruncated(ctx context.Context, itemID string, modTime time.Time, emptyQuickXorHash string, bumpGeneration bool) (*Entry, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	if modTime.IsZero() {
		modTime = time.Now().UTC()
	}
	gen := int64(0)
	if bumpGeneration {
		gen = s.genCounter.Add(1)
	}
	snap := s.beginIncrementalStatsTx(ctx, tx, itemID)
	defer s.releaseIncrementalStatsTx(snap)
	res, err := tx.StmtContext(ctx, s.stmtWriteMarkEntryTruncated).ExecContext(ctx, modTime.UTC().UnixNano(), strings.ToLower(emptyQuickXorHash), gen, gen, itemID)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, ErrNotFound
	}
	updated, err := scanEntry(tx.StmtContext(ctx, s.stmtWriteSelectEntryFull).QueryRowContext(ctx, itemID))
	if err != nil {
		return nil, err
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return nil, err
	}
	s.commitIncrementalStats(snap)
	s.evictReadCache([]string{itemID}, []string{strings.ToLower(updated.Path)})
	s.commitMu.Unlock()
	return updated, nil
}

// MarkEntryDirtyContent atomically promotes a clean non-local file to dirty_content
// without touching any other column or resurrecting deleted rows.
func (s *SQLiteStore) MarkEntryDirtyContent(ctx context.Context, itemID string) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	snap := s.beginIncrementalStatsTx(ctx, tx, itemID)
	defer s.releaseIncrementalStatsTx(snap)
	res, err := tx.ExecContext(ctx, `
UPDATE entries
SET sync_state = 'dirty_content'
WHERE item_id = ?
  AND is_dir = 0
  AND item_id NOT LIKE 'local:%'
  AND sync_state = 'clean'
`, itemID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	if n > 0 {
		s.commitIncrementalStats(snap)
		var paths []string
		if snap != nil {
			paths = snap.paths
		}
		s.evictReadCache([]string{itemID}, paths)
	}
	s.commitMu.Unlock()
	return nil
}

// RecordHydratedRemoteMeta updates confirmed remote hash/size (and local size/hash only
// when clean or dirty_meta), optionally promoting clean non-local files to dirty_content.
func (s *SQLiteStore) RecordHydratedRemoteMeta(ctx context.Context, itemID string, size int64, quickXorHash string, markDirtyContent bool) (*Entry, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	snap := s.beginIncrementalStatsTx(ctx, tx, itemID)
	defer s.releaseIncrementalStatsTx(snap)
	qxh := strings.ToLower(quickXorHash)
	dirtyFlag := 0
	if markDirtyContent {
		dirtyFlag = 1
	}
	res, err := tx.StmtContext(ctx, s.stmtWriteRecordHydratedMeta).ExecContext(ctx, size, size, qxh, qxh, size, size, qxh, qxh, dirtyFlag, itemID)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, ErrNotFound
	}
	updated, err := scanEntry(tx.StmtContext(ctx, s.stmtWriteSelectEntryFull).QueryRowContext(ctx, itemID))
	if err != nil {
		return nil, err
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return nil, err
	}
	s.commitIncrementalStats(snap)
	s.evictReadCache([]string{itemID}, []string{strings.ToLower(updated.Path)})
	s.commitMu.Unlock()
	return updated, nil
}

// RenameEntry atomically moves/renames itemID to newPath (cascading descendants for
// directories) without overwriting size, mod_time_ns, hashes, remote metadata, or perms.
func (s *SQLiteStore) RenameEntry(ctx context.Context, itemID, newParentID, newPath string) (*Entry, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		oldPath       string
		oldRemotePath string
		isDir         int
		syncState     string
		origPath      string
		oldPermOwner  string
	)
	err = tx.StmtContext(ctx, s.stmtWriteRenameSelect).QueryRowContext(ctx, itemID).Scan(&oldPath, &oldRemotePath, &isDir, &syncState, &origPath, &oldPermOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if oldRemotePath == "" {
		oldRemotePath = oldPath
	}

	newCanonical := NormalizePath(newPath)
	parentDir, newName := SplitParentAndName(newCanonical)
	dirPath := parentDir
	if newCanonical == "" {
		dirPath = rootParentSentinel
		newName = ""
	}

	var snap *incrementalStatsSnap
	defer func() { s.releaseIncrementalStatsTx(snap) }()
	var affectedIDs []string
	var dispID, dispOwner, dispGroup string
	var dispIsDir int
	var dispMode, dispUpd int64
	hasDisp := tx.StmtContext(ctx, s.stmtWriteSelectDisplacedByPath).QueryRowContext(ctx, newCanonical, itemID).Scan(&dispID, &dispIsDir, &dispMode, &dispOwner, &dispGroup, &dispUpd) == nil
	if isDir == 0 {
		affectedIDs = []string{itemID}
		if hasDisp && dispIsDir == 0 {
			affectedIDs = append(affectedIDs, dispID)
		}
		if !hasDisp || dispIsDir == 0 {
			snap = s.beginIncrementalStatsTx(ctx, tx, affectedIDs...)
		}
	}

	if _, err := tx.StmtContext(ctx, s.stmtWriteDeleteDisplacedByPath).ExecContext(ctx, newCanonical, itemID); err != nil {
		return nil, err
	}

	newRemotePath, rErr := s.resolveRemotePathTx(ctx, tx, itemID, newCanonical, isDir == 1, "", true)
	if rErr != nil {
		return nil, rErr
	}
	newRemoteLower := strings.ToLower(newRemotePath)

	curSync := NormalizeSyncState(SyncState(syncState))
	newSync := curSync
	if curSync == SyncClean {
		newSync = SyncDirtyMeta
	}
	newOrig := NormalizePath(origPath)
	if newOrig == "" && curSync != SyncDirtyNew {
		newOrig = oldRemotePath
	}

	cascaded := 0
	var (
		childIDs       []string
		childPaths     []string
		childSymlinked bool
	)
	if isDir == 1 && oldPath != "" && oldPath != newCanonical {
		var cErr error
		cascaded, childIDs, childPaths, childSymlinked, cErr = s.cascadeDirRenameTx(ctx, tx, oldPath, newCanonical, oldRemotePath, newRemotePath, newSync != SyncClean)
		if cErr != nil {
			return nil, cErr
		}
	}

	gen := s.genCounter.Add(1)
	if _, err := tx.StmtContext(ctx, s.stmtWriteRenameUpdate).ExecContext(ctx, newParentID, newCanonical, dirPath, newRemotePath, newRemoteLower, newName, string(newSync), newOrig, strings.ToLower(newOrig), gen, itemID); err != nil {
		return nil, err
	}

	updated, err := scanEntry(tx.StmtContext(ctx, s.stmtWriteSelectEntryFull).QueryRowContext(ctx, itemID))
	if err != nil {
		return nil, err
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return nil, err
	}
	if newOrig != "" || cascaded > 0 {
		s.markOrigMovesNonZeroLocked()
	}
	if isDir == 0 {
		s.commitIncrementalStats(snap)
		s.evictReadCache(affectedIDs, []string{oldPath, newCanonical})
		s.commitMu.Unlock()
		if strings.HasSuffix(oldPath, rclonelinkSuffix) || strings.HasSuffix(newCanonical, rclonelinkSuffix) {
			s.refreshSymlinkPaths()
		}
	} else if cascaded == 0 {
		dispOwnerChanged := hasDisp && strings.TrimSpace(dispOwner) != ""
		ownerChanged := strings.TrimSpace(oldPermOwner) != "" || dispOwnerChanged
		if ownerChanged {
			s.invalidateStatsCache()
		}
		evictIDs := []string{itemID}
		if hasDisp && dispID != "" {
			evictIDs = append(evictIDs, dispID)
		}
		s.evictReadCache(evictIDs, []string{oldPath, newCanonical})
		s.commitMu.Unlock()
		if ownerChanged {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
	} else if cascaded <= maxSubtreeEvictChildren && (!hasDisp || dispIsDir == 0) {
		s.invalidateStatsCache()
		evictIDs := make([]string, 0, 2+len(childIDs))
		evictIDs = append(evictIDs, itemID)
		if hasDisp && dispID != "" {
			evictIDs = append(evictIDs, dispID)
		}
		evictIDs = append(evictIDs, childIDs...)
		evictPaths := make([]string, 0, 2+len(childPaths))
		evictPaths = append(evictPaths, oldPath, newCanonical)
		evictPaths = append(evictPaths, childPaths...)
		s.evictReadCache(evictIDs, evictPaths)
		s.commitMu.Unlock()
		dispOwnerChanged := hasDisp && strings.TrimSpace(dispOwner) != ""
		if s.hasAnyOwnerOverridesLoaded() || strings.TrimSpace(oldPermOwner) != "" || dispOwnerChanged {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
		if childSymlinked {
			s.refreshSymlinkPaths()
		}
	} else {
		s.invalidateStatsCache()
		s.invalidateReadCacheAll()
		s.commitMu.Unlock()
		if s.hasRootOwnerLoaded() {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
		s.refreshSymlinkPaths()
	}
	return updated, nil
}

// RenameEntryAtomic atomically replaces any existing entry at newPath, records a
// remote deletion tombstone for the displaced entry (when applicable), and moves
// itemID to newPath in a single SQLite transaction so concurrent readers never
// observe an ENOENT gap. The moved entry receives a generation strictly greater
// than the displaced tombstone's generation.
func (s *SQLiteStore) RenameEntryAtomic(ctx context.Context, itemID, newParentID, newPath string, suppressDisplacedTombstone bool) (*Entry, *Entry, bool, error) {
	s.tombMutationMu.Lock()
	defer s.tombMutationMu.Unlock()

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, false, err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		oldPath       string
		oldRemotePath string
		isDir         int
		syncState     string
		origPath      string
		oldPermOwner  string
	)
	err = tx.StmtContext(ctx, s.stmtWriteRenameSelect).QueryRowContext(ctx, itemID).Scan(&oldPath, &oldRemotePath, &isDir, &syncState, &origPath, &oldPermOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, false, ErrNotFound
	}
	if err != nil {
		return nil, nil, false, err
	}
	if oldRemotePath == "" {
		oldRemotePath = oldPath
	}

	newCanonical := NormalizePath(newPath)
	parentDir, newName := SplitParentAndName(newCanonical)
	dirPath := parentDir
	if newCanonical == "" {
		dirPath = rootParentSentinel
		newName = ""
	}

	var disp *Entry
	dEntry, dErr := scanEntry(tx.QueryRowContext(ctx, `SELECT `+entrySelectCols+` FROM entries WHERE path = ? AND item_id != ?`, newCanonical, itemID))
	if dErr == nil {
		disp = dEntry
	} else if !errors.Is(dErr, ErrNotFound) && !errors.Is(dErr, sql.ErrNoRows) {
		return nil, nil, false, dErr
	}
	if disp != nil {
		if isDir == 0 && disp.IsDir {
			return nil, nil, false, syscall.EISDIR
		}
		if isDir == 1 && !disp.IsDir {
			return nil, nil, false, syscall.ENOTDIR
		}
	}

	var snap *incrementalStatsSnap
	defer func() { s.releaseIncrementalStatsTx(snap) }()
	var affectedIDs []string
	if isDir == 0 {
		affectedIDs = []string{itemID}
		if disp != nil && !disp.IsDir {
			affectedIDs = append(affectedIDs, disp.ItemID)
		}
		snap = s.beginIncrementalStatsTx(ctx, tx, affectedIDs...)
	}

	var (
		addedTombs   []tombMirrorUpdate
		tombCreated  bool
		trashDeleted int64
	)
	if disp != nil {
		shouldTomb := !suppressDisplacedTombstone &&
			disp.SyncState != SyncDirtyNew &&
			!strings.HasPrefix(disp.ItemID, "local:") &&
			!strings.HasPrefix(disp.ItemID, "pending:")
		if shouldTomb {
			tRemote := disp.RemotePath
			if tRemote == "" {
				tRemote = disp.Path
			}
			tRemoteLower := strings.ToLower(tRemote)
			var (
				ancCovered bool
				aErr       error
			)
			if covered, loaded := s.hasTombstoneAncestorInRAM(tRemoteLower, disp.ParentID); loaded {
				ancCovered = covered
			} else {
				ancCovered, aErr = hasTombstoneAncestorTx(ctx, tx.QueryRowContext, tRemote, disp.ParentID)
				if aErr != nil {
					return nil, nil, false, aErr
				}
			}
			if !ancCovered {
				tIsDir := 0
				if disp.IsDir {
					tIsDir = 1
				}
				deleteGen := s.genCounter.Add(1)
				nowNs := time.Now().UTC().UnixNano()
				if _, err := tx.StmtContext(ctx, s.stmtWriteInsertTombstone).ExecContext(ctx, disp.ItemID, disp.ParentID, tRemote, tRemoteLower, tIsDir, deleteGen, nowNs); err != nil {
					return nil, nil, false, err
				}
				addedTombs = append(addedTombs, tombMirrorUpdate{
					id: disp.ItemID,
					entry: tombMirrorEntry{
						pathLower: tRemoteLower,
						isDir:     disp.IsDir,
						gen:       deleteGen,
					},
				})
				tombCreated = true
			}
		}
		if !s.remoteTrashLoaded.Load() || s.remoteTrashCount.Load() > 0 {
			tRes, err := tx.StmtContext(ctx, s.stmtWriteDeleteRemoteTrashLocal).ExecContext(ctx, disp.ItemID)
			if err != nil {
				return nil, nil, false, err
			}
			trashDeleted, _ = tRes.RowsAffected()
		}
		if _, err := tx.StmtContext(ctx, s.stmtWriteDeleteEntryByID).ExecContext(ctx, disp.ItemID); err != nil {
			return nil, nil, false, err
		}
	}

	newRemotePath, rErr := s.resolveRemotePathTx(ctx, tx, itemID, newCanonical, isDir == 1, "", true)
	if rErr != nil {
		return nil, nil, false, rErr
	}
	newRemoteLower := strings.ToLower(newRemotePath)

	curSync := NormalizeSyncState(SyncState(syncState))
	newSync := curSync
	if curSync == SyncClean {
		newSync = SyncDirtyMeta
	}
	newOrig := NormalizePath(origPath)
	if newOrig == "" && curSync != SyncDirtyNew {
		newOrig = oldRemotePath
	}

	cascaded := 0
	var (
		childIDs       []string
		childPaths     []string
		childSymlinked bool
	)
	if isDir == 1 && oldPath != "" && oldPath != newCanonical {
		var cErr error
		cascaded, childIDs, childPaths, childSymlinked, cErr = s.cascadeDirRenameTx(ctx, tx, oldPath, newCanonical, oldRemotePath, newRemotePath, newSync != SyncClean)
		if cErr != nil {
			return nil, nil, false, cErr
		}
	}

	// Strictly greater than deleteGen so barrier checks see this replacement as newer than the displaced tombstone.
	gen := s.genCounter.Add(1)
	if _, err := tx.StmtContext(ctx, s.stmtWriteRenameUpdate).ExecContext(ctx, newParentID, newCanonical, dirPath, newRemotePath, newRemoteLower, newName, string(newSync), newOrig, strings.ToLower(newOrig), gen, itemID); err != nil {
		return nil, nil, false, err
	}

	updated, err := scanEntry(tx.StmtContext(ctx, s.stmtWriteSelectEntryFull).QueryRowContext(ctx, itemID))
	if err != nil {
		return nil, nil, false, err
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return nil, nil, false, err
	}
	if newOrig != "" || cascaded > 0 {
		s.markOrigMovesNonZeroLocked()
	}
	if isDir == 0 {
		s.commitIncrementalStats(snap)
		s.evictReadCache(affectedIDs, []string{oldPath, newCanonical})
		s.commitMu.Unlock()
		if strings.HasSuffix(oldPath, rclonelinkSuffix) || strings.HasSuffix(newCanonical, rclonelinkSuffix) {
			s.refreshSymlinkPaths()
		}
	} else if cascaded == 0 {
		dispOwnerChanged := disp != nil && strings.TrimSpace(disp.PermOwner) != ""
		ownerChanged := strings.TrimSpace(oldPermOwner) != "" || dispOwnerChanged
		if ownerChanged {
			s.invalidateStatsCache()
		}
		evictIDs := []string{itemID}
		if disp != nil && disp.ItemID != "" {
			evictIDs = append(evictIDs, disp.ItemID)
		}
		s.evictReadCache(evictIDs, []string{oldPath, newCanonical})
		s.commitMu.Unlock()
		if ownerChanged {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
	} else if cascaded <= maxSubtreeEvictChildren && (disp == nil || !disp.IsDir) {
		s.invalidateStatsCache()
		evictIDs := make([]string, 0, 2+len(childIDs))
		evictIDs = append(evictIDs, itemID)
		if disp != nil && disp.ItemID != "" {
			evictIDs = append(evictIDs, disp.ItemID)
		}
		evictIDs = append(evictIDs, childIDs...)
		evictPaths := make([]string, 0, 2+len(childPaths))
		evictPaths = append(evictPaths, oldPath, newCanonical)
		evictPaths = append(evictPaths, childPaths...)
		s.evictReadCache(evictIDs, evictPaths)
		s.commitMu.Unlock()
		dispOwnerChanged := disp != nil && strings.TrimSpace(disp.PermOwner) != ""
		if s.hasAnyOwnerOverridesLoaded() || strings.TrimSpace(oldPermOwner) != "" || dispOwnerChanged {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
		if childSymlinked {
			s.refreshSymlinkPaths()
		}
	} else {
		s.invalidateStatsCache()
		s.invalidateReadCacheAll()
		s.commitMu.Unlock()
		if s.hasRootOwnerLoaded() {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
		s.refreshSymlinkPaths()
	}
	if trashDeleted > 0 {
		s.refreshRemoteTrashCount()
	}
	if len(addedTombs) > 0 {
		s.upsertTombstoneMirrorEntriesLocked(addedTombs)
	}
	return updated, disp, tombCreated, nil
}

// MarkEntrySyncedClean atomically marks itemID clean (or dirty_meta when mod_time_ns
// changed relative to expectedModTime) only if generation (and optional expectedSyncState)
// still match the snapshot observed before the remote operation completed.
func (s *SQLiteStore) MarkEntrySyncedClean(
	ctx context.Context,
	itemID string,
	expectedGen int64,
	expectedSyncState SyncState,
	expectedModTime time.Time,
	size int64,
	quickXorHash string,
) (bool, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	var expModNs int64
	if !expectedModTime.IsZero() {
		expModNs = expectedModTime.UTC().UnixNano()
	}
	qxh := strings.ToLower(quickXorHash)

	where := `item_id = ? AND generation = ?`
	args := []any{
		size, size,
		size, size,
		qxh, qxh,
		qxh, qxh,
		expModNs, expModNs,
		itemID,
		expectedGen,
	}
	if expectedSyncState != "" {
		where += ` AND sync_state = ?`
		args = append(args, string(expectedSyncState))
	}

	snap := s.beginIncrementalStatsTx(ctx, tx, itemID)
	defer s.releaseIncrementalStatsTx(snap)
	res, err := tx.ExecContext(ctx, `
UPDATE entries
SET orig_path = '',
    orig_path_lower = '',
    size = CASE WHEN is_dir = 0 AND ? >= 0 THEN ? ELSE size END,
    remote_size = CASE WHEN is_dir = 0 AND ? >= 0 THEN ? ELSE remote_size END,
    quick_xor_hash = CASE WHEN is_dir = 0 AND ? != '' THEN ? ELSE quick_xor_hash END,
    remote_hash = CASE WHEN is_dir = 0 AND ? != '' THEN ? ELSE remote_hash END,
    sync_state = CASE
        WHEN is_dir = 0 AND ? > 0 AND mod_time_ns != ? THEN 'dirty_meta'
        ELSE 'clean'
    END
WHERE `+where, args...)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return false, err
	}
	if n > 0 {
		s.commitIncrementalStats(snap)
		var paths []string
		if snap != nil {
			paths = snap.paths
		}
		s.evictReadCache([]string{itemID}, paths)
	}
	s.commitMu.Unlock()
	if n > 0 && s.origMovesNonZero.Load() {
		s.refreshOrigMovesNonZero(ctx)
	}
	return n > 0, nil
}

// PromoteEntryToDirtyNew atomically converts itemID to dirty_new (clearing orig_path)
// only if its generation still matches expectedGen.
func (s *SQLiteStore) PromoteEntryToDirtyNew(ctx context.Context, itemID string, expectedGen int64) (bool, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	snap := s.beginIncrementalStatsTx(ctx, tx, itemID)
	defer s.releaseIncrementalStatsTx(snap)
	res, err := tx.ExecContext(ctx, `
UPDATE entries
SET sync_state = 'dirty_new',
    orig_path = '',
    orig_path_lower = ''
WHERE item_id = ? AND generation = ?
`, itemID, expectedGen)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return false, err
	}
	if n > 0 {
		s.commitIncrementalStats(snap)
		var paths []string
		if snap != nil {
			paths = snap.paths
		}
		s.evictReadCache([]string{itemID}, paths)
	}
	s.commitMu.Unlock()
	if n > 0 && s.origMovesNonZero.Load() {
		s.refreshOrigMovesNonZero(ctx)
	}
	return n > 0, nil
}

type upsertPreload struct {
	hasExisting      bool
	oldPath          string
	oldRemotePath    string
	oldIsDir         int
	oldGen           int64
	oldModNs         int64
	oldQXH           string
	oldSize          int64
	oldPermMode      int64
	oldPermOwner     string
	oldPermGroup     string
	oldPermUpdatedNs int64
	hasDisp          bool
	dispID           string
	dispIsDir        int
	dispMode         int64
	dispOwner        string
	dispGroup        string
	dispUpd          int64
}

func (s *SQLiteStore) upsertEntriesTx(ctx context.Context, tx *sql.Tx, entries []Entry) error {
	return s.upsertEntriesTxWithPreload(ctx, tx, entries, nil)
}

func (s *SQLiteStore) upsertEntriesTxWithPreload(ctx context.Context, tx *sql.Tx, entries []Entry, preloaded []upsertPreload) error {
	stmt := tx.StmtContext(ctx, s.stmtWriteUpsertEntry)
	defer stmt.Close()
	delDispStmt := tx.StmtContext(ctx, s.stmtWriteDeleteDisplacedByPath)
	defer delDispStmt.Close()
	var metaStmt, dispStmt *sql.Stmt
	if preloaded == nil {
		metaStmt = tx.StmtContext(ctx, s.stmtWriteSelectEntryUpsertMeta)
		defer metaStmt.Close()
		dispStmt = tx.StmtContext(ctx, s.stmtWriteSelectDisplacedByPath)
		defer dispStmt.Close()
	}

	allowParentCache := len(entries) == 1
	for i, e := range entries {
		canonical := NormalizePath(e.Path)
		parentDir, derivedName := SplitParentAndName(canonical)
		name := e.Name
		if canonical == "" {
			name = ""
		} else if name == "" {
			name = derivedName
		}
		dirPath := parentDir
		if canonical == "" {
			dirPath = rootParentSentinel
			if e.ItemID != "" && e.ItemID != "root" {
				if _, err := tx.ExecContext(ctx, `DELETE FROM entries WHERE item_id = 'root' AND path = ''`); err != nil {
					return err
				}
			}
		}

		syncSt := NormalizeSyncState(e.SyncState)
		qxhLower := strings.ToLower(e.QuickXorHash)
		remoteHash := strings.ToLower(e.RemoteHash)
		remoteSize := e.RemoteSize
		origPath := NormalizePath(e.OrigPath)
		if syncSt == SyncClean {
			if remoteHash == "" {
				remoteHash = qxhLower
			}
			if remoteSize == 0 && e.Size > 0 {
				remoteSize = e.Size
			}
			origPath = ""
		}

		var (
			hasExisting      bool
			oldPath          string
			oldRemotePath    string
			oldIsDir         int
			oldGen           int64
			oldModNs         int64
			oldQXH           string
			oldSize          int64
			oldPermMode      int64
			oldPermOwner     string
			oldPermGroup     string
			oldPermUpdatedNs int64
		)
		if preloaded != nil {
			pr := preloaded[i]
			hasExisting = pr.hasExisting
			oldPath = pr.oldPath
			oldRemotePath = pr.oldRemotePath
			oldIsDir = pr.oldIsDir
			oldGen = pr.oldGen
			oldModNs = pr.oldModNs
			oldQXH = pr.oldQXH
			oldSize = pr.oldSize
			oldPermMode = pr.oldPermMode
			oldPermOwner = pr.oldPermOwner
			oldPermGroup = pr.oldPermGroup
			oldPermUpdatedNs = pr.oldPermUpdatedNs
		} else {
			err := metaStmt.QueryRowContext(ctx, e.ItemID).Scan(&oldPath, &oldRemotePath, &oldIsDir, &oldGen, &oldModNs, &oldQXH, &oldSize, &oldPermMode, &oldPermOwner, &oldPermGroup, &oldPermUpdatedNs)
			hasExisting = err == nil
			if hasExisting && oldIsDir == 1 && oldPath != "" && oldPath != canonical {
				targetRemote := NormalizePath(e.RemotePath)
				if targetRemote == "" {
					var rErr error
					targetRemote, rErr = s.resolveRemotePathTx(ctx, tx, e.ItemID, canonical, true, "", allowParentCache)
					if rErr != nil {
						return rErr
					}
				}
				if oldRemotePath == "" {
					oldRemotePath = oldPath
				}
				if _, _, _, _, err := s.cascadeDirRenameTx(ctx, tx, oldPath, canonical, oldRemotePath, targetRemote, syncSt != SyncClean); err != nil {
					return err
				}
			} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}

		isDirInt := 0
		if e.IsDir || canonical == "" {
			isDirInt = 1
		}

		permMode := int64(e.PermMode)
		permOwner := strings.TrimSpace(e.PermOwner)
		permGroup := strings.TrimSpace(e.PermGroup)
		permUpdatedNs := e.PermUpdatedNs
		if hasExisting && oldPermUpdatedNs > permUpdatedNs {
			permMode = oldPermMode
			permOwner = oldPermOwner
			permGroup = oldPermGroup
			permUpdatedNs = oldPermUpdatedNs
		} else if !hasExisting && permUpdatedNs == 0 && permMode == 0 && permOwner == "" && permGroup == "" {
			// If a provisional item at the same path is being replaced directly by its remote item_id,
			// preserve any newer permission override previously set at path.
			if preloaded != nil {
				pr := preloaded[i]
				if pr.hasDisp && pr.dispUpd > 0 {
					permMode = pr.dispMode
					permOwner = pr.dispOwner
					permGroup = pr.dispGroup
					permUpdatedNs = pr.dispUpd
				}
			} else {
				var pID string
				var pIsDir int
				var pMode, pUpd int64
				var pOwner, pGroup string
				if pErr := dispStmt.QueryRowContext(ctx, canonical, e.ItemID).Scan(&pID, &pIsDir, &pMode, &pOwner, &pGroup, &pUpd); pErr == nil && pUpd > 0 {
					permMode = pMode
					permOwner = pOwner
					permGroup = pGroup
					permUpdatedNs = pUpd
				}
			}
		}

		// Delete any displaced item at the exact same local path BEFORE resolving remote_path
		// so replacing a pending:* row never falsely triggers a case-collision suffix.
		if preloaded == nil || preloaded[i].hasDisp {
			if _, err := delDispStmt.ExecContext(ctx, canonical, e.ItemID); err != nil {
				return err
			}
		}

		explicitRemote := NormalizePath(e.RemotePath)
		if explicitRemote == "" && hasExisting && oldPath == canonical && oldRemotePath != "" {
			explicitRemote = oldRemotePath
		}
		remotePath, rErr := s.resolveRemotePathTx(ctx, tx, e.ItemID, canonical, isDirInt == 1, explicitRemote, allowParentCache)
		if rErr != nil {
			return rErr
		}
		remoteLower := strings.ToLower(remotePath)

		gen := e.Generation
		if gen <= 0 {
			if oldGen > 0 {
				gen = oldGen
			} else {
				gen = s.genCounter.Add(1)
			}
		}

		modNs := e.ModTime.UTC().UnixNano()
		if e.ModTime.IsZero() {
			modNs = time.Now().UTC().UnixNano()
		} else if hasExisting && syncSt == SyncClean && oldModNs > 0 && (oldModNs%int64(time.Second)) != 0 {
			// Microsoft Graph / OneDrive truncates LastModifiedDateTime to whole seconds (or milliseconds).
			// Preserve local sub-second nanosecond precision (e.g. from cp -p / Meld / rsync utimensat)
			// whenever the remote item's whole-second timestamp and content hash/size are unchanged!
			oldTime := time.Unix(0, oldModNs).UTC()
			newTime := e.ModTime.UTC()
			coarseRemote := (newTime.Nanosecond() % 1_000_000) == 0
			sameSecond := oldTime.Truncate(time.Second).Equal(newTime.Truncate(time.Second))
			sameContent := isDirInt == 1 || (qxhLower != "" && qxhLower == oldQXH && e.Size == oldSize)
			if coarseRemote && sameSecond && sameContent {
				modNs = oldModNs
			}
		}

		if _, err := stmt.ExecContext(ctx,
			e.ItemID,
			e.ParentID,
			canonical,
			dirPath,
			remotePath,
			remoteLower,
			name,
			isDirInt,
			e.Size,
			modNs,
			qxhLower,
			e.ETag,
			string(syncSt),
			remoteHash,
			remoteSize,
			origPath,
			strings.ToLower(origPath),
			gen,
			permMode,
			permOwner,
			permGroup,
			permUpdatedNs,
		); err != nil {
			return fmt.Errorf("metadb: upsert %q (%s): %w", canonical, e.ItemID, err)
		}
	}
	return nil
}

func joinRemotePath(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "/" + name
}

// resolveRemotePathTx returns the OneDrive remote path for localPath within tx.
// Explicit remote paths are preserved as-is; otherwise the child name inherits
// its parent directory's remote path and appends EncodeCaseSegment only when a
// different item_id already occupies that case-insensitive remote slot.
func (s *SQLiteStore) resolveRemotePathTx(ctx context.Context, tx *sql.Tx, itemID, localPath string, isDir bool, explicitRemotePath string, allowParentCache bool) (string, error) {
	if explicitRemotePath != "" {
		return NormalizePath(explicitRemotePath), nil
	}
	canonical := NormalizePath(localPath)
	if canonical == "" {
		return "", nil
	}
	parentDir, name := SplitParentAndName(canonical)
	parentRemote := parentDir
	if parentDir != "" {
		resolved := false
		if allowParentCache {
			if pe, exists, hit := s.getCachedPath(parentDir); hit && exists && pe != nil {
				if pr := pe.EffectiveRemotePath(); pr != "" {
					parentRemote = pr
				}
				resolved = true
			}
		}
		if !resolved {
			prStmt := tx.StmtContext(ctx, s.stmtWriteLookupParentRemotePath)
			var pr string
			err := prStmt.QueryRowContext(ctx, parentDir).Scan(&pr)
			_ = prStmt.Close()
			if err == nil && pr != "" {
				parentRemote = pr
			}
		}
	}
	cand := joinRemotePath(parentRemote, name)
	chkStmt := tx.StmtContext(ctx, s.stmtWriteCheckRemotePathCollision)
	var existingID string
	err := chkStmt.QueryRowContext(ctx, strings.ToLower(cand), itemID).Scan(&existingID)
	_ = chkStmt.Close()
	if errors.Is(err, sql.ErrNoRows) {
		return cand, nil
	}
	if err != nil {
		return "", err
	}
	return joinRemotePath(parentRemote, EncodeCaseSegment(name, isDir)), nil
}

const maxSubtreeEvictChildren = 512

func (s *SQLiteStore) cascadeDirRenameTx(ctx context.Context, tx *sql.Tx, oldDirPath, newDirPath, oldRemoteDir, newRemoteDir string, preserveChildOrigPath bool) (int, []string, []string, bool, error) {
	selStmt := tx.StmtContext(ctx, s.stmtWriteCascadeSelect)
	defer selStmt.Close()
	rows, err := selStmt.QueryContext(ctx, oldDirPath+"/", oldDirPath+"0")
	if err != nil {
		return 0, nil, nil, false, err
	}
	type childUpdate struct {
		id         string
		path       string
		remotePath string
		origPath   string
	}
	var (
		updates        []childUpdate
		childIDs       []string
		childPaths     []string
		symlinkTouched bool
	)
	if oldRemoteDir == "" {
		oldRemoteDir = oldDirPath
	}
	if newRemoteDir == "" {
		newRemoteDir = newDirPath
	}
	oldRemoteLower := strings.ToLower(oldRemoteDir)
	for rows.Next() {
		var id, p, rPath, st, orig string
		if err := rows.Scan(&id, &p, &rPath, &st, &orig); err != nil {
			rows.Close()
			return 0, nil, nil, false, err
		}
		if rPath == "" {
			rPath = p
		}
		newOrig := orig
		if preserveChildOrigPath && newOrig == "" && NormalizeSyncState(SyncState(st)) != SyncDirtyNew {
			newOrig = rPath
		} else if !preserveChildOrigPath {
			if orig != "" && strings.HasPrefix(strings.ToLower(orig), oldRemoteLower+"/") && NormalizeSyncState(SyncState(st)) == SyncClean {
				newOrig = ""
			}
		}
		suffix := p[len(oldDirPath):] // preserves "/..."
		newPath := newDirPath + suffix
		newRemotePath := rPath
		if strings.HasPrefix(strings.ToLower(rPath), oldRemoteLower+"/") {
			newRemotePath = newRemoteDir + rPath[len(oldRemoteDir):]
		} else {
			newRemotePath = newRemoteDir + suffix
		}
		if !symlinkTouched && (strings.HasSuffix(p, rclonelinkSuffix) || strings.HasSuffix(newPath, rclonelinkSuffix)) {
			symlinkTouched = true
		}
		updates = append(updates, childUpdate{id: id, path: newPath, remotePath: newRemotePath, origPath: newOrig})
		if len(updates) <= maxSubtreeEvictChildren {
			childIDs = append(childIDs, id)
			childPaths = append(childPaths, p, newPath)
		} else {
			childIDs = nil
			childPaths = nil
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, nil, nil, false, err
	}

	childGen := s.genCounter.Add(1)
	updStmt := tx.StmtContext(ctx, s.stmtWriteCascadeUpdate)
	defer updStmt.Close()
	for _, u := range updates {
		parentDir, name := SplitParentAndName(u.path)
		if _, err := updStmt.ExecContext(ctx,
			u.path, parentDir, u.remotePath, strings.ToLower(u.remotePath), name, u.origPath, strings.ToLower(u.origPath), childGen, u.id,
		); err != nil {
			return 0, nil, nil, false, err
		}
	}
	return len(updates), childIDs, childPaths, symlinkTouched, nil
}

// RebindItemID atomically replaces a provisional local item_id (e.g. "pending:...")
// with the real OneDrive item_id across entries, child parent_id references, and blobs
// without changing blob_key (so open local OS file descriptors remain valid).
func (s *SQLiteStore) RebindItemID(ctx context.Context, oldItemID string, updated Entry) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	targetPathLower := NormalizePath(updated.Path)
	newOwner := strings.TrimSpace(updated.PermOwner)
	canIncremental := targetPathLower != "" && newOwner == ""
	samePathDirRebind := false
	var affectedIDs []string
	var snap *incrementalStatsSnap
	defer func() { s.releaseIncrementalStatsTx(snap) }()

	var (
		hasOldRow     bool
		oldParentID   string
		oldPathLower  string
		oldRemotePath string
		oldName       string
		oldIsDir      int
		oldSize       int64
		oldModNs      int64
		oldSyncState  string
		oldOrigPath   string
		oldGen        int64
		oldPermMode   int64
		oldPermOwner  string
		oldPermGroup  string
		oldPermUpd    int64
	)
	if oldItemID != "" {
		qErr := tx.StmtContext(ctx, s.stmtWriteRebindSelectOld).QueryRowContext(ctx, oldItemID).Scan(
			&oldParentID, &oldPathLower, &oldRemotePath, &oldName, &oldIsDir, &oldSize, &oldModNs, &oldSyncState, &oldOrigPath, &oldGen,
			&oldPermMode, &oldPermOwner, &oldPermGroup, &oldPermUpd,
		)
		if qErr == nil {
			hasOldRow = true
		} else if !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}
	}
	_ = oldSyncState

	// If a concurrent RenameEntry moved oldItemID (or an ancestor folder) while
	// the caller was uploading, preserve the newer path/parent/remote_path and
	// mark the entry dirty_meta so the upload worker moves it on OneDrive.
	if hasOldRow && oldPathLower != "" && targetPathLower != "" && oldPathLower != targetPathLower &&
		updated.Generation > 0 && oldGen > updated.Generation {
		uploadedRemote := updated.EffectiveRemotePath()
		updated.ParentID = oldParentID
		updated.Path = oldPathLower
		updated.RemotePath = oldRemotePath
		updated.Name = oldName
		updated.Generation = oldGen
		targetPathLower = oldPathLower
		if oldOrigPath != "" {
			updated.OrigPath = oldOrigPath
		} else {
			updated.OrigPath = uploadedRemote
		}
		if updated.SyncState == SyncClean {
			updated.SyncState = SyncDirtyMeta
		}
	}

	var (
		hasRebindDisp bool
		rebindDispID  string
		hasCollide    bool
	)
	if updated.IsDir {
		if targetPathLower != "" && hasOldRow && oldIsDir == 1 && oldPathLower == targetPathLower && newOwner == oldPermOwner {
			var dispID string
			if dErr := tx.StmtContext(ctx, s.stmtWriteRebindCheckDirDisplace).QueryRowContext(ctx, targetPathLower, oldItemID, updated.ItemID).Scan(&dispID); errors.Is(dErr, sql.ErrNoRows) {
				samePathDirRebind = true
				affectedIDs = []string{oldItemID, updated.ItemID}
			}
		}
		canIncremental = false
	} else if canIncremental {
		affectedIDs = []string{oldItemID, updated.ItemID}
		var dispID, dispOwner string
		var dispIsDir int
		if qErr := tx.StmtContext(ctx, s.stmtWriteRebindSelectByPath).QueryRowContext(ctx, targetPathLower).Scan(&dispID, &dispIsDir, &dispOwner); qErr == nil {
			hasRebindDisp = true
			rebindDispID = dispID
			if dispIsDir == 1 || dispOwner != "" {
				canIncremental = false
			} else if dispID != oldItemID && dispID != updated.ItemID {
				affectedIDs = append(affectedIDs, dispID)
			}
		}
		if hasOldRow && (oldIsDir == 1 || oldPermOwner != "") {
			canIncremental = false
		}
		if canIncremental {
			snap = s.beginIncrementalStatsTx(ctx, tx, affectedIDs...)
		}
	}

	if oldItemID != "" && updated.ItemID != "" && oldItemID != updated.ItemID {
		// Reject rebinding onto an item_id that currently belongs to a different dirty entry.
		var collidePath, collideSync string
		if cErr := tx.StmtContext(ctx, s.stmtWriteRebindCheckCollide).QueryRowContext(ctx, updated.ItemID).Scan(&collidePath, &collideSync); cErr == nil {
			hasCollide = true
			if collidePath != targetPathLower && NormalizeSyncState(SyncState(collideSync)) != SyncClean {
				return fmt.Errorf("%w: %s (existing path=%q, target path=%q)", ErrItemIDConflict, updated.ItemID, collidePath, targetPathLower)
			}
		} else if !errors.Is(cErr, sql.ErrNoRows) {
			return cErr
		}
		// If oldItemID was concurrently deleted/displaced (e.g. by os.replace) and
		// updated.ItemID is not already rebound at targetPathLower, abort rather than
		// resurrecting the stale row and clobbering the replacement.
		if !hasOldRow && !(hasCollide && collidePath == targetPathLower) {
			return ErrNotFound
		}

		if hasOldRow {
			if oldPermUpd > updated.PermUpdatedNs {
				updated.PermMode = uint32(oldPermMode)
				updated.PermOwner = oldPermOwner
				updated.PermGroup = oldPermGroup
				updated.PermUpdatedNs = oldPermUpd
			}
			// Preserve concurrent Flush/FinalizeWriterClose/utimensat updates that landed
			// between the upload worker's pre-commit read and this transaction!
			if updated.IsDirty() {
				updated.Size = oldSize
				if oldModNs > 0 {
					updated.ModTime = time.Unix(0, oldModNs).UTC()
				}
			} else if oldModNs > 0 && !updated.ModTime.IsZero() && oldModNs != updated.ModTime.UTC().UnixNano() {
				updated.ModTime = time.Unix(0, oldModNs).UTC()
				updated.SyncState = SyncDirtyMeta
			}
		}
		// Only replace the destination's blob row when oldItemID actually has one;
		// otherwise a concurrent rebind (e.g. from /delta) already moved the blob row.
		var hasOldBlob int
		bErr := tx.StmtContext(ctx, s.stmtWriteRebindHasOldBlob).QueryRowContext(ctx, oldItemID).Scan(&hasOldBlob)
		if bErr == nil {
			if _, err := tx.StmtContext(ctx, s.stmtDeleteBlob).ExecContext(ctx, updated.ItemID); err != nil {
				return err
			}
			if _, err := tx.StmtContext(ctx, s.stmtWriteRebindMoveBlob).ExecContext(ctx, updated.ItemID, oldItemID); err != nil {
				return err
			}
		} else if !errors.Is(bErr, sql.ErrNoRows) {
			return bErr
		}
		if updated.IsDir || (hasOldRow && oldIsDir == 1) {
			if _, err := tx.StmtContext(ctx, s.stmtWriteRebindReparent).ExecContext(ctx, updated.ItemID, oldItemID); err != nil {
				return err
			}
		}
		if _, err := tx.StmtContext(ctx, s.stmtWriteDeleteEntryByID).ExecContext(ctx, oldItemID); err != nil {
			return err
		}
	}
	var rebindPreload []upsertPreload
	if canIncremental && !updated.IsDir && !(hasOldRow && oldIsDir == 1) && targetPathLower != "" &&
		!hasCollide && (!hasRebindDisp || rebindDispID == oldItemID) {
		rebindPreload = []upsertPreload{{hasExisting: false, hasDisp: false}}
	}
	if err := s.upsertEntriesTxWithPreload(ctx, tx, []Entry{updated}, rebindPreload); err != nil {
		return err
	}
	rebindMoved := oldItemID != "" && updated.ItemID != "" && oldItemID != updated.ItemID
	if rebindMoved {
		s.rebindInFlight.Add(1)
		defer s.rebindInFlight.Add(-1)
	}
	setsOrigPath := NormalizePath(updated.OrigPath) != ""
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	if setsOrigPath {
		s.markOrigMovesNonZeroLocked()
	}
	if samePathDirRebind && !hasCollide {
		s.evictReadCache(affectedIDs, []string{targetPathLower})
		s.commitMu.Unlock()
	} else if snap != nil {
		symTouched := strings.HasSuffix(targetPathLower, rclonelinkSuffix) ||
			(hasOldRow && strings.HasSuffix(oldPathLower, rclonelinkSuffix))
		if !symTouched {
			for _, p := range snap.paths {
				if strings.HasSuffix(p, rclonelinkSuffix) {
					symTouched = true
					break
				}
			}
		}
		s.commitIncrementalStats(snap)
		evictPaths := append([]string{targetPathLower}, snap.paths...)
		if hasOldRow && oldPathLower != "" {
			evictPaths = append(evictPaths, oldPathLower)
		}
		s.evictReadCache(affectedIDs, evictPaths)
		s.commitMu.Unlock()
		if symTouched {
			s.refreshSymlinkPaths()
		}
	} else {
		s.invalidateStatsCache()
		s.invalidateReadCacheAll()
		s.commitMu.Unlock()
		if updated.PermOwner != "" || s.hasRootOwnerLoaded() {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
		s.refreshSymlinkPaths()
	}
	if !setsOrigPath && s.origMovesNonZero.Load() {
		s.refreshOrigMovesNonZero(ctx)
	}
	if rebindMoved {
		s.notifyRebindHooks(oldItemID, updated.ItemID)
	}
	return nil
}

// AddRebindHook registers fn to be invoked after RebindItemID commits an item_id change.
func (s *SQLiteStore) AddRebindHook(fn func(oldID, newID string)) {
	if fn == nil {
		return
	}
	s.rebindHooksMu.Lock()
	next := make([]func(oldID, newID string), len(s.rebindHooks)+1)
	copy(next, s.rebindHooks)
	next[len(s.rebindHooks)] = fn
	s.rebindHooks = next
	s.rebindHooksPtr.Store(&next)
	s.rebindHooksMu.Unlock()
}

// HasRebindInFlight reports whether an item_id rebind commit or hook dispatch is in progress.
func (s *SQLiteStore) HasRebindInFlight() bool {
	return s.rebindInFlight.Load() > 0
}

func (s *SQLiteStore) notifyRebindHooks(oldID, newID string) {
	ptr := s.rebindHooksPtr.Load()
	if ptr == nil {
		return
	}
	for _, fn := range *ptr {
		fn(oldID, newID)
	}
}

// DeleteByID removes an entry and (if it is a directory) all of its descendants from entries
// without recording a remote deletion tombstone (used when applying remote /delta deletions).
func (s *SQLiteStore) DeleteByID(ctx context.Context, itemID string) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var pKey, permOwner string
	var isDir int
	err = tx.QueryRowContext(ctx, `SELECT path, is_dir, perm_owner FROM entries WHERE item_id = ?`, itemID).Scan(&pKey, &isDir, &permOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}

	var snap *incrementalStatsSnap
	defer func() { s.releaseIncrementalStatsTx(snap) }()
	if isDir == 0 && pKey != "" {
		snap = s.beginIncrementalStatsTx(ctx, tx, itemID)
	}

	var (
		deletedRows  int64
		trashDeleted int64
	)
	if isDir == 1 && pKey != "" {
		if !s.remoteTrashLoaded.Load() || s.remoteTrashCount.Load() > 0 {
			tRes, err := tx.ExecContext(ctx, `
DELETE FROM remote_trash WHERE local_item_id IN (
	SELECT item_id FROM entries WHERE path = ? OR (path > ? AND path < ?)
)`, pKey, pKey+"/", pKey+"0")
			if err != nil {
				return err
			}
			trashDeleted, _ = tRes.RowsAffected()
		}
		delRes, err := tx.ExecContext(ctx, `
DELETE FROM entries WHERE path = ? OR (path > ? AND path < ?)
`, pKey, pKey+"/", pKey+"0")
		if err != nil {
			return err
		}
		deletedRows, _ = delRes.RowsAffected()
	} else if pKey != "" {
		if !s.remoteTrashLoaded.Load() || s.remoteTrashCount.Load() > 0 {
			tRes, err := tx.StmtContext(ctx, s.stmtWriteDeleteRemoteTrashLocal).ExecContext(ctx, itemID)
			if err != nil {
				return err
			}
			trashDeleted, _ = tRes.RowsAffected()
		}
		if _, err := tx.StmtContext(ctx, s.stmtWriteDeleteEntryByID).ExecContext(ctx, itemID); err != nil {
			return err
		}
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	if isDir == 0 && pKey != "" {
		s.commitIncrementalStats(snap)
		s.evictReadCache([]string{itemID}, []string{pKey})
		s.commitMu.Unlock()
		if strings.HasSuffix(pKey, rclonelinkSuffix) {
			s.refreshSymlinkPaths()
		}
	} else if isDir == 1 && pKey != "" && deletedRows <= 1 {
		ownerChanged := strings.TrimSpace(permOwner) != ""
		if ownerChanged {
			s.invalidateStatsCache()
		}
		s.evictReadCache([]string{itemID}, []string{pKey})
		s.commitMu.Unlock()
		if ownerChanged {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
	} else {
		s.invalidateStatsCache()
		s.invalidateReadCacheAll()
		s.commitMu.Unlock()
		if s.hasRootOwnerLoaded() {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
		if isDir == 1 {
			s.refreshSymlinkPaths()
		}
	}
	if trashDeleted > 0 {
		s.refreshRemoteTrashCount()
	}
	if s.origMovesNonZero.Load() {
		s.refreshOrigMovesNonZero(ctx)
	}
	return nil
}

// DeleteAndTombstone removes itemID from entries immediately and records a coalesced
// tombstone for remote deletion (skipping entries that were never synced to OneDrive).
// When deleting a directory, all descendant tombstones are coalesced into a single
// directory tombstone so OneDrive purges the entire folder in O(1) requests.
func (s *SQLiteStore) DeleteAndTombstone(ctx context.Context, itemID string) error {
	s.tombMutationMu.Lock()
	defer s.tombMutationMu.Unlock()

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		parentID    string
		curPath     string
		curRemote   string
		curRemLower string
		isDir       int
		syncState   string
		origPath    string
		permOwner   string
	)
	err = tx.StmtContext(ctx, s.stmtWriteSelectDeleteMeta).QueryRowContext(ctx, itemID).Scan(&parentID, &curPath, &curRemote, &curRemLower, &isDir, &syncState, &origPath, &permOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if curPath == "" {
		return errors.New("metadb: cannot delete root directory")
	}
	if curRemote == "" {
		curRemote = curPath
		curRemLower = strings.ToLower(curRemote)
	}
	pLower := curPath

	remotePath := curRemote
	if origPath != "" {
		remotePath = origPath
	}
	remoteLower := strings.ToLower(remotePath)
	dirGetsTombstone := NormalizeSyncState(SyncState(syncState)) != SyncDirtyNew && !strings.HasPrefix(itemID, "local:")

	type extraTomb struct {
		itemID      string
		parentID    string
		remotePath  string
		remoteLower string
		isDir       int
	}
	var extraTombs []extraTomb
	hadDescendants := false
	descCount := 0
	var descIDs []string
	var descPaths []string
	var descFileIDs []string
	descHasOwner := false
	descHasSymlink := false
	descHasOrigPath := false
	var snap *incrementalStatsSnap
	defer func() { s.releaseIncrementalStatsTx(snap) }()
	if isDir == 0 {
		snap = s.beginIncrementalStatsTx(ctx, tx, itemID)
	}

	var removedTombs []removedTomb
	var trashDeleted int64
	var pinsDeleted int64
	if isDir == 1 {
		// Capture any remote descendants that live outside remoteLower (e.g. moved into
		// this folder before syncing, or inside a dirty_new folder) so they still get
		// tombstoned on OneDrive instead of resurrecting on full resync (M-3).
		dRows, dErr := tx.StmtContext(ctx, s.stmtWriteDeleteSelectDescendants).QueryContext(ctx, pLower+"/", pLower+"0")
		if dErr != nil {
			return dErr
		}
		for dRows.Next() {
			hadDescendants = true
			descCount++
			var (
				dID, dParent, dPath, dRemote, dSync, dOrig, dPermOwner string
				dIsDir                                                 int
			)
			if err := dRows.Scan(&dID, &dParent, &dPath, &dRemote, &dIsDir, &dSync, &dOrig, &dPermOwner); err != nil {
				dRows.Close()
				return err
			}
			if descCount <= maxSubtreeEvictChildren {
				descIDs = append(descIDs, dID)
				descPaths = append(descPaths, dPath)
				if dIsDir == 0 {
					descFileIDs = append(descFileIDs, dID)
				}
			} else {
				descIDs = nil
				descPaths = nil
				descFileIDs = nil
			}
			if !descHasOwner && strings.TrimSpace(dPermOwner) != "" {
				descHasOwner = true
			}
			if !descHasSymlink && strings.HasSuffix(dPath, rclonelinkSuffix) {
				descHasSymlink = true
			}
			if !descHasOrigPath && dOrig != "" {
				descHasOrigPath = true
			}
			if NormalizeSyncState(SyncState(dSync)) == SyncDirtyNew ||
				strings.HasPrefix(dID, "local:") ||
				strings.HasPrefix(dID, "pending:") {
				continue
			}
			childRemote := dRemote
			if childRemote == "" {
				childRemote = dPath
			}
			if dOrig != "" {
				childRemote = dOrig
			}
			childRemoteLower := strings.ToLower(childRemote)
			if dirGetsTombstone && (childRemoteLower == remoteLower || strings.HasPrefix(childRemoteLower, remoteLower+"/")) {
				continue
			}
			extraTombs = append(extraTombs, extraTomb{
				itemID:      dID,
				parentID:    dParent,
				remotePath:  childRemote,
				remoteLower: childRemoteLower,
				isDir:       dIsDir,
			})
		}
		dRows.Close()
		if err := dRows.Err(); err != nil {
			return err
		}

		if hadDescendants && descCount <= maxSubtreeEvictChildren && strings.TrimSpace(permOwner) == "" && !descHasOwner && len(descFileIDs) > 0 {
			snap = s.beginIncrementalStatsTx(ctx, tx, descFileIDs...)
		}

		if !s.remoteTrashLoaded.Load() || s.remoteTrashCount.Load() > 0 {
			tRes, err := tx.StmtContext(ctx, s.stmtWriteDeleteSubtreeRemoteTrash).ExecContext(ctx, pLower, pLower+"/", pLower+"0")
			if err != nil {
				return err
			}
			trashDeleted, _ = tRes.RowsAffected()
		}
		if _, err := tx.StmtContext(ctx, s.stmtWriteDeleteSubtreeEntries).ExecContext(ctx, pLower, pLower+"/", pLower+"0"); err != nil {
			return err
		}
		if hasAnyPins, loaded := s.hasAnyPinsInRAM(); !loaded || hasAnyPins {
			pRes, err := tx.StmtContext(ctx, s.stmtWriteDeleteSubtreePins).ExecContext(ctx, pLower, pLower+"/", pLower+"0")
			if err != nil {
				return err
			}
			pinsDeleted, _ = pRes.RowsAffected()
		}
		// Coalesce all child tombstones under both the current remote path and original remote path!
		if !s.hasNoTombstones() {
			coalescePrefix := func(pref string) error {
				cRows, err := tx.StmtContext(ctx, s.stmtWriteCoalesceTombstones).QueryContext(ctx, pref, pref+"/", pref+"0")
				if err != nil {
					return err
				}
				for cRows.Next() {
					var rt removedTomb
					if scanErr := cRows.Scan(&rt.id, &rt.pathLower); scanErr != nil {
						cRows.Close()
						return scanErr
					}
					removedTombs = append(removedTombs, rt)
				}
				err = cRows.Err()
				cRows.Close()
				return err
			}
			if err := coalescePrefix(curRemLower); err != nil {
				return err
			}
			if remoteLower != curRemLower {
				if err := coalescePrefix(remoteLower); err != nil {
					return err
				}
			}
		}
	} else {
		if !s.remoteTrashLoaded.Load() || s.remoteTrashCount.Load() > 0 {
			tRes, err := tx.StmtContext(ctx, s.stmtWriteDeleteRemoteTrashLocal).ExecContext(ctx, itemID)
			if err != nil {
				return err
			}
			trashDeleted, _ = tRes.RowsAffected()
		}
		if _, err := tx.StmtContext(ctx, s.stmtWriteDeleteEntryByID).ExecContext(ctx, itemID); err != nil {
			return err
		}
		if hasPin, loaded := s.hasExactPinInRAM(pLower); !loaded || hasPin {
			pRes, err := tx.StmtContext(ctx, s.stmtWriteDeletePinsByPath).ExecContext(ctx, pLower)
			if err != nil {
				return err
			}
			pinsDeleted, _ = pRes.RowsAffected()
		}
	}

	nowNs := time.Now().UTC().UnixNano()
	var addedTombs []tombMirrorUpdate
	var insertTombStmt *sql.Stmt
	if dirGetsTombstone || len(extraTombs) > 0 {
		insertTombStmt = tx.StmtContext(ctx, s.stmtWriteInsertTombstone)
		defer insertTombStmt.Close()
	}
	insertTomb := func(tID, tParent, tRemote, tRemoteLower string, tIsDir int) error {
		var (
			ancCovered bool
			err        error
		)
		if covered, loaded := s.hasTombstoneAncestorInRAM(tRemoteLower, tParent); loaded {
			ancCovered = covered
		} else {
			ancCovered, err = hasTombstoneAncestorTx(ctx, tx.QueryRowContext, tRemote, tParent)
			if err != nil {
				return err
			}
		}
		if ancCovered {
			return nil
		}
		// Allocate a monotonic deletion generation so entries created BEFORE this delete
		// have entry.Generation < deleteGen (aborted), while entries recreated AFTER this
		// delete have entry.Generation > deleteGen (wait for purge, never aborted).
		deleteGen := s.genCounter.Add(1)
		_, err = insertTombStmt.ExecContext(ctx, tID, tParent, tRemote, tRemoteLower, tIsDir, deleteGen, nowNs)
		if err != nil {
			return err
		}
		addedTombs = append(addedTombs, tombMirrorUpdate{
			id: tID,
			entry: tombMirrorEntry{
				pathLower: tRemoteLower,
				isDir:     tIsDir != 0,
				gen:       deleteGen,
			},
		})
		return nil
	}

	if dirGetsTombstone {
		if err := insertTomb(itemID, parentID, remotePath, remoteLower, isDir); err != nil {
			return err
		}
	}
	for _, et := range extraTombs {
		if err := insertTomb(et.itemID, et.parentID, et.remotePath, et.remoteLower, et.isDir); err != nil {
			return err
		}
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	if pinsDeleted > 0 {
		s.invalidateStatsCache()
	}
	if isDir == 0 {
		if pinsDeleted == 0 {
			s.commitIncrementalStats(snap)
		}
		s.evictReadCache([]string{itemID}, []string{pLower})
		s.commitMu.Unlock()
		if strings.HasSuffix(pLower, rclonelinkSuffix) {
			s.refreshSymlinkPaths()
		}
	} else if !hadDescendants {
		ownerChanged := strings.TrimSpace(permOwner) != ""
		if ownerChanged && pinsDeleted == 0 {
			s.invalidateStatsCache()
		}
		s.evictReadCache([]string{itemID}, []string{pLower})
		s.commitMu.Unlock()
		if ownerChanged {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
	} else if descCount <= maxSubtreeEvictChildren {
		ownerChanged := strings.TrimSpace(permOwner) != "" || descHasOwner
		if pinsDeleted == 0 && !ownerChanged {
			if snap != nil {
				s.commitIncrementalStats(snap)
			}
		} else if pinsDeleted == 0 {
			s.invalidateStatsCache()
		}
		evictIDs := make([]string, 0, 1+len(descIDs))
		evictIDs = append(evictIDs, itemID)
		evictIDs = append(evictIDs, descIDs...)
		evictPaths := make([]string, 0, 1+len(descPaths))
		evictPaths = append(evictPaths, pLower)
		evictPaths = append(evictPaths, descPaths...)
		s.evictReadCache(evictIDs, evictPaths)
		s.commitMu.Unlock()
		if ownerChanged && s.hasRootOwnerLoaded() {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
		if descHasSymlink {
			s.refreshSymlinkPaths()
		}
	} else {
		s.invalidateStatsCache()
		s.invalidateReadCacheAll()
		s.commitMu.Unlock()
		if s.hasRootOwnerLoaded() {
			_, _ = s.refreshOwnerOverrides(ctx)
		}
		s.refreshSymlinkPaths()
	}
	if pinsDeleted > 0 {
		_ = s.reloadPinsAndRootOwner(ctx)
	}
	if trashDeleted > 0 {
		s.refreshRemoteTrashCount()
	}
	if (origPath != "" || (isDir == 1 && hadDescendants && (descCount > maxSubtreeEvictChildren || descHasOrigPath))) && s.origMovesNonZero.Load() {
		s.refreshOrigMovesNonZero(ctx)
	}
	if isDir == 1 && len(removedTombs) > 0 {
		s.coalesceTombstoneMirrorByRemovedLocked(removedTombs, addedTombs)
	} else if len(addedTombs) > 0 {
		s.upsertTombstoneMirrorEntriesLocked(addedTombs)
	}
	return nil
}

// ListTombstones returns all pending remote deletion tombstones ordered parent-before-child.
func (s *SQLiteStore) ListTombstones(ctx context.Context) ([]Tombstone, error) {
	if s.hasNoTombstones() {
		return nil, nil
	}
	rows, err := s.stmtListTombstones.QueryContext(ctx)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Tombstone
	for rows.Next() {
		var (
			t     Tombstone
			isDir int
			ns    int64
		)
		if err := rows.Scan(&t.ItemID, &t.ParentID, &t.RemotePath, &isDir, &t.Generation, &ns); err != nil {
			return nil, err
		}
		t.IsDir = isDir != 0
		t.DeletedAt = time.Unix(0, ns).UTC()
		out = append(out, t)
	}
	return out, rows.Err()
}

// DeleteTombstone removes a completed tombstone by itemID.
func (s *SQLiteStore) DeleteTombstone(ctx context.Context, itemID string) error {
	s.tombMutationMu.Lock()
	defer s.tombMutationMu.Unlock()

	if _, err := s.stmtDeleteTombstone.ExecContext(ctx, itemID); err != nil {
		return err
	}
	s.deleteTombstoneMirrorByIDLocked(itemID)
	return nil
}

type queryRowFn func(ctx context.Context, query string, args ...any) *sql.Row

// HasTombstoneAncestor reports whether parentID or any directory ancestor of remotePath
// is currently marked for deletion in tombstones.
func (s *SQLiteStore) HasTombstoneAncestor(ctx context.Context, remotePath string, parentID string) (bool, error) {
	if s.hasNoTombstones() {
		return false, nil
	}
	if s.tombstonesLoaded.Load() {
		pLower := strings.ToLower(NormalizePath(remotePath))
		s.tombstoneMu.RLock()
		if parentID != "" {
			if _, ok := s.tombByID[parentID]; ok {
				s.tombstoneMu.RUnlock()
				return true, nil
			}
		}
		if pLower != "" && len(s.tombDirByPath) > 0 {
			for idx := 0; idx < len(pLower); {
				slash := strings.IndexByte(pLower[idx:], '/')
				if slash < 0 {
					break
				}
				if _, ok := s.tombDirByPath[pLower[:idx+slash]]; ok {
					s.tombstoneMu.RUnlock()
					return true, nil
				}
				idx += slash + 1
			}
		}
		s.tombstoneMu.RUnlock()
		return false, nil
	}
	return hasTombstoneAncestorTx(ctx, s.readDB.QueryRowContext, remotePath, parentID)
}

func hasTombstoneAncestorTx(ctx context.Context, qRow queryRowFn, remotePath string, parentID string) (bool, error) {
	if parentID != "" {
		var found int
		err := qRow(ctx, `SELECT 1 FROM tombstones WHERE item_id = ? LIMIT 1`, parentID).Scan(&found)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}

	canonical := NormalizePath(remotePath)
	if canonical == "" {
		return false, nil
	}
	ancestors := AncestorPaths(canonical)
	var args []any
	var placeholders []string
	for _, a := range ancestors {
		if a == "" {
			continue
		}
		placeholders = append(placeholders, "?")
		args = append(args, strings.ToLower(a))
	}
	if len(args) == 0 {
		return false, nil
	}
	query := fmt.Sprintf(`SELECT 1 FROM tombstones WHERE is_dir = 1 AND path_lower IN (%s) LIMIT 1`,
		strings.Join(placeholders, ","))
	var found int
	err := qRow(ctx, query, args...).Scan(&found)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return false, err
}

// HasPendingTombstoneForID reports whether itemID has a pending local tombstone
// awaiting remote deletion.
func (s *SQLiteStore) HasPendingTombstoneForID(ctx context.Context, itemID string) (bool, error) {
	if itemID == "" || s.hasNoTombstones() {
		return false, nil
	}
	if s.tombstonesLoaded.Load() {
		s.tombstoneMu.RLock()
		_, ok := s.tombByID[itemID]
		s.tombstoneMu.RUnlock()
		return ok, nil
	}
	var exists int
	err := s.readDB.QueryRowContext(ctx, `SELECT 1 FROM tombstones WHERE item_id = ? LIMIT 1`, itemID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// CheckTombstoneBarrier checks whether entryPath / parentID is affected by any pending
// remote tombstone and disambiguates pre-delete orphans from post-delete recreations
// using monotonic generations.
func (s *SQLiteStore) CheckTombstoneBarrier(ctx context.Context, entryPath string, parentID string, entryGeneration int64) (TombstoneBarrier, error) {
	if s.hasNoTombstones() {
		return TombstoneNone, nil
	}
	canonical := NormalizePath(entryPath)
	if canonical == "" {
		return TombstoneNone, nil
	}
	pLower := strings.ToLower(canonical)

	if s.tombstonesLoaded.Load() {
		var (
			hit        bool
			maxTombGen int64
		)
		s.tombstoneMu.RLock()
		if parentID != "" {
			if te, ok := s.tombByID[parentID]; ok {
				hit = true
				if te.gen > maxTombGen {
					maxTombGen = te.gen
				}
			}
		}
		if g, ok := s.tombByPath[pLower]; ok {
			hit = true
			if g > maxTombGen {
				maxTombGen = g
			}
		}
		if len(s.tombDirByPath) > 0 {
			for idx := 0; idx < len(pLower); {
				slash := strings.IndexByte(pLower[idx:], '/')
				if slash < 0 {
					break
				}
				if g, ok := s.tombDirByPath[pLower[:idx+slash]]; ok {
					hit = true
					if g > maxTombGen {
						maxTombGen = g
					}
				}
				idx += slash + 1
			}
		}
		s.tombstoneMu.RUnlock()
		if !hit {
			return TombstoneNone, nil
		}
		if entryGeneration <= 0 || maxTombGen >= entryGeneration {
			return TombstoneAbortedByNewerDelete, nil
		}
		return TombstoneWaitForOlderPurge, nil
	}

	ancestors := make([]string, 0, 4)
	for _, a := range AncestorPaths(canonical) {
		if a == "" {
			continue
		}
		ancestors = append(ancestors, strings.ToLower(a))
	}

	var count int
	var maxTombGen int64
	if len(ancestors) < len(s.stmtCheckTombBarrier) {
		args := make([]any, 0, 3+len(ancestors))
		args = append(args, parentID, parentID, pLower)
		for _, a := range ancestors {
			args = append(args, a)
		}
		if err := s.stmtCheckTombBarrier[len(ancestors)].QueryRowContext(ctx, args...).Scan(&count, &maxTombGen); err != nil {
			return TombstoneNone, err
		}
	} else {
		var clauses []string
		var args []any
		if parentID != "" {
			clauses = append(clauses, "item_id = ?")
			args = append(args, parentID)
		}
		clauses = append(clauses, "path_lower = ?")
		args = append(args, pLower)
		ancPlaceholders := make([]string, len(ancestors))
		for i, a := range ancestors {
			ancPlaceholders[i] = "?"
			args = append(args, a)
		}
		clauses = append(clauses, fmt.Sprintf("(is_dir = 1 AND path_lower IN (%s))", strings.Join(ancPlaceholders, ",")))
		q := fmt.Sprintf(`SELECT COUNT(*), COALESCE(MAX(generation), 0) FROM tombstones WHERE %s`, strings.Join(clauses, " OR "))
		if err := s.readDB.QueryRowContext(ctx, q, args...).Scan(&count, &maxTombGen); err != nil {
			return TombstoneNone, err
		}
	}
	if count == 0 {
		return TombstoneNone, nil
	}
	if entryGeneration <= 0 || maxTombGen >= entryGeneration {
		return TombstoneAbortedByNewerDelete, nil
	}
	return TombstoneWaitForOlderPurge, nil
}

// RecordConflict persists a sync conflict notification for CLI and Web UI visibility.
func (s *SQLiteStore) RecordConflict(ctx context.Context, rec ConflictRecord) error {
	ts := rec.DetectedAt
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	conflictCanon := NormalizePath(rec.ConflictPath)
	_, err := s.writeDB.ExecContext(ctx, `
INSERT INTO conflicts (id, original_path, conflict_path, conflict_path_lower, remote_item_id, detected_at_ns)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	original_path       = excluded.original_path,
	conflict_path       = excluded.conflict_path,
	conflict_path_lower = excluded.conflict_path_lower,
	remote_item_id      = excluded.remote_item_id,
	detected_at_ns      = excluded.detected_at_ns
`, rec.ID, NormalizePath(rec.OriginalPath), conflictCanon, strings.ToLower(conflictCanon), rec.RemoteItemID, ts.UTC().UnixNano())
	return err
}

// ListConflicts returns all active conflict records ordered newest-first,
// automatically pruning entries whose conflict file has already been deleted by the user.
func (s *SQLiteStore) ListConflicts(ctx context.Context) ([]ConflictRecord, error) {
	rows, err := s.readDB.QueryContext(ctx, `
SELECT c.id, c.original_path, c.conflict_path, c.remote_item_id, c.detected_at_ns,
       EXISTS (SELECT 1 FROM entries e WHERE e.path = c.conflict_path)
FROM conflicts c
ORDER BY c.detected_at_ns DESC
`)
	if err != nil {
		return nil, err
	}
	var out []ConflictRecord
	var staleIDs []string
	for rows.Next() {
		var (
			rec    ConflictRecord
			ns     int64
			exists int
		)
		if err := rows.Scan(&rec.ID, &rec.OriginalPath, &rec.ConflictPath, &rec.RemoteItemID, &ns, &exists); err != nil {
			rows.Close()
			return nil, err
		}
		if exists == 0 {
			staleIDs = append(staleIDs, rec.ID)
			continue
		}
		rec.DetectedAt = time.Unix(0, ns).UTC()
		out = append(out, rec)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, id := range staleIDs {
		_, _ = s.writeDB.ExecContext(ctx, `DELETE FROM conflicts WHERE id = ?`, id)
	}
	return out, nil
}

// ResolveConflict dismisses a conflict record by ID (or by conflict_path).
func (s *SQLiteStore) ResolveConflict(ctx context.Context, idOrPath string) error {
	norm := strings.ToLower(NormalizePath(idOrPath))
	_, err := s.writeDB.ExecContext(ctx, `
DELETE FROM conflicts WHERE id = ? OR conflict_path_lower = ?
`, idOrPath, norm)
	return err
}

// UpsertRemoteTrash records or updates a remote recycle-bin trash reference.
func (s *SQLiteStore) UpsertRemoteTrash(ctx context.Context, rec RemoteTrashRecord) error {
	isDirInt := 0
	if rec.IsDir {
		isDirInt = 1
	}
	trashedAt := rec.TrashedAt
	if trashedAt.IsZero() {
		trashedAt = time.Now().UTC()
	}
	expiresAt := rec.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = trashedAt.Add(30 * 24 * time.Hour)
	}
	_, err := s.writeDB.ExecContext(ctx, `
INSERT INTO remote_trash (local_item_id, remote_item_id, remote_path, is_dir, trashed_at_ns, expires_at_ns)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(local_item_id) DO UPDATE SET
	remote_item_id = excluded.remote_item_id,
	remote_path    = excluded.remote_path,
	is_dir         = excluded.is_dir,
	trashed_at_ns  = excluded.trashed_at_ns,
	expires_at_ns  = excluded.expires_at_ns
`, rec.LocalItemID, rec.RemoteItemID, NormalizePath(rec.RemotePath), isDirInt, trashedAt.UTC().UnixNano(), expiresAt.UTC().UnixNano())
	if err == nil {
		s.refreshRemoteTrashCount()
	}
	return err
}

func scanRemoteTrash(r rowScanner) (*RemoteTrashRecord, error) {
	var (
		rec       RemoteTrashRecord
		isDir     int
		trashedNs int64
		expiresNs int64
	)
	err := r.Scan(&rec.LocalItemID, &rec.RemoteItemID, &rec.RemotePath, &isDir, &trashedNs, &expiresNs)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	rec.IsDir = isDir != 0
	rec.TrashedAt = time.Unix(0, trashedNs).UTC()
	rec.ExpiresAt = time.Unix(0, expiresNs).UTC()
	return &rec, nil
}

// GetRemoteTrash returns the remote recycle-bin reference for a local trash placeholder.
func (s *SQLiteStore) GetRemoteTrash(ctx context.Context, localItemID string) (*RemoteTrashRecord, error) {
	row := s.readDB.QueryRowContext(ctx, `
SELECT local_item_id, remote_item_id, remote_path, is_dir, trashed_at_ns, expires_at_ns
FROM remote_trash WHERE local_item_id = ?
`, localItemID)
	return scanRemoteTrash(row)
}

// GetRemoteTrashByRemoteID looks up a local trash placeholder by its OneDrive item ID.
func (s *SQLiteStore) GetRemoteTrashByRemoteID(ctx context.Context, remoteItemID string) (*RemoteTrashRecord, error) {
	if s.remoteTrashLoaded.Load() && s.remoteTrashCount.Load() == 0 {
		return nil, ErrNotFound
	}
	row := s.stmtGetRemoteTrashByRemoteID.QueryRowContext(ctx, remoteItemID)
	return scanRemoteTrash(row)
}

// DeleteRemoteTrash removes a remote recycle-bin reference by local placeholder ID.
func (s *SQLiteStore) DeleteRemoteTrash(ctx context.Context, localItemID string) error {
	res, err := s.writeDB.ExecContext(ctx, `DELETE FROM remote_trash WHERE local_item_id = ?`, localItemID)
	if err == nil {
		if n, _ := res.RowsAffected(); n > 0 {
			s.refreshRemoteTrashCount()
		}
	}
	return err
}

// ListExpiredRemoteTrash returns remote recycle-bin references whose retention window elapsed.
func (s *SQLiteStore) ListExpiredRemoteTrash(ctx context.Context, now time.Time) ([]RemoteTrashRecord, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	rows, err := s.readDB.QueryContext(ctx, `
SELECT local_item_id, remote_item_id, remote_path, is_dir, trashed_at_ns, expires_at_ns
FROM remote_trash WHERE expires_at_ns <= ?
ORDER BY expires_at_ns ASC
`, now.UTC().UnixNano())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RemoteTrashRecord
	for rows.Next() {
		rec, err := scanRemoteTrash(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *rec)
	}
	return out, rows.Err()
}

// CountRemoteTrash returns the number of tracked remote recycle-bin trash references.
func (s *SQLiteStore) CountRemoteTrash(ctx context.Context) (int, error) {
	var n int
	if err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM remote_trash`).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// SetPin creates or updates a pin rule on relPath.
func (s *SQLiteStore) SetPin(ctx context.Context, relPath string, recursive bool) error {
	canonical := NormalizePath(relPath)
	recInt := 0
	if recursive {
		recInt = 1
	}
	_, err := s.writeDB.ExecContext(ctx, `
INSERT INTO pins (path, recursive, pinned_at_ns)
VALUES (?, ?, ?)
ON CONFLICT(path) DO UPDATE SET
	recursive = excluded.recursive,
	pinned_at_ns = excluded.pinned_at_ns
`, canonical, recInt, time.Now().UTC().UnixNano())
	if err == nil {
		_ = s.reloadPinsAndRootOwner(ctx)
		s.invalidateStatsCache()
	}
	return err
}

// RemovePin deletes an explicit pin rule on relPath.
func (s *SQLiteStore) RemovePin(ctx context.Context, relPath string) error {
	canonical := NormalizePath(relPath)
	_, err := s.writeDB.ExecContext(ctx, `DELETE FROM pins WHERE path = ?`, canonical)
	if err == nil {
		_ = s.reloadPinsAndRootOwner(ctx)
		s.invalidateStatsCache()
	}
	return err
}

// IsPinned evaluates whether relPath is directly pinned or inherits a recursive pin from any ancestor.
func (s *SQLiteStore) IsPinned(ctx context.Context, relPath string) (direct bool, inherited bool, err error) {
	canonical := NormalizePath(relPath)

	var rec int
	err = s.readDB.QueryRowContext(ctx, `SELECT recursive FROM pins WHERE path = ?`, canonical).Scan(&rec)
	if err == nil {
		direct = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return false, false, err
	}

	ancestors := AncestorPaths(canonical)
	if len(ancestors) == 0 {
		return direct, false, nil
	}

	placeholders := make([]string, len(ancestors))
	args := make([]any, len(ancestors))
	for i, a := range ancestors {
		placeholders[i] = "?"
		args[i] = a
	}

	query := fmt.Sprintf(`SELECT 1 FROM pins WHERE recursive = 1 AND path IN (%s) LIMIT 1`,
		strings.Join(placeholders, ","))
	var found int
	err = s.readDB.QueryRowContext(ctx, query, args...).Scan(&found)
	if err == nil {
		inherited = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return false, false, err
	}
	return direct, inherited, nil
}

// IsItemPinned checks whether an item_id currently present in entries is pinned (directly or via ancestor).
func (s *SQLiteStore) IsItemPinned(ctx context.Context, itemID string) (bool, error) {
	entry, err := s.GetByID(ctx, itemID)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	direct, inherited, err := s.IsPinned(ctx, entry.Path)
	return direct || inherited, err
}

// ListPins returns all explicit pin rules ordered by path.
func (s *SQLiteStore) ListPins(ctx context.Context) ([]PinRule, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT path, recursive, pinned_at_ns FROM pins ORDER BY path ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []PinRule
	for rows.Next() {
		var p string
		var rec int
		var ns int64
		if err := rows.Scan(&p, &rec, &ns); err != nil {
			return nil, err
		}
		out = append(out, PinRule{
			Path:      p,
			Recursive: rec != 0,
			PinnedAt:  time.Unix(0, ns).UTC(),
		})
	}
	return out, rows.Err()
}

// ListPinnedFiles returns all non-directory entries covered by at least one pin rule.
func (s *SQLiteStore) ListPinnedFiles(ctx context.Context) ([]Entry, error) {
	pins, err := s.ListPins(ctx)
	if err != nil {
		return nil, err
	}
	if len(pins) == 0 {
		return nil, nil
	}
	for _, p := range pins {
		if NormalizePath(p.Path) == "" && p.Recursive {
			rows, qErr := s.readDB.QueryContext(ctx, `
SELECT `+entrySelectCols+`
FROM entries
WHERE is_dir = 0 AND path != ''
ORDER BY path ASC
`)
			if qErr != nil {
				return nil, qErr
			}
			defer rows.Close()
			return scanEntries(rows)
		}
	}

	seen := make(map[string]struct{})
	var out []Entry
	for _, p := range pins {
		pKey := NormalizePath(p.Path)
		if pKey == "" {
			continue
		}
		var (
			rows *sql.Rows
			qErr error
		)
		if !p.Recursive {
			rows, qErr = s.readDB.QueryContext(ctx, `
SELECT `+entrySelectCols+`
FROM entries
WHERE is_dir = 0 AND path = ?
`, pKey)
		} else {
			rows, qErr = s.readDB.QueryContext(ctx, `
SELECT `+entrySelectCols+`
FROM entries
WHERE is_dir = 0 AND path = ?
UNION ALL
SELECT `+entrySelectCols+`
FROM entries
WHERE is_dir = 0 AND path > ? AND path < ?
`, pKey, pKey+"/", pKey+"0")
		}
		if qErr != nil {
			return nil, qErr
		}
		batch, sErr := scanEntries(rows)
		rows.Close()
		if sErr != nil {
			return nil, sErr
		}
		for _, e := range batch {
			if _, dup := seen[e.ItemID]; dup {
				continue
			}
			seen[e.ItemID] = struct{}{}
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return strings.ToLower(out[i].Path) < strings.ToLower(out[j].Path)
	})
	return out, nil
}

// collapseDisjointPins normalizes pin rules and removes any rule covered by a
// recursive ancestor pin (or duplicate rule), returning a sorted slice of
// pairwise-disjoint rules. If a recursive root pin is present, hasRoot is true.
func collapseDisjointPins(pins []PinRule) (disjoint []PinRule, hasRoot bool) {
	if len(pins) == 0 {
		return nil, false
	}
	recSet := make(map[string]struct{}, len(pins))
	for _, p := range pins {
		pKey := NormalizePath(p.Path)
		if pKey == "" {
			if p.Recursive {
				return nil, true
			}
			continue
		}
		if p.Recursive {
			recSet[pKey] = struct{}{}
		}
	}

	seen := make(map[string]struct{}, len(pins))
	disjoint = make([]PinRule, 0, len(pins))
	for _, p := range pins {
		pKey := NormalizePath(p.Path)
		if pKey == "" {
			continue
		}
		if !p.Recursive {
			if _, covered := recSet[pKey]; covered {
				continue
			}
		}
		covered := false
		for cur := pKey; ; {
			idx := strings.LastIndexByte(cur, '/')
			if idx < 0 {
				break
			}
			cur = cur[:idx]
			if _, ok := recSet[cur]; ok {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		if _, dup := seen[pKey]; dup {
			continue
		}
		seen[pKey] = struct{}{}
		disjoint = append(disjoint, PinRule{Path: pKey, Recursive: p.Recursive})
	}
	sort.Slice(disjoint, func(i, j int) bool {
		return disjoint[i].Path < disjoint[j].Path
	})
	return disjoint, false
}

const pendingPinnedFilterSQL = `
  AND (
    b.item_id IS NULL
    OR b.state != 'hydrated'
    OR (e.quick_xor_hash != '' AND b.quick_xor_hash != '' AND LOWER(b.quick_xor_hash) != LOWER(e.quick_xor_hash))
  )`

const countPendingPinnedExactSQL = `
SELECT COUNT(*)
FROM entries e
LEFT JOIN blobs b ON b.item_id = e.item_id
WHERE e.path = ?
  AND e.is_dir = 0
  AND e.sync_state = 'clean'
  AND e.item_id NOT LIKE 'local:%'
  AND e.item_id NOT LIKE 'pending:%'` + pendingPinnedFilterSQL

const countPendingPinnedSubtreeSQL = `
SELECT COUNT(*)
FROM entries e
LEFT JOIN blobs b ON b.item_id = e.item_id
WHERE e.path > ? AND e.path < ?
  AND e.is_dir = 0
  AND e.sync_state = 'clean'
  AND e.item_id NOT LIKE 'local:%'
  AND e.item_id NOT LIKE 'pending:%'` + pendingPinnedFilterSQL

// ListPendingPinnedFiles returns only clean, non-local, pinned files that are uncached,
// non-hydrated, or whose cached QuickXorHash differs from the expected entry hash.
func (s *SQLiteStore) ListPendingPinnedFiles(ctx context.Context) ([]Entry, error) {
	pins, _, _, err := s.snapshotPinsAndOwners(ctx)
	if err != nil {
		return nil, err
	}
	disjoint, hasRoot := collapseDisjointPins(pins)
	if hasRoot {
		rows, err := s.readDB.QueryContext(ctx, `
SELECT `+entrySelectColsPrefixedE+`
FROM entries e
LEFT JOIN blobs b ON b.item_id = e.item_id
WHERE e.is_dir = 0
  AND e.path != ''
  AND e.sync_state = 'clean'
  AND e.item_id NOT LIKE 'local:%'
  AND e.item_id NOT LIKE 'pending:%'`+pendingPinnedFilterSQL)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return scanEntries(rows)
	}
	if len(disjoint) == 0 {
		return nil, nil
	}

	var out []Entry
	for _, p := range disjoint {
		exactRows, err := s.stmtReadListPendingPinnedExact.QueryContext(ctx, p.Path)
		if err != nil {
			return nil, err
		}
		exactEntries, err := scanEntries(exactRows)
		_ = exactRows.Close()
		if err != nil {
			return nil, err
		}
		out = append(out, exactEntries...)

		if p.Recursive {
			subRows, err := s.stmtReadListPendingPinnedSubtree.QueryContext(ctx, p.Path+"/", p.Path+"0")
			if err != nil {
				return nil, err
			}
			subEntries, err := scanEntries(subRows)
			_ = subRows.Close()
			if err != nil {
				return nil, err
			}
			out = append(out, subEntries...)
		}
	}
	return out, nil
}

// CountPendingPinnedFiles returns the count of clean, non-local, pinned files awaiting
// hydration or hash refresh, cached in RAM against statsGen and coalesced across callers.
func (s *SQLiteStore) CountPendingPinnedFiles(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.statsCacheMu.Lock()
	if s.pendingPinValid && len(s.dirtyStatsBaseline) == 0 {
		cnt := s.pendingPinCount
		s.statsCacheMu.Unlock()
		return cnt, nil
	}
	if s.pendingPinFlight != nil {
		fl := s.pendingPinFlight
		s.statsCacheMu.Unlock()
		select {
		case <-fl.done:
			return fl.cnt, fl.err
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	fl := &pendingPinFlight{done: make(chan struct{})}
	s.pendingPinFlight = fl
	s.flightWG.Add(1)
	s.statsCacheMu.Unlock()

	go func() {
		defer s.flightWG.Done()
		var cnt int
		var err error
		defer func() {
			s.statsCacheMu.Lock()
			fl.cnt = cnt
			fl.err = err
			close(fl.done)
			s.pendingPinFlight = nil
			s.statsCacheMu.Unlock()
		}()

		s.statsCacheMu.Lock()
		if s.pendingPinValid && len(s.dirtyStatsBaseline) == 0 {
			cnt = s.pendingPinCount
			s.statsCacheMu.Unlock()
			return
		}
		hasDirty := len(s.dirtyStatsBaseline) > 0
		s.statsCacheMu.Unlock()
		if hasDirty {
			if _, _, recPP, ppOK, recErr := s.reconcileDirtyStats(s.closeCtx); recErr == nil && ppOK {
				cnt = recPP
				return
			}
		}

		g1 := s.statsGen.Load()
		cnt, err = s.computePendingPinnedFiles(s.closeCtx, s.readDB)
		if err != nil {
			return
		}
		if s.statsGen.Load() == g1 {
			s.statsCacheMu.Lock()
			if s.statsGen.Load() == g1 && s.inFlightStatsCount == 0 && (len(s.dirtyStatsBaseline) == 0 || g1 == s.dirtyStatsCleanGen) {
				s.pendingPinCount = cnt
				s.pendingPinGen = g1
				s.pendingPinValid = true
				s.statsFullGen++
				s.statsCacheMu.Unlock()
				return
			}
			s.statsCacheMu.Unlock()
		}

		// Write churn or unflushed dirty baselines raced with readDB; reconcile and scan once on writeDB.
		conn, cErr := s.writeDB.Conn(s.closeCtx)
		if cErr != nil {
			return
		}
		defer conn.Close()
		if wErr := s.waitInFlightStatsDrained(s.closeCtx); wErr != nil {
			err = wErr
			return
		}
		if _, _, recPP, ppOK, recErr := s.reconcileDirtyStatsOnConn(s.closeCtx, conn); recErr == nil && ppOK {
			cnt = recPP
			return
		}
		g2 := s.statsGen.Load()
		cnt2, err2 := s.computePendingPinnedFiles(s.closeCtx, conn)
		if err2 != nil {
			err = err2
			return
		}
		cnt = cnt2
		s.statsCacheMu.Lock()
		if s.statsGen.Load() == g2 && (len(s.dirtyStatsBaseline) == 0 || g2 == s.dirtyStatsCleanGen) {
			s.pendingPinCount = cnt2
			s.pendingPinGen = g2
			s.pendingPinValid = true
			s.statsFullGen++
		}
		s.statsCacheMu.Unlock()
	}()

	select {
	case <-fl.done:
		return fl.cnt, fl.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (s *SQLiteStore) computePendingPinnedFiles(ctx context.Context, q sqlQuerier) (int, error) {
	pins, _, _, err := s.snapshotPinsAndOwners(ctx)
	if err != nil {
		return 0, err
	}
	disjoint, hasRoot := collapseDisjointPins(pins)
	if hasRoot {
		var cnt int
		err = q.QueryRowContext(ctx, `
SELECT COUNT(*)
FROM entries e
LEFT JOIN blobs b ON b.item_id = e.item_id
WHERE e.is_dir = 0
  AND e.path != ''
  AND e.sync_state = 'clean'
  AND e.item_id NOT LIKE 'local:%'
  AND e.item_id NOT LIKE 'pending:%'`+pendingPinnedFilterSQL).Scan(&cnt)
		return cnt, err
	}
	if len(disjoint) == 0 {
		return 0, nil
	}

	total := 0
	for _, p := range disjoint {
		var c int
		if err := q.QueryRowContext(ctx, countPendingPinnedExactSQL, p.Path).Scan(&c); err != nil {
			return 0, err
		}
		total += c
		if p.Recursive {
			var sc int
			if err := q.QueryRowContext(ctx, countPendingPinnedSubtreeSQL, p.Path+"/", p.Path+"0").Scan(&sc); err != nil {
				return 0, err
			}
			total += sc
		}
	}
	return total, nil
}

// GetBlob returns the blob metadata record for itemID.
func (s *SQLiteStore) GetBlob(ctx context.Context, itemID string) (*BlobRecord, error) {
	var rec BlobRecord
	var state string
	var lastNs, updNs int64
	err := s.stmtGetBlob.QueryRowContext(ctx, itemID).Scan(&rec.ItemID, &rec.BlobKey, &rec.DiskSize, &rec.QuickXorHash, &state, &lastNs, &updNs)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	rec.State = BlobState(state)
	rec.LastAccess = time.Unix(0, lastNs).UTC()
	rec.UpdatedAt = time.Unix(0, updNs).UTC()
	return &rec, nil
}

// UpsertBlob inserts or updates a blob record.
func (s *SQLiteStore) UpsertBlob(ctx context.Context, rec BlobRecord) error {
	now := time.Now().UTC()
	if rec.LastAccess.IsZero() {
		rec.LastAccess = now
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = now
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	snap := s.beginIncrementalStatsTx(ctx, tx, rec.ItemID)
	defer s.releaseIncrementalStatsTx(snap)
	blobStmt := tx.StmtContext(ctx, s.stmtUpsertBlob)
	if _, err := blobStmt.ExecContext(ctx,
		rec.ItemID, rec.BlobKey, rec.DiskSize, strings.ToLower(rec.QuickXorHash), string(rec.State),
		rec.LastAccess.UTC().UnixNano(), rec.UpdatedAt.UTC().UnixNano()); err != nil {
		_ = blobStmt.Close()
		return err
	}
	_ = blobStmt.Close()
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	s.commitIncrementalStats(snap)
	s.updateCachedBlobInPlace(rec)
	s.commitMu.Unlock()
	return nil
}

// TouchBlob updates the LRU last_access_ns timestamp of a cached blob.
func (s *SQLiteStore) TouchBlob(ctx context.Context, itemID string, accessedAt time.Time) error {
	if accessedAt.IsZero() {
		accessedAt = time.Now().UTC()
	}
	_, err := s.stmtTouchBlob.ExecContext(ctx, accessedAt.UTC().UnixNano(), itemID)
	if err == nil {
		s.updateCachedBlobAccess(itemID, accessedAt)
	}
	return err
}

// TouchBlobsBatch flushes multiple in-memory LRU timestamps in a single transaction.
func (s *SQLiteStore) TouchBlobsBatch(ctx context.Context, touches map[string]time.Time) error {
	if len(touches) == 0 {
		return nil
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `UPDATE blobs SET last_access_ns = ? WHERE item_id = ? AND last_access_ns < ?`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for id, ts := range touches {
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		ns := ts.UTC().UnixNano()
		if _, err := stmt.ExecContext(ctx, ns, id, ns); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for id, ts := range touches {
		s.updateCachedBlobAccess(id, ts)
	}
	return nil
}

// DeleteBlob removes a blob record from the index.
func (s *SQLiteStore) DeleteBlob(ctx context.Context, itemID string) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	snap := s.beginIncrementalStatsTx(ctx, tx, itemID)
	defer s.releaseIncrementalStatsTx(snap)
	if _, err := tx.ExecContext(ctx, `DELETE FROM blobs WHERE item_id = ?`, itemID); err != nil {
		return err
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	s.commitIncrementalStats(snap)
	s.evictReadCache([]string{itemID}, nil)
	s.commitMu.Unlock()
	return nil
}

// MoveBlob atomically rebinds a blob index record from oldItemID to newItemID,
// preserving blob_key on disk and refreshing last_access_ns as MRU.
func (s *SQLiteStore) MoveBlob(ctx context.Context, oldItemID, newItemID string) error {
	if oldItemID == "" || newItemID == "" || oldItemID == newItemID {
		return nil
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM blobs WHERE item_id = ? LIMIT 1`, oldItemID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	snap := s.beginIncrementalStatsTx(ctx, tx, oldItemID, newItemID)
	defer s.releaseIncrementalStatsTx(snap)
	if _, err := tx.ExecContext(ctx, `DELETE FROM blobs WHERE item_id = ?`, newItemID); err != nil {
		return err
	}
	nowNs := time.Now().UTC().UnixNano()
	if _, err := tx.ExecContext(ctx, `UPDATE blobs SET item_id = ?, last_access_ns = ? WHERE item_id = ?`, newItemID, nowNs, oldItemID); err != nil {
		return err
	}
	s.commitMu.Lock()
	if err := tx.Commit(); err != nil {
		s.commitMu.Unlock()
		return err
	}
	s.commitIncrementalStats(snap)
	s.evictReadCache([]string{oldItemID, newItemID}, nil)
	s.commitMu.Unlock()
	return nil
}

// GetCacheStats returns total disk bytes, pinned disk bytes, unpinned disk bytes,
// dirty bytes, non-evictable unpinned bytes, and hydrated blob count.
// Computed in O(N) with RAM pin/root-owner matching, cached against statsGen, and
// coalesced across concurrent callers via singleflight.
func (s *SQLiteStore) GetCacheStats(ctx context.Context) (CacheStats, error) {
	if err := ctx.Err(); err != nil {
		return CacheStats{}, err
	}
	s.statsCacheMu.Lock()
	if s.cacheStatsValid && len(s.dirtyStatsBaseline) == 0 {
		st := s.cacheStatsVal
		s.statsCacheMu.Unlock()
		return st, nil
	}
	if s.cacheStatsFlight != nil {
		fl := s.cacheStatsFlight
		s.statsCacheMu.Unlock()
		select {
		case <-fl.done:
			return fl.st, fl.err
		case <-ctx.Done():
			return CacheStats{}, ctx.Err()
		}
	}
	fl := &cacheStatsFlight{done: make(chan struct{})}
	s.cacheStatsFlight = fl
	s.flightWG.Add(1)
	s.statsCacheMu.Unlock()

	go func() {
		defer s.flightWG.Done()
		var st CacheStats
		var err error
		defer func() {
			s.statsCacheMu.Lock()
			fl.st = st
			fl.err = err
			close(fl.done)
			s.cacheStatsFlight = nil
			s.statsCacheMu.Unlock()
		}()

		s.statsCacheMu.Lock()
		if s.cacheStatsValid && len(s.dirtyStatsBaseline) == 0 {
			st = s.cacheStatsVal
			s.statsCacheMu.Unlock()
			return
		}
		hasDirty := len(s.dirtyStatsBaseline) > 0
		s.statsCacheMu.Unlock()
		if hasDirty {
			if recCS, csOK, _, _, recErr := s.reconcileDirtyStats(s.closeCtx); recErr == nil && csOK {
				st = recCS
				return
			}
		}

		g1 := s.statsGen.Load()
		st, err = s.computeCacheStats(s.closeCtx, s.readDB)
		if err != nil {
			return
		}
		if s.statsGen.Load() == g1 {
			s.statsCacheMu.Lock()
			if s.statsGen.Load() == g1 && s.inFlightStatsCount == 0 && (len(s.dirtyStatsBaseline) == 0 || g1 == s.dirtyStatsCleanGen) {
				s.cacheStatsVal = st
				s.cacheStatsGen = g1
				s.cacheStatsValid = true
				s.statsFullGen++
				s.statsCacheMu.Unlock()
				return
			}
			s.statsCacheMu.Unlock()
		}

		// Write churn or unflushed dirty baselines raced with readDB; reconcile and scan once on writeDB.
		conn, cErr := s.writeDB.Conn(s.closeCtx)
		if cErr != nil {
			return
		}
		defer conn.Close()
		if wErr := s.waitInFlightStatsDrained(s.closeCtx); wErr != nil {
			err = wErr
			return
		}
		if recCS, csOK, _, _, recErr := s.reconcileDirtyStatsOnConn(s.closeCtx, conn); recErr == nil && csOK {
			st = recCS
			return
		}
		g2 := s.statsGen.Load()
		st2, err2 := s.computeCacheStats(s.closeCtx, conn)
		if err2 != nil {
			err = err2
			return
		}
		st = st2
		s.statsCacheMu.Lock()
		if s.statsGen.Load() == g2 && (len(s.dirtyStatsBaseline) == 0 || g2 == s.dirtyStatsCleanGen) {
			s.cacheStatsVal = st2
			s.cacheStatsGen = g2
			s.cacheStatsValid = true
			s.statsFullGen++
		}
		s.statsCacheMu.Unlock()
	}()

	select {
	case <-fl.done:
		return fl.st, fl.err
	case <-ctx.Done():
		return CacheStats{}, ctx.Err()
	}
}

func (s *SQLiteStore) computeCacheStats(ctx context.Context, q sqlQuerier) (CacheStats, error) {
	s.cacheStatsScans.Add(1)
	pins, overrides, hasRoot, err := s.snapshotPinsAndOwners(ctx)
	if err != nil {
		return CacheStats{}, err
	}

	var st CacheStats
	if len(pins) == 0 && !hasRoot {
		err = q.QueryRowContext(ctx, `
SELECT
	COALESCE(SUM(b.disk_size), 0),
	COALESCE(SUM(CASE WHEN e.item_id IS NOT NULL AND e.sync_state != 'clean' THEN b.disk_size ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN (b.item_id LIKE 'local:%' OR b.item_id LIKE 'pending:%') OR (e.item_id IS NOT NULL AND e.sync_state != 'clean') THEN b.disk_size ELSE 0 END), 0),
	COUNT(*)
FROM blobs b
LEFT JOIN entries e ON e.item_id = b.item_id
WHERE b.state IN ('hydrated', 'stale')`).Scan(
			&st.TotalBytes, &st.DirtyBytes, &st.UnpinnedProtectedBytes, &st.BlobCount,
		)
		if err != nil {
			return CacheStats{}, err
		}
		st.UnpinnedBytes = st.TotalBytes
		return st, nil
	}

	pm := newPinMatcher(pins)
	rows, err := q.QueryContext(ctx, `
SELECT
	b.item_id,
	b.disk_size,
	e.item_id IS NOT NULL,
	COALESCE(e.path, ''),
	COALESCE(e.sync_state, ''),
	COALESCE(e.perm_owner, '')
FROM blobs b
LEFT JOIN entries e ON e.item_id = b.item_id
WHERE b.state IN ('hydrated', 'stale')`)
	if err != nil {
		return CacheStats{}, err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			itemID    string
			diskSize  int64
			hasEntry  int
			pathLower string
			syncState string
			permOwner string
		)
		if err := rows.Scan(&itemID, &diskSize, &hasEntry, &pathLower, &syncState, &permOwner); err != nil {
			return CacheStats{}, err
		}
		st.TotalBytes += diskSize
		st.BlobCount++
		isPinned := hasEntry != 0 && pm.match(pathLower)
		isDirty := hasEntry != 0 && syncState != string(SyncClean)
		isLocalOrPending := strings.HasPrefix(itemID, "local:") || strings.HasPrefix(itemID, "pending:")
		isRoot := hasEntry != 0 && hasRoot && isPathRootOwnedInRAM(pathLower, permOwner, overrides)
		if isPinned {
			st.PinnedBytes += diskSize
		}
		if isDirty {
			st.DirtyBytes += diskSize
		}
		if !isPinned && (isLocalOrPending || isDirty || isRoot) {
			st.UnpinnedProtectedBytes += diskSize
		}
	}
	if err := rows.Err(); err != nil {
		return CacheStats{}, err
	}
	st.UnpinnedBytes = max(0, st.TotalBytes-st.PinnedBytes)
	return st, nil
}

// ListEvictableBlobsLRU returns hydrated/stale blobs NOT covered by any pin rule,
// NOT dirty, and NOT root-owned (strict Pin, Dirty & Root-Local Immunity Invariants),
// plus stale orphaned blobs (>60s old with no matching entry row), ordered oldest-first.
// Filtered in O(N) using the RAM pins and ownerOverrides snapshots (zero correlated subqueries).
func (s *SQLiteStore) ListEvictableBlobsLRU(ctx context.Context) ([]BlobRecord, error) {
	pins, overrides, hasRoot, err := s.snapshotPinsAndOwners(ctx)
	if err != nil {
		return nil, err
	}
	pm := newPinMatcher(pins)
	orphanCutoffNs := time.Now().UTC().Add(-60 * time.Second).UnixNano()

	rows, err := s.readDB.QueryContext(ctx, `
SELECT
	b.item_id, b.blob_key, b.disk_size, b.quick_xor_hash, b.state, b.last_access_ns, b.updated_at_ns,
	e.item_id IS NOT NULL, COALESCE(e.path, ''), COALESCE(e.sync_state, ''), COALESCE(e.perm_owner, '')
FROM blobs b
LEFT JOIN entries e ON e.item_id = b.item_id
WHERE b.state IN ('hydrated', 'stale')
ORDER BY b.last_access_ns ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []BlobRecord
	for rows.Next() {
		var (
			rec       BlobRecord
			state     string
			lastNs    int64
			updNs     int64
			hasEntry  int
			pathLower string
			syncState string
			permOwner string
		)
		if err := rows.Scan(
			&rec.ItemID, &rec.BlobKey, &rec.DiskSize, &rec.QuickXorHash, &state, &lastNs, &updNs,
			&hasEntry, &pathLower, &syncState, &permOwner,
		); err != nil {
			return nil, err
		}
		if hasEntry == 0 {
			if updNs >= orphanCutoffNs {
				continue
			}
		} else {
			if strings.HasPrefix(rec.ItemID, "local:") || strings.HasPrefix(rec.ItemID, "pending:") {
				continue
			}
			if syncState != string(SyncClean) {
				continue
			}
			if hasRoot && isPathRootOwnedInRAM(pathLower, permOwner, overrides) {
				continue
			}
			if pm.match(pathLower) {
				continue
			}
		}
		rec.State = BlobState(state)
		rec.LastAccess = time.Unix(0, lastNs).UTC()
		rec.UpdatedAt = time.Unix(0, updNs).UTC()
		out = append(out, rec)
	}
	return out, rows.Err()
}

// GetState reads an arbitrary persistent sync_state key.
func (s *SQLiteStore) GetState(ctx context.Context, key string) (string, error) {
	var val string
	err := s.readDB.QueryRowContext(ctx, `SELECT value FROM sync_state WHERE key = ?`, key).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return val, err
}

// SetState writes a persistent sync_state key/value pair.
func (s *SQLiteStore) SetState(ctx context.Context, key, value string) error {
	_, err := s.writeDB.ExecContext(ctx, `
INSERT INTO sync_state (key, value) VALUES (?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value
`, key, value)
	return err
}

// GetDeltaToken returns the persisted Microsoft Graph deltaLink/token, or "" if none exists yet.
func (s *SQLiteStore) GetDeltaToken(ctx context.Context) (string, error) {
	tok, err := s.GetState(ctx, stateKeyDeltaToken)
	if errors.Is(err, ErrNotFound) {
		return "", nil
	}
	return tok, err
}

// SetDeltaToken persists (or clears when empty) the Microsoft Graph deltaLink/token.
func (s *SQLiteStore) SetDeltaToken(ctx context.Context, token string) error {
	if token == "" {
		_, err := s.writeDB.ExecContext(ctx, `DELETE FROM sync_state WHERE key = ?`, stateKeyDeltaToken)
		return err
	}
	return s.SetState(ctx, stateKeyDeltaToken, token)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanEntry(r rowScanner) (*Entry, error) {
	var (
		e        Entry
		isDir    int
		modNs    int64
		syncStr  string
		permMode int64
	)
	err := r.Scan(
		&e.ItemID, &e.ParentID, &e.Path, &e.RemotePath, &e.Name, &isDir, &e.Size, &modNs,
		&e.QuickXorHash, &e.ETag, &syncStr, &e.RemoteHash, &e.RemoteSize, &e.OrigPath, &e.Generation,
		&permMode, &e.PermOwner, &e.PermGroup, &e.PermUpdatedNs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	e.IsDir = isDir != 0
	e.ModTime = time.Unix(0, modNs).UTC()
	e.SyncState = NormalizeSyncState(SyncState(syncStr))
	if permMode > 0 {
		e.PermMode = uint32(permMode)
	}
	return &e, nil
}

func scanEntries(rows *sql.Rows) ([]Entry, error) {
	var out []Entry
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *e)
	}
	return out, rows.Err()
}
