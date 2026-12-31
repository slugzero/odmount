package metadb

import (
	"context"
	"database/sql"
	"maps"
	"strings"
	"sync"
	"time"
)

const (
	// readCacheShards and max*CachePerGen bound memory across 2 generations (cur + prev)
	// to ~262K path + ~262K ID entries max while keeping the most recent half intact on rotation.
	readCacheShards    = 64
	maxPathCachePerGen = 2048
	maxIDCachePerGen   = 2048

	// Singleflight parent-directory warming bounds.
	dirWarmMaxChildren  = 4096
	maxWarmedDirsPerGen = 16384

	rclonelinkSuffix = ".rclonelink"

	// hasRootOwnerSQL matches idx_entries_perm_overrides's exact partial-index predicate
	// so SQLite inspects only overridden rows instead of scanning the full entries table.
	hasRootOwnerSQL = `SELECT 1 FROM entries WHERE (perm_mode != 0 OR perm_owner != '' OR perm_group != '' OR perm_updated_ns != 0) AND LOWER(perm_owner) IN ('root', '0') LIMIT 1`

	// ownerOverridesSQL loads all rows with explicit perm_owner overrides via idx_entries_perm_owner.
	ownerOverridesSQL = `SELECT path, is_dir, perm_owner FROM entries WHERE perm_owner != ''`

	// symlinkPathsSQL matches idx_entries_rclonelink's exact partial-index predicate
	// so SQLite scans only .rclonelink rows instead of the full entries table.
	symlinkPathsSQL = `SELECT path FROM entries WHERE SUBSTR(path, -11) = '.rclonelink'`
)

type ownerOverride struct {
	owner string
	isDir bool
}

func isRootOwnerStr(owner string) bool {
	o := strings.TrimSpace(owner)
	return strings.EqualFold(o, "root") || o == "0"
}

func fnvShard(s string) uint64 {
	const (
		offset64 uint64 = 14695981039346656037
		prime64  uint64 = 1099511628211
	)
	h := offset64
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h & (readCacheShards - 1)
}

type cachedPathEntry struct {
	entry  *Entry // nil indicates negative cache hit
	exists bool
}

type pathCacheShard struct {
	mu    sync.RWMutex
	epoch uint64
	cur   map[string]cachedPathEntry
	prev  map[string]cachedPathEntry
}

type cachedIDEntry struct {
	entry  *Entry
	blob   *BlobRecord
	exists bool
}

type idCacheShard struct {
	mu    sync.RWMutex
	epoch uint64
	cur   map[string]cachedIDEntry
	prev  map[string]cachedIDEntry
}

func cloneEntryPtr(e *Entry) *Entry {
	if e == nil {
		return nil
	}
	c := *e
	return &c
}

func cloneBlobPtr(b *BlobRecord) *BlobRecord {
	if b == nil {
		return nil
	}
	c := *b
	return &c
}

// ReadCacheStats exposes cumulative in-memory read-cache counters for diagnostics.
type ReadCacheStats struct {
	Hits             int64
	Misses           int64
	Invalidations    int64
	DirWarmQueries   int64
	DirWarmCoalesced int64
}

// ReadCacheStats returns cumulative read-cache counters.
func (s *SQLiteStore) ReadCacheStats() ReadCacheStats {
	return ReadCacheStats{
		Hits:             s.readCacheHits.Load(),
		Misses:           s.readCacheMisses.Load(),
		Invalidations:    s.readCacheInvalidations.Load(),
		DirWarmQueries:   s.dirWarmQueries.Load(),
		DirWarmCoalesced: s.dirWarmCoalesced.Load(),
	}
}

type dirWarmFlight struct {
	done chan struct{}
}

func parentDirLower(pathLower string) string {
	idx := strings.LastIndexByte(pathLower, '/')
	if idx <= 0 {
		return ""
	}
	return pathLower[:idx]
}

func (s *SQLiteStore) initReadCache() {
	s.readCacheEpoch.Store(1)
	s.writeSeq.Store(1)
	for i := range s.pathCache {
		s.pathCache[i].epoch = 1
		s.pathCache[i].cur = make(map[string]cachedPathEntry)
		s.pathCache[i].prev = nil
	}
	for i := range s.idCache {
		s.idCache[i].epoch = 1
		s.idCache[i].cur = make(map[string]cachedIDEntry)
		s.idCache[i].prev = nil
	}
	s.dirWarmMu.Lock()
	s.dirWarmEpoch = 1
	s.warmedDirsCur = make(map[string]struct{})
	s.warmedDirsPrev = nil
	s.dirWarmFlights = make(map[string]*dirWarmFlight)
	s.dirWarmMu.Unlock()
}

func (s *SQLiteStore) getCachedPath(pathLower string) (entry *Entry, exists bool, hit bool) {
	sh := &s.pathCache[fnvShard(pathLower)]
	ep := s.readCacheEpoch.Load()
	sh.mu.RLock()
	var ce cachedPathEntry
	var ok bool
	if sh.epoch == ep {
		ce, ok = sh.cur[pathLower]
		if !ok && sh.prev != nil {
			ce, ok = sh.prev[pathLower]
		}
	}
	sh.mu.RUnlock()
	if !ok {
		s.readCacheMisses.Add(1)
		return nil, false, false
	}
	s.readCacheHits.Add(1)
	return cloneEntryPtr(ce.entry), ce.exists, true
}

func (s *SQLiteStore) putCachedPathPrecloned(pathLower string, e *Entry, seq, epoch uint64) {
	if s.writeSeq.Load() != seq || s.readCacheEpoch.Load() != epoch {
		return
	}
	sh := &s.pathCache[fnvShard(pathLower)]
	sh.mu.Lock()
	if s.writeSeq.Load() != seq || s.readCacheEpoch.Load() != epoch {
		sh.mu.Unlock()
		return
	}
	if sh.epoch != epoch {
		sh.cur = make(map[string]cachedPathEntry)
		sh.prev = nil
		sh.epoch = epoch
	}
	if _, exists := sh.cur[pathLower]; !exists && len(sh.cur) >= maxPathCachePerGen {
		sh.prev = sh.cur
		sh.cur = make(map[string]cachedPathEntry)
	}
	sh.cur[pathLower] = cachedPathEntry{
		entry:  e,
		exists: e != nil,
	}
	if sh.prev != nil {
		delete(sh.prev, pathLower)
	}
	sh.mu.Unlock()
}

func (s *SQLiteStore) putCachedPath(pathLower string, e *Entry, seq, epoch uint64) {
	s.putCachedPathPrecloned(pathLower, cloneEntryPtr(e), seq, epoch)
}

func (s *SQLiteStore) getCachedID(itemID string) (entry *Entry, blob *BlobRecord, exists bool, hit bool) {
	sh := &s.idCache[fnvShard(itemID)]
	ep := s.readCacheEpoch.Load()
	sh.mu.RLock()
	var ce cachedIDEntry
	var ok bool
	if sh.epoch == ep {
		ce, ok = sh.cur[itemID]
		if !ok && sh.prev != nil {
			ce, ok = sh.prev[itemID]
		}
	}
	sh.mu.RUnlock()
	if !ok {
		s.readCacheMisses.Add(1)
		return nil, nil, false, false
	}
	s.readCacheHits.Add(1)
	return cloneEntryPtr(ce.entry), cloneBlobPtr(ce.blob), ce.exists, true
}

func (s *SQLiteStore) putCachedIDPrecloned(itemID string, e *Entry, b *BlobRecord, seq, epoch uint64) {
	if s.writeSeq.Load() != seq || s.readCacheEpoch.Load() != epoch {
		return
	}
	sh := &s.idCache[fnvShard(itemID)]
	sh.mu.Lock()
	if s.writeSeq.Load() != seq || s.readCacheEpoch.Load() != epoch {
		sh.mu.Unlock()
		return
	}
	if sh.epoch != epoch {
		sh.cur = make(map[string]cachedIDEntry)
		sh.prev = nil
		sh.epoch = epoch
	}
	if _, exists := sh.cur[itemID]; !exists && len(sh.cur) >= maxIDCachePerGen {
		sh.prev = sh.cur
		sh.cur = make(map[string]cachedIDEntry)
	}
	sh.cur[itemID] = cachedIDEntry{
		entry:  e,
		blob:   b,
		exists: e != nil,
	}
	if sh.prev != nil {
		delete(sh.prev, itemID)
	}
	sh.mu.Unlock()
}

func (s *SQLiteStore) putCachedID(itemID string, e *Entry, b *BlobRecord, seq, epoch uint64) {
	s.putCachedIDPrecloned(itemID, cloneEntryPtr(e), cloneBlobPtr(b), seq, epoch)
}

// putCachedEntryShared clones e and b once and shares the immutable *Entry pointer
// across both pathCache and idCache.
func (s *SQLiteStore) putCachedEntryShared(pathLower string, e *Entry, b *BlobRecord, seq, epoch uint64) {
	eCopy := cloneEntryPtr(e)
	bCopy := cloneBlobPtr(b)
	s.putCachedPathPrecloned(pathLower, eCopy, seq, epoch)
	if eCopy != nil && eCopy.ItemID != "" {
		s.putCachedIDPrecloned(eCopy.ItemID, eCopy, bCopy, seq, epoch)
	}
}

// evictReadCache removes specific itemIDs and pathLowers strictly AFTER a committed write.
// It also discovers and evicts any cached path associated with an evicted itemID.
func (s *SQLiteStore) evictReadCache(itemIDs []string, pathLowers []string) {
	s.writeSeq.Add(1)
	extraPaths := pathLowers
	for _, id := range itemIDs {
		if id == "" {
			continue
		}
		sh := &s.idCache[fnvShard(id)]
		sh.mu.Lock()
		if ce, ok := sh.cur[id]; ok {
			if ce.entry != nil && ce.entry.Path != "" {
				extraPaths = append(extraPaths, ce.entry.Path)
			}
			delete(sh.cur, id)
		}
		if sh.prev != nil {
			if ce, ok := sh.prev[id]; ok {
				if ce.entry != nil && ce.entry.Path != "" {
					extraPaths = append(extraPaths, ce.entry.Path)
				}
				delete(sh.prev, id)
			}
		}
		sh.mu.Unlock()
	}
	for _, pl := range extraPaths {
		sh := &s.pathCache[fnvShard(pl)]
		sh.mu.Lock()
		delete(sh.cur, pl)
		if sh.prev != nil {
			delete(sh.prev, pl)
		}
		sh.mu.Unlock()
	}
	if len(extraPaths) > 0 {
		// Keep parent in warmedDirs so untouched siblings stay cached and lookup
		// misses on parent use the prepared point query instead of re-warming the page.
		s.dirWarmMu.Lock()
		for _, pl := range extraPaths {
			delete(s.warmedDirsCur, pl)
			if s.warmedDirsPrev != nil {
				delete(s.warmedDirsPrev, pl)
			}
		}
		s.dirWarmMu.Unlock()
	}
}

// invalidateReadCacheAll drops all cached entries across both caches in O(1) strictly AFTER commit.
func (s *SQLiteStore) invalidateReadCacheAll() {
	s.readCacheInvalidations.Add(1)
	s.writeSeq.Add(1)
	s.readCacheEpoch.Add(1)
}

func (s *SQLiteStore) updateCachedBlobAccess(itemID string, ts time.Time) {
	if itemID == "" {
		return
	}
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	utc := ts.UTC()
	sh := &s.idCache[fnvShard(itemID)]
	sh.mu.Lock()
	if ce, ok := sh.cur[itemID]; ok {
		if ce.blob != nil && ce.blob.LastAccess.Before(utc) {
			bCopy := *ce.blob
			bCopy.LastAccess = utc
			ce.blob = &bCopy
			sh.cur[itemID] = ce
		}
	} else if sh.prev != nil {
		if ce, ok := sh.prev[itemID]; ok && ce.blob != nil && ce.blob.LastAccess.Before(utc) {
			bCopy := *ce.blob
			bCopy.LastAccess = utc
			ce.blob = &bCopy
			sh.prev[itemID] = ce
		}
	}
	sh.mu.Unlock()
}

// updateCachedEntryInPlace updates an already-cached *Entry in both idCache (preserving ce.blob)
// and pathCache after commit. Falls back to evictReadCache when the entry's path changed.
func (s *SQLiteStore) updateCachedEntryInPlace(e *Entry) {
	if e == nil || e.ItemID == "" {
		return
	}
	pKey := e.Path
	s.writeSeq.Add(1)
	eCopy := cloneEntryPtr(e)

	var oldPathKey string
	idMismatch := false
	sh := &s.idCache[fnvShard(e.ItemID)]
	sh.mu.Lock()
	if ce, ok := sh.cur[e.ItemID]; ok {
		if ce.entry != nil && ce.entry.Path == pKey {
			ce.entry = eCopy
			ce.exists = true
			sh.cur[e.ItemID] = ce
		} else {
			if ce.entry != nil && ce.entry.Path != "" {
				oldPathKey = ce.entry.Path
			}
			delete(sh.cur, e.ItemID)
			idMismatch = true
		}
	} else if sh.prev != nil {
		if ce, ok := sh.prev[e.ItemID]; ok {
			if ce.entry != nil && ce.entry.Path == pKey {
				ce.entry = eCopy
				ce.exists = true
				sh.prev[e.ItemID] = ce
			} else {
				if ce.entry != nil && ce.entry.Path != "" {
					oldPathKey = ce.entry.Path
				}
				delete(sh.prev, e.ItemID)
				idMismatch = true
			}
		}
	}
	sh.mu.Unlock()

	if idMismatch {
		evictPaths := []string{pKey}
		if oldPathKey != "" && oldPathKey != pKey {
			evictPaths = append(evictPaths, oldPathKey)
		}
		for _, pl := range evictPaths {
			psh := &s.pathCache[fnvShard(pl)]
			psh.mu.Lock()
			delete(psh.cur, pl)
			if psh.prev != nil {
				delete(psh.prev, pl)
			}
			psh.mu.Unlock()
		}
		return
	}

	psh := &s.pathCache[fnvShard(pKey)]
	psh.mu.Lock()
	if ce, ok := psh.cur[pKey]; ok {
		if ce.entry != nil && ce.entry.ItemID == e.ItemID {
			ce.entry = eCopy
			ce.exists = true
			psh.cur[pKey] = ce
		} else {
			delete(psh.cur, pKey)
		}
	} else if psh.prev != nil {
		if ce, ok := psh.prev[pKey]; ok {
			if ce.entry != nil && ce.entry.ItemID == e.ItemID {
				ce.entry = eCopy
				ce.exists = true
				psh.prev[pKey] = ce
			} else {
				delete(psh.prev, pKey)
			}
		}
	}
	psh.mu.Unlock()
}

// -----------------------------------------------------------------------------
// Pin & Root-Owner RAM Mirror + Exact Incremental CacheStats / PendingPinCount
// -----------------------------------------------------------------------------

func (s *SQLiteStore) loadOwnerOverrides(ctx context.Context) (map[string]ownerOverride, bool, error) {
	rows, err := s.stmtOwnerOverrides.QueryContext(ctx)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	var overrides map[string]ownerOverride
	hasRoot := false
	for rows.Next() {
		var pLower, owner string
		var isDir int
		if err := rows.Scan(&pLower, &isDir, &owner); err != nil {
			return nil, false, err
		}
		if overrides == nil {
			overrides = make(map[string]ownerOverride)
		}
		overrides[pLower] = ownerOverride{owner: owner, isDir: isDir != 0}
		if isRootOwnerStr(owner) {
			hasRoot = true
		}
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return overrides, hasRoot, nil
}

func (s *SQLiteStore) loadSymlinkPaths(ctx context.Context) (map[string]struct{}, error) {
	rows, err := s.stmtSymlinkPaths.QueryContext(ctx)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var syms map[string]struct{}
	for rows.Next() {
		var pLower string
		if err := rows.Scan(&pLower); err != nil {
			return nil, err
		}
		if syms == nil {
			syms = make(map[string]struct{})
		}
		syms[pLower] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return syms, nil
}

func (s *SQLiteStore) refreshSymlinkPaths() {
	syms, err := s.loadSymlinkPaths(context.Background())
	s.pinsMu.Lock()
	if err == nil {
		s.symlinkPaths = syms
		s.symlinksLoaded = true
	} else {
		// Fail safe: force LookupChild back to SQLite dual lookup until reloaded.
		s.symlinksLoaded = false
	}
	s.pinsMu.Unlock()
}

func (s *SQLiteStore) definitelyNoSymlink(pathLower string) bool {
	if !strings.HasSuffix(pathLower, rclonelinkSuffix) {
		return false
	}
	s.pinsMu.RLock()
	loaded := s.symlinksLoaded
	_, exists := s.symlinkPaths[pathLower]
	s.pinsMu.RUnlock()
	return loaded && !exists
}

type tombMirrorEntry struct {
	pathLower string
	isDir     bool
	gen       int64
}

type tombMirrorUpdate struct {
	id    string
	entry tombMirrorEntry
}

func (s *SQLiteStore) refreshTombstoneMirror() {
	s.tombMutationMu.Lock()
	defer s.tombMutationMu.Unlock()
	s.refreshTombstoneMirrorLocked()
}

// refreshTombstoneMirrorLocked reloads the full tombstone RAM mirror from SQLite.
// Caller must hold s.tombMutationMu (or run exclusively during store initialization).
func (s *SQLiteStore) refreshTombstoneMirrorLocked() {
	rows, err := s.stmtReadTombstonesMirror.QueryContext(context.Background())
	if err != nil {
		s.tombstonesLoaded.Store(false)
		return
	}
	byID := make(map[string]tombMirrorEntry)
	byPath := make(map[string]int64)
	dirByPath := make(map[string]int64)
	for rows.Next() {
		var (
			id, pLower string
			isDir      int
			gen        int64
		)
		if scanErr := rows.Scan(&id, &pLower, &isDir, &gen); scanErr != nil {
			rows.Close()
			s.tombstonesLoaded.Store(false)
			return
		}
		byID[id] = tombMirrorEntry{
			pathLower: pLower,
			isDir:     isDir != 0,
			gen:       gen,
		}
		if prev, ok := byPath[pLower]; !ok || gen > prev {
			byPath[pLower] = gen
		}
		if isDir != 0 {
			if prev, ok := dirByPath[pLower]; !ok || gen > prev {
				dirByPath[pLower] = gen
			}
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		s.tombstonesLoaded.Store(false)
		return
	}
	rows.Close()

	s.tombstoneMu.Lock()
	s.tombByID = byID
	s.tombByPath = byPath
	s.tombDirByPath = dirByPath
	s.tombstoneCount.Store(int64(len(byID)))
	s.tombstonesLoaded.Store(true)
	s.tombstoneMu.Unlock()
}

// recomputeTombPathLocked recomputes the max generation in tombByPath and tombDirByPath
// for pathLower from tombByID. Caller must hold s.tombstoneMu.Lock().
func (s *SQLiteStore) recomputeTombPathLocked(pathLower string) {
	var (
		hasAny    bool
		maxGen    int64
		hasDir    bool
		maxDirGen int64
	)
	for _, e := range s.tombByID {
		if e.pathLower != pathLower {
			continue
		}
		if !hasAny || e.gen > maxGen {
			hasAny = true
			maxGen = e.gen
		}
		if e.isDir && (!hasDir || e.gen > maxDirGen) {
			hasDir = true
			maxDirGen = e.gen
		}
	}
	if hasAny {
		s.tombByPath[pathLower] = maxGen
	} else {
		delete(s.tombByPath, pathLower)
	}
	if hasDir {
		s.tombDirByPath[pathLower] = maxDirGen
	} else {
		delete(s.tombDirByPath, pathLower)
	}
}

// upsertTombstoneMirrorEntriesLocked applies newly committed tombstone rows to the RAM
// mirror without querying SQLite. Caller must hold s.tombMutationMu.
func (s *SQLiteStore) upsertTombstoneMirrorEntriesLocked(added []tombMirrorUpdate) {
	s.tombstoneMu.Lock()
	defer s.tombstoneMu.Unlock()
	if !s.tombstonesLoaded.Load() {
		return
	}
	if s.tombByID == nil {
		s.tombByID = make(map[string]tombMirrorEntry, len(added))
	}
	if s.tombByPath == nil {
		s.tombByPath = make(map[string]int64, len(added))
	}
	if s.tombDirByPath == nil {
		s.tombDirByPath = make(map[string]int64)
	}
	for _, u := range added {
		old, existed := s.tombByID[u.id]
		s.tombByID[u.id] = u.entry
		if existed && (old.pathLower != u.entry.pathLower || old.isDir != u.entry.isDir || old.gen > u.entry.gen) {
			s.recomputeTombPathLocked(old.pathLower)
		}
		if prev, ok := s.tombByPath[u.entry.pathLower]; !ok || u.entry.gen > prev {
			s.tombByPath[u.entry.pathLower] = u.entry.gen
		}
		if u.entry.isDir {
			if prev, ok := s.tombDirByPath[u.entry.pathLower]; !ok || u.entry.gen > prev {
				s.tombDirByPath[u.entry.pathLower] = u.entry.gen
			}
		}
	}
	s.tombstoneCount.Store(int64(len(s.tombByID)))
}

type removedTomb struct {
	id        string
	pathLower string
}

// coalesceTombstoneMirrorByRemovedLocked evicts the exact rows removed by
// DELETE ... RETURNING item_id, path_lower and inserts added tombstones directly
// in the RAM mirror in O(k) without scanning tombByID/tombByPath/tombDirByPath.
// Caller must hold s.tombMutationMu.
func (s *SQLiteStore) coalesceTombstoneMirrorByRemovedLocked(removed []removedTomb, added []tombMirrorUpdate) {
	s.tombstoneMu.Lock()
	defer s.tombstoneMu.Unlock()
	if !s.tombstonesLoaded.Load() {
		return
	}
	for _, r := range removed {
		delete(s.tombByID, r.id)
		delete(s.tombByPath, r.pathLower)
		delete(s.tombDirByPath, r.pathLower)
	}
	if len(added) > 0 {
		if s.tombByID == nil {
			s.tombByID = make(map[string]tombMirrorEntry, len(added))
		}
		if s.tombByPath == nil {
			s.tombByPath = make(map[string]int64, len(added))
		}
		if s.tombDirByPath == nil {
			s.tombDirByPath = make(map[string]int64)
		}
		for _, u := range added {
			old, existed := s.tombByID[u.id]
			s.tombByID[u.id] = u.entry
			if existed && (old.pathLower != u.entry.pathLower || old.isDir != u.entry.isDir || old.gen > u.entry.gen) {
				s.recomputeTombPathLocked(old.pathLower)
			}
			if prev, ok := s.tombByPath[u.entry.pathLower]; !ok || u.entry.gen > prev {
				s.tombByPath[u.entry.pathLower] = u.entry.gen
			}
			if u.entry.isDir {
				if prev, ok := s.tombDirByPath[u.entry.pathLower]; !ok || u.entry.gen > prev {
					s.tombDirByPath[u.entry.pathLower] = u.entry.gen
				}
			}
		}
	}
	s.tombstoneCount.Store(int64(len(s.tombByID)))
}

// deleteTombstoneMirrorByIDLocked removes a completed tombstone from the RAM mirror
// without querying SQLite. Caller must hold s.tombMutationMu.
func (s *SQLiteStore) deleteTombstoneMirrorByIDLocked(itemID string) {
	s.tombstoneMu.Lock()
	defer s.tombstoneMu.Unlock()
	if !s.tombstonesLoaded.Load() {
		return
	}
	old, ok := s.tombByID[itemID]
	if !ok {
		return
	}
	delete(s.tombByID, itemID)
	s.tombstoneCount.Store(int64(len(s.tombByID)))
	if len(s.tombByID) == 0 {
		clear(s.tombByPath)
		clear(s.tombDirByPath)
		return
	}
	if s.tombByPath[old.pathLower] == old.gen || (old.isDir && s.tombDirByPath[old.pathLower] == old.gen) {
		s.recomputeTombPathLocked(old.pathLower)
	}
}

func (s *SQLiteStore) hasNoTombstones() bool {
	return s.tombstonesLoaded.Load() && s.tombstoneCount.Load() == 0
}

// hasTombstoneAncestorInRAM checks whether parentID or any directory ancestor of remoteLower
// is present in the tombstone RAM mirror.
func (s *SQLiteStore) hasTombstoneAncestorInRAM(remoteLower, parentID string) (covered bool, loaded bool) {
	if !s.tombstonesLoaded.Load() {
		return false, false
	}
	if s.tombstoneCount.Load() == 0 {
		return false, true
	}
	s.tombstoneMu.RLock()
	if parentID != "" {
		if _, ok := s.tombByID[parentID]; ok {
			s.tombstoneMu.RUnlock()
			return true, true
		}
	}
	if remoteLower != "" && len(s.tombDirByPath) > 0 {
		for idx := 0; idx < len(remoteLower); {
			slash := strings.IndexByte(remoteLower[idx:], '/')
			if slash < 0 {
				break
			}
			if _, ok := s.tombDirByPath[remoteLower[:idx+slash]]; ok {
				s.tombstoneMu.RUnlock()
				return true, true
			}
			idx += slash + 1
		}
	}
	s.tombstoneMu.RUnlock()
	return false, true
}

// hasExactPinInRAM reports whether an explicit pin rule matches pathLower exactly.
func (s *SQLiteStore) hasAnyPinsInRAM() (hasAny bool, loaded bool) {
	s.pinsMu.RLock()
	loaded = s.pinsLoaded
	hasAny = len(s.cachedPins) > 0
	s.pinsMu.RUnlock()
	return hasAny, loaded
}

func (s *SQLiteStore) hasExactPinInRAM(pathLower string) (hasPin bool, loaded bool) {
	s.pinsMu.RLock()
	loaded = s.pinsLoaded
	pins := s.cachedPins
	s.pinsMu.RUnlock()
	if !loaded {
		return false, false
	}
	for _, p := range pins {
		if NormalizePath(p.Path) == pathLower {
			return true, true
		}
	}
	return false, true
}

func (s *SQLiteStore) markOrigMovesNonZeroLocked() {
	s.origMovesGen.Add(1)
	s.origMovesNonZero.Store(true)
	s.origMovesLoaded.Store(true)
}

func (s *SQLiteStore) refreshOrigMovesNonZero(ctx context.Context) {
	if s.stmtReadHasAnyOrigPath == nil {
		return
	}
	g := s.origMovesGen.Load()
	var exists int
	if err := s.stmtReadHasAnyOrigPath.QueryRowContext(ctx).Scan(&exists); err != nil {
		// Conservative fallback: keep querying orig_path_lower until a probe succeeds.
		s.origMovesNonZero.Store(true)
		s.origMovesLoaded.Store(false)
		return
	}
	if exists == 0 {
		s.commitMu.Lock()
		if s.origMovesGen.Load() == g {
			s.origMovesNonZero.Store(false)
			s.origMovesLoaded.Store(true)
		}
		s.commitMu.Unlock()
		return
	}
	s.origMovesNonZero.Store(true)
	s.origMovesLoaded.Store(true)
}

// updateCachedBlobInPlace refreshes the cached *BlobRecord for rec.ItemID in idCache
// without evicting the associated *Entry. Must be called under commitMu after commit.
func (s *SQLiteStore) updateCachedBlobInPlace(rec BlobRecord) {
	if rec.ItemID == "" {
		return
	}
	s.writeSeq.Add(1)
	bCopy := cloneBlobPtr(&rec)
	sh := &s.idCache[fnvShard(rec.ItemID)]
	sh.mu.Lock()
	if ce, ok := sh.cur[rec.ItemID]; ok && ce.exists && ce.entry != nil {
		ce.blob = bCopy
		sh.cur[rec.ItemID] = ce
	} else if sh.prev != nil {
		if ce, ok := sh.prev[rec.ItemID]; ok && ce.exists && ce.entry != nil {
			ce.blob = bCopy
			sh.cur[rec.ItemID] = ce
			delete(sh.prev, rec.ItemID)
		}
	}
	sh.mu.Unlock()
}

// updateCachedBlobDiskSizeInPlace updates DiskSize and UpdatedAt on a cached *BlobRecord
// by cloning before mutation so concurrent readers never race. Must be called under commitMu after commit.
func (s *SQLiteStore) updateCachedBlobDiskSizeInPlace(itemID string, diskSize int64, updatedAt time.Time) {
	if itemID == "" {
		return
	}
	s.writeSeq.Add(1)
	sh := &s.idCache[fnvShard(itemID)]
	sh.mu.Lock()
	if ce, ok := sh.cur[itemID]; ok && ce.exists && ce.entry != nil && ce.blob != nil {
		bCopy := cloneBlobPtr(ce.blob)
		bCopy.DiskSize = diskSize
		bCopy.UpdatedAt = updatedAt
		ce.blob = bCopy
		sh.cur[itemID] = ce
	} else if sh.prev != nil {
		if ce, ok := sh.prev[itemID]; ok && ce.exists && ce.entry != nil && ce.blob != nil {
			bCopy := cloneBlobPtr(ce.blob)
			bCopy.DiskSize = diskSize
			bCopy.UpdatedAt = updatedAt
			ce.blob = bCopy
			sh.cur[itemID] = ce
			delete(sh.prev, itemID)
		}
	}
	sh.mu.Unlock()
}

func (s *SQLiteStore) refreshRemoteTrashCount() {
	var n int64
	if err := s.readDB.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM remote_trash`).Scan(&n); err != nil {
		s.remoteTrashLoaded.Store(false)
		return
	}
	s.remoteTrashCount.Store(n)
	s.remoteTrashLoaded.Store(true)
}

func (s *SQLiteStore) markDirWarmed(dirLower string, seq, epoch uint64) {
	if s.writeSeq.Load() != seq || s.readCacheEpoch.Load() != epoch {
		return
	}
	s.dirWarmMu.Lock()
	if s.writeSeq.Load() != seq || s.readCacheEpoch.Load() != epoch {
		s.dirWarmMu.Unlock()
		return
	}
	if s.dirWarmEpoch != epoch {
		s.warmedDirsCur = make(map[string]struct{})
		s.warmedDirsPrev = nil
		s.dirWarmEpoch = epoch
	}
	if _, ok := s.warmedDirsCur[dirLower]; !ok && len(s.warmedDirsCur) >= maxWarmedDirsPerGen {
		s.warmedDirsPrev = s.warmedDirsCur
		s.warmedDirsCur = make(map[string]struct{})
	}
	s.warmedDirsCur[dirLower] = struct{}{}
	if s.warmedDirsPrev != nil {
		delete(s.warmedDirsPrev, dirLower)
	}
	s.dirWarmMu.Unlock()
}

// warmDirForLookupMiss loads up to dirWarmMaxChildren siblings of cLower in a single
// range scan over idx_entries_dir_lower, coalescing concurrent misses on the same parent dir.
// Lock ordering: never hold dirWarmMu while acquiring pathCache/idCache shard locks.
func (s *SQLiteStore) warmDirForLookupMiss(ctx context.Context, cLower string) (*Entry, bool, error) {
	if cLower == "" {
		return nil, false, nil
	}
	dirLower := parentDirLower(cLower)

	s.dirWarmMu.Lock()
	ep := s.readCacheEpoch.Load()
	if s.dirWarmEpoch != ep {
		s.warmedDirsCur = make(map[string]struct{})
		s.warmedDirsPrev = nil
		s.dirWarmEpoch = ep
	}
	if _, ok := s.warmedDirsCur[dirLower]; ok {
		s.dirWarmMu.Unlock()
		return nil, false, nil
	}
	if s.warmedDirsPrev != nil {
		if _, ok := s.warmedDirsPrev[dirLower]; ok {
			s.dirWarmMu.Unlock()
			return nil, false, nil
		}
	}
	if flight, inFlight := s.dirWarmFlights[dirLower]; inFlight {
		s.dirWarmCoalesced.Add(1)
		s.dirWarmMu.Unlock()
		select {
		case <-flight.done:
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
		if ce, exists, hit := s.getCachedPath(cLower); hit {
			if exists {
				return ce, true, nil
			}
			return nil, true, nil
		}
		return nil, false, nil
	}
	flight := &dirWarmFlight{done: make(chan struct{})}
	s.dirWarmFlights[dirLower] = flight
	s.dirWarmQueries.Add(1)
	s.dirWarmMu.Unlock()

	defer func() {
		s.dirWarmMu.Lock()
		if s.dirWarmFlights[dirLower] == flight {
			delete(s.dirWarmFlights, dirLower)
		}
		s.dirWarmMu.Unlock()
		close(flight.done)
	}()

	seq := s.writeSeq.Load()
	ep = s.readCacheEpoch.Load()
	entries, blobs, err := s.queryDirChildrenPage(ctx, dirLower, dirWarmMaxChildren+1)
	if err != nil {
		return nil, false, err
	}
	completeDir := len(entries) <= dirWarmMaxChildren
	if !completeDir {
		entries = entries[:dirWarmMaxChildren]
		blobs = blobs[:dirWarmMaxChildren]
	}

	var matched *Entry
	for i := range entries {
		pKey := entries[i].Path
		s.putCachedEntryShared(pKey, &entries[i], blobs[i], seq, ep)
		if pKey == cLower {
			matched = &entries[i]
		}
	}

	stillCurrent := s.writeSeq.Load() == seq && s.readCacheEpoch.Load() == ep
	if stillCurrent {
		s.markDirWarmed(dirLower, seq, ep)
		if completeDir && matched == nil {
			s.putCachedPath(cLower, nil, seq, ep)
		}
	}
	if matched != nil {
		return cloneEntryPtr(matched), true, nil
	}
	if completeDir && stillCurrent {
		return nil, true, nil
	}
	return nil, false, nil
}

func (s *SQLiteStore) queryDirChildrenPage(ctx context.Context, dirLower string, limit int) ([]Entry, []*BlobRecord, error) {
	rows, err := s.stmtDirChildrenWithBlobs.QueryContext(ctx, dirLower, limit)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	entries := make([]Entry, 0, min(limit, 64))
	blobs := make([]*BlobRecord, 0, min(limit, 64))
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
		entries = append(entries, e)
		blobs = append(blobs, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return entries, blobs, nil
}

func (s *SQLiteStore) reloadPinsAndRootOwner(ctx context.Context) error {
	pins, err := s.ListPins(ctx)
	if err != nil {
		return err
	}
	overrides, hasRoot, err := s.loadOwnerOverrides(ctx)
	if err != nil {
		return err
	}
	syms, symErr := s.loadSymlinkPaths(ctx)
	s.pinsMu.Lock()
	s.cachedPins = pins
	s.ownerOverrides = overrides
	s.hasRootOwnerCached = hasRoot
	s.pinsLoaded = true
	if symErr == nil {
		s.symlinkPaths = syms
		s.symlinksLoaded = true
	} else {
		s.symlinksLoaded = false
	}
	s.pinsMu.Unlock()
	if !s.tombstonesLoaded.Load() {
		s.refreshTombstoneMirror()
	}
	if !s.remoteTrashLoaded.Load() {
		s.refreshRemoteTrashCount()
	}
	return nil
}

func (s *SQLiteStore) hasRootOwnerLoaded() bool {
	s.pinsMu.RLock()
	v := s.hasRootOwnerCached
	s.pinsMu.RUnlock()
	return v
}

func (s *SQLiteStore) hasAnyOwnerOverridesLoaded() bool {
	s.pinsMu.RLock()
	v := len(s.ownerOverrides) > 0
	s.pinsMu.RUnlock()
	return v
}

func (s *SQLiteStore) refreshOwnerOverrides(ctx context.Context) (bool, error) {
	overrides, hasRoot, err := s.loadOwnerOverrides(ctx)
	if err != nil {
		return false, err
	}
	s.pinsMu.Lock()
	s.ownerOverrides = overrides
	s.hasRootOwnerCached = hasRoot
	s.pinsMu.Unlock()
	return hasRoot, nil
}

func (s *SQLiteStore) snapshotPinsAndOwners(ctx context.Context) ([]PinRule, map[string]ownerOverride, bool, error) {
	s.pinsMu.RLock()
	loaded := s.pinsLoaded
	pins := s.cachedPins
	overrides := s.ownerOverrides
	hasRoot := s.hasRootOwnerCached
	s.pinsMu.RUnlock()
	if loaded {
		return pins, overrides, hasRoot, nil
	}
	if err := s.reloadPinsAndRootOwner(ctx); err != nil {
		return nil, nil, false, err
	}
	s.pinsMu.RLock()
	pins = s.cachedPins
	overrides = s.ownerOverrides
	hasRoot = s.hasRootOwnerCached
	s.pinsMu.RUnlock()
	return pins, overrides, hasRoot, nil
}

type pinMatcher struct {
	allRecursive bool
	exact        map[string]struct{}
	recursive    map[string]struct{}
}

func newPinMatcher(pins []PinRule) pinMatcher {
	var pm pinMatcher
	for _, p := range pins {
		pKey := NormalizePath(p.Path)
		if p.Recursive {
			if pKey == "" {
				pm.allRecursive = true
				return pm
			}
			if pm.recursive == nil {
				pm.recursive = make(map[string]struct{})
			}
			pm.recursive[pKey] = struct{}{}
		} else if pKey != "" {
			if pm.exact == nil {
				pm.exact = make(map[string]struct{})
			}
			pm.exact[pKey] = struct{}{}
		}
	}
	return pm
}

func (pm pinMatcher) match(pathLower string) bool {
	if pathLower == "" {
		return false
	}
	if pm.allRecursive {
		return true
	}
	if _, ok := pm.exact[pathLower]; ok {
		return true
	}
	if len(pm.recursive) == 0 {
		return false
	}
	if _, ok := pm.recursive[pathLower]; ok {
		return true
	}
	cur := pathLower
	for {
		idx := strings.LastIndexByte(cur, '/')
		if idx < 0 {
			break
		}
		cur = cur[:idx]
		if _, ok := pm.recursive[cur]; ok {
			return true
		}
	}
	return false
}

func isPathRootOwnedInRAM(pathLower, permOwner string, overrides map[string]ownerOverride) bool {
	if permOwner != "" {
		return isRootOwnerStr(permOwner)
	}
	if len(overrides) == 0 {
		return false
	}
	cur := pathLower
	for {
		idx := strings.LastIndexByte(cur, '/')
		if idx < 0 {
			break
		}
		cur = cur[:idx]
		if ov, ok := overrides[cur]; ok && ov.isDir {
			return isRootOwnerStr(ov.owner)
		}
	}
	if ov, ok := overrides[""]; ok && ov.isDir {
		return isRootOwnerStr(ov.owner)
	}
	return false
}

func isEntryRootOwnedInRAM(e *Entry, overrides map[string]ownerOverride) bool {
	if e == nil {
		return false
	}
	return isPathRootOwnedInRAM(e.Path, e.PermOwner, overrides)
}

func isPathPinned(pins []PinRule, pKey string) bool {
	if len(pins) == 0 || pKey == "" {
		return false
	}
	for _, p := range pins {
		pp := NormalizePath(p.Path)
		if pp == pKey {
			return true
		}
		if p.Recursive {
			if pp == "" || strings.HasPrefix(pKey, pp+"/") {
				return true
			}
		}
	}
	return false
}

type itemStatsRow struct {
	hasEntry  bool
	itemID    string
	path      string
	isDir     bool
	syncState SyncState
	entryQXH  string
	permOwner string

	hasBlob    bool
	blobItemID string
	diskSize   int64
	blobQXH    string
	blobSt     BlobState
}

// itemStatsRowContribution computes the exact CacheStats and pending-pin contribution
// of a single (entry, blob) row using the immutable RAM ownerOverrides snapshot.
func itemStatsRowContribution(row itemStatsRow, pins []PinRule, overrides map[string]ownerOverride) (cs CacheStats, pending int) {
	var pinned bool
	if row.hasEntry && !row.isDir && row.path != "" {
		pinned = isPathPinned(pins, row.path)
	}
	if row.hasBlob && (row.blobSt == BlobHydrated || row.blobSt == BlobStale) {
		sz := row.diskSize
		cs.TotalBytes = sz
		cs.BlobCount = 1
		isDirty := row.hasEntry && NormalizeSyncState(row.syncState) != SyncClean
		isLocalOrPending := strings.HasPrefix(row.blobItemID, "local:") || strings.HasPrefix(row.blobItemID, "pending:")
		isRoot := row.hasEntry && isPathRootOwnedInRAM(row.path, row.permOwner, overrides)
		if pinned {
			cs.PinnedBytes = sz
		}
		if isDirty {
			cs.DirtyBytes = sz
		}
		if !pinned && (isLocalOrPending || isDirty || isRoot) {
			cs.UnpinnedProtectedBytes = sz
		}
	}
	if row.hasEntry && !row.isDir && row.path != "" && row.syncState == SyncClean &&
		!strings.HasPrefix(row.itemID, "local:") && !strings.HasPrefix(row.itemID, "pending:") &&
		pinned {
		if !row.hasBlob || row.blobSt != BlobHydrated ||
			(row.entryQXH != "" && row.blobQXH != "" && !strings.EqualFold(row.blobQXH, row.entryQXH)) {
			pending = 1
		}
	}
	return cs, pending
}

func scanItemStatsRow(scanner interface{ Scan(...any) error }) (itemStatsRow, error) {
	var (
		eID, ePath, eSync, eQXH, eOwner sql.NullString
		eIsDir                          sql.NullInt64
		bID, bQXH, bState               sql.NullString
		bDiskSize                       sql.NullInt64
	)
	if err := scanner.Scan(
		&eID, &ePath, &eIsDir, &eSync, &eQXH, &eOwner,
		&bID, &bDiskSize, &bQXH, &bState,
	); err != nil {
		return itemStatsRow{}, err
	}
	return itemStatsRow{
		hasEntry:   eID.Valid,
		itemID:     eID.String,
		path:       ePath.String,
		isDir:      eIsDir.Int64 != 0,
		syncState:  NormalizeSyncState(SyncState(eSync.String)),
		entryQXH:   eQXH.String,
		permOwner:  eOwner.String,
		hasBlob:    bID.Valid,
		blobItemID: bID.String,
		diskSize:   bDiskSize.Int64,
		blobQXH:    bQXH.String,
		blobSt:     BlobState(bState.String),
	}, nil
}

func readItemStatsRowTx(ctx context.Context, txStmt *sql.Stmt, itemID string) (itemStatsRow, error) {
	return scanItemStatsRow(txStmt.QueryRowContext(ctx, itemID))
}

const statsReconcileBatchSize = 256

func readItemStatsRowsBatch(
	ctx context.Context,
	q sqlQuerier,
	singleStmt *sql.Stmt,
	ids []string,
	fn func(id string, row itemStatsRow),
) error {
	if len(ids) == 0 {
		return nil
	}
	if len(ids) == 1 {
		var (
			row itemStatsRow
			err error
		)
		if singleStmt != nil {
			row, err = readItemStatsRowTx(ctx, singleStmt, ids[0])
		} else {
			row, err = scanItemStatsRow(q.QueryRowContext(ctx, itemStatsStateSQL, ids[0]))
		}
		if err != nil {
			return err
		}
		fn(ids[0], row)
		return nil
	}

	var b strings.Builder
	args := make([]any, 0, min(len(ids), statsReconcileBatchSize))
	for start := 0; start < len(ids); start += statsReconcileBatchSize {
		end := min(start+statsReconcileBatchSize, len(ids))
		chunk := ids[start:end]
		b.Reset()
		b.WriteString(`WITH q(id) AS (VALUES `)
		args = args[:0]
		for i, id := range chunk {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(`(?)`)
			args = append(args, id)
		}
		b.WriteString(`)
SELECT q.id, e.item_id, e.path, e.is_dir, e.sync_state, e.quick_xor_hash, e.perm_owner,
       b.item_id, b.disk_size, b.quick_xor_hash, b.state
FROM q
LEFT JOIN entries e ON e.item_id = q.id
LEFT JOIN blobs b ON b.item_id = q.id`)

		rows, err := q.QueryContext(ctx, b.String(), args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var (
				qID                             string
				eID, ePath, eSync, eQXH, eOwner sql.NullString
				eIsDir                          sql.NullInt64
				bID, bQXH, bState               sql.NullString
				bDiskSize                       sql.NullInt64
			)
			if err := rows.Scan(
				&qID,
				&eID, &ePath, &eIsDir, &eSync, &eQXH, &eOwner,
				&bID, &bDiskSize, &bQXH, &bState,
			); err != nil {
				_ = rows.Close()
				return err
			}
			fn(qID, itemStatsRow{
				hasEntry:   eID.Valid,
				itemID:     eID.String,
				path:       ePath.String,
				isDir:      eIsDir.Int64 != 0,
				syncState:  NormalizeSyncState(SyncState(eSync.String)),
				entryQXH:   eQXH.String,
				permOwner:  eOwner.String,
				hasBlob:    bID.Valid,
				blobItemID: bID.String,
				diskSize:   bDiskSize.Int64,
				blobQXH:    bQXH.String,
				blobSt:     BlobState(bState.String),
			})
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()
	}
	return nil
}

const maxDeferredDirtyStatsIDs = 4096

type itemStatsContrib struct {
	cs      CacheStats
	pending int
}

type idStatsBaseline struct {
	id      string
	contrib itemStatsContrib
}

type incrementalStatsSnap struct {
	ids      []string
	paths    []string
	added    []idStatsBaseline
	fullGen  uint64
	cold     bool
	released bool
}

func (snap *incrementalStatsSnap) addPath(p string) {
	if p == "" {
		return
	}
	snap.paths = append(snap.paths, p)
}

func addStats(dst *CacheStats, delta CacheStats) {
	dst.TotalBytes += delta.TotalBytes
	dst.PinnedBytes += delta.PinnedBytes
	dst.DirtyBytes += delta.DirtyBytes
	dst.UnpinnedProtectedBytes += delta.UnpinnedProtectedBytes
	dst.BlobCount += delta.BlobCount
}

func (s *SQLiteStore) decrementInFlightStatsIDsLocked(ids []string) {
	for _, id := range ids {
		if n := s.inFlightStatsIDs[id] - 1; n <= 0 {
			delete(s.inFlightStatsIDs, id)
		} else {
			s.inFlightStatsIDs[id] = n
		}
	}
	s.inFlightStatsCount--
	if s.inFlightStatsCount <= 0 {
		s.inFlightStatsCount = 0
		if s.inFlightStatsZeroCh != nil {
			close(s.inFlightStatsZeroCh)
			s.inFlightStatsZeroCh = nil
		}
	}
}

// waitInFlightStatsDrained waits until all post-commit incremental stats updates have
// finished. Precondition: caller holds s.writeDB.Conn(ctx) so no new writer can start
// a transaction and increment inFlightStatsCount.
func (s *SQLiteStore) waitInFlightStatsDrained(ctx context.Context) error {
	for {
		s.statsCacheMu.Lock()
		if s.inFlightStatsCount == 0 {
			s.statsCacheMu.Unlock()
			return nil
		}
		if s.inFlightStatsZeroCh == nil {
			s.inFlightStatsZeroCh = make(chan struct{})
		}
		ch := s.inFlightStatsZeroCh
		s.statsCacheMu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *SQLiteStore) beginIncrementalStatsTx(ctx context.Context, tx *sql.Tx, itemIDs ...string) *incrementalStatsSnap {
	var (
		smallBuf [4]string
		allIDs   []string
		need     []string
	)
	s.statsCacheMu.Lock()
	if !s.cacheStatsValid && !s.pendingPinValid {
		// Track cold-cache writers as in-flight so a concurrent full scan cannot
		// populate the cache right before commitIncrementalStats invalidates it.
		s.inFlightStatsCount++
		s.statsCacheMu.Unlock()
		return &incrementalStatsSnap{cold: true}
	}
	fullGen := s.statsFullGen
	if len(itemIDs) <= len(smallBuf) {
		nSmall := 0
		for _, id := range itemIDs {
			if id == "" {
				continue
			}
			dup := false
			for j := range nSmall {
				if smallBuf[j] == id {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			smallBuf[nSmall] = id
			nSmall++
			if _, exists := s.dirtyStatsBaseline[id]; !exists {
				need = append(need, id)
			}
		}
		if nSmall > 0 {
			allIDs = make([]string, nSmall)
			copy(allIDs, smallBuf[:nSmall])
		}
	} else {
		seen := make(map[string]struct{}, len(itemIDs))
		allIDs = make([]string, 0, len(itemIDs))
		for _, id := range itemIDs {
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			allIDs = append(allIDs, id)
			if _, exists := s.dirtyStatsBaseline[id]; !exists {
				need = append(need, id)
			}
		}
	}
	if len(allIDs) == 0 {
		s.statsCacheMu.Unlock()
		return &incrementalStatsSnap{released: true}
	}
	if len(s.dirtyStatsBaseline)+len(need) > maxDeferredDirtyStatsIDs {
		s.statsCacheMu.Unlock()
		return nil
	}
	if s.inFlightStatsIDs == nil {
		s.inFlightStatsIDs = make(map[string]int, len(allIDs))
	}
	for _, id := range allIDs {
		s.inFlightStatsIDs[id]++
	}
	s.inFlightStatsCount++
	s.statsCacheMu.Unlock()

	if len(need) == 0 {
		return &incrementalStatsSnap{ids: allIDs, fullGen: fullGen}
	}

	s.pinsMu.RLock()
	loaded := s.pinsLoaded
	overrides := s.ownerOverrides
	pins := s.cachedPins
	s.pinsMu.RUnlock()
	if !loaded {
		s.statsCacheMu.Lock()
		s.decrementInFlightStatsIDsLocked(allIDs)
		s.statsCacheMu.Unlock()
		return nil
	}

	snap := &incrementalStatsSnap{
		ids:     allIDs,
		added:   make([]idStatsBaseline, 0, len(need)),
		fullGen: fullGen,
	}
	txStmt := tx.StmtContext(ctx, s.stmtWriteItemStatsState)
	defer txStmt.Close()
	for _, id := range need {
		row, err := readItemStatsRowTx(ctx, txStmt, id)
		if err != nil {
			s.statsCacheMu.Lock()
			s.decrementInFlightStatsIDsLocked(allIDs)
			s.statsCacheMu.Unlock()
			return nil
		}
		if row.hasEntry && row.path != "" {
			snap.addPath(row.path)
		}
		cs, pend := itemStatsRowContribution(row, pins, overrides)
		snap.added = append(snap.added, idStatsBaseline{
			id:      id,
			contrib: itemStatsContrib{cs: cs, pending: pend},
		})
	}
	return snap
}

func (s *SQLiteStore) releaseIncrementalStatsTx(snap *incrementalStatsSnap) {
	if snap == nil || snap.released {
		return
	}
	s.statsCacheMu.Lock()
	if !snap.released {
		snap.released = true
		s.decrementInFlightStatsIDsLocked(snap.ids)
	}
	s.statsCacheMu.Unlock()
}

// commitIncrementalStats records newly dirtied item baselines strictly AFTER commit
// so subsequent GetCacheStats / CountPendingPinnedFiles calls fold net deltas once,
// or invalidates both caches when snap is nil.
func (s *SQLiteStore) commitIncrementalStats(snap *incrementalStatsSnap) {
	if snap == nil {
		s.invalidateStatsCache()
		return
	}
	s.statsCacheMu.Lock()
	if !snap.released {
		snap.released = true
		s.decrementInFlightStatsIDsLocked(snap.ids)
	}
	newGen := s.statsGen.Add(1)
	if snap.cold {
		if s.cacheStatsValid || s.pendingPinValid {
			s.cacheStatsValid = false
			s.pendingPinValid = false
			clear(s.dirtyStatsBaseline)
			s.dirtyStatsEpoch++
			s.dirtyStatsCleanGen = 0
			s.statsFullGen++
		}
		s.statsCacheMu.Unlock()
		return
	}
	if s.cacheStatsValid || s.pendingPinValid {
		if snap.fullGen != s.statsFullGen {
			// A full scan or invalidation ran while this transaction was in flight;
			// discard potentially stale pre-invalidation baselines and force a clean recompute.
			s.cacheStatsValid = false
			s.pendingPinValid = false
			clear(s.dirtyStatsBaseline)
			s.dirtyStatsEpoch++
			s.dirtyStatsCleanGen = 0
			s.statsFullGen++
			s.statsCacheMu.Unlock()
			return
		}
		if len(snap.added) > 0 {
			if s.dirtyStatsBaseline == nil {
				s.dirtyStatsBaseline = make(map[string]itemStatsContrib, len(snap.added))
			}
			for _, ab := range snap.added {
				if _, exists := s.dirtyStatsBaseline[ab.id]; !exists {
					s.dirtyStatsBaseline[ab.id] = ab.contrib
				}
			}
		}
		if len(s.dirtyStatsBaseline) > maxDeferredDirtyStatsIDs {
			s.cacheStatsValid = false
			s.pendingPinValid = false
			clear(s.dirtyStatsBaseline)
			s.dirtyStatsEpoch++
			s.dirtyStatsCleanGen = 0
		} else if len(s.dirtyStatsBaseline) == 0 {
			if s.cacheStatsValid {
				s.cacheStatsGen = newGen
			}
			if s.pendingPinValid {
				s.pendingPinGen = newGen
			}
		}
	}
	s.statsCacheMu.Unlock()
}

func (s *SQLiteStore) reconcileDirtyStatsPass(
	ctx context.Context,
	q sqlQuerier,
	singleStmt *sql.Stmt,
) (cs CacheStats, csOK bool, pp int, ppOK bool, raced bool, err error) {
	s.statsCacheMu.Lock()
	if (!s.cacheStatsValid && !s.pendingPinValid) || len(s.dirtyStatsBaseline) == 0 {
		cVal, cOk := s.cacheStatsVal, s.cacheStatsValid
		pVal, pOk := s.pendingPinCount, s.pendingPinValid
		s.statsCacheMu.Unlock()
		return cVal, cOk, pVal, pOk, false, nil
	}
	dirty := maps.Clone(s.dirtyStatsBaseline)
	gen := s.statsGen.Load()
	epoch := s.dirtyStatsEpoch
	s.statsCacheMu.Unlock()

	s.pinsMu.RLock()
	loaded := s.pinsLoaded
	overrides := s.ownerOverrides
	pins := s.cachedPins
	s.pinsMu.RUnlock()
	if !loaded {
		return CacheStats{}, false, 0, false, false, nil
	}

	ids := make([]string, 0, len(dirty))
	for id := range dirty {
		ids = append(ids, id)
	}
	afterMap := make(map[string]itemStatsContrib, len(dirty))
	var deltaCS CacheStats
	deltaPend := 0
	if qErr := readItemStatsRowsBatch(ctx, q, singleStmt, ids, func(id string, row itemStatsRow) {
		before, ok := dirty[id]
		if !ok {
			return
		}
		afterCS, afterPend := itemStatsRowContribution(row, pins, overrides)
		afterMap[id] = itemStatsContrib{cs: afterCS, pending: afterPend}
		deltaCS.TotalBytes += afterCS.TotalBytes - before.cs.TotalBytes
		deltaCS.PinnedBytes += afterCS.PinnedBytes - before.cs.PinnedBytes
		deltaCS.DirtyBytes += afterCS.DirtyBytes - before.cs.DirtyBytes
		deltaCS.UnpinnedProtectedBytes += afterCS.UnpinnedProtectedBytes - before.cs.UnpinnedProtectedBytes
		deltaCS.BlobCount += afterCS.BlobCount - before.cs.BlobCount
		deltaPend += afterPend - before.pending
	}); qErr != nil {
		return CacheStats{}, false, 0, false, false, qErr
	}

	s.statsCacheMu.Lock()
	defer s.statsCacheMu.Unlock()
	if s.dirtyStatsEpoch != epoch {
		if s.statsGen.Load() == gen {
			return s.cacheStatsVal, s.cacheStatsValid, s.pendingPinCount, s.pendingPinValid, false, nil
		}
		return CacheStats{}, false, 0, false, true, nil
	}
	if s.statsGen.Load() != gen {
		return CacheStats{}, false, 0, false, true, nil
	}
	if s.cacheStatsValid {
		s.cacheStatsVal.TotalBytes = max(0, s.cacheStatsVal.TotalBytes+deltaCS.TotalBytes)
		s.cacheStatsVal.PinnedBytes = max(0, s.cacheStatsVal.PinnedBytes+deltaCS.PinnedBytes)
		s.cacheStatsVal.DirtyBytes = max(0, s.cacheStatsVal.DirtyBytes+deltaCS.DirtyBytes)
		s.cacheStatsVal.UnpinnedProtectedBytes = max(0, s.cacheStatsVal.UnpinnedProtectedBytes+deltaCS.UnpinnedProtectedBytes)
		s.cacheStatsVal.BlobCount = max(0, s.cacheStatsVal.BlobCount+deltaCS.BlobCount)
		s.cacheStatsVal.UnpinnedBytes = max(0, s.cacheStatsVal.TotalBytes-s.cacheStatsVal.PinnedBytes)
	}
	if s.pendingPinValid {
		s.pendingPinCount = max(0, s.pendingPinCount+deltaPend)
	}
	s.dirtyStatsEpoch++
	for id, after := range afterMap {
		if s.inFlightStatsIDs[id] > 0 {
			s.dirtyStatsBaseline[id] = after
		} else {
			delete(s.dirtyStatsBaseline, id)
		}
	}
	s.dirtyStatsCleanGen = gen
	if s.cacheStatsValid {
		s.cacheStatsGen = gen
	}
	if s.pendingPinValid {
		s.pendingPinGen = gen
	}
	return s.cacheStatsVal, s.cacheStatsValid, s.pendingPinCount, s.pendingPinValid, false, nil
}

// reconcileDirtyStatsOnConn reconciles all deferred dirty baselines on an already-acquired
// writeDB connection after draining in-flight post-commit incremental stats updates.
func (s *SQLiteStore) reconcileDirtyStatsOnConn(ctx context.Context, conn *sql.Conn) (cs CacheStats, csOK bool, pp int, ppOK bool, err error) {
	if err = s.waitInFlightStatsDrained(ctx); err != nil {
		return CacheStats{}, false, 0, false, err
	}
	var raced bool
	for range 4 {
		cs, csOK, pp, ppOK, raced, err = s.reconcileDirtyStatsPass(ctx, conn, nil)
		if err != nil || !raced {
			break
		}
		if err = s.waitInFlightStatsDrained(ctx); err != nil {
			return CacheStats{}, false, 0, false, err
		}
	}
	return cs, csOK, pp, ppOK, err
}

func (s *SQLiteStore) reconcileDirtyStats(ctx context.Context) (cs CacheStats, csOK bool, pp int, ppOK bool, err error) {
	var raced bool
	cs, csOK, pp, ppOK, raced, err = s.reconcileDirtyStatsPass(ctx, s.readDB, s.stmtReadItemStatsState)
	if err != nil || !raced {
		return cs, csOK, pp, ppOK, err
	}

	conn, cErr := s.writeDB.Conn(ctx)
	if cErr != nil {
		return CacheStats{}, false, 0, false, cErr
	}
	defer conn.Close()
	return s.reconcileDirtyStatsOnConn(ctx, conn)
}

func (s *SQLiteStore) invalidateStatsCache() {
	s.statsCacheMu.Lock()
	s.statsGen.Add(1)
	s.statsFullGen++
	s.cacheStatsValid = false
	s.pendingPinValid = false
	clear(s.dirtyStatsBaseline)
	s.dirtyStatsEpoch++
	s.dirtyStatsCleanGen = 0
	s.statsCacheMu.Unlock()
}
