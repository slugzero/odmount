package pinfs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/user"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rclone/rclone/fs"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
)

const (
	// PermMetaFileName is the hidden per-folder POSIX permission/ownership metadata
	// file stored on OneDrive only in directories where attributes deviate from
	// inherited defaults.
	PermMetaFileName = ".odmnt.perm"

	// PermFileVersion is the current JSON schema version of .odmnt.perm.
	PermFileVersion = 1

	// DefaultBaseDirMode is the root baseline mode for directories (rwxr-xr-x).
	DefaultBaseDirMode uint32 = 0o755

	// DefaultBaseFileMode is the root baseline mode for regular files (rw-r--r--).
	DefaultBaseFileMode uint32 = DefaultBaseDirMode & 0o666

	// permTombstoneRetention keeps LWW "inherit: true" revert tombstones inside
	// otherwise non-empty .odmnt.perm files long enough to converge offline devices.
	permTombstoneRetention = 30 * 24 * time.Hour
)

// IsPermMetaName reports whether a base filename is the hidden permission metadata file.
func IsPermMetaName(name string) bool {
	return strings.EqualFold(name, PermMetaFileName)
}

// IsPermMetaPath reports whether relPath points to a .odmnt.perm metadata file.
func IsPermMetaPath(relPath string) bool {
	_, name := metadb.SplitParentAndName(relPath)
	return IsPermMetaName(name)
}

// PermMetaPathForDir returns the canonical path of <dirPath>/.odmnt.perm.
func PermMetaPathForDir(dirPath string) string {
	canonical := metadb.NormalizePath(dirPath)
	if canonical == "" {
		return PermMetaFileName
	}
	return canonical + "/" + PermMetaFileName
}

// IsRootOwnerName reports whether owner represents the POSIX superuser ("root" or UID 0).
func IsRootOwnerName(owner string) bool {
	o := strings.ToLower(strings.TrimSpace(owner))
	return o == "root" || o == "0"
}

// PermRule describes an explicit POSIX mode/owner/group override (or LWW revert tombstone)
// for either the containing directory ("self") or a direct non-directory child ("entries").
type PermRule struct {
	Mode      string `json:"mode,omitempty"`    // 4-digit octal mode masked to 0777 (e.g. "0755", "0600")
	Owner     string `json:"owner,omitempty"`   // Username (or numeric UID) when deviating from inherited owner
	Group     string `json:"group,omitempty"`   // Group name (or numeric GID) when deviating from inherited group
	Type      string `json:"type,omitempty"`    // Special file type ("fifo" only; sockets stay local-only)
	Inherit   bool   `json:"inherit,omitempty"` // True when explicitly reverted to inherited defaults
	UpdatedAt int64  `json:"updated_at"`        // Unix timestamp in nanoseconds for LWW conflict-free merge
}

// IsAllInherited reports whether r carries no active mode, owner, group, or type override.
func (r PermRule) IsAllInherited() bool {
	return r.Inherit || (strings.TrimSpace(r.Mode) == "" && strings.TrimSpace(r.Owner) == "" && strings.TrimSpace(r.Group) == "" && strings.TrimSpace(r.Type) == "")
}

// ParseModeOctal parses a PermRule.Mode octal string (e.g. "0755" or "755"), masking to 0777.
func ParseModeOctal(raw string) (uint32, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 8, 32)
	if err != nil {
		return 0, false
	}
	return uint32(v) & 0o777, true
}

// FormatModeOctal formats a 9-bit POSIX mode as a 4-digit octal string (e.g. "0755").
func FormatModeOctal(mode uint32) string {
	return fmt.Sprintf("%04o", mode&0o777)
}

// PermFile is the JSON document persisted in <dir>/.odmnt.perm.
type PermFile struct {
	Version int                 `json:"version"`
	Self    *PermRule           `json:"self,omitempty"`
	Entries map[string]PermRule `json:"entries,omitempty"`
}

// HasActiveRules reports whether pf contains at least one non-inherited override.
func (pf PermFile) HasActiveRules() bool {
	if pf.Self != nil && !pf.Self.IsAllInherited() {
		return true
	}
	for _, r := range pf.Entries {
		if !r.IsAllInherited() {
			return true
		}
	}
	return false
}

// MarshalPermFile serializes pf deterministically (Go encoding/json sorts map keys).
func MarshalPermFile(pf PermFile) ([]byte, error) {
	pf.Version = PermFileVersion
	if len(pf.Entries) == 0 {
		pf.Entries = nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(pf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// UnmarshalPermFile parses a .odmnt.perm JSON payload.
func UnmarshalPermFile(data []byte) (PermFile, error) {
	var pf PermFile
	if len(bytes.TrimSpace(data)) == 0 {
		pf.Version = PermFileVersion
		return pf, nil
	}
	if err := json.Unmarshal(data, &pf); err != nil {
		return PermFile{}, fmt.Errorf("pinfs: decode %s: %w", PermMetaFileName, err)
	}
	if pf.Version == 0 {
		pf.Version = PermFileVersion
	}
	// Sanitize any mode strings to 0777 (never accept suid/sgid/sticky from remote JSON).
	if pf.Self != nil {
		pf.Self = sanitizePermRulePtr(pf.Self)
	}
	if len(pf.Entries) > 0 {
		clean := make(map[string]PermRule, len(pf.Entries))
		for k, v := range pf.Entries {
			name := strings.TrimSpace(k)
			if name == "" || strings.Contains(name, "/") || IsPermMetaName(name) {
				continue
			}
			clean[name] = sanitizePermRule(v)
		}
		pf.Entries = clean
	}
	return pf, nil
}

func sanitizePermRule(r PermRule) PermRule {
	r.Owner = strings.TrimSpace(r.Owner)
	r.Group = strings.TrimSpace(r.Group)
	if strings.EqualFold(strings.TrimSpace(r.Type), "fifo") {
		r.Type = "fifo"
	} else {
		r.Type = ""
	}
	if m, ok := ParseModeOctal(r.Mode); ok {
		r.Mode = FormatModeOctal(m)
	} else {
		r.Mode = ""
	}
	if r.Inherit {
		r.Mode = ""
		r.Owner = ""
		r.Group = ""
		r.Type = ""
	} else if r.Mode == "" && r.Owner == "" && r.Group == "" && r.Type == "" {
		r.Inherit = true
	}
	return r
}

func sanitizePermRulePtr(r *PermRule) *PermRule {
	if r == nil {
		return nil
	}
	s := sanitizePermRule(*r)
	return &s
}

// MergePermRulesLWW resolves two concurrent PermRule updates using strict Last-Write-Wins
// on UpdatedAt (even on the exact same file or directory).
// Returns (winner, localWon, remoteWon).
func MergePermRulesLWW(local, remote *PermRule) (*PermRule, bool, bool) {
	if local == nil && remote == nil {
		return nil, false, false
	}
	if local == nil {
		cp := sanitizePermRule(*remote)
		return &cp, false, true
	}
	if remote == nil {
		cp := sanitizePermRule(*local)
		return &cp, true, false
	}
	l := sanitizePermRule(*local)
	r := sanitizePermRule(*remote)

	if r.UpdatedAt > l.UpdatedAt {
		return &r, false, !permRulesEqual(l, r)
	}
	if l.UpdatedAt > r.UpdatedAt {
		return &l, !permRulesEqual(l, r), false
	}
	// Identical nanosecond timestamps: if contents match, neither side needs re-upload.
	if permRulesEqual(l, r) {
		return &r, false, false
	}
	// Deterministic tie-breaker so both devices converge to the exact same rule without ping-pong.
	if canonicalRuleKey(r) >= canonicalRuleKey(l) {
		return &r, false, true
	}
	return &l, true, false
}

func permRulesEqual(a, b PermRule) bool {
	return a.Mode == b.Mode && a.Owner == b.Owner && a.Group == b.Group && a.Inherit == b.Inherit
}

func canonicalRuleKey(r PermRule) string {
	return fmt.Sprintf("%t|%s|%s|%s", r.Inherit, r.Mode, r.Owner, r.Group)
}

// MergePermFilesLWW performs an entry-by-entry conflict-free LWW merge of local and
// remote .odmnt.perm documents. localWonAny reports whether local held at least one
// newer rule that must be written back to OneDrive; remoteWonAny reports whether remote
// held at least one newer rule that must be applied locally.
func MergePermFilesLWW(local, remote PermFile) (merged PermFile, localWonAny bool, remoteWonAny bool) {
	merged.Version = PermFileVersion

	winSelf, lSelf, rSelf := MergePermRulesLWW(local.Self, remote.Self)
	if winSelf != nil {
		merged.Self = winSelf
	}
	localWonAny = localWonAny || lSelf
	remoteWonAny = remoteWonAny || rSelf

	names := make(map[string]struct{}, len(local.Entries)+len(remote.Entries))
	localByLower := make(map[string]string, len(local.Entries))
	for k := range local.Entries {
		low := strings.ToLower(k)
		localByLower[low] = k
		names[low] = struct{}{}
	}
	remoteByLower := make(map[string]string, len(remote.Entries))
	for k := range remote.Entries {
		low := strings.ToLower(k)
		remoteByLower[low] = k
		names[low] = struct{}{}
	}

	if len(names) > 0 {
		merged.Entries = make(map[string]PermRule, len(names))
		for low := range names {
			var lPtr, rPtr *PermRule
			chosenName := ""
			if lk, ok := localByLower[low]; ok {
				lr := local.Entries[lk]
				lPtr = &lr
				chosenName = lk
			}
			if rk, ok := remoteByLower[low]; ok {
				rr := remote.Entries[rk]
				rPtr = &rr
				if chosenName == "" || (lPtr != nil && rr.UpdatedAt >= lPtr.UpdatedAt) {
					chosenName = rk
				}
			}
			win, lw, rw := MergePermRulesLWW(lPtr, rPtr)
			if win != nil {
				merged.Entries[chosenName] = *win
			}
			localWonAny = localWonAny || lw
			remoteWonAny = remoteWonAny || rw
		}
	}
	return merged, localWonAny, remoteWonAny
}

// -----------------------------------------------------------------------------
// Pure-Go Identity Cache (UID/GID <-> Name with CGO_ENABLED=0 fallback)
// -----------------------------------------------------------------------------

type identityCache struct {
	mu        sync.RWMutex
	uidToName map[uint32]string
	nameToUID map[string]uint32
	gidToName map[uint32]string
	nameToGID map[string]uint32
}

func newIdentityCache() *identityCache {
	return &identityCache{
		uidToName: map[uint32]string{0: "root"},
		nameToUID: map[string]uint32{"root": 0, "0": 0},
		gidToName: map[uint32]string{0: "root"},
		nameToGID: map[string]uint32{"root": 0, "0": 0},
	}
}

func (c *identityCache) lookupUserName(uid uint32) string {
	c.mu.RLock()
	if name, ok := c.uidToName[uid]; ok {
		c.mu.RUnlock()
		return name
	}
	c.mu.RUnlock()

	numStr := strconv.FormatUint(uint64(uid), 10)
	resolved := numStr
	if u, err := user.LookupId(numStr); err == nil && u != nil && strings.TrimSpace(u.Username) != "" {
		resolved = strings.TrimSpace(u.Username)
	}

	c.mu.Lock()
	c.uidToName[uid] = resolved
	c.nameToUID[resolved] = uid
	c.nameToUID[numStr] = uid
	c.mu.Unlock()
	return resolved
}

func (c *identityCache) lookupUID(name string, fallback uint32) uint32 {
	name = strings.TrimSpace(name)
	if name == "" {
		return fallback
	}
	if IsRootOwnerName(name) {
		return 0
	}

	c.mu.RLock()
	if uid, ok := c.nameToUID[name]; ok {
		c.mu.RUnlock()
		return uid
	}
	c.mu.RUnlock()

	if parsed, err := strconv.ParseUint(name, 10, 32); err == nil {
		uid := uint32(parsed)
		c.mu.Lock()
		c.nameToUID[name] = uid
		c.mu.Unlock()
		return uid
	}
	if u, err := user.Lookup(name); err == nil && u != nil {
		if parsed, pErr := strconv.ParseUint(u.Uid, 10, 32); pErr == nil {
			uid := uint32(parsed)
			c.mu.Lock()
			c.nameToUID[name] = uid
			c.uidToName[uid] = name
			c.mu.Unlock()
			return uid
		}
	}
	return fallback
}

func (c *identityCache) lookupGroupName(gid uint32) string {
	c.mu.RLock()
	if name, ok := c.gidToName[gid]; ok {
		c.mu.RUnlock()
		return name
	}
	c.mu.RUnlock()

	numStr := strconv.FormatUint(uint64(gid), 10)
	resolved := numStr
	if g, err := user.LookupGroupId(numStr); err == nil && g != nil && strings.TrimSpace(g.Name) != "" {
		resolved = strings.TrimSpace(g.Name)
	}

	c.mu.Lock()
	c.gidToName[gid] = resolved
	c.nameToGID[resolved] = gid
	c.nameToGID[numStr] = gid
	c.mu.Unlock()
	return resolved
}

func (c *identityCache) lookupGID(name string, fallback uint32) uint32 {
	name = strings.TrimSpace(name)
	if name == "" {
		return fallback
	}
	if IsRootOwnerName(name) {
		return 0
	}

	c.mu.RLock()
	if gid, ok := c.nameToGID[name]; ok {
		c.mu.RUnlock()
		return gid
	}
	c.mu.RUnlock()

	if parsed, err := strconv.ParseUint(name, 10, 32); err == nil {
		gid := uint32(parsed)
		c.mu.Lock()
		c.nameToGID[name] = gid
		c.mu.Unlock()
		return gid
	}
	if g, err := user.LookupGroup(name); err == nil && g != nil {
		if parsed, pErr := strconv.ParseUint(g.Gid, 10, 32); pErr == nil {
			gid := uint32(parsed)
			c.mu.Lock()
			c.nameToGID[name] = gid
			c.gidToName[gid] = name
			c.mu.Unlock()
			return gid
		}
	}
	return fallback
}

// -----------------------------------------------------------------------------
// In-Memory Hierarchical Permission Resolution & Local Mutation Coordinator
// -----------------------------------------------------------------------------

type permOverrideNode struct {
	isDir     bool
	permMode  uint32
	owner     string
	group     string
	updatedNs int64
}

type ownerOverrideNode struct {
	owner     string
	updatedNs int64
}

// EffectivePerm holds the resolved POSIX mode, UID/GID, and logical owner/group names
// for a file or directory after walking inherited ancestor overrides.
type EffectivePerm struct {
	Mode              uint32
	UID               uint32
	GID               uint32
	Owner             string
	Group             string
	InheritedDirMode  uint32
	InheritedFileMode uint32
	InheritedOwner    string
	InheritedGroup    string
	HasExplicitOwner  bool
}

// IsRootOwned reports whether the entry's effective owner is root (UID 0).
func (ep EffectivePerm) IsRootOwned() bool {
	return IsRootOwnerName(ep.Owner)
}

func (p *Fs) initPermissions(ctx context.Context, cfg Config) {
	p.identities = newIdentityCache()

	uid := cfg.DefaultUID
	gid := cfg.DefaultGID
	if !cfg.HasExplicitIDs {
		uid = uint32(os.Getuid())
		gid = uint32(os.Getgid())
	}
	p.defaultUID = uid
	p.defaultGID = gid
	p.hasExplicitIDs = cfg.HasExplicitIDs
	p.allowOther = cfg.AllowOther
	p.syncRootFiles = cfg.SyncRootFiles
	p.processIsRoot = os.Geteuid() == 0
	p.defaultOwnerName = p.identities.lookupUserName(uid)
	p.defaultGroupName = p.identities.lookupGroupName(gid)
	if !cfg.HasExplicitIDs && uid == 0 {
		// When unit tests run inside a root container without explicit daemon UID flags,
		// use a non-root baseline owner name so only explicitly root-marked entries are
		// treated as root-owned unless HasExplicitIDs is set by odmntd.
		p.defaultOwnerName = "mountuser"
		p.defaultGroupName = "mountgroup"
	}

	p.permMap = make(map[string]permOverrideNode)
	p.ownerMap = make(map[string]ownerOverrideNode)
	p.permDirCount = make(map[string]int)
	p.rootOwnerCount.Store(0)
	p.pendingDirPerms = make(map[string]PermFile)
	_ = p.ReloadPermCache(ctx)
}

// DefaultUID returns the configured baseline UID for the FUSE mount.
func (p *Fs) DefaultUID() uint32 { return p.defaultUID }

// DefaultGID returns the configured baseline GID for the FUSE mount.
func (p *Fs) DefaultGID() uint32 { return p.defaultGID }

// AllowOther reports whether multi-user FUSE UID exposure is enabled.
func (p *Fs) AllowOther() bool { return p.allowOther }

// SyncRootFiles reports whether root-owned files/folders are allowed to sync to OneDrive.
func (p *Fs) SyncRootFiles() bool { return p.syncRootFiles }

// LookupUserName resolves a local UID to its username (or numeric string fallback).
func (p *Fs) LookupUserName(uid uint32) string {
	return p.identities.lookupUserName(uid)
}

// LookupGroupName resolves a local GID to its group name (or numeric string fallback).
func (p *Fs) LookupGroupName(gid uint32) string {
	return p.identities.lookupGroupName(gid)
}

// addPermDirAncestors updates descendant-override reference counts for every
// non-root ancestor directory of key. Caller must hold p.permMu.Lock() (or own dirCount).
func addPermDirAncestors(dirCount map[string]int, key string, delta int) {
	if key == "" || delta == 0 {
		return
	}
	for _, anc := range metadb.AncestorPaths(key) {
		if anc == "" {
			continue
		}
		next := dirCount[anc] + delta
		if next <= 0 {
			delete(dirCount, anc)
		} else {
			dirCount[anc] = next
		}
	}
}

// ReloadPermCache refreshes the in-memory permission override map from SQLite's
// partial covering idx_entries_perm_overrides_cov index.
func (p *Fs) ReloadPermCache(ctx context.Context) error {
	rows, err := p.store.ListPermissionOverrides(ctx)
	if err != nil {
		return err
	}
	next := make(map[string]permOverrideNode, len(rows))
	nextOwners := make(map[string]ownerOverrideNode)
	nextDirCount := make(map[string]int)
	var nextRootCount int32
	for _, o := range rows {
		next[o.PathLower] = permOverrideNode{
			isDir:     o.IsDir,
			permMode:  o.PermMode,
			owner:     o.PermOwner,
			group:     o.PermGroup,
			updatedNs: o.PermUpdatedNs,
		}
		addPermDirAncestors(nextDirCount, o.PathLower, 1)
		if o.PermOwner != "" {
			nextOwners[o.PathLower] = ownerOverrideNode{
				owner:     o.PermOwner,
				updatedNs: o.PermUpdatedNs,
			}
			if IsRootOwnerName(o.PermOwner) {
				nextRootCount++
			}
		}
	}
	p.permMu.Lock()
	p.permMap = next
	p.ownerMap = nextOwners
	p.permDirCount = nextDirCount
	p.rootOwnerCount.Store(nextRootCount)
	p.permMu.Unlock()
	return nil
}

// setPermOverrideLocked updates permMap, ownerMap, permDirCount, and rootOwnerCount together.
// Caller must hold p.permMu.Lock().
func (p *Fs) setPermOverrideLocked(key string, node permOverrideNode) {
	_, existed := p.permMap[key]
	p.permMap[key] = node
	if !existed {
		if p.permDirCount == nil {
			p.permDirCount = make(map[string]int)
		}
		addPermDirAncestors(p.permDirCount, key, 1)
	}
	prev, hadPrev := p.ownerMap[key]
	prevRoot := hadPrev && IsRootOwnerName(prev.owner)
	if node.owner == "" {
		if hadPrev {
			delete(p.ownerMap, key)
			if prevRoot {
				p.rootOwnerCount.Add(-1)
			}
		}
		return
	}
	nextRoot := IsRootOwnerName(node.owner)
	p.ownerMap[key] = ownerOverrideNode{
		owner:     node.owner,
		updatedNs: node.updatedNs,
	}
	if prevRoot && !nextRoot {
		p.rootOwnerCount.Add(-1)
	} else if !prevRoot && nextRoot {
		p.rootOwnerCount.Add(1)
	}
}

// deletePermOverrideLocked removes key from permMap, ownerMap, permDirCount, and adjusts rootOwnerCount.
// Caller must hold p.permMu.Lock().
func (p *Fs) deletePermOverrideLocked(key string) {
	if _, existed := p.permMap[key]; existed {
		delete(p.permMap, key)
		addPermDirAncestors(p.permDirCount, key, -1)
	}
	if prev, ok := p.ownerMap[key]; ok {
		delete(p.ownerMap, key)
		if IsRootOwnerName(prev.owner) {
			p.rootOwnerCount.Add(-1)
		}
	}
}

// clearPermOverridesLocked empties permMap, ownerMap, permDirCount, and resets rootOwnerCount.
// Caller must hold p.permMu.Lock().
func (p *Fs) clearPermOverridesLocked() {
	clear(p.permMap)
	clear(p.ownerMap)
	clear(p.permDirCount)
	p.rootOwnerCount.Store(0)
}

func (p *Fs) putPermCacheEntry(e metadb.Entry) {
	key := metadb.NormalizePath(e.Path)
	p.permMu.Lock()
	if e.PermMode == 0 && e.PermOwner == "" && e.PermGroup == "" && e.PermUpdatedNs == 0 {
		p.deletePermOverrideLocked(key)
	} else {
		p.setPermOverrideLocked(key, permOverrideNode{
			isDir:     e.IsDir,
			permMode:  e.PermMode,
			owner:     e.PermOwner,
			group:     e.PermGroup,
			updatedNs: e.PermUpdatedNs,
		})
	}
	p.permMu.Unlock()
}

func (p *Fs) deletePermCachePath(relPath string) {
	key := metadb.NormalizePath(relPath)
	p.permMu.Lock()
	p.deletePermOverrideLocked(key)
	p.permMu.Unlock()
}

func (p *Fs) deletePermCacheSubtree(dirPath string) {
	lower := metadb.NormalizePath(dirPath)
	p.permMu.Lock()
	if len(p.permMap) == 0 {
		p.permMu.Unlock()
		return
	}
	if lower == "" {
		p.clearPermOverridesLocked()
		p.permMu.Unlock()
		return
	}
	p.deletePermOverrideLocked(lower)
	if p.permDirCount[lower] == 0 {
		p.permMu.Unlock()
		return
	}
	prefix := lower + "/"
	for k := range p.permMap {
		if strings.HasPrefix(k, prefix) {
			p.deletePermOverrideLocked(k)
		}
	}
	p.permMu.Unlock()
}

func (p *Fs) renamePermCacheFile(srcPath, dstPath string, moved *metadb.Entry) {
	srcLower := metadb.NormalizePath(srcPath)
	dstLower := metadb.NormalizePath(dstPath)
	if moved != nil {
		dstLower = metadb.NormalizePath(moved.Path)
	}
	p.permMu.Lock()
	p.deletePermOverrideLocked(srcLower)
	if moved != nil && (moved.PermMode != 0 || moved.PermOwner != "" || moved.PermGroup != "" || moved.PermUpdatedNs != 0) {
		p.setPermOverrideLocked(dstLower, permOverrideNode{
			isDir:     moved.IsDir,
			permMode:  moved.PermMode,
			owner:     moved.PermOwner,
			group:     moved.PermGroup,
			updatedNs: moved.PermUpdatedNs,
		})
	} else {
		p.deletePermOverrideLocked(dstLower)
	}
	p.permMu.Unlock()
}

func (p *Fs) renamePermCacheSubtree(srcDir, dstDir string) {
	srcLower := metadb.NormalizePath(srcDir)
	dstLower := metadb.NormalizePath(dstDir)
	if srcLower == "" || dstLower == "" || srcLower == dstLower {
		return
	}
	srcPrefix := srcLower + "/"
	dstPrefix := dstLower + "/"
	type permMove struct {
		oldKey string
		newKey string
		node   permOverrideNode
	}
	p.permMu.Lock()
	if len(p.permMap) == 0 {
		p.permMu.Unlock()
		return
	}
	if p.permDirCount[srcLower] == 0 && p.permDirCount[dstLower] == 0 {
		if node, ok := p.permMap[srcLower]; ok {
			p.deletePermOverrideLocked(srcLower)
			p.setPermOverrideLocked(dstLower, node)
		} else {
			p.deletePermOverrideLocked(dstLower)
		}
		p.permMu.Unlock()
		return
	}
	var moves []permMove
	for k, node := range p.permMap {
		if k == srcLower {
			moves = append(moves, permMove{oldKey: k, newKey: dstLower, node: node})
		} else if strings.HasPrefix(k, srcPrefix) {
			moves = append(moves, permMove{oldKey: k, newKey: dstLower + k[len(srcLower):], node: node})
		}
	}
	for _, m := range moves {
		p.deletePermOverrideLocked(m.oldKey)
	}
	for k := range p.permMap {
		if k == dstLower || strings.HasPrefix(k, dstPrefix) {
			p.deletePermOverrideLocked(k)
		}
	}
	for _, m := range moves {
		p.setPermOverrideLocked(m.newKey, m.node)
	}
	p.permMu.Unlock()
}

// SyncPermCacheDelete removes a deleted file or directory subtree from the in-memory permission map.
func (p *Fs) SyncPermCacheDelete(relPath string, isDir bool) {
	if isDir {
		p.deletePermCacheSubtree(relPath)
		return
	}
	p.deletePermCachePath(relPath)
}

// SyncPermCacheRename moves a renamed file or directory subtree within the in-memory permission map.
func (p *Fs) SyncPermCacheRename(oldPath, newPath string, isDir bool) {
	if isDir {
		p.renamePermCacheSubtree(oldPath, newPath)
		return
	}
	oldLower := metadb.NormalizePath(oldPath)
	newLower := metadb.NormalizePath(newPath)
	if oldLower == newLower {
		return
	}
	p.permMu.Lock()
	node, ok := p.permMap[oldLower]
	if ok {
		p.deletePermOverrideLocked(oldLower)
		p.setPermOverrideLocked(newLower, node)
	} else {
		p.deletePermOverrideLocked(newLower)
	}
	p.permMu.Unlock()
}

// ResolvePermissions computes the effective POSIX mode, UID, GID, and owner/group names
// for relPath in ~30ns from the in-memory ancestor override table (zero SQLite queries).
// Directories inherit parent dirMode 1:1; non-directories inherit (parentDirMode & 0666).
func (p *Fs) ResolvePermissions(relPath string, isDir bool, entry *metadb.Entry) EffectivePerm {
	canonical := metadb.NormalizePath(relPath)
	canonicalLower := canonical
	if canonical == "" {
		isDir = true
	}

	inhDirMode := DefaultBaseDirMode
	inhOwner := p.defaultOwnerName
	inhGroup := p.defaultGroupName
	hasExplicitOwner := false

	p.permMu.RLock()
	if canonicalLower != "" {
		if rootNode, ok := p.permMap[""]; ok {
			if m, explicit := metadb.DecodeExplicitPermMode(rootNode.permMode); explicit {
				inhDirMode = m
			}
			if rootNode.owner != "" {
				inhOwner = rootNode.owner
				hasExplicitOwner = true
			}
			if rootNode.group != "" {
				inhGroup = rootNode.group
			}
		}
		for idx := 0; idx < len(canonicalLower); {
			slash := strings.IndexByte(canonicalLower[idx:], '/')
			if slash < 0 {
				break
			}
			ancLower := canonicalLower[:idx+slash]
			if node, ok := p.permMap[ancLower]; ok {
				if m, explicit := metadb.DecodeExplicitPermMode(node.permMode); explicit {
					inhDirMode = m
				}
				if node.owner != "" {
					inhOwner = node.owner
					hasExplicitOwner = true
				}
				if node.group != "" {
					inhGroup = node.group
				}
			}
			idx += slash + 1
		}
	}

	leafNode, hasLeaf := p.permMap[canonicalLower]
	p.permMu.RUnlock()

	if entry != nil && entry.PermUpdatedNs >= leafNode.updatedNs &&
		(entry.PermMode != 0 || entry.PermOwner != "" || entry.PermGroup != "" || entry.PermUpdatedNs > 0) {
		leafNode = permOverrideNode{
			isDir:     entry.IsDir,
			permMode:  entry.PermMode,
			owner:     entry.PermOwner,
			group:     entry.PermGroup,
			updatedNs: entry.PermUpdatedNs,
		}
		hasLeaf = true
	}

	inhFileMode := inhDirMode & 0o666
	effMode := inhFileMode
	if isDir {
		effMode = inhDirMode
	}
	effOwner := inhOwner
	effGroup := inhGroup

	if hasLeaf {
		if m, explicit := metadb.DecodeExplicitPermMode(leafNode.permMode); explicit {
			effMode = m
		}
		if leafNode.owner != "" {
			effOwner = leafNode.owner
			hasExplicitOwner = true
		}
		if leafNode.group != "" {
			effGroup = leafNode.group
		}
	}

	// Without --allow-other on an unprivileged mount, always present defaultUID in FUSE
	// stat attributes so foreign owner names synced from another machine cannot lock out
	// the single mount user under Linux default_permissions.
	uid := p.defaultUID
	if p.allowOther || p.processIsRoot {
		uid = p.identities.lookupUID(effOwner, p.defaultUID)
	}
	gid := p.identities.lookupGID(effGroup, p.defaultGID)

	return EffectivePerm{
		Mode:              effMode & 0o777,
		UID:               uid,
		GID:               gid,
		Owner:             effOwner,
		Group:             effGroup,
		InheritedDirMode:  inhDirMode & 0o777,
		InheritedFileMode: inhFileMode & 0o777,
		InheritedOwner:    inhOwner,
		InheritedGroup:    inhGroup,
		HasExplicitOwner:  hasExplicitOwner,
	}
}

func (p *Fs) isBlockedRootResolved(relPath string, entry *metadb.Entry) bool {
	if p.syncRootFiles {
		return false
	}
	defaultIsBlockedRoot := p.hasExplicitIDs && p.defaultUID == 0 && IsRootOwnerName(p.defaultOwnerName)
	entryRootOwner := entry != nil && IsRootOwnerName(entry.PermOwner)
	if !defaultIsBlockedRoot && !entryRootOwner && p.rootOwnerCount.Load() == 0 {
		return false
	}

	canonical := metadb.NormalizePath(relPath)
	canonicalLower := canonical

	inhOwner := p.defaultOwnerName
	hasExplicitOwner := false

	p.permMu.RLock()
	if canonicalLower != "" && len(p.ownerMap) > 0 {
		if rootNode, ok := p.ownerMap[""]; ok {
			inhOwner = rootNode.owner
			hasExplicitOwner = true
		}
		for idx := 0; idx < len(canonicalLower); {
			slash := strings.IndexByte(canonicalLower[idx:], '/')
			if slash < 0 {
				break
			}
			ancLower := canonicalLower[:idx+slash]
			if node, ok := p.ownerMap[ancLower]; ok {
				inhOwner = node.owner
				hasExplicitOwner = true
			}
			idx += slash + 1
		}
	}
	leafOwner, hasLeafOwner := p.ownerMap[canonicalLower]
	leafUpdatedNs := leafOwner.updatedNs
	if !hasLeafOwner && entry != nil && entry.PermOwner != "" {
		// Prevent a stale entry carrying PermOwner="root" from overriding a newer
		// mode-only revert stored in permMap.
		leafUpdatedNs = p.permMap[canonicalLower].updatedNs
	}
	p.permMu.RUnlock()

	effOwner := inhOwner
	if entry != nil && entry.PermUpdatedNs >= leafUpdatedNs &&
		(entry.PermMode != 0 || entry.PermOwner != "" || entry.PermGroup != "" || entry.PermUpdatedNs > 0) {
		if entry.PermOwner != "" {
			effOwner = entry.PermOwner
			hasExplicitOwner = true
		}
	} else if hasLeafOwner {
		effOwner = leafOwner.owner
		hasExplicitOwner = true
	}

	if !IsRootOwnerName(effOwner) {
		return false
	}
	return hasExplicitOwner || (p.hasExplicitIDs && p.defaultUID == 0)
}

// IsBlockedRootEntry reports whether entry is effectively owned by root and therefore
// prohibited from uploading to OneDrive under the default --sync-root-files=false policy.
func (p *Fs) IsBlockedRootEntry(entry metadb.Entry) bool {
	return p.isBlockedRootResolved(entry.Path, &entry)
}

// IsBlockedRootPath checks whether relPath resolves to a blocked root-owned item or folder.
func (p *Fs) IsBlockedRootPath(ctx context.Context, relPath string, isDir bool) bool {
	_ = isDir
	if p.syncRootFiles {
		return false
	}
	canonical := metadb.NormalizePath(relPath)
	var entryPtr *metadb.Entry
	if e, err := p.store.GetByPath(ctx, canonical); err == nil {
		entryPtr = e
	}
	return p.isBlockedRootResolved(canonical, entryPtr)
}

// ApplyInitialPermissions records any non-inherited caller UID/GID or explicit non-umask
// creation mode (such as +x 0755, private 0600, or read-only 0444) right after FUSE
// Create, Mkdir, or Symlink. Standard umask-derived modes inherit cleanly with zero
// per-file .odmnt.perm entries.
func (p *Fs) ApplyInitialPermissions(
	ctx context.Context,
	entry *metadb.Entry,
	createMode uint32,
	hasCreateMode bool,
	callerUID uint32,
	callerGID uint32,
	hasCaller bool,
) (*metadb.Entry, error) {
	if entry == nil || IsPermMetaPath(entry.Path) {
		return entry, nil
	}
	eff := p.ResolvePermissions(entry.Path, entry.IsDir, nil)

	var (
		newPermMode  uint32
		newPermOwner string
		newPermGroup string
		changed      bool
	)

	if hasCreateMode {
		rawMode := createMode & 0o777
		inherited := eff.InheritedFileMode
		if entry.IsDir {
			inherited = eff.InheritedDirMode
		}
		// Clamp umask-derived group/other bits against the parent directory's traverse/access mask
		// so creating standard files (0644/0664) or subdirs (0755/0775) inside a restricted folder
		// (e.g. 0700 .ssh) inherits 0600/0700 cleanly without generating per-file overrides.
		clamped := rawMode & eff.InheritedDirMode
		if entry.IsDir {
			// Explicit mkdir -m (e.g. 0700 inside 0755, or 0775 inside 0755 when umask was 0002?
			// Note: if caller explicitly passed bits beyond inheritedDirMode like mkdir -m 0755 inside 0700,
			// only treat stricter modes as overrides on mkdir unless chmod is called explicitly).
			if clamped != inherited && rawMode != DefaultBaseDirMode && rawMode != 0o775 && rawMode != 0o777 {
				newPermMode = metadb.EncodeExplicitPermMode(rawMode)
				changed = true
			} else if clamped != inherited && (rawMode&0o077) == 0 {
				newPermMode = metadb.EncodeExplicitPermMode(rawMode)
				changed = true
			}
		} else {
			isExec := (rawMode & 0o111) != 0
			isOwnerPrivate := (rawMode & 0o077) == 0
			isReadOnly := (rawMode & 0o200) == 0
			if isExec {
				// Preserve execute bits, respecting stricter parent directory privacy (e.g. 0700 inside .ssh).
				execMode := rawMode
				if (eff.InheritedDirMode & 0o077) == 0 {
					execMode = rawMode & 0o700
				}
				if execMode != inherited {
					newPermMode = metadb.EncodeExplicitPermMode(execMode)
					changed = true
				}
			} else if (isOwnerPrivate || isReadOnly) && clamped != inherited {
				newPermMode = metadb.EncodeExplicitPermMode(clamped)
				changed = true
			}
		}
	}

	if hasCaller {
		if (p.allowOther || p.processIsRoot) && callerUID != p.identities.lookupUID(eff.InheritedOwner, p.defaultUID) {
			callerOwner := p.identities.lookupUserName(callerUID)
			if !strings.EqualFold(callerOwner, eff.InheritedOwner) {
				newPermOwner = callerOwner
				changed = true
			}
		}
		if callerGID != p.identities.lookupGID(eff.InheritedGroup, p.defaultGID) {
			callerGroup := p.identities.lookupGroupName(callerGID)
			if !strings.EqualFold(callerGroup, eff.InheritedGroup) {
				newPermGroup = callerGroup
				changed = true
			}
		}
	}

	if !changed {
		if !entry.IsDir && p.processIsRoot {
			resolved := p.ResolvePermissions(entry.Path, false, entry)
			_ = p.cache.SetBlobOwner(ctx, entry.ItemID, resolved.UID, resolved.GID)
		}
		return entry, nil
	}

	newPermMode = metadb.WithSpecialKind(newPermMode, entry.Kind())
	nowNs := time.Now().UTC().UnixNano()
	updated, err := p.store.UpdateEntryPermissions(ctx, entry.ItemID, newPermMode, newPermOwner, newPermGroup, nowNs)
	if err != nil {
		return entry, err
	}
	p.putPermCacheEntry(*updated)

	if !updated.IsDir && p.processIsRoot {
		resolved := p.ResolvePermissions(updated.Path, false, updated)
		_ = p.cache.SetBlobOwner(ctx, updated.ItemID, resolved.UID, resolved.GID)
	}

	p.schedulePermFileSyncForEntry(*updated)
	return updated, nil
}

// ChmodEntry updates an entry's POSIX permission bits (masked to 0777), automatically
// clearing the explicit override back to inherited (0) if the new mode equals the
// parent directory's inherited mode, and updates the containing folder's .odmnt.perm.
func (p *Fs) ChmodEntry(ctx context.Context, itemID string, mode uint32) (*metadb.Entry, error) {
	entry, err := p.getEntryByID(ctx, itemID)
	if err != nil {
		return nil, err
	}
	if IsPermMetaPath(entry.Path) {
		return entry, nil
	}

	targetMode := mode & 0o777
	eff := p.ResolvePermissions(entry.Path, entry.IsDir, entry)
	inherited := eff.InheritedFileMode
	if entry.IsDir {
		inherited = eff.InheritedDirMode
	}

	var encodedMode uint32
	if targetMode != inherited {
		encodedMode = metadb.EncodeExplicitPermMode(targetMode)
	}
	encodedMode = metadb.WithSpecialKind(encodedMode, entry.Kind())
	if entry.PermMode == encodedMode {
		return entry, nil
	}

	nowNs := time.Now().UTC().UnixNano()
	if nowNs <= entry.PermUpdatedNs {
		nowNs = entry.PermUpdatedNs + 1
	}
	updated, err := p.store.UpdateEntryPermissions(ctx, entry.ItemID, encodedMode, entry.PermOwner, entry.PermGroup, nowNs)
	if errors.Is(err, metadb.ErrNotFound) {
		if nextID := p.ResolveItemID(entry.ItemID); nextID != entry.ItemID {
			updated, err = p.store.UpdateEntryPermissions(ctx, nextID, encodedMode, entry.PermOwner, entry.PermGroup, nowNs)
		}
	}
	if err != nil {
		return nil, err
	}
	p.putPermCacheEntry(*updated)

	p.schedulePermFileSyncForEntry(*updated)
	return updated, nil
}

// MarkSpecialKind persists a non-regular POSIX special file kind on itemID in
// Entry.PermMode (preserving mode/owner/group) and schedules .odmnt.perm sync for FIFOs.
func (p *Fs) MarkSpecialKind(ctx context.Context, itemID string, kind metadb.SpecialKind) (*metadb.Entry, error) {
	entry, err := p.getEntryByID(ctx, itemID)
	if err != nil {
		return nil, err
	}
	if entry.IsDir || IsPermMetaPath(entry.Path) {
		return entry, nil
	}
	newPermMode := metadb.WithSpecialKind(entry.PermMode, kind)
	if entry.PermMode == newPermMode && entry.PermUpdatedNs > 0 {
		return entry, nil
	}
	nowNs := time.Now().UTC().UnixNano()
	if nowNs <= entry.PermUpdatedNs {
		nowNs = entry.PermUpdatedNs + 1
	}
	updated, err := p.store.UpdateEntryPermissions(ctx, entry.ItemID, newPermMode, entry.PermOwner, entry.PermGroup, nowNs)
	if errors.Is(err, metadb.ErrNotFound) {
		if nextID := p.ResolveItemID(entry.ItemID); nextID != entry.ItemID {
			updated, err = p.store.UpdateEntryPermissions(ctx, nextID, newPermMode, entry.PermOwner, entry.PermGroup, nowNs)
		}
	}
	if err != nil {
		return nil, err
	}
	p.putPermCacheEntry(*updated)
	if kind == metadb.KindFIFO {
		p.schedulePermFileSyncForEntry(*updated)
	}
	return updated, nil
}

// CreateLocalSocket creates a local-only Unix socket entry (local: prefix, SyncClean,
// no blob) that is never uploaded to OneDrive or emitted into .odmnt.perm.
func (p *Fs) CreateLocalSocket(
	ctx context.Context,
	relPath string,
	mode uint32,
	callerUID, callerGID uint32,
	hasCaller bool,
) (*metadb.Entry, error) {
	canonical := metadb.NormalizePath(relPath)
	if canonical == "" {
		return nil, fs.ErrorIsDir
	}
	p.ensureAncestorDirsInDB(ctx, canonical)
	if _, err := p.store.GetByPath(ctx, canonical); err == nil {
		return nil, syscall.EEXIST
	} else if !errors.Is(err, metadb.ErrNotFound) {
		return nil, err
	}

	itemID, err := newLocalItemID()
	if err != nil {
		return nil, err
	}
	parentDir, name := metadb.SplitParentAndName(canonical)
	var parentID string
	if parentDir != "" && parentDir != "-" {
		if pEntry, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil && pEntry != nil {
			parentID = pEntry.ItemID
		}
	}
	now := time.Now().UTC()
	entry := metadb.Entry{
		ItemID:        itemID,
		ParentID:      parentID,
		Path:          canonical,
		Name:          name,
		IsDir:         false,
		Size:          0,
		ModTime:       now,
		SyncState:     metadb.SyncClean,
		PermMode:      metadb.WithSpecialKind(0, metadb.KindSocket),
		PermUpdatedNs: now.UnixNano(),
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{entry}); err != nil {
		return nil, err
	}
	p.putPermCacheEntry(entry)
	updated, pErr := p.ApplyInitialPermissions(ctx, &entry, mode, true, callerUID, callerGID, hasCaller)
	if pErr == nil && updated != nil {
		return updated, nil
	}
	return &entry, nil
}

// ChownEntry updates an entry's owner (when uid != nil) and/or group (when gid != nil),
// clearing either field back to inherited ("") when it matches the parent's inherited
// owner/group, and updates the containing folder's .odmnt.perm.
func (p *Fs) ChownEntry(ctx context.Context, itemID string, uid *uint32, gid *uint32) (*metadb.Entry, error) {
	entry, err := p.getEntryByID(ctx, itemID)
	if err != nil {
		return nil, err
	}
	if IsPermMetaPath(entry.Path) {
		return entry, nil
	}

	wasBlockedRoot := p.IsBlockedRootEntry(*entry)
	eff := p.ResolvePermissions(entry.Path, entry.IsDir, entry)

	newOwner := entry.PermOwner
	if uid != nil && (p.allowOther || p.processIsRoot) {
		targetOwner := p.identities.lookupUserName(*uid)
		if strings.EqualFold(targetOwner, eff.InheritedOwner) || *uid == p.identities.lookupUID(eff.InheritedOwner, p.defaultUID) {
			newOwner = ""
		} else {
			newOwner = targetOwner
		}
	}

	newGroup := entry.PermGroup
	if gid != nil {
		targetGroup := p.identities.lookupGroupName(*gid)
		if strings.EqualFold(targetGroup, eff.InheritedGroup) || *gid == p.identities.lookupGID(eff.InheritedGroup, p.defaultGID) {
			newGroup = ""
		} else {
			newGroup = targetGroup
		}
	}

	if entry.PermOwner == "" && newOwner == "" && entry.PermGroup == "" && newGroup == "" {
		return entry, nil
	}

	nowNs := time.Now().UTC().UnixNano()
	if nowNs <= entry.PermUpdatedNs {
		nowNs = entry.PermUpdatedNs + 1
	}
	updated, err := p.store.UpdateEntryPermissions(ctx, entry.ItemID, entry.PermMode, newOwner, newGroup, nowNs)
	if errors.Is(err, metadb.ErrNotFound) {
		if nextID := p.ResolveItemID(entry.ItemID); nextID != entry.ItemID {
			updated, err = p.store.UpdateEntryPermissions(ctx, nextID, entry.PermMode, newOwner, newGroup, nowNs)
		}
	}
	if err != nil {
		return nil, err
	}
	p.putPermCacheEntry(*updated)

	if p.processIsRoot {
		if !updated.IsDir {
			resolved := p.ResolvePermissions(updated.Path, false, updated)
			_ = p.cache.SetBlobOwner(ctx, updated.ItemID, resolved.UID, resolved.GID)
		} else if children, cErr := p.store.ListSubtree(ctx, updated.Path); cErr == nil {
			for _, ch := range children {
				if !ch.IsDir {
					resolved := p.ResolvePermissions(ch.Path, false, &ch)
					_ = p.cache.SetBlobOwner(ctx, ch.ItemID, resolved.UID, resolved.GID)
				}
			}
		}
	}

	p.schedulePermFileSyncForEntry(*updated)
	// If a directory's ownership changed from root -> non-root, also refresh child .odmnt.perm
	// files and wake background upload workers so previously local-only dirty items now sync!
	nowBlockedRoot := p.IsBlockedRootEntry(*updated)
	if wasBlockedRoot && !nowBlockedRoot {
		if updated.IsDir {
			if sub, sErr := p.store.ListSubtree(ctx, updated.Path); sErr == nil {
				seenDirs := map[string]struct{}{updated.Path: {}}
				for _, item := range sub {
					if item.IsDir {
						seenDirs[item.Path] = struct{}{}
					} else if item.IsDirty() {
						p.scheduleImmediateDirty(item.ItemID)
					}
				}
				for d := range seenDirs {
					p.schedulePermFileSyncForDir(d)
				}
			}
		} else if updated.IsDirty() {
			p.scheduleImmediateDirty(updated.ItemID)
		}
		p.TriggerSync()
	}
	return updated, nil
}

func (p *Fs) permSyncDebounceDelay() time.Duration {
	wb := p.getWriteBack()
	if wb <= 0 {
		return 25 * time.Millisecond
	}
	d := wb / 2
	if d < 25*time.Millisecond {
		return 25 * time.Millisecond
	}
	if d > 150*time.Millisecond {
		return 150 * time.Millisecond
	}
	return d
}

func (p *Fs) schedulePermFileSyncForEntry(entry metadb.Entry) {
	if entry.IsDir {
		p.schedulePermFileSyncForDir(entry.Path)
		return
	}
	parentDir, _ := metadb.SplitParentAndName(entry.Path)
	if parentDir == "-" {
		parentDir = ""
	}
	p.schedulePermFileSyncForDir(parentDir)
}

func (p *Fs) schedulePermFileSyncForDir(dirPath string) {
	canonicalDir := metadb.NormalizePath(dirPath)
	if IsLocalOnlyPath(canonicalDir) {
		return
	}
	delay := p.permSyncDebounceDelay()
	p.permSyncMu.Lock()
	if p.dirtyPermDirs == nil {
		p.dirtyPermDirs = make(map[string]struct{})
	}
	p.dirtyPermDirs[canonicalDir] = struct{}{}
	if p.permSyncTimer == nil && !p.permSyncShuttingDn && p.baseCtx.Err() == nil {
		p.permSyncTimer = time.AfterFunc(delay, p.launchPermFileSync)
	}
	p.permSyncMu.Unlock()
}

func (p *Fs) launchPermFileSync() {
	p.permSyncMu.Lock()
	p.permSyncTimer = nil
	if p.permSyncShuttingDn || p.baseCtx.Err() != nil {
		p.permSyncMu.Unlock()
		return
	}
	p.workersWG.Add(1)
	p.permSyncMu.Unlock()

	go func() {
		defer p.workersWG.Done()
		_ = p.flushPendingPermDirs(p.baseCtx)
	}()
}

func (p *Fs) hasPendingPermDirs() bool {
	p.permSyncMu.Lock()
	has := len(p.dirtyPermDirs) > 0
	p.permSyncMu.Unlock()
	return has
}

func (p *Fs) dropPendingPermDir(dirPath string) {
	canonicalDir := metadb.NormalizePath(dirPath)
	p.permSyncMu.Lock()
	for d := range p.dirtyPermDirs {
		if strings.EqualFold(d, canonicalDir) {
			delete(p.dirtyPermDirs, d)
		}
	}
	p.permSyncMu.Unlock()
}

func (p *Fs) dropPendingPermDirSubtree(dirPath string) {
	canonical := metadb.NormalizePath(dirPath)
	if canonical == "" {
		return
	}
	prefix := canonical + "/"
	p.permSyncMu.Lock()
	for d := range p.dirtyPermDirs {
		dn := metadb.NormalizePath(d)
		if dn == canonical || strings.HasPrefix(dn, prefix) {
			delete(p.dirtyPermDirs, d)
		}
	}
	p.permSyncMu.Unlock()
}

func (p *Fs) renamePendingPermDirSubtree(oldDir, newDir string) {
	oldCanon := metadb.NormalizePath(oldDir)
	newCanon := metadb.NormalizePath(newDir)
	if oldCanon == "" || newCanon == "" {
		return
	}
	prefix := oldCanon + "/"
	p.permSyncMu.Lock()
	var moved []struct{ from, to string }
	for d := range p.dirtyPermDirs {
		dn := metadb.NormalizePath(d)
		if dn == oldCanon {
			moved = append(moved, struct{ from, to string }{d, newCanon})
		} else if strings.HasPrefix(dn, prefix) {
			moved = append(moved, struct{ from, to string }{d, newCanon + d[len(oldCanon):]})
		}
	}
	for _, m := range moved {
		delete(p.dirtyPermDirs, m.from)
		p.dirtyPermDirs[m.to] = struct{}{}
	}
	p.permSyncMu.Unlock()
}

func (p *Fs) flushPendingPermDir(ctx context.Context, dirPath string) error {
	canonicalDir := metadb.NormalizePath(dirPath)
	p.permFlushMu.Lock()
	defer p.permFlushMu.Unlock()

	p.permSyncMu.Lock()
	found := false
	for d := range p.dirtyPermDirs {
		if strings.EqualFold(d, canonicalDir) {
			delete(p.dirtyPermDirs, d)
			found = true
		}
	}
	p.permSyncMu.Unlock()
	if !found {
		return nil
	}
	return p.syncPermFileForDir(ctx, canonicalDir)
}

func (p *Fs) flushPendingPermDirs(ctx context.Context) error {
	p.permFlushMu.Lock()
	defer p.permFlushMu.Unlock()

	p.permSyncMu.Lock()
	if p.permSyncTimer != nil {
		p.permSyncTimer.Stop()
		p.permSyncTimer = nil
	}
	if len(p.dirtyPermDirs) == 0 {
		p.permSyncMu.Unlock()
		return nil
	}
	dirs := make([]string, 0, len(p.dirtyPermDirs))
	for d := range p.dirtyPermDirs {
		dirs = append(dirs, d)
	}
	clear(p.dirtyPermDirs)
	p.permSyncMu.Unlock()

	sort.Strings(dirs)
	var firstErr error
	for i, d := range dirs {
		if ctx.Err() != nil {
			p.permSyncMu.Lock()
			for _, rem := range dirs[i:] {
				p.dirtyPermDirs[rem] = struct{}{}
			}
			p.permSyncMu.Unlock()
			if firstErr == nil {
				firstErr = ctx.Err()
			}
			break
		}
		if err := p.syncPermFileForDir(ctx, d); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	p.permSyncMu.Lock()
	if len(p.dirtyPermDirs) > 0 && p.permSyncTimer == nil && !p.permSyncShuttingDn && p.baseCtx.Err() == nil {
		p.permSyncTimer = time.AfterFunc(p.permSyncDebounceDelay(), p.launchPermFileSync)
	}
	p.permSyncMu.Unlock()
	return firstErr
}

func (p *Fs) syncPermFileForEntry(ctx context.Context, entry metadb.Entry) error {
	if entry.IsDir {
		return p.syncPermFileForDir(ctx, entry.Path)
	}
	parentDir, _ := metadb.SplitParentAndName(entry.Path)
	if parentDir == "-" {
		parentDir = ""
	}
	return p.syncPermFileForDir(ctx, parentDir)
}

func entryToPermRule(e metadb.Entry) *PermRule {
	if e.Kind() == metadb.KindSocket {
		return nil
	}
	if e.PermMode == 0 && e.PermOwner == "" && e.PermGroup == "" {
		if e.PermUpdatedNs <= 0 {
			return nil
		}
		return &PermRule{
			Inherit:   true,
			UpdatedAt: e.PermUpdatedNs,
		}
	}
	r := PermRule{
		Owner:     e.PermOwner,
		Group:     e.PermGroup,
		UpdatedAt: e.PermUpdatedNs,
	}
	if e.Kind() == metadb.KindFIFO {
		r.Type = "fifo"
	}
	if r.UpdatedAt <= 0 {
		r.UpdatedAt = time.Now().UTC().UnixNano()
	}
	if m, explicit := e.ExplicitMode(); explicit {
		r.Mode = FormatModeOctal(m)
	}
	return &r
}

func (p *Fs) buildLocalPermFile(ctx context.Context, dirPath string, includeRootBlocked bool) (PermFile, error) {
	canonicalDir := metadb.NormalizePath(dirPath)
	pf := PermFile{Version: PermFileVersion}
	cutoffNs := time.Now().UTC().Add(-permTombstoneRetention).UnixNano()

	if dirEntry, err := p.store.GetByPath(ctx, canonicalDir); err == nil && dirEntry != nil {
		if includeRootBlocked || !p.IsUploadSuppressed(*dirEntry) {
			if rule := entryToPermRule(*dirEntry); rule != nil {
				if !rule.IsAllInherited() || rule.UpdatedAt >= cutoffNs {
					pf.Self = rule
				}
			}
		}
	}

	children, err := p.store.ListChildren(ctx, canonicalDir)
	if err != nil {
		return pf, err
	}
	for _, ch := range children {
		if ch.IsDir || IsPermMetaName(ch.Name) || IsLocalOnlyPath(ch.Path) || IsLocalEntry(ch) || ch.Kind() == metadb.KindSocket {
			continue
		}
		if !includeRootBlocked && p.IsUploadSuppressed(ch) {
			continue
		}
		rule := entryToPermRule(ch)
		if rule == nil {
			continue
		}
		if rule.IsAllInherited() && rule.UpdatedAt < cutoffNs {
			continue
		}
		if pf.Entries == nil {
			pf.Entries = make(map[string]PermRule)
		}
		pf.Entries[ch.Name] = *rule
	}

	// Preserve recent revert tombstones for deleted/unlisted entries from an existing
	// cached .odmnt.perm blob when the directory still has at least one active rule.
	if pf.HasActiveRules() {
		if existingPerm, err := p.readCachedPermFile(ctx, canonicalDir); err == nil {
			for name, prev := range existingPerm.Entries {
				if _, present := pf.Entries[name]; present {
					continue
				}
				// Only carry forward explicit inherit tombstones, not active rules of deleted files.
				if prev.Inherit && prev.UpdatedAt >= cutoffNs {
					if pf.Entries == nil {
						pf.Entries = make(map[string]PermRule)
					}
					pf.Entries[name] = prev
				}
			}
		}
	}

	return pf, nil
}

// syncPermFileForDir materializes or removes <dirPath>/.odmnt.perm in metadb + blobcache
// so OneDrive stays free of empty .odmnt.perm files while syncing active overrides.
func (p *Fs) syncPermFileForDir(ctx context.Context, dirPath string) error {
	canonicalDir := metadb.NormalizePath(dirPath)
	if IsLocalOnlyPath(canonicalDir) {
		return nil
	}
	permPath := PermMetaPathForDir(canonicalDir)

	// Never upload .odmnt.perm inside a root-owned blocked directory.
	if p.IsBlockedRootPath(ctx, canonicalDir, true) {
		if existing, err := p.store.GetByPath(ctx, permPath); err == nil && existing != nil {
			if existing.SyncState == metadb.SyncDirtyNew {
				_ = p.RemoveEntryAsync(ctx, existing.ItemID)
			}
		}
		return nil
	}

	pf, err := p.buildLocalPermFile(ctx, canonicalDir, false)
	if err != nil {
		return err
	}

	// If no active non-inherited rules remain, remove <dirPath>/.odmnt.perm completely!
	if !pf.HasActiveRules() {
		if existing, gErr := p.store.GetByPath(ctx, permPath); gErr == nil && existing != nil {
			return p.RemoveEntryAsync(ctx, existing.ItemID)
		}
		return nil
	}

	payload, err := MarshalPermFile(pf)
	if err != nil {
		return err
	}
	return p.writeLocalPermBlob(ctx, canonicalDir, payload)
}

func (p *Fs) writeLocalPermBlob(ctx context.Context, canonicalDir string, payload []byte) error {
	permPath := PermMetaPathForDir(canonicalDir)
	payloadHash, payloadSize, err := blobcache.ComputeQuickXorHash(bytes.NewReader(payload))
	if err != nil {
		return err
	}

	permLock := p.itemFlightLock("perm:" + strings.ToLower(permPath))
	permLock.Lock()
	defer permLock.Unlock()

	p.ensureAncestorDirsInDB(ctx, permPath)

	resolveParentID := func() string {
		if canonicalDir != "" {
			if pEntry, pErr := p.store.GetByPath(ctx, canonicalDir); pErr == nil && pEntry != nil {
				return pEntry.ItemID
			}
			return ""
		}
		if rootEntry, rErr := p.store.GetByPath(ctx, ""); rErr == nil && rootEntry != nil {
			return rootEntry.ItemID
		}
		return ""
	}

	for range 4 {
		existing, gErr := p.store.GetByPath(ctx, permPath)
		if gErr != nil && !errors.Is(gErr, metadb.ErrNotFound) {
			return gErr
		}

		if existing != nil {
			// Skip disk/SQLite churn and upload cancellation when payload is unchanged.
			if existing.Size == payloadSize && existing.QuickXorHash == payloadHash && p.cache.HasValidBlob(ctx, existing.ItemID, payloadHash) {
				return nil
			}

			p.CancelUploadsUnder(existing.ItemID, permPath)
			p.WaitForUploadExit(ctx, existing.ItemID)

			existing, gErr = p.store.GetByPath(ctx, permPath)
			if errors.Is(gErr, metadb.ErrNotFound) || existing == nil {
				continue
			}
			if gErr != nil {
				return gErr
			}
			if existing.Size == payloadSize && existing.QuickXorHash == payloadHash && p.cache.HasValidBlob(ctx, existing.ItemID, payloadHash) {
				return nil
			}

			if _, _, bErr := p.cache.EnsureWritableBlob(ctx, existing.ItemID, false); errors.Is(bErr, blobcache.ErrNotCached) {
				if _, _, bErr = p.cache.EnsureWritableBlob(ctx, existing.ItemID, true); bErr != nil {
					return bErr
				}
			} else if bErr != nil {
				return bErr
			}

			fh, oErr := p.cache.OpenOSFile(ctx, existing.ItemID, "", os.O_RDWR)
			if errors.Is(oErr, blobcache.ErrNotCached) {
				continue
			}
			if oErr != nil {
				return oErr
			}

			// Drain any worker that claimed existing.ItemID right before OpenOSFile.
			p.CancelUploadsUnder(existing.ItemID, permPath)
			p.WaitForUploadExit(ctx, existing.ItemID)

			if p.ResolveItemID(existing.ItemID) != existing.ItemID {
				_ = fh.Close()
				continue
			}

			fresh, fErr := p.store.GetByID(ctx, existing.ItemID)
			if errors.Is(fErr, metadb.ErrNotFound) || fresh == nil {
				_ = fh.Close()
				continue
			}
			if fErr != nil {
				_ = fh.Close()
				return fErr
			}

			if err := fh.Truncate(0); err != nil {
				_ = fh.Close()
				return err
			}
			if len(payload) > 0 {
				if _, err := fh.WriteAt(payload, 0); err != nil {
					_ = fh.Close()
					return err
				}
			}
			if err := fh.Sync(); err != nil {
				_ = fh.Close()
				return err
			}

			now := time.Now().UTC()
			if err := p.store.UpsertBlob(ctx, metadb.BlobRecord{
				ItemID:       fresh.ItemID,
				BlobKey:      fh.BlobKey(),
				DiskSize:     payloadSize,
				QuickXorHash: payloadHash,
				State:        metadb.BlobHydrated,
				LastAccess:   now,
				UpdatedAt:    now,
			}); err != nil {
				_ = fh.Close()
				return err
			}

			syncSt := metadb.SyncDirtyContent
			if fresh.SyncState == metadb.SyncDirtyNew {
				syncSt = metadb.SyncDirtyNew
			} else if fresh.RemoteHash != "" && payloadHash == fresh.RemoteHash && payloadSize == fresh.RemoteSize {
				syncSt = metadb.SyncClean
			}

			entry := metadb.Entry{
				ItemID:       fresh.ItemID,
				ParentID:     fresh.ParentID,
				Path:         permPath,
				Name:         PermMetaFileName,
				IsDir:        false,
				Size:         payloadSize,
				ModTime:      now,
				QuickXorHash: payloadHash,
				ETag:         fresh.ETag,
				SyncState:    syncSt,
				RemoteHash:   fresh.RemoteHash,
				RemoteSize:   fresh.RemoteSize,
				OrigPath:     fresh.OrigPath,
				Generation:   fresh.Generation,
			}
			if err := p.store.UpsertEntries(ctx, []metadb.Entry{entry}); err != nil {
				_ = fh.Close()
				return err
			}
			_ = fh.Close()

			if entry.IsDirty() {
				p.scheduleDirtyEntry(entry, p.getWriteBack())
			} else {
				p.clearDirtySchedule(entry.ItemID)
			}
			return nil
		}

		itemID, err := NewPendingItemID()
		if err != nil {
			return err
		}
		rec, err := p.cache.PutStream(ctx, itemID, bytes.NewReader(payload), payloadSize, "")
		if err != nil {
			return err
		}
		gen, _ := p.store.NextGeneration(ctx)
		wb := p.getWriteBack()
		if wb > 0 {
			p.schedMu.Lock()
			p.dirtyReadyAt[itemID] = time.Now().Add(wb)
			p.schedMu.Unlock()
		}
		entry := metadb.Entry{
			ItemID:       itemID,
			ParentID:     resolveParentID(),
			Path:         permPath,
			Name:         PermMetaFileName,
			IsDir:        false,
			Size:         rec.DiskSize,
			ModTime:      time.Now().UTC(),
			QuickXorHash: rec.QuickXorHash,
			SyncState:    metadb.SyncDirtyNew,
			Generation:   gen,
		}
		if err := p.store.UpsertEntries(ctx, []metadb.Entry{entry}); err != nil {
			p.clearDirtySchedule(itemID)
			_ = p.cache.RemoveBlob(ctx, itemID)
			return err
		}
		p.scheduleDirtyEntry(entry, wb)
		return nil
	}

	return fmt.Errorf("pinfs: write %s: concurrent rebind conflict", permPath)
}

func (p *Fs) readCachedPermFile(ctx context.Context, canonicalDir string) (PermFile, error) {
	permPath := PermMetaPathForDir(canonicalDir)
	entry, err := p.store.GetByPath(ctx, permPath)
	if err != nil || entry == nil || entry.IsDir {
		return PermFile{}, metadb.ErrNotFound
	}
	fh, err := p.cache.OpenRead(ctx, entry.ItemID, "")
	if err != nil {
		return PermFile{}, err
	}
	defer fh.Close()
	raw, err := io.ReadAll(io.LimitReader(fh, 4*1024*1024))
	if err != nil {
		return PermFile{}, err
	}
	return UnmarshalPermFile(raw)
}

// ReconcileRemotePermFile downloads (or reads from cache) a remote <dir>/.odmnt.perm
// entry discovered during /delta or BootstrapWalk, merges it conflict-free via LWW
// against local permission state, applies any newer remote rules to SQLite + permMap,
// and schedules a merged writeback ONLY if local held strictly newer rules.
func (p *Fs) ReconcileRemotePermFile(ctx context.Context, remotePermEntry metadb.Entry) error {
	permCanonical := metadb.NormalizePath(remotePermEntry.Path)
	if !IsPermMetaPath(permCanonical) {
		return nil
	}
	dirPath, _ := metadb.SplitParentAndName(permCanonical)
	if dirPath == "-" {
		dirPath = ""
	}
	_ = p.flushPendingPermDir(ctx, dirPath)

	existingLocalPerm, localErr := p.store.GetByPath(ctx, permCanonical)
	localWasDirty := localErr == nil && existingLocalPerm != nil && existingLocalPerm.IsDirty()

	// Preserve any dirty local .odmnt.perm bytes in memory before fetching the remote stream.
	localPF, err := p.buildLocalPermFile(ctx, dirPath, true)
	if err != nil {
		return err
	}

	// Fetch remote .odmnt.perm bytes (using blobcache when clean & hash matches, else upstream).
	var remoteBytes []byte
	if !localWasDirty && remotePermEntry.QuickXorHash != "" && p.cache.HasValidBlob(ctx, remotePermEntry.ItemID, remotePermEntry.QuickXorHash) {
		if fh, oErr := p.cache.OpenRead(ctx, remotePermEntry.ItemID, remotePermEntry.QuickXorHash); oErr == nil {
			remoteBytes, err = io.ReadAll(io.LimitReader(fh, 4*1024*1024))
			_ = fh.Close()
		}
	}
	if remoteBytes == nil {
		rc, fErr := p.FetchRemoteStream(ctx, remotePermEntry)
		if fErr != nil {
			return fErr
		}
		remoteBytes, err = io.ReadAll(io.LimitReader(rc, 4*1024*1024))
		_ = rc.Close()
		if err != nil {
			return err
		}
	}

	remotePF, err := UnmarshalPermFile(remoteBytes)
	if err != nil {
		p.logger.Warn("ignoring malformed remote .odmnt.perm", "err", err)
		return nil
	}

	merged, localWonAny, _ := MergePermFilesLWW(localPF, remotePF)

	// Apply merged rules onto dirPath ("self") and direct non-directory children ("entries").
	changedPaths := p.applyMergedPermFileToDB(ctx, dirPath, merged)

	// Keep pending rules in RAM in case a child file arrives in a later /delta page.
	dirKey := metadb.NormalizePath(dirPath)
	p.permMu.Lock()
	if merged.HasActiveRules() {
		p.pendingDirPerms[dirKey] = merged
	} else {
		delete(p.pendingDirPerms, dirKey)
	}
	p.permMu.Unlock()

	for _, cp := range changedPaths {
		if cp == dirPath {
			p.NotifyVFS(cp, fs.EntryDirectory)
			p.notifyPermSubtreeChange(cp)
		} else {
			p.NotifyVFS(cp, fs.EntryObject)
		}
	}

	// Rebind provisional pending:* ID on .odmnt.perm to the real OneDrive ItemID if needed.
	if localErr == nil && existingLocalPerm != nil && existingLocalPerm.ItemID != remotePermEntry.ItemID {
		_ = p.cache.RemoveBlob(ctx, existingLocalPerm.ItemID)
		p.clearDirtySchedule(existingLocalPerm.ItemID)
		_ = p.store.DeleteByID(ctx, existingLocalPerm.ItemID)
	}

	if !localWonAny {
		// Remote already matches (or superseded) every rule: persist clean remote blob & entry!
		rec, putErr := p.cache.PutStream(ctx, remotePermEntry.ItemID, bytes.NewReader(remoteBytes), int64(len(remoteBytes)), remotePermEntry.QuickXorHash)
		if putErr == nil {
			remotePermEntry.Size = rec.DiskSize
			remotePermEntry.QuickXorHash = rec.QuickXorHash
			remotePermEntry.RemoteHash = rec.QuickXorHash
			remotePermEntry.RemoteSize = rec.DiskSize
		}
		remotePermEntry.SyncState = metadb.SyncClean
		remotePermEntry.OrigPath = ""
		if uErr := p.store.UpsertEntries(ctx, []metadb.Entry{remotePermEntry}); uErr != nil {
			return uErr
		}
		p.clearDirtySchedule(remotePermEntry.ItemID)
		return nil
	}

	// Local won at least one rule via newer UpdatedAt: bind the remote ItemID/RemoteHash
	// first, then materialize the merged uploadable .odmnt.perm (filtering blocked root entries).
	remotePermEntry.SyncState = metadb.SyncClean
	remotePermEntry.RemoteHash = remotePermEntry.QuickXorHash
	remotePermEntry.RemoteSize = remotePermEntry.Size
	if uErr := p.store.UpsertEntries(ctx, []metadb.Entry{remotePermEntry}); uErr != nil {
		return uErr
	}
	return p.syncPermFileForDir(ctx, dirPath)
}

func (p *Fs) applyMergedPermFileToDB(ctx context.Context, dirPath string, merged PermFile) []string {
	canonicalDir := metadb.NormalizePath(dirPath)
	var changed []string

	if dirEntry, err := p.store.GetByPath(ctx, canonicalDir); err == nil && dirEntry != nil {
		if merged.Self != nil {
			if updated, ok := applyRuleToEntryIfNewer(ctx, p.store, *dirEntry, *merged.Self); ok {
				if updated != nil {
					p.putPermCacheEntry(*updated)
				}
				changed = append(changed, canonicalDir)
			}
		}
	}

	children, err := p.store.ListChildren(ctx, canonicalDir)
	if err != nil {
		return changed
	}
	for _, ch := range children {
		if ch.IsDir || IsPermMetaName(ch.Name) || IsLocalEntry(ch) || ch.Kind() == metadb.KindSocket {
			continue
		}
		rule, ok := merged.Entries[ch.Name]
		if !ok {
			// If a clean entry previously had a remote override that vanished from .odmnt.perm,
			// and this entry is not a blocked local-only root entry, reset it to inherit.
			if (ch.PermMode != 0 || ch.PermOwner != "" || ch.PermGroup != "") && !p.IsUploadSuppressed(ch) {
				if updated, uErr := p.store.UpdateEntryPermissions(ctx, ch.ItemID, 0, "", "", 0); uErr == nil {
					if updated != nil {
						p.putPermCacheEntry(*updated)
					}
					changed = append(changed, ch.Path)
				}
			}
			continue
		}
		if updated, ok := applyRuleToEntryIfNewer(ctx, p.store, ch, rule); ok {
			if updated != nil {
				p.putPermCacheEntry(*updated)
			}
			changed = append(changed, ch.Path)
			if p.processIsRoot {
				if fresh, gErr := p.store.GetByID(ctx, ch.ItemID); gErr == nil && fresh != nil {
					resolved := p.ResolvePermissions(fresh.Path, false, fresh)
					_ = p.cache.SetBlobOwner(ctx, fresh.ItemID, resolved.UID, resolved.GID)
				}
			}
		}
	}
	return changed
}

func applyRuleToEntryIfNewer(ctx context.Context, store metadb.Store, entry metadb.Entry, rule PermRule) (*metadb.Entry, bool) {
	if entry.PermUpdatedNs > rule.UpdatedAt && entry.PermUpdatedNs != 0 {
		return nil, false
	}
	var targetMode uint32
	var targetOwner, targetGroup string
	if !rule.IsAllInherited() {
		if m, ok := ParseModeOctal(rule.Mode); ok {
			targetMode = metadb.EncodeExplicitPermMode(m)
		}
		if strings.EqualFold(strings.TrimSpace(rule.Type), "fifo") {
			targetMode = metadb.WithSpecialKind(targetMode, metadb.KindFIFO)
		}
		targetOwner = rule.Owner
		targetGroup = rule.Group
	}
	updNs := rule.UpdatedAt
	if updNs <= 0 {
		updNs = 1
	}
	if entry.PermMode == targetMode && entry.PermOwner == targetOwner && entry.PermGroup == targetGroup && entry.PermUpdatedNs == updNs {
		return nil, false
	}
	updated, err := store.UpdateEntryPermissions(ctx, entry.ItemID, targetMode, targetOwner, targetGroup, updNs)
	if err != nil {
		return nil, false
	}
	return updated, true
}

// ApplyPendingPermForNewEntries applies any previously synced .odmnt.perm rules in RAM
// to newly arrived child entries (for example when .odmnt.perm was processed on an earlier
// /delta page than a sibling file in the same folder).
func (p *Fs) ApplyPendingPermForNewEntries(ctx context.Context, entries []metadb.Entry) {
	if len(entries) == 0 {
		return
	}
	type pendingMatch struct {
		itemID string
		rule   PermRule
	}
	var matches []pendingMatch

	p.permMu.RLock()
	if len(p.pendingDirPerms) == 0 {
		p.permMu.RUnlock()
		return
	}
	for _, e := range entries {
		if IsPermMetaPath(e.Path) {
			continue
		}
		if e.IsDir {
			if pf, ok := p.pendingDirPerms[metadb.NormalizePath(e.Path)]; ok && pf.Self != nil {
				matches = append(matches, pendingMatch{itemID: e.ItemID, rule: *pf.Self})
			}
			continue
		}
		dirPath, name := metadb.SplitParentAndName(e.Path)
		if dirPath == "-" {
			dirPath = ""
		}
		pf, ok := p.pendingDirPerms[metadb.NormalizePath(dirPath)]
		if !ok {
			continue
		}
		if rule, exists := pf.Entries[name]; exists {
			matches = append(matches, pendingMatch{itemID: e.ItemID, rule: rule})
		}
	}
	p.permMu.RUnlock()

	for _, m := range matches {
		if fresh, err := p.store.GetByID(ctx, m.itemID); err == nil && fresh != nil {
			if updated, ok := applyRuleToEntryIfNewer(ctx, p.store, *fresh, m.rule); ok && updated != nil {
				p.putPermCacheEntry(*updated)
			}
		}
	}
}

// HandleRemotePermFileDeleted handles a remote /delta deletion of <dir>/.odmnt.perm.
// Clean remote-sourced overrides in that folder revert to inherited defaults, whereas
// uncommitted dirty local overrides are preserved and re-queued for upload.
func (p *Fs) HandleRemotePermFileDeleted(ctx context.Context, permPath string) {
	canonicalPerm := metadb.NormalizePath(permPath)
	if !IsPermMetaPath(canonicalPerm) {
		return
	}
	dirPath, _ := metadb.SplitParentAndName(canonicalPerm)
	if dirPath == "-" {
		dirPath = ""
	}

	p.permMu.Lock()
	delete(p.pendingDirPerms, metadb.NormalizePath(dirPath))
	p.permMu.Unlock()
	p.dropPendingPermDir(dirPath)

	existingPerm, err := p.store.GetByPath(ctx, canonicalPerm)
	localPermWasDirty := err == nil && existingPerm != nil && existingPerm.IsDirty()
	if err == nil && existingPerm != nil {
		p.clearDirtySchedule(existingPerm.ItemID)
		_ = p.cache.RemoveBlob(ctx, existingPerm.ItemID)
		_ = p.store.DeleteByID(ctx, existingPerm.ItemID)
	}

	if localPermWasDirty {
		// Re-materialize dirty local overrides under a fresh pending:* ID so they still upload.
		_ = p.syncPermFileForDir(ctx, dirPath)
		return
	}

	// Reset clean remote-sourced overrides in dirPath ("self" + direct non-dir children)
	// while leaving local-only blocked root overrides intact.
	if dirEntry, dErr := p.store.GetByPath(ctx, dirPath); dErr == nil && dirEntry != nil && !p.IsUploadSuppressed(*dirEntry) {
		if dirEntry.PermMode != 0 || dirEntry.PermOwner != "" || dirEntry.PermGroup != "" || dirEntry.PermUpdatedNs != 0 {
			if updated, uErr := p.store.UpdateEntryPermissions(ctx, dirEntry.ItemID, 0, "", "", 0); uErr == nil && updated != nil {
				p.putPermCacheEntry(*updated)
			}
		}
	}
	if children, cErr := p.store.ListChildren(ctx, dirPath); cErr == nil {
		for _, ch := range children {
			if ch.IsDir || IsPermMetaName(ch.Name) || IsLocalEntry(ch) || ch.Kind() == metadb.KindSocket || p.IsUploadSuppressed(ch) {
				continue
			}
			if ch.PermMode != 0 || ch.PermOwner != "" || ch.PermGroup != "" || ch.PermUpdatedNs != 0 {
				if updated, uErr := p.store.UpdateEntryPermissions(ctx, ch.ItemID, 0, "", "", 0); uErr == nil && updated != nil {
					p.putPermCacheEntry(*updated)
				}
			}
		}
	}
	p.NotifyVFS(dirPath, fs.EntryDirectory)
	p.notifyPermSubtreeChange(dirPath)
}
