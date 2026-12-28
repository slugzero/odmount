package pinfs

import (
	"bytes"
	"context"
	"io"
	"os"
	"path"
	"strings"

	"github.com/SlugZero/odmount/internal/metadb"
)

const (
	// IgnoreFileName is the visible, synced per-directory ignore file name (.gitignore syntax).
	IgnoreFileName = ".odignore"

	// MaxIgnoreFileBytes caps how many bytes are read from a single .odignore file.
	MaxIgnoreFileBytes = 1 << 20
)

// IsIgnoreFileName reports whether a base filename is ".odignore" (case-insensitive).
func IsIgnoreFileName(name string) bool {
	return len(name) == len(IgnoreFileName) && strings.EqualFold(name, IgnoreFileName)
}

type ignoreMatchKind uint8

const (
	ignoreBaseExact ignoreMatchKind = iota
	ignoreBaseSuffix
	ignoreBasePrefix
	ignoreBaseGlob
	ignorePathExact
	ignorePathGlob
	ignorePathDoublestar
)

type ignoreRule struct {
	negated       bool
	dirOnly       bool
	kind          ignoreMatchKind
	pattern       string   // exact string, suffix, prefix, or path.Match pattern
	literalPrefix string   // fast prefilter: prefix for ignorePathGlob, substring for ignorePathDoublestar
	segments      []string // pre-split on '/' for ignorePathDoublestar
}

type compiledIgnoreDir struct {
	rules       []ignoreRule
	hasNegation bool
}

type ignoreSnapshot struct {
	root      *compiledIgnoreDir
	dirs      map[string]*compiledIgnoreDir // lowercase dir path (non-empty) -> compiled rules
	hasNested bool
}

func hasGlobMeta(s string) bool {
	return strings.ContainsAny(s, "*?[\\")
}

func trimTrailingUnescapedSpaces(line string) string {
	end := len(line)
	for end > 0 && line[end-1] == ' ' {
		bs := 0
		for i := end - 2; i >= 0 && line[i] == '\\'; i-- {
			bs++
		}
		if bs%2 == 1 {
			break
		}
		end--
	}
	return line[:end]
}

func parseIgnoreFile(data []byte) *compiledIgnoreDir {
	var rules []ignoreRule
	for len(data) > 0 {
		var raw []byte
		if idx := bytes.IndexByte(data, '\n'); idx >= 0 {
			raw = data[:idx]
			data = data[idx+1:]
		} else {
			raw = data
			data = nil
		}
		if n := len(raw); n > 0 && raw[n-1] == '\r' {
			raw = raw[:n-1]
		}
		line := trimTrailingUnescapedSpaces(string(raw))
		if line == "" || line[0] == '#' {
			continue
		}

		var r ignoreRule
		if line[0] == '!' {
			r.negated = true
			line = line[1:]
			if line == "" {
				continue
			}
		} else if len(line) >= 2 && line[0] == '\\' && (line[1] == '#' || line[1] == '!') {
			line = line[1:]
		}

		if strings.HasSuffix(line, "/") {
			r.dirOnly = true
			line = strings.TrimRight(line, "/")
			if line == "" {
				continue
			}
		}

		anchored := false
		if strings.HasPrefix(line, "/") {
			anchored = true
			line = strings.TrimLeft(line, "/")
			if line == "" {
				continue
			}
		}
		if strings.ContainsRune(line, '/') {
			anchored = true
		}

		if anchored {
			if strings.Contains(line, "**") {
				r.kind = ignorePathDoublestar
				r.segments = splitSlashNoEmpty(line)
				if len(r.segments) == 0 {
					continue
				}
				for _, seg := range r.segments {
					if seg != "**" && !hasGlobMeta(seg) {
						r.literalPrefix = seg
						break
					}
				}
			} else if !hasGlobMeta(line) {
				r.kind = ignorePathExact
				r.pattern = line
			} else {
				r.kind = ignorePathGlob
				r.pattern = line
				if idx := strings.IndexAny(line, "*?[\\"); idx > 0 {
					r.literalPrefix = line[:idx]
				}
			}
		} else {
			if !hasGlobMeta(line) {
				r.kind = ignoreBaseExact
				r.pattern = line
			} else if len(line) > 1 && line[0] == '*' && !hasGlobMeta(line[1:]) {
				r.kind = ignoreBaseSuffix
				r.pattern = line[1:]
			} else if len(line) > 1 && line[len(line)-1] == '*' && !hasGlobMeta(line[:len(line)-1]) {
				r.kind = ignoreBasePrefix
				r.pattern = line[:len(line)-1]
			} else {
				r.kind = ignoreBaseGlob
				r.pattern = line
			}
		}
		rules = append(rules, r)
	}
	if len(rules) == 0 {
		return nil
	}
	hasNeg := false
	for i := range rules {
		if rules[i].negated {
			hasNeg = true
			break
		}
	}
	return &compiledIgnoreDir{rules: rules, hasNegation: hasNeg}
}

func splitSlashNoEmpty(s string) []string {
	var out []string
	for len(s) > 0 {
		idx := strings.IndexByte(s, '/')
		var seg string
		if idx < 0 {
			seg = s
			s = ""
		} else {
			seg = s[:idx]
			s = s[idx+1:]
		}
		if seg != "" {
			out = append(out, seg)
		}
	}
	return out
}

func (r *ignoreRule) match(relPath, baseName string, isDir bool) bool {
	if r.dirOnly && !isDir {
		return false
	}
	switch r.kind {
	case ignoreBaseExact:
		return baseName == r.pattern
	case ignoreBaseSuffix:
		return len(baseName) >= len(r.pattern) && strings.HasSuffix(baseName, r.pattern)
	case ignoreBasePrefix:
		return len(baseName) >= len(r.pattern) && strings.HasPrefix(baseName, r.pattern)
	case ignoreBaseGlob:
		ok, _ := path.Match(r.pattern, baseName)
		return ok
	case ignorePathExact:
		return relPath == r.pattern
	case ignorePathGlob:
		if r.literalPrefix != "" && !strings.HasPrefix(relPath, r.literalPrefix) {
			return false
		}
		ok, _ := path.Match(r.pattern, relPath)
		return ok
	case ignorePathDoublestar:
		if r.literalPrefix != "" && !strings.Contains(relPath, r.literalPrefix) {
			return false
		}
		return matchDoublestar(r.segments, relPath)
	default:
		return false
	}
}

func matchDoublestar(patSegs []string, relPath string) bool {
	var pathSegsBuf [16]string
	pathSegs := pathSegsBuf[:0]
	s := relPath
	for len(s) > 0 {
		idx := strings.IndexByte(s, '/')
		if idx < 0 {
			pathSegs = append(pathSegs, s)
			break
		}
		if idx > 0 {
			pathSegs = append(pathSegs, s[:idx])
		}
		s = s[idx+1:]
	}
	return matchSegs(patSegs, pathSegs)
}

func matchSegs(pat, name []string) bool {
	for len(pat) > 0 {
		p := pat[0]
		if p == "**" {
			// Skip consecutive ** segments.
			for len(pat) > 1 && pat[1] == "**" {
				pat = pat[1:]
			}
			if len(pat) == 1 {
				return true
			}
			for i := 0; i <= len(name); i++ {
				if matchSegs(pat[1:], name[i:]) {
					return true
				}
			}
			return false
		}
		if len(name) == 0 {
			return false
		}
		if hasGlobMeta(p) {
			ok, _ := path.Match(p, name[0])
			if !ok {
				return false
			}
		} else if p != name[0] {
			return false
		}
		pat = pat[1:]
		name = name[1:]
	}
	return len(name) == 0
}

// evalDir applies all rules in d against relPath/baseName, updating ignored on match.
// Returns the updated ignored value (last matching rule wins).
func (d *compiledIgnoreDir) evalDir(relPath, baseName string, isDir bool, ignored bool) bool {
	if !d.hasNegation {
		for i := range d.rules {
			if d.rules[i].match(relPath, baseName, isDir) {
				return true
			}
		}
		return ignored
	}
	for i := range d.rules {
		r := &d.rules[i]
		if r.match(relPath, baseName, isDir) {
			ignored = !r.negated
		}
	}
	return ignored
}

// HasIgnoreRules reports whether at least one active .odignore rule is loaded.
func (p *Fs) HasIgnoreRules() bool {
	return p.ignoreSnap.Load() != nil
}

// IsIgnoredPath reports whether relPath matches active .odignore rules (checking
// ancestor directories top-down). .odignore and .odmnt.perm files are never ignored.
func (p *Fs) IsIgnoredPath(relPath string, isDir bool) bool {
	snap := p.ignoreSnap.Load()
	if snap == nil {
		return false
	}
	for len(relPath) > 0 && relPath[0] == '/' {
		relPath = relPath[1:]
	}
	if relPath == "" {
		return false
	}

	// Never ignore control metadata files themselves.
	if !isDir {
		leaf := relPath
		if idx := strings.LastIndexByte(relPath, '/'); idx >= 0 {
			leaf = relPath[idx+1:]
		}
		if IsIgnoreFileName(leaf) || IsPermMetaName(leaf) {
			return false
		}
	}

	// Walk each path prefix from root down to relPath so an ignored directory
	// ignores all descendants beneath it (just like .gitignore).
	pos := 0
	for pos < len(relPath) {
		nextSlash := strings.IndexByte(relPath[pos:], '/')
		var segEnd int
		var segIsDir bool
		if nextSlash < 0 {
			segEnd = len(relPath)
			segIsDir = isDir
		} else {
			segEnd = pos + nextSlash
			segIsDir = true
		}
		segPath := relPath[:segEnd]
		baseName := relPath[pos:segEnd]
		if baseName != "" {
			ignored := false
			if snap.root != nil {
				ignored = snap.root.evalDir(segPath, baseName, segIsDir, ignored)
			}
			if snap.hasNested {
				// Evaluate nested .odignore files strictly above segPath, root-down.
				ancPos := 0
				for ancPos < pos {
					ancSlash := strings.IndexByte(segPath[ancPos:], '/')
					if ancSlash < 0 {
						break
					}
					ancEnd := ancPos + ancSlash
					ancDir := segPath[:ancEnd]
					if d := snap.dirs[strings.ToLower(ancDir)]; d != nil && ancEnd+1 <= len(segPath) {
						ignored = d.evalDir(segPath[ancEnd+1:], baseName, segIsDir, ignored)
					}
					ancPos = ancEnd + 1
				}
			}
			if ignored {
				return true
			}
		}
		if nextSlash < 0 {
			break
		}
		pos = segEnd + 1
	}
	return false
}

// IsIgnoredEntry reports whether entry is excluded by active .odignore rules.
func (p *Fs) IsIgnoredEntry(entry metadb.Entry) bool {
	return p.IsIgnoredPath(entry.Path, entry.IsDir)
}

// IsUploadSuppressed reports whether entry must stay local-only (blocked root-owned
// entry or excluded by .odignore).
func (p *Fs) IsUploadSuppressed(entry metadb.Entry) bool {
	return p.IsBlockedRootEntry(entry) || p.IsIgnoredEntry(entry)
}

// ReloadIgnoreCache rebuilds the lock-free in-memory .odignore snapshot from
// all currently cached .odignore files indexed in metadb.
func (p *Fs) ReloadIgnoreCache(ctx context.Context) error {
	entries, err := p.store.ListIgnoreFiles(ctx)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		p.ignoreSnap.Store(nil)
		p.InvalidatePendingPinCount()
		return nil
	}

	var snap ignoreSnapshot
	for _, e := range entries {
		data, rErr := p.readIgnoreFileBytes(ctx, e)
		if rErr != nil || len(data) == 0 {
			continue
		}
		compiled := parseIgnoreFile(data)
		if compiled == nil {
			continue
		}
		parentDir, _ := metadb.SplitParentAndName(e.Path)
		if parentDir == "" || parentDir == "-" {
			snap.root = compiled
			continue
		}
		if snap.dirs == nil {
			snap.dirs = make(map[string]*compiledIgnoreDir)
		}
		snap.dirs[strings.ToLower(parentDir)] = compiled
		snap.hasNested = true
	}

	if snap.root == nil && !snap.hasNested {
		p.ignoreSnap.Store(nil)
		p.InvalidatePendingPinCount()
		return nil
	}
	p.ignoreSnap.Store(&snap)
	p.InvalidatePendingPinCount()
	return nil
}

// InvalidatePendingPinCount forces the next PendingPinCount call to recompute
// the .odignore-filtered count when ignore rules are active.
func (p *Fs) InvalidatePendingPinCount() {
	p.pendingPinCacheGen.Add(1)
}

// PendingPinCount returns the number of uncached pinned files that are not
// excluded by .odignore. When no .odignore rules are active, it returns the
// O(1) SQLiteStore count directly; otherwise it caches the count of ignored
// uncached pinned files keyed on (ignoreSnap, invalidationGen) and subtracts it
// from the O(1) raw count so active hydration never rescans SQLite per download.
func (p *Fs) PendingPinCount(ctx context.Context) (int, error) {
	raw, err := p.store.CountPendingPinnedFiles(ctx)
	if err != nil || raw == 0 {
		return 0, err
	}
	snap := p.ignoreSnap.Load()
	if snap == nil {
		return raw, nil
	}
	gen := p.pendingPinCacheGen.Load()
	p.pendingPinMu.Lock()
	if p.pendingPinValid && p.pendingPinSnap == snap && p.pendingPinGen == gen && raw >= p.pendingPinIgnored {
		n := raw - p.pendingPinIgnored
		p.pendingPinMu.Unlock()
		return n, nil
	}
	p.pendingPinMu.Unlock()

	pending, err := p.store.ListPendingPinnedFiles(ctx)
	if err != nil {
		return 0, err
	}
	ignored := 0
	for _, e := range pending {
		if p.IsIgnoredEntry(e) {
			ignored++
		}
	}
	p.pendingPinMu.Lock()
	p.pendingPinValid = true
	p.pendingPinIgnored = ignored
	p.pendingPinSnap = snap
	p.pendingPinGen = gen
	p.pendingPinMu.Unlock()
	return max(0, len(pending)-ignored), nil
}

func (p *Fs) readIgnoreFileBytes(ctx context.Context, entry metadb.Entry) ([]byte, error) {
	rec, err := p.store.GetBlob(ctx, entry.ItemID)
	if err != nil || rec == nil || rec.BlobKey == "" {
		return nil, err
	}
	blobPath, err := p.cache.Layout().BlobPathForKey(rec.BlobKey)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(blobPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, MaxIgnoreFileBytes))
}

// HydrateIgnoreFile ensures a remote .odignore file is downloaded into blobcache
// so ReloadIgnoreCache can apply its rules before HydratePinned runs.
func (p *Fs) HydrateIgnoreFile(ctx context.Context, entry metadb.Entry) error {
	if !p.IsOnline() || entry.IsDir || entry.IsDirty() {
		return nil
	}
	if p.cache.HasValidBlob(ctx, entry.ItemID, entry.QuickXorHash) {
		return nil
	}
	rc, err := p.fetchRemoteStreamWithSource(ctx, entry, "ignore")
	if err != nil {
		return err
	}
	defer rc.Close()
	_, err = p.cache.PutStream(ctx, entry.ItemID, rc, entry.Size, entry.QuickXorHash)
	return err
}
