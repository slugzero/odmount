// Package mockremote provides a deterministic in-memory Rclone fs.Fs
// implementation with immutable OneDrive-like item IDs, QuickXorHash support,
// runtime online/offline toggling, and remote call counters for integration tests.
package mockremote

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"path"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rclone/rclone/backend/onedrive"
	_ "github.com/rclone/rclone/backend/onedrive" // registers QuickXorHashType
	"github.com/rclone/rclone/backend/onedrive/quickxorhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
)

type node struct {
	id      string
	path    string
	isDir   bool
	modTime time.Time
	data    []byte
	qxh     string
}

type putBlocker struct {
	startedOnce sync.Once
	startedCh   chan struct{}
	releaseOnce sync.Once
	releaseCh   chan struct{}
}

// Fs is an in-memory Rclone fs.Fs supporting online/offline simulation.
type Fs struct {
	// IDPrefix is prepended to newly allocated item IDs (e.g. "driveID#") so IDs
	// created by Put match the normalized IDs the Graph delta syncer produces.
	IDPrefix string

	// PutChunkDelay optionally slows down Put stream reads per 16 KiB chunk to
	// simulate multi-second network uploads in concurrency regression tests.
	PutChunkDelay time.Duration

	// MkdirDelay optionally adds artificial network RTT latency to upstream Mkdir calls.
	MkdirDelay time.Duration

	name     string
	root     string
	features *fs.Features

	online       atomic.Bool
	remoteCalls  atomic.Int64
	putCalls     atomic.Int64
	purgeCalls   atomic.Int64
	removeCalls  atomic.Int64
	putDelayNs   atomic.Int64
	mkdirDelayNs atomic.Int64
	nextID       atomic.Int64

	mu          sync.RWMutex
	nodes       map[string]*node // key: lowercase path ("" for root)
	quota       *fs.Usage
	blockersMu  sync.Mutex
	putBlockers map[string]*putBlocker
}

var (
	_ fs.Fs       = (*Fs)(nil)
	_ fs.Purger   = (*Fs)(nil)
	_ fs.Mover    = (*Fs)(nil)
	_ fs.DirMover = (*Fs)(nil)
	_ fs.Abouter  = (*Fs)(nil)
)

// New creates a new switchable mock remote starting in the given online state.
func New(name string, online bool) *Fs {
	f := &Fs{
		name:        name,
		nodes:       make(map[string]*node),
		putBlockers: make(map[string]*putBlocker),
	}
	f.online.Store(online)
	f.nodes[""] = &node{
		id:      "mock-root-id",
		path:    "",
		isDir:   true,
		modTime: time.Now().UTC().Truncate(time.Second),
	}
	f.features = (&fs.Features{
		CaseInsensitive:         true,
		CanHaveEmptyDirectories: true,
	}).Fill(context.Background(), f)
	return f
}

func cloneUsage(u *fs.Usage) *fs.Usage {
	if u == nil {
		return nil
	}
	cp := *u
	copyInt64 := func(p *int64) *int64 {
		if p == nil {
			return nil
		}
		v := *p
		return &v
	}
	cp.Total = copyInt64(u.Total)
	cp.Used = copyInt64(u.Used)
	cp.Trashed = copyInt64(u.Trashed)
	cp.Other = copyInt64(u.Other)
	cp.Free = copyInt64(u.Free)
	cp.Objects = copyInt64(u.Objects)
	return &cp
}

// SetQuota configures the simulated cloud storage quota returned by About.
func (f *Fs) SetQuota(u *fs.Usage) {
	f.mu.Lock()
	f.quota = cloneUsage(u)
	f.mu.Unlock()
}

// About implements fs.Abouter, returning the configured quota or an empty Usage when unset.
func (f *Fs) About(ctx context.Context) (*fs.Usage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := f.checkOnline(); err != nil {
		return nil, err
	}
	f.mu.RLock()
	q := cloneUsage(f.quota)
	f.mu.RUnlock()
	if q == nil {
		return &fs.Usage{}, nil
	}
	return q, nil
}

// SetOnline toggles simulated network availability at runtime.
func (f *Fs) SetOnline(online bool) {
	f.online.Store(online)
}

// IsOnline reports whether the mock remote is currently reachable.
func (f *Fs) IsOnline() bool {
	return f.online.Load()
}

// RemoteCalls returns how many fs.Fs network operations have been attempted.
func (f *Fs) RemoteCalls() int64 {
	return f.remoteCalls.Load()
}

// ResetCalls resets the RemoteCalls, PutCalls, PurgeCalls, and RemoveCalls counters to zero.
func (f *Fs) ResetCalls() {
	f.remoteCalls.Store(0)
	f.putCalls.Store(0)
	f.purgeCalls.Store(0)
	f.removeCalls.Store(0)
}

// PutCalls returns how many upstream Put uploads have been executed.
func (f *Fs) PutCalls() int64 { return f.putCalls.Load() }

// PurgeCalls returns how many upstream Purge subtree deletions have been executed.
func (f *Fs) PurgeCalls() int64 { return f.purgeCalls.Load() }

// RemoveCalls returns how many per-file Object.Remove calls have been executed.
func (f *Fs) RemoveCalls() int64 { return f.removeCalls.Load() }

// SetPutChunkDelay updates simulated per-chunk Put upload latency safely at runtime.
func (f *Fs) SetPutChunkDelay(d time.Duration) { f.putDelayNs.Store(int64(d)) }

// SetMkdirDelay updates simulated upstream Mkdir RTT safely at runtime.
func (f *Fs) SetMkdirDelay(d time.Duration) { f.mkdirDelayNs.Store(int64(d)) }

// BlockPutPath holds any upstream Put targeting relPath mid-stream until release()
// is called (or ctx cancels). started closes as soon as Put enters the barrier.
func (f *Fs) BlockPutPath(relPath string) (started <-chan struct{}, release func()) {
	key := strings.ToLower(cleanRel(relPath))
	b := &putBlocker{
		startedCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
	}
	f.blockersMu.Lock()
	f.putBlockers[key] = b
	f.blockersMu.Unlock()

	relFn := func() {
		b.releaseOnce.Do(func() {
			f.blockersMu.Lock()
			if f.putBlockers[key] == b {
				delete(f.putBlockers, key)
			}
			f.blockersMu.Unlock()
			close(b.releaseCh)
		})
	}
	return b.startedCh, relFn
}

func (f *Fs) getPutBlocker(relPath string) *putBlocker {
	key := strings.ToLower(cleanRel(relPath))
	f.blockersMu.Lock()
	b := f.putBlockers[key]
	f.blockersMu.Unlock()
	return b
}

func (f *Fs) getPutChunkDelay() time.Duration {
	if ns := f.putDelayNs.Load(); ns != 0 {
		if ns < 0 {
			return 0
		}
		return time.Duration(ns)
	}
	f.mu.RLock()
	d := f.PutChunkDelay
	f.mu.RUnlock()
	return d
}

func (f *Fs) getMkdirDelay() time.Duration {
	if ns := f.mkdirDelayNs.Load(); ns != 0 {
		if ns < 0 {
			return 0
		}
		return time.Duration(ns)
	}
	f.mu.RLock()
	d := f.MkdirDelay
	f.mu.RUnlock()
	return d
}

func (f *Fs) checkOnline() error {
	f.remoteCalls.Add(1)
	if !f.online.Load() {
		return &net.OpError{
			Op:  "dial",
			Net: "tcp",
			Err: syscall.ENETUNREACH,
		}
	}
	return nil
}

// SeedFile injects or updates a file directly on the simulated cloud (bypassing online check),
// mimicking an edit made on another device or via OneDrive Web. Returns its assigned itemID and hash.
func (f *Fs) SeedFile(relPath string, data []byte, modTime time.Time) (itemID string, qxh string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	clean := cleanRel(relPath)
	if modTime.IsZero() {
		modTime = time.Now().UTC().Truncate(time.Second)
	}
	f.ensureParentsLocked(clean, modTime)

	h := quickxorhash.New()
	_, _ = h.Write(data)
	qxh = hex.EncodeToString(h.Sum(nil))

	key := strings.ToLower(clean)
	existing, ok := f.nodes[key]
	id := ""
	if ok && !existing.isDir {
		id = existing.id
	} else {
		id = f.allocIDLocked("file")
	}
	cp := append([]byte(nil), data...)
	f.nodes[key] = &node{
		id:      id,
		path:    clean,
		isDir:   false,
		modTime: modTime,
		data:    cp,
		qxh:     qxh,
	}
	return id, qxh
}

// SeedDir injects a directory directly on the simulated cloud.
func (f *Fs) SeedDir(relPath string, modTime time.Time) string {
	f.mu.Lock()
	defer f.mu.Unlock()

	clean := cleanRel(relPath)
	if modTime.IsZero() {
		modTime = time.Now().UTC().Truncate(time.Second)
	}
	f.ensureParentsLocked(clean, modTime)
	key := strings.ToLower(clean)
	if existing, ok := f.nodes[key]; ok && existing.isDir {
		return existing.id
	}
	id := f.allocIDLocked("dir")
	f.nodes[key] = &node{
		id:      id,
		path:    clean,
		isDir:   true,
		modTime: modTime,
	}
	return id
}

// ReadSeededFile returns the raw bytes currently stored on the mock cloud (for test assertions).
func (f *Fs) ReadSeededFile(relPath string) ([]byte, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	n, ok := f.nodes[strings.ToLower(cleanRel(relPath))]
	if !ok || n.isDir {
		return nil, false
	}
	return append([]byte(nil), n.data...), true
}

// HasDir reports whether a directory exists on the mock cloud.
func (f *Fs) HasDir(relPath string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	n, ok := f.nodes[strings.ToLower(cleanRel(relPath))]
	return ok && n.isDir
}

func (f *Fs) allocIDLocked(prefix string) string {
	n := f.nextID.Add(1)
	return fmt.Sprintf("%smock-%s-%d", f.IDPrefix, prefix, n)
}

func (f *Fs) ensureParentsLocked(cleanPath string, modTime time.Time) {
	if cleanPath == "" {
		return
	}
	parts := strings.Split(cleanPath, "/")
	for i := 1; i < len(parts); i++ {
		dirPath := strings.Join(parts[:i], "/")
		key := strings.ToLower(dirPath)
		if _, ok := f.nodes[key]; !ok {
			f.nodes[key] = &node{
				id:      f.allocIDLocked("dir"),
				path:    dirPath,
				isDir:   true,
				modTime: modTime,
			}
		}
	}
}

func (f *Fs) Name() string             { return f.name }
func (f *Fs) Root() string             { return f.root }
func (f *Fs) String() string           { return "mockremote:" + f.name }
func (f *Fs) Precision() time.Duration { return time.Second }
func (f *Fs) Hashes() hash.Set         { return hash.NewHashSet(onedrive.QuickXorHashType) }
func (f *Fs) Features() *fs.Features   { return f.features }

func (f *Fs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := f.checkOnline(); err != nil {
		return nil, err
	}

	cleanDir := cleanRel(dir)
	dirKey := strings.ToLower(cleanDir)

	f.mu.RLock()
	defer f.mu.RUnlock()

	dn, ok := f.nodes[dirKey]
	if !ok {
		return nil, fs.ErrorDirNotFound
	}
	if !dn.isDir {
		return nil, fs.ErrorIsFile
	}

	var out fs.DirEntries
	for k, n := range f.nodes {
		if k == "" {
			continue
		}
		parent := parentOf(n.path)
		if !strings.EqualFold(parent, cleanDir) {
			continue
		}
		if n.isDir {
			out = append(out, &Dir{fs: f, id: n.id, remote: n.path, modTime: n.modTime})
		} else {
			out = append(out, f.nodeToObjectLocked(n))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Remote() < out[j].Remote() })
	return out, nil
}

func (f *Fs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := f.checkOnline(); err != nil {
		return nil, err
	}

	clean := cleanRel(remote)
	f.mu.RLock()
	defer f.mu.RUnlock()

	n, ok := f.nodes[strings.ToLower(clean)]
	if !ok {
		return nil, fs.ErrorObjectNotFound
	}
	if n.isDir {
		return nil, fs.ErrorIsDir
	}
	return f.nodeToObjectLocked(n), nil
}

func (f *Fs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := f.checkOnline(); err != nil {
		return nil, err
	}
	f.putCalls.Add(1)

	clean := cleanRel(src.Remote())
	if blocker := f.getPutBlocker(clean); blocker != nil {
		// Read at least one chunk so progress accounting sees the stream active,
		// then hold until the test explicitly releases this path or ctx cancels.
		buf := make([]byte, 16*1024)
		n, rErr := in.Read(buf)
		var head []byte
		if n > 0 {
			head = append(head, buf[:n]...)
		}
		if rErr != nil && rErr != io.EOF {
			return nil, rErr
		}
		blocker.startedOnce.Do(func() { close(blocker.startedCh) })
		select {
		case <-blocker.releaseCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if rErr != io.EOF {
			rest, err := io.ReadAll(in)
			if err != nil {
				return nil, err
			}
			in = bytes.NewReader(append(head, rest...))
		} else {
			in = bytes.NewReader(head)
		}
	}

	var data []byte
	chunkDelay := f.getPutChunkDelay()
	if chunkDelay > 0 {
		buf := make([]byte, 16*1024)
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			n, rErr := in.Read(buf)
			if n > 0 {
				data = append(data, buf[:n]...)
				select {
				case <-time.After(chunkDelay):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			if rErr == io.EOF {
				break
			}
			if rErr != nil {
				return nil, rErr
			}
		}
	} else {
		var err error
		data, err = io.ReadAll(in)
		if err != nil {
			return nil, err
		}
	}
	modTime := src.ModTime(ctx)
	f.SeedFile(clean, data, modTime)

	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.nodeToObjectLocked(f.nodes[strings.ToLower(clean)]), nil
}

func (f *Fs) Mkdir(ctx context.Context, dir string) error {
	if err := f.checkOnline(); err != nil {
		return err
	}
	if mkDelay := f.getMkdirDelay(); mkDelay > 0 {
		select {
		case <-time.After(mkDelay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	clean := cleanRel(dir)
	if clean == "" {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if existing, ok := f.nodes[strings.ToLower(clean)]; ok && !existing.isDir {
		return fs.ErrorIsFile
	}
	f.ensureParentsLocked(clean, time.Now().UTC().Truncate(time.Second))
	key := strings.ToLower(clean)
	if _, ok := f.nodes[key]; !ok {
		f.nodes[key] = &node{
			id:      f.allocIDLocked("dir"),
			path:    clean,
			isDir:   true,
			modTime: time.Now().UTC().Truncate(time.Second),
		}
	}
	return nil
}

func (f *Fs) Rmdir(ctx context.Context, dir string) error {
	if err := f.checkOnline(); err != nil {
		return err
	}
	clean := cleanRel(dir)
	key := strings.ToLower(clean)

	f.mu.Lock()
	defer f.mu.Unlock()

	n, ok := f.nodes[key]
	if !ok || !n.isDir {
		return fs.ErrorDirNotFound
	}
	for k, child := range f.nodes {
		if k != "" && strings.EqualFold(parentOf(child.path), clean) {
			return fs.ErrorDirectoryNotEmpty
		}
	}
	delete(f.nodes, key)
	return nil
}

// Purge deletes a directory and all of its contents in a single operation,
// matching OneDrive's server-side folder DELETE endpoint.
func (f *Fs) Purge(ctx context.Context, dir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := f.checkOnline(); err != nil {
		return err
	}
	f.purgeCalls.Add(1)
	clean := cleanRel(dir)
	if clean == "" {
		return fs.ErrorCantPurge
	}
	key := strings.ToLower(clean)

	f.mu.Lock()
	defer f.mu.Unlock()

	n, ok := f.nodes[key]
	if !ok || !n.isDir {
		return fs.ErrorDirNotFound
	}
	prefix := key + "/"
	for k := range f.nodes {
		if k == key || strings.HasPrefix(k, prefix) {
			delete(f.nodes, k)
		}
	}
	return nil
}

func (f *Fs) Move(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	if err := f.checkOnline(); err != nil {
		return nil, err
	}
	srcClean := cleanRel(src.Remote())
	dstClean := cleanRel(remote)

	f.mu.Lock()
	defer f.mu.Unlock()

	n, ok := f.nodes[strings.ToLower(srcClean)]
	if !ok || n.isDir {
		return nil, fs.ErrorObjectNotFound
	}
	delete(f.nodes, strings.ToLower(srcClean))
	f.ensureParentsLocked(dstClean, n.modTime)
	n.path = dstClean
	f.nodes[strings.ToLower(dstClean)] = n
	return f.nodeToObjectLocked(n), nil
}

func (f *Fs) DirMove(ctx context.Context, src fs.Fs, srcRemote, dstRemote string) error {
	if err := f.checkOnline(); err != nil {
		return err
	}
	if src != f {
		return fs.ErrorCantDirMove
	}
	srcClean := cleanRel(srcRemote)
	dstClean := cleanRel(dstRemote)
	srcKey := strings.ToLower(srcClean)
	dstKey := strings.ToLower(dstClean)

	f.mu.Lock()
	defer f.mu.Unlock()

	dn, ok := f.nodes[srcKey]
	if !ok || !dn.isDir {
		return fs.ErrorDirNotFound
	}
	if _, exists := f.nodes[dstKey]; exists {
		return fs.ErrorDirExists
	}

	f.ensureParentsLocked(dstClean, dn.modTime)
	var toMove []*node
	for k, n := range f.nodes {
		if k == srcKey || strings.HasPrefix(k, srcKey+"/") {
			toMove = append(toMove, n)
			delete(f.nodes, k)
		}
	}
	for _, n := range toMove {
		suffix := n.path[len(srcClean):]
		n.path = dstClean + suffix
		f.nodes[strings.ToLower(n.path)] = n
	}
	return nil
}

func (f *Fs) nodeToObjectLocked(n *node) *Object {
	return &Object{
		fs:      f,
		id:      n.id,
		remote:  n.path,
		size:    int64(len(n.data)),
		modTime: n.modTime,
		qxh:     n.qxh,
	}
}

// Dir implements fs.Directory and fs.IDer.
type Dir struct {
	fs      *Fs
	id      string
	remote  string
	modTime time.Time
}

var (
	_ fs.Directory = (*Dir)(nil)
	_ fs.IDer      = (*Dir)(nil)
)

func (d *Dir) Fs() fs.Info                         { return d.fs }
func (d *Dir) String() string                      { return d.remote }
func (d *Dir) Remote() string                      { return d.remote }
func (d *Dir) ModTime(_ context.Context) time.Time { return d.modTime }
func (d *Dir) Size() int64                         { return 0 }
func (d *Dir) Items() int64                        { return -1 }
func (d *Dir) ID() string                          { return d.id }

// Object implements fs.Object and fs.IDer.
type Object struct {
	fs      *Fs
	id      string
	remote  string
	size    int64
	modTime time.Time
	qxh     string
}

var (
	_ fs.Object = (*Object)(nil)
	_ fs.IDer   = (*Object)(nil)
)

func (o *Object) Fs() fs.Info                         { return o.fs }
func (o *Object) String() string                      { return o.remote }
func (o *Object) Remote() string                      { return o.remote }
func (o *Object) ModTime(_ context.Context) time.Time { return o.modTime }
func (o *Object) Size() int64                         { return o.size }
func (o *Object) Storable() bool                      { return true }
func (o *Object) ID() string                          { return o.id }

func (o *Object) Hash(_ context.Context, ty hash.Type) (string, error) {
	if ty == onedrive.QuickXorHashType {
		return o.qxh, nil
	}
	return "", hash.ErrUnsupported
}

func (o *Object) SetModTime(_ context.Context, t time.Time) error {
	if err := o.fs.checkOnline(); err != nil {
		return err
	}
	o.fs.mu.Lock()
	defer o.fs.mu.Unlock()
	n, ok := o.fs.nodes[strings.ToLower(o.remote)]
	if !ok || n.isDir {
		return fs.ErrorObjectNotFound
	}
	n.modTime = t
	o.modTime = t
	return nil
}

func (o *Object) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := o.fs.checkOnline(); err != nil {
		return nil, err
	}
	o.fs.mu.RLock()
	n, ok := o.fs.nodes[strings.ToLower(o.remote)]
	if !ok || n.isDir {
		o.fs.mu.RUnlock()
		return nil, fs.ErrorObjectNotFound
	}
	data := append([]byte(nil), n.data...)
	o.fs.mu.RUnlock()

	var offset int64
	var limit int64 = -1
	for _, opt := range options {
		switch x := opt.(type) {
		case *fs.RangeOption:
			offset, limit = x.Decode(int64(len(data)))
		case *fs.SeekOption:
			offset = x.Offset
		}
	}
	if offset < 0 {
		offset = 0
	}
	if offset > int64(len(data)) {
		offset = int64(len(data))
	}
	slice := data[offset:]
	if limit >= 0 && limit < int64(len(slice)) {
		slice = slice[:limit]
	}
	return io.NopCloser(bytes.NewReader(slice)), nil
}

func (o *Object) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	updated, err := o.fs.Put(ctx, in, &overrideRemoteInfo{ObjectInfo: src, remote: o.remote}, options...)
	if err != nil {
		return err
	}
	uo := updated.(*Object)
	o.size = uo.size
	o.modTime = uo.modTime
	o.qxh = uo.qxh
	return nil
}

func (o *Object) Remove(_ context.Context) error {
	if err := o.fs.checkOnline(); err != nil {
		return err
	}
	o.fs.removeCalls.Add(1)
	o.fs.mu.Lock()
	defer o.fs.mu.Unlock()
	key := strings.ToLower(o.remote)
	n, ok := o.fs.nodes[key]
	if !ok || n.isDir {
		return fs.ErrorObjectNotFound
	}
	delete(o.fs.nodes, key)
	return nil
}

type overrideRemoteInfo struct {
	fs.ObjectInfo
	remote string
}

func (o *overrideRemoteInfo) Remote() string { return o.remote }

func cleanRel(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	if p == "" || p == "/" || p == "." {
		return ""
	}
	c := strings.TrimPrefix(path.Clean("/"+p), "/")
	if c == "." {
		return ""
	}
	return c
}

func parentOf(cleanPath string) string {
	if cleanPath == "" {
		return "-"
	}
	d, _ := path.Split(cleanPath)
	return strings.TrimSuffix(d, "/")
}
