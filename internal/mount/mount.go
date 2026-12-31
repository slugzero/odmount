//go:build linux

// Package mount implements ODmount's direct go-fuse/v2 filesystem layer on top
// of pinfs, metadb, and blobcache. Locally cached and newly written files open a
// real host *os.File handle backed by go-fuse's LoopbackFile for zero-copy splice
// reads, lock-free pwrite, kernel page-cache reuse (FOPEN_KEEP_CACHE), and native
// Linux flock(2) / OFD fcntl(2) file locking without rclone/vfs stream overhead.
package mount

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/rclone/rclone/fs"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/pinfs"
	"github.com/SlugZero/odmount/internal/profiler"
	"github.com/SlugZero/odmount/internal/webui"
)

// DefaultWriteBack is the settle delay between closing a written file and uploading
// it to OneDrive. Waiting briefly lets cp -p, rsync, and desktop file managers apply
// utimensat(2) preserved timestamps before upload starts.
const DefaultWriteBack = pinfs.DefaultWriteBackDelay

const (
	defaultDirMode     = 0o755
	defaultFileMode    = 0o644
	defaultLinkMode    = 0o777
	statfsBlockSize    = 4096
	defaultAttrTimeout = 1 * time.Hour

	fsRootShards = 64

	virtualNameXDGVolumeInfo = ".xdg-volume-info"
	virtualNameIconPNG       = ".odmnt-icon.png"
	virtualInoXDGVolumeInfo  = 2
	virtualInoIconPNG        = 3
)

// Options configures a FUSE mountpoint.
type Options struct {
	MountPoint   string
	DeviceName   string
	VolumeName   string // Optional custom display label in virtual /.xdg-volume-info
	AllowOther   bool
	AttrTimeout  time.Duration
	DirCacheTime time.Duration
	WriteBack    time.Duration // 0 uses DefaultWriteBack (5s); negative forces immediate writeback
	DebugFUSE    bool
	Profiler     *profiler.Profiler
}

// MountedFS represents a live FUSE mount backed directly by pinfs + go-fuse/v2.
type MountedFS struct {
	MountPoint string
	pfs        *pinfs.Fs
	root       *fsRoot
	server     *fuse.Server
	serveDone  chan struct{}
	unmountMu  sync.Once
	unmountErr error
}

// buildFuseOptions constructs the go-fuse bridge options for Mount.
// Options.UID and Options.GID are intentionally left 0 because go-fuse's
// rawBridge.setAttr/setStatx treats non-zero values as a zero-value fallback and
// overwrites legitimate root ownership (UID/GID 0). NullPermissions is enabled
// so explicit mode 0000 is not overwritten to 0644/0755; odNode.fillAttrWithPath always
// populates Uid, Gid, and Mode explicitly on every FUSE response.
func buildFuseOptions(devName string, attrTimeout time.Duration, opts Options) *fusefs.Options {
	mountStrings := []string{"default_permissions"}
	if opts.AllowOther {
		mountStrings = append(mountStrings, "allow_other")
	}
	entryTimeout := attrTimeout
	negativeTimeout := attrTimeout
	return &fusefs.Options{
		MountOptions: fuse.MountOptions{
			AllowOther:               opts.AllowOther,
			FsName:                   devName,
			Name:                     "odmnt",
			DisableXAttrs:            true,
			EnableLocks:              true, // forward flock(2) and POSIX fcntl(2) locks to LoopbackFile
			EnableSymlinkCaching:     true,
			ExplicitDataCacheControl: true,
			MaxBackground:            64,
			Debug:                    opts.DebugFUSE,
			MaxReadAhead:             1024 * 1024,
			MaxWrite:                 1024 * 1024,
			DisableReadDirPlus:       false, // serve directory entries + attributes in one FUSE roundtrip
			Options:                  mountStrings,
		},
		EntryTimeout:    &entryTimeout,
		AttrTimeout:     &attrTimeout,
		NegativeTimeout: &negativeTimeout,
		NullPermissions: true,
	}
}

// Mount mounts pfs at opts.MountPoint immediately from local SQLite metadata
// without performing any network requests.
func Mount(ctx context.Context, pfs *pinfs.Fs, opts Options) (*MountedFS, error) {
	if opts.MountPoint == "" {
		return nil, fmt.Errorf("mount: MountPoint is required")
	}
	if pfs == nil {
		return nil, fmt.Errorf("mount: PinFS is required")
	}

	// Recover automatically if a previous crashed FUSE process left ENOTCONN on the mountpoint.
	if _, statErr := os.Stat(opts.MountPoint); errors.Is(statErr, syscall.ENOTCONN) {
		_ = exec.Command("fusermount3", "-uz", opts.MountPoint).Run()
	}
	if err := os.MkdirAll(opts.MountPoint, 0o755); err != nil {
		return nil, fmt.Errorf("mount: mkdir mountpoint %q: %w", opts.MountPoint, err)
	}

	attrTimeout := opts.AttrTimeout
	if attrTimeout <= 0 {
		attrTimeout = defaultAttrTimeout
	}
	writeBack := opts.WriteBack
	if writeBack == 0 {
		writeBack = DefaultWriteBack
	} else if writeBack < 0 {
		writeBack = 0
	}
	pfs.SetWriteBack(writeBack)

	devName := opts.DeviceName
	if devName == "" {
		devName = "odmnt:" + strings.TrimSuffix(strings.TrimSpace(pfs.Name()), ":")
	}

	rootState := newFSRoot(ctx, pfs, opts.VolumeName)
	rootState.prof = opts.Profiler
	rootNode := rootState.newNode("root", "", true, false, 0, time.Now().UTC())

	fuseOpts := buildFuseOptions(devName, attrTimeout, opts)

	rawFS := fusefs.NewNodeFS(rootNode, fuseOpts)
	server, err := fuse.NewServer(rawFS, opts.MountPoint, &fuseOpts.MountOptions)
	if err != nil {
		rootState.mountCancel()
		return nil, fmt.Errorf("mount: start FUSE server on %q: %w", opts.MountPoint, err)
	}

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		server.Serve()
	}()

	if err := server.WaitMount(); err != nil {
		rootState.mountCancel()
		_ = server.Unmount()
		return nil, fmt.Errorf("mount: wait FUSE ready on %q: %w", opts.MountPoint, err)
	}

	rootState.setMountedRoot(rootNode)

	return &MountedFS{
		MountPoint: opts.MountPoint,
		pfs:        pfs,
		root:       rootState,
		server:     server,
		serveDone:  serveDone,
	}, nil
}

// Wait blocks until the FUSE server loop exits.
func (m *MountedFS) Wait() {
	<-m.serveDone
}

// Unmount flushes pending mutations when online, cleanly unmounts the FUSE
// filesystem (falling back to lazy unmount if an external process still holds cwd
// inside the mountpoint), and flushes buffered LRU timestamps.
func (m *MountedFS) Unmount() error {
	m.unmountMu.Do(func() {
		if m.root != nil {
			m.root.ready.Store(false)
			if m.root.mountCancel != nil {
				m.root.mountCancel()
			}
			m.root.bgWG.Wait()
		}
		if m.pfs != nil && m.pfs.IsOnline() {
			flushCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			_ = m.pfs.FlushPendingMutations(flushCtx)
			cancel()
		}

		err := m.server.Unmount()
		if err != nil {
			if lazyErr := exec.Command("fusermount3", "-uz", m.MountPoint).Run(); lazyErr == nil {
				err = nil
			}
		}
		select {
		case <-m.serveDone:
		case <-time.After(3 * time.Second):
		}
		if m.pfs != nil {
			m.pfs.Cache().WaitTouches()
			// Best-effort final LRU timestamp flush during unmount.
			_ = m.pfs.Cache().FlushTouches(context.Background())
		}
		m.unmountErr = err
	})
	return m.unmountErr
}

type nodeShard struct {
	mu          sync.RWMutex
	inoByItemID map[string]uint64
	nodesByID   map[string]*odNode
}

const minDynamicIno uint64 = 1024

func fnv64a(key string) uint64 {
	const (
		offset64 uint64 = 14695981039346656037
		prime64  uint64 = 1099511628211
	)
	h := offset64
	for i := range len(key) {
		h ^= uint64(key[i])
		h *= prime64
	}
	return h
}

func fsRootShardIdx(key string) int {
	return int(fnv64a(key) & (fsRootShards - 1))
}

// stableInoForKey derives a deterministic non-reserved st_ino from itemID (or lowercased path)
// so inode numbers remain stable across daemon restarts and remounts.
func stableInoForKey(key string) uint64 {
	h := fnv64a(key)
	if h < minDynamicIno {
		h += minDynamicIno
	}
	return h
}

// fsRoot holds mount-wide sharded inode mappings and kernel cache invalidation hooks.
type kernelNotifyOp struct {
	relPath     string
	entryType   fs.EntryType
	permSubtree bool
}

// Lock ordering: when acquiring two shards (OnItemIDRebind), always lock the lower
// shard index before the higher shard index.
type fsRoot struct {
	pfs         *pinfs.Fs
	prof        *profiler.Profiler
	uid         uint32
	gid         uint32
	volumeName  string
	mountCtx    context.Context
	mountCancel context.CancelFunc
	ready       atomic.Bool
	rootNode    atomic.Pointer[odNode]

	shards          [fsRootShards]nodeShard
	bgWG            sync.WaitGroup
	notifyContentFn func(ino *fusefs.Inode, off, sz int64)
	notifyEntryFn   func(parent *fusefs.Inode, name string)

	notifyQMu       sync.Mutex
	notifyQueue     []kernelNotifyOp
	notifyWake      chan struct{}
	notifyStartOnce sync.Once
}

func newFSRoot(ctx context.Context, pfs *pinfs.Fs, volumeName ...string) *fsRoot {
	if ctx == nil {
		ctx = context.Background()
	}
	mountCtx, mountCancel := context.WithCancel(ctx)
	var vol string
	if len(volumeName) > 0 {
		vol = strings.ReplaceAll(strings.ReplaceAll(volumeName[0], "\r", ""), "\n", "")
		vol = strings.TrimSpace(vol)
	}
	r := &fsRoot{
		pfs:         pfs,
		uid:         pfs.DefaultUID(),
		gid:         pfs.DefaultGID(),
		volumeName:  vol,
		mountCtx:    mountCtx,
		mountCancel: mountCancel,
		notifyWake:  make(chan struct{}, 1),
	}
	for i := range r.shards {
		r.shards[i].inoByItemID = make(map[string]uint64)
		r.shards[i].nodesByID = make(map[string]*odNode)
	}
	r.shards[fsRootShardIdx("root")].inoByItemID["root"] = 1
	// Inodes 1..1023 are reserved (root=1, virtual files=2..3); dynamic keys start at 1024+.

	// Keep stable FUSE inode numbers and live odNode references across provisional
	// "pending:*" -> permanent OneDrive itemID rebinds!
	pfs.OnItemIDRebind(r.rebindItemID)

	// Invalidate Linux kernel dentry and FOPEN_KEEP_CACHE page caches asynchronously
	// so FUSE_NOTIFY_* writes to /dev/fuse cannot deadlock on kernel inode_lock held
	// by an active Readdir/Lookup handler that triggered the update.
	pfs.ChangeNotify(mountCtx, func(relPath string, entryType fs.EntryType) {
		r.enqueueKernelNotify(kernelNotifyOp{relPath: relPath, entryType: entryType})
	}, nil)
	pfs.OnPermSubtreeChange(func(dirPath string) {
		r.enqueueKernelNotify(kernelNotifyOp{relPath: dirPath, permSubtree: true})
	})

	return r
}

func (r *fsRoot) enqueueKernelNotify(op kernelNotifyOp) {
	if !r.ready.Load() || r.mountCtx.Err() != nil {
		return
	}
	r.notifyStartOnce.Do(func() {
		r.bgWG.Add(1)
		go func() {
			defer r.bgWG.Done()
			r.runKernelNotifyWorker()
		}()
	})
	r.notifyQMu.Lock()
	r.notifyQueue = append(r.notifyQueue, op)
	r.notifyQMu.Unlock()
	select {
	case r.notifyWake <- struct{}{}:
	default:
	}
}

func (r *fsRoot) runKernelNotifyWorker() {
	for {
		select {
		case <-r.mountCtx.Done():
			return
		case <-r.notifyWake:
		}
		for {
			if r.mountCtx.Err() != nil || !r.ready.Load() {
				return
			}
			r.notifyQMu.Lock()
			if len(r.notifyQueue) == 0 {
				r.notifyQMu.Unlock()
				break
			}
			batch := r.notifyQueue
			r.notifyQueue = nil
			r.notifyQMu.Unlock()
			for _, op := range batch {
				if r.mountCtx.Err() != nil || !r.ready.Load() {
					return
				}
				if op.permSubtree {
					r.invalidateKernelPermSubtree(op.relPath)
				} else {
					r.invalidateKernelPath(op.relPath, op.entryType)
				}
			}
		}
	}
}

func (r *fsRoot) rebindItemID(oldID, newID string) {
	oldIdx := fsRootShardIdx(oldID)
	newIdx := fsRootShardIdx(newID)
	resolveIno := func(sh *nodeShard) uint64 {
		if ino, ok := sh.inoByItemID[oldID]; ok {
			return ino
		}
		if n, ok := sh.nodesByID[oldID]; ok && n.ino != 0 {
			return n.ino
		}
		return stableInoForKey(oldID)
	}
	if oldIdx == newIdx {
		sh := &r.shards[oldIdx]
		sh.mu.Lock()
		sh.inoByItemID[newID] = resolveIno(sh)
		if n, ok := sh.nodesByID[oldID]; ok {
			delete(sh.nodesByID, oldID)
			sh.nodesByID[newID] = n
			n.setItemID(newID)
		}
		sh.mu.Unlock()
		return
	}
	lo, hi := oldIdx, newIdx
	if hi < lo {
		lo, hi = hi, lo
	}
	r.shards[lo].mu.Lock()
	r.shards[hi].mu.Lock()
	oldSh := &r.shards[oldIdx]
	newSh := &r.shards[newIdx]
	newSh.inoByItemID[newID] = resolveIno(oldSh)
	if n, ok := oldSh.nodesByID[oldID]; ok {
		delete(oldSh.nodesByID, oldID)
		newSh.nodesByID[newID] = n
		n.setItemID(newID)
	}
	r.shards[hi].mu.Unlock()
	r.shards[lo].mu.Unlock()
}

// mountContext returns the mount-scoped context without allocating a caller-carrying
// child context, for FUSE handlers that do not inspect fuse.FromContext.
func (r *fsRoot) mountContext() context.Context {
	if r.mountCtx != nil {
		return r.mountCtx
	}
	return context.Background()
}

// requestCtx detaches a FUSE operation from per-request FUSE_INTERRUPT signals
// (such as git SIGALRM timers, SIGCHLD, or Go SIGURG preemption) while preserving
// the FUSE caller identity and still cancelling on daemon shutdown/unmount.
func (r *fsRoot) requestCtx(fuseCtx context.Context) context.Context {
	base := r.mountCtx
	if base == nil {
		base = context.Background()
	}
	if fuseCtx != nil {
		if caller, ok := fuse.FromContext(fuseCtx); ok && caller != nil {
			return fuse.NewContext(base, caller)
		}
	}
	return base
}

func (r *fsRoot) setMountedRoot(root *odNode) {
	r.rootNode.Store(root)
	r.ready.Store(true)
}

func (r *fsRoot) getNodeByID(itemID string) *odNode {
	if itemID == "" {
		return nil
	}
	sh := &r.shards[fsRootShardIdx(itemID)]
	sh.mu.RLock()
	n := sh.nodesByID[itemID]
	sh.mu.RUnlock()
	return n
}

func specialInoKey(key string, kind metadb.SpecialKind) string {
	switch kind {
	case metadb.KindFIFO:
		return key + "|fifo"
	case metadb.KindSocket:
		return key + "|socket"
	default:
		return key
	}
}

func fuseFileTypeForKind(isDir, isSymlink bool, kind metadb.SpecialKind) uint32 {
	if isDir {
		return syscall.S_IFDIR
	}
	if isSymlink {
		return syscall.S_IFLNK
	}
	switch kind {
	case metadb.KindFIFO:
		return syscall.S_IFIFO
	case metadb.KindSocket:
		return syscall.S_IFSOCK
	default:
		return syscall.S_IFREG
	}
}

func (r *fsRoot) inodeNumber(itemID string, relPath string) uint64 {
	return r.inodeNumberForKind(itemID, relPath, metadb.KindRegular)
}

func (r *fsRoot) inodeNumberForKind(itemID string, relPath string, kind metadb.SpecialKind) uint64 {
	if relPath == "" {
		return 1
	}
	key := itemID
	if key == "" {
		key = "path:" + relPath
	}
	inoKey := specialInoKey(key, kind)
	sh := &r.shards[fsRootShardIdx(inoKey)]
	sh.mu.RLock()
	if ino, ok := sh.inoByItemID[inoKey]; ok {
		sh.mu.RUnlock()
		return ino
	}
	sh.mu.RUnlock()
	return stableInoForKey(inoKey)
}

func (r *fsRoot) newNode(itemID, relPath string, isDir, isSymlink bool, size int64, modTime time.Time) *odNode {
	return r.newNodeWithKind(itemID, relPath, isDir, isSymlink, metadb.KindRegular, size, modTime)
}

func (r *fsRoot) newNodeWithKind(itemID, relPath string, isDir, isSymlink bool, kind metadb.SpecialKind, size int64, modTime time.Time) *odNode {
	if itemID != "" && itemID != "root" {
		sh := &r.shards[fsRootShardIdx(itemID)]
		sh.mu.RLock()
		existing, ok := sh.nodesByID[itemID]
		sh.mu.RUnlock()
		if ok && existing.kind == kind && existing.isDir == isDir && existing.isSymlink == isSymlink {
			existing.updateSnapshot(relPath, size, modTime)
			return existing
		}
		key := itemID
		if relPath == "" {
			key = ""
		}
		inoKey := specialInoKey(key, kind)
		sh.mu.Lock()
		if existing, ok := sh.nodesByID[itemID]; ok && existing.kind == kind && existing.isDir == isDir && existing.isSymlink == isSymlink {
			sh.mu.Unlock()
			existing.updateSnapshot(relPath, size, modTime)
			return existing
		}
		var ino uint64 = 1
		if key != "" {
			if kind == metadb.KindRegular {
				if existingIno, ok := sh.inoByItemID[key]; ok {
					ino = existingIno
				} else {
					ino = stableInoForKey(inoKey)
				}
			} else {
				ino = stableInoForKey(inoKey)
			}
		}
		n := &odNode{
			root:      r,
			ino:       ino,
			isDir:     isDir,
			isSymlink: isSymlink,
			kind:      kind,
			itemID:    itemID,
			relPath:   relPath,
			size:      size,
			modTimeNs: modTime.UTC().UnixNano(),
		}
		sh.nodesByID[itemID] = n
		sh.mu.Unlock()
		return n
	}

	ino := r.inodeNumberForKind(itemID, relPath, kind)
	return &odNode{
		root:      r,
		ino:       ino,
		isDir:     isDir,
		isSymlink: isSymlink,
		kind:      kind,
		itemID:    itemID,
		relPath:   relPath,
		size:      size,
		modTimeNs: modTime.UTC().UnixNano(),
	}
}

func (r *fsRoot) notifyContent(ino *fusefs.Inode, off, sz int64) {
	if ino == nil {
		return
	}
	if r.notifyContentFn != nil {
		r.notifyContentFn(ino, off, sz)
		return
	}
	_ = ino.NotifyContent(off, sz)
}

func (r *fsRoot) notifyEntry(parent *fusefs.Inode, name string) {
	if parent == nil {
		return
	}
	if r.notifyEntryFn != nil {
		r.notifyEntryFn(parent, name)
		return
	}
	_ = parent.NotifyEntry(name)
}

// isSameLiveDir reports whether canonical still points to the exact same live
// directory (same itemID and exact-case leaf name) as the attached FUSE inode.
// Keeping the dentry cached avoids FUSE_NOTIFY_INVAL_ENTRY unhashing live
// directories and breaking getcwd(2) for shells/tools inside the subtree.
func (r *fsRoot) isSameLiveDir(canonical, leaf string, target *fusefs.Inode) bool {
	e, err := r.pfs.Store().GetByPath(context.Background(), canonical)
	if err != nil || e == nil || !e.IsDir || e.Name != leaf {
		return false
	}
	if od, ok := target.Operations().(*odNode); ok {
		if !od.isDir {
			return false
		}
		id := od.getItemID()
		return id == e.ItemID || r.pfs.ResolveItemID(id) == e.ItemID
	}
	return true
}

func (r *fsRoot) invalidateKernelPath(relPath string, entryType fs.EntryType) {
	if !r.ready.Load() {
		return
	}
	canonical := metadb.NormalizePath(relPath)
	root := r.rootNode.Load()
	if root == nil {
		return
	}

	displayCanonical := strings.TrimSuffix(canonical, fs.LinkSuffix)
	if displayCanonical == "" {
		r.notifyContent(root.EmbeddedInode(), -1, 0)
		return
	}
	parentDir, leaf := metadb.SplitParentAndName(displayCanonical)
	if leaf == "" {
		return
	}

	cur := root.EmbeddedInode()
	if parentDir != "" && parentDir != "-" {
		for _, seg := range strings.Split(parentDir, "/") {
			if seg == "" {
				continue
			}
			child := cur.GetChild(seg)
			if child == nil {
				return
			}
			cur = child
		}
	}
	target := cur.GetChild(leaf)
	if target == nil {
		// No live inode attached; drop parent's FOPEN_CACHE_DIR and any negative dentry.
		r.notifyContent(cur, 0, 0)
		r.notifyEntry(cur, leaf)
		return
	}
	targetIsDir := entryType == fs.EntryDirectory
	if od, ok := target.Operations().(*odNode); ok && od.isDir {
		targetIsDir = true
	}
	if targetIsDir {
		r.notifyContent(target, -1, 0)
		if r.isSameLiveDir(canonical, leaf, target) {
			return
		}
		// Directory was deleted, replaced, or case-renamed: drop parent dir cache & stale dentry.
		r.notifyContent(cur, 0, 0)
		r.notifyEntry(cur, leaf)
		return
	}
	r.notifyContent(target, 0, 0)
	r.notifyContent(cur, 0, 0)
	r.notifyEntry(cur, leaf)
}

func (r *fsRoot) invalidateKernelPermSubtree(dirPath string) {
	if !r.ready.Load() {
		return
	}
	root := r.rootNode.Load()
	if root == nil {
		return
	}
	cur := root.EmbeddedInode()
	canonical := metadb.NormalizePath(dirPath)
	if canonical != "" {
		for _, seg := range strings.Split(canonical, "/") {
			if seg == "" {
				continue
			}
			child := cur.GetChild(seg)
			if child == nil {
				return
			}
			cur = child
		}
	}
	r.notifyContent(cur, -1, 0)
	r.invalidateDescendantAttrs(cur)
}

func (r *fsRoot) invalidateDescendantAttrs(dir *fusefs.Inode) {
	if dir == nil || !r.ready.Load() {
		return
	}
	for _, ch := range dir.Children() {
		// Invalidate attributes only (never NotifyEntry) so live subdirectory
		// dentries remain hashed for getcwd(2).
		r.notifyContent(ch, -1, 0)
		r.invalidateDescendantAttrs(ch)
	}
}

// odNode implements go-fuse/v2's InodeEmbedder for directories, regular files, and symlinks.
// Lock ordering on odNode: persistMu (outer, serializes SQLite Flush/Release/Setattr mutations)
// -> mu (inner leaf lock for in-memory snapshot fields).
type odNode struct {
	fusefs.Inode
	root      *fsRoot
	ino       uint64
	isDir     bool
	isSymlink bool
	kind      metadb.SpecialKind

	persistMu     sync.Mutex
	inodeOnce     sync.Once
	attachedInode *fusefs.Inode

	mu               sync.RWMutex
	itemID           string
	relPath          string
	size             int64
	modTimeNs        int64
	openWriters      int
	eventSeq         uint64
	lastWriteSeq     uint64
	lastWriteTimeNs  int64
	explicitMtimeSeq uint64
}

var (
	_ fusefs.InodeEmbedder      = (*odNode)(nil)
	_ fusefs.NodeStatfser       = (*odNode)(nil)
	_ fusefs.NodeGetattrer      = (*odNode)(nil)
	_ fusefs.NodeSetattrer      = (*odNode)(nil)
	_ fusefs.NodeLookuper       = (*odNode)(nil)
	_ fusefs.NodeOpendirer      = (*odNode)(nil)
	_ fusefs.NodeOpendirHandler = (*odNode)(nil)
	_ fusefs.NodeReaddirer      = (*odNode)(nil)
	_ fusefs.NodeOpener         = (*odNode)(nil)
	_ fusefs.NodeCreater        = (*odNode)(nil)
	_ fusefs.NodeMknoder        = (*odNode)(nil)
	_ fusefs.NodeMkdirer        = (*odNode)(nil)
	_ fusefs.NodeUnlinker       = (*odNode)(nil)
	_ fusefs.NodeRmdirer        = (*odNode)(nil)
	_ fusefs.NodeRenamer        = (*odNode)(nil)
	_ fusefs.NodeSymlinker      = (*odNode)(nil)
	_ fusefs.NodeReadlinker     = (*odNode)(nil)
	_ fusefs.NodeOnForgetter    = (*odNode)(nil)
)

// OnForget removes forgotten nodes from fsRoot's sharded maps so deleted and
// evicted entries do not leak memory over the lifetime of a daemon process.
func (n *odNode) OnForget() {
	if n.ino == 1 {
		return
	}
	n.mu.RLock()
	id := n.itemID
	writers := n.openWriters
	n.mu.RUnlock()
	if id == "" || id == "root" || writers > 0 {
		return
	}
	sh := &n.root.shards[fsRootShardIdx(id)]
	sh.mu.Lock()
	if sh.nodesByID[id] == n {
		delete(sh.nodesByID, id)
		delete(sh.inoByItemID, id)
	}
	sh.mu.Unlock()
}

func (n *odNode) getItemID() string {
	n.mu.RLock()
	id := n.itemID
	n.mu.RUnlock()
	return id
}

// ensureInode initializes the embedded go-fuse Inode at most once per odNode so
// concurrent Lookups for the same itemID never race inside go-fuse's initInode
// (go-fuse v2.12+ reads/writes the Inode without holding rawBridge.mu).
func (n *odNode) ensureInode(ctx context.Context, parent *odNode, stable fusefs.StableAttr) *fusefs.Inode {
	n.inodeOnce.Do(func() {
		n.attachedInode = parent.NewInode(ctx, n, stable)
	})
	return n.attachedInode
}

func (n *odNode) setItemID(id string) {
	n.mu.Lock()
	n.itemID = id
	n.mu.Unlock()
}

func (n *odNode) updateSnapshot(relPath string, size int64, modTime time.Time) {
	wantPath := relPath != "" || n.ino == 1
	var mtNs int64
	if !modTime.IsZero() {
		mtNs = modTime.UTC().UnixNano()
	}
	n.mu.RLock()
	pathOK := !wantPath || n.relPath == relPath
	metaOK := n.openWriters > 0 || (n.size == size && (mtNs == 0 || n.modTimeNs == mtNs))
	n.mu.RUnlock()
	if pathOK && metaOK {
		return
	}

	n.mu.Lock()
	if wantPath {
		n.relPath = relPath
	}
	if n.openWriters == 0 {
		n.size = size
		if mtNs != 0 {
			n.modTimeNs = mtNs
		}
	}
	n.mu.Unlock()
}

func (n *odNode) liveSizeAndModTime(fallbackSize int64, fallbackMod time.Time) (int64, time.Time) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.openWriters > 0 {
		return n.size, time.Unix(0, n.modTimeNs).UTC()
	}
	return fallbackSize, fallbackMod
}

func (n *odNode) noteLocalWrite(endOffset int64) uint64 {
	nowNs := time.Now().UTC().UnixNano()
	n.mu.Lock()
	if endOffset > n.size {
		n.size = endOffset
	}
	n.eventSeq++
	n.lastWriteSeq = n.eventSeq
	seq := n.lastWriteSeq
	n.lastWriteTimeNs = nowNs
	n.modTimeNs = nowNs
	n.mu.Unlock()
	return seq
}

func (n *odNode) noteLocalTruncate(newSize int64) uint64 {
	nowNs := time.Now().UTC().UnixNano()
	n.mu.Lock()
	n.size = newSize
	n.eventSeq++
	n.lastWriteSeq = n.eventSeq
	seq := n.lastWriteSeq
	n.lastWriteTimeNs = nowNs
	n.modTimeNs = nowNs
	n.mu.Unlock()
	return seq
}

func (n *odNode) noteExplicitMTime(mtime time.Time) {
	mtNs := mtime.UTC().UnixNano()
	n.mu.Lock()
	n.eventSeq++
	n.explicitMtimeSeq = n.eventSeq
	n.modTimeNs = mtNs
	n.mu.Unlock()
}

func (n *odNode) addOpenWriter() {
	n.mu.Lock()
	n.openWriters++
	n.mu.Unlock()
}

func (n *odNode) onWriterFlushed(ctx context.Context, currentSize int64, handleWriteSeq uint64) {
	if currentSize < 0 {
		return
	}
	n.persistMu.Lock()
	defer n.persistMu.Unlock()

	n.mu.Lock()
	if handleWriteSeq < n.lastWriteSeq {
		n.mu.Unlock()
		return
	}
	n.size = currentSize
	itemID := n.itemID
	n.mu.Unlock()

	n.root.pfs.FlushOpenWriterSize(ctx, itemID, currentSize)
}

func (n *odNode) onWriterReleased(finalSize int64, handleDidWrite bool, handleWriteSeq uint64) {
	n.persistMu.Lock()
	defer n.persistMu.Unlock()

	n.mu.Lock()
	isLatestWrite := handleDidWrite && handleWriteSeq == n.lastWriteSeq
	if finalSize >= 0 && isLatestWrite {
		n.size = finalSize
	}
	// Only apply the write timestamp if bytes were actually written/truncated on this
	// handle, no newer write/truncate superseded it, AND no explicit utimensat/futimens ran after it!
	applyWriteMod := isLatestWrite && n.lastWriteSeq > n.explicitMtimeSeq && n.lastWriteTimeNs > 0
	var writeModTime time.Time
	if applyWriteMod {
		n.modTimeNs = n.lastWriteTimeNs
		writeModTime = time.Unix(0, n.lastWriteTimeNs).UTC()
	}
	itemID := n.itemID
	sz := n.size
	n.mu.Unlock()

	// Commit final size to SQLite BEFORE decrementing openWriters so concurrent
	// Getattr/Lookup/Setattr calls can never observe a stale pre-close Size=0 in SQLite!
	n.root.pfs.OnWriterClosedWithOptions(context.Background(), itemID, sz, writeModTime, applyWriteMod)

	n.mu.Lock()
	if n.openWriters > 0 {
		n.openWriters--
	}
	n.mu.Unlock()
}

// resolveLivePath reconstructs the node's current mount-relative path from the live
// go-fuse Inode hierarchy (handling parent folder renames seamlessly) and falls back
// to the stored snapshot path if the node is not yet attached or has been detached.
func (n *odNode) resolveLivePath() string {
	if n.ino == 1 {
		return ""
	}
	if n.root.ready.Load() {
		rn := n.root.rootNode.Load()
		if rn != nil {
			rootIno := rn.EmbeddedInode()
			cur := n.EmbeddedInode()
			var stackBuf [16]string
			segments := stackBuf[:0]
			// Walk via Inode.Parent() rather than Inode.Path(rootIno): go-fuse's
			// Path(root) calls n.bridge.logf when an inode has no parent yet (such as
			// inside Lookup/Create/Mkdir/Symlink before NewInode/addNewChild), which
			// panics on a nil bridge.
			for depth := 0; cur != nil && cur != rootIno && depth < 1024; depth++ {
				name, parent := cur.Parent()
				if parent == nil {
					cur = nil
					break
				}
				segments = append(segments, name)
				cur = parent
			}
			if cur == rootIno && len(segments) > 0 {
				totalLen := len(segments) - 1
				for _, seg := range segments {
					totalLen += len(seg)
				}
				if n.isSymlink {
					totalLen += len(fs.LinkSuffix)
				}
				var b strings.Builder
				b.Grow(totalLen)
				for i := len(segments) - 1; i >= 0; i-- {
					if i < len(segments)-1 {
						b.WriteByte('/')
					}
					b.WriteString(segments[i])
				}
				if n.isSymlink {
					b.WriteString(fs.LinkSuffix)
				}
				return metadb.NormalizePath(b.String())
			}
		}
	}
	n.mu.RLock()
	p := n.relPath
	n.mu.RUnlock()
	return p
}

func (n *odNode) fillAttrWithPath(attr *fuse.Attr, relPath string, size int64, modTime time.Time) {
	eff := n.root.pfs.ResolvePermissions(relPath, n.isDir, nil)

	attr.Ino = n.ino
	attr.Uid = eff.UID
	attr.Gid = eff.GID
	if n.isDir {
		attr.Mode = syscall.S_IFDIR | eff.Mode
	} else if n.isSymlink {
		attr.Mode = syscall.S_IFLNK | defaultLinkMode
	} else {
		attr.Mode = fuseFileTypeForKind(false, false, n.kind) | eff.Mode
	}
	if n.isDir {
		attr.Nlink = 2
		attr.Size = 0
	} else {
		attr.Nlink = 1
		if n.kind != metadb.KindRegular || size < 0 {
			size = 0
		}
		attr.Size = uint64(size)
	}
	attr.Blksize = statfsBlockSize
	attr.Blocks = (attr.Size + statfsBlockSize - 1) / statfsBlockSize * 8

	if modTime.IsZero() {
		modTime = time.Now().UTC()
	}
	sec := uint64(modTime.Unix())
	nsec := uint32(max(modTime.Nanosecond(), 0))
	attr.Mtime = sec
	attr.Mtimensec = nsec
	attr.Atime = sec
	attr.Atimensec = nsec
	attr.Ctime = sec
	attr.Ctimensec = nsec
}

func (n *odNode) refreshFromDB(ctx context.Context) (relPath string, size int64, modTime time.Time, errno syscall.Errno) {
	if n.ino == 1 {
		return "", 0, time.Now().UTC(), 0
	}
	n.mu.RLock()
	id := n.itemID
	relPath = n.relPath
	writers := n.openWriters
	curSize := n.size
	curModNs := n.modTimeNs
	n.mu.RUnlock()

	if writers > 0 {
		return n.resolveLivePath(), curSize, time.Unix(0, curModNs).UTC(), 0
	}

	store := n.root.pfs.Store()
	var entry *metadb.Entry
	var err error
	if id != "" {
		entry, err = store.GetByID(ctx, id)
	}
	if entry == nil || err != nil {
		entry, err = store.GetByPath(ctx, n.resolveLivePath())
	}
	if err != nil {
		return "", 0, time.Time{}, toErrno(err)
	}
	entryModNs := entry.ModTime.UTC().UnixNano()
	if id == entry.ItemID && relPath == entry.Path && curSize == entry.Size && curModNs == entryModNs {
		return relPath, curSize, time.Unix(0, curModNs).UTC(), 0
	}
	n.mu.Lock()
	n.itemID = entry.ItemID
	n.relPath = entry.Path
	if n.openWriters == 0 {
		n.size = entry.Size
		n.modTimeNs = entryModNs
	}
	path := n.relPath
	sz := n.size
	mt := time.Unix(0, n.modTimeNs).UTC()
	n.mu.Unlock()
	return path, sz, mt, 0
}

func (n *odNode) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := n.statfs(ctx, out)
		p.RecordFUSE("Statfs", time.Since(start), errno)
		return errno
	}
	return n.statfs(ctx, out)
}

func (n *odNode) statfs(_ context.Context, out *fuse.StatfsOut) syscall.Errno {
	if q, ok := n.root.pfs.DriveQuota(); ok && q.Total > 0 {
		totalBlocks := uint64(q.Total) / statfsBlockSize
		if totalBlocks == 0 {
			totalBlocks = 1
		}
		usedBytes := max(int64(0), min(q.Used, q.Total))
		bfreeBytes := max(int64(0), q.Total-usedBytes)
		bavailBytes := bfreeBytes
		if q.Free >= 0 && q.Free < bavailBytes {
			bavailBytes = q.Free
		}
		out.Blocks = totalBlocks
		out.Bfree = uint64(bfreeBytes) / statfsBlockSize
		out.Bavail = uint64(bavailBytes) / statfsBlockSize
	} else {
		var hostStat syscall.Statfs_t
		if err := syscall.Statfs(n.root.pfs.Cache().Layout().RootDir, &hostStat); err == nil && hostStat.Bsize > 0 {
			scale := uint64(hostStat.Bsize) / statfsBlockSize
			if scale == 0 {
				scale = 1
			}
			out.Blocks = hostStat.Blocks * scale
			out.Bfree = hostStat.Bfree * scale
			out.Bavail = hostStat.Bavail * scale
		} else {
			const fallbackBlocks = (1 << 40) / statfsBlockSize // 1 TiB
			out.Blocks = fallbackBlocks
			out.Bfree = fallbackBlocks
			out.Bavail = fallbackBlocks
		}
	}
	out.Files = 1_000_000_000
	out.Ffree = 1_000_000_000
	out.Bsize = statfsBlockSize
	out.Frsize = statfsBlockSize
	out.NameLen = 255
	return 0
}

func (n *odNode) Getattr(ctx context.Context, f fusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := n.getattr(ctx, f, out)
		p.RecordFUSE("Getattr", time.Since(start), errno)
		return errno
	}
	return n.getattr(ctx, f, out)
}

func (n *odNode) getattr(ctx context.Context, f fusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	reqCtx := n.root.mountContext()
	if ga, ok := f.(fusefs.FileGetattrer); ok {
		return ga.Getattr(reqCtx, out)
	}
	relPath, sz, mt, errno := n.refreshFromDB(reqCtx)
	if errno != 0 {
		return errno
	}
	n.fillAttrWithPath(&out.Attr, relPath, sz, mt)
	return 0
}

func (n *odNode) Setattr(ctx context.Context, f fusefs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := n.setattr(ctx, f, in, out)
		p.RecordFUSE("Setattr", time.Since(start), errno)
		return errno
	}
	return n.setattr(ctx, f, in, out)
}

func (n *odNode) setattr(ctx context.Context, f fusefs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	reqCtx := n.root.requestCtx(ctx)
	if sa, ok := f.(fusefs.FileSetattrer); ok {
		return sa.Setattr(reqCtx, in, out)
	}
	if n.ino == 1 {
		_, hasMode := in.GetMode()
		_, hasUID := in.GetUID()
		_, hasGID := in.GetGID()
		if hasMode || hasUID || hasGID {
			if rootEntry, err := n.root.pfs.Store().GetByPath(reqCtx, ""); err == nil && rootEntry != nil {
				if errno := n.applyPermSetattr(reqCtx, rootEntry.ItemID, in); errno != 0 {
					return errno
				}
			}
		}
		n.fillAttrWithPath(&out.Attr, "", 0, time.Now().UTC())
		return 0
	}

	relPath, sz, mt, errno := n.refreshFromDB(reqCtx)
	if errno != 0 {
		return errno
	}

	_, hasSize := in.GetSize()
	_, hasMTime := in.GetMTime()
	_, hasMode := in.GetMode()
	_, hasUID := in.GetUID()
	_, hasGID := in.GetGID()
	if hasSize || hasMTime || hasMode || hasUID || hasGID {
		n.persistMu.Lock()
		itemID := n.getItemID()
		if newSz, ok := in.GetSize(); ok {
			if err := n.root.pfs.TruncateEntry(reqCtx, itemID, int64(newSz)); err != nil {
				n.persistMu.Unlock()
				return toErrno(err)
			}
			n.noteLocalTruncate(int64(newSz))
			sz = int64(newSz)
		}
		if mtime, ok := in.GetMTime(); ok {
			if err := n.root.pfs.SetEntryModTime(reqCtx, itemID, mtime); err != nil {
				n.persistMu.Unlock()
				return toErrno(err)
			}
			n.noteExplicitMTime(mtime)
			mt = mtime.UTC()
		}
		if hasMode || hasUID || hasGID {
			if errno := n.applyPermSetattrLocked(reqCtx, itemID, in); errno != 0 {
				n.persistMu.Unlock()
				return errno
			}
		}
		n.persistMu.Unlock()
	}

	n.fillAttrWithPath(&out.Attr, relPath, sz, mt)
	return 0
}

func (n *odNode) applyPermSetattr(ctx context.Context, itemID string, in *fuse.SetAttrIn) syscall.Errno {
	n.persistMu.Lock()
	defer n.persistMu.Unlock()
	return n.applyPermSetattrLocked(ctx, itemID, in)
}

func (n *odNode) applyPermSetattrLocked(ctx context.Context, itemID string, in *fuse.SetAttrIn) syscall.Errno {
	changedDirPerm := false
	if mode, ok := in.GetMode(); ok && !n.isSymlink {
		if _, err := n.root.pfs.ChmodEntry(ctx, itemID, mode); err != nil {
			return toErrno(err)
		}
		changedDirPerm = n.isDir
	}
	uidVal, hasUID := in.GetUID()
	gidVal, hasGID := in.GetGID()
	if hasUID || hasGID {
		var uidPtr, gidPtr *uint32
		if hasUID {
			uidPtr = &uidVal
		}
		if hasGID {
			gidPtr = &gidVal
		}
		if _, err := n.root.pfs.ChownEntry(ctx, itemID, uidPtr, gidPtr); err != nil {
			return toErrno(err)
		}
		changedDirPerm = changedDirPerm || n.isDir
	}
	if changedDirPerm && n.root.ready.Load() {
		ino := n.EmbeddedInode()
		n.root.bgWG.Add(1)
		go func() {
			defer n.root.bgWG.Done()
			n.root.invalidateDescendantAttrs(ino)
		}()
	}
	return 0
}

func (n *odNode) resolveChildEntry(ctx context.Context, leaf string) (entry *metadb.Entry, isSymlink bool, err error) {
	if leaf == "" || leaf == "." || leaf == ".." || strings.ContainsRune(leaf, '/') {
		return nil, false, syscall.EINVAL
	}
	if pinfs.IsPermMetaName(leaf) {
		return nil, false, metadb.ErrNotFound
	}
	dirPath := n.resolveLivePath()
	childPath := joinRel(dirPath, leaf)
	store := n.root.pfs.Store()

	direct, link, lErr := store.LookupChild(ctx, childPath, childPath+fs.LinkSuffix)
	if lErr != nil {
		return nil, false, lErr
	}
	if direct == nil && link == nil && n.root.pfs.IsOnline() && !n.root.pfs.IsBootstrapped() {
		if fetched, _ := n.root.pfs.EnsureDirListed(ctx, dirPath); fetched {
			direct, link, lErr = store.LookupChild(ctx, childPath, childPath+fs.LinkSuffix)
			if lErr != nil {
				return nil, false, lErr
			}
		}
	}
	if direct != nil {
		// An entry stored with a trailing .rclonelink suffix is exposed under its stripped
		// POSIX symlink name, so direct lookup of "foo.rclonelink" does not shadow it twice.
		if !direct.IsDir && strings.HasSuffix(direct.Name, fs.LinkSuffix) {
			return nil, false, metadb.ErrNotFound
		}
		return direct, false, nil
	}
	if link != nil && !link.IsDir {
		return link, true, nil
	}
	return nil, false, metadb.ErrNotFound
}

func (r *fsRoot) isRootVirtualFile(name string) bool {
	return strings.EqualFold(name, virtualNameXDGVolumeInfo) || strings.EqualFold(name, virtualNameIconPNG)
}

func (r *fsRoot) volumeLabel() string {
	if r.volumeName != "" {
		return r.volumeName
	}
	base := strings.TrimSuffix(strings.TrimSpace(r.pfs.Name()), ":")
	if base == "" {
		base = "ODmount"
	}
	if acct := r.pfs.AccountName(); acct != "" {
		return fmt.Sprintf("%s (%s)", base, acct)
	}
	return base
}

func (r *fsRoot) xdgVolumeInfoBytes() []byte {
	return []byte(fmt.Sprintf("[Volume Info]\nName=%s\nIconFile=%s\n", r.volumeLabel(), virtualNameIconPNG))
}

type virtualFileNode struct {
	fusefs.Inode
	root     *fsRoot
	ino      uint64
	directIO bool
	content  func() []byte
}

var (
	_ fusefs.InodeEmbedder = (*virtualFileNode)(nil)
	_ fusefs.NodeGetattrer = (*virtualFileNode)(nil)
	_ fusefs.NodeOpener    = (*virtualFileNode)(nil)
)

func (v *virtualFileNode) fillAttr(attr *fuse.Attr, size int) {
	now := time.Now().UTC()
	attr.Ino = v.ino
	attr.Uid = v.root.uid
	attr.Gid = v.root.gid
	attr.Mode = syscall.S_IFREG | 0o444
	attr.Nlink = 1
	attr.Size = uint64(size)
	attr.Blksize = statfsBlockSize
	attr.Blocks = (attr.Size + statfsBlockSize - 1) / statfsBlockSize * 8
	ts := uint64(max(now.Unix(), 0))
	attr.Atime, attr.Mtime, attr.Ctime = ts, ts, ts
}

func (v *virtualFileNode) Getattr(_ context.Context, _ fusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	data := v.content()
	v.fillAttr(&out.Attr, len(data))
	return 0
}

func (v *virtualFileNode) Open(_ context.Context, flags uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	if (flags & (syscall.O_WRONLY | syscall.O_RDWR | syscall.O_TRUNC | syscall.O_APPEND)) != 0 {
		return nil, 0, syscall.EACCES
	}
	var openFlags uint32
	if v.directIO {
		openFlags = fuse.FOPEN_DIRECT_IO
	}
	return &virtualFileHandle{node: v, data: v.content()}, openFlags, 0
}

type virtualFileHandle struct {
	node *virtualFileNode
	data []byte
}

var (
	_ fusefs.FileReader    = (*virtualFileHandle)(nil)
	_ fusefs.FileGetattrer = (*virtualFileHandle)(nil)
)

func (h *virtualFileHandle) Read(_ context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if off < 0 || off >= int64(len(h.data)) {
		return fuse.ReadResultData(nil), 0
	}
	end := min(off+int64(len(dest)), int64(len(h.data)))
	return fuse.ReadResultData(h.data[off:end]), 0
}

func (h *virtualFileHandle) Getattr(_ context.Context, out *fuse.AttrOut) syscall.Errno {
	h.node.fillAttr(&out.Attr, len(h.data))
	return 0
}

func (n *odNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		ino, errno := n.lookup(ctx, name, out)
		p.RecordFUSE("Lookup", time.Since(start), errno)
		return ino, errno
	}
	return n.lookup(ctx, name, out)
}

func (n *odNode) lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if !n.isDir {
		return nil, syscall.ENOTDIR
	}
	if n.ino == 1 && n.root.isRootVirtualFile(name) {
		var vn *virtualFileNode
		if strings.EqualFold(name, virtualNameXDGVolumeInfo) {
			vn = &virtualFileNode{
				root:     n.root,
				ino:      virtualInoXDGVolumeInfo,
				directIO: true,
				content:  n.root.xdgVolumeInfoBytes,
			}
		} else {
			vn = &virtualFileNode{
				root:    n.root,
				ino:     virtualInoIconPNG,
				content: func() []byte { return webui.IconPNG },
			}
		}
		vn.fillAttr(&out.Attr, len(vn.content()))
		if vn.directIO {
			out.SetAttrTimeout(0)
			out.SetEntryTimeout(0)
		}
		return n.NewInode(ctx, vn, fusefs.StableAttr{Mode: syscall.S_IFREG, Ino: vn.ino}), 0
	}
	reqCtx := n.root.mountContext()
	entry, isSymlink, err := n.resolveChildEntry(reqCtx, name)
	if err != nil {
		return nil, toErrno(err)
	}
	child := n.root.newNodeWithKind(entry.ItemID, entry.Path, entry.IsDir, isSymlink, entry.Kind(), entry.Size, entry.ModTime)
	liveSz, liveMt := child.liveSizeAndModTime(entry.Size, entry.ModTime)
	child.fillAttrWithPath(&out.Attr, entry.Path, liveSz, liveMt)
	stableMode := fuseFileTypeForKind(entry.IsDir, isSymlink, entry.Kind())
	return child.ensureInode(ctx, n, fusefs.StableAttr{Mode: stableMode, Ino: child.ino}), 0
}

func (n *odNode) Opendir(ctx context.Context) syscall.Errno {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := n.opendir(ctx)
		p.RecordFUSE("Opendir", time.Since(start), errno)
		return errno
	}
	return n.opendir(ctx)
}

func (n *odNode) opendir(_ context.Context) syscall.Errno {
	if !n.isDir {
		return syscall.ENOTDIR
	}
	return 0
}

type odDirHandle struct {
	node *odNode
	ds   fusefs.DirStream
}

var (
	_ fusefs.FileReaddirenter = (*odDirHandle)(nil)
	_ fusefs.FileSeekdirer    = (*odDirHandle)(nil)
	_ fusefs.FileReleasedirer = (*odDirHandle)(nil)
)

func (h *odDirHandle) ensureStream(ctx context.Context) syscall.Errno {
	if h.ds != nil {
		return 0
	}
	ds, errno := h.node.Readdir(ctx)
	if errno != 0 {
		return errno
	}
	h.ds = ds
	return 0
}

func (h *odDirHandle) Readdirent(ctx context.Context) (*fuse.DirEntry, syscall.Errno) {
	if errno := h.ensureStream(ctx); errno != 0 {
		return nil, errno
	}
	if !h.ds.HasNext() {
		return nil, 0
	}
	e, errno := h.ds.Next()
	return &e, errno
}

func (h *odDirHandle) Seekdir(ctx context.Context, off uint64) syscall.Errno {
	if errno := h.ensureStream(ctx); errno != 0 {
		return errno
	}
	if sd, ok := h.ds.(fusefs.FileSeekdirer); ok {
		return sd.Seekdir(ctx, off)
	}
	return 0
}

func (h *odDirHandle) Releasedir(_ context.Context, _ uint32) {
	if h.ds != nil {
		h.ds.Close()
		h.ds = nil
	}
}

func (n *odNode) OpendirHandle(ctx context.Context, _ uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := n.opendir(ctx)
		p.RecordFUSE("Opendir", time.Since(start), errno)
		if errno != 0 {
			return nil, 0, errno
		}
		return &odDirHandle{node: n}, fuse.FOPEN_KEEP_CACHE | fuse.FOPEN_CACHE_DIR, 0
	}
	if errno := n.opendir(ctx); errno != 0 {
		return nil, 0, errno
	}
	return &odDirHandle{node: n}, fuse.FOPEN_KEEP_CACHE | fuse.FOPEN_CACHE_DIR, 0
}

func (n *odNode) Readdir(ctx context.Context) (fusefs.DirStream, syscall.Errno) {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		ds, errno := n.readdir(ctx)
		p.RecordFUSE("Readdir", time.Since(start), errno)
		return ds, errno
	}
	return n.readdir(ctx)
}

func (n *odNode) readdir(ctx context.Context) (fusefs.DirStream, syscall.Errno) {
	if !n.isDir {
		return nil, syscall.ENOTDIR
	}
	reqCtx := n.root.mountContext()
	dirPath := n.resolveLivePath()
	if n.root.pfs.IsOnline() && !n.root.pfs.IsBootstrapped() {
		if _, err := n.root.pfs.EnsureDirListed(reqCtx, dirPath); err != nil && !errors.Is(err, fs.ErrorDirNotFound) {
			return nil, toErrno(err)
		}
	}

	children, err := n.root.pfs.Store().ListChildrenWithBlobs(reqCtx, dirPath, fs.LinkSuffix)
	if err != nil {
		return nil, toErrno(err)
	}

	out := make([]fuse.DirEntry, 0, len(children))
	seen := make(map[string]struct{}, len(children))
	for _, c := range children {
		if pinfs.IsPermMetaName(c.Name) {
			continue
		}
		if dirPath == "" && n.root.isRootVirtualFile(c.Name) {
			continue
		}
		displayName := c.Name
		isSymlink := false
		if !c.IsDir {
			if stripped, ok := strings.CutSuffix(displayName, fs.LinkSuffix); ok {
				if stripped == "" || stripped == "." || stripped == ".." {
					continue
				}
				displayName = stripped
				isSymlink = true
			}
		}
		if _, dup := seen[displayName]; dup {
			continue
		}
		seen[displayName] = struct{}{}
		out = append(out, fuse.DirEntry{
			Name: displayName,
			Mode: fuseFileTypeForKind(c.IsDir, isSymlink, c.Kind()),
			Ino:  n.root.inodeNumberForKind(c.ItemID, c.Path, c.Kind()),
		})
	}
	return fusefs.NewListDirStream(out), 0
}

func (n *odNode) Open(ctx context.Context, flags uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		fh, outFlags, errno := n.open(ctx, flags)
		p.RecordFUSE("Open", time.Since(start), errno)
		return fh, outFlags, errno
	}
	return n.open(ctx, flags)
}

func (n *odNode) open(ctx context.Context, flags uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	if n.isDir {
		return nil, 0, syscall.EISDIR
	}
	reqCtx := n.root.mountContext()
	itemID := n.getItemID()

	var (
		entry *metadb.Entry
		blob  *metadb.BlobRecord
		err   error
	)
	if itemID != "" {
		entry, blob, err = n.root.pfs.GetEntryWithBlobByID(reqCtx, itemID)
	}
	// Check if this node was displaced (e.g. by os.replace) between Lookup and Open.
	// Never mutate n's itemID when displaced so concurrent handles keep their own inode identity.
	livePath := n.resolveLivePath()
	displaced := false
	if entry == nil || err != nil {
		cur, gErr := n.root.pfs.Store().GetByPath(reqCtx, livePath)
		if gErr != nil {
			return nil, 0, toErrno(gErr)
		}
		entry, blob, err = n.root.pfs.GetEntryWithBlobByID(reqCtx, cur.ItemID)
		if err != nil {
			return nil, 0, toErrno(err)
		}
		displaced = true
	} else {
		n.updateSnapshot(entry.Path, entry.Size, entry.ModTime)
	}

	// Check if this is a giant unpinned read-only cloud file (> 256 MiB) that should stream via Range requests.
	if n.root.pfs.ShouldStreamLargeUncachedWithBlob(reqCtx, *entry, blob, int(flags)) {
		if !n.root.pfs.IsOnline() {
			return nil, 0, syscall.ENETUNREACH
		}
		return newRemoteStreamHandle(n.root, *entry), 0, 0
	}

	writable := (flags & (syscall.O_WRONLY | syscall.O_RDWR | syscall.O_APPEND | syscall.O_TRUNC | syscall.O_CREAT)) != 0
	if !writable {
		cacheH, err := n.root.pfs.TryOpenCachedReadOnlyWithEntry(reqCtx, entry, blob)
		if errors.Is(err, blobcache.ErrNotCached) || errors.Is(err, fs.ErrorObjectNotFound) {
			for range 8 {
				isLocalOrPending := pinfs.IsLocalEntry(*entry) || strings.HasPrefix(entry.ItemID, blobcache.PendingItemPrefix)
				if blob == nil && !isLocalOrPending {
					break
				}
				// The blob or itemID may have been displaced concurrently by an os.replace
				// or rebind of this path; re-resolve atomically via GetEntryWithBlobByID.
				cur, gErr := n.root.pfs.Store().GetByPath(reqCtx, livePath)
				if gErr != nil || cur == nil {
					break
				}
				curEntry, curBlob, jErr := n.root.pfs.GetEntryWithBlobByID(reqCtx, cur.ItemID)
				if jErr != nil || curEntry == nil {
					continue
				}
				curLocalOrPending := pinfs.IsLocalEntry(*curEntry) || strings.HasPrefix(curEntry.ItemID, blobcache.PendingItemPrefix)
				if curEntry.ItemID == entry.ItemID && curBlob == nil && !curLocalOrPending {
					break
				}
				if curEntry.ItemID != entry.ItemID {
					displaced = true
				}
				entry = curEntry
				blob = curBlob
				cacheH, err = n.root.pfs.TryOpenCachedReadOnlyWithEntry(reqCtx, entry, blob)
				if !errors.Is(err, blobcache.ErrNotCached) && !errors.Is(err, fs.ErrorObjectNotFound) {
					break
				}
			}
			if errors.Is(err, blobcache.ErrNotCached) {
				if pinfs.IsLocalEntry(*entry) || strings.HasPrefix(entry.ItemID, blobcache.PendingItemPrefix) {
					return nil, 0, syscall.ENOENT
				}
				outFlags := uint32(fuse.FOPEN_NOFLUSH)
				if !displaced {
					outFlags |= fuse.FOPEN_KEEP_CACHE
				}
				return newLazyHydrateBlobHandle(n, entry.ItemID, entry.Path), outFlags, 0
			}
		}
		if err != nil {
			return nil, 0, toErrno(err)
		}
		outFlags := uint32(fuse.FOPEN_NOFLUSH)
		if !displaced {
			outFlags |= fuse.FOPEN_KEEP_CACHE
		}
		return newLocalBlobHandle(n, cacheH, entry.ItemID, entry.Path), outFlags, 0
	}

	cacheH, fresh, err := n.root.pfs.OpenLocalFDLazyWithEntry(reqCtx, entry, blob, int(flags))
	if err != nil {
		return nil, 0, toErrno(err)
	}
	if !displaced && fresh != entry {
		n.updateSnapshot(fresh.Path, fresh.Size, fresh.ModTime)
	}

	if cacheH.Writable() {
		n.addOpenWriter()
	}
	fh := newLocalBlobHandle(n, cacheH, fresh.ItemID, fresh.Path)
	if (flags & syscall.O_TRUNC) != 0 {
		fh.didWrite.Store(true)
		fh.lastWriteSeq.Store(n.noteLocalTruncate(0))
	}
	openFlags := uint32(0)
	if !displaced {
		openFlags = fuse.FOPEN_KEEP_CACHE
	}
	if !cacheH.Writable() && (flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_TRUNC|syscall.O_APPEND)) == 0 {
		openFlags |= fuse.FOPEN_NOFLUSH
	}
	return fh, openFlags, 0
}

func callerFromContext(ctx context.Context) (uid uint32, gid uint32, ok bool) {
	if c, found := fuse.FromContext(ctx); found && c != nil {
		return c.Uid, c.Gid, true
	}
	return 0, 0, false
}

func (n *odNode) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, fusefs.FileHandle, uint32, syscall.Errno) {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		ino, fh, outFlags, errno := n.create(ctx, name, flags, mode, out)
		p.RecordFUSE("Create", time.Since(start), errno)
		return ino, fh, outFlags, errno
	}
	return n.create(ctx, name, flags, mode, out)
}

func (n *odNode) create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, fusefs.FileHandle, uint32, syscall.Errno) {
	if !n.isDir {
		return nil, nil, 0, syscall.ENOTDIR
	}
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return nil, nil, 0, syscall.EINVAL
	}
	if pinfs.IsPermMetaName(name) || (n.ino == 1 && n.root.isRootVirtualFile(name)) {
		return nil, nil, 0, syscall.EPERM
	}

	reqCtx := n.root.requestCtx(ctx)
	dirPath := n.resolveLivePath()
	childPath := joinRel(dirPath, name)

	_, _, preErr := n.resolveChildEntry(reqCtx, name)
	existedBefore := preErr == nil
	if existedBefore && (flags&syscall.O_EXCL) != 0 {
		return nil, nil, 0, syscall.EEXIST
	}

	openFlags := int(flags) | os.O_RDWR
	cacheH, fresh, created, err := n.root.pfs.CreateAndOpenLocalFD(reqCtx, childPath, openFlags, time.Now().UTC())
	if err != nil {
		return nil, nil, 0, toErrno(err)
	}
	if created || !existedBefore {
		callerUID, callerGID, hasCaller := callerFromContext(reqCtx)
		if updated, pErr := n.root.pfs.ApplyInitialPermissions(reqCtx, fresh, mode, true, callerUID, callerGID, hasCaller); pErr == nil && updated != nil {
			fresh = updated
		}
	}

	child := n.root.newNode(fresh.ItemID, fresh.Path, false, false, fresh.Size, fresh.ModTime)
	child.addOpenWriter()
	child.fillAttrWithPath(&out.Attr, fresh.Path, fresh.Size, fresh.ModTime)

	inode := child.ensureInode(ctx, n, fusefs.StableAttr{Mode: syscall.S_IFREG, Ino: child.ino})
	fh := newLocalBlobHandle(child, cacheH, fresh.ItemID, fresh.Path)
	return inode, fh, fuse.FOPEN_KEEP_CACHE, 0
}

func (n *odNode) Mknod(ctx context.Context, name string, mode uint32, rdev uint32, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		ino, errno := n.mknod(ctx, name, mode, rdev, out)
		p.RecordFUSE("Mknod", time.Since(start), errno)
		return ino, errno
	}
	return n.mknod(ctx, name, mode, rdev, out)
}

func (n *odNode) mknod(ctx context.Context, name string, mode uint32, rdev uint32, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if !n.isDir {
		return nil, syscall.ENOTDIR
	}
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return nil, syscall.EINVAL
	}
	if pinfs.IsPermMetaName(name) || (n.ino == 1 && n.root.isRootVirtualFile(name)) {
		return nil, syscall.EPERM
	}
	if rdev != 0 {
		return nil, syscall.EPERM
	}

	switch mode & syscall.S_IFMT {
	case 0, syscall.S_IFREG:
		inode, fh, _, errno := n.create(ctx, name, uint32(os.O_CREATE|os.O_WRONLY), mode, out)
		if errno != 0 {
			return nil, errno
		}
		if rel, ok := fh.(*localBlobHandle); ok {
			_ = rel.release(ctx)
		} else if rel, ok := fh.(fusefs.FileReleaser); ok {
			_ = rel.Release(ctx)
		}
		return inode, 0

	case syscall.S_IFIFO:
		reqCtx := n.root.requestCtx(ctx)
		dirPath := n.resolveLivePath()
		childPath := joinRel(dirPath, name)
		if _, _, preErr := n.resolveChildEntry(reqCtx, name); preErr == nil {
			return nil, syscall.EEXIST
		}
		now := time.Now().UTC()
		cacheH, fresh, _, err := n.root.pfs.CreateAndOpenLocalFD(reqCtx, childPath, os.O_CREATE|os.O_RDWR|os.O_EXCL, now)
		if err != nil {
			return nil, toErrno(err)
		}
		_ = cacheH.Close()
		n.root.pfs.OnWriterClosed(reqCtx, fresh.ItemID, 0, now)
		callerUID, callerGID, hasCaller := callerFromContext(reqCtx)
		if updated, pErr := n.root.pfs.ApplyInitialPermissions(reqCtx, fresh, mode, true, callerUID, callerGID, hasCaller); pErr == nil && updated != nil {
			fresh = updated
		}
		updated, kErr := n.root.pfs.MarkSpecialKind(reqCtx, fresh.ItemID, metadb.KindFIFO)
		if kErr != nil {
			return nil, toErrno(kErr)
		}
		if updated != nil {
			fresh = updated
		}
		child := n.root.newNodeWithKind(fresh.ItemID, fresh.Path, false, false, metadb.KindFIFO, 0, fresh.ModTime)
		child.fillAttrWithPath(&out.Attr, fresh.Path, 0, fresh.ModTime)
		return child.ensureInode(ctx, n, fusefs.StableAttr{Mode: syscall.S_IFIFO, Ino: child.ino}), 0

	case syscall.S_IFSOCK:
		reqCtx := n.root.requestCtx(ctx)
		dirPath := n.resolveLivePath()
		childPath := joinRel(dirPath, name)
		if _, _, preErr := n.resolveChildEntry(reqCtx, name); preErr == nil {
			return nil, syscall.EEXIST
		}
		callerUID, callerGID, hasCaller := callerFromContext(reqCtx)
		fresh, err := n.root.pfs.CreateLocalSocket(reqCtx, childPath, mode, callerUID, callerGID, hasCaller)
		if err != nil {
			return nil, toErrno(err)
		}
		child := n.root.newNodeWithKind(fresh.ItemID, fresh.Path, false, false, metadb.KindSocket, 0, fresh.ModTime)
		child.fillAttrWithPath(&out.Attr, fresh.Path, 0, fresh.ModTime)
		return child.ensureInode(ctx, n, fusefs.StableAttr{Mode: syscall.S_IFSOCK, Ino: child.ino}), 0

	default:
		return nil, syscall.EPERM
	}
}

func (n *odNode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		ino, errno := n.mkdir(ctx, name, mode, out)
		p.RecordFUSE("Mkdir", time.Since(start), errno)
		return ino, errno
	}
	return n.mkdir(ctx, name, mode, out)
}

func (n *odNode) mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if !n.isDir {
		return nil, syscall.ENOTDIR
	}
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return nil, syscall.EINVAL
	}
	if pinfs.IsPermMetaName(name) || (n.ino == 1 && n.root.isRootVirtualFile(name)) {
		return nil, syscall.EPERM
	}
	reqCtx := n.root.requestCtx(ctx)
	if _, _, err := n.resolveChildEntry(reqCtx, name); err == nil {
		return nil, syscall.EEXIST
	}

	childPath := joinRel(n.resolveLivePath(), name)
	entry, err := n.root.pfs.MkdirLocal(reqCtx, childPath)
	if err != nil {
		return nil, toErrno(err)
	}
	callerUID, callerGID, hasCaller := callerFromContext(reqCtx)
	if updated, pErr := n.root.pfs.ApplyInitialPermissions(reqCtx, entry, mode, true, callerUID, callerGID, hasCaller); pErr == nil && updated != nil {
		entry = updated
	}
	child := n.root.newNode(entry.ItemID, entry.Path, true, false, 0, entry.ModTime)
	child.fillAttrWithPath(&out.Attr, entry.Path, 0, entry.ModTime)
	return child.ensureInode(ctx, n, fusefs.StableAttr{Mode: syscall.S_IFDIR, Ino: child.ino}), 0
}

func (n *odNode) Unlink(ctx context.Context, name string) syscall.Errno {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := n.unlink(ctx, name)
		p.RecordFUSE("Unlink", time.Since(start), errno)
		return errno
	}
	return n.unlink(ctx, name)
}

func (n *odNode) unlink(ctx context.Context, name string) syscall.Errno {
	if !n.isDir {
		return syscall.ENOTDIR
	}
	if n.ino == 1 && n.root.isRootVirtualFile(name) {
		return syscall.EPERM
	}
	reqCtx := n.root.mountContext()
	entry, _, err := n.resolveChildEntry(reqCtx, name)
	if err != nil {
		return toErrno(err)
	}
	if entry.IsDir {
		return syscall.EISDIR
	}
	if err := n.root.pfs.RemoveEntryAsync(reqCtx, entry.ItemID); err != nil {
		return toErrno(err)
	}
	return 0
}

func (n *odNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := n.rmdir(ctx, name)
		p.RecordFUSE("Rmdir", time.Since(start), errno)
		return errno
	}
	return n.rmdir(ctx, name)
}

func (n *odNode) rmdir(ctx context.Context, name string) syscall.Errno {
	if !n.isDir {
		return syscall.ENOTDIR
	}
	if n.ino == 1 && n.root.isRootVirtualFile(name) {
		return syscall.EPERM
	}
	reqCtx := n.root.mountContext()
	entry, _, err := n.resolveChildEntry(reqCtx, name)
	if err != nil {
		return toErrno(err)
	}
	if !entry.IsDir {
		return syscall.ENOTDIR
	}
	if err := n.root.pfs.RemoveEntryAsync(reqCtx, entry.ItemID); err != nil {
		return toErrno(err)
	}
	return 0
}

const (
	linuxRenameNoreplace = 1 << 0
	linuxRenameExchange  = 1 << 1
)

func (n *odNode) Rename(ctx context.Context, oldName string, newParent fusefs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := n.rename(ctx, oldName, newParent, newName, flags)
		p.RecordFUSE("Rename", time.Since(start), errno)
		return errno
	}
	return n.rename(ctx, oldName, newParent, newName, flags)
}

func (n *odNode) rename(ctx context.Context, oldName string, newParent fusefs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if !n.isDir {
		return syscall.ENOTDIR
	}
	if (flags & linuxRenameExchange) != 0 {
		return syscall.ENOSYS
	}
	dstParent, ok := newParent.(*odNode)
	if !ok || !dstParent.isDir {
		return syscall.ENOTDIR
	}
	if newName == "" || newName == "." || newName == ".." || strings.ContainsRune(newName, '/') {
		return syscall.EINVAL
	}
	if pinfs.IsPermMetaName(oldName) || pinfs.IsPermMetaName(newName) {
		return syscall.EPERM
	}
	if (n.ino == 1 && n.root.isRootVirtualFile(oldName)) || (dstParent.ino == 1 && dstParent.root.isRootVirtualFile(newName)) {
		return syscall.EPERM
	}

	reqCtx := n.root.mountContext()
	srcEntry, srcIsSymlink, err := n.resolveChildEntry(reqCtx, oldName)
	if err != nil {
		return toErrno(err)
	}

	if dstExisting, _, dErr := dstParent.resolveChildEntry(reqCtx, newName); dErr == nil {
		if (flags & linuxRenameNoreplace) != 0 {
			return syscall.EEXIST
		}
		// If overwriting a symlink with a regular file (or vice versa), remove the displaced entry first.
		dstPathPlain := joinRel(dstParent.resolveLivePath(), newName)
		expectedDstPath := dstPathPlain
		if srcIsSymlink {
			expectedDstPath += fs.LinkSuffix
		}
		if !strings.EqualFold(dstExisting.Path, expectedDstPath) {
			if dstExisting.IsDir {
				return syscall.EISDIR
			}
			if rErr := n.root.pfs.RemoveEntryAsync(reqCtx, dstExisting.ItemID); rErr != nil {
				return toErrno(rErr)
			}
		}
	}

	dstPath := joinRel(dstParent.resolveLivePath(), newName)
	if srcIsSymlink {
		dstPath += fs.LinkSuffix
	}

	moved, err := n.root.pfs.RenameEntryAsync(reqCtx, srcEntry.Path, dstPath)
	if err != nil {
		return toErrno(err)
	}

	if liveNode := n.root.getNodeByID(moved.ItemID); liveNode != nil {
		liveNode.updateSnapshot(moved.Path, moved.Size, moved.ModTime)
	}
	return 0
}

func (n *odNode) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		ino, errno := n.symlink(ctx, target, name, out)
		p.RecordFUSE("Symlink", time.Since(start), errno)
		return ino, errno
	}
	return n.symlink(ctx, target, name, out)
}

func (n *odNode) symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if !n.isDir {
		return nil, syscall.ENOTDIR
	}
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return nil, syscall.EINVAL
	}
	if pinfs.IsPermMetaName(name) || (n.ino == 1 && n.root.isRootVirtualFile(name)) {
		return nil, syscall.EPERM
	}
	reqCtx := n.root.requestCtx(ctx)
	if _, _, err := n.resolveChildEntry(reqCtx, name); err == nil {
		return nil, syscall.EEXIST
	}

	linkRelPath := joinRel(n.resolveLivePath(), name) + fs.LinkSuffix
	now := time.Now().UTC()
	fh, entry, _, err := n.root.pfs.CreateAndOpenLocalFD(reqCtx, linkRelPath, os.O_RDWR|os.O_TRUNC, now)
	if err != nil {
		return nil, toErrno(err)
	}
	callerUID, callerGID, hasCaller := callerFromContext(reqCtx)
	if updated, pErr := n.root.pfs.ApplyInitialPermissions(reqCtx, entry, 0, false, callerUID, callerGID, hasCaller); pErr == nil && updated != nil {
		entry = updated
	}
	targetBytes := []byte(target)
	_, wErr := fh.WriteAt(targetBytes, 0)
	_ = fh.Close()
	if wErr != nil {
		return nil, toErrno(wErr)
	}
	n.root.pfs.OnWriterClosed(reqCtx, entry.ItemID, int64(len(targetBytes)), now)

	child := n.root.newNode(entry.ItemID, linkRelPath, false, true, int64(len(targetBytes)), now)
	child.fillAttrWithPath(&out.Attr, linkRelPath, int64(len(targetBytes)), now)
	return child.ensureInode(ctx, n, fusefs.StableAttr{Mode: syscall.S_IFLNK, Ino: child.ino}), 0
}

func (n *odNode) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	if p := n.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		data, errno := n.readlink(ctx)
		p.RecordFUSE("Readlink", time.Since(start), errno)
		return data, errno
	}
	return n.readlink(ctx)
}

func (n *odNode) readlink(ctx context.Context) ([]byte, syscall.Errno) {
	if !n.isSymlink {
		return nil, syscall.EINVAL
	}
	reqCtx := n.root.mountContext()
	if _, _, _, errno := n.refreshFromDB(reqCtx); errno != 0 {
		return nil, errno
	}
	fh, _, err := n.root.pfs.OpenLocalFD(reqCtx, n.getItemID(), os.O_RDONLY)
	if err != nil {
		return nil, toErrno(err)
	}
	data, rErr := io.ReadAll(io.LimitReader(fh, 64*1024))
	_ = fh.Close()
	if rErr != nil {
		return nil, toErrno(rErr)
	}
	return bytes.TrimRight(data, "\r\n"), 0
}

// -----------------------------------------------------------------------------
// Direct OS-FD FileHandle (Zero-Copy Splice Reads + Lock-Free Pwrite + Kernel Locks)
// -----------------------------------------------------------------------------

// localBlobHandle wraps go-fuse's LoopbackFile as a named field (intentionally NOT
// embedded so CAP_SYS_ADMIN FOPEN_PASSTHROUGH never bypasses dirty-write tracking)
// and delegates Read (splice), Write (pwrite), flock/OFD fcntl locks, fsync,
// fallocate, and lseek directly to the host filesystem descriptor.
type localBlobHandle struct {
	node         *odNode
	cacheH       *blobcache.ReadHandle
	openItemID   string
	openPath     string
	fdMu         sync.Mutex
	lb           atomic.Pointer[fusefs.LoopbackFile]
	writable     bool
	didWrite     atomic.Bool
	lastWriteSeq atomic.Uint64
}

var (
	_ fusefs.FileHandle    = (*localBlobHandle)(nil)
	_ fusefs.FileReader    = (*localBlobHandle)(nil)
	_ fusefs.FileWriter    = (*localBlobHandle)(nil)
	_ fusefs.FileFlusher   = (*localBlobHandle)(nil)
	_ fusefs.FileFsyncer   = (*localBlobHandle)(nil)
	_ fusefs.FileReleaser  = (*localBlobHandle)(nil)
	_ fusefs.FileGetlker   = (*localBlobHandle)(nil)
	_ fusefs.FileSetlker   = (*localBlobHandle)(nil)
	_ fusefs.FileSetlkwer  = (*localBlobHandle)(nil)
	_ fusefs.FileLseeker   = (*localBlobHandle)(nil)
	_ fusefs.FileAllocater = (*localBlobHandle)(nil)
	_ fusefs.FileGetattrer = (*localBlobHandle)(nil)
	_ fusefs.FileSetattrer = (*localBlobHandle)(nil)
)

func newLocalBlobHandle(node *odNode, cacheH *blobcache.ReadHandle, openItemID, openPath string) *localBlobHandle {
	h := &localBlobHandle{
		node:       node,
		cacheH:     cacheH,
		openItemID: openItemID,
		openPath:   openPath,
		writable:   cacheH.Writable(),
	}
	if cacheH.File != nil {
		h.lb.Store(fusefs.NewLoopbackFileFromOS(cacheH.File))
	}
	return h
}

func newLazyHydrateBlobHandle(node *odNode, openItemID, openPath string) *localBlobHandle {
	return &localBlobHandle{
		node:       node,
		openItemID: openItemID,
		openPath:   openPath,
	}
}

func (h *localBlobHandle) ensureLB(ctx context.Context) (*fusefs.LoopbackFile, syscall.Errno) {
	if lb := h.lb.Load(); lb != nil {
		return lb, 0
	}
	h.fdMu.Lock()
	defer h.fdMu.Unlock()
	if lb := h.lb.Load(); lb != nil {
		return lb, 0
	}
	if h.cacheH == nil {
		reqCtx := h.node.root.requestCtx(ctx)
		itemID := h.openItemID
		if itemID == "" {
			itemID = h.node.getItemID()
		}
		cacheH, fresh, err := h.node.root.pfs.OpenLocalFD(reqCtx, itemID, os.O_RDONLY)
		if errors.Is(err, metadb.ErrNotFound) && h.openPath != "" {
			if cur, gErr := h.node.root.pfs.Store().GetByPath(reqCtx, h.openPath); gErr == nil && cur != nil {
				h.openItemID = cur.ItemID
				cacheH, fresh, err = h.node.root.pfs.OpenLocalFD(reqCtx, cur.ItemID, os.O_RDONLY)
			}
		}
		if err != nil {
			return nil, toErrno(err)
		}
		if fresh != nil && fresh.ItemID == h.node.getItemID() {
			h.node.updateSnapshot(fresh.Path, fresh.Size, fresh.ModTime)
		}
		f := cacheH.File
		if f == nil {
			f, err = cacheH.MaterializeOSFile()
			if err != nil {
				cacheH.ReleaseTracking()
				return nil, toErrno(err)
			}
		}
		h.cacheH = cacheH
		lb := fusefs.NewLoopbackFileFromOS(f)
		h.lb.Store(lb)
		return lb, 0
	}
	f, err := h.cacheH.MaterializeOSFile()
	if err != nil {
		return nil, toErrno(err)
	}
	lb := fusefs.NewLoopbackFileFromOS(f)
	h.lb.Store(lb)
	return lb, 0
}

func (h *localBlobHandle) Read(ctx context.Context, buf []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		lb, errno := h.ensureLB(ctx)
		if errno != 0 {
			p.RecordFUSE("Handle.Read", time.Since(start), errno)
			return nil, errno
		}
		res, rErrno := lb.Read(ctx, buf, off)
		p.RecordFUSE("Handle.Read", time.Since(start), rErrno)
		return res, rErrno
	}
	lb, errno := h.ensureLB(ctx)
	if errno != 0 {
		return nil, errno
	}
	return lb.Read(ctx, buf, off)
}

func (h *localBlobHandle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		n, errno := h.write(ctx, data, off)
		p.RecordFUSE("Handle.Write", time.Since(start), errno)
		return n, errno
	}
	return h.write(ctx, data, off)
}

func (h *localBlobHandle) write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if !h.writable {
		return 0, syscall.EBADF
	}
	lb := h.lb.Load()
	if lb == nil {
		return 0, syscall.EBADF
	}
	n, errno := lb.Write(ctx, data, off)
	if n > 0 {
		h.didWrite.Store(true)
		h.lastWriteSeq.Store(h.node.noteLocalWrite(off + int64(n)))
	}
	return n, errno
}

func (h *localBlobHandle) Flush(ctx context.Context) syscall.Errno {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := h.flush(ctx)
		p.RecordFUSE("Handle.Flush", time.Since(start), errno)
		return errno
	}
	return h.flush(ctx)
}

func (h *localBlobHandle) flush(ctx context.Context) syscall.Errno {
	reqCtx := h.node.root.mountContext()
	lb := h.lb.Load()
	if !h.writable {
		if lb != nil {
			return lb.Flush(reqCtx)
		}
		return 0
	}
	if lb == nil {
		return 0
	}
	errno := lb.Flush(reqCtx)
	if h.didWrite.Load() && h.cacheH.File != nil {
		if st, err := h.cacheH.File.Stat(); err == nil {
			h.node.onWriterFlushed(reqCtx, st.Size(), h.lastWriteSeq.Load())
		}
	}
	return errno
}

func (h *localBlobHandle) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	if !h.writable && h.lb.Load() == nil {
		return 0
	}
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		lb, errno := h.ensureLB(ctx)
		if errno != 0 {
			p.RecordFUSE("Handle.Fsync", time.Since(start), errno)
			return errno
		}
		fErrno := lb.Fsync(ctx, flags)
		p.RecordFUSE("Handle.Fsync", time.Since(start), fErrno)
		return fErrno
	}
	lb, errno := h.ensureLB(ctx)
	if errno != 0 {
		return errno
	}
	return lb.Fsync(ctx, flags)
}

func (h *localBlobHandle) Getlk(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32, out *fuse.FileLock) syscall.Errno {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		lb, errno := h.ensureLB(ctx)
		if errno != 0 {
			p.RecordFUSE("Handle.Getlk", time.Since(start), errno)
			return errno
		}
		lErrno := lb.Getlk(ctx, owner, lk, flags, out)
		p.RecordFUSE("Handle.Getlk", time.Since(start), lErrno)
		return lErrno
	}
	lb, errno := h.ensureLB(ctx)
	if errno != 0 {
		return errno
	}
	return lb.Getlk(ctx, owner, lk, flags, out)
}

func (h *localBlobHandle) Setlk(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		lb, errno := h.ensureLB(ctx)
		if errno != 0 {
			p.RecordFUSE("Handle.Setlk", time.Since(start), errno)
			return errno
		}
		lErrno := lb.Setlk(ctx, owner, lk, flags)
		p.RecordFUSE("Handle.Setlk", time.Since(start), lErrno)
		return lErrno
	}
	lb, errno := h.ensureLB(ctx)
	if errno != 0 {
		return errno
	}
	return lb.Setlk(ctx, owner, lk, flags)
}

func (h *localBlobHandle) Setlkw(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		lb, errno := h.ensureLB(ctx)
		if errno != 0 {
			p.RecordFUSE("Handle.Setlkw", time.Since(start), errno)
			return errno
		}
		lErrno := lb.Setlkw(ctx, owner, lk, flags)
		p.RecordFUSE("Handle.Setlkw", time.Since(start), lErrno)
		return lErrno
	}
	lb, errno := h.ensureLB(ctx)
	if errno != 0 {
		return errno
	}
	return lb.Setlkw(ctx, owner, lk, flags)
}

func (h *localBlobHandle) Lseek(ctx context.Context, off uint64, whence uint32) (uint64, syscall.Errno) {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		lb, errno := h.ensureLB(ctx)
		if errno != 0 {
			p.RecordFUSE("Handle.Lseek", time.Since(start), errno)
			return 0, errno
		}
		pos, lErrno := lb.Lseek(ctx, off, whence)
		p.RecordFUSE("Handle.Lseek", time.Since(start), lErrno)
		return pos, lErrno
	}
	lb, errno := h.ensureLB(ctx)
	if errno != 0 {
		return 0, errno
	}
	return lb.Lseek(ctx, off, whence)
}

func (h *localBlobHandle) Allocate(ctx context.Context, off uint64, sz uint64, mode uint32) syscall.Errno {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := h.allocate(ctx, off, sz, mode)
		p.RecordFUSE("Handle.Allocate", time.Since(start), errno)
		return errno
	}
	return h.allocate(ctx, off, sz, mode)
}

func (h *localBlobHandle) allocate(ctx context.Context, off uint64, sz uint64, mode uint32) syscall.Errno {
	if !h.writable {
		return syscall.EBADF
	}
	lb := h.lb.Load()
	if lb == nil {
		return syscall.EBADF
	}
	errno := lb.Allocate(ctx, off, sz, mode)
	if errno == 0 {
		h.didWrite.Store(true)
		h.lastWriteSeq.Store(h.node.noteLocalWrite(int64(off + sz)))
	}
	return errno
}

func (h *localBlobHandle) Getattr(ctx context.Context, out *fuse.AttrOut) syscall.Errno {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := h.getattr(ctx, out)
		p.RecordFUSE("Handle.Getattr", time.Since(start), errno)
		return errno
	}
	return h.getattr(ctx, out)
}

func (h *localBlobHandle) getattr(ctx context.Context, out *fuse.AttrOut) syscall.Errno {
	lb := h.lb.Load()
	if lb == nil {
		relPath, sz, mt, errno := h.node.refreshFromDB(ctx)
		if errno != 0 {
			return errno
		}
		h.node.fillAttrWithPath(&out.Attr, relPath, sz, mt)
		return 0
	}
	var raw fuse.AttrOut
	if errno := lb.Getattr(ctx, &raw); errno != 0 {
		return errno
	}
	// Use the backing OS FD's physical size (exact even mid-write), and the logical
	// OneDrive/SQLite/odNode modification timestamp rather than the opaque cache file's
	// download/staging creation time!
	relPath, _, mt, errno := h.node.refreshFromDB(ctx)
	if errno != 0 {
		relPath = h.node.resolveLivePath()
		mt = time.Unix(int64(raw.Mtime), int64(raw.Mtimensec)).UTC()
	}
	h.node.fillAttrWithPath(&out.Attr, relPath, int64(raw.Size), mt)
	return 0
}

func (h *localBlobHandle) Setattr(ctx context.Context, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := h.setattr(ctx, in, out)
		p.RecordFUSE("Handle.Setattr", time.Since(start), errno)
		return errno
	}
	return h.setattr(ctx, in, out)
}

func (h *localBlobHandle) setattr(ctx context.Context, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	reqCtx := h.node.root.requestCtx(ctx)
	_, hasSize := in.GetSize()
	_, hasMTime := in.GetMTime()
	_, hasMode := in.GetMode()
	_, hasUID := in.GetUID()
	_, hasGID := in.GetGID()
	if hasSize || hasMTime || hasMode || hasUID || hasGID {
		h.node.persistMu.Lock()
		if sz, ok := in.GetSize(); ok {
			if !h.writable {
				h.node.persistMu.Unlock()
				return syscall.EBADF
			}
			if err := h.cacheH.File.Truncate(int64(sz)); err != nil {
				h.node.persistMu.Unlock()
				return toErrno(err)
			}
			h.didWrite.Store(true)
			h.lastWriteSeq.Store(h.node.noteLocalTruncate(int64(sz)))
			h.node.root.pfs.FlushOpenWriterSize(reqCtx, h.node.getItemID(), int64(sz))
		}
		if mtime, ok := in.GetMTime(); ok {
			if lb := h.lb.Load(); lb != nil {
				var onlyTime fuse.SetAttrIn
				onlyTime.Valid = fuse.FATTR_MTIME | fuse.FATTR_ATIME
				onlyTime.Mtime = uint64(mtime.Unix())
				onlyTime.Mtimensec = uint32(max(mtime.Nanosecond(), 0))
				onlyTime.Atime = onlyTime.Mtime
				onlyTime.Atimensec = onlyTime.Mtimensec
				var dummy fuse.AttrOut
				if errno := lb.Setattr(reqCtx, &onlyTime, &dummy); errno != 0 {
					h.node.persistMu.Unlock()
					return errno
				}
			}
			if err := h.node.root.pfs.SetEntryModTime(reqCtx, h.node.getItemID(), mtime); err != nil {
				h.node.persistMu.Unlock()
				return toErrno(err)
			}
			h.node.noteExplicitMTime(mtime)
		}
		if hasMode || hasUID || hasGID {
			if errno := h.node.applyPermSetattrLocked(reqCtx, h.node.getItemID(), in); errno != 0 {
				h.node.persistMu.Unlock()
				return errno
			}
		}
		h.node.persistMu.Unlock()
	}
	return h.getattr(reqCtx, out)
}

func (h *localBlobHandle) Release(ctx context.Context) syscall.Errno {
	if p := h.node.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := h.release(ctx)
		p.RecordFUSE("Handle.Release", time.Since(start), errno)
		return errno
	}
	return h.release(ctx)
}

func (h *localBlobHandle) release(ctx context.Context) syscall.Errno {
	reqCtx := h.node.root.mountContext()
	h.fdMu.Lock()
	cacheH := h.cacheH
	h.cacheH = nil
	lb := h.lb.Swap(nil)
	h.fdMu.Unlock()

	var finalSize int64 = -1
	if h.writable && cacheH != nil && cacheH.File != nil {
		if st, err := cacheH.File.Stat(); err == nil {
			finalSize = st.Size()
		}
	}
	// LoopbackFile.Release closes the underlying *os.File; ReleaseTracking decrements
	// blobcache's active reader/writer refcounts without double-closing the descriptor.
	var errno syscall.Errno
	if lb != nil {
		errno = lb.Release(reqCtx)
	}
	if cacheH != nil {
		cacheH.ReleaseTracking()
	}
	if h.writable {
		h.node.onWriterReleased(finalSize, h.didWrite.Load(), h.lastWriteSeq.Load())
	}
	return errno
}

// -----------------------------------------------------------------------------
// Giant Unpinned Read-Only Cloud Stream Handle (> MaxAutoHydrateBytes)
// -----------------------------------------------------------------------------

type remoteStreamHandle struct {
	root   *fsRoot
	pfs    *pinfs.Fs
	entry  metadb.Entry
	mu     sync.Mutex
	rc     io.ReadCloser
	offset int64
}

var (
	_ fusefs.FileHandle   = (*remoteStreamHandle)(nil)
	_ fusefs.FileReader   = (*remoteStreamHandle)(nil)
	_ fusefs.FileReleaser = (*remoteStreamHandle)(nil)
)

func newRemoteStreamHandle(root *fsRoot, entry metadb.Entry) *remoteStreamHandle {
	return &remoteStreamHandle{root: root, pfs: root.pfs, entry: entry}
}

func (h *remoteStreamHandle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if p := h.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		res, errno := h.read(ctx, dest, off)
		p.RecordFUSE("RemoteStream.Read", time.Since(start), errno)
		return res, errno
	}
	return h.read(ctx, dest, off)
}

func (h *remoteStreamHandle) read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if off >= h.entry.Size {
		return fuse.ReadResultData(nil), 0
	}
	reqCtx := h.root.requestCtx(ctx)
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.rc != nil && off != h.offset {
		_ = h.rc.Close()
		h.rc = nil
	}
	if h.rc == nil {
		rc, err := h.pfs.OpenRemoteRangeStream(reqCtx, h.entry, off, -1)
		if err != nil {
			return nil, toErrno(err)
		}
		h.rc = rc
		h.offset = off
	}

	n, err := io.ReadFull(h.rc, dest)
	h.offset += int64(n)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		err = nil
	}
	if err != nil {
		_ = h.rc.Close()
		h.rc = nil
		return nil, toErrno(err)
	}
	return fuse.ReadResultData(dest[:n]), 0
}

func (h *remoteStreamHandle) Release(ctx context.Context) syscall.Errno {
	if p := h.root.prof; p != nil && p.Enabled() {
		start := time.Now()
		errno := h.release(ctx)
		p.RecordFUSE("RemoteStream.Release", time.Since(start), errno)
		return errno
	}
	return h.release(ctx)
}

func (h *remoteStreamHandle) release(_ context.Context) syscall.Errno {
	h.mu.Lock()
	if h.rc != nil {
		_ = h.rc.Close()
		h.rc = nil
	}
	h.mu.Unlock()
	return 0
}

// -----------------------------------------------------------------------------
// Helpers & POSIX Errno Translation
// -----------------------------------------------------------------------------

func joinRel(dirPath, leaf string) string {
	if dirPath == "" {
		return metadb.NormalizePath(leaf)
	}
	return metadb.NormalizePath(dirPath + "/" + leaf)
}

func toErrno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	switch {
	case errors.Is(err, metadb.ErrNotFound),
		errors.Is(err, fs.ErrorObjectNotFound),
		errors.Is(err, fs.ErrorDirNotFound),
		errors.Is(err, os.ErrNotExist):
		return syscall.ENOENT
	case errors.Is(err, fs.ErrorIsDir):
		return syscall.EISDIR
	case errors.Is(err, fs.ErrorIsFile):
		return syscall.ENOTDIR
	case errors.Is(err, fs.ErrorCantDirMove):
		return syscall.EXDEV
	case errors.Is(err, fs.ErrorDirectoryNotEmpty):
		return syscall.ENOTEMPTY
	case errors.Is(err, fs.ErrorDirExists), errors.Is(err, os.ErrExist):
		return syscall.EEXIST
	case errors.Is(err, os.ErrPermission):
		return syscall.EACCES
	case errors.Is(err, context.Canceled):
		return syscall.EINTR
	default:
		return fusefs.ToErrno(err)
	}
}
