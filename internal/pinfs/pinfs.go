package pinfs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rclone/rclone/backend/onedrive"
	_ "github.com/rclone/rclone/backend/onedrive" // ensures QuickXorHashType is registered
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/pkg/ipc"
)

const (
	// DefaultMaxAutoHydrateBytes (256 MiB) is the threshold up to which on-demand
	// reads automatically download and persist the full verified file into blobcache.
	// Larger unpinned read-only files stream directly via HTTP Range requests.
	DefaultMaxAutoHydrateBytes int64 = 256 * 1024 * 1024

	// DefaultDownloadPriorityGrace keeps new background uploads paused briefly after
	// an interactive download finishes so browsing folders with many files stays snappy.
	DefaultDownloadPriorityGrace = 2 * time.Second

	stateKeyAccountName = "account_name"
	stateKeyDriveQuota  = "drive_quota"
)

// DriveQuota holds the cached upstream cloud storage quota in bytes.
type DriveQuota struct {
	Total int64 `json:"total"`
	Used  int64 `json:"used"`
	Free  int64 `json:"free"`
}

// ErrLocalOnly indicates an entry exists only locally and is not synced to OneDrive.
var ErrLocalOnly = errors.New("pinfs: entry is local-only and not synced to OneDrive")

// WebURLResolver resolves the Microsoft 365 / OneDrive web URL for a synced drive item.
type WebURLResolver interface {
	FetchWebURL(ctx context.Context, remoteItemID string) (string, error)
}

// Config configures a pinfs.Fs coordinator instance.
type Config struct {
	Name                  string
	Root                  string
	Store                 metadb.Store
	Cache                 *blobcache.Manager
	Upstream              fs.Fs // May be nil at cold offline startup
	Online                bool
	Bootstrapped          bool          // True once metadb holds a complete tree snapshot
	MaxAutoHydrateBytes   int64         // 0 uses DefaultMaxAutoHydrateBytes
	DownloadPriorityGrace time.Duration // Grace period pausing new uploads after interactive downloads (0 = 2s, <0 = disabled)
	WriteBack             time.Duration // Delay before background upload of dirty files (0 = immediate in background/direct Put)
	DeleteDelay           time.Duration // Coalesce window for rm -rf tombstones (0 uses DefaultDeleteCoalesceDelay; <0 disables delay)
	UploadWorkers         int           // Concurrent file upload and pin hydration workers (0 uses DefaultUploadWorkers = 4)
	UploadStallTimeout    time.Duration // Abort & retry an upload if 0 bytes move for this duration (0 uses DefaultUploadStallTimeout = 90s)
	TrashRetention        time.Duration // Remote recycle-bin retention for trashed uncached items (0 = auto: 30d Personal, 93d Business)
	DefaultUID            uint32        // Baseline mount UID when HasExplicitIDs is true (defaults to os.Getuid())
	DefaultGID            uint32        // Baseline mount GID when HasExplicitIDs is true (defaults to os.Getgid())
	HasExplicitIDs        bool          // True when DefaultUID / DefaultGID were explicitly configured by daemon flags
	AllowOther            bool          // True when FUSE --allow-other multi-user UID exposure is enabled
	SyncRootFiles         bool          // When false (default), root-owned files/folders stay local-only and never upload
	Logger                *slog.Logger
	OnOnlineChange        func(online bool)
	OnTransferUpdate      func()
	OnUploadStall         func()
}

type uploadCancelReason int32

const (
	cancelReasonNone uploadCancelReason = iota
	cancelReasonDeletedOrMoved
	cancelReasonOffline
	cancelReasonStalled
	cancelReasonLocalWrite
)

type uploadTracker struct {
	itemID               string
	path                 string
	sessionGen           uint64
	startedAt            time.Time // monotonic baseline for suspend-safe idle timing
	totalBytes           atomic.Int64
	uploadedBytes        atomic.Int64
	lastActivityOffsetNs atomic.Int64 // int64(time.Since(startedAt))
	cancelReason         atomic.Int32
	cancel               context.CancelFunc
}

func (tr *uploadTracker) markActivity() {
	tr.lastActivityOffsetNs.Store(int64(time.Since(tr.startedAt)))
}

func (tr *uploadTracker) idleDuration() time.Duration {
	return time.Since(tr.startedAt) - time.Duration(tr.lastActivityOffsetNs.Load())
}

func (tr *uploadTracker) abort(reason uploadCancelReason) {
	tr.cancelReason.CompareAndSwap(int32(cancelReasonNone), int32(reason))
	if tr.cancel != nil {
		tr.cancel()
	}
}

// Fs coordinates local metadata (metadb), the opaque content cache (blobcache),
// background dirty-hash uploads, hierarchical folder tombstones, and the upstream OneDrive fs.Fs.
//
// Lock ordering (outer -> inner; leaf locks never acquire another pinfs lock):
//
//	moveCycleMu (outer; never acquired under any other pinfs lock)
//	queueMu -> schedMu (leaf)
//	mu (leaf), uploadMu (leaf), downloadMu (leaf), notifyMu (leaf), flightMu (leaf), permMu (leaf)
const (
	lazyListTTL     = 60 * time.Second
	lazyListTimeout = 30 * time.Second
)

type lazyListFlight struct {
	done    chan struct{}
	fetched bool
	err     error
}

type Fs struct {
	baseCtx             context.Context
	cancelWorker        context.CancelFunc
	workersWG           sync.WaitGroup
	name                string
	root                string
	store               metadb.Store
	cache               *blobcache.Manager
	features            *fs.Features
	maxAutoHydrateBytes int64
	writeBack           time.Duration
	deleteDelay         time.Duration
	uploadWorkers       int
	uploadStallTimeout  time.Duration
	logger              *slog.Logger
	onOnlineChange      func(online bool)
	onTransferUpdate    func()

	mu                        sync.RWMutex
	upstream                  fs.Fs
	downloadUpstream          fs.Fs
	online                    bool
	onlineGen                 atomic.Uint64
	lastStallReconnectGen     atomic.Uint64
	onlineCtx                 context.Context
	onlineCancel              context.CancelFunc
	bootstrapped              bool
	holdWriteback             bool
	holdWritebackCount        int
	onUploadStall             func()
	remoteRestorer            RemoteRestorer
	webURLResolver            WebURLResolver
	accountName               string
	driveQuota                DriveQuota
	hasDriveQuota             bool
	trashRetention            time.Duration
	hasExplicitTrashRetention bool

	startedAt             time.Time
	downloadPriorityGrace time.Duration
	interactiveDownloads  atomic.Int32
	downloadGraceUntilNs  atomic.Int64
	downloadResumeTimerMu sync.Mutex
	downloadResumeTimer   *time.Timer

	quotaMu          sync.Mutex
	quotaTimer       *time.Timer
	quotaExcludeID   string
	quotaShuttingDn  bool
	lastQuotaRunNs   atomic.Int64
	quotaCheckActive atomic.Bool

	// Lock order: permFlushMu -> permSyncMu (permSyncMu is never held across I/O).
	permFlushMu        sync.Mutex
	permSyncMu         sync.Mutex
	dirtyPermDirs      map[string]struct{}
	permSyncTimer      *time.Timer
	permSyncShuttingDn bool
	ignoreSnap         atomic.Pointer[ignoreSnapshot]

	pendingPinCacheGen atomic.Uint64
	pendingPinMu       sync.Mutex
	pendingPinValid    bool
	pendingPinIgnored  int
	pendingPinSnap     *ignoreSnapshot
	pendingPinGen      uint64

	notifyMu         sync.RWMutex
	notifyFuncs      []func(string, fs.EntryType)
	permSubtreeFuncs []func(string)
	rebindFuncs      []func(oldID, newID string)
	rebindAliases    map[string]string
	rebindOrder      []string

	flightMu    sync.Mutex
	flights     map[string]*sync.Mutex
	moveCycleMu sync.Mutex

	uploadMu          sync.RWMutex
	activeUploads     map[string]*uploadTracker       // key: itemID
	recentSelfUploads map[string]map[string]time.Time // key: itemID or lower path -> qxh -> recordedAt
	uploadDoneCond    *sync.Cond

	downloadMu      sync.RWMutex
	nextDownloadID  atomic.Uint64
	activeDownloads map[uint64]*downloadTracker

	flushRequests atomic.Int32
	structWakeCh  chan struct{}
	fileWakeCh    chan struct{}

	queueMu           sync.Mutex
	workDoneCond      *sync.Cond
	candidateQueue    []metadb.Entry
	candidateSet      map[string]struct{}
	inFlightFiles     map[string]struct{}
	dbCursorLower     string
	dirtyQueueGen     atomic.Uint64
	dbFullyScannedGen uint64 // guarded by queueMu
	structureBusy     bool
	lastSyncErr       error

	schedMu         sync.Mutex
	dirtyReadyAt    map[string]time.Time
	retryReadyAt    map[string]time.Time
	retryAttempts   map[string]int
	deleteReadyAt   time.Time
	fileWakeTimer   *time.Timer
	fileWakeAt      time.Time
	fileWakeGen     uint64
	fileWakeStopped bool
	fileTaskScans   atomic.Int64

	identities       *identityCache
	defaultUID       uint32
	defaultGID       uint32
	hasExplicitIDs   bool
	allowOther       bool
	syncRootFiles    bool
	processIsRoot    bool
	defaultOwnerName string
	defaultGroupName string

	rootOwnerCount  atomic.Int32
	permMu          sync.RWMutex
	permMap         map[string]permOverrideNode
	ownerMap        map[string]ownerOverrideNode
	permDirCount    map[string]int
	pendingDirPerms map[string]PermFile

	// Lock ordering: never nest lazyListMu with mu.
	lazyListMu      sync.Mutex
	lazyListedDirs  map[string]time.Time
	lazyListFlights map[string]*lazyListFlight
}

var (
	_ fs.Fs             = (*Fs)(nil)
	_ fs.Purger         = (*Fs)(nil)
	_ fs.Mover          = (*Fs)(nil)
	_ fs.DirMover       = (*Fs)(nil)
	_ fs.ChangeNotifier = (*Fs)(nil)
)

// New constructs a new pinfs.Fs instance. It performs zero network calls and is
// immediately ready for FUSE mounting before network connectivity exists.
func New(ctx context.Context, cfg Config) (*Fs, error) {
	if cfg.Store == nil {
		return nil, errors.New("pinfs: Store is required")
	}
	if cfg.Cache == nil {
		return nil, errors.New("pinfs: Cache is required")
	}
	name := sanitizeFsName(cfg.Name)
	if name == "" {
		name = "odmnt"
	}
	maxHydrate := cfg.MaxAutoHydrateBytes
	if maxHydrate <= 0 {
		maxHydrate = DefaultMaxAutoHydrateBytes
	}
	delDelay := cfg.DeleteDelay
	if delDelay == 0 {
		delDelay = DefaultDeleteCoalesceDelay
	} else if delDelay < 0 {
		delDelay = 0
	}
	wb := cfg.WriteBack
	if wb < 0 {
		wb = 0
	}
	workers := cfg.UploadWorkers
	if workers <= 0 {
		workers = DefaultUploadWorkers
	}
	stallTimeout := cfg.UploadStallTimeout
	if stallTimeout <= 0 {
		stallTimeout = DefaultUploadStallTimeout
	}
	trashRet := cfg.TrashRetention
	hasExplicitTrashRet := trashRet > 0
	if !hasExplicitTrashRet {
		trashRet = DefaultPersonalTrashRetention
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	if ctx == nil {
		ctx = context.Background()
	}
	workerCtx, cancelWorker := context.WithCancel(ctx)
	onlineCtx, onlineCancel := context.WithCancel(workerCtx)

	tok, _ := cfg.Store.GetDeltaToken(ctx)
	nextLink, _ := cfg.Store.GetState(ctx, metadb.StateKeyDeltaNextLink)
	bootstrapped := cfg.Bootstrapped || tok != ""
	if !bootstrapped && nextLink == "" {
		if children, cErr := cfg.Store.ListChildren(ctx, ""); cErr == nil && len(children) > 0 {
			bootstrapped = true
		}
	}
	acctName, _ := cfg.Store.GetState(ctx, stateKeyAccountName)
	acctName = sanitizeSingleLine(acctName)

	var (
		initQuota    DriveQuota
		hasInitQuota bool
	)
	if rawQuota, qErr := cfg.Store.GetState(ctx, stateKeyDriveQuota); qErr == nil && rawQuota != "" {
		var q DriveQuota
		if uErr := json.Unmarshal([]byte(rawQuota), &q); uErr == nil && q.Total > 0 {
			q.Used = max(0, q.Used)
			q.Free = max(0, q.Free)
			initQuota = q
			hasInitQuota = true
		}
	}

	dlGrace := cfg.DownloadPriorityGrace
	if dlGrace == 0 {
		dlGrace = DefaultDownloadPriorityGrace
	} else if dlGrace < 0 {
		dlGrace = 0
	}

	p := &Fs{
		baseCtx:                   workerCtx,
		cancelWorker:              cancelWorker,
		name:                      name,
		root:                      cfg.Root,
		store:                     cfg.Store,
		cache:                     cfg.Cache,
		maxAutoHydrateBytes:       maxHydrate,
		startedAt:                 time.Now(),
		downloadPriorityGrace:     dlGrace,
		writeBack:                 wb,
		deleteDelay:               delDelay,
		uploadWorkers:             workers,
		uploadStallTimeout:        stallTimeout,
		logger:                    logger,
		onOnlineChange:            cfg.OnOnlineChange,
		onTransferUpdate:          cfg.OnTransferUpdate,
		onUploadStall:             cfg.OnUploadStall,
		upstream:                  cfg.Upstream,
		online:                    cfg.Online && cfg.Upstream != nil,
		onlineCtx:                 onlineCtx,
		onlineCancel:              onlineCancel,
		bootstrapped:              bootstrapped,
		accountName:               acctName,
		driveQuota:                initQuota,
		hasDriveQuota:             hasInitQuota,
		trashRetention:            trashRet,
		hasExplicitTrashRetention: hasExplicitTrashRet,
		flights:                   make(map[string]*sync.Mutex),
		rebindAliases:             make(map[string]string),
		activeUploads:             make(map[string]*uploadTracker),
		recentSelfUploads:         make(map[string]map[string]time.Time),
		activeDownloads:           make(map[uint64]*downloadTracker),
		structWakeCh:              make(chan struct{}, 1),
		fileWakeCh:                make(chan struct{}, workers),
		candidateSet:              make(map[string]struct{}),
		inFlightFiles:             make(map[string]struct{}),
		dirtyReadyAt:              make(map[string]time.Time),
		retryReadyAt:              make(map[string]time.Time),
		retryAttempts:             make(map[string]int),
		dirtyPermDirs:             make(map[string]struct{}),
		lazyListedDirs:            make(map[string]time.Time),
		lazyListFlights:           make(map[string]*lazyListFlight),
	}
	p.uploadDoneCond = sync.NewCond(&p.uploadMu)
	p.workDoneCond = sync.NewCond(&p.queueMu)
	p.dirtyQueueGen.Store(1)
	p.onlineGen.Store(1)
	if !p.online {
		onlineCancel()
	}
	p.features = (&fs.Features{
		CaseInsensitive:         false,
		CanHaveEmptyDirectories: true,
	}).Fill(workerCtx, p)

	p.initPermissions(workerCtx, cfg)
	_ = p.ReloadIgnoreCache(workerCtx)
	p.cache.SetPinSkipFunc(p.IsIgnoredEntry)
	_, _ = p.PruneExpiredRemoteTrash(workerCtx)
	p.cache.SetQuotaScheduler(p.scheduleQuotaCheckForItem)
	p.startWorkers()
	if p.quotaCheckActive.CompareAndSwap(false, true) {
		p.launchQuotaCheck()
	}
	if p.online {
		p.TriggerSync()
	}
	return p, nil
}

// Shutdown stops the structure worker and all persistent file upload workers cleanly.
func (p *Fs) Shutdown() {
	p.quotaMu.Lock()
	p.quotaShuttingDn = true
	if p.quotaTimer != nil {
		p.quotaTimer.Stop()
		p.quotaTimer = nil
	}
	p.quotaMu.Unlock()

	p.downloadResumeTimerMu.Lock()
	if p.downloadResumeTimer != nil {
		p.downloadResumeTimer.Stop()
		p.downloadResumeTimer = nil
	}
	p.downloadResumeTimerMu.Unlock()

	p.permSyncMu.Lock()
	p.permSyncShuttingDn = true
	if p.permSyncTimer != nil {
		p.permSyncTimer.Stop()
		p.permSyncTimer = nil
	}
	p.permSyncMu.Unlock()
	_ = p.flushPendingPermDirs(context.Background())

	p.schedMu.Lock()
	p.fileWakeStopped = true
	p.fileWakeGen++
	p.fileWakeAt = time.Time{}
	if p.fileWakeTimer != nil {
		p.fileWakeTimer.Stop()
		p.fileWakeTimer = nil
	}
	p.schedMu.Unlock()

	p.cancelAllUploads(cancelReasonOffline)
	p.cancelWorker()
	p.broadcastWorkProgress()
	p.workersWG.Wait()
	p.cache.SetQuotaScheduler(nil)
	p.cache.WaitTouches()
	// Best-effort final LRU timestamp flush during shutdown.
	_ = p.cache.FlushTouches(context.Background())
}

const quotaCheckMinInterval = 2 * time.Second

// scheduleQuotaCheck enforces the unpinned-only LRU cache cap asynchronously at most
// once per quotaCheckMinInterval after uploads complete, with a trailing timer so
// the final upload in a burst always trims newly-clean blobs.
func (p *Fs) scheduleQuotaCheck() {
	if p.cache.MaxCacheBytes() <= 0 || p.baseCtx.Err() != nil {
		return
	}
	nowOff := int64(time.Since(p.startedAt))
	lastOff := p.lastQuotaRunNs.Load()
	elapsed := time.Duration(nowOff - lastOff)
	if (lastOff == 0 || elapsed >= quotaCheckMinInterval) && p.quotaCheckActive.CompareAndSwap(false, true) {
		p.launchQuotaCheck()
		return
	}
	wait := quotaCheckMinInterval - elapsed
	if wait <= 0 {
		wait = 200 * time.Millisecond
	}
	p.quotaMu.Lock()
	if !p.quotaShuttingDn && p.quotaTimer == nil {
		p.quotaTimer = time.AfterFunc(wait, func() {
			p.quotaMu.Lock()
			p.quotaTimer = nil
			shut := p.quotaShuttingDn
			p.quotaMu.Unlock()
			if shut || p.baseCtx.Err() != nil {
				return
			}
			if p.quotaCheckActive.CompareAndSwap(false, true) {
				p.launchQuotaCheck()
			}
		})
	}
	p.quotaMu.Unlock()
}

func (p *Fs) scheduleQuotaCheckForItem(excludeItemID string) {
	if excludeItemID != "" {
		p.quotaMu.Lock()
		p.quotaExcludeID = excludeItemID
		p.quotaMu.Unlock()
	}
	p.scheduleQuotaCheck()
}

func (p *Fs) launchQuotaCheck() {
	p.quotaMu.Lock()
	if p.quotaShuttingDn || p.baseCtx.Err() != nil {
		p.quotaMu.Unlock()
		p.quotaCheckActive.Store(false)
		return
	}
	excludeID := p.quotaExcludeID
	p.quotaExcludeID = ""
	p.workersWG.Add(1)
	p.quotaMu.Unlock()

	go func() {
		defer p.workersWG.Done()
		defer p.quotaCheckActive.Store(false)
		p.lastQuotaRunNs.Store(int64(time.Since(p.startedAt)))
		var (
			freed int64
			err   error
		)
		if excludeID != "" {
			freed, err = p.cache.EnforceQuotaBestEffort(p.baseCtx, excludeID)
		} else {
			freed, err = p.cache.EnforceQuota(p.baseCtx)
		}
		if err == nil && freed > 0 {
			p.fireTransferUpdate()
		}
	}()
}

// SetWriteBack updates the writeback settle delay for dirty files.
func (p *Fs) SetWriteBack(d time.Duration) {
	if d < 0 {
		d = 0
	}
	p.schedMu.Lock()
	p.writeBack = d
	p.schedMu.Unlock()
}

// SetDeleteDelay updates the delete coalescing window for tombstones.
func (p *Fs) SetDeleteDelay(d time.Duration) {
	if d < 0 {
		d = 0
	}
	p.schedMu.Lock()
	p.deleteDelay = d
	p.schedMu.Unlock()
}

func (p *Fs) getWriteBack() time.Duration {
	p.schedMu.Lock()
	d := p.writeBack
	p.schedMu.Unlock()
	return d
}

// Name returns the configured remote name.
func (p *Fs) Name() string { return p.name }

// Root returns the configured remote root subpath.
func (p *Fs) Root() string { return p.root }

// String returns a human-readable identifier for this PinFS instance.
func (p *Fs) String() string { return fmt.Sprintf("pinfs(%s)", p.name) }

// Precision returns the timestamp precision supported by OneDrive.
func (p *Fs) Precision() time.Duration { return time.Second }

// Hashes returns the hash algorithms supported by PinFS (QuickXorHash).
func (p *Fs) Hashes() hash.Set { return hash.NewHashSet(onedrive.QuickXorHashType) }

// Features returns the optional Rclone fs.Fs features implemented by PinFS.
func (p *Fs) Features() *fs.Features { return p.features }

// Store exposes the underlying metadata store.
func (p *Fs) Store() metadb.Store { return p.store }

// Cache exposes the underlying opaque blob cache manager.
func (p *Fs) Cache() *blobcache.Manager { return p.cache }

// SetOnUploadStall registers a callback invoked when an upload stream stalls with
// zero progress, allowing Syncer to reset pooled HTTP/2 transports and reconnect.
func (p *Fs) SetOnUploadStall(fn func()) {
	p.mu.Lock()
	p.onUploadStall = fn
	p.mu.Unlock()
}

// SetRemoteRestorer attaches the remote recycle-bin restorer used to undelete
// uncached items referenced in .Trash-<uid>.
func (p *Fs) SetRemoteRestorer(r RemoteRestorer) {
	p.mu.Lock()
	p.remoteRestorer = r
	p.mu.Unlock()
}

func (p *Fs) getRemoteRestorer() RemoteRestorer {
	p.mu.RLock()
	r := p.remoteRestorer
	p.mu.RUnlock()
	return r
}

// SetWebURLResolver attaches the Graph resolver used to look up M365/OneDrive web URLs.
func (p *Fs) SetWebURLResolver(r WebURLResolver) {
	p.mu.Lock()
	p.webURLResolver = r
	p.mu.Unlock()
}

func (p *Fs) getWebURLResolver() WebURLResolver {
	p.mu.RLock()
	r := p.webURLResolver
	p.mu.RUnlock()
	return r
}

// ResolveWebURL returns the Microsoft 365 / OneDrive browser URL for a synced entry.
// If the entry has pending local edits, it flushes pending mutations first so the
// remote URL reflects the latest uploaded item.
func (p *Fs) ResolveWebURL(ctx context.Context, relPath string) (string, *metadb.Entry, error) {
	canonical := metadb.NormalizePath(relPath)
	entry, err := p.store.GetByPath(ctx, canonical)
	if err != nil {
		return "", nil, err
	}
	if IsLocalEntry(*entry) {
		return "", entry, ErrLocalOnly
	}
	if !p.IsOnline() {
		return "", entry, syscall.ENETUNREACH
	}
	resolver := p.getWebURLResolver()
	if resolver == nil {
		return "", entry, syscall.EOPNOTSUPP
	}
	if entry.IsDirty() || strings.HasPrefix(entry.ItemID, blobcache.PendingItemPrefix) {
		if err := p.FlushPendingMutations(ctx); err != nil {
			return "", entry, err
		}
		entry, err = p.store.GetByPath(ctx, canonical)
		if err != nil {
			return "", nil, err
		}
		if entry.IsDirty() || strings.HasPrefix(entry.ItemID, blobcache.PendingItemPrefix) {
			return "", entry, fmt.Errorf("pinfs: %q still has unsynced local changes", entry.Path)
		}
	}
	webURL, err := resolver.FetchWebURL(ctx, entry.ItemID)
	if err != nil {
		return "", entry, err
	}
	return webURL, entry, nil
}

// AccountName returns the cached OneDrive account display name, falling back to email/UPN.
func (p *Fs) AccountName() string {
	p.mu.RLock()
	name := p.accountName
	p.mu.RUnlock()
	return name
}

// SetAccountName updates and persists the OneDrive account identifier used in the
// virtual /.xdg-volume-info label, notifying the kernel when it changes.
func (p *Fs) SetAccountName(ctx context.Context, name string) {
	cleaned := sanitizeSingleLine(name)
	if cleaned == "" {
		return
	}
	p.mu.Lock()
	changed := p.accountName != cleaned
	p.accountName = cleaned
	p.mu.Unlock()
	if !changed {
		return
	}
	_ = p.store.SetState(ctx, stateKeyAccountName, cleaned)
	p.NotifyVFS(".xdg-volume-info", fs.EntryObject)
}

// DriveQuota returns the last-known cloud storage quota in bytes without I/O.
func (p *Fs) DriveQuota() (DriveQuota, bool) {
	p.mu.RLock()
	q, ok := p.driveQuota, p.hasDriveQuota
	p.mu.RUnlock()
	return q, ok
}

// SetDriveQuota updates and persists the cached cloud storage quota in metadb.
func (p *Fs) SetDriveQuota(ctx context.Context, q DriveQuota) {
	if q.Total <= 0 {
		return
	}
	q.Used = max(0, q.Used)
	q.Free = max(0, q.Free)
	p.mu.Lock()
	changed := !p.hasDriveQuota || p.driveQuota != q
	p.driveQuota = q
	p.hasDriveQuota = true
	p.mu.Unlock()
	if !changed {
		return
	}
	if raw, err := json.Marshal(q); err == nil {
		_ = p.store.SetState(ctx, stateKeyDriveQuota, string(raw))
	}
}

// RefreshDriveQuota queries the upstream fs.Abouter interface and persists the quota.
func (p *Fs) RefreshDriveQuota(ctx context.Context) error {
	upstream, online, _ := p.downloadState()
	if !online || upstream == nil {
		return nil
	}
	doAbout := upstream.Features().About
	if doAbout == nil {
		return nil
	}
	usage, err := doAbout(ctx)
	if err != nil {
		return err
	}
	if usage == nil || usage.Total == nil || *usage.Total <= 0 {
		return nil
	}
	total := *usage.Total
	used := int64(0)
	if usage.Used != nil {
		used = max(0, *usage.Used)
	} else if usage.Free != nil {
		used = max(0, total-*usage.Free)
	}
	free := max(0, total-used)
	if usage.Free != nil && *usage.Free >= 0 {
		free = *usage.Free
	}
	p.SetDriveQuota(ctx, DriveQuota{Total: total, Used: used, Free: free})
	return nil
}

func sanitizeSingleLine(s string) string {
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "")
	return strings.TrimSpace(s)
}

// SetAutoTrashRetention updates the recycle-bin retention window discovered from the
// OneDrive drive type (unless overridden explicitly via Config.TrashRetention).
func (p *Fs) SetAutoTrashRetention(d time.Duration) {
	if d <= 0 {
		return
	}
	p.mu.Lock()
	if !p.hasExplicitTrashRetention {
		p.trashRetention = d
	}
	p.mu.Unlock()
}

// TrashRetention returns the active remote recycle-bin retention window.
func (p *Fs) TrashRetention() time.Duration {
	p.mu.RLock()
	d := p.trashRetention
	p.mu.RUnlock()
	if d <= 0 {
		return DefaultPersonalTrashRetention
	}
	return d
}

// SetDownloadUpstream attaches or clears the dedicated upstream fs.Fs used for
// reads and downloads (isolated pacer, dirCache lock, and HTTP connection pool).
func (p *Fs) SetDownloadUpstream(dl fs.Fs) {
	p.mu.Lock()
	p.downloadUpstream = dl
	p.mu.Unlock()
}

// SetUpstream attaches or replaces the upstream OneDrive fs.Fs and updates online status.
func (p *Fs) SetUpstream(upstream fs.Fs, online bool) {
	p.mu.Lock()
	p.upstream = upstream
	if upstream == nil {
		p.downloadUpstream = nil
	}
	effectiveOnline := online && upstream != nil
	changed := p.online != effectiveOnline
	p.applyOnlineTransitionLocked(effectiveOnline)
	held := p.holdWriteback
	cb := p.onOnlineChange
	p.mu.Unlock()

	if !effectiveOnline && changed {
		p.cancelAllUploads(cancelReasonOffline)
	}
	if effectiveOnline {
		p.clearAllRetryBackoffs()
		if !held {
			p.TriggerSync()
		}
	}
	if changed && cb != nil {
		cb(effectiveOnline)
	}
}

// SetOnline toggles online/offline mode at runtime. Going offline immediately aborts
// dead half-open HTTP uploads so workers never hang across reconnect transitions.
func (p *Fs) SetOnline(online bool) {
	p.mu.Lock()
	effectiveOnline := online && p.upstream != nil
	changed := p.online != effectiveOnline
	p.applyOnlineTransitionLocked(effectiveOnline)
	held := p.holdWriteback
	cb := p.onOnlineChange
	p.mu.Unlock()

	if !effectiveOnline && changed {
		p.cancelAllUploads(cancelReasonOffline)
	}
	if effectiveOnline {
		p.clearAllRetryBackoffs()
		if !held {
			p.TriggerSync()
		}
	}
	if changed && cb != nil {
		cb(effectiveOnline)
	}
}

func (p *Fs) applyOnlineTransitionLocked(effectiveOnline bool) {
	if effectiveOnline == p.online {
		return
	}
	p.online = effectiveOnline
	p.onlineGen.Add(1)
	if p.onlineCancel != nil {
		p.onlineCancel()
	}
	if effectiveOnline {
		p.onlineCtx, p.onlineCancel = context.WithCancel(p.baseCtx)
	}
}

// IsOnline reports whether upstream network operations are currently enabled.
func (p *Fs) IsOnline() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.online && p.upstream != nil
}

// SetBootstrapped marks metadb as holding a complete remote tree snapshot.
func (p *Fs) SetBootstrapped(v bool) {
	p.mu.Lock()
	p.bootstrapped = v
	p.mu.Unlock()
	p.lazyListMu.Lock()
	clear(p.lazyListedDirs)
	p.lazyListMu.Unlock()
}

// IsBootstrapped reports whether metadb holds a complete tree snapshot.
func (p *Fs) IsBootstrapped() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.bootstrapped
}

// SetHoldWriteback temporarily pauses background dirty/tombstone uploads (for example
// while Syncer runs its initial reconnect /delta pass to detect cloud conflicts before
// flushing offline local edits). Releasing the hold wakes the sync worker immediately.
func (p *Fs) SetHoldWriteback(hold bool) {
	p.mu.Lock()
	p.holdWriteback = hold
	online := p.online && p.upstream != nil
	heldCount := p.holdWritebackCount
	p.mu.Unlock()
	if !hold && online && heldCount == 0 {
		p.TriggerSync()
	}
}

// BeginWritebackHold pauses background writeback with a refcount until the returned
// release function is called (safe to nest with SetHoldWriteback during conflict forks).
func (p *Fs) BeginWritebackHold() func() {
	p.mu.Lock()
	p.holdWritebackCount++
	p.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			if p.holdWritebackCount > 0 {
				p.holdWritebackCount--
			}
			resume := !p.holdWriteback && p.holdWritebackCount == 0 && p.online && p.upstream != nil
			p.mu.Unlock()
			if resume {
				p.TriggerSync()
			}
		})
	}
}

func (p *Fs) isWritebackHeld() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.holdWriteback || p.holdWritebackCount > 0
}

func (p *Fs) state() (upstream fs.Fs, online bool, bootstrapped bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.upstream, p.online && p.upstream != nil, p.bootstrapped
}

func (p *Fs) downloadState() (upstream fs.Fs, online bool, bootstrapped bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	dl := p.downloadUpstream
	if dl == nil {
		dl = p.upstream
	}
	return dl, p.online && dl != nil, p.bootstrapped
}

func (p *Fs) downloadStateWithCtx() (upstream fs.Fs, online bool, bootstrapped bool, onlineCtx context.Context) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	dl := p.downloadUpstream
	if dl == nil {
		dl = p.upstream
	}
	return dl, p.online && dl != nil, p.bootstrapped, p.onlineCtx
}

func (p *Fs) flushDownloadDirCache() {
	p.mu.RLock()
	dl := p.downloadUpstream
	p.mu.RUnlock()
	if dl == nil {
		return
	}
	if flusher, ok := dl.(fs.DirCacheFlusher); ok {
		flusher.DirCacheFlush()
	}
}

func (p *Fs) beginInteractiveDownload() func() {
	p.interactiveDownloads.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			if p.interactiveDownloads.Add(-1) > 0 {
				return
			}
			if p.downloadPriorityGrace <= 0 {
				p.downloadGraceUntilNs.Store(0)
				p.wakeStructureWorker()
				p.wakeAllFileWorkers()
				return
			}
			p.downloadGraceUntilNs.Store(int64(time.Since(p.startedAt) + p.downloadPriorityGrace))
			p.downloadResumeTimerMu.Lock()
			if p.downloadResumeTimer != nil {
				p.downloadResumeTimer.Stop()
			}
			p.downloadResumeTimer = time.AfterFunc(p.downloadPriorityGrace, func() {
				if p.baseCtx.Err() == nil && p.downloadYieldRemaining() == 0 {
					p.wakeStructureWorker()
					p.wakeAllFileWorkers()
				}
			})
			p.downloadResumeTimerMu.Unlock()
		})
	}
}

func (p *Fs) downloadYieldRemaining() time.Duration {
	if p.interactiveDownloads.Load() > 0 {
		return 200 * time.Millisecond
	}
	until := p.downloadGraceUntilNs.Load()
	if until <= 0 {
		return 0
	}
	rem := time.Duration(until) - time.Since(p.startedAt)
	if rem <= 0 {
		return 0
	}
	return rem
}

// OnItemIDRebind registers a listener notified whenever a provisional "pending:*"
// itemID is rebound to a permanent OneDrive itemID after background upload.
func (p *Fs) OnItemIDRebind(fn func(oldID, newID string)) {
	p.notifyMu.Lock()
	p.rebindFuncs = append(p.rebindFuncs, fn)
	p.notifyMu.Unlock()
}

const maxRebindAliases = 4096

// ResolveItemID follows recent bounded itemID rebind aliases (e.g. pending:* -> remote ID)
// so callers holding a stale ID across a background upload commit never hit ErrNotFound (M-10).
func (p *Fs) ResolveItemID(itemID string) string {
	if itemID == "" {
		return ""
	}
	p.notifyMu.RLock()
	cur := itemID
	for range 8 {
		next, ok := p.rebindAliases[cur]
		if !ok || next == "" || next == cur {
			break
		}
		cur = next
	}
	p.notifyMu.RUnlock()
	return cur
}

// NotifyItemIDRebound records a bounded oldID -> newID alias and notifies listeners.
func (p *Fs) NotifyItemIDRebound(oldID, newID string) {
	p.notifyItemIDRebound(oldID, newID)
}

func (p *Fs) recordRebindAlias(oldID, newID string) {
	if oldID == "" || newID == "" || oldID == newID {
		return
	}
	p.notifyMu.Lock()
	if p.rebindAliases == nil {
		p.rebindAliases = make(map[string]string)
	}
	if _, exists := p.rebindAliases[oldID]; !exists {
		if len(p.rebindOrder) >= maxRebindAliases {
			evict := p.rebindOrder[0]
			p.rebindOrder = p.rebindOrder[1:]
			delete(p.rebindAliases, evict)
		}
		p.rebindOrder = append(p.rebindOrder, oldID)
	}
	p.rebindAliases[oldID] = newID
	p.notifyMu.Unlock()
}

func (p *Fs) removeRebindAliasIf(oldID, expectedNewID string) {
	if oldID == "" || expectedNewID == "" || oldID == expectedNewID {
		return
	}
	p.notifyMu.Lock()
	if p.rebindAliases[oldID] == expectedNewID {
		delete(p.rebindAliases, oldID)
	}
	p.notifyMu.Unlock()
}

func (p *Fs) notifyItemIDRebound(oldID, newID string) {
	if oldID == "" || newID == "" || oldID == newID {
		return
	}
	p.recordRebindAlias(oldID, newID)
	p.notifyMu.RLock()
	fns := slices.Clone(p.rebindFuncs)
	p.notifyMu.RUnlock()
	for _, fn := range fns {
		fn(oldID, newID)
	}
}

// rebindItemID publishes the oldID -> updated.ItemID alias before committing SQLite's
// RebindItemID so concurrent callers using getEntryByID never observe a gap between
// SQLite commit and alias registration.
func (p *Fs) rebindItemID(ctx context.Context, oldID string, updated metadb.Entry) error {
	newID := updated.ItemID
	if oldID != "" && newID != "" && oldID != newID {
		p.recordRebindAlias(oldID, newID)
	}
	if err := p.store.RebindItemID(ctx, oldID, updated); err != nil {
		p.removeRebindAliasIf(oldID, newID)
		return err
	}
	p.notifyItemIDRebound(oldID, newID)
	return nil
}

// GetEntryWithBlobByID resolves itemID through recent rebind aliases and returns both
// the Entry and its optional BlobRecord in a single LEFT JOIN query.
func (p *Fs) GetEntryWithBlobByID(ctx context.Context, itemID string) (*metadb.Entry, *metadb.BlobRecord, error) {
	resolved := p.ResolveItemID(itemID)
	entry, blob, err := p.store.GetEntryWithBlobByID(ctx, resolved)
	if !errors.Is(err, metadb.ErrNotFound) {
		return entry, blob, err
	}
	if resolved != itemID {
		if entry, blob, err = p.store.GetEntryWithBlobByID(ctx, itemID); !errors.Is(err, metadb.ErrNotFound) {
			return entry, blob, err
		}
		return p.store.GetEntryWithBlobByID(ctx, p.ResolveItemID(itemID))
	}
	if next := p.ResolveItemID(itemID); next != resolved {
		return p.store.GetEntryWithBlobByID(ctx, next)
	}
	return nil, nil, err
}

// getEntryByID resolves itemID through recent rebind aliases and bridges both the
// pre-commit alias window and post-commit lookup window without spurious ErrNotFound.
func (p *Fs) getEntryByID(ctx context.Context, itemID string) (*metadb.Entry, error) {
	resolved := p.ResolveItemID(itemID)
	entry, err := p.store.GetByID(ctx, resolved)
	if !errors.Is(err, metadb.ErrNotFound) {
		return entry, err
	}
	if resolved != itemID {
		if entry, err = p.store.GetByID(ctx, itemID); !errors.Is(err, metadb.ErrNotFound) {
			return entry, err
		}
		return p.store.GetByID(ctx, p.ResolveItemID(itemID))
	}
	if next := p.ResolveItemID(itemID); next != resolved {
		return p.store.GetByID(ctx, next)
	}
	return nil, err
}

// ChangeNotify registers path invalidation callbacks (used by FUSE kernel cache invalidation).
func (p *Fs) ChangeNotify(ctx context.Context, notifyFunc func(string, fs.EntryType), pollIntervalChan <-chan time.Duration) {
	p.notifyMu.Lock()
	p.notifyFuncs = append(p.notifyFuncs, notifyFunc)
	p.notifyMu.Unlock()

	if pollIntervalChan != nil {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-pollIntervalChan:
				}
			}
		}()
	}
}

// NotifyVFS pushes a path invalidation event up into all attached FUSE/listener instances.
func (p *Fs) NotifyVFS(relPath string, entryType fs.EntryType) {
	canonical := metadb.NormalizePath(relPath)
	p.notifyMu.RLock()
	fns := slices.Clone(p.notifyFuncs)
	p.notifyMu.RUnlock()

	for _, fn := range fns {
		fn(canonical, entryType)
	}
}

// OnPermSubtreeChange registers a callback invoked when a directory's inherited
// permission rules (.odmnt.perm) change remotely or are removed.
func (p *Fs) OnPermSubtreeChange(fn func(dirPath string)) {
	if fn == nil {
		return
	}
	p.notifyMu.Lock()
	p.permSubtreeFuncs = append(p.permSubtreeFuncs, fn)
	p.notifyMu.Unlock()
}

func (p *Fs) notifyPermSubtreeChange(dirPath string) {
	canonical := metadb.NormalizePath(dirPath)
	p.notifyMu.RLock()
	fns := slices.Clone(p.permSubtreeFuncs)
	p.notifyMu.RUnlock()

	for _, fn := range fns {
		fn(canonical)
	}
}

type downloadTracker struct {
	id              uint64
	itemID          string
	path            string
	source          string
	startedAt       time.Time
	totalBytes      atomic.Int64
	downloadedBytes atomic.Int64
}

type downloadProgressReader struct {
	rc            io.ReadCloser
	tracker       *downloadTracker
	logger        *slog.Logger
	onProgress    func()
	onClose       func(error)
	closeOnce     sync.Once
	mu            sync.Mutex
	lastReport    time.Time
	lastLogReport time.Time
	readErr       error
}

func (d *downloadProgressReader) Read(buf []byte) (int, error) {
	n, err := d.rc.Read(buf)
	if err != nil && !errors.Is(err, io.EOF) {
		d.mu.Lock()
		if d.readErr == nil {
			d.readErr = err
		}
		d.mu.Unlock()
	}
	if n > 0 && d.tracker != nil {
		cur := d.tracker.downloadedBytes.Add(int64(n))
		tot := d.tracker.totalBytes.Load()
		if tot > 0 && cur > tot {
			d.tracker.downloadedBytes.Store(tot)
			cur = tot
		}
		now := time.Now()
		d.mu.Lock()
		notifyUI := d.onProgress != nil && now.Sub(d.lastReport) >= 500*time.Millisecond
		if notifyUI {
			d.lastReport = now
		}
		notifyLog := d.logger != nil && now.Sub(d.lastLogReport) >= 2*time.Second
		if notifyLog {
			d.lastLogReport = now
		}
		d.mu.Unlock()
		if notifyUI {
			d.onProgress()
		}
		if notifyLog {
			if tot > 0 {
				pct := min(int64(100), (cur*100)/tot)
				d.logger.Info("download progress", "id", d.tracker.id, "source", d.tracker.source, "downloaded_bytes", cur, "total_bytes", tot, "percent", pct)
				d.logger.Debug("download progress detail", "id", d.tracker.id, "source", d.tracker.source, "path", d.tracker.path, "downloaded_bytes", cur, "total_bytes", tot)
			} else {
				d.logger.Info("download progress", "id", d.tracker.id, "source", d.tracker.source, "downloaded_bytes", cur)
				d.logger.Debug("download progress detail", "id", d.tracker.id, "source", d.tracker.source, "path", d.tracker.path, "downloaded_bytes", cur)
			}
		}
	}
	return n, err
}

func (d *downloadProgressReader) Close() error {
	err := d.rc.Close()
	if d.onClose != nil {
		d.mu.Lock()
		rErr := d.readErr
		d.mu.Unlock()
		d.closeOnce.Do(func() { d.onClose(rErr) })
	}
	return err
}

func (p *Fs) beginDownload(itemID, relPath string, totalBytes int64, source string) (*downloadTracker, func(error)) {
	canonical := metadb.NormalizePath(relPath)
	if IsPermMetaPath(canonical) {
		return nil, func(error) {}
	}
	id := p.nextDownloadID.Add(1)
	tr := &downloadTracker{
		id:        id,
		itemID:    itemID,
		path:      canonical,
		source:    source,
		startedAt: time.Now(),
	}
	if totalBytes > 0 {
		tr.totalBytes.Store(totalBytes)
	}
	p.downloadMu.Lock()
	p.activeDownloads[id] = tr
	activeCount := len(p.activeDownloads)
	p.downloadMu.Unlock()
	p.fireTransferUpdate()

	p.logger.Info("download started", "id", id, "source", source, "size_bytes", totalBytes, "active_downloads", activeCount)
	p.logger.Debug("download started detail", "id", id, "source", source, "path", canonical, "size_bytes", totalBytes)

	var once sync.Once
	finish := func(err error) {
		once.Do(func() {
			p.downloadMu.Lock()
			delete(p.activeDownloads, id)
			remaining := len(p.activeDownloads)
			p.downloadMu.Unlock()
			p.fireTransferUpdate()

			downloaded := tr.downloadedBytes.Load()
			tot := tr.totalBytes.Load()
			dur := time.Since(tr.startedAt).Round(time.Millisecond)
			switch {
			case err == nil || errors.Is(err, io.EOF):
				p.logger.Info("download completed", "id", id, "source", source, "downloaded_bytes", downloaded, "size_bytes", tot, "duration", dur, "active_downloads", remaining)
				p.logger.Debug("download completed detail", "id", id, "source", source, "path", canonical, "item_id", itemID, "downloaded_bytes", downloaded, "size_bytes", tot)
			case errors.Is(err, context.Canceled):
				p.logger.Debug("download cancelled", "id", id, "source", source, "path", canonical, "downloaded_bytes", downloaded, "duration", dur)
			case errors.Is(err, syscall.ENETUNREACH):
				p.logger.Info("download paused due to offline transition", "id", id, "source", source, "size_bytes", tot, "active_downloads", remaining)
				p.logger.Debug("download paused detail", "id", id, "source", source, "path", canonical, "err", err)
			default:
				p.logger.Error("download failed", "id", id, "source", source, "downloaded_bytes", downloaded, "size_bytes", tot, "duration", dur, "active_downloads", remaining, "err", err)
				p.logger.Debug("download failed detail", "id", id, "source", source, "path", canonical, "item_id", itemID, "err", err)
			}
		})
	}
	return tr, finish
}

func (p *Fs) wrapDownloadReader(rc io.ReadCloser, tr *downloadTracker, onClose func(error)) io.ReadCloser {
	if tr == nil && onClose == nil {
		return rc
	}
	now := time.Now()
	return &downloadProgressReader{
		rc:            rc,
		tracker:       tr,
		logger:        p.logger,
		onProgress:    p.fireTransferUpdate,
		onClose:       onClose,
		lastReport:    now,
		lastLogReport: now,
	}
}

// ActiveDownloads returns a snapshot of all currently running OneDrive downloads.
func (p *Fs) ActiveDownloads() []ipc.DownloadTransfer {
	p.downloadMu.RLock()
	out := make([]ipc.DownloadTransfer, 0, len(p.activeDownloads))
	for _, tr := range p.activeDownloads {
		out = append(out, ipc.DownloadTransfer{
			Path:            tr.path,
			DownloadedBytes: tr.downloadedBytes.Load(),
			TotalBytes:      tr.totalBytes.Load(),
		})
	}
	p.downloadMu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

// FetchRemoteStream opens a direct download stream from upstream for HydratePinned and Dump.
func (p *Fs) FetchRemoteStream(ctx context.Context, entry metadb.Entry) (io.ReadCloser, error) {
	return p.fetchRemoteStreamWithSource(ctx, entry, "fetch")
}

func (p *Fs) fetchRemoteStreamWithSource(ctx context.Context, entry metadb.Entry, source string) (io.ReadCloser, error) {
	if strings.HasPrefix(entry.ItemID, blobcache.LocalItemPrefix) || strings.HasPrefix(entry.ItemID, blobcache.PendingItemPrefix) {
		return nil, fs.ErrorObjectNotFound
	}
	upstream, online, _ := p.downloadState()
	if !online || upstream == nil {
		return nil, syscall.ENETUNREACH
	}
	lookupPath := entry.EffectiveRemotePath()
	if entry.OrigPath != "" {
		lookupPath = entry.OrigPath
	}
	tr, finish := p.beginDownload(entry.ItemID, entry.Path, entry.Size, source)
	obj, err := upstream.NewObject(ctx, lookupPath)
	if err != nil {
		finish(err)
		return nil, err
	}
	if tr != nil && obj.Size() >= 0 {
		tr.totalBytes.Store(obj.Size())
	}
	rc, err := obj.Open(ctx)
	if err != nil {
		finish(err)
		return nil, err
	}
	return p.wrapDownloadReader(rc, tr, finish), nil
}

// HydratePinned downloads any uncached or outdated pinned files into blobcache
// using up to uploadWorkers parallel workers.
func (p *Fs) HydratePinned(ctx context.Context) (int, error) {
	if !p.IsOnline() {
		return 0, syscall.ENETUNREACH
	}
	if pendingCount, cntErr := p.PendingPinCount(ctx); cntErr == nil {
		if pendingCount == 0 {
			return 0, nil
		}
		p.logger.Info("download queue started", "pending_pins", pendingCount, "workers", min(p.uploadWorkers, pendingCount))
	}
	return p.cache.HydratePinnedConcurrent(ctx, p.uploadWorkers, func(c context.Context, e metadb.Entry) (io.ReadCloser, error) {
		return p.fetchRemoteStreamWithSource(c, e, "pin")
	})
}

// Dump exports the tree at sourcePath into targetDir using cached blobs first.
func (p *Fs) Dump(ctx context.Context, sourcePath, targetDir string, offlineOnly bool) (blobcache.DumpStats, error) {
	var fetchFn blobcache.FetchFunc
	if !offlineOnly && p.IsOnline() {
		fetchFn = func(c context.Context, e metadb.Entry) (io.ReadCloser, error) {
			return p.fetchRemoteStreamWithSource(c, e, "dump")
		}
	}
	return p.cache.Dump(ctx, sourcePath, targetDir, offlineOnly || !p.IsOnline(), fetchFn)
}

// BootstrapWalk recursively walks the upstream fs.Fs to populate metadb and marks
// pinfs as bootstrapped. Dirty local items and tombstoned paths are preserved.
func (p *Fs) BootstrapWalk(ctx context.Context) error {
	upstream, online, _ := p.state()
	if !online || upstream == nil {
		return syscall.ENETUNREACH
	}
	if err := p.walkAndSyncDir(ctx, upstream, ""); err != nil {
		return err
	}
	p.SetBootstrapped(true)
	return nil
}

func (p *Fs) walkAndSyncDir(ctx context.Context, upstream fs.Fs, dir string) error {
	entries, err := upstream.List(ctx, dir)
	if err != nil {
		return err
	}
	batch := make([]metadb.Entry, 0, len(entries))
	var subdirs []string
	var remotePermFiles []metadb.Entry
	for _, de := range entries {
		e := dirEntryToMeta(ctx, de)
		skip, recurseDir := p.shouldSkipRemoteDiscovery(ctx, e)
		if IsPermMetaName(e.Name) && !e.IsDir {
			if !skip {
				remotePermFiles = append(remotePermFiles, e)
			}
			continue
		}
		if skip {
			if recurseDir {
				subdirs = append(subdirs, e.Path)
			}
			continue
		}
		batch = append(batch, e)
		if recurseDir {
			subdirs = append(subdirs, e.Path)
		}
	}
	if len(batch) > 0 {
		if err := p.store.UpsertEntries(ctx, batch); err != nil {
			return err
		}
	}
	for _, pf := range remotePermFiles {
		_ = p.ReconcileRemotePermFile(ctx, pf)
	}
	for _, sub := range subdirs {
		if err := p.walkAndSyncDir(ctx, upstream, sub); err != nil {
			return err
		}
	}
	return nil
}

// ActiveUploads returns a snapshot of all currently running OneDrive uploads.
func (p *Fs) ActiveUploads() []ipc.UploadTransfer {
	uploads, _ := p.snapshotActiveUploads()
	return uploads
}

func (p *Fs) snapshotActiveUploads() ([]ipc.UploadTransfer, map[string]struct{}) {
	p.uploadMu.RLock()
	out := make([]ipc.UploadTransfer, 0, len(p.activeUploads))
	activeIDs := make(map[string]struct{}, len(p.activeUploads))
	for id, tr := range p.activeUploads {
		activeIDs[id] = struct{}{}
		out = append(out, ipc.UploadTransfer{
			Path:          tr.path,
			UploadedBytes: tr.uploadedBytes.Load(),
			TotalBytes:    tr.totalBytes.Load(),
		})
	}
	p.uploadMu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, activeIDs
}

// TransferQueueSnapshot returns a consistent pair of active uploads and queued (non-active)
// dirty mutations/tombstones using covering index COUNT(*) queries without full-table row scans.
func (p *Fs) TransferQueueSnapshot(ctx context.Context) (uploads []ipc.UploadTransfer, queued int) {
	uploads, activeIDs := p.snapshotActiveUploads()
	exclude := make([]string, 0, len(activeIDs))
	for id := range activeIDs {
		exclude = append(exclude, id)
	}
	if (!p.syncRootFiles && p.hasAnyRootOverrideInRAM()) || p.HasIgnoreRules() {
		if dirty, err := p.store.ListDirtyEntries(ctx); err == nil {
			for _, e := range dirty {
				if _, already := activeIDs[e.ItemID]; !already && p.IsUploadSuppressed(e) {
					exclude = append(exclude, e.ItemID)
				}
			}
		}
	}
	q, err := p.store.CountPendingMutations(ctx, exclude)
	if err != nil {
		return uploads, 0
	}
	return uploads, q
}

func (p *Fs) hasAnyRootOverrideInRAM() bool {
	if p.hasExplicitIDs && p.defaultUID == 0 {
		return true
	}
	return p.rootOwnerCount.Load() > 0
}

func (p *Fs) fireTransferUpdate() {
	if p.onTransferUpdate != nil {
		p.onTransferUpdate()
	}
}

// -----------------------------------------------------------------------------
// Direct FUSE-Native Local Operations (Zero Network Blocking on Mutations!)
// -----------------------------------------------------------------------------

const writeFlagMask = syscall.O_WRONLY | syscall.O_RDWR | syscall.O_APPEND | syscall.O_CREAT | syscall.O_TRUNC

// CreateFileLocal creates or truncates a file locally in metadb + blobcache immediately
// (both online and offline) without waiting on network I/O.
func (p *Fs) CreateFileLocal(ctx context.Context, relPath string, truncateExisting bool, modTime time.Time) (*metadb.Entry, error) {
	canonical := metadb.NormalizePath(relPath)
	if canonical == "" {
		return nil, fs.ErrorIsDir
	}
	if modTime.IsZero() {
		modTime = time.Now().UTC()
	}
	p.ensureAncestorDirsInDB(ctx, canonical)

	existing, err := p.store.GetByPath(ctx, canonical)
	if err == nil {
		if existing.IsDir {
			return nil, fs.ErrorIsDir
		}
		if truncateExisting {
			_, rec, bErr := p.cache.EnsureWritableBlob(ctx, existing.ItemID, true)
			if bErr != nil {
				return nil, bErr
			}
			updated, uErr := p.store.MarkEntryTruncated(ctx, existing.ItemID, modTime, rec.QuickXorHash, true)
			if uErr != nil {
				return nil, uErr
			}
			return updated, nil
		}
		return existing, nil
	}
	if !errors.Is(err, metadb.ErrNotFound) {
		return nil, err
	}

	var (
		itemID string
		syncSt metadb.SyncState
	)
	if IsLocalOnlyPath(canonical) {
		itemID, err = newLocalItemID()
		syncSt = metadb.SyncClean
	} else {
		itemID, err = NewPendingItemID()
		syncSt = metadb.SyncDirtyNew
	}
	if err != nil {
		return nil, err
	}

	_, blobRec, err := p.cache.EnsureWritableBlob(ctx, itemID, true)
	if err != nil {
		return nil, err
	}

	parentDir, name := metadb.SplitParentAndName(canonical)
	var parentID string
	if parentDir != "" && parentDir != "-" {
		if pEntry, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil {
			parentID = pEntry.ItemID
		}
	}
	gen, _ := p.store.NextGeneration(ctx)
	entry := metadb.Entry{
		ItemID:       itemID,
		ParentID:     parentID,
		Path:         canonical,
		Name:         name,
		IsDir:        false,
		Size:         0,
		ModTime:      modTime,
		QuickXorHash: blobRec.QuickXorHash,
		SyncState:    syncSt,
		Generation:   gen,
	}
	if entry.IsDirty() {
		if wb := p.getWriteBack(); wb > 0 {
			p.schedMu.Lock()
			p.dirtyReadyAt[entry.ItemID] = time.Now().Add(wb)
			p.schedMu.Unlock()
		}
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{entry}); err != nil {
		p.clearDirtySchedule(itemID)
		_ = p.cache.RemoveBlob(ctx, itemID)
		return nil, err
	}
	if entry.IsDirty() {
		p.dirtyQueueGen.Add(1)
	}
	p.fireTransferUpdate()
	return &entry, nil
}

// CreateAndOpenLocalFD atomically creates (or opens) a local file and returns an
// open writable ReadHandle before publishing a newly created pending entry in
// metadb, ensuring HasOpenWriters is true from the moment the row becomes visible
// to background upload workers.
func (p *Fs) CreateAndOpenLocalFD(ctx context.Context, relPath string, openFlags int, modTime time.Time) (*blobcache.ReadHandle, *metadb.Entry, bool, error) {
	canonical := metadb.NormalizePath(relPath)
	if canonical == "" {
		return nil, nil, false, fs.ErrorIsDir
	}
	if modTime.IsZero() {
		modTime = time.Now().UTC()
	}
	p.ensureAncestorDirsInDB(ctx, canonical)

	existing, err := p.store.GetByPath(ctx, canonical)
	if err == nil {
		if existing.IsDir {
			return nil, nil, false, fs.ErrorIsDir
		}
		entry, blob, gErr := p.GetEntryWithBlobByID(ctx, existing.ItemID)
		if gErr != nil || entry == nil {
			entry, blob = existing, nil
		}
		fh, fresh, oErr := p.OpenLocalFDWithEntry(ctx, entry, blob, openFlags)
		return fh, fresh, false, oErr
	}
	if !errors.Is(err, metadb.ErrNotFound) {
		return nil, nil, false, err
	}

	var (
		itemID string
		syncSt metadb.SyncState
	)
	if IsLocalOnlyPath(canonical) {
		itemID, err = newLocalItemID()
		syncSt = metadb.SyncClean
	} else {
		itemID, err = NewPendingItemID()
		syncSt = metadb.SyncDirtyNew
	}
	if err != nil {
		return nil, nil, false, err
	}

	osFlags := os.O_RDWR
	if openFlags&syscall.O_APPEND != 0 {
		osFlags |= os.O_APPEND
	}
	// Open the writable handle before publishing the entry so background upload
	// workers see HasOpenWriters == true immediately and never upload a 0-byte file.
	fh, blobRec, err := p.cache.CreateNewWritableHandle(ctx, itemID, osFlags)
	if err != nil {
		return nil, nil, false, err
	}

	parentDir, name := metadb.SplitParentAndName(canonical)
	var parentID string
	if parentDir != "" && parentDir != "-" {
		if pEntry, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil {
			parentID = pEntry.ItemID
		}
	}
	gen, _ := p.store.NextGeneration(ctx)
	entry := metadb.Entry{
		ItemID:       itemID,
		ParentID:     parentID,
		Path:         canonical,
		Name:         name,
		IsDir:        false,
		Size:         0,
		ModTime:      modTime,
		QuickXorHash: blobRec.QuickXorHash,
		SyncState:    syncSt,
		Generation:   gen,
	}
	if entry.IsDirty() {
		if wb := p.getWriteBack(); wb > 0 {
			p.schedMu.Lock()
			p.dirtyReadyAt[entry.ItemID] = time.Now().Add(wb)
			p.schedMu.Unlock()
		}
	}
	if err := p.store.CreateEntryWithBlob(ctx, entry, blobRec); err != nil {
		_ = fh.Close()
		p.clearDirtySchedule(itemID)
		_ = p.cache.RemoveBlob(ctx, itemID)
		return nil, nil, false, err
	}
	p.fireTransferUpdate()
	return fh, &entry, true, nil
}

// ShouldStreamLargeUncached reports whether an open request should stream via HTTP Range
// requests rather than hydrating into blobcache (true only for large unpinned read-only opens).
func (p *Fs) ShouldStreamLargeUncached(ctx context.Context, entry metadb.Entry, flags int) bool {
	if (flags & writeFlagMask) != 0 {
		return false
	}
	if entry.IsDirty() || entry.Size <= p.maxAutoHydrateBytes {
		return false
	}
	if p.cache.HasValidBlob(ctx, entry.ItemID, entry.QuickXorHash) {
		return false
	}
	direct, inherited, _ := p.store.IsPinned(ctx, entry.Path)
	return !direct && !inherited
}

// ShouldStreamLargeUncachedWithBlob avoids re-querying GetBlob when the caller already
// loaded blob alongside entry via GetEntryWithBlobByID.
func (p *Fs) ShouldStreamLargeUncachedWithBlob(ctx context.Context, entry metadb.Entry, blob *metadb.BlobRecord, flags int) bool {
	if (flags & writeFlagMask) != 0 {
		return false
	}
	if entry.IsDirty() || entry.Size <= p.maxAutoHydrateBytes {
		return false
	}
	if blob != nil && blob.State == metadb.BlobHydrated {
		if p.cache.HasValidBlob(ctx, entry.ItemID, entry.QuickXorHash) {
			return false
		}
	}
	direct, inherited, _ := p.store.IsPinned(ctx, entry.Path)
	return !direct && !inherited
}

// OpenRemoteRangeStream opens an HTTP Range stream on a giant unpinned remote file.
func (p *Fs) OpenRemoteRangeStream(ctx context.Context, entry metadb.Entry, offset, limit int64) (io.ReadCloser, error) {
	upstream, online, _ := p.downloadState()
	if !online || upstream == nil {
		return nil, syscall.ENETUNREACH
	}
	lookup := entry.EffectiveRemotePath()
	if entry.OrigPath != "" {
		lookup = entry.OrigPath
	}
	finishInteractive := p.beginInteractiveDownload()
	tr, finishDownload := p.beginDownload(entry.ItemID, entry.Path, entry.Size, "range")
	finish := func(err error) {
		finishDownload(err)
		finishInteractive()
	}
	ro, err := upstream.NewObject(ctx, lookup)
	if err != nil {
		finish(err)
		return nil, err
	}
	if tr != nil {
		if ro.Size() >= 0 {
			tr.totalBytes.Store(ro.Size())
		}
		if offset > 0 {
			initDownloaded := offset
			if tot := tr.totalBytes.Load(); tot > 0 && initDownloaded > tot {
				initDownloaded = tot
			}
			tr.downloadedBytes.Store(initDownloaded)
		}
	}
	var opts []fs.OpenOption
	if offset > 0 || limit >= 0 {
		end := int64(-1)
		if limit > 0 {
			end = offset + limit - 1
		}
		opts = append(opts, &fs.RangeOption{Start: offset, End: end})
	}
	rc, err := ro.Open(ctx, opts...)
	if err != nil {
		finish(err)
		return nil, err
	}
	return p.wrapDownloadReader(rc, tr, finish), nil
}

// OpenLocalFD returns a real *os.File handle (wrapped in blobcache.ReadHandle) pointing
// directly to the local backing blob file so FUSE can pass pread/pwrite and kernel file
// locks straight through to the host filesystem with zero stream overhead.
func (p *Fs) OpenLocalFD(ctx context.Context, itemID string, flags int) (*blobcache.ReadHandle, *metadb.Entry, error) {
	entry, blob, err := p.GetEntryWithBlobByID(ctx, itemID)
	if err != nil {
		return nil, nil, err
	}
	return p.OpenLocalFDWithEntry(ctx, entry, blob, flags)
}

// OpenLocalFDWithEntry opens a local backing blob handle using an already-fetched
// Entry and optional BlobRecord (avoiding redundant GetByID and GetBlob queries).
func (p *Fs) OpenLocalFDWithEntry(ctx context.Context, entry *metadb.Entry, blob *metadb.BlobRecord, flags int) (*blobcache.ReadHandle, *metadb.Entry, error) {
	return p.openLocalFDWithEntry(ctx, entry, blob, flags, false)
}

// OpenLocalFDLazyWithEntry is like OpenLocalFDWithEntry, except already-verified
// read-only blobs return a lazy tracked handle that avoids os.OpenFile until read.
func (p *Fs) OpenLocalFDLazyWithEntry(ctx context.Context, entry *metadb.Entry, blob *metadb.BlobRecord, flags int) (*blobcache.ReadHandle, *metadb.Entry, error) {
	return p.openLocalFDWithEntry(ctx, entry, blob, flags, true)
}

// TryOpenCachedReadOnlyWithEntry opens a read-only handle from blobcache if already hydrated,
// or returns blobcache.ErrNotCached when online so FUSE can defer hydration until first Read.
// When offline or for uncached local/pending entries, it returns the immediate error (e.g. ENETUNREACH).
func (p *Fs) TryOpenCachedReadOnlyWithEntry(ctx context.Context, entry *metadb.Entry, blob *metadb.BlobRecord) (*blobcache.ReadHandle, error) {
	if entry == nil {
		return nil, metadb.ErrNotFound
	}
	if entry.IsDir {
		return nil, fs.ErrorIsDir
	}
	expectedHash := entry.QuickXorHash
	if entry.IsDirty() || IsLocalEntry(*entry) {
		expectedHash = ""
	}
	if blob != nil {
		fh, err := p.cache.OpenLazyReadOnlyWithRecord(ctx, *blob, expectedHash)
		if err == nil {
			return fh, nil
		}
		if !errors.Is(err, blobcache.ErrNotCached) {
			return nil, err
		}
	}
	if IsLocalEntry(*entry) || strings.HasPrefix(entry.ItemID, blobcache.PendingItemPrefix) {
		if ref, rErr := p.store.GetRemoteTrash(ctx, entry.ItemID); rErr == nil && ref != nil {
			return nil, syscall.ENODATA
		}
		return nil, fs.ErrorObjectNotFound
	}
	upstream, online, _ := p.downloadState()
	if !online || upstream == nil {
		return nil, syscall.ENETUNREACH
	}
	return nil, blobcache.ErrNotCached
}

func (p *Fs) openLocalFDWithEntry(ctx context.Context, entry *metadb.Entry, blob *metadb.BlobRecord, flags int, allowLazyReadOnly bool) (*blobcache.ReadHandle, *metadb.Entry, error) {
	if entry == nil {
		return nil, nil, metadb.ErrNotFound
	}
	if entry.IsDir {
		return nil, nil, fs.ErrorIsDir
	}

	writable := (flags & writeFlagMask) != 0
	truncate := (flags & syscall.O_TRUNC) != 0
	osFlags := os.O_RDONLY
	if writable {
		// Always use O_RDWR on writable backing blobs so mmap(PROT_READ|PROT_WRITE),
		// OFD locks, and read-modify-write syscalls work reliably on the OS FD.
		osFlags = os.O_RDWR
		if flags&syscall.O_APPEND != 0 {
			osFlags |= os.O_APPEND
		}
	}

	// Fast path A: O_TRUNC works immediately even offline on uncached files!
	if truncate {
		for attempt := range 2 {
			if curID := p.ResolveItemID(entry.ItemID); curID != entry.ItemID {
				if reloaded, _, rErr := p.GetEntryWithBlobByID(ctx, curID); rErr == nil && reloaded != nil {
					entry = reloaded
				}
			}
			if IsLocalEntry(*entry) {
				_ = p.store.DeleteRemoteTrash(ctx, entry.ItemID)
			}
			p.CancelUploadForLocalWrite(entry.ItemID)
			_, rec, bErr := p.cache.EnsureWritableBlob(ctx, entry.ItemID, true)
			if bErr != nil {
				return nil, nil, bErr
			}
			fh, err := p.cache.OpenOSFileWithRecord(ctx, *rec, "", osFlags)
			if err != nil {
				return nil, nil, err
			}
			updated, uErr := p.store.MarkEntryTruncated(ctx, entry.ItemID, time.Now().UTC(), rec.QuickXorHash, false)
			if uErr != nil {
				_ = fh.Close()
				if attempt == 0 && errors.Is(uErr, metadb.ErrNotFound) {
					if nextID := p.ResolveItemID(entry.ItemID); nextID != entry.ItemID {
						// Delete only the stray SQLite row for the stale pre-rebind ID;
						// nextID shares the same .blob file on disk via blob_key.
						_ = p.store.DeleteBlob(ctx, entry.ItemID)
						if reloaded, _, rErr := p.GetEntryWithBlobByID(ctx, nextID); rErr == nil && reloaded != nil {
							entry = reloaded
							continue
						}
					}
				}
				return nil, nil, uErr
			}
			return fh, updated, nil
		}
	}

	expectedHash := entry.QuickXorHash
	if entry.IsDirty() || IsLocalEntry(*entry) {
		expectedHash = ""
	}

	// Fast path B: Already hydrated in local opaque blob cache (zero SQLite writes!).
	if blob != nil {
		var (
			fh  *blobcache.ReadHandle
			err error
		)
		if allowLazyReadOnly && !writable && osFlags == os.O_RDONLY {
			fh, err = p.cache.OpenLazyReadOnlyWithRecord(ctx, *blob, expectedHash)
		} else {
			fh, err = p.cache.OpenOSFileWithRecord(ctx, *blob, expectedHash, osFlags)
		}
		if err == nil {
			if writable {
				if IsLocalEntry(*entry) {
					_ = p.store.DeleteRemoteTrash(ctx, entry.ItemID)
				} else if entry.SyncState == metadb.SyncClean {
					_ = p.store.MarkEntryDirtyContent(ctx, entry.ItemID)
					entry.SyncState = metadb.SyncDirtyContent
					p.fireTransferUpdate()
				}
			}
			return fh, entry, nil
		}
	}

	// Slow path: Hydrate on demand from OneDrive under singleflight lock.
	if IsLocalEntry(*entry) || strings.HasPrefix(entry.ItemID, blobcache.PendingItemPrefix) {
		if ref, rErr := p.store.GetRemoteTrash(ctx, entry.ItemID); rErr == nil && ref != nil {
			return nil, nil, syscall.ENODATA
		}
		return nil, nil, fs.ErrorObjectNotFound
	}
	upstream, online, _ := p.downloadState()
	if !online || upstream == nil {
		return nil, nil, syscall.ENETUNREACH
	}

	lock := p.itemFlightLock(entry.ItemID)
	lock.Lock()
	defer lock.Unlock()

	if fresh, fErr := p.store.GetByID(ctx, entry.ItemID); fErr == nil && !fresh.IsDir {
		entry = fresh
		expectedHash = entry.QuickXorHash
		if entry.IsDirty() {
			expectedHash = ""
		}
	}
	if fh, err := p.cache.OpenOSFile(ctx, entry.ItemID, expectedHash, osFlags); err == nil {
		if writable && !IsLocalEntry(*entry) && entry.SyncState == metadb.SyncClean {
			_ = p.store.MarkEntryDirtyContent(ctx, entry.ItemID)
			entry.SyncState = metadb.SyncDirtyContent
			p.fireTransferUpdate()
		}
		return fh, entry, nil
	}

	lookup := entry.EffectiveRemotePath()
	if entry.OrigPath != "" {
		lookup = entry.OrigPath
	}
	finishInteractive := p.beginInteractiveDownload()
	defer finishInteractive()
	var dlErr error
	dlTr, finishDownload := p.beginDownload(entry.ItemID, entry.Path, entry.Size, "hydrate")
	defer func() { finishDownload(dlErr) }()

	ro, err := upstream.NewObject(ctx, lookup)
	if err != nil {
		dlErr = err
		return nil, nil, err
	}
	if dlTr != nil && ro.Size() >= 0 {
		dlTr.totalBytes.Store(ro.Size())
	}
	rc, err := ro.Open(ctx)
	if err != nil {
		dlErr = err
		return nil, nil, err
	}
	freshHash, _ := ro.Hash(ctx, onedrive.QuickXorHashType)
	rec, putErr := p.cache.PutStream(ctx, entry.ItemID, p.wrapDownloadReader(rc, dlTr, nil), ro.Size(), freshHash)
	_ = rc.Close()
	if putErr != nil {
		dlErr = putErr
		return nil, nil, putErr
	}

	if updated, uErr := p.store.RecordHydratedRemoteMeta(ctx, entry.ItemID, rec.DiskSize, rec.QuickXorHash, writable); uErr == nil && updated != nil {
		entry = updated
	}

	fh, err := p.cache.OpenOSFileWithRecord(ctx, *rec, "", osFlags)
	if err != nil {
		return nil, nil, err
	}
	return fh, entry, nil
}

// FlushOpenWriterSize synchronously persists an open writable handle's current byte size
// during FUSE Flush (before close(2) returns to user-space) without touching mod_time_ns.
func (p *Fs) FlushOpenWriterSize(ctx context.Context, itemID string, size int64) {
	if size < 0 || itemID == "" {
		return
	}
	entry, err := p.getEntryByID(ctx, itemID)
	if err != nil || entry == nil || entry.IsDir {
		return
	}
	_ = p.store.UpdateEntrySize(ctx, entry.ItemID, size, !IsLocalEntry(*entry))
}

// OnWriterClosed persists the latest size/mtime of a writable local file upon FUSE
// Release and schedules background hash-checked upload after WriteBack delay.
func (p *Fs) OnWriterClosed(ctx context.Context, itemID string, size int64, modTime time.Time) {
	p.OnWriterClosedWithOptions(ctx, itemID, size, modTime, !modTime.IsZero())
}

// OnWriterClosedWithOptions atomically commits final byte size on writer close and only
// updates mod_time_ns when updateModTime is true (so late async FUSE Release callbacks
// never overwrite timestamps explicitly set by utimensat right after close).
func (p *Fs) OnWriterClosedWithOptions(ctx context.Context, itemID string, size int64, modTime time.Time, updateModTime bool) {
	entry, err := p.getEntryByID(ctx, itemID)
	if err != nil || entry == nil || entry.IsDir {
		return
	}
	isLocal := IsLocalEntry(*entry)
	if isLocal {
		_, _ = p.cache.RefreshBlobHash(ctx, entry.ItemID)
	}
	updated, err := p.store.FinalizeWriterClose(ctx, entry.ItemID, size, modTime, updateModTime, isLocal)
	if errors.Is(err, metadb.ErrNotFound) {
		if nextID := p.ResolveItemID(entry.ItemID); nextID != entry.ItemID {
			updated, err = p.store.FinalizeWriterClose(ctx, nextID, size, modTime, updateModTime, isLocal)
		}
	}
	if err != nil || isLocal || updated == nil {
		return
	}
	if IsIgnoreFileName(updated.Name) {
		_ = p.ReloadIgnoreCache(ctx)
		p.TriggerSync()
	}
	if !p.cache.HasOpenWriters(ctx, updated.ItemID) {
		p.scheduleDirtyEntry(*updated, p.getWriteBack())
	}
}

// SetEntryModTime updates an entry's modification timestamp locally (both online and
// offline) without touching its byte size, and queues a metadata sync when needed.
func (p *Fs) SetEntryModTime(ctx context.Context, itemID string, modTime time.Time) error {
	existing, err := p.getEntryByID(ctx, itemID)
	if err != nil {
		return err
	}
	allowDirtyMeta := !existing.IsDir && !IsLocalEntry(*existing)
	updated, err := p.store.UpdateEntryModTime(ctx, existing.ItemID, modTime, allowDirtyMeta)
	if errors.Is(err, metadb.ErrNotFound) {
		if nextID := p.ResolveItemID(existing.ItemID); nextID != existing.ItemID {
			updated, err = p.store.UpdateEntryModTime(ctx, nextID, modTime, allowDirtyMeta)
		}
	}
	if err != nil {
		return err
	}
	if !updated.IsDir {
		if rec, bErr := p.store.GetBlob(ctx, updated.ItemID); bErr == nil && rec != nil && rec.BlobKey != "" {
			if blobPath, pErr := p.cache.Layout().BlobPathForKey(rec.BlobKey); pErr == nil {
				_ = os.Chtimes(blobPath, modTime, modTime)
			}
		}
	}
	if updated.IsDirty() && !p.cache.HasOpenWriters(ctx, updated.ItemID) {
		// Respect active writeback window if file was just closed; only nudge
		// a worker when the settle delay has already elapsed.
		readyAt := p.dirtyReadyTime(updated.ItemID)
		if readyAt.IsZero() {
			p.scheduleDirtyEntry(*updated, p.getWriteBack())
		} else if time.Until(readyAt) <= 0 {
			p.enqueueCandidate(*updated)
			p.nudgeOneFileWorker()
		}
	}
	return nil
}

// TruncateEntry changes a file's size locally (hydrating first if non-zero and uncached)
// and marks it dirty for background sync.
func (p *Fs) TruncateEntry(ctx context.Context, itemID string, size int64) error {
	if size == 0 {
		entry, err := p.getEntryByID(ctx, itemID)
		if err != nil {
			return err
		}
		if entry.IsDir {
			return fs.ErrorIsDir
		}
		p.CancelUploadForLocalWrite(entry.ItemID)
		_, rec, err := p.cache.EnsureWritableBlob(ctx, entry.ItemID, true)
		if err != nil {
			return err
		}
		updated, err := p.store.MarkEntryTruncated(ctx, entry.ItemID, time.Now().UTC(), rec.QuickXorHash, false)
		if err != nil {
			return err
		}
		entry = updated
		if IsIgnoreFileName(entry.Name) {
			_ = p.ReloadIgnoreCache(ctx)
			p.TriggerSync()
		}
		if entry.IsDirty() && !p.cache.HasOpenWriters(ctx, entry.ItemID) {
			p.scheduleDirtyEntry(*entry, p.getWriteBack())
		}
		return nil
	}

	fh, entry, err := p.OpenLocalFD(ctx, itemID, os.O_RDWR)
	if err != nil {
		return err
	}
	tErr := fh.Truncate(size)
	_ = fh.Close()
	if tErr != nil {
		return tErr
	}
	p.OnWriterClosed(ctx, entry.ItemID, size, time.Now().UTC())
	return nil
}

// MkdirLocal creates a directory in metadb immediately (both online and offline)
// and schedules background OneDrive folder creation.
func (p *Fs) MkdirLocal(ctx context.Context, dir string) (*metadb.Entry, error) {
	canonical := metadb.NormalizePath(dir)
	if IsLocalOnlyPath(canonical) {
		return p.mkdirLocal(ctx, canonical)
	}
	if canonical == "" {
		return p.store.GetByPath(ctx, "")
	}

	p.ensureAncestorDirsInDB(ctx, canonical)
	existing, err := p.store.GetByPath(ctx, canonical)
	if err == nil {
		if !existing.IsDir {
			return nil, fs.ErrorIsFile
		}
		return existing, nil
	}
	if !errors.Is(err, metadb.ErrNotFound) {
		return nil, err
	}

	id, err := NewPendingItemID()
	if err != nil {
		return nil, err
	}
	parentDir, name := metadb.SplitParentAndName(canonical)
	var parentID string
	if parentDir != "" && parentDir != "-" {
		if pEntry, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil {
			parentID = pEntry.ItemID
		}
	}
	gen, _ := p.store.NextGeneration(ctx)
	entry := metadb.Entry{
		ItemID:     id,
		ParentID:   parentID,
		Path:       canonical,
		Name:       name,
		IsDir:      true,
		ModTime:    time.Now().UTC(),
		SyncState:  metadb.SyncDirtyNew,
		Generation: gen,
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{entry}); err != nil {
		return nil, err
	}
	p.fireTransferUpdate()
	p.TriggerSync()
	return &entry, nil
}

// RemoveEntryAsync deletes a file or empty directory locally in microseconds (both
// online and offline), cancels any in-flight upload on that path, coalesces child
// tombstones when removing a directory, and wakes the background tombstone worker.
func (p *Fs) RemoveEntryAsync(ctx context.Context, itemID string) error {
	entry, blob, err := p.GetEntryWithBlobByID(ctx, itemID)
	if errors.Is(err, metadb.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}

	var hiddenPermChildren []metadb.Entry
	if entry.IsDir {
		children, cErr := p.store.ListChildren(ctx, entry.Path)
		if cErr != nil {
			return cErr
		}
		for _, ch := range children {
			if !ch.IsDir && IsPermMetaName(ch.Name) {
				hiddenPermChildren = append(hiddenPermChildren, ch)
				continue
			}
			return fs.ErrorDirectoryNotEmpty
		}
	}

	p.CancelUploadsUnder(entry.ItemID, entry.Path)
	p.clearDirtySchedule(entry.ItemID)
	for _, h := range hiddenPermChildren {
		p.clearDirtySchedule(h.ItemID)
		_ = p.cache.RemoveBlob(ctx, h.ItemID)
	}

	isIgnored := p.IsIgnoredEntry(*entry)
	delID := p.ResolveItemID(entry.ItemID)
	deleteLocalOnly := func(id string) error {
		if isIgnored {
			return p.store.DeleteByID(ctx, id)
		}
		return p.store.DeleteAndTombstone(ctx, id)
	}
	if isIgnored {
		for _, h := range hiddenPermChildren {
			_ = p.store.DeleteByID(ctx, h.ItemID)
		}
	}
	if err := deleteLocalOnly(delID); err != nil {
		if errors.Is(err, metadb.ErrNotFound) {
			if nextID := p.ResolveItemID(entry.ItemID); nextID != delID {
				delID = nextID
				err = deleteLocalOnly(delID)
			}
		}
		if err != nil {
			return err
		}
	}
	if delID != entry.ItemID {
		p.clearDirtySchedule(delID)
	}
	if !entry.IsDir {
		if blob != nil && delID == entry.ItemID {
			_ = p.cache.RemoveBlobRecord(ctx, *blob)
		} else if delID != entry.ItemID {
			_ = p.cache.RemoveBlob(ctx, delID)
		}
	}
	if entry.IsDir {
		p.deletePermCacheSubtree(entry.Path)
		p.dropPendingPermDirSubtree(entry.Path)
	} else if entry.PermMode != 0 || entry.PermOwner != "" || entry.PermGroup != "" || entry.PermUpdatedNs != 0 {
		p.deletePermCachePath(entry.Path)
	}
	if !isIgnored && !entry.IsDir && !IsPermMetaName(entry.Name) && (entry.PermMode != 0 || entry.PermOwner != "" || entry.PermGroup != "") {
		p.schedulePermFileSyncForEntry(*entry)
	}
	if !entry.IsDir && IsIgnoreFileName(entry.Name) {
		_ = p.ReloadIgnoreCache(ctx)
		p.TriggerSync()
	}
	if !isIgnored && !IsLocalEntry(*entry) {
		p.bumpDeleteCoalesce()
	}
	return nil
}

func (p *Fs) renameEntryResolvingRebind(ctx context.Context, itemID, newParentID, dstCanonical string) (*metadb.Entry, error) {
	curID := p.ResolveItemID(itemID)
	moved, err := p.store.RenameEntry(ctx, curID, newParentID, dstCanonical)
	if errors.Is(err, metadb.ErrNotFound) {
		if nextID := p.ResolveItemID(itemID); nextID != curID {
			return p.store.RenameEntry(ctx, nextID, newParentID, dstCanonical)
		}
	}
	return moved, err
}

func (p *Fs) renameEntryAtomicResolvingRebind(ctx context.Context, itemID, newParentID, dstCanonical string, suppressDisplacedTombstone bool) (*metadb.Entry, *metadb.Entry, bool, error) {
	curID := p.ResolveItemID(itemID)
	moved, displaced, tombCreated, err := p.store.RenameEntryAtomic(ctx, curID, newParentID, dstCanonical, suppressDisplacedTombstone)
	if errors.Is(err, metadb.ErrNotFound) {
		if nextID := p.ResolveItemID(itemID); nextID != curID {
			return p.store.RenameEntryAtomic(ctx, nextID, newParentID, dstCanonical, suppressDisplacedTombstone)
		}
	}
	return moved, displaced, tombCreated, err
}

// RenameEntryAsync renames or moves a file or directory subtree locally (both online
// and offline) and queues server-side Move/DirMove in the background sync worker.
func (p *Fs) RenameEntryAsync(ctx context.Context, srcPath, dstPath string) (*metadb.Entry, error) {
	srcCanonical := metadb.NormalizePath(srcPath)
	dstCanonical := metadb.NormalizePath(dstPath)
	if srcCanonical == "" || dstCanonical == "" {
		return nil, syscall.EINVAL
	}

	srcEntry, err := p.store.GetByPath(ctx, srcCanonical)
	if errors.Is(err, metadb.ErrNotFound) {
		return nil, fs.ErrorObjectNotFound
	}
	if err != nil {
		return nil, err
	}

	if strings.EqualFold(srcCanonical, dstCanonical) && srcCanonical == dstCanonical {
		return srcEntry, nil
	}

	if srcEntry.IsDir {
		if handled, dErr := p.dirMoveLocal(ctx, srcCanonical, dstCanonical); handled {
			if dErr != nil {
				return nil, dErr
			}
			return p.store.GetByPath(ctx, dstCanonical)
		}
		// Reject renaming a directory over an existing non-empty directory or file.
		if dstExisting, dErr := p.store.GetByPath(ctx, dstCanonical); dErr == nil && dstExisting.ItemID != srcEntry.ItemID {
			if !dstExisting.IsDir {
				return nil, syscall.ENOTDIR
			}
			if err := p.RemoveEntryAsync(ctx, dstExisting.ItemID); err != nil {
				return nil, err
			}
		}

		p.CancelUploadsUnder("", srcCanonical)
		p.ensureAncestorDirsInDB(ctx, dstCanonical)
		parentDir, _ := metadb.SplitParentAndName(dstCanonical)
		newParentID := srcEntry.ParentID
		if parentDir != "" && parentDir != "-" {
			if pEntry, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil {
				newParentID = pEntry.ItemID
			}
		} else if rootEntry, rErr := p.store.GetByPath(ctx, ""); rErr == nil {
			newParentID = rootEntry.ItemID
		}

		moved, rErr := p.renameEntryResolvingRebind(ctx, srcEntry.ItemID, newParentID, dstCanonical)
		if rErr != nil {
			return nil, rErr
		}
		p.renamePermCacheSubtree(srcCanonical, dstCanonical)
		p.renamePendingPermDirSubtree(srcCanonical, dstCanonical)
		if p.HasIgnoreRules() {
			_ = p.ReloadIgnoreCache(ctx)
		}
		p.TriggerSync()
		return moved, nil
	}

	oldParentDir, _ := metadb.SplitParentAndName(srcCanonical)
	if oldParentDir == "-" {
		oldParentDir = ""
	}
	hadFilePerm := !IsPermMetaName(srcEntry.Name) &&
		(srcEntry.PermMode != 0 || srcEntry.PermOwner != "" || srcEntry.PermGroup != "" || srcEntry.PermUpdatedNs != 0)

	// File move / rename (including .Trash-<uid> boundary).
	if localMoved, handled, lErr := p.moveEntryLocalAware(ctx, *srcEntry, dstCanonical); handled {
		if lErr == nil {
			p.renamePermCacheFile(srcCanonical, dstCanonical, localMoved)
			if hadFilePerm {
				p.schedulePermFileSyncForDir(oldParentDir)
			}
		}
		return localMoved, lErr
	}

	// Abort any active upload of srcEntry before removing the displaced target
	// so it cannot race and rebind mid-rename.
	p.CancelUploadsUnder(srcEntry.ItemID, srcCanonical)

	// POSIX rename over an existing file atomically replaces the target in one SQLite
	// transaction so concurrent readers never see an ENOENT gap.
	var suppressDisplacedTombstone bool
	if dstExisting, dErr := p.store.GetByPath(ctx, dstCanonical); dErr == nil && dstExisting.ItemID != srcEntry.ItemID {
		if dstExisting.IsDir {
			return nil, syscall.EISDIR
		}
		p.CancelUploadsUnder(dstExisting.ItemID, dstExisting.Path)
		p.clearDirtySchedule(dstExisting.ItemID)
		suppressDisplacedTombstone = p.IsIgnoredEntry(*dstExisting)
	}

	p.ensureAncestorDirsInDB(ctx, dstCanonical)
	parentDir, _ := metadb.SplitParentAndName(dstCanonical)
	newParentID := srcEntry.ParentID
	if parentDir != "" && parentDir != "-" {
		if pEntry, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil {
			newParentID = pEntry.ItemID
		}
	} else if rootEntry, rErr := p.store.GetByPath(ctx, ""); rErr == nil {
		newParentID = rootEntry.ItemID
	}

	moved, displaced, tombCreated, rErr := p.renameEntryAtomicResolvingRebind(ctx, srcEntry.ItemID, newParentID, dstCanonical, suppressDisplacedTombstone)
	if rErr != nil {
		return nil, rErr
	}
	if displaced != nil {
		p.clearDirtySchedule(displaced.ItemID)
		// Guard against removing a blob when the moved entry was already rebound onto
		// the same ID (e.g. path-based IDs in mock remotes or fast /delta convergence).
		if _, gErr := p.store.GetByID(ctx, displaced.ItemID); errors.Is(gErr, metadb.ErrNotFound) {
			_ = p.cache.RemoveBlob(ctx, displaced.ItemID)
		}
		if displaced.PermMode != 0 || displaced.PermOwner != "" || displaced.PermGroup != "" || displaced.PermUpdatedNs != 0 {
			p.deletePermCachePath(displaced.Path)
		}
		if tombCreated {
			p.bumpDeleteCoalesce()
		}
	}
	srcEntry = moved
	p.renamePermCacheFile(srcCanonical, dstCanonical, srcEntry)
	_, srcName := metadb.SplitParentAndName(srcCanonical)
	_, dstName := metadb.SplitParentAndName(dstCanonical)
	if IsIgnoreFileName(srcName) || IsIgnoreFileName(dstName) {
		_ = p.ReloadIgnoreCache(ctx)
		p.TriggerSync()
	}
	if hadFilePerm {
		p.schedulePermFileSyncForDir(oldParentDir)
		newParentDir := parentDir
		if newParentDir == "-" {
			newParentDir = ""
		}
		if !strings.EqualFold(newParentDir, oldParentDir) {
			p.schedulePermFileSyncForDir(newParentDir)
		}
	}
	delay := time.Duration(0)
	if srcEntry.SyncState == metadb.SyncDirtyNew || srcEntry.SyncState == metadb.SyncDirtyContent {
		delay = p.getWriteBack()
	}
	p.scheduleDirtyEntry(*srcEntry, delay)
	return srcEntry, nil
}

// -----------------------------------------------------------------------------
// Rclone fs.Fs Interface Implementation
// -----------------------------------------------------------------------------

// EnsureDirListed lazily fetches a directory from OneDrive while unbootstrapped,
// coalescing concurrent callers for the same directory and memoizing successful
// listings for lazyListTTL. It returns fetched=true only when a remote listing
// was newly fetched and persisted into metadb.
func (p *Fs) EnsureDirListed(ctx context.Context, dir string) (bool, error) {
	canonical := metadb.NormalizePath(dir)
	upstream, online, bootstrapped, onlineCtx := p.downloadStateWithCtx()
	if !online || bootstrapped || IsLocalOnlyPath(canonical) {
		return false, nil
	}

	p.lazyListMu.Lock()
	if listedAt, ok := p.lazyListedDirs[canonical]; ok && time.Since(listedAt) < lazyListTTL {
		p.lazyListMu.Unlock()
		return false, nil
	}
	if flight, ok := p.lazyListFlights[canonical]; ok {
		p.lazyListMu.Unlock()
		select {
		case <-flight.done:
			return flight.fetched, flight.err
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	flight := &lazyListFlight{done: make(chan struct{})}
	p.lazyListFlights[canonical] = flight
	p.lazyListMu.Unlock()

	if onlineCtx == nil {
		onlineCtx = p.baseCtx
	}
	go func() {
		listCtx, cancel := context.WithTimeout(onlineCtx, lazyListTimeout)
		defer cancel()
		defer func() {
			p.lazyListMu.Lock()
			delete(p.lazyListFlights, canonical)
			p.lazyListMu.Unlock()
			close(flight.done)
		}()

		remoteEntries, err := upstream.List(listCtx, canonical)
		if err == nil {
			batch := make([]metadb.Entry, 0, len(remoteEntries)+1)
			var remotePermFiles []metadb.Entry
			if canonical != "" {
				if _, gErr := p.store.GetByPath(listCtx, canonical); errors.Is(gErr, metadb.ErrNotFound) {
					batch = append(batch, metadb.Entry{
						ItemID:  "path:" + canonical,
						Path:    canonical,
						IsDir:   true,
						ModTime: time.Now().UTC(),
					})
				}
			}
			for _, de := range remoteEntries {
				me := dirEntryToMeta(listCtx, de)
				skip, _ := p.shouldSkipRemoteDiscovery(listCtx, me)
				if IsPermMetaName(me.Name) && !me.IsDir {
					if !skip {
						remotePermFiles = append(remotePermFiles, me)
					}
					continue
				}
				if skip {
					continue
				}
				batch = append(batch, me)
			}
			if len(batch) > 0 {
				_ = p.store.UpsertEntries(listCtx, batch)
			}
			for _, pf := range remotePermFiles {
				_ = p.ReconcileRemotePermFile(listCtx, pf)
			}
			p.lazyListMu.Lock()
			p.lazyListedDirs[canonical] = time.Now()
			p.lazyListMu.Unlock()
			flight.fetched = true
			return
		}
		if (errors.Is(err, fs.ErrorDirNotFound) || errors.Is(err, fs.ErrorIsFile)) && canonical != "" {
			if _, localErr := p.store.GetByPath(listCtx, canonical); errors.Is(localErr, metadb.ErrNotFound) {
				flight.err = err
			}
		}
	}()

	select {
	case <-flight.done:
		return flight.fetched, flight.err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// List returns the directory entries for dir ("" for root).
func (p *Fs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	canonical := metadb.NormalizePath(dir)
	if _, err := p.EnsureDirListed(ctx, canonical); err != nil {
		return nil, err
	}

	if canonical != "" {
		dirNode, err := p.store.GetByPath(ctx, canonical)
		if errors.Is(err, metadb.ErrNotFound) {
			return nil, fs.ErrorDirNotFound
		}
		if err != nil {
			return nil, err
		}
		if !dirNode.IsDir {
			return nil, fs.ErrorIsFile
		}
	}

	children, err := p.store.ListChildren(ctx, canonical)
	if err != nil {
		return nil, err
	}
	return p.wrapEntries(children), nil
}

// shouldSkipRemoteDiscovery guards BootstrapWalk, lazy List, and lazy NewObject
// against overwriting locally tombstoned, moved, dirty, or move-blocked entries (H-4).
func (p *Fs) shouldSkipRemoteDiscovery(ctx context.Context, me metadb.Entry) (skip bool, recurseDir bool) {
	if IsLocalOnlyPath(me.Path) {
		return true, false
	}
	if barrier, tErr := p.store.CheckTombstoneBarrier(ctx, me.EffectiveRemotePath(), me.ItemID, 0); tErr == nil && barrier != metadb.TombstoneNone {
		return true, false
	}
	if me.ItemID != "" {
		if existingByID, err := p.store.GetByID(ctx, me.ItemID); err == nil && existingByID.IsDirty() {
			return true, me.IsDir && existingByID.IsDir && strings.EqualFold(existingByID.Path, me.Path)
		}
	}
	if existingByPath, err := p.store.GetByPath(ctx, me.Path); err == nil && existingByPath.IsDirty() {
		return true, me.IsDir && existingByPath.IsDir
	}
	if blockers, bErr := p.activeMoveBlockers(ctx, me.Path, me.ItemID); bErr == nil && len(blockers) > 0 {
		return true, false
	}
	return false, me.IsDir
}

func (p *Fs) wrapEntries(children []metadb.Entry) fs.DirEntries {
	out := make(fs.DirEntries, 0, len(children))
	for _, c := range children {
		if c.IsDir {
			out = append(out, &Directory{fs: p, entry: c})
		} else {
			out = append(out, &Object{fs: p, entry: c})
		}
	}
	return out
}

// NewObject finds the file Object at remote.
func (p *Fs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	canonical := metadb.NormalizePath(remote)
	if canonical == "" {
		return nil, fs.ErrorIsDir
	}

	entry, err := p.store.GetByPath(ctx, canonical)
	if err == nil {
		if entry.IsDir {
			return nil, fs.ErrorIsDir
		}
		return &Object{fs: p, entry: *entry}, nil
	}
	if !errors.Is(err, metadb.ErrNotFound) {
		return nil, err
	}

	upstream, online, bootstrapped := p.downloadState()
	if !online || bootstrapped || IsLocalOnlyPath(canonical) {
		return nil, fs.ErrorObjectNotFound
	}
	if barrier, _ := p.store.CheckTombstoneBarrier(ctx, canonical, "", 0); barrier != metadb.TombstoneNone {
		return nil, fs.ErrorObjectNotFound
	}

	ro, err := upstream.NewObject(ctx, canonical)
	if err != nil {
		return nil, err
	}
	me := dirEntryToMeta(ctx, ro)
	if skip, _ := p.shouldSkipRemoteDiscovery(ctx, me); skip {
		return nil, fs.ErrorObjectNotFound
	}
	_ = p.store.UpsertEntries(ctx, []metadb.Entry{me})
	return &Object{fs: p, entry: me}, nil
}

// Put stores a new or overwritten file into blobcache + metadb immediately (working
// both online and offline). When online and WriteBack == 0, it flushes synchronously;
// otherwise the background sync worker uploads it asynchronously.
func (p *Fs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	canonical := metadb.NormalizePath(src.Remote())
	if IsLocalOnlyPath(canonical) {
		return p.putLocal(ctx, in, src, canonical)
	}

	p.ensureAncestorDirsInDB(ctx, canonical)
	existing, gErr := p.store.GetByPath(ctx, canonical)
	if gErr == nil && existing.IsDir {
		return nil, fs.ErrorIsDir
	}

	var (
		itemID     string
		syncSt     metadb.SyncState
		remoteHash string
		remoteSize int64
		origPath   string
		gen        int64
	)
	if gErr == nil {
		itemID = existing.ItemID
		remoteHash = existing.RemoteHash
		remoteSize = existing.RemoteSize
		origPath = existing.OrigPath
		gen = existing.Generation
		if existing.SyncState == metadb.SyncDirtyNew {
			syncSt = metadb.SyncDirtyNew
		} else {
			syncSt = metadb.SyncDirtyContent
		}
	} else {
		var err error
		itemID, err = NewPendingItemID()
		if err != nil {
			return nil, err
		}
		syncSt = metadb.SyncDirtyNew
		gen, _ = p.store.NextGeneration(ctx)
	}

	rec, err := p.cache.PutStream(ctx, itemID, in, src.Size(), "")
	if err != nil {
		return nil, err
	}

	parentDir, name := metadb.SplitParentAndName(canonical)
	var parentID string
	if parentDir != "" && parentDir != "-" {
		if pEntry, pErr := p.store.GetByPath(ctx, parentDir); pErr == nil {
			parentID = pEntry.ItemID
		}
	}

	entry := metadb.Entry{
		ItemID:       itemID,
		ParentID:     parentID,
		Path:         canonical,
		Name:         name,
		IsDir:        false,
		Size:         rec.DiskSize,
		ModTime:      src.ModTime(ctx),
		QuickXorHash: rec.QuickXorHash,
		SyncState:    syncSt,
		RemoteHash:   remoteHash,
		RemoteSize:   remoteSize,
		OrigPath:     origPath,
		Generation:   gen,
	}
	if err := p.store.UpsertEntries(ctx, []metadb.Entry{entry}); err != nil {
		return nil, err
	}
	if IsIgnoreFileName(name) {
		_ = p.ReloadIgnoreCache(ctx)
	}

	wb := p.getWriteBack()
	if p.IsOnline() && wb == 0 {
		p.scheduleImmediateDirty(itemID)
		if err := p.FlushPendingMutations(ctx); err != nil {
			return nil, err
		}
		if synced, sErr := p.store.GetByPath(ctx, canonical); sErr == nil {
			return &Object{fs: p, entry: *synced}, nil
		}
	} else {
		p.scheduleDirty(itemID, wb)
	}
	return &Object{fs: p, entry: entry}, nil
}

// Mkdir creates a directory locally immediately (both online and offline) and
// queues background OneDrive folder creation.
func (p *Fs) Mkdir(ctx context.Context, dir string) error {
	_, err := p.MkdirLocal(ctx, dir)
	return err
}

// Rmdir removes an empty directory locally and queues a coalesced tombstone.
func (p *Fs) Rmdir(ctx context.Context, dir string) error {
	canonical := metadb.NormalizePath(dir)
	existing, err := p.store.GetByPath(ctx, canonical)
	if errors.Is(err, metadb.ErrNotFound) {
		return fs.ErrorDirNotFound
	}
	if err != nil {
		return err
	}
	if !existing.IsDir {
		return fs.ErrorIsFile
	}
	return p.RemoveEntryAsync(ctx, existing.ItemID)
}

// Purge deletes a directory and all of its descendants locally in one transaction,
// coalescing the entire subtree into a single OneDrive directory tombstone.
func (p *Fs) Purge(ctx context.Context, dir string) error {
	canonical := metadb.NormalizePath(dir)
	if canonical == "" {
		return fs.ErrorCantPurge
	}
	existing, err := p.store.GetByPath(ctx, canonical)
	if errors.Is(err, metadb.ErrNotFound) {
		return fs.ErrorDirNotFound
	}
	if err != nil {
		return err
	}
	if !existing.IsDir {
		return fs.ErrorIsFile
	}

	entries, _ := p.store.ListSubtree(ctx, canonical)
	p.CancelUploadsUnder("", canonical)
	if err := p.store.DeleteAndTombstone(ctx, existing.ItemID); err != nil {
		return err
	}
	for _, e := range entries {
		p.clearDirtySchedule(e.ItemID)
		if !e.IsDir {
			_ = p.cache.RemoveBlob(ctx, e.ItemID)
		}
	}
	p.deletePermCacheSubtree(canonical)
	if !IsLocalEntry(*existing) {
		p.bumpDeleteCoalesce()
	}
	return nil
}

// Move renames/moves a file (both online and offline).
func (p *Fs) Move(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	moved, err := p.RenameEntryAsync(ctx, src.Remote(), remote)
	if err != nil {
		return nil, err
	}
	if p.IsOnline() && p.getWriteBack() == 0 && !IsLocalOnlyPath(moved.Path) {
		if err := p.FlushPendingMutations(ctx); err != nil {
			return nil, err
		}
		if fresh, fErr := p.store.GetByPath(ctx, moved.Path); fErr == nil {
			moved = fresh
		}
	}
	return &Object{fs: p, entry: *moved}, nil
}

// DirMove renames/moves a directory subtree (both online and offline).
func (p *Fs) DirMove(ctx context.Context, src fs.Fs, srcRemote, dstRemote string) error {
	if src != p {
		return fs.ErrorCantDirMove
	}
	moved, err := p.RenameEntryAsync(ctx, srcRemote, dstRemote)
	if err != nil {
		return err
	}
	if p.IsOnline() && p.getWriteBack() == 0 && !IsLocalOnlyPath(moved.Path) {
		return p.FlushPendingMutations(ctx)
	}
	return nil
}

func (p *Fs) ensureAncestorDirsInDB(ctx context.Context, canonicalPath string) {
	ancestors := metadb.AncestorPaths(canonicalPath)
	now := time.Now().UTC()
	for _, anc := range ancestors {
		if anc == "" {
			continue
		}
		if _, err := p.store.GetByPath(ctx, anc); errors.Is(err, metadb.ErrNotFound) {
			if IsLocalOnlyPath(anc) {
				_, _ = p.mkdirLocal(ctx, anc)
				continue
			}
			id, idErr := NewPendingItemID()
			if idErr != nil {
				id = "pending:dir:" + anc
			}
			gen, _ := p.store.NextGeneration(ctx)
			_ = p.store.UpsertEntries(ctx, []metadb.Entry{{
				ItemID:     id,
				Path:       anc,
				IsDir:      true,
				ModTime:    now,
				SyncState:  metadb.SyncDirtyNew,
				Generation: gen,
			}})
		}
	}
}

func (p *Fs) itemFlightLock(itemID string) *sync.Mutex {
	p.flightMu.Lock()
	defer p.flightMu.Unlock()
	m, ok := p.flights[itemID]
	if !ok {
		m = &sync.Mutex{}
		p.flights[itemID] = m
	}
	return m
}

type uploadProgressReader struct {
	ctx          context.Context
	r            io.Reader
	tracker      *uploadTracker
	logger       *slog.Logger
	onProgress   func()
	lastReport   time.Time
	expectedSize int64
	totalRead    int64
	isModified   func() bool
}

func (u *uploadProgressReader) Read(buf []byte) (int, error) {
	if u.ctx != nil {
		if err := u.ctx.Err(); err != nil {
			return 0, err
		}
	}
	if u.isModified != nil && u.isModified() {
		u.tracker.abort(cancelReasonLocalWrite)
		return 0, errUploadModifiedLocally
	}
	n, err := u.r.Read(buf)
	if u.isModified != nil && u.isModified() {
		u.tracker.abort(cancelReasonLocalWrite)
		return 0, errUploadModifiedLocally
	}
	if n > 0 {
		u.totalRead += int64(n)
		u.tracker.markActivity()
		cur := u.tracker.uploadedBytes.Add(int64(n))
		tot := u.tracker.totalBytes.Load()
		if tot > 0 && cur > tot {
			u.tracker.uploadedBytes.Store(tot)
			cur = tot
		}
		now := time.Now()
		if now.Sub(u.lastReport) >= 2*time.Second {
			u.lastReport = now
			if tot > 0 {
				pct := (cur * 100) / tot
				u.logger.Info("upload progress", "uploaded_bytes", cur, "total_bytes", tot, "percent", pct)
				u.logger.Debug("upload progress detail", "path", u.tracker.path, "uploaded_bytes", cur, "total_bytes", tot)
			} else {
				u.logger.Info("upload progress", "uploaded_bytes", cur)
			}
			if u.onProgress != nil {
				u.onProgress()
			}
		}
	}
	if err == io.EOF && u.expectedSize > 0 && u.totalRead < u.expectedSize {
		u.tracker.abort(cancelReasonLocalWrite)
		return 0, errUploadModifiedLocally
	}
	return n, err
}

// Directory implements fs.Directory and fs.IDer.
type Directory struct {
	fs    *Fs
	entry metadb.Entry
}

var (
	_ fs.Directory = (*Directory)(nil)
	_ fs.IDer      = (*Directory)(nil)
)

// Fs returns the owning filesystem info.
func (d *Directory) Fs() fs.Info { return d.fs }

// String returns the directory's mount-relative path.
func (d *Directory) String() string { return d.entry.Path }

// Remote returns the directory's remote-relative path.
func (d *Directory) Remote() string { return d.entry.Path }

// ModTime returns the directory's modification timestamp.
func (d *Directory) ModTime(_ context.Context) time.Time { return d.entry.ModTime }

// Size returns 0 for directories per Rclone fs.Directory convention.
func (d *Directory) Size() int64 { return 0 }

// Items returns -1 (unknown child count) per Rclone fs.Directory convention.
func (d *Directory) Items() int64 { return -1 }

// ID returns the directory's item ID.
func (d *Directory) ID() string { return d.entry.ItemID }

// Object implements fs.Object and fs.IDer.
type Object struct {
	fs    *Fs
	entry metadb.Entry
}

var (
	_ fs.Object = (*Object)(nil)
	_ fs.IDer   = (*Object)(nil)
)

// Fs returns the owning filesystem info.
func (o *Object) Fs() fs.Info { return o.fs }

// String returns the object's mount-relative path.
func (o *Object) String() string { return o.entry.Path }

// Remote returns the object's remote-relative path.
func (o *Object) Remote() string { return o.entry.Path }

// ModTime returns the object's modification timestamp.
func (o *Object) ModTime(_ context.Context) time.Time { return o.entry.ModTime }

// Size returns the object's logical size in bytes.
func (o *Object) Size() int64 { return o.entry.Size }

// Storable reports whether the object can be stored in OneDrive.
func (o *Object) Storable() bool { return true }

// ID returns the object's item ID.
func (o *Object) ID() string { return o.entry.ItemID }

// Hash returns the object's QuickXorHash or hash.ErrUnsupported for other types.
func (o *Object) Hash(_ context.Context, ty hash.Type) (string, error) {
	if ty == onedrive.QuickXorHashType {
		return o.entry.QuickXorHash, nil
	}
	return "", hash.ErrUnsupported
}

// SetModTime updates the object's modification timestamp in metadb and queues sync.
func (o *Object) SetModTime(ctx context.Context, t time.Time) error {
	if err := o.fs.SetEntryModTime(ctx, o.entry.ItemID, t); err != nil {
		return err
	}
	o.entry.ModTime = t
	return nil
}

// Open serves file contents from the local opaque blob cache if hydrated,
// or streams/hydrates on demand from upstream OneDrive when online.
// When offline and uncached, Open returns syscall.ENETUNREACH immediately.
func (o *Object) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if fresh, err := o.fs.store.GetByID(ctx, o.entry.ItemID); err == nil && !fresh.IsDir {
		o.entry = *fresh
	} else if freshByPath, pErr := o.fs.store.GetByPath(ctx, o.entry.Path); pErr == nil && !freshByPath.IsDir {
		o.entry = *freshByPath
	}

	if o.fs.ShouldStreamLargeUncached(ctx, o.entry, os.O_RDONLY) {
		upstream, online, _ := o.fs.downloadState()
		if !online || upstream == nil {
			return nil, syscall.ENETUNREACH
		}
		ro, err := upstream.NewObject(ctx, o.entry.EffectiveRemotePath())
		if err != nil {
			return nil, err
		}
		return ro.Open(ctx, options...)
	}

	fh, fresh, err := o.fs.OpenLocalFD(ctx, o.entry.ItemID, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	o.entry = *fresh
	return wrapRangeHandle(fh, o.entry.Size, options), nil
}

// Update replaces the object's content and metadata via PinFS.Put.
func (o *Object) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	updated, err := o.fs.Put(ctx, in, &remapInfo{ObjectInfo: src, remote: o.entry.Path}, options...)
	if err != nil {
		return err
	}
	o.entry = updated.(*Object).entry
	return nil
}

// Remove deletes the object locally and queues an asynchronous remote deletion.
func (o *Object) Remove(ctx context.Context) error {
	return o.fs.RemoveEntryAsync(ctx, o.entry.ItemID)
}

func wrapRangeHandle(fh *blobcache.ReadHandle, totalSize int64, options []fs.OpenOption) io.ReadCloser {
	if st, err := fh.Stat(); err == nil {
		totalSize = st.Size()
	}
	var offset int64
	var limit int64 = -1
	hasRange := false
	for _, opt := range options {
		switch x := opt.(type) {
		case *fs.RangeOption:
			offset, limit = x.Decode(totalSize)
			hasRange = true
		case *fs.SeekOption:
			offset = x.Offset
			hasRange = true
		}
	}
	if !hasRange {
		return fh
	}
	if offset < 0 {
		offset = 0
	}
	if offset > totalSize {
		offset = totalSize
	}
	rem := totalSize - offset
	if limit >= 0 && limit < rem {
		rem = limit
	}
	if rem <= 0 {
		_ = fh.Close()
		return io.NopCloser(bytes.NewReader(nil))
	}
	sr := io.NewSectionReader(fh, offset, rem)
	return &sectionReadCloser{Reader: sr, closer: fh}
}

type sectionReadCloser struct {
	io.Reader
	closer io.Closer
}

func (s *sectionReadCloser) Close() error {
	return s.closer.Close()
}

type remapInfo struct {
	fs.ObjectInfo
	remote string
}

func (r *remapInfo) Remote() string { return r.remote }

func sanitizeFsName(raw string) string {
	raw = strings.TrimSpace(strings.TrimSuffix(raw, ":"))
	if raw == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range raw {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "_")
}

func dirEntryToMeta(ctx context.Context, de fs.DirEntry) metadb.Entry {
	rawRemote := metadb.NormalizePath(de.Remote())
	canonical := metadb.DecodeRemotePath(rawRemote)
	_, name := metadb.SplitParentAndName(canonical)
	id := ""
	if ider, ok := de.(fs.IDer); ok {
		id = ider.ID()
	}
	if id == "" {
		id = "path:" + strings.ToLower(rawRemote)
	}
	_, isDir := de.(fs.Directory)
	var qxh string
	size := de.Size()
	if !isDir {
		if obj, ok := de.(fs.ObjectInfo); ok {
			if h, err := obj.Hash(ctx, onedrive.QuickXorHashType); err == nil {
				if norm, nErr := blobcache.NormalizeQuickXorHash(h); nErr == nil {
					qxh = norm
				}
			}
		}
	} else {
		size = 0
	}
	return metadb.Entry{
		ItemID:       id,
		Path:         canonical,
		RemotePath:   rawRemote,
		Name:         name,
		IsDir:        isDir,
		Size:         size,
		ModTime:      de.ModTime(ctx),
		QuickXorHash: qxh,
		SyncState:    metadb.SyncClean,
		RemoteHash:   qxh,
		RemoteSize:   size,
	}
}
