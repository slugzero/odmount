// Package ipc defines the versioned HTTP/JSON and SSE contract over the local
// Unix Domain Socket shared by odmntd, the odmnt CLI, the browser UI, and tests.
package ipc

import "time"

// HydrationState describes whether an entry's content is stored in the local opaque cache.
type HydrationState string

const (
	StateHollow       HydrationState = "hollow"      // Metadata cached in SQLite; content in cloud only
	StateDownloading  HydrationState = "downloading" // Background hydration or on-demand download active
	StateHydrated     HydrationState = "hydrated"    // Verified content available locally in blobs/
	StateStale        HydrationState = "stale"       // Remote changed; awaiting re-hydration or lazy refresh
	StateQueuedUpload HydrationState = "queued"      // Written locally; awaiting background sync upload
	StateUploading    HydrationState = "uploading"   // Actively uploading from local cache to OneDrive
)

// PinMode describes the pin state of an entry.
type PinMode string

const (
	PinNone      PinMode = "unpinned"
	PinDirect    PinMode = "pinned"
	PinInherited PinMode = "inherited" // Pinned via an ancestor folder rule
)

// UploadTransfer reports byte-level progress for an active upload to OneDrive.
type UploadTransfer struct {
	Path          string `json:"path"`
	UploadedBytes int64  `json:"uploaded_bytes"`
	TotalBytes    int64  `json:"total_bytes"`
}

// DownloadTransfer reports byte-level progress for an active download from OneDrive.
type DownloadTransfer struct {
	Path            string `json:"path"`
	DownloadedBytes int64  `json:"downloaded_bytes"`
	TotalBytes      int64  `json:"total_bytes"`
}

// ConflictInfo describes an unresolved sync conflict where local offline/dirty edits
// collided with a concurrent remote OneDrive change and were preserved in ConflictPath.
type ConflictInfo struct {
	ID           string    `json:"id"`
	OriginalPath string    `json:"original_path"`
	ConflictPath string    `json:"conflict_path"`
	DetectedAt   time.Time `json:"detected_at"`
}

// ResolveConflictRequest is sent to DELETE /v1/conflicts.
type ResolveConflictRequest struct {
	ID string `json:"id"`
}

// StatusResponse is returned by GET /v1/status.
type StatusResponse struct {
	Version                     string             `json:"version"`
	Remote                      string             `json:"remote"`
	MountPoint                  string             `json:"mount_point"`
	CacheDir                    string             `json:"cache_dir"`
	Online                      bool               `json:"online"`
	Bootstrapped                bool               `json:"bootstrapped"`
	Syncing                     bool               `json:"syncing"`
	SyncPages                   int64              `json:"sync_pages,omitempty"`
	SyncItems                   int64              `json:"sync_items,omitempty"`
	ReadOnlyOffline             bool               `json:"read_only_offline"`
	CacheUsedBytes              int64              `json:"cache_used_bytes"`
	CachePinnedBytes            int64              `json:"cache_pinned_bytes"`
	CacheUnpinnedBytes          int64              `json:"cache_unpinned_bytes"`
	CacheDirtyBytes             int64              `json:"cache_dirty_bytes,omitempty"`
	CacheUnpinnedProtectedBytes int64              `json:"cache_unpinned_protected_bytes,omitempty"`
	CacheMaxBytes               int64              `json:"cache_max_bytes"`
	CachedBlobCount             int                `json:"cached_blob_count"`
	OverQuotaWarning            bool               `json:"over_quota_warning"`
	ActiveDownloads             int                `json:"active_downloads"`
	Downloads                   []DownloadTransfer `json:"downloads,omitempty"`
	PendingPinJobs              int                `json:"pending_pin_jobs"`
	ActiveUploads               int                `json:"active_uploads"`
	QueuedUploads               int                `json:"queued_uploads"`
	Uploads                     []UploadTransfer   `json:"uploads,omitempty"`
	RemoteTrashCount            int                `json:"remote_trash_count,omitempty"`
	ConflictCount               int                `json:"conflict_count,omitempty"`
	Conflicts                   []ConflictInfo     `json:"conflicts,omitempty"`
	LastDeltaSync               time.Time          `json:"last_delta_sync,omitempty"`
	WebUIURL                    string             `json:"webui_url,omitempty"`
}

// EntryStatus describes a single file or directory in GET /v1/entries.
type EntryStatus struct {
	ItemID           string         `json:"item_id"`
	Path             string         `json:"path"`
	Name             string         `json:"name"`
	IsDir            bool           `json:"is_dir"`
	Size             int64          `json:"size"`
	UploadedBytes    int64          `json:"uploaded_bytes,omitempty"`
	DownloadedBytes  int64          `json:"downloaded_bytes,omitempty"`
	ModTime          time.Time      `json:"mod_time"`
	Pin              PinMode        `json:"pin"`
	Hydration        HydrationState `json:"hydration"`
	Conflict         bool           `json:"conflict,omitempty"`
	LocalOnly        bool           `json:"local_only,omitempty"`
	SuppressedReason string         `json:"suppressed_reason,omitempty"` // "ignored", "root", or "local"
}

// PathRequest is sent to POST /v1/pins, DELETE /v1/pins, and POST /v1/cache/evict.
type PathRequest struct {
	Path      string `json:"path"`
	Recursive bool   `json:"recursive"`
}

// EvictResponse is returned by POST /v1/cache/evict.
type EvictResponse struct {
	FreedBytes int64 `json:"freed_bytes"`
}

// DumpRequest is sent to POST /v1/dump.
type DumpRequest struct {
	SourcePath  string `json:"source_path"`
	TargetDir   string `json:"target_dir"`
	OfflineOnly bool   `json:"offline_only"`
}

// DumpResponse summarizes a completed export operation.
type DumpResponse struct {
	FilesExportedFromCache  int   `json:"files_exported_from_cache"`
	FilesExportedFromRemote int   `json:"files_exported_from_remote"`
	FilesSkippedOffline     int   `json:"files_skipped_offline"`
	BytesWritten            int64 `json:"bytes_written"`
}

// PruneRemoteRequest is sent to POST /v1/remote/prune-suppressed.
type PruneRemoteRequest struct {
	Path            string `json:"path,omitempty"`
	Only            string `json:"only,omitempty"` // "all" (default), "ignored", or "root"
	IncludeUncached bool   `json:"include_uncached,omitempty"`
	Detach          bool   `json:"detach,omitempty"` // Download uncached matches into local cache before deleting remote copy
	Apply           bool   `json:"apply,omitempty"`
}

// PruneRemoteItem describes one remote item matched by prune-suppressed.
type PruneRemoteItem struct {
	Path   string `json:"path"`
	IsDir  bool   `json:"is_dir,omitempty"`
	Size   int64  `json:"size,omitempty"`
	Reason string `json:"reason"` // "ignored", "root", or "root,ignored"
	Cached bool   `json:"cached"`
	Action string `json:"action"` // "keep_local", "detach_remote", "delete_remote", "skip_uncached", "deleted", "error"
	Error  string `json:"error,omitempty"`
}

// PruneRemoteResponse summarizes a dry-run preview or executed prune-suppressed operation.
type PruneRemoteResponse struct {
	Applied         bool              `json:"applied"`
	MatchedCount    int               `json:"matched_count"`
	MatchedBytes    int64             `json:"matched_bytes"`
	CachedCount     int               `json:"cached_count"`
	UncachedCount   int               `json:"uncached_count"`
	HydratedFiles   int               `json:"hydrated_files"`
	DeletedFiles    int               `json:"deleted_files"`
	DeletedDirs     int               `json:"deleted_dirs"`
	KeptLocalFiles  int               `json:"kept_local_files"`
	SkippedUncached int               `json:"skipped_uncached"`
	ErrorCount      int               `json:"error_count"`
	Truncated       bool              `json:"truncated,omitempty"`
	Items           []PruneRemoteItem `json:"items"`
}

// PruneRemoteEvent is one NDJSON line streamed by POST /v1/remote/prune-suppressed
// when the client sends Accept: application/x-ndjson.
type PruneRemoteEvent struct {
	Done    int                  `json:"done,omitempty"`
	Total   int                  `json:"total,omitempty"`
	Item    *PruneRemoteItem     `json:"item,omitempty"`
	Summary *PruneRemoteResponse `json:"summary,omitempty"`
	Error   string               `json:"error,omitempty"`
}

// UIStartResponse is returned by POST /v1/ui/start over the Unix control socket.
type UIStartResponse struct {
	URL string `json:"url"`
}

// WebURLResponse is returned by GET /v1/weburl?path=...
type WebURLResponse struct {
	Path   string `json:"path"`
	ItemID string `json:"item_id"`
	WebURL string `json:"web_url"`
}

// ProfileStartRequest is sent to POST /v1/debug/session/start (Unix socket only).
type ProfileStartRequest struct {
	Trace                bool `json:"trace,omitempty"`
	MaxDurationSec       int  `json:"max_duration_sec,omitempty"`
	BlockProfileRate     int  `json:"block_profile_rate,omitempty"`
	MutexProfileFraction int  `json:"mutex_profile_fraction,omitempty"`
}

// ProfileSessionStatus is returned by POST /v1/debug/session/start and GET /v1/debug/session/status.
type ProfileSessionStatus struct {
	Active       bool           `json:"active"`
	AutoStopped  bool           `json:"auto_stopped,omitempty"`
	TraceEnabled bool           `json:"trace_enabled,omitempty"`
	StartedAt    time.Time      `json:"started_at,omitempty"`
	ElapsedSec   float64        `json:"elapsed_sec,omitempty"`
	Report       *ProfileReport `json:"report,omitempty"`
}

// ProfileReport summarizes FUSE operations, SQLite queries, pool wait stats, and Go runtime metrics.
// It intentionally contains no file paths, file contents, or tokens.
type ProfileReport struct {
	StartedAt    time.Time              `json:"started_at"`
	StoppedAt    time.Time              `json:"stopped_at"`
	ElapsedSec   float64                `json:"elapsed_sec"`
	AutoStopped  bool                   `json:"auto_stopped,omitempty"`
	TraceEnabled bool                   `json:"trace_enabled,omitempty"`
	Runtime      ProfileRuntimeStats    `json:"runtime"`
	DBPool       *ProfileDBPoolPair     `json:"db_pool,omitempty"`
	ReadCache    *ProfileReadCacheStats `json:"read_cache,omitempty"`
	FUSEOps      []ProfileOpStat        `json:"fuse_ops"`
	DBOps        []ProfileOpStat        `json:"db_ops"`
	SlowOps      []ProfileSlowOp        `json:"slow_ops,omitempty"`
}

// ProfileReadCacheStats captures SQLiteStore in-memory read-cache counter deltas.
type ProfileReadCacheStats struct {
	HitsDelta             int64 `json:"hits_delta"`
	MissesDelta           int64 `json:"misses_delta"`
	InvalidationsDelta    int64 `json:"invalidations_delta"`
	DirWarmQueriesDelta   int64 `json:"dir_warm_queries_delta"`
	DirWarmCoalescedDelta int64 `json:"dir_warm_coalesced_delta"`
}

// ProfileRuntimeStats captures Go runtime, memory allocation, GC, and goroutine deltas.
type ProfileRuntimeStats struct {
	NumCPU          int     `json:"num_cpu"`
	GOMAXPROCS      int     `json:"gomaxprocs"`
	GoroutinesStart int     `json:"goroutines_start"`
	GoroutinesEnd   int     `json:"goroutines_end"`
	TotalAllocBytes uint64  `json:"total_alloc_bytes"`
	Mallocs         uint64  `json:"mallocs"`
	Frees           uint64  `json:"frees"`
	HeapAllocBytes  uint64  `json:"heap_alloc_bytes"`
	HeapObjects     uint64  `json:"heap_objects"`
	NumGC           uint32  `json:"num_gc"`
	GCPauseTotalMs  float64 `json:"gc_pause_total_ms"`
	GCPauseMaxMs    float64 `json:"gc_pause_max_ms"`
}

// ProfileDBPoolStats captures sql.DBStats snapshot fields and wait deltas for a pool.
type ProfileDBPoolStats struct {
	MaxOpen             int     `json:"max_open"`
	Open                int     `json:"open"`
	InUse               int     `json:"in_use"`
	Idle                int     `json:"idle"`
	WaitCountDelta      int64   `json:"wait_count_delta"`
	WaitDurationMsDelta float64 `json:"wait_duration_ms_delta"`
}

// ProfileDBPoolPair pairs the separate SQLite read and write connection pool stats.
type ProfileDBPoolPair struct {
	Read  ProfileDBPoolStats `json:"read"`
	Write ProfileDBPoolStats `json:"write"`
}

// ProfileOpStat aggregates counts and latency percentiles for a single FUSE or DB operation.
type ProfileOpStat struct {
	Op       string  `json:"op"`
	IsWrite  bool    `json:"is_write,omitempty"`
	Count    int64   `json:"count"`
	NotFound int64   `json:"not_found"`
	Errors   int64   `json:"errors"`
	TotalUs  int64   `json:"total_us"`
	MeanUs   float64 `json:"mean_us"`
	MinUs    int64   `json:"min_us"`
	P50Us    int64   `json:"p50_us"`
	P95Us    int64   `json:"p95_us"`
	P99Us    int64   `json:"p99_us"`
	MaxUs    int64   `json:"max_us"`
}

// ProfileSlowOp records a single unusually slow FUSE or DB operation (without paths).
type ProfileSlowOp struct {
	Layer      string `json:"layer"`
	Op         string `json:"op"`
	IsWrite    bool   `json:"is_write,omitempty"`
	DurationUs int64  `json:"duration_us"`
	OffsetMs   int64  `json:"offset_ms"`
	Code       string `json:"code,omitempty"`
}
