// Package pinfs coordinates local SQLite metadata (internal/metadb), the opaque
// content cache (internal/blobcache), persistent parallel background file upload
// workers, a dedicated tombstone/directory structure worker, and the upstream
// OneDrive Rclone fs.Fs backend.
//
// Responsibilities:
//   - Serve directory listings, lookups, and local mutations immediately from
//     internal/metadb and internal/blobcache both online and offline.
//   - Expose real host OS file descriptors on hydrated/created blobs for direct
//     FUSE LoopbackFile reads, writes, and kernel file locking.
//   - Skip redundant uploads when a rewritten file's QuickXorHash matches OneDrive,
//     and coalesce recursive folder deletions (`rm -rf`) via hierarchical tombstones
//     and ancestor checks into a single OneDrive Purge request.
package pinfs
