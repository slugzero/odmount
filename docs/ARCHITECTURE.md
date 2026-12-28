# ODmount Architecture

This document defines the architecture, data flow, and component boundaries of **ODmount** (`odmntd` daemon + `odmnt` CLI + embedded Web UI).

## 1. Design Goals

1. **Minimal Maintenance / Maximum Reuse:** Consume `github.com/rclone/rclone` (`backend/onedrive`) and `github.com/hanwen/go-fuse/v2` unmodified via `go.mod` (Zero-Fork) and compile with `CGO_ENABLED=0` (Zero-CGo).
2. **Instant Offline Mount & Offline Writeback:** Mount the full OneDrive directory tree immediately at boot from a local SQLite database without waiting for network connectivity. Cached reads and local mutations (`Create`, `Write`, `Mkdir`, `Unlink`, `Rmdir`, `Rename`, `Symlink`) work offline and synchronize in the background on reconnect.
3. **Local File Access & Kernel Locking:** Open locally cached and newly created files directly as host OS file descriptors (`fusefs.NewLoopbackFileFromOS`), delegating reads (`splice`), writes (`pwrite`), kernel page caching (`FOPEN_KEEP_CACHE`), and `flock(2)` / POSIX OFD `fcntl(2)` locks straight to the underlying filesystem.
4. **Dirty `QuickXorHash` Writeback & Hierarchical Folder Tombstones:** Skip uploads when rewritten files produce an unchanged `QuickXorHash`, and coalesce recursive folder deletions (`rm -rf`) into a single OneDrive `Purge` (`DELETE /items/{folderId}`) with ancestor checks before every sync task.
5. **First-Class Pinning & Conflict Preservation:** Pin files or subtrees so they stay hydrated and immune from LRU eviction. Concurrent offline/cloud edit conflicts preserve the local copy as `<name>.conflict-<UTC><ext>`, upload it, and track it in SQLite for CLI and Web UI resolution.
6. **Decoupled Control Plane & Emergency Dump:** Expose all management operations over a local Unix Domain Socket (`pkg/ipc`) shared by `odmnt` and the embedded Web UI, including `odmnt dump` (`--offline-only`).

---

## 2. Layer Stack

```text
┌─────────────────────────────────────────────────────────────────┐
│ Linux Kernel VFS (/dev/fuse + Kernel Page Cache + OFD/flock)    │
├═════════════════════════════════════════════════════════════════╡
│ internal/mount      (Direct go-fuse/v2/fs InodeEmbedder,        │
│                      LoopbackFile OS-FD handles, READDIRPLUS,   │
│                      POSIX chmod/chown, .rclonelink symlinks)   │
├─────────────────────────────────────────────────────────────────┤
│ internal/pinfs      (Local-first coordinator, in-memory perm    │
│                      inheritance + LWW .odmnt.perm, 4 upload    │
│                      workers + structure worker)                │
│   ├── internal/metadb     (Pure-Go SQLite WAL: entries, pins,   │
│   │                        blobs, tombstones, conflicts, state) │
│   ├── internal/blobcache  (Opaque blob store, stable blob_key,  │
│   │                        RAM-batched LRU, pin/dirty immunity) │
│   ├── internal/syncer     (Async remote init, /delta poller,    │
│   │                        conflict forking, kernel notify)     │
│   ├── internal/control    (Unix socket HTTP/JSON + SSE + WebUI) │
│   └── internal/profiler   (On-demand pprof/trace & op metrics)  │
├═════════════════════════════════════════════════════════════════╡
│ rclone/backend/onedrive (Upstream: OAuth2, Graph, SharePoint,   │
│                          429 pacer, chunked upload, Purge/Move) │
└─────────────────────────────────────────────────────────────────┘
```

### Data & Sync Flow
* **Local Read/Write Fast Path:** Once a file exists in `blobcache` (hydrated on demand, pinned, or newly created), `internal/mount` opens the backing `.blob` file and wraps it in `go-fuse`'s `LoopbackFile`. Verified cached read-only blobs defer `os.OpenFile` until the first `Read`, `Fsync`, `Lseek`, lock, or `Setattr` while keeping open-handle eviction immunity. Online read-only opens of uncached remote files defer on-demand hydration until the first `Read`, lock, or `Lseek` so `open(O_RDONLY)` → `fstat` → `close` downloads nothing (offline uncached opens still return `ENETUNREACH` immediately). Materialized and writable handles share the host inode, so `pread`/`pwrite`, `mmap`, `FOPEN_KEEP_CACHE`, `flock(2)`, and byte-range OFD `fcntl(2)` locks run directly against the host filesystem with zero SQLite writes on the read path (LRU timestamps batch in RAM).
* **Giant Unpinned Streams:** Read-only opens on unpinned files larger than `256 MiB` stream via HTTP Range requests without blocking on a full download.
* **POSIX Permissions & Hierarchical Inheritance (`internal/pinfs/perm.go`):** OneDrive does not store native POSIX mode or owner/group fields. ODmount persists overrides only where attributes deviate from inherited defaults (`0755` dirs, `0644` files, `--uid`/`--gid`) inside a hidden per-folder `.odmnt.perm` file (`"self"` for the folder, `"entries"` for direct non-directory children), removing `.odmnt.perm` whenever a folder reverts to defaults. `ResolvePermissions` walks an in-memory override map loaded from the covering partial index `idx_entries_perm_overrides_cov` and updated incrementally on mutations with zero SQLite queries on `stat`/`Lookup`. Concurrent `.odmnt.perm` updates merge entry-by-entry via Last-Write-Wins (`updated_at` nanoseconds) during `/delta` without generating conflict copies.
* **Ignore Rules (`.odignore`, `internal/pinfs/ignore.go`):** Visible, synced `.odignore` files (at root or any subdirectory, `.gitignore` syntax) are indexed via the partial index `idx_entries_odignore`, hydrated during `/delta` before `HydratePinned`, and compiled into a lock-free `atomic.Pointer` snapshot. Matching local entries are detached/local-only (never uploaded, local `rm` skips remote tombstones, omitted from `.odmnt.perm`, excluded from queued transfer counts, and protected from LRU eviction while dirty/pending); matching already-remote entries remain visible on the mount (and readable on demand), are skipped by `HydratePinned`, and are never auto-deleted. `.odignore` and `.odmnt.perm` can never be ignored. `odmnt prune-remote` (`POST /v1/remote/prune-suppressed`, `internal/pinfs/prune.go`) previews or deletes remote copies of ignored or `root`-owned items while keeping locally cached copies as `local:` entries (with `--detach` to download uncached matches first).
* **Special Files (FIFOs, Unix Sockets, Devices):** Special-file kind is encoded in bits 13–14 of `entries.perm_mode` (above `PermModeExplicitBit = 0x1000`): `KindRegular` (`0`), `KindFIFO` (`1`), and `KindSocket` (`2`), requiring no SQLite schema migration. FIFOs are stored on OneDrive as 0-byte regular files with `"type": "fifo"` in the parent directory's `.odmnt.perm` entry rule (LWW-merged; unknown or `"socket"` types from remote JSON are ignored). Unix sockets are stored as `local:`-prefixed `SyncClean` entries with no blob and are never uploaded or emitted in `.odmnt.perm`. Non-regular kinds derive a distinct `st_ino` (`itemID + "|fifo"` / `"|socket"`) so a remote file transitioning from regular to FIFO receives a fresh inode. Character/block devices and `rdev != 0` return `EPERM`. `odmnt dump` recreates FIFOs via `mkfifo` and skips sockets.
* **Case-Sensitive Local Namespace over Case-Insensitive OneDrive (`internal/metadb/casecodec.go`):** Local FUSE paths, `entries.path` (`UNIQUE`), `pins`, and `.odmnt.perm` rules are strictly case-sensitive (`4c.xml` and `4C.xml`, or `res/` and `Res/`, coexist with distinct inodes). Each entry also stores `remote_path` (`remote_path_lower UNIQUE`) for OneDrive I/O. Non-colliding items keep their exact original OneDrive names; when a sibling or directory collides case-insensitively on OneDrive, `metadb` deterministically encodes the colliding segment with `.odmnt-case-<6hex>` (first 3 bytes of `SHA-256(exact_local_name)`), preserving file extensions (`4C.odmnt-case-<6hex>.xml`), keeping `.rclonelink` outermost, and appending at the end for dotfiles and directories. `/delta` and bootstrap discovery decode these segments back to exact local paths with zero sidecar files. Deleting an unencoded sibling leaves any encoded sibling untouched on OneDrive.
* **In-Memory Metadata Acceleration (`internal/metadb`):** Sharded write-through read caches (`pathCache`/`idCache`) use singleflight directory warming and subtree-scoped eviction on small directory renames (`<= 512` descendants, non-dir-displacing), preserving unrelated cached paths. An incremental RAM tombstone mirror, deferred batched dirty-ID cache-stats reconciliation, and lock-free empty fast paths for tombstones, `remote_trash`, and pending `orig_path` moves avoid repeated SQLite scans. Writers serialize `tx.Commit()` with post-commit stats and read-cache updates via `commitMu`.
* **Cloud Quota in `Statfs`:** `syncer` refreshes OneDrive quota via `fs.Abouter` every `5m` and on reconnect and persists it in `sync_state` for offline boot; `internal/mount` reports it from `statfs` with fallback to the local cache filesystem.
* **Decoupled Background Sync Pool (`internal/pinfs`):**
  1. **Structure Worker (Coalesced Tombstones & Directories):** `Unlink` and `Rmdir` remove rows from `entries` in microseconds and record monotonic deletion generations in `tombstones`. Removing a parent directory coalesces all child tombstones in the same SQLite transaction, cancels in-flight uploads under that prefix, and issues a single `Purge` on OneDrive before syncing dirty `Mkdir` / `DirMove` operations.
  2. **Persistent Independent File Workers (`--transfers`, default `4`):** Each worker runs its own continuous self-pulling loop against a paged dirty-file prefetch buffer (`idx_entries_dirty_order`), without central batch barriers or head-of-line blocking on unrelated tombstones/directories. Each worker checks monotonic tombstone generations, skips unchanged `QuickXorHash` writes, tracks blob write epochs in RAM (avoiding redundant pre/post-upload disk re-hashing), and aborts immediately on offline transitions or `90s` socket stalls so transfers resume cleanly on reconnect.

---

## 3. Storage Layout

All paths follow the XDG Base Directory Specification (overridable via `odmntd` CLI flags; see [CONFIGURATION.md](CONFIGURATION.md)):

* **Config:** flags only; OneDrive credentials live in Rclone's `rclone.conf`
* **Metadata DB:** `$XDG_DATA_HOME/odmnt/meta.db` (SQLite WAL: `entries`, `pins`, `blobs`, `tombstones`, `conflicts`, `sync_state`)
* **Control Socket:** `$XDG_RUNTIME_DIR/odmnt/odmntd.sock` (mode `0600`)
* **Cache Directory:** `$XDG_CACHE_HOME/odmnt/` (or custom path on a separate partition/disk)
  * `blobs/<xx>/<blob_key>.blob` — Opaque cached file contents addressed by a stable `blob_key` (preserved across renames, moves, and provisional `pending:*` to OneDrive ID rebinds)
  * `tmp/` — Atomic download staging files before verification and `os.Rename` into `blobs/`

---

## 4. Key Invariants

1. **Pin, Dirty & Root-Local Immunity Invariant:** Blobs covered by a pin rule, marked dirty (`sync_state != 'clean'`), owned by `root` while `--sync-root-files=false`, or currently open (`inUse > 0`) MUST NEVER be deleted by the LRU evictor or `odmnt evict`. Root-owned items remain strictly local-only unless `--sync-root-files` is set or ownership is changed to a non-root user.
2. **Offline Boot Invariant:** `odmntd` MUST mount the FUSE filesystem before making any network call. Network errors switch `syncer` into background retry mode without blocking local reads or queued local writes.
3. **Atomic Remote Ingestion Invariant:** Remote downloads live in `tmp/` and only enter `blobs/` after size and `QuickXorHash` verification succeed.
4. **Reconnect Conflict Safety:** On reconnect, `syncer` polls `/delta` while holding background writeback so concurrent remote edits on locally dirty files are detected and preserved as tracked `<name>.conflict-<UTC><ext>` copies before uploads run.
5. **Control Plane Completeness:** Every user action in the embedded Web UI uses the exact same `pkg/ipc` API endpoints as `odmnt` CLI.

---

## 5. POSIX Compatibility & Known Limitations

ODmount supports case-sensitive local paths, pre-1970 timestamps, symlinks (`.rclonelink`), FIFOs (synced via `.odmnt.perm`), local-only Unix sockets, POSIX `chmod`/`chown` (`0777`), `O_TRUNC`/`O_EXCL`, sparse `lseek`/`fallocate`, `mmap`, and kernel `flock`/`fcntl` OFD locks. The following POSIX features are not supported or differ from a native local filesystem:

* **No Hard Links:** `link(2)` is not implemented (`ENOSYS`); `st_nlink` is reported as `1` for files and `2` for directories (`st_size = 0` for directories).
* **No Extended Attributes or ACLs:** `getxattr`/`setxattr`/`listxattr`/`removexattr` and POSIX ACLs are not implemented.
* **No Device Nodes or `RENAME_EXCHANGE`:** Block/char device nodes (`rdev != 0`) return `EPERM`, and `renameat2(..., RENAME_EXCHANGE)` returns `ENOSYS` (`RENAME_NOREPLACE` is supported).
* **Mode Bits Masked to `0777`:** `setuid`, `setgid`, and sticky bits (`S_ISUID`/`S_ISGID`/`S_ISVTX`) are stripped and not synced via `.odmnt.perm`.
* **Timestamps:** `atime`, `ctime`, and `mtime` are all reported from the entry's `mtime`; independent `atime`/`ctime` updates are not persisted, parent directory `mtime` is not automatically bumped on child add/remove/rename, and OneDrive truncates uploaded timestamps to whole-second precision.
* **Reserved Names & OneDrive Path Limits:** `.odmnt.perm` is reserved and returns `EPERM`; filenames ending in `.rclonelink` are treated as symlinks. OneDrive also enforces cloud-side path length (~400 characters) and invalid character / Windows reserved name restrictions during upload (partially mitigated by Rclone's `onedrive` encoding).
