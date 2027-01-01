# ODmount – Daemon Configuration

`odmntd` is configured exclusively via command-line flags; there is no daemon config file.
Under `systemd --user` you set the flags in the unit's `ExecStart=` line (see [§5](#5-running-under-systemd---user)).
The `odmnt` CLI needs no configuration; it finds the daemon via the Unix socket.

OneDrive authentication uses Rclone's `rclone.conf` format; run `odmnt setup` or reuse an existing remote ([§1](#1-one-time-setup-onedrive-remote)).

---

## 1. One-time setup: OneDrive remote

ODmount reads the OAuth token of a remote of type `onedrive` in `rclone.conf`. Run the setup command:

```bash
odmnt setup                  # creates [onedrive] (or: odmntd setup [flags] [remote-name])
odmnt setup work             # creates [work]
odmnt setup --reconnect      # refreshes OAuth token for [onedrive] and triggers sync if running
odmnt setup --headless       # headless login: open printed URL on another device and paste redirect URL
odmnt setup --reconnect --headless
odmnt setup --force          # overwrites an existing remote with the same name
odmnt setup --region de      # optional cloud region: global, us, de, cn
```

`odmnt setup` delegates to the sibling `odmntd setup` binary (keeping `odmnt` small while sharing one implementation).

| Aspect | Details |
| :--- | :--- |
| Config file | Rclone's default (`~/.config/rclone/rclone.conf`). Rclone's `RCLONE_CONFIG` environment variable is honoured by the Rclone libraries ODmount uses. |
| Account types | Personal, Business and SharePoint libraries (whatever the Rclone OneDrive backend supports). |
| Token refresh | Handled by Rclone's OAuth code; refreshed tokens are written back to `rclone.conf`. |
| Re-login | If the refresh token expires/gets revoked, run `odmnt setup --reconnect` (or `odmntd setup --reconnect <name>`). When invoked via `odmnt setup`, it triggers `odmnt sync` automatically if the daemon is running. |
| Interactive auth | The running `odmntd` daemon never opens a browser or prompts. Until a valid token exists it stays offline (the mount still works from the local cache). |

> [!NOTE]
> The `/delta` change feed needs a `drive_id` in the remote. `odmnt setup` stores it automatically for OneDrive remotes. If it is missing (or the remote uses the China region), ODmount falls back to a full tree walk instead of `/delta`.

---

## 2. Flag reference

```bash
odmntd [flags]
```

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--remote` | `onedrive:` | Rclone remote spec. Bare names and names with spaces (e.g. `"My OneDrive"` or `"My OneDrive:"`) are normalized automatically; `onedrive:Subfolder` mounts only that subfolder. |
| `--mount` | `~/OneDrive` | FUSE mountpoint. Created if missing. Should be empty and not already mounted. |
| `--volname` | `""` (auto) | Custom display label for desktop file managers via virtual `/.xdg-volume-info` (`""` = `<remote> (<OneDrive account>)`, falling back to `<remote>` offline before first sync). |
| `--cache-dir` | `$XDG_CACHE_HOME/odmnt` (else `~/.cache/odmnt`) | Opaque content cache (see [§3](#3-on-disk-layout)). May be on another disk/partition. |
| `--db-path` | `$XDG_DATA_HOME/odmnt/meta.db` (else `~/.local/share/odmnt/meta.db`) | SQLite metadata DB (directory tree, pins, delta token). **Keep this if you want instant offline boot.** |
| `--socket` | `$XDG_RUNTIME_DIR/odmnt/odmntd.sock` | Unix socket for `odmnt` and the Web UI API (mode `0600`). |
| `--max-cache-size` | `20G` | Quota for **unpinned** cached files (LRU eviction, including dirty and local-only unpinned files). All pinned files sit on top of this cap. `0` = unlimited. Accepts Rclone size suffixes (`500M`, `20G`, `1T`). |
| `--transfers` | `4` | Number of parallel background file uploads and pin hydration downloads. |
| `--write-back` | `5s` | Settle delay after `close()` before uploading dirty local writes to OneDrive (allows `cp -p` / file managers to apply `utimensat` timestamps first and skips uploads when `QuickXorHash` is unchanged; failed uploads retry automatically). |
| `--trash-retention` | `0` (auto) | Retention window for remote recycle-bin references in `.Trash-<uid>` (`0` = auto-detect: `30d` for OneDrive Personal, `93d` for Business/SharePoint). On expiry, uncached placeholders and matching `.trashinfo` files are pruned; locally cached files keep their trash copy and drop only the remote reference. |
| `--poll-interval` | `30s` | How often to poll OneDrive `/delta` while online. While offline the daemon retries every 5 s (fixed). |
| `--ui-listen` | `127.0.0.1:8765` | Loopback-only address for the on-demand embedded Web UI (`http://127.0.0.1:8765`); non-loopback addresses are refused. **Not bound at startup** — starts only when `odmnt ui` is invoked (with a fresh per-session token), auto-shuts down after 10 minutes idle with no browser SSE tab open, and can be stopped immediately via `odmnt ui stop`. Use `127.0.0.1:0` to pick a random free port, or `""` to disable the TCP UI completely. |
| `--log-level` | `info` | Console log verbosity (`debug`, `info`, `warn`, `error`). `info` logs sync, upload, and download queue/transfer lifecycle sizes and OneDrive throttle events (`429`/`503` and Rclone pacer rate limits); file paths are logged only at `debug`. |
| `--allow-other` | `false` | Let other OS users access the mount (requires `user_allow_other` in `/etc/fuse.conf` unless running as `root`). Enables multi-user FUSE UID exposure (`chown`). Note: default `0755`/`0644` modes expose files read-only to other local users unless restricted (e.g. `chmod 700 ~/OneDrive`, persisted via `.odmnt.perm`). |
| `--uid` | `-1` | Default owner UID for mounted files (`-1` = daemon process UID). Set e.g. `--uid 1000` when mounting as `root` with `--allow-other`. |
| `--gid` | `-1` | Default group GID for mounted files (`-1` = daemon process GID). Set e.g. `--gid 1000` when mounting as `root` with `--allow-other`. |
| `--sync-root-files` | `false` | Upload `root`-owned (UID `0`) files and folders to OneDrive. By default (`false`), items whose effective owner is `root` work locally and are immune from LRU eviction, but stay strictly local-only and are excluded from OneDrive uploads. |
| `--debug-fuse` | `false` | Verbose FUSE protocol logging (very noisy; for debugging only). |
| `--version` | – | Print version and exit. |

Environment variables:

| Variable | Used by | Effect |
| :--- | :--- | :--- |
| `ODMNT_SOCKET` | `odmnt` | Socket path to talk to (needed if you started `odmntd` with a non-default `--socket`). |
| `XDG_CACHE_HOME`, `XDG_DATA_HOME`, `XDG_RUNTIME_DIR` | `odmntd` | Base directories for the defaults above. |
| `RCLONE_CONFIG` | Rclone libs | Alternative `rclone.conf` location. |

### Built-in behaviour

| Setting | Value |
| :--- | :--- |
| Local file access & locking | Direct `go-fuse/v2` `LoopbackFile` OS-FD passthrough on `<cache-dir>/blobs/` (`splice` reads, lock-free `pwrite`, `FOPEN_KEEP_CACHE`, `FOPEN_NOFLUSH` on read-only opens, `FOPEN_CACHE_DIR`, `ExplicitDataCacheControl`, `EnableSymlinkCaching`, `READDIRPLUS`, `MaxBackground=64`, deterministic `st_ino`, and native Linux `flock(2)` + OFD `fcntl(2)` locks). Verified cached read-only blobs defer `os.OpenFile` until first `Read`/`Fsync`/`Lseek`/lock/`Setattr` while keeping open-handle eviction immunity. |
| POSIX permissions & ownership | Hierarchical per-folder `.odmnt.perm` metadata files (hidden in FUSE and Web UI, omitted/deleted when all attributes match inherited defaults). Baseline is `0755` for directories and `0644` for files (`--uid` / `--gid`). Subdirectories inherit parent `(mode, owner, group)` 1:1; files inherit `(parentMode & 0666, owner, group)` unless overridden (e.g. `chmod +x`). Concurrent `.odmnt.perm` changes on multiple devices merge entry-by-entry via Last-Write-Wins (`updated_at` nanoseconds) without creating `.conflict-*` files. Modes are masked to `0777` (no `suid`/`sgid`/`sticky` bits synced from cloud). |
| `root`-owned file guard | When `--sync-root-files=false` (default), files and folders owned by `root` (directly or inherited from a `root`-owned directory) remain local-only: they are never uploaded to OneDrive, excluded from uploaded `.odmnt.perm` files, and protected from cache eviction. Changing ownership to a non-root user via `chown` queues them for upload automatically. |
| Ignore rules (`.odignore`) | Place a visible, synced `.odignore` file (`.gitignore` syntax: comments, `!` negation, trailing `/` for dirs, leading `/` or `/` for anchored paths, `**` globs; see `docs/odignore.example`) at the mount root or in any subfolder. Matching local files/folders are local-only (never uploaded, local `rm` skips remote tombstones, excluded from `.odmnt.perm` and queued upload counts, eviction-immune while dirty/pending). Matching already-remote files remain visible on the mount and readable on demand, are skipped during pin hydration, and are never auto-deleted. `.odignore` and `.odmnt.perm` cannot be ignored. Use `odmnt prune-remote [--apply] [--detach\|--include-uncached] [--only all\|ignored\|root] [path]` to preview or delete existing remote copies of ignored or `root`-owned items (dry-run by default; `--detach` downloads uncached matches locally before deleting remotely; locally cached copies are kept as `local:` entries). |
| Writeback & folder deletes | Asynchronous SQLite-persisted dirty queue (`--write-back`, default `5s`) dispatched across `--transfers` (default `4`) parallel upload workers with `QuickXorHash` no-op upload skip, immediate abort/resume across offline transitions, a `90s` stall watchdog for dead TCP sockets, and hierarchical folder tombstones (`250ms` coalesce window) turning `rm -rf <dir>` into a single OneDrive `Purge` call |
| Interactive download priority | Reads and downloads use a dedicated Rclone upstream client (isolated `pacer`, `dirCache`, and HTTP connection pool) so they do not queue behind upload workers. While an interactive FUSE download is active—plus a `2s` grace window after it finishes—new background uploads and directory mutations pause (already in-flight uploads finish cleanly) and resume automatically once browsing settles |
| Symlinks | Native FUSE POSIX symlinks stored as `<name>.rclonelink` text files on OneDrive (works both online and offline) |
| Special files | **FIFOs** (`mkfifo`) are supported locally and synced to OneDrive as 0-byte files with `"type": "fifo"` in `.odmnt.perm` (until `.odmnt.perm` arrives, a remote FIFO briefly appears as an empty regular file). **Unix sockets** are supported locally only (`local:` entry, never synced). **Character/block devices** and `rdev != 0` return `EPERM`. Note: plain `cp` on a FIFO blocks waiting for a writer on any filesystem; use `cp -a` or `rsync -a` to copy FIFOs as FIFOs. |
| Desktop trash | `.Trash-<uid>` in the mount root is **local-only** and never uploaded or mirrored from OneDrive. Clean locally cached files moved to trash keep both their local blob (immune to LRU eviction) and a `remote_trash` reference: restoring online on OneDrive Personal (or before the delete tombstone flushes) restores remotely via Graph `driveItem:restore` (0 bytes uploaded) and re-attaches the local blob (0 bytes downloaded). If offline after remote deletion, on Business/SharePoint (`EOPNOTSUPP`), after remote recycle-bin purge (`404`), or if edited while in trash, restoring falls back to re-uploading the local blob. Uncached remote files and folders are **never downloaded** when trashed: they are deleted into OneDrive's recycle bin with a lightweight local reference tracking the retention window (`30d` Personal / `93d` Business, or `--trash-retention`), and opening them returns `ENODATA`. On expiry, uncached placeholders and matching `.trashinfo` files are pruned; locally cached files stay in trash with their remote reference removed. Entries restored via the OneDrive web UI transfer any matching local blob onto the live item and clean up the trash entry and `.trashinfo`. |
| Auto-cache on first read | Files **≤ 256 MiB** are fully downloaded, verified (`QuickXorHash`) and cached; larger unpinned read-only files stream via range requests. Pinned and writable files are always fully cached. |
| Kernel attr/entry cache | 1 h, proactively invalidated on local mutations and `/delta` events (`NotifyContent` / `NotifyEntry`, including parent-dir `FOPEN_CACHE_DIR` invalidation) |
| File manager label & icon | Virtual read-only `/.xdg-volume-info` and `/.odmnt-icon.png` served at the FUSE root (hidden from `Readdir`, never uploaded to OneDrive), showing `<remote> (<OneDrive account>)` (cached in SQLite for offline boot) or `--volname` with the embedded ODmount logo |
| Disk space (`statfs`) | Reports OneDrive cloud quota (`total`, `used`, `free`) refreshed every `5m` and on reconnect via `fs.Abouter` and persisted in SQLite (`sync_state`) for offline boot, falling back to the local cache filesystem when unavailable |
| Offline & conflict behaviour | Cached reads and local mutations (`create`, `write` on new/`O_TRUNC`/cached files, `mkdir`, `rename`, `unlink`, `rmdir`, `symlink`) succeed offline and sync on reconnect. Uncached reads (or non-truncating writes to uncached files) return `ENETUNREACH`. If a dirty file also changed on OneDrive while offline, the local version is saved and uploaded as `<name>.conflict-<UTC><ext>` and tracked in `odmnt conflicts` / Web UI. |

---

## 3. On-disk layout

```text
--db-path        meta.db, meta.db-wal, meta.db-shm      # SQLite (WAL). Back this up with the cache or neither.
--cache-dir/
  blobs/<xx>/<blob_key>.blob                            # opaque cached file contents - do not edit directly
  tmp/                                                  # in-flight remote downloads, wiped on startup
--socket         odmntd.sock
```

- **Cache and DB belong together.** If you delete the cache dir but keep the DB (or vice versa), the daemon self-heals (missing blobs are re-downloaded on demand; pinned files are re-hydrated), but it is cleanest to delete both for a full reset.
- **Quota semantics:** `--max-cache-size` only limits *unpinned* data (including unpinned dirty and local-only files). All pinned files sit on top of the cap and are never evicted. LRU eviction runs automatically after downloads, uploads, and `/delta` syncs; `odmnt status` and the Web UI warn only when non-evictable unpinned files exceed `--max-cache-size`.
- **Disk space:** plan for `max-cache-size + size of everything you pin`.

---

## 4. Examples

```bash
# Defaults: whole drive at ~/OneDrive
odmntd

# Only a subfolder, 100 GiB cache on a separate disk, fixed Web UI port
odmntd --remote onedrive:Documents \
       --mount ~/Docs \
       --cache-dir /mnt/bigdisk/odmnt-cache \
       --max-cache-size 100G \
       --ui-listen 127.0.0.1:8765

# Second account/profile side by side (separate mount, DB, cache AND socket!)
odmntd --remote work: --mount ~/OneDrive-Work \
       --db-path ~/.local/share/odmnt-work/meta.db \
       --cache-dir ~/.cache/odmnt-work \
       --socket "$XDG_RUNTIME_DIR/odmnt/work.sock"
ODMNT_SOCKET="$XDG_RUNTIME_DIR/odmnt/work.sock" odmnt status
```

> [!WARNING]
> Never share one `--db-path`/`--cache-dir` between two daemons or two different remotes.

---

## 5. Running under `systemd --user`

`make install-user-service` installs the binaries to `~/.local/bin` and the unit to `~/.config/systemd/user/odmntd.service`.

```bash
systemctl --user enable --now odmntd.service
systemctl --user status odmntd.service
journalctl --user -u odmntd.service -f                 # follow live logs (structured, stderr)
journalctl --user -u odmntd.service -n 100 --no-pager   # last 100 log lines
journalctl --user -u odmntd.service -b --no-pager | grep -E 'level=(WARN|ERROR)|panic'
```

The shipped unit runs `odmntd --remote onedrive: --mount %h/OneDrive`. **Don't edit the installed file**; use a drop-in to change flags (place the `[Service]` block **above** the `"### Edits below this comment will be discarded"` marker, or write `~/.config/systemd/user/odmntd.service.d/override.conf` directly):

```bash
systemctl --user edit odmntd.service
```

```ini
[Service]
ExecStart=
ExecStart=%h/.local/bin/odmntd --remote onedrive: --mount %h/OneDrive --max-cache-size 50G --ui-listen 127.0.0.1:8765
ExecStop=
ExecStop=/usr/bin/fusermount3 -uz %h/OneDrive
```

(Clearing `ExecStart=`/`ExecStop=` first is required to replace rather than append.) Verify the merged unit with `systemctl --user cat odmntd.service` and apply with `systemctl --user daemon-reload && systemctl --user restart odmntd.service`. If you change `--mount`, adjust `ExecStop` accordingly. To start only when you are logged in and have network, the unit already uses `After=network-online.target`; the daemon also works without network.

---

## 6. Security notes

- **Web UI is off by default and requires a fresh session token.** `odmntd` opens no TCP port at startup; the loopback listener starts only when `odmnt ui` is invoked over the `0600` Unix socket, generates a new random session token on each start, auto-stops after 10 minutes idle once no browser SSE connection is active, and can be stopped explicitly with `odmnt ui stop`. While running, it refuses non-loopback `--ui-listen` addresses, checks `Host` (DNS rebinding guard), `Origin` / `Sec-Fetch-Site`, and `Content-Type: application/json` on mutating `/v1/*` calls, and authenticates browser requests via an `HttpOnly; SameSite=Strict` cookie bootstrapped from `/?token=...` (returned only over the Unix socket; never logged or returned on TCP). Use `--ui-listen ""` to disable the TCP UI completely.
- `--allow-other` exposes your OneDrive content **read-only to every local user** under the default `0755` directory / `0644` file modes (`default_permissions`). Leave it off unless needed, or restrict access with `chmod 700 ~/OneDrive` (persisted via `.odmnt.perm`). When mounting as `root` for multi-user access (so `<cache-dir>/blobs/` stays `0700` `root:root` on disk), pass `--allow-other --uid <default-uid> --gid <default-gid>`; `root`-created files stay local-only unless `--sync-root-files` is explicitly enabled.
- Tokens stay in `rclone.conf` (`chmod 600`); ODmount never copies them. The metadata DB contains file names and sizes, the cache contains file contents - both are stored unencrypted under your home directory.

---

## 7. Troubleshooting

| Symptom | Check / fix |
| :--- | :--- |
| `odmnt` says *connect to odmntd socket* | Daemon not running, or non-default `--socket` → set `ODMNT_SOCKET`. |
| Always *OFFLINE* | `odmnt sync` shows the error. Common: remote not found in `rclone.conf`, expired token (`odmnt setup --reconnect`), no network. |
| `Transport endpoint is not connected` on the mountpoint | Stale mount after a crash: `fusermount3 -uz ~/OneDrive`, then restart the daemon. |
| `fusermount3: mount failed` / permission denied | Ensure `/dev/fuse` exists and you're allowed to use FUSE (package `fuse3`); inside containers `/dev/fuse` must be passed through. |
| `--allow-other` fails | Add `user_allow_other` to `/etc/fuse.conf`. |
| Web UI port already in use | Use another port with `--ui-listen 127.0.0.1:<port>`, or `127.0.0.1:0` for a random free port. |
| Cache grows beyond the limit | Pinned data is exempt; check `odmnt status` for the over-quota warning, `odmnt unpin` / `odmnt evict` to free space. |
| Reset everything | Stop the daemon, delete `--db-path` (+ `-wal`/`-shm`) and `--cache-dir`, start again (full re-sync of metadata; pins are lost). |

### Profiling

`odmntd` includes an on-demand profiling suite with zero overhead when idle. All debug and pprof endpoints (`/v1/debug/*`) are exposed strictly on the owner-only (`0600`) Unix socket — never on the localhost TCP Web UI. Output directories are created with mode `0700` and bundle files with mode `0600`; `metrics.json` records operation names, latencies, error counts, Go runtime stats, and SQLite pool stats without file paths, file contents, or tokens.

```bash
odmnt profile start [--trace] [--max-duration 10m]          # begin recording
odmnt profile status                                        # show live metrics
odmnt profile stop [--out <dir>]                            # stop, extract bundle & print report
odmnt profile run [--duration 30s] [--trace] [--out <dir>]  # record for a fixed window (or Ctrl+C)
odmnt profile report <dir>                                  # re-print summary from metrics.json
```

Each bundle contains `metrics.json`, `status.json` (sanitized: omits mountpoint, cache directory, Web UI URL, active transfer paths, and conflict entries), `cpu.pprof`, `heap.pprof`, `allocs.pprof`, `block.pprof`, `mutex.pprof`, `goroutine.pprof`, `goroutine.txt`, and `trace.out` when `--trace` is passed.

For repeatable regression checks, use `make bench` (pure-Go `internal/metadb` micro-benchmarks) and `make bench-fuse` (real `/dev/fuse` end-to-end benchmarks against `native`). Both accept `BENCH_TIME` (default `1x`) and `BENCH_FILTER` (default `.`).

---

## 8. Microsoft 365 Web opener (`odmnt-webopen`)

`odmnt-webopen` is a standalone companion binary (`cmd/odmnt-webopen`, stdlib + `pkg/ipc` only) that opens Microsoft Office files inside an ODmount mount directly in the Microsoft 365 web application. It queries `odmntd` over the Unix socket (`GET /v1/weburl`) to look up the item's Microsoft Graph `webUrl`, flushing pending local edits first when dirty.

Install the binary, icon, and desktop entry (`Exec=... --app-mode %U`) into `~/.local`:

```bash
make install-webopen
```

The installed desktop entry adds **Microsoft 365 Web (ODmount)** to **Open With** and opens Office documents in a borderless browser app window (`--app-mode`, falling back to `xdg-open` if no Chromium-family browser is found).

To bind `.docx`, `.xlsx`, and `.pptx` to **Microsoft 365 Web (ODmount)** as default handler:

```bash
xdg-mime default odmnt-webopen.desktop \
  application/vnd.openxmlformats-officedocument.wordprocessingml.document \
  application/vnd.openxmlformats-officedocument.spreadsheetml.sheet \
  application/vnd.openxmlformats-officedocument.presentationml.presentation
```

For a top-level right-click menu item in Nemo, create `~/.local/share/nemo/actions/odmnt-webopen.nemo_action`:

```ini
[Nemo Action]
Name=Open in Microsoft 365 Web
Exec=%h/.local/bin/odmnt-webopen --app-mode %F
Icon-Name=odmnt
Selection=s
Extensions=docx;xlsx;pptx;doc;xls;ppt;docm;xlsm;pptm;odt;ods;odp;
Quote=double
```

(Replace `%h` with your home directory path if your Nemo version does not expand `%h`.)

| Flag | Default / Env | Description |
| :--- | :--- | :--- |
| `--socket` | `$ODMNT_SOCKET` (else auto-discover) | Unix socket path for `odmntd`. When unset, scans the default runtime socket directory (`*.sock`) to support multi-profile mounts. |
| `--fallback` | `$ODMNT_WEBOPEN_FALLBACK` (else auto-detect) | Local Office binary for files outside OneDrive or when offline (auto-detects `libreoffice`, `soffice`, `onlyoffice-desktopeditors`, `wps`). Never falls back to `xdg-open` for local files. |
| `--no-fallback` | `false` | Fail with an error instead of launching a local fallback app. |
| `--app-mode` | `$ODMNT_WEBOPEN_APP_MODE=1` | Open the URL in a borderless browser window (`--app=<url>`) when a Chromium-family browser is available, falling back to `xdg-open`. |
| `--browser` | `$ODMNT_WEBOPEN_BROWSER` | Explicit browser executable used to open the Microsoft 365 URL. |
| `--print-url` | `false` | Print the resolved `https://` URL to stdout instead of opening a browser. |
| `--timeout` | `20s` | Timeout for daemon IPC and remote `webUrl` lookup. |
| `--version` | – | Print version and exit. |

A recursion guard (`ODMNT_WEBOPEN_ACTIVE=1`) prevents infinite relaunch loops if `--fallback` points back to `odmnt-webopen`.

---

## 9. CLI usage (`odmnt`)

```bash
# One-time OneDrive login
odmnt setup
odmnt setup --headless                 # Headless login (paste redirect URL from another device)

# Everyday CLI commands
odmnt setup --reconnect                # Re-authenticate an existing OneDrive remote
odmnt status                           # Connection state, cache usage, active downloads
odmnt ls ~/OneDrive/Projects           # Show pin & hydration state for files/folders
odmnt pin ~/OneDrive/Projects          # Pin folder recursively & download in background
odmnt unpin ~/OneDrive/Archive         # Remove pin (kept in cache until LRU eviction)
odmnt evict ~/OneDrive/Videos          # Free local cache space immediately (cloud untouched)
odmnt sync                             # Trigger immediate OneDrive /delta sync
odmnt conflicts                        # List unresolved sync conflict copies
odmnt resolve <id-or-path>             # Dismiss a resolved sync conflict notice
odmnt dump ~/Backups/OneDrive          # Export full directory tree (supports --offline-only)
odmnt prune-remote --only ignored      # Preview/delete remote copies of ignored or root-owned files
odmnt ui                               # Start on demand & open local browser GUI (127.0.0.1)
odmnt ui stop                          # Stop the local browser GUI immediately
odmnt profile run --duration 30s       # Profile FUSE, SQLite & Go runtime into a local bundle
odmnt-webopen ~/OneDrive/Doc.docx      # Open OneDrive Office file in Microsoft 365 Web (local fallback offline)
```

### File manager overlays & context menu

Run `make install-filemanager` to install:
- Custom SVG emblems (`odmnt-pin`, `odmnt-pin-inherited`, `odmnt-pinned`, `odmnt-cached`, `odmnt-cloud`, `odmnt-syncing`, `odmnt-conflict`, `odmnt-local`) into `~/.local/share/icons/hicolor/scalable/emblems/`.
- A shared Python extension (`packaging/filemanager/odmnt_extension.py`) into `~/.local/share/{nemo,nautilus,caja}-python/extensions/` for each detected file manager (requires `python-nemo` / `python3-nautilus` / `python-caja`). Shows one mutually exclusive sync emblem per file and an `ODmount` context submenu (Pin, Unpin, Free up space, Open in OneDrive Web, Sync now, or a disabled `Local only` notice for `.odignore`, `root`-owned, and local-only entries).
- A Dolphin ServiceMenu (`packaging/filemanager/odmnt-dolphin.desktop`) into `~/.local/share/kio/servicemenus/` when `dolphin` is installed (context menu actions via `odmnt`).
