<p align="center">
  <img src="internal/webui/static/icon.png" alt="ODmount logo" width="128">
</p>

# ODmount

**ODmount** mounts Microsoft OneDrive as an on-demand FUSE filesystem on Linux with a persistent local cache, file and folder pinning, offline mounting and writeback, a CLI (`odmnt`), and an embedded browser UI.

Built with a **Zero-Fork, Zero-CGo** architecture in Go on top of [`go-fuse/v2`](https://github.com/hanwen/go-fuse) (`LoopbackFile` OS-FD passthrough) and [`rclone`](https://github.com/rclone/rclone) (`backend/onedrive`).

> [!WARNING]
> **Early Development / Experimental Software:** ODmount is in an early development stage, requires further testing, and is **not intended for production use**. Bugs or sync issues may cause **data loss**. Use at your own risk — this software is provided "as is" without warranty or liability of any kind (see [LICENSE](LICENSE)); always keep independent backups of important data.

---

## Key Features

- **Native-Speed Local File Access & Kernel Locking:** Hydrated and newly written files open directly on the underlying host OS descriptor (`splice` reads, `pwrite`, `FOPEN_KEEP_CACHE`, `READDIRPLUS`, and real Linux `flock` / POSIX `fcntl` byte-range locks).
- **Instant Offline Mount & Offline Writeback:** Boots straight from a local SQLite metadata store with zero network calls. Cached reads, edits, `mkdir`, `mv`, and `rm -rf` work offline and sync automatically on reconnect (preserving concurrent cloud edits as tracked conflict files).
- **POSIX Permissions & Ownership Round-Trip:** Preserves `rwx` modes (`chmod`) and user/group ownership (`chown`/`chgrp`, `--uid`/`--gid`) across OneDrive via hidden per-folder `.odmnt.perm` files with hierarchical inheritance, conflict-free Last-Write-Wins merging, and local-only protection for `root`-owned files. Supports symlinks (`.rclonelink`), synced FIFOs, and local-only Unix sockets.
- **Ignore Rules (`.odignore`) & Remote Cleanup:** Per-directory `.odignore` files (`.gitignore` syntax) keep matching paths detached/local-only (no uploads, no pin downloads, local `rm` skips remote deletes); `odmnt prune-remote` previews or removes existing remote copies (`--detach` downloads first, `--include-uncached` deletes remote-only copies).
- **Smart Dirty-Hash Sync & Fast `rm -rf`:** Skips uploads if a rewritten file's `QuickXorHash` matches OneDrive, and coalesces folder deletions into a single OneDrive `Purge` request while aborting obsolete child uploads.
- **Separate Opaque Cache + Pinning:**
  - Accessed files are cached in a configurable, opaque blob directory with automatic RAM-batched LRU size management.
  - **Pinned** files and folders are proactively downloaded in the background, kept up to date via OneDrive `/delta`, and strictly protected from cache eviction.
- **Full Export / Emergency Dump (`odmnt dump`):** Reconstructs a clean, human-readable backup directory at any time — copying locally cached blobs at NVMe speed and optionally working `--offline-only`.
- **Decoupled CLI & Minimal Browser GUI:** Headless `odmntd` daemon (`systemd --user`) controlled via Unix socket by `odmnt` and an embedded localhost Web UI.
- **File Manager Integration (Optional):** Shared Python extension (`Nemo`, `Nautilus`, `Caja`) with custom sync emblems (pinned, cached, cloud, syncing, conflict, local-only) and context menu actions, plus a Dolphin ServiceMenu (`make install-filemanager`).

---

## Prerequisites & Setup

1. **Linux with FUSE 3:** `fusermount3` (`/dev/fuse` available).
2. **Go Toolchain (source builds only):** Go `>= 1.26` (matching `go.mod`, compiled with `CGO_ENABLED=0`).
3. **OneDrive Account:** A Microsoft OneDrive account (configured interactively during installation or via `odmnt setup`; credentials are stored in `~/.config/rclone/rclone.conf`).

### Quick Install & Uninstall

Interactive installer (prompts for OneDrive remote, subfolder, mount dir, cache size, systemd):

```bash
curl -fsSL https://raw.githubusercontent.com/SlugZero/odmount/main/scripts/install.sh | bash
```

Build from source instead of downloading a release archive (requires Go and Git):

```bash
curl -fsSL https://raw.githubusercontent.com/SlugZero/odmount/main/scripts/install.sh | bash -s -- --from-source
```

Interactive uninstaller (stops service, unmounts, removes binaries; keeps cache/DB by default):

```bash
curl -fsSL https://raw.githubusercontent.com/SlugZero/odmount/main/scripts/uninstall.sh | bash
```

---

## Documentation

- [Daemon & CLI Configuration (odmnt usage, flags, systemd, troubleshooting)](docs/CONFIGURATION.md)
- [Architecture, Storage Layout & POSIX Limitations](docs/ARCHITECTURE.md)
- [Engineering & Agent Guidelines](AGENTS.md)

---

## License

MIT License — see [LICENSE](LICENSE).

---

## Trademark Disclaimer

*Microsoft, OneDrive, and SharePoint are trademarks of the Microsoft group of companies. ODmount is an independent open-source project and is not affiliated with, endorsed by, or sponsored by Microsoft.*
