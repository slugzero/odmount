# AGENTS.md – Engineering Guidelines for ODmount

This file defines the architectural invariants, coding standards, and testing rules for **ODmount** (`odmntd` daemon + `odmnt` CLI + embedded browser UI). Every contributor and AI coding agent MUST follow these rules to keep maintenance cost minimal.

---

## 1. Core Architectural Guardrails (Non-Negotiable)

1. **Zero-Fork Upstream Policy:**
   - NEVER fork, vendor-patch, or add `replace` directives for `github.com/rclone/rclone` or `github.com/hanwen/go-fuse/v2`.
   - Integrate cloud transport exclusively through Rclone's public Go interfaces (`fs.Fs`, `fs.Object`, `fs.Directory`, `fs.Purger`, `fs.Mover`, `fs.DirMover`, `ChangeNotify`) and mount FUSE directly via `github.com/hanwen/go-fuse/v2/fs` (`InodeEmbedder`, `NewLoopbackFileFromOS`).
   - Reference checkouts under `.ref/` (`rclone`, `onedriver`, `onedrive`) are strictly read-only study material and git-ignored.

2. **Zero-CGo Policy (`CGO_ENABLED=0`):**
   - Both `odmntd` and `odmnt` MUST build and pass all tests with `CGO_ENABLED=0`.
   - Do not introduce CGo dependencies (no `mattn/go-sqlite3`, no GTK/Qt/WebKit C bindings). Use pure-Go SQLite (`modernc.org/sqlite`) and the embedded browser UI (`internal/webui`).

3. **Instant Offline Boot & Offline Writeback:**
   - `odmntd` MUST mount the FUSE filesystem using `internal/metadb` BEFORE initiating any network request.
   - Network failures at startup or runtime MUST NOT crash or hang the FUSE mount.
   - When offline:
     - Directory traversal (`Lookup`, `Readdir`) reads from `internal/metadb`.
     - File reads (`Open`) serve from `internal/blobcache` if hydrated, or immediately return `syscall.ENETUNREACH` if uncached.
     - Local mutations (`Create`, `Mknod`, writes to new/`O_TRUNC`/cached files, `Mkdir`, `Unlink`, `Rmdir`, `Rename`, `Symlink`, `Setattr`) execute immediately against `internal/metadb` + `internal/blobcache` and sync in the background upon reconnecting (only non-truncating writes to uncached remote files return `syscall.ENETUNREACH`).
     - Concurrent offline/cloud edit conflicts preserve the local version as `<name>.conflict-<UTC><ext>`, queue it for upload, and record it in `metadb` for CLI/Web UI resolution.

4. **Opaque Cache, Dirty Immunity & Pin Immunity:**
   - Cached file contents live inside an opaque content store (`<cache-dir>/blobs/<xx>/<blob_key>.blob`), never as user-editable plain directory trees.
   - Remote downloads into `blobs/` MUST be atomic (write to `<cache-dir>/tmp/`, verify size & `QuickXorHash`, then `os.Rename`). Local FUSE handles open the backing `.blob` descriptor directly via `go-fuse` `LoopbackFile` for zero-copy `splice` reads, direct `pwrite`, and kernel `flock`/`fcntl` OFD locks.
   - **Pin, Dirty & Root-Local Immunity Invariant:** Files pinned directly or via a pinned ancestor folder, dirty files awaiting OneDrive upload, `root`-owned local-only files (`--sync-root-files=false`), and files currently held open MUST NEVER be evicted by the LRU cache cleaner. Root-owned items remain strictly local-only unless `--sync-root-files` is explicitly enabled or ownership is changed to a non-root user.

5. **Strict Daemon / UI Decoupling:**
   - `odmntd` runs headless (e.g., via `systemd --user`).
   - Every user-facing management feature (pin, unpin, evict, status, tree status, dump) MUST be exposed via `internal/control` over the Unix Domain Socket (`pkg/ipc`) so `odmnt` CLI, the embedded browser UI, and integration tests share one code path.

---

## 2. Repository Layout

- `cmd/odmntd/` – Headless FUSE daemon entrypoint (thin wiring & lifecycle only).
- `cmd/odmnt/` – CLI client speaking to `odmntd` over `pkg/ipc`.
- `cmd/odmnt-webopen/` – Standalone M365 web opener binary querying `odmntd` over `pkg/ipc` with local Office fallback.
- `pkg/ipc/` – Versioned HTTP/JSON + SSE request/response types and Unix-socket client.
- `internal/mount/` – Direct `go-fuse/v2/fs` FUSE filesystem layer with `LoopbackFile` OS-FD passthrough, kernel file locking, POSIX `chmod`/`chown`, and `.rclonelink` symlink translation.
- `internal/pinfs/` – Local-first storage coordinator combining `metadb`, `blobcache`, in-memory POSIX permission inheritance & LWW `.odmnt.perm` sync, dirty `QuickXorHash` writeback, hierarchical folder tombstones, and upstream OneDrive `fs.Fs`.
- `internal/metadb/` – Pure-Go SQLite WAL persistence (directory tree, pins, blob index, dirty states, tombstones, conflicts, `delta_token`).
- `internal/blobcache/` – Opaque blob management, background pin hydrator, pin-aware LRU evictor, and tree dumper (`odmnt dump`).
- `internal/syncer/` – Background connectivity monitor, lazy `onedrive.Fs` initializer, persistent Graph `/delta` poller, and FUSE cache invalidation bridge.
- `internal/setup/` – One-shot interactive OneDrive setup and re-authentication writing `rclone.conf` (linked into `odmntd setup`; `odmnt setup` delegates via `exec`).
- `internal/control/` – Unix Domain Socket HTTP/SSE API server.
- `internal/profiler/` – On-demand, zero-overhead-when-idle Go runtime and FUSE/SQLite latency profiler.
- `internal/webui/` – Embedded minimal browser GUI (`embed.FS`, static HTML/JS/CSS).
- `packaging/systemd/` – `systemd --user` service unit (`odmntd.service`).
- `packaging/desktop/` – XDG `.desktop` launcher (`odmnt-webopen.desktop`) for MS Office MIME types.
- `packaging/filemanager/` – Shared Nemo/Nautilus/Caja Python extension (`odmnt_extension.py`), custom SVG emblems (`emblems/*.svg`), and Dolphin ServiceMenu (`odmnt-dolphin.desktop`).
- `scripts/` – Interactive `curl | bash` installer (`install.sh`) and uninstaller (`uninstall.sh`).
- `test/mockremote/` – Deterministic switchable (`SetOnline(bool)`) `fs.Fs` for offline/online integration tests.
- `test/mockgraph/` – `httptest.Server` simulating Microsoft Graph `/delta` pagination, deletions, `410 Gone`, and `429 Retry-After`.
- `test/integration/` – Real `/dev/fuse` end-to-end integration tests.
- `.github/workflows/` – GitHub Actions CI (lint, Zero-CGo build, unit/race/FUSE integration tests), release packaging, and manual upstream dependency bumps.

---

## 3. Testing & Verification Standards

- **Every PR / milestone MUST include automated tests at the appropriate tier:**
  - `make test-unit` – Fast pure-Go unit tests (no FUSE device or internet required).
  - `make test-integration` – Real FUSE mount tests in `t.TempDir()` against `test/mockremote` and `test/mockgraph` (no Microsoft account or internet required).
  - `make test-live` (`-tags=live`) – Manual/pre-release smoke test against an isolated OneDrive test folder.
  - `make bench` – Standardized pure-Go `metadb` micro-benchmarks (`BENCH_TIME=1x`, `BENCH_FILTER=.`).
  - `make bench-fuse` – Standardized real FUSE end-to-end benchmarks against `odmnt` and native filesystem (`test/integration/bench_fuse_test.go`).
- Never sleep arbitrarily in tests when waiting for async hydration or delta sync; use deterministic channels, condition hooks, or bounded `require.Eventually` polling with short intervals.
- Ensure every FUSE test registers `t.Cleanup(unmount)` so failed assertions never leave stale mounts behind.
- **Never dismiss test flakiness:** treat any intermittent test failure as a potential real race or bug—reproduce it (e.g. with `-count=100`), investigate the root cause, and fix it rather than re-running until green.

---

## 4. Documentation Standards

- **Concise, factual, current state only.** Describe what the code does *today*, not project history, past migrations, or what used to be required (avoid "no longer requires X", "no separate X needed", "replaced Y", "in v1", or milestone logs). No marketing language, no roadmap promises, no filler ("simply", "easily", "powerful").
- **Docs are verified against code.** Every flag, path, default, and error code you document must be checked against the source. Never document a feature that does not exist (e.g. a config file the daemon does not read).
- **One source of truth per topic:** `README.md` (overview, quick start), `docs/ARCHITECTURE.md` (design & invariants), `docs/CONFIGURATION.md` (flags, systemd, troubleshooting), this file (rules). Link instead of duplicating.
- **Change code, change docs - in the same PR.** User-visible behavior changes update `docs/CONFIGURATION.md` and the CLI `--help` text; invariant or layout changes update `docs/ARCHITECTURE.md` and section 1/2 of this file.
- **Comments explain *why*, not *what*.** Exported identifiers get a one-line doc comment. Reference upstream behavior with the Rclone file/function name, not line numbers.
- Language: English for code, comments, commit messages, and docs in the repo.

## 5. Commits & Pull Requests

- **Small and focused:** one logical change per PR; unrelated refactors go into their own PR. Prefer < 400 changed lines excluding generated/test data.
- **Conventional Commits:** `feat(pinfs): ...`, `fix(syncer): ...`, `docs: ...`, `test: ...`, `refactor: ...`, `chore: ...`. Imperative subject ≤ 72 chars; body explains *why* and any trade-offs.
- **PR description** (short): *What* changed, *why*, *how it was tested* (commands + results), and any invariant from section 1 that is touched.
- **Definition of Done** - a PR may merge only when:
  1. `make fmt lint build test-unit` pass; `make test-integration` passes for anything touching FUSE, `pinfs`, `syncer`, or `control`.
  2. New behavior has a test; every bug fix has a regression test that fails without the fix.
  3. Docs updated per section 4.
  4. No new dependency without justification in the PR (see section 6).
- **Never** commit generated artifacts, caches, binaries, credentials, or `.ref/` content. Never rewrite published history on `main`.

## 6. Dependencies & Reuse

- **Reuse before writing.** Before adding code, check whether Rclone, `go-fuse`, or the standard library already provides it (see the Zero-Fork policy). Wrap upstream; do not copy it.
- New third-party dependencies need: a pure-Go implementation (Zero-CGo), an active upstream, a compatible license, and a one-line reason in the PR. Prefer the standard library (`log/slog`, `net/http`, `embed`, `database/sql`).
- Keep `go.mod` tidy (`go mod tidy`); upgrade Rclone deliberately and run the full test suite (incl. integration) after each bump.

## 7. Code Quality

- **Errors:** wrap with context (`fmt.Errorf("...: %w", err)`); compare with `errors.Is/As`. Map errors to POSIX errnos at the FUSE boundary only. Never swallow errors silently; if ignoring one is intended, say why in a comment.
- **Concurrency:** every goroutine has an owner, a `context.Context` for cancellation, and a defined shutdown path. Document lock ordering when more than one mutex is involved.
- **Logging:** `log/slog`, structured key/values. No secrets, tokens, or file *contents* in logs; file paths only at `Debug` level.
- **Public surface:** keep `pkg/ipc` backward compatible within `/v1`; breaking changes need a new API version. Everything else stays in `internal/`.
- **Small interfaces, no speculative abstractions.** Add an interface when there is a second implementation or a test seam, not before.

## 8. Privacy & Security

- **No personal data in the repo:** no real names, email addresses, tokens, OneDrive IDs, or absolute home paths. Use placeholders (`/home/user/...`, `drive-test-1`) in docs, tests, and mocks.
- Credentials stay in `rclone.conf`; ODmount never copies, logs, or transmits them.
- Local services bind to a Unix socket (`0600`) or `127.0.0.1` only. Any new network-facing surface requires explicit design review.
- Treat the cache and metadata DB as sensitive user data: never include them in bug reports, fixtures, or CI artifacts.

## 9. Working with AI Agents

- Agents follow this file exactly; if a rule conflicts with a request, stop and ask instead of working around it.
- Agents verify claims by running the code or tests, and report results truthfully, including failures and skipped tests (e.g. FUSE tests skipped in a sandbox).
- Agents do not push, publish, or change global tooling/config without an explicit request.
