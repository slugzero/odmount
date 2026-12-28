# Security Policy

## Supported Versions

Security fixes are applied to the latest release and the `main` branch.

## Reporting a Vulnerability

Do not open public issues for security vulnerabilities.

Use GitHub **Private Vulnerability Reporting** under the repository's **Security** tab (**Report a vulnerability**). Include a concise description, reproduction steps, affected version (`odmnt version`), and expected vs. actual behavior.

## Sensitive Data

Never attach or paste any of the following into issues, pull requests, or vulnerability reports:

- `rclone.conf` or OAuth tokens / client secrets
- `meta.db` (`meta.db-wal`, `meta.db-shm`)
- Files from the opaque blob cache (`<cache-dir>/blobs/`)
- Unredacted debug logs containing personal file paths or OneDrive IDs

## Security Boundaries

- Static **Zero-CGo** binaries (`odmntd`, `odmnt`, `odmnt-webopen`).
- Local control API binds to an owner-only Unix domain socket (`0600`).
- Optional embedded Web UI binds to `127.0.0.1` only.
- OneDrive credentials stay in Rclone's `rclone.conf`; ODmount does not copy, log, or transmit them.
- With `--sync-root-files=false` (default), `root`-owned files and folders stay strictly local-only and are excluded from OneDrive uploads and `.odmnt.perm`.
