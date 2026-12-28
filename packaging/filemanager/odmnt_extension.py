"""Shared ODmount file manager extension for Nemo, Nautilus, and Caja.

Provides custom sync-status emblems (odmnt-pin, odmnt-pin-inherited, odmnt-pinned,
odmnt-cached, odmnt-cloud, odmnt-syncing, odmnt-conflict, odmnt-local) and an
"ODmount" context submenu talking directly to odmntd over the Unix control socket (/v1/*).
"""

import http.client
import json
import os
import socket
import subprocess
import sys
import threading
import time
from urllib.parse import quote, unquote, urlparse

STATUS_TTL_SEC = 10.0
OFFLINE_BACKOFF_SEC = 5.0
DIR_CACHE_TTL_SEC = 2.0
SOCKET_TIMEOUT_SEC = 1.0


def default_socket_path() -> str:
    env_sock = os.environ.get("ODMNT_SOCKET")
    if env_sock:
        return env_sock
    runtime_dir = os.environ.get("XDG_RUNTIME_DIR")
    if runtime_dir:
        return os.path.join(runtime_dir, "odmnt", "odmntd.sock")
    return os.path.join("/tmp", f"odmnt-{os.getuid()}", "odmntd.sock")


def select_emblem(entry: dict):
    """Return a single mutually exclusive ODmount emblem name for an EntryStatus dict."""
    if entry.get("conflict"):
        return "odmnt-conflict"
    hydration = entry.get("hydration", "")
    is_dir = bool(entry.get("is_dir"))
    pin = entry.get("pin", "unpinned")
    if is_dir:
        if entry.get("local_only"):
            return "odmnt-local"
        if pin == "pinned":
            return "odmnt-pin"
        if pin == "inherited":
            return "odmnt-pin-inherited"
        return None
    if hydration in ("uploading", "downloading", "queued"):
        return "odmnt-syncing"
    if entry.get("local_only"):
        return "odmnt-local"
    if pin == "pinned":
        return "odmnt-pin"
    if pin == "inherited":
        if hydration == "hydrated":
            return "odmnt-pinned"
        return "odmnt-cloud"
    if hydration == "hydrated":
        return "odmnt-cached"
    if hydration in ("hollow", "stale"):
        return "odmnt-cloud"
    return None


def uri_to_local_path(uri: str):
    """Convert a file:// URI to a normalized local filesystem path, or None."""
    if not uri or not uri.startswith("file://"):
        return None
    parsed = urlparse(uri)
    if parsed.netloc not in ("", "localhost"):
        return None
    return os.path.normpath(unquote(parsed.path))


def relative_to_mount(local_path: str, mountpoint: str):
    """Return path relative to mountpoint (without leading slash), or None if outside."""
    if not local_path or not mountpoint:
        return None
    mp = os.path.normpath(mountpoint)
    lp = os.path.normpath(local_path)
    if lp == mp:
        return ""
    prefix = mp if mp.endswith(os.sep) else mp + os.sep
    if not lp.startswith(prefix):
        return None
    return lp[len(prefix):]


class UnixHTTPConnection(http.client.HTTPConnection):
    """HTTP/1.1 connection over a local Unix domain socket."""

    def __init__(self, socket_path: str, timeout: float = SOCKET_TIMEOUT_SEC):
        super().__init__("unix", timeout=timeout)
        self._socket_path = socket_path

    def connect(self):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


class ODMountClient:
    """Thin cached HTTP/JSON client for odmntd's Unix control socket."""

    def __init__(self, socket_path: str = ""):
        self._socket_path = socket_path or default_socket_path()
        self._lock = threading.Lock()
        self._mountpoint = ""
        self._mount_checked_at = 0.0
        self._offline_until = 0.0
        self._dir_cache = {}  # rel_dir -> (fetched_at, {name: entry_dict})

    def _request_json(self, method: str, path: str, body=None, timeout: float = SOCKET_TIMEOUT_SEC):
        conn = UnixHTTPConnection(self._socket_path, timeout=timeout)
        try:
            headers = {}
            payload = None
            if body is not None:
                payload = json.dumps(body).encode("utf-8")
                headers["Content-Type"] = "application/json"
            conn.request(method, path, body=payload, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status >= 300:
                return None
            if not raw:
                return {}
            return json.loads(raw.decode("utf-8"))
        except (OSError, ValueError, http.client.HTTPException):
            return None
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def get_mountpoint(self):
        now = time.monotonic()
        with self._lock:
            if self._offline_until > now:
                return None
            if self._mountpoint and (now - self._mount_checked_at) < STATUS_TTL_SEC:
                return self._mountpoint

        data = self._request_json("GET", "/v1/status")
        now = time.monotonic()
        with self._lock:
            mp = data.get("mount_point") or data.get("mountpoint") if data else None
            if mp:
                self._mountpoint = os.path.normpath(mp)
                self._mount_checked_at = now
                self._offline_until = 0.0
                return self._mountpoint
            if self._mountpoint and os.path.exists(self._socket_path):
                # Keep the last known mountpoint on transient daemon busy/timeout
                # so emblems do not flicker off; retry status after backoff.
                self._mount_checked_at = now - STATUS_TTL_SEC + OFFLINE_BACKOFF_SEC
                return self._mountpoint
            self._mountpoint = ""
            self._offline_until = now + OFFLINE_BACKOFF_SEC
            return None

    def get_entry(self, rel_path: str):
        if rel_path == "":
            return None
        parent_dir, name = os.path.split(rel_path)
        now = time.monotonic()
        with self._lock:
            cached = self._dir_cache.get(parent_dir)
            if cached and (now - cached[0]) < DIR_CACHE_TTL_SEC:
                return cached[1].get(name)

        query = quote(parent_dir, safe="/")
        entries = self._request_json("GET", f"/v1/entries?path={query}")
        if entries is None or not isinstance(entries, list):
            return None
        by_name = {e.get("name", ""): e for e in entries if isinstance(e, dict)}
        with self._lock:
            self._dir_cache[parent_dir] = (time.monotonic(), by_name)
        return by_name.get(name)

    def invalidate_dir(self, rel_path: str):
        parent_dir = os.path.dirname(rel_path)
        with self._lock:
            self._dir_cache.pop(parent_dir, None)
            self._dir_cache.pop(rel_path, None)

    def post_pin(self, rel_path: str):
        return self._request_json("POST", "/v1/pins", {"path": rel_path, "recursive": True}, timeout=5.0)

    def delete_pin(self, rel_path: str):
        return self._request_json("DELETE", "/v1/pins", {"path": rel_path}, timeout=5.0)

    def evict(self, rel_path: str):
        return self._request_json("POST", "/v1/cache/evict", {"path": rel_path, "recursive": True}, timeout=5.0)

    def sync_now(self):
        return self._request_json("POST", "/v1/sync", None, timeout=5.0)

    def web_url(self, rel_path: str):
        query = quote(rel_path, safe="/")
        data = self._request_json("GET", f"/v1/weburl?path={query}", timeout=10.0)
        if data and data.get("web_url"):
            return data["web_url"]
        return None


def _detect_fm_module():
    """Return the active file-manager gi.repository module (Nemo, Nautilus, or Caja)."""
    for name in ("Nemo", "Nautilus", "Caja"):
        mod = sys.modules.get(f"gi.repository.{name}")
        if mod is not None:
            return name, mod
    # Fallback when imported directly by a host that didn't preload the module name.
    for name, versions in (("Nemo", ("3.0",)), ("Nautilus", ("4.0", "3.0")), ("Caja", ("2.0",))):
        try:
            gi = __import__("gi")
            for ver in versions:
                try:
                    gi.require_version(name, ver)
                    break
                except ValueError:
                    continue
            gi_mod = __import__(f"gi.repository.{name}", fromlist=[name])
            return name, gi_mod
        except (ImportError, ValueError):
            continue
    return None, None


_FM_NAME, _FM_MOD = _detect_fm_module()

if _FM_MOD is not None:
    from gi.repository import GLib, GObject

    _CLIENT = ODMountClient()

    class ODMountExtension(GObject.GObject, _FM_MOD.InfoProvider, _FM_MOD.MenuProvider):
        """Adds ODmount sync emblems and context-menu actions."""

        def update_file_info(self, file_obj):
            local_path = uri_to_local_path(file_obj.get_uri())
            if not local_path:
                return
            mp = _CLIENT.get_mountpoint()
            if not mp:
                return
            rel = relative_to_mount(local_path, mp)
            if rel is None or rel == "":
                return
            entry = _CLIENT.get_entry(rel)
            if not entry:
                return
            emblem = select_emblem(entry)
            if emblem:
                file_obj.add_emblem(emblem)

        def get_file_items(self, *args):
            # Supports both (window, files) for Nemo/Caja/Nautilus 3 and (files,) for Nautilus 4.
            files = args[-1] if args else []
            if len(files) != 1:
                return []
            file_obj = files[0]
            local_path = uri_to_local_path(file_obj.get_uri())
            if not local_path:
                return []
            mp = _CLIENT.get_mountpoint()
            if not mp:
                return []
            rel = relative_to_mount(local_path, mp)
            if rel is None or rel == "":
                return []
            entry = _CLIENT.get_entry(rel)
            if not entry:
                return []

            root_item = _FM_MOD.MenuItem(
                name="ODMount::Root",
                label="ODmount",
                tip="ODmount OneDrive sync actions",
            )
            submenu = _FM_MOD.Menu()
            root_item.set_submenu(submenu)

            if entry.get("local_only"):
                reason = entry.get("suppressed_reason", "")
                if reason == "ignored":
                    label = "Local only (.odignore)"
                elif reason == "root":
                    label = "Local only (root-owned)"
                else:
                    label = "Local only"
                info_item = _FM_MOD.MenuItem(
                    name="ODMount::LocalOnly",
                    label=label,
                    tip="Excluded from OneDrive sync",
                    sensitive=False,
                )
                submenu.append_item(info_item)
                return [root_item]

            pin = entry.get("pin", "unpinned")
            hydration = entry.get("hydration", "")
            is_dir = bool(entry.get("is_dir"))

            if pin == "unpinned":
                submenu.append_item(self._action_item(
                    "ODMount::Pin",
                    "Pin (keep offline)",
                    lambda: _CLIENT.post_pin(rel),
                    rel,
                    file_obj,
                ))
            elif pin == "pinned":
                submenu.append_item(self._action_item(
                    "ODMount::Unpin",
                    "Unpin",
                    lambda: _CLIENT.delete_pin(rel),
                    rel,
                    file_obj,
                ))

            if pin == "unpinned" and (is_dir or hydration == "hydrated"):
                submenu.append_item(self._action_item(
                    "ODMount::Evict",
                    "Free up space (Evict)",
                    lambda: _CLIENT.evict(rel),
                    rel,
                    file_obj,
                ))

            def _open_web():
                url = _CLIENT.web_url(rel)
                if url:
                    subprocess.Popen(
                        ["xdg-open", url],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    )

            submenu.append_item(self._action_item(
                "ODMount::WebOpen",
                "Open in OneDrive Web",
                _open_web,
                rel,
                file_obj,
            ))
            submenu.append_item(self._action_item(
                "ODMount::SyncNow",
                "Sync now",
                _CLIENT.sync_now,
                rel,
                file_obj,
            ))
            return [root_item]

        def _action_item(self, name: str, label: str, fn, rel: str, file_obj):
            item = _FM_MOD.MenuItem(name=name, label=label)

            def _on_activate(_menu_item):
                def _worker():
                    fn()
                    _CLIENT.invalidate_dir(rel)
                    GLib.idle_add(file_obj.invalidate_extension_info)

                threading.Thread(target=_worker, daemon=True).start()

            item.connect("activate", _on_activate)
            return item
