#!/usr/bin/env bash
# Interactive uninstaller for ODmount (odmntd, odmnt, odmnt-webopen).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/SlugZero/odmount/main/scripts/uninstall.sh | bash
#   ./scripts/uninstall.sh [--bin-dir DIR] [--yes] [--purge-cache] [--purge-db] [--purge-remote]

set -euo pipefail

DEFAULT_BIN_DIR="${XDG_BIN_HOME:-$HOME/.local/bin}"
DEFAULT_CACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/odmnt"
DEFAULT_DATA_DIR="${XDG_DATA_HOME:-$HOME/.local/share}"
DEFAULT_CONFIG_DIR="${XDG_CONFIG_HOME:-$HOME/.config}"

BIN_DIR="$DEFAULT_BIN_DIR"
ASSUME_YES=0
PURGE_CACHE=0
PURGE_DB=0
PURGE_REMOTE=0

usage() {
    cat <<EOF
ODmount uninstaller

Options:
  --bin-dir DIR    Remove binaries from DIR (default: ${DEFAULT_BIN_DIR})
  -y, --yes        Non-interactive mode (keeps cache, DB, and rclone remote unless --purge-* flags are passed)
  --purge-cache    Remove the local blob cache directory
  --purge-db       Remove the local SQLite metadata database (meta.db*)
  --purge-remote   Remove ODmount's remote section from rclone.conf (keeps other remotes)
  -h, --help       Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --bin-dir)
            [[ $# -ge 2 ]] || { echo "Error: --bin-dir requires a path argument" >&2; exit 1; }
            BIN_DIR="$2"
            shift 2
            ;;
        --bin-dir=*)
            BIN_DIR="${1#*=}"
            shift
            ;;
        -y|--yes)
            ASSUME_YES=1
            shift
            ;;
        --purge-cache)
            PURGE_CACHE=1
            shift
            ;;
        --purge-db)
            PURGE_DB=1
            shift
            ;;
        --purge-remote)
            PURGE_REMOTE=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Error: unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
done

expand_path() {
    local p="$1"
    if [[ "$p" == "~" ]]; then
        printf '%s\n' "$HOME"
    elif [[ "$p" == "~/"* ]]; then
        printf '%s/%s\n' "$HOME" "${p:2}"
    else
        printf '%s\n' "$p"
    fi
}

can_prompt() {
    [[ "$ASSUME_YES" -eq 0 ]] && [[ -r /dev/tty && -w /dev/tty ]]
}

# prompt_yn PROMPT DEFAULT(y|n) -> returns 0 for yes, 1 for no
prompt_yn() {
    local __prompt="$1"
    local __default="$2"
    local __hint="[y/N]"
    [[ "$__default" == "y" ]] && __hint="[Y/n]"
    local __reply=""
    if can_prompt; then
        printf '%s %s: ' "$__prompt" "$__hint" >/dev/tty
        IFS= read -r __reply </dev/tty || __reply=""
    fi
    __reply="${__reply:-$__default}"
    case "${__reply,,}" in
        y|yes) return 0 ;;
        *) return 1 ;;
    esac
}

parse_exec_flag() {
    local line="$1"
    local flag="$2"
    printf '%s\n' "$line" | sed -nE "s/.*--${flag}[= ]+(\"([^\"]+)\"|([^ ]+)).*/\\2\\3/p"
}

remove_rclone_section() {
    local conf_file="$1"
    local section="$2"
    local tmp_file
    tmp_file="$(mktemp "$(dirname "$conf_file")/.rclone.conf.XXXXXX")"
    chmod 600 "$tmp_file"
    if ! awk -v target="[${section}]" '
        BEGIN { skip = 0 }
        /^[[:space:]]*\[.*\][[:space:]]*$/ {
            hdr = $0
            sub(/^[[:space:]]+/, "", hdr)
            sub(/[[:space:]]+$/, "", hdr)
            skip = (hdr == target)
            if (skip) next
        }
        !skip { print }
    ' "$conf_file" > "$tmp_file"; then
        rm -f "$tmp_file"
        return 1
    fi
    if grep -q '[^[:space:]]' "$tmp_file"; then
        mv "$tmp_file" "$conf_file"
    else
        rm -f "$tmp_file" "$conf_file"
        rmdir "$(dirname "$conf_file")" 2>/dev/null || true
    fi
}

BIN_DIR="$(expand_path "$BIN_DIR")"
SERVICE_FILE="${DEFAULT_CONFIG_DIR}/systemd/user/odmntd.service"
DROPIN_DIR="${SERVICE_FILE}.d"
MOUNT_DIR="$HOME/OneDrive"
CACHE_DIR="$DEFAULT_CACHE_DIR"
DB_PATH="${DEFAULT_DATA_DIR}/odmnt/meta.db"
if [[ -n "${XDG_RUNTIME_DIR:-}" ]]; then
    SOCKET_PATH="${XDG_RUNTIME_DIR}/odmnt/odmntd.sock"
else
    SOCKET_PATH="/tmp/odmnt-$(id -u)/odmntd.sock"
fi
REMOTE_NAME="onedrive"

# Detect effective ExecStart= including systemd drop-in overrides.
unit_text=""
if [[ -f "$SERVICE_FILE" ]] && command -v systemctl >/dev/null 2>&1; then
    unit_text="$(systemctl --user cat odmntd.service 2>/dev/null || true)"
fi
if [[ -z "$unit_text" ]]; then
    if [[ -f "$SERVICE_FILE" ]]; then
        unit_text+="$(cat "$SERVICE_FILE")"$'\n'
    fi
    if [[ -d "$DROPIN_DIR" ]]; then
        for conf in "$DROPIN_DIR"/*.conf; do
            [[ -f "$conf" ]] || continue
            unit_text+="$(cat "$conf")"$'\n'
        done
    fi
fi

if [[ -n "$unit_text" ]]; then
    exec_line="$(printf '%s\n' "$unit_text" | awk '/^ExecStart=/ { val = substr($0, 11); if (val != "") last = val } END { print last }')"
    exec_line="${exec_line//%h/$HOME}"
    if [[ -n "$exec_line" ]]; then
        parsed_mount="$(parse_exec_flag "$exec_line" "mount")"
        parsed_cache="$(parse_exec_flag "$exec_line" "cache-dir")"
        parsed_db="$(parse_exec_flag "$exec_line" "db-path")"
        parsed_socket="$(parse_exec_flag "$exec_line" "socket")"
        parsed_remote="$(parse_exec_flag "$exec_line" "remote")"
        [[ -n "$parsed_mount" ]] && MOUNT_DIR="$(expand_path "$parsed_mount")"
        [[ -n "$parsed_cache" ]] && CACHE_DIR="$(expand_path "$parsed_cache")"
        [[ -n "$parsed_db" ]] && DB_PATH="$(expand_path "$parsed_db")"
        [[ -n "$parsed_socket" ]] && SOCKET_PATH="$(expand_path "$parsed_socket")"
        if [[ -n "$parsed_remote" ]]; then
            REMOTE_NAME="${parsed_remote%%:*}"
        fi
    fi
fi

echo "=== Uninstalling ODmount ==="
echo "  Binaries:    ${BIN_DIR}/{odmntd,odmnt,odmnt-webopen}"
echo "  Service:     ${SERVICE_FILE}"
[[ -d "$DROPIN_DIR" ]] && echo "  Drop-in Dir: ${DROPIN_DIR}"
echo "  Mountpoint:  ${MOUNT_DIR}"
echo "  Cache Dir:   ${CACHE_DIR}"
echo "  Metadata DB: ${DB_PATH}"

if can_prompt; then
    if ! prompt_yn "Stop ODmount and remove binaries/service?" "y"; then
        echo "Aborted."
        exit 0
    fi
fi

# 1. Stop and disable systemd --user service.
if [[ -f "$SERVICE_FILE" ]] && command -v systemctl >/dev/null 2>&1; then
    systemctl --user disable --now odmntd.service >/dev/null 2>&1 || true
fi

# 2. Unmount FUSE mountpoint if still mounted.
FUSERMOUNT_BIN="$(command -v fusermount3 || true)"
if [[ -n "$MOUNT_DIR" ]] && command -v mountpoint >/dev/null 2>&1 && mountpoint -q "$MOUNT_DIR" 2>/dev/null; then
    if [[ -n "$FUSERMOUNT_BIN" ]]; then
        echo "Unmounting ${MOUNT_DIR}..."
        "$FUSERMOUNT_BIN" -u "$MOUNT_DIR" 2>/dev/null || "$FUSERMOUNT_BIN" -uz "$MOUNT_DIR" 2>/dev/null || true
    fi
fi

# 3. Remove systemd user service unit and drop-in overrides.
if [[ -f "$SERVICE_FILE" || -d "$DROPIN_DIR" ]]; then
    rm -f "$SERVICE_FILE"
    [[ -f "$SERVICE_FILE" ]] || echo "Removed ${SERVICE_FILE}."
    if [[ -d "$DROPIN_DIR" ]]; then
        rm -rf "$DROPIN_DIR"
        echo "Removed ${DROPIN_DIR}."
    fi
    if command -v systemctl >/dev/null 2>&1; then
        systemctl --user daemon-reload >/dev/null 2>&1 || true
    fi
fi

# 3b. Remove stale runtime socket if left behind.
if [[ -e "$SOCKET_PATH" || -L "$SOCKET_PATH" ]]; then
    rm -f "$SOCKET_PATH"
    echo "Removed ${SOCKET_PATH}."
fi
socket_dir="$(dirname "$SOCKET_PATH")"
socket_base="$(basename "$socket_dir")"
if [[ -d "$socket_dir" && ( "$socket_base" == "odmnt" || "$socket_base" == odmnt-* ) ]]; then
    rmdir "$socket_dir" 2>/dev/null || true
fi

# 4. Remove binaries.
for pkg in odmntd odmnt odmnt-webopen; do
    if [[ -f "${BIN_DIR}/${pkg}" ]]; then
        rm -f "${BIN_DIR}/${pkg}"
        echo "Removed ${BIN_DIR}/${pkg}."
    fi
done

# 5. Remove optional desktop entry, icon, and Nemo action.
APP_DIR="${DEFAULT_DATA_DIR}/applications"
DESKTOP_FILE="${APP_DIR}/odmnt-webopen.desktop"
ICON_FILE="${DEFAULT_DATA_DIR}/icons/hicolor/256x256/apps/odmnt.png"
NEMO_ACTION_FILE="${DEFAULT_DATA_DIR}/nemo/actions/odmnt-webopen.nemo_action"
if [[ -f "$DESKTOP_FILE" ]]; then
    rm -f "$DESKTOP_FILE"
    echo "Removed ${DESKTOP_FILE}."
    if command -v update-desktop-database >/dev/null 2>&1; then
        update-desktop-database "$APP_DIR" || true
    fi
fi
if [[ -f "$ICON_FILE" ]]; then
    rm -f "$ICON_FILE"
    echo "Removed ${ICON_FILE}."
fi
if [[ -f "$NEMO_ACTION_FILE" ]]; then
    rm -f "$NEMO_ACTION_FILE"
    echo "Removed ${NEMO_ACTION_FILE}."
fi
for fm in nemo nautilus caja; do
    fm_ext="${DEFAULT_DATA_DIR}/${fm}-python/extensions/odmnt_extension.py"
    if [[ -f "$fm_ext" ]]; then
        rm -f "$fm_ext"
        echo "Removed ${fm_ext}."
    fi
done
DOLPHIN_MENU="${DEFAULT_DATA_DIR}/kio/servicemenus/odmnt-dolphin.desktop"
if [[ -f "$DOLPHIN_MENU" ]]; then
    rm -f "$DOLPHIN_MENU"
    echo "Removed ${DOLPHIN_MENU}."
fi
EMBLEM_REMOVED=0
for svg in "${DEFAULT_DATA_DIR}/icons/hicolor/scalable/emblems/"odmnt-*.svg; do
    if [[ -f "$svg" ]]; then
        rm -f "$svg"
        EMBLEM_REMOVED=1
    fi
done
if [[ "$EMBLEM_REMOVED" -eq 1 ]]; then
    echo "Removed ODmount emblem icons from ${DEFAULT_DATA_DIR}/icons/hicolor/scalable/emblems/."
    if command -v gtk-update-icon-cache >/dev/null 2>&1; then
        gtk-update-icon-cache -f -t "${DEFAULT_DATA_DIR}/icons/hicolor" || true
    fi
fi

# 6. Optional data cleanup (safe defaults: keep everything).
if [[ -d "$CACHE_DIR" ]]; then
    if [[ "$PURGE_CACHE" -eq 1 ]] || prompt_yn "Delete local blob cache (${CACHE_DIR})? (Any unuploaded local changes will be lost)" "n"; then
        rm -rf "$CACHE_DIR"
        echo "Removed cache directory ${CACHE_DIR}."
    else
        echo "Kept cache directory ${CACHE_DIR}."
    fi
fi

DB_DIR="$(dirname "$DB_PATH")"
if [[ -f "$DB_PATH" || -f "${DB_PATH}-wal" || -f "${DB_PATH}-shm" ]]; then
    if [[ "$PURGE_DB" -eq 1 ]] || prompt_yn "Delete metadata database (${DB_PATH}*)?" "n"; then
        rm -f "$DB_PATH" "${DB_PATH}-wal" "${DB_PATH}-shm"
        rmdir "$DB_DIR" 2>/dev/null || true
        echo "Removed metadata database ${DB_PATH}*."
    else
        echo "Kept metadata database ${DB_PATH}*."
    fi
fi

RCLONE_CONF="$(expand_path "${RCLONE_CONFIG:-${DEFAULT_CONFIG_DIR}/rclone/rclone.conf}")"
RCLONE_REMOVED=0
if [[ -n "$REMOTE_NAME" && -f "$RCLONE_CONF" ]] && grep -Fqx "[${REMOTE_NAME}]" "$RCLONE_CONF"; then
    if [[ "$PURGE_REMOTE" -eq 1 ]] || prompt_yn "Remove OneDrive remote [${REMOTE_NAME}] from ${RCLONE_CONF}? (Other remotes are kept)" "n"; then
        remove_rclone_section "$RCLONE_CONF" "$REMOTE_NAME"
        RCLONE_REMOVED=1
        echo "Removed remote [${REMOTE_NAME}] from ${RCLONE_CONF}."
    else
        echo "Kept remote [${REMOTE_NAME}] in ${RCLONE_CONF}."
    fi
fi

if [[ -d "$MOUNT_DIR" ]]; then
    if ! (command -v mountpoint >/dev/null 2>&1 && mountpoint -q "$MOUNT_DIR" 2>/dev/null); then
        if [[ -z "$(ls -A "$MOUNT_DIR" 2>/dev/null || true)" ]]; then
            if prompt_yn "Remove empty mount directory (${MOUNT_DIR})?" "n"; then
                rmdir "$MOUNT_DIR"
                echo "Removed empty mount directory ${MOUNT_DIR}."
            fi
        else
            echo "Kept non-empty mount directory ${MOUNT_DIR}."
        fi
    fi
fi

echo ""
echo "=== Uninstall Complete ==="
if [[ "$RCLONE_REMOVED" -eq 1 ]]; then
    echo "Note: remote [${REMOTE_NAME}] was removed from ${RCLONE_CONF}; other remotes and files on OneDrive were NOT modified."
else
    echo "Note: rclone.conf (OneDrive credentials) and files on OneDrive were NOT modified or deleted."
fi
