#!/usr/bin/env bash
# Interactive installer for ODmount (odmntd, odmnt, odmnt-webopen).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/SlugZero/odmount/main/scripts/install.sh | bash
#   ./scripts/install.sh [--version vX.Y.Z] [--from-source] [--bin-dir DIR] [--yes] [--skip-setup] [--no-systemd]

set -euo pipefail

REPO="SlugZero/odmount"
RAW_BASE="https://raw.githubusercontent.com/${REPO}/main"
DEFAULT_BIN_DIR="${XDG_BIN_HOME:-$HOME/.local/bin}"
DEFAULT_CACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/odmnt"
DEFAULT_DATA_DIR="${XDG_DATA_HOME:-$HOME/.local/share}"
DEFAULT_CONFIG_DIR="${XDG_CONFIG_HOME:-$HOME/.config}"

VERSION="${ODMOUNT_VERSION:-}"
FROM_SOURCE=0
BIN_DIR="$DEFAULT_BIN_DIR"
ASSUME_YES=0
SKIP_SETUP=0
NO_SYSTEMD=0
HEADLESS=0

STAGING_DIR=""
cleanup() {
    if [[ -n "$STAGING_DIR" && -d "$STAGING_DIR" ]]; then
        rm -rf "$STAGING_DIR"
    fi
}
trap cleanup EXIT

usage() {
    cat <<EOF
ODmount interactive installer

Options:
  --version TAG     Install a specific GitHub Release tag (e.g. v0.1.0)
  --from-source     Build odmntd, odmnt, and odmnt-webopen from source (CGO_ENABLED=0)
  --bin-dir DIR     Install binaries into DIR (default: ${DEFAULT_BIN_DIR})
  -y, --yes         Non-interactive mode (accept defaults for all prompts)
  --skip-setup      Skip interactive OneDrive OAuth setup
  --headless        Use headless OAuth setup (paste redirect URL from another device)
  --no-systemd      Skip writing and enabling the systemd --user service
  -h, --help        Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --version)
            [[ $# -ge 2 ]] || { echo "Error: --version requires a tag argument" >&2; exit 1; }
            VERSION="$2"
            shift 2
            ;;
        --version=*)
            VERSION="${1#*=}"
            shift
            ;;
        --from-source)
            FROM_SOURCE=1
            shift
            ;;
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
        --skip-setup)
            SKIP_SETUP=1
            shift
            ;;
        --headless)
            HEADLESS=1
            shift
            ;;
        --no-systemd)
            NO_SYSTEMD=1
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

# prompt_value VAR PROMPT DEFAULT
prompt_value() {
    local __var="$1"
    local __prompt="$2"
    local __default="$3"
    local __reply=""
    if can_prompt; then
        if [[ -n "$__default" ]]; then
            printf '%s [%s]: ' "$__prompt" "$__default" >/dev/tty
        else
            printf '%s: ' "$__prompt" >/dev/tty
        fi
        IFS= read -r __reply </dev/tty || __reply=""
    fi
    if [[ -z "$__reply" ]]; then
        __reply="$__default"
    fi
    printf -v "$__var" '%s' "$__reply"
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

# --- Pre-flight checks ---
OS="$(uname -s)"
if [[ "$OS" != "Linux" ]]; then
    echo "Error: ODmount requires Linux with FUSE 3 (detected: ${OS})." >&2
    exit 1
fi

RAW_ARCH="$(uname -m)"
case "$RAW_ARCH" in
    x86_64|amd64) ARCH="amd64" ;;
    aarch64|arm64) ARCH="arm64" ;;
    *)
        echo "Error: unsupported CPU architecture: ${RAW_ARCH} (supported: amd64, arm64)." >&2
        exit 1
        ;;
esac

FUSERMOUNT_BIN="$(command -v fusermount3 || true)"
if [[ -z "$FUSERMOUNT_BIN" ]]; then
    echo "Warning: fusermount3 (FUSE 3) was not found in PATH." >&2
    echo "Install it first with one of:" >&2
    echo "  Debian/Ubuntu: sudo apt install fuse3" >&2
    echo "  Fedora/RHEL:   sudo dnf install fuse3" >&2
    echo "  Arch Linux:    sudo pacman -S fuse3" >&2
    if can_prompt; then
        if ! prompt_yn "Continue installation without fusermount3?" "n"; then
            echo "Aborted."
            exit 1
        fi
    fi
    FUSERMOUNT_BIN="/usr/bin/fusermount3"
fi

BIN_DIR="$(expand_path "$BIN_DIR")"
mkdir -p "$BIN_DIR"

# Detect whether we are running from an ODmount source checkout.
SOURCE_ROOT=""
if [[ -f "go.mod" ]] && grep -q "module github.com/SlugZero/odmount" go.mod; then
    SOURCE_ROOT="$(pwd)"
elif [[ -n "${BASH_SOURCE[0]:-}" && -f "${BASH_SOURCE[0]}" ]]; then
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    CANDIDATE="$(cd "${SCRIPT_DIR}/.." && pwd)"
    if [[ -f "${CANDIDATE}/go.mod" ]] && grep -q "module github.com/SlugZero/odmount" "${CANDIDATE}/go.mod"; then
        SOURCE_ROOT="$CANDIDATE"
    fi
fi

# --- Install binaries ---
EXTRACTED_DIR=""
build_from_source() {
    command -v go >/dev/null 2>&1 || {
        echo "Error: 'go' is required for --from-source installation." >&2
        exit 1
    }
    local work_dir="$SOURCE_ROOT"
    if [[ -z "$work_dir" ]]; then
        command -v git >/dev/null 2>&1 || {
            echo "Error: 'git' is required to clone ${REPO} for --from-source installation." >&2
            exit 1
        }
        STAGING_DIR="$(mktemp -d)"
        work_dir="${STAGING_DIR}/odmount"
        echo "Cloning https://github.com/${REPO}.git..."
        git clone --depth 1 "https://github.com/${REPO}.git" "$work_dir"
    fi
    local -a go_env=("CGO_ENABLED=0")
    echo "Building ODmount binaries from ${work_dir} (CGO_ENABLED=0)..."
    for pkg in odmntd odmnt odmnt-webopen; do
        (cd "$work_dir" && env "${go_env[@]}" go build -trimpath -o "${BIN_DIR}/${pkg}" "./cmd/${pkg}")
    done
    chmod 0755 "${BIN_DIR}/odmntd" "${BIN_DIR}/odmnt" "${BIN_DIR}/odmnt-webopen"
    if [[ -f "${work_dir}/internal/webui/static/icon.png" ]]; then
        EXTRACTED_DIR="$work_dir"
    fi
}

install_from_release() {
    for tool in curl tar sha256sum; do
        command -v "$tool" >/dev/null 2>&1 || {
            echo "Error: '${tool}' is required to download release archives." >&2
            exit 1
        }
    done
    local tag="$VERSION"
    if [[ -z "$tag" ]]; then
        echo "Checking latest release for ${REPO}..."
        local api_json=""
        if api_json="$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" 2>/dev/null)"; then
            tag="$(printf '%s\n' "$api_json" | sed -n 's/.*"tag_name":[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
        fi
        if [[ -z "$tag" ]]; then
            if [[ -n "$SOURCE_ROOT" ]] && command -v go >/dev/null 2>&1; then
                echo "No published GitHub release found; building from local source checkout instead."
                build_from_source
                return 0
            fi
            echo "Error: could not find a published release for ${REPO}." >&2
            echo "Run with --from-source to build from source (requires Go and Git)." >&2
            exit 1
        fi
    fi

    STAGING_DIR="$(mktemp -d)"
    local archive="odmount-${tag}-linux-${ARCH}.tar.gz"
    local base_url="https://github.com/${REPO}/releases/download/${tag}"
    echo "Downloading ${archive}..."
    curl -fsSL "${base_url}/${archive}" -o "${STAGING_DIR}/${archive}"
    curl -fsSL "${base_url}/SHA256SUMS" -o "${STAGING_DIR}/SHA256SUMS"

    echo "Verifying SHA-256 checksum..."
    (cd "$STAGING_DIR" && grep " ${archive}\$" SHA256SUMS | sha256sum -c -)

    tar -C "$STAGING_DIR" -xzf "${STAGING_DIR}/${archive}"
    EXTRACTED_DIR="${STAGING_DIR}/odmount-${tag}-linux-${ARCH}"
    for pkg in odmntd odmnt odmnt-webopen; do
        install -m 0755 "${EXTRACTED_DIR}/${pkg}" "${BIN_DIR}/${pkg}"
    done
    echo "Installed ODmount ${tag} binaries to ${BIN_DIR}."
}

if [[ "$FROM_SOURCE" -eq 1 ]]; then
    build_from_source
else
    install_from_release
fi

case ":${PATH}:" in
    *":${BIN_DIR}:"*) ;;
    *)
        echo "Warning: ${BIN_DIR} is not in your PATH. Add it in your shell profile, e.g.:"
        echo "  export PATH=\"${BIN_DIR}:\$PATH\""
        ;;
esac

# --- Interactive configuration wizard ---
echo ""
echo "=== ODmount Configuration ==="

RCLONE_CONF="${RCLONE_CONFIG:-${DEFAULT_CONFIG_DIR}/rclone/rclone.conf}"
REMOTE_NAME="onedrive"
prompt_value REMOTE_NAME "OneDrive remote name in rclone.conf" "$REMOTE_NAME"
REMOTE_NAME="${REMOTE_NAME%:}"

has_remote=0
if [[ -f "$RCLONE_CONF" ]] && grep -qFx "[${REMOTE_NAME}]" "$RCLONE_CONF"; then
    has_remote=1
fi

is_headless() {
    [[ "$HEADLESS" -eq 1 ]] || [[ -z "${DISPLAY:-}" && -z "${WAYLAND_DISPLAY:-}" ]]
}

if [[ "$SKIP_SETUP" -eq 0 ]]; then
    SETUP_EXTRA_ARGS=()
    if is_headless; then
        SETUP_EXTRA_ARGS+=("--headless")
        if [[ "$HEADLESS" -eq 0 ]]; then
            echo "No graphical display detected (DISPLAY/WAYLAND_DISPLAY unset); using headless OAuth flow."
        fi
    fi
    if [[ "$has_remote" -eq 1 ]]; then
        echo "Found existing remote [${REMOTE_NAME}] in ${RCLONE_CONF}."
        if can_prompt && prompt_yn "Re-authenticate [${REMOTE_NAME}] now?" "n"; then
            "${BIN_DIR}/odmntd" setup --reconnect "${SETUP_EXTRA_ARGS[@]}" "$REMOTE_NAME" </dev/tty
        fi
    else
        if can_prompt; then
            echo "No remote [${REMOTE_NAME}] found in ${RCLONE_CONF}."
            if prompt_yn "Run interactive OneDrive OAuth setup now?" "y"; then
                "${BIN_DIR}/odmntd" setup "${SETUP_EXTRA_ARGS[@]}" "$REMOTE_NAME" </dev/tty
            fi
        else
            echo "Skipping OneDrive OAuth setup (non-interactive). Run later with:"
            if is_headless; then
                echo "  ${BIN_DIR}/odmntd setup --headless ${REMOTE_NAME}"
            else
                echo "  ${BIN_DIR}/odmntd setup ${REMOTE_NAME}"
            fi
        fi
    fi
fi

SUBFOLDER=""
prompt_value SUBFOLDER "Optional OneDrive subfolder to mount (empty = entire drive)" ""
SUBFOLDER="${SUBFOLDER#/}"
SUBFOLDER="${SUBFOLDER%/}"
if [[ -n "$SUBFOLDER" ]]; then
    REMOTE_SPEC="${REMOTE_NAME}:${SUBFOLDER}"
else
    REMOTE_SPEC="${REMOTE_NAME}:"
fi

MOUNT_DIR="$HOME/OneDrive"
prompt_value MOUNT_DIR "Mount directory" "$MOUNT_DIR"
MOUNT_DIR="$(expand_path "$MOUNT_DIR")"
if [[ -d "$MOUNT_DIR" ]] && [[ -n "$(ls -A "$MOUNT_DIR" 2>/dev/null || true)" ]]; then
    echo "Warning: ${MOUNT_DIR} is not empty; existing files will be hidden while mounted."
fi
mkdir -p "$MOUNT_DIR"

CACHE_DIR="$DEFAULT_CACHE_DIR"
prompt_value CACHE_DIR "Local cache directory" "$CACHE_DIR"
CACHE_DIR="$(expand_path "$CACHE_DIR")"

MAX_CACHE_SIZE="20G"
prompt_value MAX_CACHE_SIZE "Max unpinned cache size (e.g. 20G, 50G, or 0 for unlimited)" "$MAX_CACHE_SIZE"

ALLOW_OTHER=0
if prompt_yn "Allow other OS users to access the mount (--allow-other)?" "n"; then
    ALLOW_OTHER=1
    echo "Note: --allow-other requires 'user_allow_other' enabled in /etc/fuse.conf."
fi

# Build ExecStart command line.
EXEC_ARGS=("${BIN_DIR}/odmntd" "--remote" "$REMOTE_SPEC" "--mount" "$MOUNT_DIR")
if [[ "$CACHE_DIR" != "$DEFAULT_CACHE_DIR" ]]; then
    EXEC_ARGS+=("--cache-dir" "$CACHE_DIR")
fi
if [[ "$MAX_CACHE_SIZE" != "20G" ]]; then
    EXEC_ARGS+=("--max-cache-size" "$MAX_CACHE_SIZE")
fi
if [[ "$ALLOW_OTHER" -eq 1 ]]; then
    EXEC_ARGS+=("--allow-other")
fi

# Quote arguments safely for systemd ExecStart.
EXEC_START=""
for arg in "${EXEC_ARGS[@]}"; do
    if [[ "$arg" == *[[:space:]]* ]]; then
        EXEC_START+=" \"${arg}\""
    else
        EXEC_START+=" ${arg}"
    fi
done
EXEC_START="${EXEC_START# }"

EXEC_STOP_MOUNT="$MOUNT_DIR"
if [[ "$EXEC_STOP_MOUNT" == *[[:space:]]* ]]; then
    EXEC_STOP_MOUNT="\"${EXEC_STOP_MOUNT}\""
fi

# --- systemd --user service ---
SERVICE_FILE="${DEFAULT_CONFIG_DIR}/systemd/user/odmntd.service"
DROPIN_DIR="${SERVICE_FILE}.d"
OVERRIDE_FILE="${DROPIN_DIR}/override.conf"
SERVICE_ENABLED=0
if [[ "$NO_SYSTEMD" -eq 0 ]] && command -v systemctl >/dev/null 2>&1; then
    if prompt_yn "Install and enable systemd --user service (odmntd.service)?" "y"; then
        mkdir -p "$(dirname "$SERVICE_FILE")" "$DROPIN_DIR"
        cat > "$SERVICE_FILE" <<EOF
[Unit]
Description=ODmount OneDrive FUSE Filesystem Daemon
Documentation=https://github.com/${REPO}
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=%h/.local/bin/odmntd --remote onedrive: --mount %h/OneDrive
ExecStop=/usr/bin/fusermount3 -uz %h/OneDrive
Restart=on-failure
RestartSec=3
# Do not set NoNewPrivileges=true: /usr/bin/fusermount3 relies on its setuid bit
# to mount and unmount FUSE filesystems for non-root systemd user services.

[Install]
WantedBy=default.target
EOF
        cat > "$OVERRIDE_FILE" <<EOF
[Service]
ExecStart=
ExecStart=${EXEC_START}
ExecStop=
ExecStop=${FUSERMOUNT_BIN} -uz ${EXEC_STOP_MOUNT}
EOF
        if systemctl --user daemon-reload && systemctl --user enable odmntd.service && systemctl --user restart odmntd.service; then
            SERVICE_ENABLED=1
        else
            echo "Warning: wrote ${SERVICE_FILE} and ${OVERRIDE_FILE}, but could not start systemd --user service."
            echo "You can enable it manually with: systemctl --user enable --now odmntd.service"
        fi
    fi
fi

# --- Optional MS Office Web opener desktop entry ---
if prompt_yn "Install desktop entry for opening Office files in Microsoft 365 Web?" "n"; then
    APP_DIR="${DEFAULT_DATA_DIR}/applications"
    ICON_DIR="${DEFAULT_DATA_DIR}/icons/hicolor/256x256/apps"
    mkdir -p "$APP_DIR" "$ICON_DIR"

    DESKTOP_SRC=""
    if [[ -n "$EXTRACTED_DIR" && -f "${EXTRACTED_DIR}/odmnt-webopen.desktop" ]]; then
        DESKTOP_SRC="${EXTRACTED_DIR}/odmnt-webopen.desktop"
    elif [[ -n "$EXTRACTED_DIR" && -f "${EXTRACTED_DIR}/packaging/desktop/odmnt-webopen.desktop" ]]; then
        DESKTOP_SRC="${EXTRACTED_DIR}/packaging/desktop/odmnt-webopen.desktop"
    fi
    if [[ -n "$DESKTOP_SRC" ]]; then
        sed "s|^Exec=odmnt-webopen |Exec=${BIN_DIR}/odmnt-webopen |" "$DESKTOP_SRC" > "${APP_DIR}/odmnt-webopen.desktop"
    fi

    ICON_SRC=""
    if [[ -n "$EXTRACTED_DIR" && -f "${EXTRACTED_DIR}/icon.png" ]]; then
        ICON_SRC="${EXTRACTED_DIR}/icon.png"
    elif [[ -n "$EXTRACTED_DIR" && -f "${EXTRACTED_DIR}/internal/webui/static/icon.png" ]]; then
        ICON_SRC="${EXTRACTED_DIR}/internal/webui/static/icon.png"
    fi
    if [[ -n "$ICON_SRC" ]]; then
        install -m 0644 "$ICON_SRC" "${ICON_DIR}/odmnt.png"
    fi

    if command -v update-desktop-database >/dev/null 2>&1; then
        update-desktop-database "$APP_DIR" || true
    fi
fi

# --- Optional file manager sync emblems & context menu ---
if prompt_yn "Install file manager sync emblems & context menu (Nemo/Nautilus/Caja/Dolphin)?" "n"; then
    FM_SRC=""
    if [[ -n "$EXTRACTED_DIR" && -d "${EXTRACTED_DIR}/filemanager" ]]; then
        FM_SRC="${EXTRACTED_DIR}/filemanager"
    elif [[ -n "$EXTRACTED_DIR" && -d "${EXTRACTED_DIR}/packaging/filemanager" ]]; then
        FM_SRC="${EXTRACTED_DIR}/packaging/filemanager"
    fi
    if [[ -n "$FM_SRC" ]]; then
        EMBLEM_DIR="${DEFAULT_DATA_DIR}/icons/hicolor/scalable/emblems"
        mkdir -p "$EMBLEM_DIR"
        install -m 0644 "${FM_SRC}/emblems/"*.svg "$EMBLEM_DIR/"
        if command -v gtk-update-icon-cache >/dev/null 2>&1; then
            gtk-update-icon-cache -f -t "${DEFAULT_DATA_DIR}/icons/hicolor" || true
        fi
        for fm in nemo nautilus caja; do
            if command -v "$fm" >/dev/null 2>&1; then
                EXT_DIR="${DEFAULT_DATA_DIR}/${fm}-python/extensions"
                mkdir -p "$EXT_DIR"
                install -m 0644 "${FM_SRC}/odmnt_extension.py" "${EXT_DIR}/odmnt_extension.py"
                echo "Installed ${fm} extension to ${EXT_DIR}/odmnt_extension.py"
            fi
        done
        if command -v dolphin >/dev/null 2>&1; then
            KIO_DIR="${DEFAULT_DATA_DIR}/kio/servicemenus"
            mkdir -p "$KIO_DIR"
            install -m 0644 "${FM_SRC}/odmnt-dolphin.desktop" "${KIO_DIR}/odmnt-dolphin.desktop"
            echo "Installed Dolphin ServiceMenu to ${KIO_DIR}/odmnt-dolphin.desktop"
        fi
        echo "Note: restart your file manager (e.g. nemo -q) to load the extension."
    fi
fi

echo ""
echo "=== Installation Complete ==="
echo "  Binaries:   ${BIN_DIR}/{odmntd,odmnt,odmnt-webopen}"
echo "  Remote:     ${REMOTE_SPEC}"
echo "  Mountpoint: ${MOUNT_DIR}"
echo "  Cache Dir:  ${CACHE_DIR} (max unpinned: ${MAX_CACHE_SIZE})"
if [[ "$SERVICE_ENABLED" -eq 1 ]]; then
    echo "  Service:    odmntd.service enabled and started"
    echo "  Override:   ${OVERRIDE_FILE}"
elif [[ "$NO_SYSTEMD" -eq 0 ]]; then
    echo "  Start:      ${EXEC_START}"
fi
echo ""
echo "Useful commands:"
echo "  odmnt status        # Check connection, cache usage, and sync queues"
echo "  odmnt ui            # Open the local browser GUI (127.0.0.1)"
echo "  odmnt pin <path>    # Pin files/folders for offline access"
echo ""
echo "To uninstall later:"
echo "  curl -fsSL ${RAW_BASE}/scripts/uninstall.sh | bash"
