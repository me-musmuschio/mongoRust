#!/usr/bin/env bash
set -euo pipefail

# MongoRust setup script for Ubuntu/Debian servers.
# - Installs build dependencies (if needed)
# - Installs Rust toolchain via rustup (if needed)
# - Builds mongorust from source
# - Installs binary + creates data dir + (optional) systemd service
#
# Usage:
#   chmod +x setup.sh
#   sudo ./setup.sh
#
# Optional env vars:
#   MONGORUST_HOST=0.0.0.0
#   MONGORUST_PORT=27018
#   MONGORUST_DATA_DIR=/var/lib/mongorust
#   MONGORUST_USER=mongorust
#   MONGORUST_BIN=/usr/local/bin/mongorust
#   MONGORUST_SERVICE=1        # 1=create/enable systemd service, 0=skip
#   MONGORUST_SOURCE_DIR=...   # path to source (defaults to parent of this script or current dir)

if [[ "${EUID:-$(id -u)}" -ne 0 ]]; then
  echo "Please run as root (use: sudo ./setup.sh)" >&2
  exit 1
fi

HOST="${MONGORUST_HOST:-0.0.0.0}"
PORT="${MONGORUST_PORT:-27018}"
DATA_DIR="${MONGORUST_DATA_DIR:-/var/lib/mongorust}"
SERVICE_USER="${MONGORUST_USER:-mongorust}"
BIN_DST="${MONGORUST_BIN:-/usr/local/bin/mongorust}"
INSTALL_SERVICE="${MONGORUST_SERVICE:-1}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_DIR="${MONGORUST_SOURCE_DIR:-}"

echo "==> MongoRust setup"
echo "    host: $HOST"
echo "    port: $PORT"
echo "    data: $DATA_DIR"
echo "    user: $SERVICE_USER"
echo "    bin : $BIN_DST"

if ! command -v apt-get >/dev/null 2>&1; then
  echo "This setup script currently supports Ubuntu/Debian (apt-get required)." >&2
  exit 1
fi

echo "==> Installing build dependencies..."
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y curl build-essential pkg-config ca-certificates git

# Locate source (expects Cargo.toml with mongorust)
if [[ -z "$SOURCE_DIR" ]]; then
  if [[ -f "$SCRIPT_DIR/../Cargo.toml" ]]; then
    SOURCE_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
  elif [[ -f "$SCRIPT_DIR/Cargo.toml" ]]; then
    SOURCE_DIR="$SCRIPT_DIR"
  elif [[ -f "./Cargo.toml" ]]; then
    SOURCE_DIR="$(pwd)"
  else
    echo "Could not find MongoRust source (Cargo.toml)." >&2
    echo "Set MONGORUST_SOURCE_DIR=/path/to/mongoRust and rerun." >&2
    exit 1
  fi
fi
echo "==> Source dir: $SOURCE_DIR"

# Install rustup/cargo for root if missing (build runs as root here for simplicity)
if ! command -v cargo >/dev/null 2>&1; then
  echo "==> Installing Rust toolchain (rustup)..."
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
fi

# shellcheck disable=SC1091
if [[ -f "$HOME/.cargo/env" ]]; then
  source "$HOME/.cargo/env"
fi

if ! command -v cargo >/dev/null 2>&1; then
  echo "cargo not found after rustup install. Ensure $HOME/.cargo/bin is in PATH." >&2
  exit 1
fi

echo "==> Building mongorust (release, non-AVX target configured by .cargo/config.toml)..."
cd "$SOURCE_DIR"
cargo build --release

if [[ ! -f "$SOURCE_DIR/target/release/mongorust" ]]; then
  echo "Build finished but binary not found at $SOURCE_DIR/target/release/mongorust" >&2
  exit 1
fi

echo "==> Installing binary..."
install -m 0755 "$SOURCE_DIR/target/release/mongorust" "$BIN_DST"

echo "==> Creating service user/data dir..."
if ! id -u "$SERVICE_USER" >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /usr/sbin/nologin "$SERVICE_USER"
fi
mkdir -p "$DATA_DIR"
chown -R "$SERVICE_USER:$SERVICE_USER" "$DATA_DIR"
chmod 0750 "$DATA_DIR"

if [[ "$INSTALL_SERVICE" == "1" ]]; then
  if ! command -v systemctl >/dev/null 2>&1; then
    echo "systemctl not found; skipping service installation."
  else
    echo "==> Writing systemd service..."
    cat > /etc/systemd/system/mongorust.service <<SERVICE
[Unit]
Description=MongoRust (MongoDB-compatible server)
After=network.target

[Service]
Type=simple
User=${SERVICE_USER}
Group=${SERVICE_USER}
ExecStart=${BIN_DST} --host ${HOST} --port ${PORT} --data-dir ${DATA_DIR}
Restart=on-failure
RestartSec=2
LimitNOFILE=65536
# Do not touch existing MongoDB installations; this runs on its own port/data dir.

[Install]
WantedBy=multi-user.target
SERVICE

    systemctl daemon-reload
    systemctl enable --now mongorust
    systemctl --no-pager --full status mongorust || true
  fi
else
  echo "==> Skipping systemd service (MONGORUST_SERVICE=0)."
  echo "Run manually:"
  echo "  $BIN_DST --host $HOST --port $PORT --data-dir $DATA_DIR"
fi

echo ""
echo "==> Done."
echo "Connect string:"
if [[ "$HOST" == "0.0.0.0" ]]; then
  echo "  mongodb://<SERVER-IP>:${PORT}/?directConnection=true"
else
  echo "  mongodb://${HOST}:${PORT}/?directConnection=true"
fi
echo ""
echo "Notes:"
echo "- Default MongoDB (27017) is NOT modified. MongoRust uses port ${PORT} and data dir ${DATA_DIR}."
echo "- If exposed to network, create a SCRAM user (createUser) so auth is required."
echo "- Firewall (optional): ufw allow ${PORT}/tcp"
