#!/usr/bin/env bash
set -euo pipefail

# Start MongoRust on Ubuntu/Linux.
# Usage:
#   chmod +x start-mr.sh
#   ./start-mr.sh
#
# Optional env vars:
#   MONGORUST_HOST=127.0.0.1
#   MONGORUST_PORT=27018
#   MONGORUST_DATA_DIR=./data
#   MONGORUST_BIN=../target/release/mongorust

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

HOST="${MONGORUST_HOST:-127.0.0.1}"
PORT="${MONGORUST_PORT:-27018}"
DATA_DIR="${MONGORUST_DATA_DIR:-$ROOT_DIR/data}"
BIN="${MONGORUST_BIN:-$ROOT_DIR/target/release/mongorust}"

if [[ ! -x "$BIN" ]]; then
  echo "Binary not found: $BIN" >&2
  echo "Build/install first (run ./MongoDB-Rust/setup.sh on Ubuntu, or cargo build --release)." >&2
  exit 1
fi

mkdir -p "$DATA_DIR"

echo "Starting MongoRust..."
echo "  host: $HOST"
echo "  port: $PORT"
echo "  data: $DATA_DIR"
echo "  bin : $BIN"
echo ""
echo "Connect: mongodb://${HOST}:${PORT}/?directConnection=true"
echo ""

exec "$BIN" --host "$HOST" --port "$PORT" --data-dir "$DATA_DIR"
