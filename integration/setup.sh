#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for tool in python3 git docker curl; do command -v "$tool" >/dev/null || { echo "Install $tool first" >&2; exit 1; }; done
docker info >/dev/null
python3 integration/harness.py --check-storage
if ! cargo --version >/dev/null 2>&1; then
  command -v rustup >/dev/null || { echo 'Install Rust via rustup first' >&2; exit 1; }
  rustup default stable
fi
cargo build --locked --release --target-dir target -p pipeline-daemon -p linear-ticket-worker
./build-worker.sh "${TICKET_WORKER_IMAGE:-linear-ticket-worker:integration}"
