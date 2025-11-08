#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
rm -f queuectl.db || true
./queuectl.sh worker start --count 2
./queuectl.sh enqueue '{"id":"ok1","command":"echo OK1"}'
./queuectl.sh enqueue '{"id":"bad1","command":"no-such-cmd"}'
sleep 4
./queuectl.sh status
./queuectl.sh worker stop
