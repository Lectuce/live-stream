#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

OUT="${OUT:-bin/resume-bench}"
mkdir -p "$(dirname "$OUT")"
go build -o "$OUT" ./cmd/resume-bench
echo "Built standalone load-generator binary: $OUT"
echo "Copy '$OUT' and your manifest.json to a separate load machine, then run:"
echo "  ulimit -n 65535"
echo "  $OUT sweep --http-only --base-url http://<BACKEND_LAN_IP>:9000 --manifest manifest.json --output-dir sweep-remote --bandwidth lan"
