#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

RUN_ID="$(date +%Y%m%d-%H%M%S)"
RESULT_DIR="${RESULT_DIR:-test-results/resume-metrics-$RUN_ID}"
MANIFEST="${MANIFEST:-$RESULT_DIR/manifest.json}"
BASE_URL="${BASE_URL:-http://127.0.0.1:9000}"
WS_URL="${WS_URL:-ws://127.0.0.1:9000/api/v1/ws}"
DIAG_URL="${DIAG_URL:-http://127.0.0.1:6060}"
PROFILE="${PROFILE:-standard}"
ROUNDS="${ROUNDS:-3}"
BANDWIDTH="${BANDWIDTH:-loopback}"
mkdir -p "$RESULT_DIR"

if [[ "$PROFILE" == "full" ]]; then
  SEED_USERS="${SEED_USERS:-10000}"
  SEED_ROOMS="${SEED_ROOMS:-10000}"
  SEED_VIDEOS="${SEED_VIDEOS:-100000}"
  SEED_FOLLOWS="${SEED_FOLLOWS:-10000}"
  SEED_COMMENTS="${SEED_COMMENTS:-10000}"
  SEED_REPLIES_PER_ROOT="${SEED_REPLIES_PER_ROOT:-10}"
  SEED_TOTAL_COMMENT_LIKES="${SEED_TOTAL_COMMENT_LIKES:-100000}"
  SEED_DANMAS="${SEED_DANMAS:-2000}"
else
  SEED_USERS="${SEED_USERS:-1000}"
  SEED_ROOMS="${SEED_ROOMS:-500}"
  SEED_VIDEOS="${SEED_VIDEOS:-500}"
  SEED_FOLLOWS="${SEED_FOLLOWS:-500}"
  SEED_COMMENTS="${SEED_COMMENTS:-10000}"
  SEED_REPLIES_PER_ROOT="${SEED_REPLIES_PER_ROOT:--1}"
  SEED_TOTAL_COMMENT_LIKES="${SEED_TOTAL_COMMENT_LIKES:--1}"
  SEED_DANMAS="${SEED_DANMAS:-2000}"
fi

echo "==> Running deterministic Feed SQL-count checks"
go test ./internal/service -run '^TestFeedSQLCount_' -count=1 -v 2>&1 | tee "$RESULT_DIR/feed-sql-count.log"

echo "==> Seeding benchmark data (profile=$PROFILE)"
go run ./cmd/resume-bench seed \
  --confirm-test-data \
  --manifest "$MANIFEST" \
  --users "$SEED_USERS" \
  --rooms "$SEED_ROOMS" \
  --videos "$SEED_VIDEOS" \
  --follows "$SEED_FOLLOWS" \
  --comments "$SEED_COMMENTS" \
  --replies-per-root "$SEED_REPLIES_PER_ROOT" \
  --likes-per-comment "${SEED_LIKES_PER_COMMENT:-2}" \
  --total-comment-likes "$SEED_TOTAL_COMMENT_LIKES" \
  --danmas "$SEED_DANMAS" | tee "$RESULT_DIR/seed.json"

SUITES="${SUITES:-}"
if [[ -z "$SUITES" ]]; then
  SUITES="replay,feed,review,community"
  if curl -sf --max-time 2 "$DIAG_URL/debug/kafka/realtime/status" >/dev/null 2>&1; then
    SUITES="reliability,$SUITES"
  else
    echo "NOTE: diagnostics consumer control not enabled on $DIAG_URL; skipping 'reliability' suite."
    echo "      Start backend with BENCH_DIAGNOSTICS_CONSUMER_CONTROL=1 to include Kafka pause/recovery."
  fi
fi

SUITE_ARGS=(
  --base-url "$BASE_URL"
  --ws-url "$WS_URL"
  --diag-url "$DIAG_URL"
  --manifest "$MANIFEST"
  --output-dir "$RESULT_DIR"
  --suites "$SUITES"
  --rounds "$ROUNDS"
  --bandwidth "$BANDWIDTH"
  --replay-concurrencies "${REPLAY_CONCURRENCIES:-100,500,1000}"
  --replay-requests "${REPLAY_REQUESTS:-1000}"
  --feed-concurrency "${FEED_CONCURRENCY:-100}"
  --feed-requests "${FEED_REQUESTS:-500}"
  --review-rounds "${REVIEW_ROUNDS:-1000}"
  --review-concurrency "${REVIEW_CONCURRENCY:-20}"
  --community-concurrency "${COMMUNITY_CONCURRENCY:-100}"
  --community-requests "${COMMUNITY_REQUESTS:-500}"
  --outage "${OUTAGE_DURATION:-30s}"
)
if [[ -n "${UPLOAD_SIZES_MB:-}" ]]; then
  SUITE_ARGS+=(--upload-sizes-mb "$UPLOAD_SIZES_MB")
fi

status=0
go run ./cmd/resume-bench suite "${SUITE_ARGS[@]}" | tee "$RESULT_DIR/suite.json" || status=1

namespace="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["namespace"])' "$MANIFEST")"
printf '\nResults: %s\n' "$RESULT_DIR"
printf 'Markdown Report: %s/suite-report.md\n' "$RESULT_DIR"
printf 'Cleanup after inspection:\n  go run ./cmd/resume-bench cleanup --manifest %q --namespace %q --confirm-cleanup\n' "$MANIFEST" "$namespace"
exit "$status"
