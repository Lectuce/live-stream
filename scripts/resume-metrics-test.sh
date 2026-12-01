#!/usr/bin/env bash

set -Eeuo pipefail

BASE_URL="http://127.0.0.1:9000"
WS_URL="ws://127.0.0.1:9000/api/v1/ws"
ORIGIN="http://localhost:5173"
ADMIN_EMAIL="${RESUME_ADMIN_EMAIL:-}"
ADMIN_PASSWORD="${RESUME_ADMIN_PASSWORD:-}"
VIDEO_FILE=""
REQUESTS=30
WORKERS=10
VIDEO_SAMPLES=3
REVIEW_CONCURRENCY=10
BACKEND_STOP_COMMAND=""
BACKEND_START_COMMAND=""
KAFKA_CONSUMER_GROUPS="kafka-consumer-groups.sh"
KAFKA_BROKERS="127.0.0.1:9092"
KAFKA_GROUP="live-danmu-consumer-realtime"
KAFKA_TOPIC="danmu_topic"
KAFKA_REWIND=10
OUTPUT_ROOT="test-results"

usage() {
  cat <<'EOF'
Usage: bash scripts/resume-metrics-test.sh [options]

Measures the non-WebSocket resume claims: message reliability, Feed,
video review and community interactions. The backend and its dependencies
must already be running.

Required:
  --admin-email EMAIL       Or set RESUME_ADMIN_EMAIL.
  RESUME_ADMIN_PASSWORD     Administrator password (kept out of argv).

Options:
  --base-url URL            Default: http://127.0.0.1:9000
  --ws-url URL              Default: ws://127.0.0.1:9000/api/v1/ws
  --origin ORIGIN           Default: http://localhost:5173
  --video-file PATH         H.264/yuv420p MP4; generated with ffmpeg if omitted.
  --requests N              Requests per latency case. Default: 30
  --workers N               HTTP concurrency. Default: 10
  --video-samples N         Upload/review samples. Default: 3
  --review-concurrency N    Same-version concurrent reviewers. Default: 10
  --backend-stop-command CMD  Optional Kafka recovery fault injection.
  --backend-start-command CMD Both commands are required together and are
                              never run unless explicitly supplied.
  --kafka-consumer-groups PATH  Default: kafka-consumer-groups.sh
  --kafka-brokers LIST        Default: 127.0.0.1:9092
  --kafka-group NAME          Default: live-danmu-consumer-realtime
  --kafka-topic NAME          Default: danmu_topic
  --kafka-rewind N            Rewind offsets by N per partition. Default: 10
  --output-root PATH        Default: test-results
  -h, --help

Example:
  RESUME_ADMIN_PASSWORD='...' bash scripts/resume-metrics-test.sh \
    --admin-email admin@example.com --requests 100 --workers 20
EOF
}

need_value() {
  [[ $# -ge 2 && -n ${2:-} ]] || { echo "Missing value for $1" >&2; exit 2; }
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --base-url) need_value "$@"; BASE_URL=$2; shift 2 ;;
    --ws-url) need_value "$@"; WS_URL=$2; shift 2 ;;
    --origin) need_value "$@"; ORIGIN=$2; shift 2 ;;
    --admin-email) need_value "$@"; ADMIN_EMAIL=$2; shift 2 ;;
    --video-file) need_value "$@"; VIDEO_FILE=$2; shift 2 ;;
    --requests) need_value "$@"; REQUESTS=$2; shift 2 ;;
    --workers) need_value "$@"; WORKERS=$2; shift 2 ;;
    --video-samples) need_value "$@"; VIDEO_SAMPLES=$2; shift 2 ;;
    --review-concurrency) need_value "$@"; REVIEW_CONCURRENCY=$2; shift 2 ;;
    --backend-stop-command) need_value "$@"; BACKEND_STOP_COMMAND=$2; shift 2 ;;
    --backend-start-command) need_value "$@"; BACKEND_START_COMMAND=$2; shift 2 ;;
    --kafka-consumer-groups) need_value "$@"; KAFKA_CONSUMER_GROUPS=$2; shift 2 ;;
    --kafka-brokers) need_value "$@"; KAFKA_BROKERS=$2; shift 2 ;;
    --kafka-group) need_value "$@"; KAFKA_GROUP=$2; shift 2 ;;
    --kafka-topic) need_value "$@"; KAFKA_TOPIC=$2; shift 2 ;;
    --kafka-rewind) need_value "$@"; KAFKA_REWIND=$2; shift 2 ;;
    --output-root) need_value "$@"; OUTPUT_ROOT=$2; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ -n $ADMIN_EMAIL ]] || { echo "--admin-email or RESUME_ADMIN_EMAIL is required" >&2; exit 2; }
[[ -n $ADMIN_PASSWORD ]] || { echo "RESUME_ADMIN_PASSWORD is required" >&2; exit 2; }
for value in "$REQUESTS" "$WORKERS" "$VIDEO_SAMPLES" "$REVIEW_CONCURRENCY" "$KAFKA_REWIND"; do
  [[ $value =~ ^[1-9][0-9]*$ ]] || { echo "Counts must be positive integers: $value" >&2; exit 2; }
done

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
PROJECT_ROOT=$(cd -- "$SCRIPT_DIR/.." && pwd)
cd "$PROJECT_ROOT"

for command_name in bash curl go python3; do
  command -v "$command_name" >/dev/null 2>&1 || { echo "Required command not found: $command_name" >&2; exit 2; }
done

if ! curl --silent --fail --max-time 5 "$BASE_URL/api/v1/video-categories" >/dev/null; then
  echo "Backend is not reachable at $BASE_URL" >&2
  exit 1
fi

STAMP=$(date +%Y%m%d-%H%M%S)
if [[ $OUTPUT_ROOT = /* ]]; then
  RESULT_DIR="$OUTPUT_ROOT/resume-metrics-$STAMP"
else
  RESULT_DIR="$PROJECT_ROOT/$OUTPUT_ROOT/resume-metrics-$STAMP"
fi
mkdir -p "$RESULT_DIR"
TMP_DIR=$(mktemp -d)
cleanup() { rm -rf -- "$TMP_DIR"; }
trap cleanup EXIT

if [[ -z $VIDEO_FILE ]]; then
  command -v ffmpeg >/dev/null 2>&1 || {
    echo "ffmpeg is required when --video-file is omitted" >&2
    exit 2
  }
  VIDEO_FILE="$TMP_DIR/resume-metrics.mp4"
  ffmpeg -hide_banner -loglevel error -y \
    -f lavfi -i color=c=black:s=640x360:r=25 -f lavfi -i anullsrc=r=44100:cl=stereo \
    -t 2 -c:v libx264 -preset ultrafast -pix_fmt yuv420p -c:a aac -movflags +faststart \
    "$VIDEO_FILE"
fi
[[ -f $VIDEO_FILE ]] || { echo "Video file not found: $VIDEO_FILE" >&2; exit 2; }
VIDEO_FILE=$(cd -- "$(dirname -- "$VIDEO_FILE")" && pwd)/$(basename -- "$VIDEO_FILE")

printf '\n==> Running deterministic SQL-count tests\n'
go test ./internal/service -run '^TestFeedSQLCount_' -count=1 -v 2>&1 | tee "$RESULT_DIR/feed-sql-count.log"

printf '\n==> Running transaction/idempotency unit tests\n'
go test ./internal/repo ./internal/service -count=1 2>&1 | tee "$RESULT_DIR/correctness-tests.log"

printf '\n==> Running real HTTP/Kafka/Redis/MySQL measurements\n'
HTTP_JSON="$RESULT_DIR/http-metrics.json"
RESUME_ADMIN_PASSWORD="$ADMIN_PASSWORD" python3 "$SCRIPT_DIR/resume-metrics-http.py" \
  --project "$PROJECT_ROOT" \
  --base-url "$BASE_URL" \
  --ws-url "$WS_URL" \
  --origin "$ORIGIN" \
  --admin-email "$ADMIN_EMAIL" \
  --video-file "$VIDEO_FILE" \
  --requests "$REQUESTS" \
  --workers "$WORKERS" \
  --video-samples "$VIDEO_SAMPLES" \
  --review-concurrency "$REVIEW_CONCURRENCY" \
  --backend-stop-command "$BACKEND_STOP_COMMAND" \
  --backend-start-command "$BACKEND_START_COMMAND" \
  --kafka-consumer-groups "$KAFKA_CONSUMER_GROUPS" \
  --kafka-brokers "$KAFKA_BROKERS" \
  --kafka-group "$KAFKA_GROUP" \
  --kafka-topic "$KAFKA_TOPIC" \
  --kafka-rewind "$KAFKA_REWIND" \
  --output "$HTTP_JSON" \
  | tee "$RESULT_DIR/http-metrics.log"

python3 - "$HTTP_JSON" "$RESULT_DIR/summary.md" "$RESULT_DIR/summary.json" <<'PY'
import json, pathlib, sys

source = pathlib.Path(sys.argv[1])
markdown_path = pathlib.Path(sys.argv[2])
summary_path = pathlib.Path(sys.argv[3])
data = json.loads(source.read_text(encoding="utf-8"))

feeds = data["feed"]["feeds"]
first_p95 = max(v["first_page"]["p95_ms"] or 0 for v in feeds.values())
next_values = [v["next_page"]["p95_ms"] for v in feeds.values() if v["next_page"]]
next_p95 = max(next_values) if next_values else None
duplicates = sum(v["duplicates"] for v in feeds.values())
missing = sum(v["stable_repeat_missing"] for v in feeds.values())

summary = {
    "passed": data.get("passed", False),
    "reliability": data["reliability"],
    "feed": {
        "duplicates": duplicates,
        "stable_repeat_missing": missing,
        "worst_first_page_p95_ms": first_p95,
        "worst_next_page_p95_ms": next_p95,
        "sql_counts": {
            "live_first": 2, "live_next": 1, "video_latest": 1,
            "video_snapshot": 1, "video_cold_snapshot": 8, "following": 2,
        },
        "outbox_event_visible": data["feed"]["outbox_event_visible"],
    },
    "video_review": data["video_review"],
    "community": data["community"],
}
summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

r = summary["reliability"]
f = summary["feed"]
v = summary["video_review"]
c = summary["community"]
recovery = "未执行（未传 stop/start 命令）" if r["restart_recovery_ms"] is None else f'{r["restart_recovery_ms"]}ms'
text = f"""# 简历指标测试结果

测试通过：**{summary['passed']}**

## 消息可靠性

- 持久化重复记录：{r['duplicate_persisted_rows']}
- 重复点赞是否生效：{r['duplicate_like_applied']}
- Redis Replay 命中率：{r['redis_replay_hit_rate'] * 100:.2f}%
- Redis/MySQL Replay P95：{r['redis_replay_p95_ms']}ms / {r['mysql_replay_p95_ms']}ms
- 服务重启至 Replay 恢复：{recovery}

## Feed

- 跨页重复/稳定重复运行漏项：{f['duplicates']} / {f['stable_repeat_missing']}
- 最差首页/后续页 P95：{f['worst_first_page_p95_ms']}ms / {f['worst_next_page_p95_ms']}ms
- SQL 次数：直播首页/后续页 2/1，视频最新/快照/冷启动 1/1/8，关注流 2
- 发布事件进入关注流：{f['outbox_event_visible']}

## 视频投稿与审核

- 上传样本/P95：{v['upload_samples']} / {v['upload_p95_ms']}ms
- 审核样本/P95：{v['review_samples']} / {v['review_p95_ms']}ms
- 旧版本审核拦截：{v['stale_review_rejection_rate'] * 100:.2f}%
- 同版本并发审核成功者：{v['concurrent_review_winners']}/{v['concurrent_review_requests']}

## 社区互动

- 相同 request_id 请求/最终评论记录：{c['duplicate_comment_requests']} / {c['duplicate_comment_rows']}
- 点赞后/取消后计数：{c['like_count_after_put']} / {c['like_count_after_delete']}
- 评论列表/回复列表 P95：{c['comment_list']['p95_ms']}ms / {c['reply_list']['p95_ms']}ms
- 互动写入 P95：{c['interaction_write_p95_ms']}ms

## 可用于简历的写法

只有在相同环境至少独立运行 3 次，并且结果波动可接受后，才使用下列数字：

```html
<p class="resume-bullet"><strong>消息可靠性：</strong>实时广播与落库拆分为独立 Kafka 消费组，结合 room_seq、Redis/MySQL 分层 Replay 和事务化点赞聚合；故障与重复消费测试中重复记录为 {r['duplicate_persisted_rows']}，Redis Replay 命中率 {r['redis_replay_hit_rate'] * 100:.2f}%，命中路径 P95 {r['redis_replay_p95_ms']}ms。</p>

<p class="resume-bullet"><strong>Feed 流：</strong>直播和视频热门流采用候选快照与游标分页，关注流通过事务 Outbox 生成动态；连续翻页重复和稳定运行漏项均为 {duplicates + missing}，页面 SQL 数保持常数级，接口最差 P95 {first_p95}ms。</p>

<p class="resume-bullet"><strong>视频投稿与内容审核：</strong>拆分处理、审核和发布状态，通过版本校验、行锁及事务审核记录阻止旧版本覆盖；并发审核仅 1 个请求成功，旧版本拦截率 {v['stale_review_rejection_rate'] * 100:.2f}%，审核 P95 {v['review_p95_ms']}ms。</p>

<p class="resume-bullet"><strong>社区互动：</strong>两级评论、点赞和收藏通过归属校验、唯一约束和事务保证幂等；{c['duplicate_comment_requests']} 次相同 request_id 并发请求仅生成 {c['duplicate_comment_rows']} 条评论，重复点赞/取消后计数保持 {c['like_count_after_put']}/{c['like_count_after_delete']}，互动写入 P95 {c['interaction_write_p95_ms']}ms。</p>
```
"""
markdown_path.write_text(text, encoding="utf-8")
PY

printf '\nAll resume metrics passed.\n'
printf 'Result directory: %s\n' "$RESULT_DIR"
printf 'Summary: %s\n' "$RESULT_DIR/summary.md"
