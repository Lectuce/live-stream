# 简历指标统一压测与核对工具（`cmd/resume-bench`）

`cmd/resume-bench` 整合了批量分批造数、消息可靠性（Kafka 点赞重放 + 30s 断流恢复）、Replay 并发压测、Feed 静态/动态与首页/续页并发压测、视频审核 1,000 轮并发及多阶段耗时、社区 100 次幂等/混沌一致性与 100~500 并发读写 P95，以及预热 + 3 轮自动化汇总报告。

所有测试数据均带独立命名空间与 manifest；清理命令只删除 manifest 记录的 ID 与临时 Redis 会话键。

---

## 启动后端（推荐测试环境变量）

后端默认监听 `:9000`，诊断端口为 `127.0.0.1:6060`。如需完整覆盖 **30s 消费者暂停恢复**、**200MB / 10 并发上传** 以及 **100~500 并发社区写入**，启动后端时开启以下环境变量（默认值保持生产安全限制不变）：

```bash
BENCH_DIAGNOSTICS_CONSUMER_CONTROL=1 \
VIDEO_MAX_UPLOAD_MB=256 \
VIDEO_UPLOAD_CONCURRENCY=16 \
COMMUNITY_LIMIT_COMMENT=10000 \
COMMUNITY_LIMIT_INTERACTION=10000 \
bash scripts/start-backend.sh
```

---

## 一键运行

### 1. 标准规模（默认 3 轮 + 预热）

```bash
bash scripts/resume-metrics-extended.sh
```

默认造数：1,000 用户、500 直播间、500 视频、500 关注、10,000 评论、20,000 点赞、2,000 弹幕，并预创建 Redis `sid` 会话。

### 2. 全量简历规模（1w 直播间 / 10w 视频 / 1w 关注 / 1w 根评论×10 回复 / 10w 点赞）

```bash
PROFILE=full \
UPLOAD_SIZES_MB="50,200" \
BANDWIDTH="loopback" \
bash scripts/resume-metrics-extended.sh
```

可通过环境变量灵活调整单维参数，例如：

- `COMMUNITY_CONCURRENCY=500`：调高社区压测并发到 500
- `REPLAY_CONCURRENCIES=100,500,1000`：分别测 100 / 500 / 1,000 并发补拉
- `SUITES=reliability,replay`：只重跑特定模块
- `ROUNDS=3`：预热后独立运行轮数（默认 3）

结果保存在 `test-results/resume-metrics-<时间戳>/`，包含：
- `feed-sql-count.log`（`TestFeedSQLCount_*` 常数 SQL 验证日志）
- `suite-report.json`（完整原始分轮数据）
- `suite-report.md`（自动带出服务器配置、数据规模、并发数、运行时间四要素）

---

## 分步子命令

```bash
# 1. 分批造数（写入 manifest 与 Redis sid 会话）
go run ./cmd/resume-bench seed --confirm-test-data --manifest test-results/bench-manifest.json

# 2. 消息可靠性：10,000 条点赞重放去重 + 30s 消费者暂停/恢复 T3-T2 与 WS 端到端
go run ./cmd/resume-bench reliability --manifest test-results/bench-manifest.json --likes 10000 --outage 30s

# 3. Replay 并发：按 Redis 命中 vs MySQL 回源拆组，100/500/1000 并发 P50/P95/P99 与 429/503
go run ./cmd/resume-bench replay --manifest test-results/bench-manifest.json --case both --concurrencies 100,500,1000 --requests 1000 --warmup 50

# 4. Feed 流：静态/动态重复率与漏项率 + 100 并发首页 vs 后续页 P95（含关注流）
go run ./cmd/resume-bench feed --manifest test-results/bench-manifest.json --kind all --dynamic --load-requests 500 --concurrency 100

# 5. 视频审核：1,000 轮旧版本拦截 + 1,000 轮并发审核（含 Outbox/Audit 核对）+ 媒体/审核/发布三阶段耗时
go run ./cmd/resume-bench review --manifest test-results/bench-manifest.json --stale-rounds 1000 --concurrent-rounds 1000 --review-concurrency 20 --upload-sizes-mb 50,200

# 6. 社区互动：100 并发创评/点赞幂等 + 随机点取赞混沌一致率 + 100~500 并发读写分接口 P95 + 全库表核对
go run ./cmd/resume-bench community --manifest test-results/bench-manifest.json --http --concurrency 100 --rw-requests 500

# 7. 多轮统一入口（预热 + 3 轮 + 自动保存四项测试条件）
go run ./cmd/resume-bench suite --manifest test-results/bench-manifest.json --suites reliability,replay,feed,review,community --rounds 3

# 8. 并发极限探测（默认探测到 2000 并发，自动拆分有状态接口“冷预热 vs 热稳态”，满足 P99 <= 1s 且错误率 <= 1%）
# 注意：高并发（1000~2000）前先执行 ulimit -n 65535；如测 `replay_redis` 裸极限，启动后端时可附加环境变量：
#   REPLAY_MAX_INFLIGHT=512 REPLAY_MAX_INFLIGHT_PER_ROOM=512 REPLAY_RPS=5000 REPLAY_BURST=1000 REPLAY_MAX_MYSQL_INFLIGHT=64
ulimit -n 65535
go run ./cmd/resume-bench sweep \
  --base-url http://127.0.0.1:9000 \
  --manifest test-results/bench-manifest.json \
  --output-dir test-results/sweep \
  --steps 50,100,150,200,300,400,500,700,1000,1200,1500,2000 \
  --stateful-warmup 1000 \
  --target-p99 1000ms \
  --max-error-rate 0.01 \
  --bandwidth loopback

# 9. 压测端与服务端分离（编译独立二进制拷贝到同机房另一台压测机执行，免本机 DB/Redis 直连与抢核）
bash scripts/build-resume-bench.sh
# 在独立压测机上执行：
# ./resume-bench sweep --http-only --base-url http://<SERVER_LAN_IP>:9000 --manifest bench-manifest.json --output-dir sweep-remote --bandwidth lan
```

---

## 精确清理

检查完结果后，按 `seed` 输出的 namespace 精确清理所有造数记录及测试期 Redis 会话：

```bash
go run ./cmd/resume-bench cleanup \
  --manifest test-results/bench-manifest.json \
  --namespace <manifest-namespace> \
  --confirm-cleanup
```
