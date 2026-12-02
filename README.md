# Live Stream — 直播互动与视频社区平台

面向直播互动与视频内容分享场景，基于 **Go、Gin、WebSocket、Kafka、Redis、MySQL** 与 **React** 构建的全栈社区平台。系统涵盖实时弹幕与连续点赞、多路 Feed 流分发、视频投稿审核、真实推流直播（SRS + RTMP/HLS）以及两级评论社区互动。

> 当前媒体链路采用单节点 SRS + HLS 完成真实推流与播放联调，暂未接入多码率转码、自适应清晰度与 CDN 分发；小带宽环境下公网媒体观看与列表下行能力受出口带宽物理上限约束。

---

## 整体架构

```mermaid
flowchart TB
    subgraph Client["接入与客户端层"]
        Web["React 19 Web 前端<br/>(HLS.js / WebSocket / REST)"]
        OBS["主播端 OBS<br/>(RTMP 推流)"]
    end

    subgraph Gateway["网关与媒体层"]
        Nginx["Nginx 反向代理<br/>(/api, /ws, /live-media)"]
        SRS["SRS 媒体服务<br/>(RTMP 1935 -> HLS + HTTP 回调)"]
    end

    subgraph App["Go 核心服务 (:9000 & 诊断 :6060)"]
        direction TB
        API["Gin HTTP Handler & Service<br/>(投稿审核 / Feed / 社区互动 / 补拉)"]
        Cache["本地防抖与加速层<br/>(TTL Singleflight 页缓存 / 64 分片限流)"]
        WS["WebSocket 实时引擎 (internal/ws)<br/>(roomStream 共享环缓冲 / 动态合批 / wireGroup / 分片 Reactor)"]
        Async["异步任务与投影层<br/>(Outbox Worker / HotRank / 批写消费者)"]
    end

    subgraph Infra["消息与存储基础设施"]
        Kafka["Kafka<br/>(danmaku / content-events / comment-create / comment-like / favorite)"]
        Redis["Redis<br/>(Pub/Sub / ZSet 弹幕窗口 / Feed 候选快照 / 点赞收藏去重与防重)"]
        MySQL["MySQL 8<br/>(业务主库 / outbox_events / feed_events / 审核日志 / 消费位点)"]
    end

    Web --> Nginx
    OBS -->|RTMP| SRS
    SRS -->|HTTP Callback| API
    SRS -->|HLS 分片| Nginx

    Nginx -->|/api| API
    Nginx -->|/ws| WS

    API --> Cache
    Cache --> Redis
    Cache --> MySQL

    WS -->|上行消息| Kafka
    Kafka -->|realtime 消费组| Redis
    Redis -->|Pub/Sub 广播| WS
    Kafka -->|persistence 消费组| MySQL

    API -->|同事务写业务+outbox_events| MySQL
    API -->|点赞/收藏/Root评论| Kafka
    Async <--> Kafka
    Async <--> Redis
    Async <--> MySQL
```

---

## 核心系统设计

### 1. 弹幕系统（实时广播 + 视频时间轴弹幕）

- **直播共享环形缓冲与只读游标（`internal/ws/room_stream.go`）**：每个房间维护固定容量的环形批次缓存 `roomStream`，刷新时发布不可变快照 `streamView` 与预编码帧 `wireGroup`；数千连接各自只持有读取游标，无锁消费同一份批次对象，避免在广播扇出路径上按连接重复序列化。
- **动态合批与零拷贝发送（`internal/ws/room_batcher.go`）**：根据房间到达间隔（EWMA）自适应调整合批时间窗口，合批构造 WebSocket 预编码帧后直写连接。
- **分片事件循环与慢连接隔离（`internal/ws/reactor.go`）**：按连接 ID 将大量长连接分散到分片 `shardReactor` 调度；针对慢连接配置队列字节与滞留时间上限，超时连接直接隔离摘除，防止个别卡顿客户端拖垮整个房间的事件循环；热点过载场景下支持采样降级。
- **视频弹幕分段加载**：点播场景按播放时间窗口分段拉取弹幕并支持屏蔽过滤与进度重同步，和直播实时链路隔离。

### 2. 消息可靠性（实时/落库解耦 + 断线补拉）

- **双消费组解耦（`internal/kafka`）**：实时弹幕 Topic 同时由持久化消费组与独立实时消费组（`-realtime`）消费。实时消费组旁路 MySQL 写入，只负责房间点赞聚合和 Redis 状态推进，避免数据库波动或批写延迟拖慢线上弹幕广播。
- **同事务计数与位点推进（`internal/kafka/realtime_consumer.go`）**：高频直播点赞在实时消费者内按房间聚合成增量，先在同一数据库事务中原子更新房间点赞计数与 Kafka 分区检查点，再推进 Redis 计数与 Pub/Sub 广播，最后提交消费偏移量，兼顾幂等去重与断点可恢复。
- **三级断线补拉（`internal/service/danma.go`、`internal/dao/recent_danma.go`）**：断线重连按连续房间序号 `room_seq` 补拉漏收弹幕：
  1. 命中本地短 TTL Singleflight 页缓存（`replayPageCache`，键含房间变更 epoch，广播/审核实时失效），将热门房间的并发重复补拉合并为一次回源并复用预序列化 JSON；
  2. 优先读取 Redis `ZSet` 最近弹幕窗口（覆盖审核屏蔽替换）；
  3. 窗口外数据通过带并发信号量上限的 MySQL 槽位回查兜底，防止历史区间慢查询打爆连接池。

### 3. Feed 流（快照防抖动 + Outbox 关注动态）

- **热门流有界候选快照与二次过滤（`internal/service/video_discovery.go`、`internal/service/live_feed.go`）**：热榜与推荐排名会实时变化，传统偏移分页容易出现翻页重复或漏项。系统为热门视频、推荐视频和热门直播分别生成带 UUID 标识的有界候选快照（如 500 条），客户端按 Base64 编码游标往后翻页，并在查询展示明细时过滤掉已关播或已下架内容。
- **首页本地短缓存（`internal/service/page_cache.go`）**：热门/推荐/最新视频、直播首页与关注流首页均接入短 TTL Singleflight 缓存（如 1.5s），吸收热点首页刷新流量，减少 Redis 往返与重复 JSON 编码。
- **关注流事务 Outbox 投递（`internal/outbox/worker.go`、`internal/service/following_feed.go`）**：发布视频、图文或确认开播时，业务写入与 `outbox_events` 在同一 MySQL 事务中提交；Outbox Worker 轮询投递至 Kafka `content-events`，下游消费者按事件唯一键幂等投影至 `feed_events`，查询按 `(created_at, id)` 游标翻页。

### 4. 视频投稿与内容审核（状态拆分 + 版本号防旧单）

- **上传校验与并发受控（`internal/handler/video_upload.go`、`internal/service/video_upload.go`）**：上传接口结合来源校验与信号量并发槽位（`VIDEO_UPLOAD_CONCURRENCY`）限制同时上传占用的磁盘与进程资源，并通过 `ffprobe` 校验封装格式、编码（H.264/yuv420p/AAC）、分辨率与时长上限。
- **三态正交管理**：将视频拆分为处理状态（`process_status`）、审核状态（`audit_status`）与发布状态（`publish_status`），作者编辑草稿、转码校验、管理员审单与上架发布互不踩踏。
- **乐观版本号 + 行锁拦截旧审单（`internal/service/video_review.go`、`internal/repo/video_review.go`）**：创作者每次修改稿件都会递增 `content_version`；管理员提交审核时在事务内对视频记录加 `SELECT ... FOR UPDATE` 行锁，校验 `content_version` 及三态前置条件是否仍匹配，拦截基于过期内容或重复提交的旧审单，并在同一事务中写入审核结果与操作记录（`audit_logs`）。

### 5. 社区互动（防重批写 + 本地分片缓存）

- **两级评论与分离分页（`internal/service/comment.go`）**：视频与图文共用一套两级评论模型，创建回复时校验跨帖与合法父节点；将根评论列表与子回复列表分离游标分页，减少单页联表与嵌套载荷开销。
- **根评论发号、防重与批写（`internal/service/comment_batcher.go`、`internal/kafka/comment_create.go`）**：根评论采用 Snowflake 全局发号，通过 Redis 与本地请求缓存对 `request_id` 做幂等防重，写入 Kafka `comment-create-events` 批量落库（并支持分片合批同步写兜底）。
- **点赞收藏异步落库（`internal/kafka/comment_like.go`、`internal/kafka/favorite.go`）**：评论点赞与视频收藏经 Redis 去重及短时元数据缓存校验后写入 Kafka 批量落库，缓解热门内容单行锁争抢。
- **本地分片限流缓存（`internal/dao/community_limit.go`）**：在高频互动写路径上采用 64 分片本地窗口限流器配合热点状态缓存，避免每次请求都穿透到 Redis 或 MySQL 校验元数据。

---

## 压测结果

以下数据均基于仓库内自研压测工具（`cmd/benchmark`、`cmd/bench-suite`）实测，原始报告留存在 [`test-results/`](test-results/)。

- **服务器配置**：`linux/amd64`，2 核 CPU（Intel Xeon Gold 6148 @ 2.40GHz），3723 MB 内存，5Mbps 公网带宽。
- **网络口径说明**：单机服务能力与 HTTP 阶梯并发极限均在 `loopback` 下测得；由于 5M 公网出口上限约 **625 KB/s**，返回数 KB 列表 JSON 的 HTTP 接口在公网会直接卡在带宽上限而非服务端算力，因此公网压测重点验证最受弱网/小水管影响的长连接 **直播弹幕推送链路**。

### 1. 直播弹幕压测

| 场景 | 并发连接 | 投递速率 | 发送与到达 | 延迟分布 | 断线 / 错包 | 数据来源 |
| --- | ---: | ---: | --- | --- | ---: | --- |
| **2核4G 单机回环**（20 活跃发送端） | 3,000 | ~30,000 条/秒 | 354.9 万条全部实时到达（3m11s） | P50 250ms / P95 750ms / P99 1s | 0 断线 / 0 错误 | [`3000-active20-r1-result.json`](test-results/loopback-20261201-210525/3000-active20-r1-result.json) |
| **2核4G 公网压测**（5M 带宽） | 200 | 2,000 条/秒 | 11.66 万条全部实时到达 | P95 100ms / P99 250ms | 0 断线 / 0 错误 | 公网实测记录 |

### 2. 核心 HTTP 接口并发上限与成功吞吐（`sweep-v7`）

测试条件：`P99 <= 1000 ms` 且 `error_rate <= 1.00%`，单档请求数 `max(500, 并发数 × 3)` 阶梯探测（[`sweep-report.md`](test-results/sweep-v7/sweep-report.md)，所有通过档位均 **0 报错**，所列 RPS 均为 2xx 成功 RPS）：

| 模块 | 接口（Target） | 最高达标并发 | 达标并发成功 RPS | 达标并发 P99 | 吞吐峰值成功 RPS（对应并发） | 终止原因 |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| **社区互动** | `reply_list`（回复列表） | **4,000** | 6,391.1 | 884.7 ms | 7,873.6 @ 1,200 并发 (P99 197.4ms) | 全档位通过 |
| **Feed 流** | `video_hot`（热门视频） | **3,500** | 4,738.3 | 932.0 ms | 5,940.6 @ 1,000 并发 (P99 312.0ms) | 下一档 P99 超 1s |
| **Feed 流** | `live_hot_next`（直播翻页） | **3,500** | 4,651.3 | 787.6 ms | 5,434.1 @ 3,000 并发 (P99 606.2ms) | 下一档 P99 超 1s |
| **Feed 流** | `video_recommended`（视频推荐） | **3,000** | 4,959.9 | 973.6 ms | 5,450.3 @ 1,000 并发 (P99 326.8ms) | 下一档 P99 超 1s |
| **消息可靠性** | `replay_redis`（断线补拉） | **2,000** | 3,820.4 | 931.5 ms | 4,503.7 @ 1,500 并发 (P99 487.5ms) | 下一档 P99 超 1s |
| **Feed 流** | `live_hot_first`（直播首页） | **1,500** | 3,086.2 | 823.4 ms | 3,086.2 @ 1,500 并发 (P99 823.4ms) | 下一档 P99 超 1s |
| **社区互动** | `root_comment_list`（根评论列表） | **1,200** | 2,656.3 | 656.0 ms | 4,658.4 @ 50 并发 | 下一档 P99 超 1s |
| **社区互动** | `comment_like_unlike`（评论点赞） | **1,200** | 2,580.8 | 504.2 ms | 3,596.9 @ 200 并发 (P99 92.2ms) | 下一档 P99 超 1s |
| **Feed 流** | `video_latest`（最新视频） | **1,000** | 2,898.2 | 577.0 ms | 7,392.7 @ 50 并发 | 下一档 P99 超 1s |
| **Feed 流** | `following`（关注流） | **700** | 3,606.3 | 299.6 ms | 3,762.5 @ 500 并发 | 下一档 P99 超 1s |
| **社区互动** | `favorite_unfavorite`（视频收藏） | **700** | 2,940.0 | 350.5 ms | 2,940.0 @ 700 并发 (P99 350.5ms) | 下一档 P99 超 1s |
| **社区互动** | `create_comment`（发表评论） | **700** | 857.9 | 989.5 ms | 972.6 @ 50 并发 | 下一档 P99 超 1s |

> 说明：在中等并发（1,000~1,500 并发）时 2 核 CPU 达到最大有效吞吐；继续拉高并发至 3,000~4,000 后连接与协程排队增多，P99 沿利特尔定律平稳爬升，但错误率仍保持为 0。

### 3. 可靠性、一致性与审核事务验证（`suite-v7`）

数据规模：`users=1001, rooms=500, videos=500, follows=1000, root_comments=8000, replies=2000, comment_likes=20000, danmas=2000`，连续运行 3 轮（[`suite-report.md`](test-results/suite-v7/suite-report.md) / [`suite-report.json`](test-results/suite-v7/suite-report.json)）：

| 验证项 | 测试方式与规模 | 实测结果（3 轮汇总） |
| --- | --- | --- |
| **消费者停机恢复** | 暂停消费组 30 秒，积压两千余条消息（Round 1 积压 2,561 条）后恢复 | WS 在线客户端推送恢复：**0.46s ~ 0.73s**；Kafka 消费位点追平：**0.62s ~ 1.13s** |
| **Kafka 重放去重** | 每轮发送 10,000 条点赞重放 + 500 条弹幕，校验持久化计数与重复行 | 点赞与弹幕计数全部准确，重复落库均为 **0** |
| **Feed 翻页一致性** | 直播、热门视频、最新视频与关注流在静态与动态更新下全量翻页 | 3 轮全场景均 **0 重复、0 漏项**，排序与快照一致 |
| **旧版本审单拦截** | 每轮发起 1,000 次携带过期 `content_version` 的审核请求 | 每轮 1,000 次全部拦截，原稿件状态未受污染 |
| **高并发审核抢单** | 每轮 1,000 轮 × 20 并发（单轮 2 万次并发审核事务） | 3 轮并发审核 **100% 一致**；审核事务延迟：P95 **85.2 ~ 88.9ms**、P99 **117.0 ~ 121.9ms**；发布接口 P99 **17.8 ~ 32.9ms** |

---

## 技术栈

| 模块 | 技术选型 |
| --- | --- |
| 后端 | Go 1.26、Gin、GORM、Gorilla WebSocket |
| 前端 | React 19、TypeScript、Vinext、Tailwind CSS、shadcn/ui |
| 数据与缓存 | MySQL 8、Redis 7、本地 TTL Singleflight 页缓存、64 分片本地限流 |
| 消息队列 | Kafka、ZooKeeper（`segmentio/kafka-go`） |
| 直播媒体 | SRS、RTMP、HLS、HLS.js、FFmpeg / `ffprobe` |
| 部署与代理 | Docker Compose、Nginx |

---

## 本地启动

### 1. 环境要求

- Go 1.26+
- Docker 与 Docker Compose
- Node.js 22.13+ 与 pnpm
- FFmpeg（视频上传 `ffprobe` 校验需要）

### 2. 启动基础设施与后端

```bash
# 启动 MySQL、Redis、Kafka、ZooKeeper
docker compose up -d
docker compose ps

# 方式一：本地运行后端
go mod download
go run .

# 方式二：Linux 一键构建并以脚本启动（监听 :9000）
bash scripts/start-backend.sh --start-dependencies
```

### 3. 启动前端

```bash
cd frontend
pnpm install --frozen-lockfile
pnpm dev --hostname 0.0.0.0 --port 3000
```

访问 `http://localhost:3000`。前端通过同源 `/api` 和 `/ws` 代理后端 `:9000`。如需前后端分离部署，可在 `frontend/.env.local` 配置 `LIVE_STREAM_BACKEND_URL` 与 `LIVE_STREAM_WEBSOCKET_ORIGIN`，并在 `config/config.yaml` 的 `server.allowed_origins` 中放行。

### 4. 启用真实直播推流（可选）

普通视频、图文和社区功能不依赖 SRS。需要用 OBS 推流测试时，设置签名密钥并启动 SRS（详细配置见 [deploy/live-media/README.md](deploy/live-media/README.md)）：

```bash
export LIVE_MEDIA_SECRET="$(openssl rand -hex 32)"
export LIVE_PUSH_BASE=rtmp://你的域名或IP:1935/live
export LIVE_PLAY_BASE=/live-media
export LIVE_SRS_API=http://127.0.0.1:1985

docker compose -f deploy/live-media/compose.yaml up -d
```

---

## 测试、压测与诊断

### 基础测试

```bash
# 后端单元测试与静态检查
go test ./...
go vet ./...

# 前端检查与构建
cd frontend && pnpm lint && pnpm build
```

### 一键压测与基准核对工具

- **全链路基准压测套件（`cmd/bench-suite`）**：支持一键造数（`seed`）、消息可靠性与 30s 断流恢复（`reliability`）、阶梯并发上限探测（`sweep`）、多轮综合核对（`suite`）及测试数据精确清理（`cleanup`）。使用指南见 [deploy/benchmark-suite-guide.md](deploy/benchmark-suite-guide.md)。
- **WebSocket 弹幕压测（`cmd/benchmark` & `scripts/start-loopback-load-test.sh`）**：支持单机多发送端回环压测与分档资源记录，说明见 [deploy/danmaku-load-test.md](deploy/danmaku-load-test.md)。
- **诊断接口（仅监听 `127.0.0.1:6060`）**：`/debug/pprof/`、`/debug/ws/metrics`、`/debug/kafka/realtime`、`/debug/mysql/metrics`、`/debug/ws/handshake`。

---

## 目录结构

```text
.
├── main.go                    后端入口与生命周期管理
├── config/                    服务配置文件（config.yaml）
├── internal/
│   ├── app/                   服务装配与后台 Worker 启停
│   ├── handler/               HTTP 与 WebSocket 接口层
│   ├── service/               核心业务逻辑、本地页缓存、评论合批与快照分页
│   ├── repo/                  MySQL 事务与数据访问层
│   ├── dao/                   Redis 窗口缓存、分片限流、DB 指标与迁移
│   ├── model/                 实体与 DTO 模型
│   ├── ws/                    Hub、roomStream 环形缓冲、动态合批与分片 Reactor
│   ├── kafka/                 实时/持久化/评论/点赞/收藏消费者与生产者
│   ├── outbox/                Outbox 轮询投递、内容投影与通知任务
│   ├── hotrank/               直播房间热度计算引擎
│   └── diagnostics/           连接握手与实时发送链路诊断
├── cmd/
│   ├── benchmark/             WebSocket 弹幕压测客户端
│   ├── bench-suite/           全链路压测与并发上限探测套件
│   ├── backfill-feed/         关注流数据回填工具
│   └── e2e/                   端到端校验入口
├── frontend/                  React 19 + TypeScript 前端应用
├── deploy/                    SRS、Nginx 配置与压测运维文档
├── scripts/                   功能验收、造数与自动化压测脚本
└── test-results/              历史与最新压测报告留档
```
