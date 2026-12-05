# Live Stream — 直播互动与视频社区平台

面向直播互动与视频内容分享场景，基于 **Go、Gin、WebSocket、Kafka、Redis、MySQL、Anthropic Go SDK** 与 **React 19** 构建的全栈视频与直播社区平台。系统涵盖实时弹幕与连续点赞、多路 Feed 流分发、视频投稿与自定义/抽帧封面、**多模态 AI 内容审核与人机协同治理**、真实推流直播（SRS + RTMP/HLS）、图文动态及两级评论社区互动。

> 当前媒体链路采用单节点 SRS + HLS 完成真实推流与播放联调，暂未接入多码率转码、自适应清晰度与 CDN 分发；小带宽环境下公网媒体观看与列表下行能力受出口带宽物理上限约束。

---

## 整体架构

```mermaid
flowchart TB
    subgraph Client["接入与客户端层"]
        Web["React 19 Web 前端<br/>(Vinext / HLS.js / WebSocket / REST)"]
        OBS["主播端 OBS<br/>(RTMP 推流)"]
    end

    subgraph Gateway["网关与媒体层"]
        Nginx["Nginx 反向代理<br/>(/api, /ws, /live-media)"]
        SRS["SRS 媒体服务<br/>(RTMP 1935 -> HLS + HTTP 回调)"]
    end

    subgraph App["Go 核心服务 (:9000 与诊断 :6060)"]
        direction TB
        API["Gin HTTP Handler & Service<br/>(投稿封面 / Feed / 社区互动 / 管理审核)"]
        Cache["本地防抖与加速层<br/>(TTL Singleflight 页缓存 / 64 分片限流)"]
        WS["WebSocket 实时引擎 (internal/ws)<br/>(roomStream 共享环缓冲 / 动态合批 / 分片 Reactor)"]
        Async["异步任务与投影层<br/>(Outbox Worker / HotRank / 批写消费者)"]
        AI["AI 多模态审核池 (internal/aireview)<br/>(规则预筛 / FFmpeg 抽帧 / 分级裁决 / 巡查回扫)"]
    end

    subgraph Infra["消息、存储与模型基础设施"]
        LLM["Multimodal LLM<br/>(Anthropic Go SDK)"]
        Kafka["Kafka<br/>(danmu / content / comment / like / favorite)"]
        Redis["Redis<br/>(Pub/Sub / ZSet 弹幕窗口 / Feed 快照 / 去重防重)"]
        MySQL["MySQL 8<br/>(业务主库 / outbox / feed / audit_logs / ai_review_jobs)"]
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

    API -->|同事务写业务 + outbox / ai_review_jobs| MySQL
    API -->|点赞 / 收藏 / Root 评论| Kafka
    Async <--> Kafka
    Async <--> Redis
    Async <--> MySQL
    AI <--> MySQL
    AI -->|文本与抽帧图片| LLM
```

---

## 核心功能与页面概览

| 领域 | 核心能力与前端路由 |
| --- | --- |
| **视频广场与播放** | 推荐/热门/最新多路 Discovery、分区筛选（`/category/:id`）、热门榜（`/popular`）、全文搜索（`/search`）；B 站风格播放页（`/video/:id`）支持分段弹幕加载与**可点击跳转时间点的历史弹幕列表** |
| **真实推流与直播** | 直播广场（`/live`）、滑动直播流（`/feed`）、直播间播放与实时弹幕历史（`/rooms/:id`）、OBS 推流鉴权与房间控制（`/studio`） |
| **自定义封面与抽帧** | **视频 & 直播间**均支持上传自定义封面（JPEG/PNG ≤ 2 MiB，服务端重编码标准化）或一键切回 **FFmpeg 自动抽帧**（视频上传后自动抽帧；直播开播在线时从活跃 HLS 流抓帧并按房间缓存 60s） |
| **AI + 人工内容治理** | 投稿/发布自动初审、用户举报触发 AI 复审、规则版本驱动的历史巡查回扫、人工审核台（`/admin/videos`、`/admin/comments`、`/admin/reports`） |
| **创作者与社区互动** | 投稿中心（`/upload`）、稿件管理（`/studio`）、图文动态发布与浏览（`/posts`、`/posts/new`、`/posts/:id`）、关注动态与关注直播（`/dynamic`）、个人主页与粉丝/关注列表（`/space/:id`）、收藏夹（`/me/favorites`）、观看历史（`/me/history`）与站内通知（`/messages`） |

---

## 核心系统设计

### 1. 多模态 AI 内容审核与人机协同闭环（`internal/aireview`、`internal/service/ai_review*.go`）

平台内置独立后台 Worker Pool（`ai_review_jobs` 任务表驱动）与 Sweeper 巡查调度器，构建「**本地规则拦截 → 多模态大模型分级裁决 → 置信度兜底转人工 → 举报复审与历史回扫**」的审核闭环：

1. **多内容域全覆盖**
   - **视频投稿**：利用 `ffmpeg` 在全片均匀抽取最多 `max_frames`（默认 `6`）张宽 640px JPEG 关键帧，联合标题、简介、分区、时长、作者已发布稿件数及触发来源提交多模态判定。
   - **图文动态**：读取动态正文及最多前 4 张配图进行图文联合审校。
   - **评论内容**：对视频与图文动态下的评论正文执行创建初审与举报复审。
2. **双层拦截与模型容灾**
   - **本地规则零耗时预筛（`CheckTextRules`）**：在调用外部模型前先匹配高危违禁词与环境变量 `AI_REVIEW_BLOCK_KEYWORDS`，命中直接拦截（`reviewer_type = "rule"`），无需消耗大模型配额。
   - **Anthropic Go SDK 多模态审核（`AnthropicReviewer`）**：支持自定义 `BaseURL`、请求超时控制、指数退避+抖动重试，并在连续过载（Overloaded）时自动切换备用模型 `fallback_model`，强制约束结构化 JSON 输出（`decision`、`risk_level`、`confidence`、`risk_tags`、`reason`）。
3. **置信度阈值与安全兜底**
   - **自动过审**：仅当模型输出 `approved`、`risk_level="low"`、置信度 `>= pass_confidence`（默认 `0.90`），且未命中敏感分区（`sensitive_categories`）及新人作者首审阈值（`new_author_review_count`）时自动通过。
   - **自动拒审 / 下架**：当 `rejected` 且置信度 `>= reject_confidence`（默认 `0.85`）时自动驳回草稿，或对已发布违规视频/动态/评论执行自动下架与隐藏。
   - **转交人工专审**：任何置信度不足、`uncertain`、敏感分区、新人稿件、未配置模型密钥或连续失败项，均自动降级转交人工审核队列（`needs_human`），同时留存 `AIReviewFeedbackSample` 样本以供后台抽检与规则迭代。
4. **事务并发安全与全周期巡查**
   - **状态三态正交 + 版本号防旧审单**：视频拆分为 `process_status`、`audit_status`、`publish_status`；作者修改内容会递增 `content_version`，无论 AI 还是管理员审单都在 `SELECT ... FOR UPDATE` 行锁事务内校验 `content_version` 与前置状态，彻底拦截过期审单覆盖最新内容。
   - **主动巡查与举报协同**：用户举报已发布视频、动态或评论时自动入队 AI 复审并向举报单批注 `[AI复审低风险]` / `[AI复审标红]`；Sweeper 定期打捞超时未审项，并支持开启 `rescan_published_enabled` 或通过管理后台（`POST /api/v1/admin/videos/rescan`）按新 `rule_version` 重扫存量内容。

### 2. 直播弹幕引擎与视频时间轴弹幕（`internal/ws`）

- **直播共享环形缓冲与只读游标（`internal/ws/room_stream.go`）**：每个房间维护固定容量的环形批次缓存 `roomStream`，刷新时发布不可变快照 `streamView` 与预编码 RFC6455 帧 `wireGroup`；数千连接各自只持有读取游标，无锁消费同一份批次对象，避免广播扇出路径上按连接重复序列化。
- **动态合批与分片 Reactor（`internal/ws/room_batcher.go`、`internal/ws/reactor.go`）**：按房间到达间隔（EWMA）自适应调整合批窗口，由分片 `shardReactor` 统一调度多连接写事件；慢连接配置队列字节与滞留时间上限，超时直接隔离摘除，热点过载场景下支持采样降级。
- **点播视频弹幕时间轴**：视频播放页按播放时间窗口分段拉取弹幕并支持平滑渲染同步，右侧提供带时间戳的历史弹幕列表，支持点击列表条目直接跳转至对应视频播放时间点。

### 3. 消息可靠性（实时/落库解耦 + 三级断线补拉）

- **双消费组解耦（`internal/kafka`）**：实时弹幕 Topic 同时由持久化消费组与独立实时消费组（`-realtime`）消费。实时消费组旁路 MySQL 写入，专职房间点赞聚合与 Redis 状态推进，避免数据库抖动拖慢线上弹幕广播。
- **同事务计数与位点推进（`internal/kafka/realtime_consumer.go`）**：高频直播点赞在实时消费者内按房间聚合成增量，先在同一数据库事务中原子更新房间点赞计数与 Kafka 分区检查点，再推进 Redis 计数与 Pub/Sub 广播，最后提交消费偏移量。
- **三级断线补拉（`internal/service/danma.go`、`internal/dao/recent_danma.go`）**：按连续房间序号 `room_seq` 补拉漏收弹幕：
  1. 命中本地短 TTL Singleflight 页缓存（`replayPageCache`，键含房间变更 epoch，广播/审核实时失效）；
  2. 优先读取 Redis `ZSet` 最近弹幕窗口；
  3. 窗口外数据通过带并发信号量上限的 MySQL 槽位回查兜底。

### 4. Feed 流（快照防抖动 + Outbox 关注动态）

- **有界候选快照分页（`internal/service/video_discovery.go`、`internal/service/live_feed.go`）**：热门与推荐流生成带 UUID 标识的有界候选快照（如 500 条），客户端凭 Base64 游标向后翻页并在明细装配时二次过滤已下架或已关播内容，消除热榜实时变化导致的翻页重复与漏项；首页入口接入短 TTL Singleflight 缓存（`internal/service/page_cache.go`）。
- **关注流事务 Outbox 投递（`internal/outbox/worker.go`、`internal/service/following_feed.go`）**：发布视频、图文或确认开播时，业务写入与 `outbox_events` 在同一 MySQL 事务提交；Outbox Worker 轮询投递至 Kafka `content-events`，下游消费者幂等投影至 `feed_events`。

### 5. 社区互动（防重批写 + 本地分片限流）

- **两级评论与分离分页（`internal/service/comment.go`）**：视频与图文动态共用一套两级评论模型，根评论与子回复分离游标分页。
- **发号、防重与异步批写（`internal/service/comment_batcher.go`、`internal/kafka`）**：根评论通过 Redis 与本地请求缓存对 `request_id` 做幂等防重并经 Kafka 批量落库；评论点赞与视频收藏经 Redis 去重校验后写入 Kafka 批量落库；高频写路径配合 64 分片本地限流器（`internal/dao/community_limit.go`）保护下游存储。

---

## 压测结果

以下数据均基于仓库内自研压测工具（`cmd/benchmark`、`cmd/bench-suite`）实测，原始报告留存在 [`test-results/`](test-results/)。

- **服务器配置**：`linux/amd64`，2 核 CPU（Intel Xeon Gold 6148 @ 2.40GHz），3723 MB 内存，5Mbps 公网带宽。
- **网络口径说明**：单机服务能力与 HTTP 阶梯并发极限均在 `loopback` 下测得；由于 5M 公网出口上限约 **625 KB/s**，公网压测重点验证最受弱网/小水管影响的长连接 **直播弹幕推送链路**。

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
| **后端** | Go 1.26.5、Gin、GORM、Gorilla WebSocket、Argon2id |
| **AI 审核** | Anthropic Go SDK（`github.com/anthropics/anthropic-sdk-go`）、FFmpeg 多帧采样、本地违禁词规则引擎 |
| **前端** | React 19、TypeScript、Vinext（Vite 8）、Tailwind CSS 4、shadcn/ui、`oxlint` |
| **数据与缓存** | MySQL 8、Redis 7、本地 TTL Singleflight 页缓存、64 分片本地限流 |
| **消息队列** | Kafka、ZooKeeper（`segmentio/kafka-go`） |
| **直播与视频媒体** | SRS、RTMP、HLS、HLS.js、FFmpeg / `ffprobe` |
| **部署与代理** | Docker Compose、Nginx |

---

## 本地启动

### 1. 环境要求

- Go 1.26.5+
- Docker 与 Docker Compose
- Node.js 22.13+ 与 pnpm
- **FFmpeg / `ffprobe`**（视频上传元信息校验、视频/直播自动抽帧封面与 AI 多帧审核必须）

### 2. 启动基础设施与后端

```bash
# 1. 启动 MySQL、Redis、Kafka、ZooKeeper
docker compose up -d
docker compose ps

# 2. （可选）配置 AI 多模态审核密钥与参数
# 若不配置 API Key，本地规则命中的内容仍自动拒绝，其余待审项自动转交人工队列
export AI_REVIEW_ENABLED=true
export AI_REVIEW_API_KEY="your-api-key"       # 亦兼容 API_KEY / ANTHROPIC_API_KEY
export AI_REVIEW_BASE_URL=""                  # 兼容自定义兼容网关（亦支持 BASE_URL / ANTHROPIC_BASE_URL）
export AI_REVIEW_MODEL="claude-sonnet-4-5"
export AI_REVIEW_FALLBACK_MODEL=""            # 可选：主模型过载时自动切换的备用模型

# 3. 启动后端（默认监听 :9000，诊断端口 :6060）
go mod download
go run .

# Linux 环境亦可使用一键构建启动脚本：
# bash scripts/start-backend.sh --start-dependencies
```

更多 `ai_review` 阈值配置（`workers`、`max_frames`、`pass_confidence`、`reject_confidence`、`rescan_published_enabled`、`sensitive_categories`、`new_author_review_count` 等）可在 [`config/config.yaml`](config/config.yaml) 或通过 `AI_REVIEW_*` 环境变量覆盖。

### 3. 启动前端

```bash
cd frontend
pnpm install --frozen-lockfile
pnpm dev
```

访问 `http://localhost:3000`。前端默认通过同源 `/api` 与 `/ws` 代理后端 `:9000`。如需前后端分离部署，可在 `frontend/.env.local` 中配置后端地址，并在 `config/config.yaml` 的 `server.allowed_origins` 中放行。

### 4. 启用真实直播推流（可选）

普通视频、图文和社区功能不依赖 SRS。需要用 OBS 推流及启用活跃直播流自动抽帧封面时，设置签名密钥并启动 SRS（详细配置见 [`deploy/live-media/README.md`](deploy/live-media/README.md)）：

```bash
export LIVE_MEDIA_SECRET="$(openssl rand -hex 32)"
export LIVE_PUSH_BASE=rtmp://你的域名或IP:1935/live
export LIVE_PLAY_BASE=/live-media
export LIVE_SRS_API=http://127.0.0.1:1985

docker compose -f deploy/live-media/compose.yaml up -d
```

---

## 测试、压测与诊断

### 基础检查与构建

```bash
# 后端单元测试与构建
go test ./...
go build ./...

# 前端代码检查与构建
cd frontend && pnpm lint && pnpm build
```

### 一键压测与基准核对工具

- **全链路基准压测套件（`cmd/bench-suite`）**：支持一键造数（`seed`）、消息可靠性与 30s 断流恢复（`reliability`）、阶梯并发上限探测（`sweep`）、多轮综合核对（`suite`）及测试数据精确清理（`cleanup`）。使用指南见 [`deploy/benchmark-suite-guide.md`](deploy/benchmark-suite-guide.md)。
- **WebSocket 弹幕压测（`cmd/benchmark` & `scripts/start-loopback-load-test.sh`）**：支持单机多发送端回环压测与分档资源记录，说明见 [`deploy/danmaku-load-test.md`](deploy/danmaku-load-test.md)。
- **诊断接口（仅监听 `127.0.0.1:6060`）**：`/debug/pprof/`、`/debug/ws/metrics`、`/debug/kafka/realtime`、`/debug/mysql/metrics`、`/debug/ws/handshake`。

---

## 目录结构

```text
.
├── main.go                    后端入口与生命周期管理
├── config/                    服务配置文件（config.yaml）
├── internal/
│   ├── app/                   服务装配与后台 Worker 启停（含 AI 审核调度启动）
│   ├── aireview/              多模态 AI 审核客户端、FFmpeg 抽帧与本地违禁词规则
│   ├── config/                YAML 与环境变量配置加载（含 AIReviewSettings）
│   ├── rousters/              Gin 路由装配与鉴权/限流中间件绑定
│   ├── handler/               HTTP 与 WebSocket 接口层（视频/直播/社区/封面/管理后台）
│   ├── service/               核心业务逻辑（AI 审核与回扫、封面抽帧/自定义、Feed 快照、批写等）
│   ├── repo/                  MySQL 事务与数据访问层（含乐观版本锁审单）
│   ├── dao/                   Redis 窗口缓存、分片限流、DB 指标与迁移
│   ├── model/                 实体、配置与 DTO 模型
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
├── frontend/                  React 19 + TypeScript + Vinext 前端应用
├── deploy/                    SRS、Nginx 配置与压测运维文档
├── scripts/                   功能验收、造数与自动化压测脚本
└── test-results/              历史与最新压测报告留档
```
