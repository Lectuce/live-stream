# 8000 人直播间弹幕延迟优化实施方案

本文按代码版本 `4df9de1` 编写。下文标为“新增”的函数、类型、指标和开关都是实施建议。目标是在现有单机上测出：8000 个连接持续在线、已接受弹幕全部通过 WebSocket 实时送达、逐条 P95 ≤ 500ms 时，每秒可以持续接受多少条弹幕。

## 1. 为什么先做测量，再选一项改动

12:39 的 20 发送端测试共接受 1080 条弹幕，预期 864 万次投递，实际实时收到 4,255,682 次。发送开始 10 秒时，8000 人仍在线，P95 已显示 10 秒。压测器对超过最高桶的值也显示 10 秒。Redis 订阅循环收到的 1090 条弹幕中，1029 条自消息创建起已超过 5 秒，平均年龄 43.1 秒。这个时间戳在 Hub 查找房间以前采集，统计覆盖订阅到的弹幕。它无法直接指出延迟发生在 Kafka、Redis，还是 Go 服务读取订阅的过程中。[压测汇总](../test-results/loopback-20261201-123927/summary.tsv) · [发送过程](../test-results/loopback-20261201-123927/8000-active20-r1.log) · [服务端快照](../test-results/loopback-20261201-123927/8000-active20-r1-ws-after.json)

本轮共享 writer 数为 0，12:58 恢复共享 writer 后的代码需要新的基线。每次实验记录 commit、房间 ID、writer 数、聚合和压缩设置。先提交第 2 节，按下列条件选第一个性能改动，每项独立上线、独立验收。

| 同一条弹幕上最早明显变慢的位置 | 优先实施 | 判定改动有用的证据 |
|---|---|---|
| 实时消费循环处理前一条的 Redis 调用或重试时，后续记录大量等待交接 | 第 3 节，只批量处理已经到达的记录 | 每条成功弹幕分摊的 Redis 往返次数下降，消费交接等待和消息年龄同步下降 |
| Redis 发布及时，订阅循环长时间忙于策略计算、提交广播或等待下游 | 第 4 节，把订阅读取与房间处理拆开 | 发布到订阅读取、再到房间实际处理的总时长下降，新队列的最老项年龄可回落 |
| 消息及时进入 Hub，大部分延迟发生在连接分发、writer 等待或出站写入 | 第 5 节，热点房间共享待发数据 | 同等送达率下，每条弹幕的分发操作、数据帧写入次数和端到端 P95 下降 |

如果主要等待发生在写 Kafka 之前、生产者写入或拉取返回之前，先沿该段采样检查限流访问、生产者确认、消费者组分区积压和进程调度。此时先推进下游改造，很难解释其对 43 秒消息年龄的作用。

## 2. 第一项提交：把一次发送的各段对齐

### 2.1 添加按消息关联的阶段记录

新增 `internal/diagnostics/danma_trace.go`，让 ws 和 kafka 两个包共同使用。实现 `RecordDanmaStage(roomID uint64, messageID, stage string, at time.Time)`。通过显式诊断开关和对 UUID 的稳定哈希决定是否采样，使同一条消息在各阶段得到相同决定。一次 2 发送端短诊断可记录全部业务弹幕；8000 份观众投递只跟踪预选的少量连接。高基数 ID 只进诊断事件。事件进入有界缓冲，由单个后台任务写 JSONL，缓冲满时增加诊断丢弃计数。记录 UTC 纳秒、房间、消息 ID、阶段；重试另记尝试次数，保留第一次时间。诊断关闭时应在构建日志字段前返回。

| 文件与现有函数 | 调用位置和新增阶段 | 为什么放在这里 |
|---|---|---|
| `internal/ws/client.go` 的 `(*Client).readPump` | `ReadJSON` 成功立即保存接收时间，校验为合法弹幕后按 ID 记录 `ws_read`。在调用 `kafka.SendDanmaMsg` 前后记录 `produce_begin/end` 及结果 | 分开入口校验、限流和同步 Kafka 写入；只用服务端自身采集的时间 |
| `internal/kafka/realtime_consumer.go` 的 `StartRealtimeConsumer` | 在现有局部 `fetchResult` 增加 `fetchedAt`，由拉取协程在 `FetchMessage` 返回时填写。主循环取出结果时记本地时间，解析 ID 后补记 `fetched` 和 `consume_begin`，附分区和 offset | 现有 `kafka_realtime_message_age` 在主循环取出记录时统计。两个时间点才能拆出“已取回，等待处理”的时间 |
| 同文件的 `publishDanmaRealtimeUntilSuccess` | 每次调用 `dao.CacheAndPublishRecentDanma` 前后记录 `redis_begin/end`、尝试次数与错误类型 | 区分单次 Redis 执行、重试退避以及后续消息等待 |
| `internal/ws/redis_subscriber.go` 的 `StartRedisSubscriber` | 从 `messageChan` 取到数据立即保存时间，解码后记 `sub_read`；在 `receiveDanma` 前后记 `hub_begin/end` | 记录 Go 订阅循环取走消息的时刻；定时器、策略计算和广播提交都与读取共用这个循环 |
| `internal/ws/client.go` 的 `recordWriteError`、`writePrepared` 和心跳写入调用点 | 按写操作类别统计超时、连接重置、对端关闭和其他错误。优先用 `errors.As` 判断 `net.Error.Timeout()`；关联操作时间与连接 ID，只抽样输出明细 | 将发送阶段的写错误与收尾错误对齐，避免拿全程错误总数推断异常断连原因 |

聚合和并发会改变时间点的先后关系。Redis 可能在发布方收到返回前就将数据推给订阅者，Kafka 消费也可能早于生产者收到确认。计算 Redis 调用时长用 `redis_end - redis_begin`，从发布调用开始至订阅读取用 `sub_read - redis_begin`，两者允许重叠。对同 ID、同次投递比较，分别保留重试记录；不把不同样本的 P95 相减。

### 2.2 保存可分析的同一时间窗

在 `scripts/loopback-load-test.sh` 的 `run_stage` 附近新增可选函数 `sample_stage_metrics`。启用诊断时，每 5 秒将当前时间、阶段名和两个已有端点 `/debug/kafka/realtime`、`/debug/ws/metrics` 的返回追加到该档结果目录。开始和结束再各取一次，采样失败单列错误，结束时回收后台进程。沿用现有 benchmark 的发送开始、停止和 drain 日志划分时间段。该改动只采集诊断数据；正式容量轮关闭周期采样和 trace。

每个窗口计算累计 count、sum、bucket 的增量，重点看生产者写时间、实时消费年龄、fetch 交接、Redis 尝试与失败、fanout 排队、writer 就绪等待和完整写周期。Redis 调用慢的同时检查错误、重试和 `likeBatchPersist`；点赞与弹幕共用实时循环。诊断样本须按本轮房间过滤，并报告匹配样本数。若 ACK 返回得很晚，入口吞吐分别报告发送期和 drain 期收到的确认。

## 3. Redis 往返限制消费速度时，如何改

**改动位置。** `internal/kafka/realtime_consumer.go` 的 `StartRealtimeConsumer` 当前使用无缓冲 `fetched` 通道，主循环逐条同步执行 `publishDanmaRealtimeUntilSuccess`。缓存、热度更新、发布已经在一个 Redis 脚本中执行。批量化能节约网络往返，Redis 端仍要执行每条消息的业务逻辑。

1. **新增读取函数。** 把局部 `fetchResult` 提升为包内类型。新增 `drainReadyRecords(first fetchResult, fetched <-chan fetchResult, limit int) []fetchResult`。通道改为有界，初试容量 16；收到第一条后非阻塞地取已经就绪的记录，取空便返回。显式检查通道关闭，错误作为有序边界送回原错误处理流程。保留现有取消和关停路径。低流量时第一条无需等第二条。
2. **修改消费分支。** 在主循环调用新增 `processReadyRecords`，按原拉取顺序扫描，连续的同分区弹幕组成一组；碰到点赞、其他类型、错误、分区切换或批次上限先结束当前组，再执行原有分支。每条仍调用 `enrichMessageFromKafka` 生成原始房间游标。点赞仍经过现有 `flushAll` 的副作用和提交顺序，定时 flush 与退出 flush 仍有机会运行。
3. **新增 DAO 批处理入口。** 在 `internal/dao/recent_danma.go` 从 `CacheAndPublishRecentDanma` 提取单条参数构造函数，复用房间键、热度桶键、JSON、TTL 和校验。新增 `CacheAndPublishRecentDanmaBatch`，先完成整组参数校验，再一次 pipeline 按序发出脚本命令。第一版可直接用 `EVAL` 携带现有脚本文本，避免 pipeline 里单条 `NOSCRIPT` 回退造成乱序。每条脚本继续先缓存再发布，按命令检查结果；Redis 的发布返回值为零订阅者也属于执行成功。
4. **把失败语义写进接口。** DAO 返回“已确定成功的连续前缀长度、首个错误”。网络断开导致整批结果未知时返回前缀 0。消费端只把确定成功的前缀加入 `pendingCommits`，未确认部分按顺序重试，失败位置之后禁止提前提交 offset。pipeline 后半段有可能已经执行，重试允许重复发布；保持相同 payload、ID、游标和热度桶键，客户端沿用 ID 去重。若遇到可导致后续消息先于失败消息可见的逐命令错误，应停止该实验路径；严格首次发布顺序的版本需把同房间整组移入一个顺序执行、遇错即停的 Lua 调用，且预先校验参数。Redis 脚本运行时错误前已执行的命令仍可能生效。
5. **验收。** 给 DAO 增加 Redis 集成用例，覆盖同房间跳号、缓存裁剪、重复执行、超时结果未知、混入点赞和中途退出。用消费者测试断言提交进度从不越过失败记录。对照每批条数、Redis 往返次数、消费等待和失败数。若批次几乎全为单条，或耗时主要来自 Redis 执行/重试，应先解决对应慢命令或失败原因。

## 4. 订阅循环受广播阻塞时，如何改

**先做最小拆分。** 单机单热点房间先增加一个有界入口队列和一个顺序处理协程，避免同时引入跨房间调度。仍由一个所有者操作 `roomBatcher.pending`、链表和定时器。

| 位置 | 具体改法 | 为什么 |
|---|---|---|
| `internal/ws/redis_subscriber.go` | 新增 `roomEvent{message Message, readAt time.Time}`。提取 `readRoomEvents(ctx, messageChan, out)`，仅从订阅通道读取、解码和入队。由读取方关闭 out，入队用可取消的阻塞发送。给入口同时设帧大小、队列长度和总字节预算 | 避免等待 16 个分片提交时停读 Redis；限制单机内存 |
| 同文件 | 新增 `dispatchRoomEvents(ctx, hub, in)`，把原有 select 中的 `policyTick`、`fanoutDone`、批次到期以及业务处理迁入。业务消息按到达顺序处理。遇到系统消息先 `flushRoom` 再 `handleStateUpdate`，策略切换依旧先提交之前积攒的数据 | 防止后到的模式切换越过先到的弹幕，维持房间内顺序 |
| `StartRedisSubscriber` | 负责启动两端、传播首个错误、取消另一端、等待退出、关闭订阅；由 dispatcher 在退出时执行现有有界 flush。增加队列深度、等待时长、最老项年龄、读取方因队列满而阻塞的时长 | 队列只能吸收短时波动。持续满时仍有背压，也要监测 Redis Pub/Sub 断订或上游丢失 |

**通过条件。** 单元测试暂停 dispatcher，验证缓冲限制、顺序及取消；混入系统事件验证屏障；持续输入时保证到期批次能够提交。压测同时比较 `sub_read` 和 `hub_begin`。如果订阅读取变快而后者一直变慢，只是积压换了位置，应回退这一项。

## 5. 广播分发占主要耗时时，如何实现热点房间共享缓冲

### 5.1 先定义两个不同的游标

新增 `internal/ws/room_stream.go`。每个实验房间持有一个 `roomStream`。其中 `position` 是本进程内连续的缓冲位置，供 writer 判断是否有待读数据；`room_seq` 是发给浏览器和重放接口的 Kafka 游标，可以跳号。例如缓冲位置 10、11 可以分别保存游标 101、109。游标 102 到 108 的空档本身不会产生补拉。

缓冲项存不可变的 `encodedDanma` 或有序策略帧，记录入缓冲时间与逻辑字节数。按项数和字节双限淘汰，另给所有实验房间设置总预算。首版通过测试房间白名单启用，建房时确定模式，房间存活期间固定。避免 5000 人阈值附近来回切换以及切换期间两套队列交错。动态创建的压测房间可在专用测试进程中按“本轮新建房间”统一选定；生产默认关闭。

### 5.2 函数清单与所有权

| 文件及函数 | 输入、输出和修改方法 | 为什么 |
|---|---|---|
| `room_stream.go` 新增 `(*roomStream).appendDanma(item encodedDanma)`、`appendPolicy(frame wireFrame)` | 在短锁内写入环、推进尾位置，维护已淘汰的最大业务游标和最新策略版本，摘下当前等新数据的连接集合。解锁后分片唤醒；锁内禁止编码、写 socket、遍历 8000 人 | 每条弹幕只在房间中保存一次。已经就绪或正在写的连接不重复接收一份入队任务 |
| 同文件新增 `readFrom(next uint64, limits batchLimits) streamRead` | 返回一段不可变项引用、下一位置、可选缺口或策略帧。最多取配置的条数与编码字节；到策略帧前截断。环被覆盖后，writer 手里已取得的引用仍然有效 | 浏览器可以一次收到等待期间积累的弹幕，写时无须持有房间锁 |
| 同文件新增 `parkIfCaughtUp(c *Client, next uint64) bool` | 在同一把锁下比较 next 和尾位置。已经追平就把连接登记为等待者；发现新项则返回 false，使 writer 重新调度。注销时移除等待者 | 解决“判断为空之后、登记之前刚好到达一条”的最后一条消息丢唤醒问题 |
| `internal/ws/hub.go` 的 `handleRegister/handleUnregister`、`lifecycle.go` 的 `cleanupClients` | `Room` 增加可选 stream，`Client` 增加 stream 引用、next 和加入时业务游标。注册时在 stream 锁内读取尾位置并登记等待，首个 next 从加入后的消息开始。注销、停机解除等待并释放引用，最后一个连接退出时回收房间预算 | 新观众不会读到注册前的积压；同 ID 房间重建时旧连接不能串入新流 |
| `hub.go` 的 `receiveDanma`、`adaptive.go` 的 `evaluatePolicies` | 房间选择与投递策略判断后，实验房间把同一份序列化数据交给 `appendDanma`，直接结束该次数据分发；对应策略切换调用 `appendPolicy`。普通房间走现有 `roomBatcher.add → submitGroup → broadcastGroup`。实验房间由 writer 取已到消息形成批次 | 避免同一条消息被两条路径重复投递，也避免重复等待两个聚合窗口 |
| `internal/ws/writer_pool.go` 的 `writeQuantum/hasWriteWork/writerWorker` | 新增 `(*Client).writeStreamData() (wrote, alive bool)`。在原数据分支按 next 读取、写入；成功才推进 next 和 `lastWrittenSeq`。每写一帧消耗一次 quantum，控制、心跳和状态沿用原有调度。worker 释放 `writerScheduled` 后再检查常规队列并执行追平登记，发现工作时走现有 CAS `scheduleWrite` | 单连接只由一个 worker 写。关停、控制消息、新数据与重新入队并发时，既不漏调度，也不让热点观众长期占据 worker |
| `internal/ws/client.go` 的 `writeData/writePrepared` | 提取“写已准备的数据帧并在成功后更新业务游标”的公用部分。原 `writeData` 保留每连接队列的 `account(-1)`；stream 路径不扣私有队列，单独记录入环至实际写出的等待 | 复用截止时间、压缩和错误处理，避免队列出现负记账或提前推进游标 |
| `internal/ws/metrics.go` 的 `hubMetrics/MetricsSnapshot` | 新增房间缓冲实际字节、唤醒连接次数、业务数据帧成功写入数、成功写出业务条数、覆盖后需补拉的条数或区间数（分别命名）和最老未发年龄。成功写出计数在写成功后更新，按 worker 汇总 | 可算“数据帧写入次数 ÷ 成功写出的业务投递条数”，并与客户端真实收到的条数分别核对 |

**唤醒和编码的实现细节。** 维护分片等待集合，append 时交换集合引用；一个分片至多保留一个待执行唤醒任务，新的等待者在锁内并入待唤醒集合，由同一任务持续取走。注销或已关闭连接在调度时跳过。worker 只有持有连接写权限时才能修改 next；释放权限后的复查和生产者读取游标使用原子值或同一把锁。房间环、worker 手中引用和待唤醒集合都计入内存预算。8000 人都空闲时第一条消息仍需唤醒 8000 人，收益看后续重叠到来的消息。

复用 `internal/ws/room_batcher.go` 的 `makeWireGroup`。对同一房间、同一代缓冲的 `[start,end)` 范围复用不可变 prepared frame；首次构造在锁外完成，同范围并发请求合并，缓存按条数和实际字节淘汰。v2 可以写批次，v1 每次写单帧并逐次推进游标；压缩继续遵循连接协商和现有阈值。禁止为每位观众分别压缩一份相同批次。若范围过于分散导致缓存命中低，先对齐批次结束位置再实测。

**覆盖与恢复。** 只在 next 落到环头之前时进入覆盖处理。取“加入时基线与最后成功业务游标的较大值”为独占起点，以已经淘汰的最大业务游标为终点；有业务缺口才调用现有 `rememberGap/sendDeferredGap` 合并限频。跳到最老可用位置，并把覆盖造成的损失计入本轮实时送达失败。若跨过了策略屏障，先发送当前有效的策略快照及其恢复游标，再接续对应版本的数据，避免旧屏障把客户端切回过时模式。控制帧写失败走原有关闭流程。服务端写成功与客户端收到仍分别计数。

**开关与适用范围。** 在 `internal/model/config.go` 的 `DeliveryConfig` 增加实验开关、选房规则、房间容量与全局字节预算，`internal/ws/room_batcher.go` 的 `deliverySettings` 做正值与上限校验，`config/config.yaml` 留关闭示例。第一版只在共享 writer 开启且容量可分配时为新房间选择 stream；预算不足的新房间继续走既有路径并计数。回滚通过关闭实验开关、重启并重新建连完成。Kafka 入口确认、MySQL 持久化和 HTTP 重放协议继续按每条业务消息工作。

## 6. 交付与验收

| 提交 | 必须覆盖的测试 | 失败时如何判断 |
|---|---|---|
| 诊断 | 固定 ID 的跨阶段采样一致；并发和缓冲满时业务不阻塞；发送与 drain 分窗；注入已知延迟能定位到对应段 | 样本跨房间、时间点未配对、诊断明显拖慢发送时，先修采集 |
| Redis 或订阅改动 | 第 3、4 节列出的故障注入；多个分区、点赞混入、取消及重试 | 游标越过失败记录、策略乱序或积压持续增长即关闭该改动 |
| 房间环与 writer | 在 `room_stream_test.go` 用非连续业务游标测覆盖、字节上限、策略切换和房间重建；用同步屏障制造 park/append、注销/唤醒、写失败/重试竞争 | 任何漏唤醒、重复并发写、未发送就推进游标、房间退出后内存未释放，都不能上线 |
| 实际 WebSocket | 扩展 `TestMixedRoomBatchDelivery`、`TestRoomWritersRecoverTogether`、`TestStoppedReaderDoesNotBlockOtherViewer`；比较 v1/v2 逐条 ID 和顺序，核对压缩字节、慢连接隔离、补拉限频。给现有 `BenchmarkRoomBatchFanout8000` 增加相同业务条数的 stream 对照 | 内存微基准只说明分发成本。端到端 P95 或真实送达率恶化即回退 |

实现各提交后运行 `go test ./...`、`go vet ./...`，在支持 CGO 的环境追加 `go test -race ./internal/ws ./internal/kafka ./internal/dao`。服务器保持同一 writer 模式及超时、相同压缩与采样配置；对照实验每次只改一个开关。每个档位独立调用脚本，新建房间，确认前一轮连接退出且消费追平。

```bash
bash scripts/loopback-load-test.sh --connections 8000 --active-clients 2 --modes active \
  --send-interval 2s --duration 2m --drain 30s --warmup 10s --max-p95-latency 500ms
```

按 2、5、10、20 个发送端逐档运行。基线和候选版本交替运行，短测每组至少三轮。每档保存发送数、接受确认数、拒绝及未确认数、意外断连、逐条实时投递数、补拉数、实时 P95、最老积压和资源日志。通过条件为 8000 人全程在线、零拒绝和未确认、实时收到全部已接受弹幕、逐条 P95 ≤ 500ms，且积压可回落。按“接受条数 ÷ 发送阶段秒数”报告入口吞吐，同时列出发送期结束后才收到的确认。最高通过档用 `--duration 30m` 复核；失败档的接受速率不能作为容量发布。回环结果只描述该机本地回环链路，公网出口容量另计。
