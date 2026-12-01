# 握手缓存与写入观测：部署和复测

本轮代码包含房间握手缓存、MySQL 连接池限制与诊断、心跳首次错峰、完整写周期计时，以及有界共享 WebSocket writer 调度。服务端默认使用 128 个共享 worker，每个连接在就绪队列中最多出现一次，每次最多连续处理 4 个待发项目。目标是避免一条房间消息同时唤醒 8000 个常驻写协程。

## 行为和配置

- 握手仅缓存房间 ID、状态和初始点赞数，TTL 为 1 秒；缓存与查询任务合计最多 1024 个房间，最多 16 个不同房间同时回源。同房间查询合并，单次共享查询截止时间为 1 秒。
- 单个等待者断开不取消共享查询。错误和不存在结果不缓存，不使用过期状态掩盖数据库故障；容量不足或数据库故障返回 503 + Retry-After，确认不存在才返回 404，未开播返回 403。
- PrepareLive、EndLive、SRS 回调和对账调用的房间状态事务成功后，使本进程缓存失效。正在查询的旧结果不能重新填入；其他实例或直接 SQL 更新依靠 TTL 收敛，缓存不提供跨实例强一致。
- 初始点赞数可能有 1 秒延迟，后续点赞通知继续使用既有链路。登录校验依旧针对每个连接执行，缓存不会共享用户身份。
- 第一次 ping 在连接启动的 10～20 秒间分散，后续间隔保持 20 秒。
- 正常弹幕成功入队计数改成每个分片一次累加；丢弃、补拉、关闭等异常计数保留原含义。分片尚未遍历完时，成功入队计数可能暂时尚未累加。

MySQL 池配置在 config/config.yaml：

```yaml
mysql:
  max_open_connections: 32
  max_idle_connections: 8
  connection_max_lifetime_seconds: 600
  connection_max_idle_seconds: 180
```

32/8 是单机测试的起始值，需结合 MySQL max_connections 和同机其他业务确认。max_idle_connections=0 表示不保留空闲连接；负值按 0 处理，超过 max_open_connections 时截断。最大连接数或存活时间非正时使用上述安全默认值。无需更换压测器。

## 诊断入口

诊断服务继续只绑定 127.0.0.1:6060。

| 入口或字段 | 含义 |
| --- | --- |
| /debug/mysql/metrics | 最大/已打开/使用中/空闲连接数；等待次数和累计等待纳秒；连接回收次数 |
| /debug/ws/handshake | 缓存命中、并发共享等待者、真实数据库查询次数、数据库失败、不存在、容量拒绝次数 |
| /debug/ws/metrics 的 ws_write_deadline_duration | 数据消息设置写 deadline 的调用耗时 |
| 同接口的 ws_write_cycle_duration | 数据消息从设置 deadline 前到写入函数返回的完整耗时，包含失败尝试 |
| 既有 ws_socket_write_duration | 数据消息 WritePreparedMessage 调用耗时，继续保留 |
| 既有 ws_client_queue_wait_duration | 入队到写协程取出消息的时间，不能直接称为纯调度延迟 |
| ws_writer_ready_depth / ws_writer_active | 等待共享 writer 的连接数，以及当前执行写任务的 worker 数 |
| ws_writer_ready_wait_duration | 连接进入共享 writer 就绪队列，到 worker 取出它的等待直方图，每轮重新入队单独计数 |
| ws_late_dequeued_messages_total | 取出时超过 queue_age_ms 的业务弹幕条数，按每个观众累计，随后继续写出 |
| ws_dropped_oldest_total / ws_dropped_incoming_total | 实际淘汰的旧弹幕 / 实际未能入队的新弹幕，批次按业务条数计 |
| ws_writer_ready_overflow_total | 就绪队列容量不足的次数，正常压测应保持为 0 |

writer 就绪等待按连接每次出队统计，可能包含控制消息和心跳。客户端发送队列等待按取出的帧统计。写 deadline 在 Gorilla 和底层网络实现中可能涉及不同步骤，不能仅凭方法名把它视为独立系统调用。

## 服务器启动和复测

更新代码后，在原后端终端按 Ctrl+C 正常停止旧进程。新进程需要重新编译；不要使用 --skip-build：

```bash
cd ~/projects/live-stream
source ~/.config/live-stream/backend.env
bash scripts/start-backend.sh
```

另一个 SSH 终端检查新诊断入口：

```bash
curl --fail --max-time 5 http://127.0.0.1:6060/debug/mysql/metrics
curl --fail --max-time 5 http://127.0.0.1:6060/debug/ws/handshake
```

### 两个发送端对照

固定同一版本、8000 个连接、每个发送端每 2 秒发一条。正式容量测试保持 `shared_writers: true`。如需诊断写调度，再单独运行 `shared_writers: false` 的对照。共享模式使用配置的 1000ms 写截止时间；每连接模式保留原有 10 秒截止时间，避免在两核环境中把调度停顿误判为大量慢连接。每次单独调用脚本会创建新房间，下一轮开始前确认上一轮连接退出且消费积压已经清空。

```bash
bash scripts/loopback-load-test.sh --connections 8000 --active-clients 2 --modes active \
  --send-interval 2s --duration 2m --drain 30s --warmup 10s --max-p95-latency 500ms
```

对照 FINAL 行的实时送达数、逐条实时 P95、连接数、拒绝数和断连数。就绪等待能说明共享 worker 的排队时间，另开一轮按下一节抓发送阶段 trace。选择在相同送达率下稳定降低 P95 的写入模式。

### 提高发送速率和评估压缩

固定选定的 writer，分别独立运行 2、5、10、20 个发送端，将命令中的 `--active-clients` 改为对应数值。先测关闭聚合和压缩的基线，再只开聚合，最后保持同样负载和聚合设置单独开关压缩。记录每轮实际平均批次大小（批内弹幕增量 ÷ 批次数增量）、合批覆盖率、客户端数据帧数及逐条 P95。没有批次时单独标明。压缩测量可在独立诊断轮用 `ss -tin state established '( sport = :9000 )'` 在发送阶段前后对同一批已建立连接逐个取 bytes_sent 差值并汇总，同时记录资源日志中服务端 PID 的 CPU。端口上须仅有本次观众流量，剔除非观众连接。该字节数包括这批连接的控制流量；压缩协商和批次原始大小不能代替实际传输量。

每档记录发送数、接受数、拒绝数、成功建连数、完整在线时间、实时送达数与预期投递数。接受吞吐用接受数除以发送阶段秒数。8000 人全程在线、零拒绝、实时投递等于接受数乘 8000、实时 P95 ≤ 500ms 且没有持续积压，才进入候选容量。最高通过档再独立连续运行 30 分钟复核。

新指标是进程累计值，需保存前后快照做差。特别注意：握手阶段和发送阶段应分别分析，测试结束时的零队列不能证明发送期间没有短暂积压；也不能把不同阶段直方图的 P95 相加。

## 发送阶段 trace

使用一轮独立诊断测试，在终端看到 `starting message phase` 后，于另一个终端执行：

```bash
cd ~/projects/live-stream
mkdir -p test-results/traces
trace_path="test-results/traces/ws-$(date +%Y%m%d-%H%M%S).trace"
curl --fail --max-time 30 \
  'http://127.0.0.1:6060/debug/pprof/trace?seconds=20' \
  -o "$trace_path"
printf 'Trace saved: %s\n' "$trace_path"
```

本地使用与构建服务端相同版本的 Go 工具分析：

```bash
go tool trace /path/to/ws.trace
go tool trace -pprof=sched /path/to/ws.trace > /path/to/sched.pprof
go tool pprof -top /path/to/sched.pprof
```

关注 writePump 的可运行等待、GC 停顿、网络阻塞和广播 worker 的执行时间。trace 会增加开销，因此带 trace 的运行用于诊断；最终容量应由不带 trace 的独立复测确认。当前 500～750ms 的端到端 P95 仍需实测，不能由代码修改推算收益。

## 本轮写入模式短对照

本机 Windows 回环建立 8000 个真实 WebSocket，Go 进程设置 GOMAXPROCS=2。Hub 直接接收按约 1 条/秒交替标记两个用户的 8 条弹幕，聚合与压缩均关闭。每次从提交给 Hub 前计时，到观众解码该条弹幕为止。每组收到 64000/64000 次有序投递。客户端和服务端在同一测试进程中。

| 运行顺序 | 每连接写协程 P95 | 共享 128 个 writer P95 |
| --- | ---: | ---: |
| 先每连接，再共享 | 163 ms | 134 ms |
| 先共享，再每连接 | 211 ms | 209 ms |

两轮的模式间差距从约 29ms 到约 1ms，只覆盖 Hub 下游的短时广播。目标机 12:39 的 20 发送端测试使用每连接写协程，发送后 10 秒时仍有 8000 人在线，P95 已显示 10 秒。随后记录到 2939 个异常断连。服务端的 4242 次写错误包含整轮收尾，缺少逐次错误类型，写超时对断连的贡献仍待核实。12:58 恢复共享 writer 默认配置后的容量需要独立实测。

## 本地验证

- go test ./...：通过。
- go vet ./...：通过。
- 测试覆盖并发查询合并、首个等待者取消、旧查询与失效竞争、TTL、错误不缓存、容量和共享截止时间；404/403/503；真实 WebSocket 下优先消息公平性、写失败计数、游标不错误推进和完整周期指标。
- 当前 Windows CGO_ENABLED=0，PATH 无 GCC/Clang；race 检测尚未完成。目标 Linux 的现有 CGO 环境可运行 `go test -race ./internal/repo ./internal/ws ./internal/dao`。
- 尚未在目标服务器复测，不承诺建连失败已全部消除或 P95 已达到 500ms。
