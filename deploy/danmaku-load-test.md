# 握手缓存与写入观测：部署和复测

本轮代码包含房间握手缓存、MySQL 连接池限制与诊断、心跳首次错峰、完整写周期计时，以及有界共享 WebSocket writer 调度。共享调度默认使用 128 个 worker，每个连接在就绪队列中最多出现一次，每次最多连续处理 4 个待发项目。目标是避免一条房间消息同时唤醒 8000 个常驻写协程。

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
| ws_writer_ready_overflow_total | 就绪队列容量不足的次数，正常压测应保持为 0 |

新旧直方图的统计对象都是数据帧，控制和状态消息不混入。写 deadline 在 Gorilla 和底层网络实现中可能涉及不同步骤，不能仅凭方法名把它视为独立系统调用。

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

先独立测试一个发送端：

```bash
bash scripts/loopback-load-test.sh \
  --connections 8000 --active-clients 1 --modes active \
  --duration 2m --drain 30s --warmup 10s --max-p95-latency 500ms
```

确认上一轮进程已经结束，连接退出、队列和上游积压清理后，再独立测试两个发送端。以脚本实际打印的结果目录为准，保留 before/after、FINAL 和资源日志。不要加入 continue-on-failure。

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

## 本地验证

- go test ./...：通过。
- go vet ./...：通过。
- 测试覆盖并发查询合并、首个等待者取消、旧查询与失效竞争、TTL、错误不缓存、容量和共享截止时间；404/403/503；真实 WebSocket 下优先消息公平性、写失败计数、游标不错误推进和完整周期指标。
- 当前 Windows CGO_ENABLED=0，PATH 无 GCC/Clang；race 检测尚未完成。目标 Linux 的现有 CGO 环境可运行 `go test -race ./internal/repo ./internal/ws ./internal/dao`。
- 尚未在目标服务器复测，不承诺建连失败已全部消除或 P95 已达到 500ms。
