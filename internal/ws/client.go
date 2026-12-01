package ws

import (
	"errors"
	"fmt"
	"live-stream/internal/config"
	"live-stream/internal/dao"
	"live-stream/internal/diagnostics"
	"live-stream/internal/kafka"
	"live-stream/internal/model"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/gorilla/websocket"
)

const (
	writeWait = 10 * time.Second
	pongWait  = 60 * time.Second
	// 在常见的 30 秒反向代理/NAT 空闲超时前维持连接活跃。
	// 浏览器会自动用 Pong 响应 WebSocket Ping 帧。
	pingPeriod        = 20 * time.Second
	clientQueueSize   = 256
	controlQueueSize  = 8
	gapNoticeInterval = 5 * time.Second
)

var nextConnectionID atomic.Uint64

type enqueueResult uint8

const (
	enqueueOK enqueueResult = iota
	enqueueClosed
	enqueueFull
	enqueueDroppedOldest
	enqueuePolicyLost
)

type outboundFrame struct {
	wire       *wireFrame
	message    *websocket.PreparedMessage
	roomSeq    uint64
	enqueuedAt time.Time
}

type replayGap struct{ after, latest uint64 }

func (c *Client) rememberGap(after, latest uint64) {
	for {
		previous := c.pendingGap.Load()
		gap := replayGap{after, latest}
		if previous != nil {
			gap.after = min(gap.after, previous.after)
			gap.latest = max(gap.latest, previous.latest)
		}
		if c.pendingGap.CompareAndSwap(previous, &gap) {
			if previous == nil {
				if c.reactorManaged && c.hub != nil && c.hub.reactor != nil {
					c.hub.reactor.enqueueControl(c)
				} else if c.hub.sharedWriters {
					c.hub.scheduleWrite(c)
				} else {
					select {
					case c.gapWake <- struct{}{}:
					default:
					}
				}
			}
			return
		}
	}
}

func (c *Client) sendDeferredGap() bool {
	if c.pendingGap.Load() == nil {
		return true
	}
	last := c.lastGapNotice.Load()
	now := time.Now().UnixNano()
	if now-last < int64(gapNoticeInterval) || !c.lastGapNotice.CompareAndSwap(last, now) {
		return true
	}
	gap := c.pendingGap.Swap(nil)
	if gap == nil {
		return true
	}
	hint := c.hub.resyncFrame(c, gap.after, gap.latest)
	if hint == nil {
		return false
	}
	c.hub.metrics.resyncRequiredTotal.Add(1)
	return c.writePrepared(hint, false)
}

type Client struct {
	pendingGap                  atomic.Pointer[replayGap]
	queuedPolicies              atomic.Int32
	batchCapable                bool
	queuedMessages, queuedBytes atomic.Int64
	hub                         *Hub
	conn                        *websocket.Conn
	RoomID                      uint64                          // 当前客户端所在的房间
	send                        chan outboundFrame              // 下发给前端的消息队列
	control                     chan *websocket.PreparedMessage // accepted/error/resync 等高优先级控制消息
	state                       chan *websocket.PreparedMessage // 在线人数等可覆盖的最新状态
	UserID                      uint64                          // 当前客户端的用户id
	ClientIP                    string
	UserName                    string
	initialLikeCount            int64
	connectionID                uint64
	fanoutShard                 int

	sendMu          sync.RWMutex
	sendClosed      bool
	unregisterOnce  sync.Once
	closeOnce       sync.Once
	closing         atomic.Bool
	lastAck         atomic.Uint64
	pressureSince   time.Time // protected by sendMu
	pressureCursor  uint64
	pressureStrikes uint32
	gapWake         chan struct{}
	lastGapNotice   atomic.Int64
	lastWrittenSeq  atomic.Uint64
	writerScheduled atomic.Bool
	writerReadyAt   time.Time // handed off to the worker through writerReady
	nextPingAt      atomic.Int64
	writerDataBurst int
	stream          atomic.Pointer[roomStream]
	streamAttached  atomic.Bool
	streamReady     chan struct{}
	streamReadyOnce sync.Once
	streamNext      uint64 // accessed only by this connection's writer / shard reactor
	streamFloorSeq  uint64

	reactorManaged bool
	netConn        net.Conn
	rawConn        syscall.RawConn
	rawFD          int
	reactorIdx     int
	reactorRoomIdx int
	reactorPoller  *reactorPoller
	reactorArmed   atomic.Bool
	pendingTail    []byte
	blockedSince   time.Time
	reactorCtrlMu  sync.Mutex
	reactorCtrl    [][]byte
	reactorState   []byte
}

func NewClient(
	hub *Hub,
	conn *websocket.Conn,
	roomID uint64,
	userID uint64,
	userName string,
	initialLikeCount ...int64,
) *Client {
	connectionID := nextConnectionID.Add(1)
	likeCount := int64(0)
	if len(initialLikeCount) > 0 {
		likeCount = initialLikeCount[0]
	}
	reactorManaged := hub != nil && hub.usesReactor() && !hub.delivery.Compression
	client := &Client{
		batchCapable:     conn != nil && conn.Subprotocol() == batchProtocol,
		hub:              hub,
		conn:             conn,
		RoomID:           roomID,
		UserID:           userID,
		UserName:         userName,
		initialLikeCount: likeCount,
		connectionID:     connectionID,
		fanoutShard:      int(connectionID % fanoutShardCount),
		streamReady:      make(chan struct{}),
		rawFD:            -1,
		reactorIdx:       -1,
		reactorRoomIdx:   -1,
		reactorManaged:   reactorManaged,
	}
	if reactorManaged {
		client.netConn, client.rawConn, client.rawFD = extractRawConn(conn)
	} else {
		client.send = make(chan outboundFrame, clientQueueSize+controlQueueSize)
		client.control = make(chan *websocket.PreparedMessage, controlQueueSize)
		client.state = make(chan *websocket.PreparedMessage, 1)
		if hub == nil || !hub.sharedWriters {
			client.gapWake = make(chan struct{}, 1)
		}
	}
	client.nextPingAt.Store(time.Now().Add(initialPingDelay(connectionID)).UnixNano())
	return client
}

func (c *Client) attachStream(stream *roomStream) {
	c.streamReadyOnce.Do(func() {
		if stream != nil {
			c.stream.Store(stream)
			c.streamNext, c.streamFloorSeq = stream.join()
		}
		c.streamAttached.Store(true)
		close(c.streamReady)
	})
}

func (c *Client) streamSignal() <-chan struct{} {
	if !c.streamAttached.Load() {
		return c.streamReady
	}
	stream := c.stream.Load()
	if stream == nil {
		return nil
	}
	return stream.signal(c.streamNext)
}

func (c *Client) trySendData(
	message *websocket.PreparedMessage,
	roomSeq uint64,
	preferLatest bool,
	highWatermark int,
) enqueueResult {
	result, _ := c.offer(outboundFrame{message: message, roomSeq: roomSeq}, preferLatest, highWatermark)
	return result
}

// The writer and eviction path each release only frames they receive.
func (c *Client) account(f outboundFrame, sign int64) {
	if f.wire != nil {
		if f.wire.policy {
			c.queuedPolicies.Add(int32(sign))
			return
		}
		c.queuedMessages.Add(sign * int64(f.wire.count))
		c.queuedBytes.Add(sign * int64(f.wire.bytes))
	}
}

func (c *Client) offer(frame outboundFrame, hot bool, high int) (enqueueResult, uint64) {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.sendClosed || c.closing.Load() {
		return enqueueClosed, 0
	}
	// Ordered policy transitions share the data FIFO, with reserved slots so
	// that a full data queue can still deliver a change in replay policy.
	if frame.wire != nil && frame.wire.policy {
		if len(c.send) == cap(c.send) {
			return enqueuePolicyLost, 0
		}
		c.queueFrame(frame, time.Now())
		return enqueueOK, 0
	}
	limit := min(clientQueueSize, cap(c.send))
	if hot && high > 0 {
		limit = min(limit, high)
	}
	var dropped uint64
	var count, size int64
	bounded := frame.wire != nil
	if bounded {
		count = int64(frame.wire.count)
		size = int64(frame.wire.bytes)
		if size > int64(c.hub.delivery.QueueBytes) || count > int64(limit) {
			c.noteDropped(frame)
			return enqueueFull, 0
		}
	}
	for len(c.send) >= limit || (bounded && (c.queuedMessages.Load()+count > int64(limit) || c.queuedBytes.Load()+size > int64(c.hub.delivery.QueueBytes))) {
		if c.queuedPolicies.Load() > 0 {
			// Evicting the oldest frame could remove an ordering barrier.
			c.noteDropped(frame)
			c.checkStalled(time.Now())
			return enqueueFull, dropped
		}
		select {
		case old := <-c.send:
			c.account(old, -1)
			c.noteDropped(old)
			if old.wire != nil {
				dropped += uint64(old.wire.count)
			} else {
				dropped++
			}
		default:
			c.noteDropped(frame)
			return enqueueFull, dropped
		}
	}
	now := time.Now()
	c.queueFrame(frame, now)
	if dropped > 0 {
		c.checkStalled(now)
		return enqueueDroppedOldest, dropped
	}
	c.pressureStrikes = 0
	return enqueueOK, 0
}

// Called with sendMu held and a free FIFO slot.
func (c *Client) queueFrame(frame outboundFrame, now time.Time) {
	frame.enqueuedAt = now
	c.account(frame, 1)
	c.send <- frame
	c.hub.scheduleWrite(c)
}

const reactorControlQueueSize = 64

func (c *Client) trySendReactorControl(raw []byte) enqueueResult {
	if c.closing.Load() {
		return enqueueClosed
	}
	c.reactorCtrlMu.Lock()
	if c.sendClosed || c.closing.Load() {
		c.reactorCtrlMu.Unlock()
		return enqueueClosed
	}
	if len(c.reactorCtrl) >= reactorControlQueueSize {
		c.reactorCtrlMu.Unlock()
		return enqueueFull
	}
	c.reactorCtrl = append(c.reactorCtrl, raw)
	c.reactorCtrlMu.Unlock()
	if c.hub != nil && c.hub.reactor != nil {
		c.hub.reactor.enqueueControl(c)
	}
	return enqueueOK
}

func (c *Client) popReactorControl() ([]byte, bool) {
	c.reactorCtrlMu.Lock()
	if len(c.reactorCtrl) == 0 {
		c.reactorCtrlMu.Unlock()
		return nil, false
	}
	raw := c.reactorCtrl[0]
	c.reactorCtrl[0] = nil
	c.reactorCtrl = c.reactorCtrl[1:]
	if len(c.reactorCtrl) == 0 && cap(c.reactorCtrl) > controlQueueSize {
		c.reactorCtrl = nil
	}
	c.reactorCtrlMu.Unlock()
	return raw, true
}

func (c *Client) trySendControl(message *websocket.PreparedMessage) enqueueResult {
	c.sendMu.RLock()
	defer c.sendMu.RUnlock()
	if c.sendClosed || c.closing.Load() {
		return enqueueClosed
	}
	select {
	case c.control <- message:
		c.hub.scheduleWrite(c)
		return enqueueOK
	default:
		return enqueueFull
	}
}

func (c *Client) replaceState(message *websocket.PreparedMessage) enqueueResult {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.sendClosed || c.closing.Load() {
		return enqueueClosed
	}
	select {
	case c.state <- message:
		c.hub.scheduleWrite(c)
		return enqueueOK
	default:
	}
	// 状态可以覆盖：丢弃旧值，只保留最新值。
	select {
	case <-c.state:
	default:
	}
	c.state <- message
	c.hub.scheduleWrite(c)
	return enqueueOK
}

// Replay uses an exclusive lower bound. Keep the actual evicted range,
// including all business messages in a batch.
func (c *Client) noteDropped(frame outboundFrame) {
	first, last := frame.roomSeq, frame.roomSeq
	if frame.wire != nil {
		first, last = frame.wire.first, frame.wire.last
	}
	if first > 0 {
		c.rememberGap(first-1, last)
	}
}

// Called under sendMu after a full queue causes a drop. Both conditions must hold
// during the same period without a successful data write.
func (c *Client) checkStalled(now time.Time) {
	cursor := c.lastWrittenSeq.Load()
	if c.pressureStrikes == 0 || c.pressureCursor != cursor {
		c.pressureSince = now
		c.pressureCursor = cursor
		c.pressureStrikes = 0
	}
	c.pressureStrikes++
	if c.pressureStrikes >= c.hub.adaptive.slowStrikeLimit && now.Sub(c.pressureSince) >= c.hub.adaptive.slowGrace {
		c.hub.metrics.slowClientDisconnectTotal.Add(1)
		c.hub.requestClientClose(c, 4001, "send_queue_stalled")
	}
}

func (c *Client) closeSend() {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.sendClosed {
		return
	}
	c.sendClosed = true
	if c.send != nil {
		close(c.send)
		for f := range c.send {
			c.account(f, -1)
		}
	}
	if c.control != nil {
		close(c.control)
	}
	if c.state != nil {
		close(c.state)
	}
	if c.reactorManaged {
		c.reactorCtrlMu.Lock()
		c.reactorCtrl = nil
		c.reactorCtrlMu.Unlock()
	}
}

func (c *Client) signalUnregister() {
	c.unregisterOnce.Do(func() {
		select {
		case c.hub.unregister <- c:
		case <-c.hub.ctx.Done():
		}
	})
}

func (c *Client) closeConnection() {
	c.closing.Store(true)
	c.closeOnce.Do(func() {
		if c.reactorPoller != nil && c.rawFD >= 0 && c.reactorArmed.Swap(false) {
			c.reactorPoller.disarm(c.rawFD)
		}
		if c.conn != nil {
			_ = c.conn.Close()
		}
	})
}
func (c *Client) closeConnectionWithReason(code int, reason string) {
	c.hub.requestClientClose(c, code, reason)
}

func (c *Client) isClosing() bool {
	return c.closing.Load()
}

func (c *Client) acknowledge(sequence uint64) {
	for {
		previous := c.lastAck.Load()
		if sequence <= previous || c.lastAck.CompareAndSwap(previous, sequence) {
			return
		}
	}
}

func (c *Client) readPump() {
	defer func() {
		c.closeConnection()
		c.signalUnregister()
	}()

	c.conn.SetReadLimit(64 * 1024)
	if err := c.conn.SetReadDeadline(time.Now().Add(pongWait)); err != nil {
		log.Printf("websocket set read deadline failed: room_id=%d connection_id=%d err=%v", c.RoomID, c.connectionID, err)
		return
	}
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		var msg Message
		traceDanma := false
		err := c.conn.ReadJSON(&msg)
		readAt := time.Now()
		if err != nil {
			if !c.isClosing() {
				if closeErr, ok := err.(*websocket.CloseError); ok {
					log.Printf(
						"websocket peer closed: room_id=%d connection_id=%d code=%d reason=%q",
						c.RoomID,
						c.connectionID,
						closeErr.Code,
						closeErr.Text,
					)
				} else {
					log.Printf("websocket read failed: room_id=%d connection_id=%d err=%v", c.RoomID, c.connectionID, err)
				}
			}
			break
		}

		if msg.Type == model.MsgTypeAck {
			if msg.RoomID != 0 && msg.RoomID != c.RoomID {
				c.hub.enqueueJSON(c, map[string]interface{}{
					"type": "error",
					"code": http.StatusBadRequest,
					"msg":  "ACK room_id 与当前房间不一致",
				})
				continue
			}
			c.acknowledge(msg.AckSeq)
			c.hub.metrics.ackTotal.Add(1)
			continue
		}

		// 匿名用户禁止发送弹幕，直接拦截并返回提示
		if c.UserID == 0 {
			c.hub.enqueueJSON(c, map[string]interface{}{
				"type": "error",
				"code": http.StatusUnauthorized,
				"msg":  "登录后才能发送弹幕",
			})
			continue
		}

		if msg.MessageID == "" {
			msg.MessageID = uuid.NewString()
		} else {
			parsedMessageID, parseErr := uuid.Parse(msg.MessageID)
			if parseErr != nil {
				c.hub.enqueueJSON(c, map[string]interface{}{
					"type": "error",
					"code": http.StatusBadRequest,
					"msg":  "message_id 必须是 UUID",
				})
				continue
			}
			// 将等价的 UUID 写法规范化，避免其绕过 Redis 的
			// message_id 幂等键。
			msg.MessageID = parsedMessageID.String()
		}
		msg.UserID = c.UserID
		msg.RoomID = c.RoomID
		msg.UserName = c.UserName

		if msg.Type == "" {
			msg.Type = model.MsgTypeDanma
		}
		if msg.Type != model.MsgTypeDanma && msg.Type != model.MsgTypeLike {
			c.hub.enqueueJSON(c, map[string]interface{}{"type": "error", "code": 400, "message_id": msg.MessageID, "msg": "不支持的消息类型"})
			continue
		}
		if msg.Type == model.MsgTypeDanma {
			msg.Content = strings.TrimSpace(msg.Content)
			if !utf8.ValidString(msg.Content) || utf8.RuneCountInString(msg.Content) < 1 || utf8.RuneCountInString(msg.Content) > 500 {
				c.hub.enqueueJSON(c, map[string]interface{}{"type": "error", "code": 400, "message_id": msg.MessageID, "msg": "弹幕长度须为1–500字"})
				continue
			}
			traceDanma = diagnostics.ShouldTraceDanma(msg.RoomID, msg.MessageID)
			if traceDanma {
				diagnostics.RecordDanmaStage(msg.RoomID, msg.MessageID, "ws_read", readAt)
			}
			allowed, limitErr := dao.AllowCommunityWrite(c.hub.ctx, "danmaku", c.UserID, c.ClientIP, fmt.Sprint(c.RoomID))
			if limitErr != nil {
				c.hub.enqueueJSON(c, map[string]interface{}{"type": "error", "code": 503, "message_id": msg.MessageID, "msg": "弹幕保护服务暂不可用，请稍后重试"})
				continue
			}
			if !allowed {
				c.hub.enqueueJSON(c, map[string]interface{}{"type": "error", "code": 429, "message_id": msg.MessageID, "msg": "弹幕发送过快，请稍后重试"})
				continue
			}
		}
		var likeIdentity dao.RoomLikeIdentity
		likeReserved := false
		likeAcceptedTTL := 24 * time.Hour
		hotMetricTTL := 3 * time.Minute
		hotLikeContributionLimit := 10
		hotRankingEnabled := false
		if msg.Type == model.MsgTypeLike {
			maxPerSecond := 10
			pendingTTL := time.Minute
			if config.GlobalConfig != nil {
				likeConfig := config.GlobalConfig.Danmaku.Like
				if likeConfig.MaxPerSecond > 0 {
					maxPerSecond = likeConfig.MaxPerSecond
				}
				if likeConfig.ReservationTTLSeconds > 0 {
					pendingTTL = time.Duration(likeConfig.ReservationTTLSeconds) * time.Second
				}
				if likeConfig.IdempotencyTTLSeconds > 0 {
					likeAcceptedTTL = time.Duration(likeConfig.IdempotencyTTLSeconds) * time.Second
				}
				hotConfig := config.GlobalConfig.Danmaku.HotRanking
				hotRankingEnabled = hotConfig.Enabled
				if hotConfig.MetricBucketTTLSeconds > 0 {
					hotMetricTTL = time.Duration(hotConfig.MetricBucketTTLSeconds) * time.Second
				}
				if hotConfig.MaxLikeContributionsPerUserMinute > 0 {
					hotLikeContributionLimit = hotConfig.MaxLikeContributionsPerUserMinute
				}
			}
			likeIdentity = dao.RoomLikeIdentity{
				MessageID: msg.MessageID,
				RoomID:    c.RoomID,
				UserID:    c.UserID,
			}
			reservation, limitErr := dao.ReserveRoomLike(
				c.hub.ctx,
				likeIdentity,
				maxPerSecond,
				pendingTTL,
			)
			if limitErr != nil {
				c.hub.enqueueJSON(c, map[string]interface{}{
					"type":       "error",
					"code":       http.StatusServiceUnavailable,
					"message_id": msg.MessageID,
					"msg":        "点赞服务暂时不可用",
				})
				continue
			}
			switch reservation {
			case dao.LikeReservationAcquired:
				likeReserved = true
			case dao.LikeReservationAccepted:
				c.hub.enqueueJSON(c, map[string]interface{}{
					"type":       model.MsgTypeAccepted,
					"message_id": msg.MessageID,
				})
				continue
			case dao.LikeReservationRateLimited:
				c.hub.enqueueJSON(c, map[string]interface{}{
					"type":       "error",
					"code":       http.StatusTooManyRequests,
					"message_id": msg.MessageID,
					"msg":        "点赞过于频繁，请稍后再试",
				})
				continue
			case dao.LikeReservationPending:
				c.hub.enqueueJSON(c, map[string]interface{}{
					"type":       "error",
					"code":       http.StatusConflict,
					"message_id": msg.MessageID,
					"msg":        "该点赞正在写入，请稍后使用相同 message_id 重试",
				})
				continue
			default:
				c.hub.enqueueJSON(c, map[string]interface{}{
					"type":       "error",
					"code":       http.StatusBadRequest,
					"message_id": msg.MessageID,
					"msg":        "message_id 已被其他点赞请求使用",
				})
				continue
			}
		}

		produceStarted := time.Now()
		if traceDanma {
			diagnostics.RecordDanmaStage(msg.RoomID, msg.MessageID, "produce_begin", produceStarted)
		}
		err = kafka.SendDanmaMsg(c.hub.ctx, msg)
		if traceDanma {
			result := "ok"
			if err != nil {
				result = "error"
			}
			diagnostics.RecordDanmaStageFields(msg.RoomID, msg.MessageID, "produce_end", time.Now(), map[string]any{"result": result})
		}
		if err != nil {
			if likeReserved {
				if releaseErr := dao.ReleaseRoomLikeReservation(c.hub.ctx, likeIdentity); releaseErr != nil {
					log.Printf("release failed like reservation: %v", releaseErr)
				}
			}
			log.Printf("produce danma to kafka failed: %v", err)
			c.hub.enqueueJSON(c, map[string]interface{}{
				"type":       "error",
				"code":       http.StatusServiceUnavailable,
				"message_id": msg.MessageID,
				"msg":        "弹幕暂时发送失败，请使用相同 message_id 重试",
			})
			continue
		}
		if likeReserved {
			var confirmErr error
			if hotRankingEnabled {
				_, confirmErr = dao.ConfirmRoomLikeAndRecordHotContribution(
					c.hub.ctx,
					likeIdentity,
					likeAcceptedTTL,
					hotMetricTTL,
					hotLikeContributionLimit,
					time.Now(),
				)
			} else {
				confirmErr = dao.ConfirmRoomLike(c.hub.ctx, likeIdentity, likeAcceptedTTL)
			}
			if confirmErr != nil {
				// Kafka 已经完成可靠交接。聚合提交后消费者会修复此 Redis 标记，
				// 因此不要把 Kafka 已接受的写入报告为点赞失败。
				log.Printf("confirm accepted like reservation: %v", confirmErr)
			}
		}
		c.hub.enqueueJSON(c, map[string]interface{}{
			"type":       model.MsgTypeAccepted,
			"message_id": msg.MessageID,
		})
	}
}

// Sequential IDs are spread across the first 10–20 seconds, even when clients
// connect at a regular rate. Subsequent heartbeats retain the 20 second period.
func initialPingDelay(id uint64) time.Duration {
	return pingPeriod/2 + time.Duration((id*2654435761)%uint64(pingPeriod/2))
}

func (c *Client) recordWriteError(err error) bool {
	return c.recordWriteErrorFor("unknown", err)
}

func (c *Client) recordWriteErrorFor(operation string, err error) bool {
	if err == nil {
		return true
	}
	if !c.isClosing() {
		c.hub.metrics.writeErrorsTotal.Add(1)
		switch {
		case isTimeoutError(err):
			c.hub.metrics.writeTimeoutErrors.Add(1)
		case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE):
			c.hub.metrics.writeResetErrors.Add(1)
		case errors.Is(err, websocket.ErrCloseSent), websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseNoStatusReceived):
			c.hub.metrics.writePeerClosedErrors.Add(1)
		default:
			c.hub.metrics.writeOtherErrors.Add(1)
		}
		if operation == "data" || operation == "deadline-data" {
			c.hub.metrics.writeDataErrors.Add(1)
		} else {
			c.hub.metrics.writeControlErrors.Add(1)
		}
		log.Printf("websocket write failed operation=%s room_id=%d connection_id=%d: %v", operation, c.RoomID, c.connectionID, err)
	}
	return false
}

func isTimeoutError(err error) bool {
	var networkError net.Error
	return errors.As(err, &networkError) && networkError.Timeout()
}

func (c *Client) writeTimeout() time.Duration {
	if c.hub.sharedWriters && c.hub.delivery.WriteTimeoutMS > 0 {
		return time.Duration(c.hub.delivery.WriteTimeoutMS) * time.Millisecond
	}
	return writeWait
}

// All data branches share deadline/error accounting and cursor advancement.
func (c *Client) writePrepared(message *websocket.PreparedMessage, data bool) bool {
	started := time.Now()
	if data {
		defer func() { c.hub.metrics.writeCycleDuration.observe(time.Since(started)) }()
	}
	err := c.conn.SetWriteDeadline(started.Add(c.writeTimeout()))
	if data {
		c.hub.metrics.writeDeadlineDuration.observe(time.Since(started))
	}
	if err != nil {
		operation := "deadline-control"
		if data {
			operation = "deadline-data"
		}
		return c.recordWriteErrorFor(operation, err)
	}
	writeStarted := time.Now()
	err = c.conn.WritePreparedMessage(message)
	if data {
		c.hub.metrics.socketWriteDuration.observe(time.Since(writeStarted))
	}
	return c.recordWriteErrorFor("data", err)
}

func (c *Client) writeData(frame outboundFrame) bool {
	c.account(frame, -1)
	if !frame.enqueuedAt.IsZero() {
		wait := time.Since(frame.enqueuedAt)
		c.hub.metrics.clientQueueWaitDuration.observe(wait)
		if frame.wire != nil && !frame.wire.policy && wait > time.Duration(c.hub.delivery.QueueAgeMS)*time.Millisecond {
			c.hub.metrics.lateMessages.Add(uint64(frame.wire.count))
		}
	}
	if frame.wire != nil && frame.wire.policy {
		return c.writePrepared(frame.message, false)
	}
	if c.hub.delivery.Compression {
		c.conn.EnableWriteCompression(frame.wire != nil && frame.wire.bytes >= c.hub.delivery.CompressBytes)
		defer c.conn.EnableWriteCompression(false)
	}
	if !c.writePrepared(frame.message, true) {
		return false
	}
	if frame.roomSeq > 0 {
		c.lastWrittenSeq.Store(frame.roomSeq)
	}
	return true
}

// writeStreamData writes one shared immutable room batch and advances only
// this connection's cursor. Sharing one PreparedMessage across the room avoids
// per-connection JSON encoding and compression allocations.
func (c *Client) writeStreamData() (wrote, alive bool) {
	if !c.streamAttached.Load() {
		return false, true
	}
	stream := c.stream.Load()
	if stream == nil {
		return false, true
	}
	read := stream.read(c.streamNext)
	if read.overwritten {
		after := max(c.lastWrittenSeq.Load(), c.streamFloorSeq)
		if read.latestLost > after {
			c.rememberGap(after, read.latestLost)
		}
		c.streamNext = read.next
	}
	if read.batch == nil {
		return false, true
	}

	batch := read.batch
	wait := time.Since(batch.createdAt)
	c.hub.metrics.clientQueueWaitDuration.observe(wait)
	if wait > time.Duration(c.hub.delivery.QueueAgeMS)*time.Millisecond {
		c.hub.metrics.lateMessages.Add(uint64(batch.count))
	}
	frames := []wireFrame{batch.group.frame}
	if !c.batchCapable && batch.group.singles != nil {
		var err error
		frames, err = batch.group.singles()
		if err != nil {
			return false, false
		}
	}
	for i := range frames {
		frame := &frames[i]
		if c.hub.delivery.Compression {
			c.conn.EnableWriteCompression(frame.bytes >= c.hub.delivery.CompressBytes)
		}
		if !c.writePrepared(frame.message, true) {
			if c.hub.delivery.Compression {
				c.conn.EnableWriteCompression(false)
			}
			return false, false
		}
	}
	if c.hub.delivery.Compression {
		c.conn.EnableWriteCompression(false)
	}
	c.streamNext = read.next
	if batch.last > 0 {
		c.lastWrittenSeq.Store(batch.last)
	}
	c.hub.metrics.deliveryEnqueuedTotal.Add(uint64(batch.count))
	return true, true
}

func (c *Client) writePump() {
	defer func() { c.closeConnection(); c.signalUnregister() }()
	heartbeat := time.NewTimer(initialPingDelay(c.connectionID))
	defer heartbeat.Stop()
	ping := func() bool {
		if !c.recordWriteErrorFor("ping", c.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait))) {
			return false
		}
		heartbeat.Reset(pingPeriod)
		return true
	}
	data, control, state := c.send, c.control, c.state
	var gapTimer *time.Timer
	defer func() {
		if gapTimer != nil {
			gapTimer.Stop()
		}
	}()
	priorityBurst := 0
	dataBurst := 0
	for data != nil || control != nil || state != nil {
		if !c.sendDeferredGap() {
			return
		}
		select {
		case <-c.hub.ctx.Done():
			return
		case <-heartbeat.C:
			if !ping() {
				return
			}
		default:
		}
		if priorityBurst >= 8 {
			select {
			case frame, ok := <-data:
				if !ok {
					data = nil
				} else if !c.writeData(frame) {
					return
				}
			default:
			}
			priorityBurst = 0
			dataBurst++
		}
		if c.hub.delivery.FairScheduling && dataBurst >= 8 {
			select {
			case msg, ok := <-state:
				if !ok {
					state = nil
				} else if !c.writePrepared(msg, false) {
					return
				}
			default:
			}
			dataBurst = 0
		}
		select {
		case message, ok := <-control:
			if !ok {
				control = nil
			} else {
				if !c.writePrepared(message, false) {
					return
				}
				priorityBurst++
			}
			continue
		default:
		}
		if wrote, alive := c.writeStreamData(); !alive {
			return
		} else if wrote {
			dataBurst++
			priorityBurst = 0
			continue
		}
		if c.hub.delivery.FairScheduling && dataBurst < 8 {
			select {
			case frame, ok := <-data:
				if !ok {
					data = nil
				} else if !c.writeData(frame) {
					return
				}
				dataBurst++
				priorityBurst = 0
				continue
			default:
			}
		}
		select {
		case message, ok := <-state:
			if !ok {
				state = nil
			} else {
				if !c.writePrepared(message, false) {
					return
				}
				priorityBurst++
			}
			continue
		default:
		}
		var gapDue <-chan time.Time
		if c.pendingGap.Load() != nil {
			if gapTimer == nil {
				gapTimer = time.NewTimer(gapNoticeInterval)
			}
			gapTimer.Reset(time.Until(time.Unix(0, c.lastGapNotice.Load()).Add(gapNoticeInterval)))
			gapDue = gapTimer.C
		}
		select {
		case <-gapDue:
		case <-c.gapWake:
		case <-c.hub.ctx.Done():
			return
		case <-c.streamSignal():
		case <-heartbeat.C:
			if !ping() {
				return
			}
		case message, ok := <-control:
			if !ok {
				control = nil
			} else {
				if !c.writePrepared(message, false) {
					return
				}
				priorityBurst++
			}
		case message, ok := <-state:
			if !ok {
				state = nil
			} else {
				if !c.writePrepared(message, false) {
					return
				}
				priorityBurst++
			}
		case frame, ok := <-data:
			if !ok {
				data = nil
			} else {
				if !c.writeData(frame) {
					return
				}
				priorityBurst = 0
			}
		}
	}
}
