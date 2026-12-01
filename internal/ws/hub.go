package ws

import (
	"context"
	"encoding/json"
	"fmt"
	"live-stream/internal/model"
	"log"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type Room struct {
	fanoutPending   atomic.Int64 // submitted shards still traversing connection queues
	snapshotCounter *atomic.Uint64
	shardSnapshots  [fanoutShardCount][]*Client
	shardDirty      [fanoutShardCount]bool
	clients         map[*Client]bool // 房间内的连接集合
	shards          [fanoutShardCount]map[*Client]bool
	onlineUsers     map[uint64]uint64 // 房间内的用户在线计数（同账号多端累加）
	likeCount       int64
	policy          roomAdaptiveState
	stream          *roomStream
	mu              sync.RWMutex // 读房间级读写锁，仅保护本房间数据
}

const fanoutShardCount = 16

type fanoutJob struct {
	room     *Room
	queuedAt time.Time
	roomID   uint64
	shard    int
	group    *wireGroup

	hot bool
}

type Hub struct {
	fanoutDone      chan struct{} // coalesced wakeup for the subscriber-owned batcher
	delivery        model.DeliveryConfig
	workers         sync.WaitGroup
	closeQueue      chan closeRequest
	rooms           map[uint64]*Room // 全局房间字典， 房间ID -> 房间实例
	broadcastQueues []chan fanoutJob // 同一房间的客户端分片映射到固定 worker
	register        chan *Client     // 新连接入房
	unregister      chan *Client     // 连接退出
	mu              sync.Mutex       // 全局锁，仅保护rooms字典的增删
	ctx             context.Context
	cancel          context.CancelFunc
	workerNum       int
	sharedWriters   bool
	writerReady     chan *Client
	writerWorkers   int
	writerQuantum   int
	reactor         *reactorHub
	presenceMu      sync.Mutex
	presenceDirty   map[uint64]struct{}
	presencePeriod  time.Duration
	adaptive        adaptiveSettings
	metrics         hubMetrics
}

func NewHub() *Hub {
	h := newHub(runtime.NumCPU() * 2)
	if h.delivery.ReactorEnabled && h.delivery.RoomStreamEnabled && !h.delivery.Compression {
		h.reactor = newReactorHub(h, h.delivery.ReactorWorkers)
	}
	if h.delivery.SharedWriters {
		h.sharedWriters = true
		h.writerWorkers = h.delivery.WriterWorkers
		h.writerQuantum = h.delivery.WriterQuantum
		h.writerReady = make(chan *Client, 65536)
	}
	return h
}

func (h *Hub) usesReactor() bool {
	return h != nil && h.reactor != nil
}

func (h *Hub) reactorBusy() bool {
	return h != nil && h.reactor != nil && h.reactor.busyShards.Load() > 0
}

func (h *Hub) enableReactor() {
	if h == nil || h.reactor != nil || !h.delivery.ReactorEnabled || !h.delivery.RoomStreamEnabled || h.delivery.Compression {
		return
	}
	h.reactor = newReactorHub(h, h.delivery.ReactorWorkers)
}

func (h *Hub) notifyReactorStream(s *roomStream) {
	if h != nil && h.reactor != nil {
		h.reactor.notifyStream(s)
	}
}

func newHub(workerNum int) *Hub {
	if workerNum < 1 {
		workerNum = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	queues := make([]chan fanoutJob, workerNum)
	for i := range queues {
		queues[i] = make(chan fanoutJob, 4096)
	}
	return &Hub{
		fanoutDone:      make(chan struct{}, 1),
		delivery:        deliverySettings(),
		rooms:           make(map[uint64]*Room),
		closeQueue:      make(chan closeRequest, 256),
		broadcastQueues: queues,
		register:        make(chan *Client, 512),
		unregister:      make(chan *Client, 512),
		ctx:             ctx,
		cancel:          cancel,
		workerNum:       workerNum,
		presenceDirty:   make(map[uint64]struct{}),
		presencePeriod:  250 * time.Millisecond,
		adaptive:        loadAdaptiveSettings(),
	}
}

func (h *Hub) Stop() {
	h.mu.Lock()
	h.cancel()
	h.mu.Unlock()
	h.workers.Wait()
	h.cleanupClients()
}

// SnapshotOnlineCounts 返回此网关中每个本地活跃房间的当前连接数。
// 热度排行协程会将该快照作为实例级短期在线心跳发布到 Redis。
func (h *Hub) SnapshotOnlineCounts() map[uint64]int {
	h.mu.Lock()
	rooms := make(map[uint64]*Room, len(h.rooms))
	for roomID, room := range h.rooms {
		rooms[roomID] = room
	}
	h.mu.Unlock()

	counts := make(map[uint64]int, len(rooms))
	for roomID, room := range rooms {
		room.mu.RLock()
		counts[roomID] = len(room.clients)
		room.mu.RUnlock()
	}
	return counts
}

func (h *Hub) broadcastWorker(queue <-chan fanoutJob) {
	for {
		select {
		case <-h.ctx.Done():
			return
		case job := <-queue:
			startedAt := time.Now()
			h.metrics.dispatchWait.observe(time.Since(job.queuedAt))
			h.broadcastGroup(job)
			h.metrics.fanoutShardDuration.observe(time.Since(startedAt))
			h.finishShards(job.room, 1)
		}
	}
}

func (h *Hub) enqueueBroadcast(msg Message) {
	h.receiveDanma(msg, nil)
}

func (h *Hub) receiveDanma(msg Message, batcher *roomBatcher) {
	startedAt := time.Now()
	room := h.lookupRoom(msg.RoomID)
	if room == nil {
		return
	}
	deliver, _ := h.planRoomDelivery(room, msg, startedAt)
	if !deliver {
		h.metrics.sampledMessagesTotal.Add(1)
		return
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		log.Printf("encode danmaku: %v", err)
		return
	}
	h.metrics.broadcastMessagesTotal.Add(1)
	item := encodedDanma{raw: raw, seq: msg.RoomSeq}
	if room.stream != nil && msg.Type == model.MsgTypeDanma {
		room.stream.append(item, startedAt)
		return
	}
	if batcher != nil && msg.Type == model.MsgTypeDanma {
		batcher.add(room, msg.RoomID, item, startedAt)
		return
	}
	h.submitGroup(room, msg.RoomID, []encodedDanma{item}, nil)
}

func (h *Hub) submitGroup(room *Room, roomID uint64, items []encodedDanma, stop <-chan struct{}) {
	startedAt := time.Now()
	defer func() { h.metrics.broadcastDuration.observe(time.Since(startedAt)) }()
	group, err := makeWireGroup(roomID, items)
	if err != nil {
		log.Printf("prepare broadcast: %v", err)
		return
	}
	if len(items) > 1 {
		i := 0
		for i < 4 && len(items) > 2<<i {
			i++
		}
		h.metrics.batchSizes[i].Add(1)
		h.metrics.batchCount.Add(1)
		h.metrics.batchedMessages.Add(uint64(len(items)))
		h.metrics.batchBytes.Add(uint64(group.frame.bytes))
	}
	if !h.submitFanout(room, roomID, group, stop) {
		h.metrics.interruptedMessages.Add(uint64(len(items)))
	}
}

func (h *Hub) submitFanout(room *Room, roomID uint64, group *wireGroup, stop <-chan struct{}) bool {
	hot := h.roomIsHot(roomID)
	if h.delivery.Batching {
		room.fanoutPending.Add(fanoutShardCount)
	}
	for shard := 0; shard < fanoutShardCount; shard++ {
		queue := h.broadcastQueues[h.broadcastQueueIndex(roomID, shard)]
		queuedAt := time.Now()
		select {
		case queue <- fanoutJob{
			room: room, queuedAt: queuedAt,
			roomID: roomID,
			shard:  shard,
			group:  group,
			hot:    hot,
		}:
			h.metrics.enqueueWait.observe(time.Since(queuedAt))
		case <-stop:
			h.finishShards(room, fanoutShardCount-shard)
			return false
		case <-h.ctx.Done():
			h.finishShards(room, fanoutShardCount-shard)
			return false
		}
	}
	return true
}

func (h *Hub) finishShards(room *Room, count int) {
	if h.delivery.Batching && room.fanoutPending.Add(-int64(count)) == 0 {
		select {
		case h.fanoutDone <- struct{}{}:
		default:
		}
	}
}

func (h *Hub) broadcastQueueIndex(roomID uint64, shard int) int {
	return int((roomID*fanoutShardCount + uint64(shard)) % uint64(len(h.broadcastQueues)))
}

func (h *Hub) Run() {
	h.mu.Lock()
	if h.ctx.Err() != nil {
		h.mu.Unlock()
		return
	}
	h.workers.Add(1)
	start := func(fn func()) { h.workers.Add(1); go func() { defer h.workers.Done(); fn() }() }
	start(h.closeWorker)
	start(h.closeWorker)
	if h.sharedWriters {
		for range h.writerWorkers {
			start(h.writerWorker)
		}
		start(h.writerHeartbeatWorker)
	}
	if !h.delivery.Batching {
		start(h.adaptiveWorker)
	}
	// Ordinary danmaku bypass these workers when room streams are enabled.
	// Keep the legacy workers only for configurations that explicitly disable
	// the room stream (mainly compatibility tests and rollback).
	if !h.delivery.RoomStreamEnabled {
		for _, queue := range h.broadcastQueues {
			q := queue
			start(func() { h.broadcastWorker(q) })
		}
	}
	if h.reactor != nil {
		h.reactor.start()
	}
	start(h.presenceWorker)
	start(h.metricsWorker)
	h.mu.Unlock()
	defer h.workers.Done()
	defer h.cleanupClients()
	log.Printf("hub started, workerNum=%d", h.workerNum)
	for {
		select {
		case <-h.ctx.Done():
			log.Println("hub exit signal received, stop run")
			return
		case client := <-h.register:
			h.handleRegister(client)
		case client := <-h.unregister:
			h.handleUnregister(client)
		}
	}

}

func (h *Hub) handleRegister(client *Client) {
	h.mu.Lock()
	if h.ctx.Err() != nil {
		h.mu.Unlock()
		client.attachStream(nil)
		client.closeConnection()
		client.closeSend()
		return
	}
	room, ok := h.rooms[client.RoomID]
	// 如果房间不存在该客户端，则初始化
	if !ok {
		room = &Room{
			snapshotCounter: &h.metrics.snapshotRebuilds,
			clients:         make(map[*Client]bool),
			onlineUsers:     make(map[uint64]uint64),
			likeCount:       client.initialLikeCount,
		}
		for shard := range room.shards {
			room.shards[shard] = make(map[*Client]bool)
		}
		if h.delivery.RoomStreamEnabled {
			room.stream = newRoomStream(h, client.RoomID)
		}
		h.rooms[client.RoomID] = room
	}
	room.mu.Lock()
	var currentPolicy *deliveryPolicySnapshot
	if _, exists := room.clients[client]; !exists {
		room.clients[client] = true
		room.shards[client.fanoutShard][client] = true
		room.shardDirty[client.fanoutShard] = true
		room.onlineUsers[client.UserID]++
		h.metrics.connections.Add(1)
		if room.policy.sampleStride > 1 {
			currentPolicy = &deliveryPolicySnapshot{
				roomID:       client.RoomID,
				hot:          room.policy.hot,
				sourceQPS:    room.policy.sourceQPS,
				fanoutQPS:    room.policy.fanoutQPS,
				sampleStride: room.policy.sampleStride,
				latestSeq:    room.policy.latestSeq,
				replayAfter:  room.policy.replayAfter,
			}
		}
	}
	clientCount := len(room.clients)
	room.mu.Unlock()
	room.stream.setClients(clientCount)
	client.attachStream(room.stream)
	h.mu.Unlock()
	if currentPolicy != nil {
		h.enqueueDeliveryPolicy(client, *currentPolicy)
	}
	if client.reactorManaged && h.reactor != nil {
		h.reactor.addClient(client, room.stream)
	}
	h.markPresenceDirty(client.RoomID)
}

func (h *Hub) handleUnregister(client *Client) {
	h.mu.Lock()
	room, ok := h.rooms[client.RoomID]
	if !ok {
		h.mu.Unlock()
		client.closeSend()
		return
	}

	room.mu.Lock()
	if _, exists := room.clients[client]; !exists {
		room.mu.Unlock()
		h.mu.Unlock()
		client.closeSend()
		return
	}
	delete(room.clients, client)
	delete(room.shards[client.fanoutShard], client)
	room.shardDirty[client.fanoutShard] = true
	h.metrics.connections.Add(-1)
	h.metrics.closedClientsTotal.Add(1)
	room.onlineUsers[client.UserID]--
	if room.onlineUsers[client.UserID] <= 0 {
		delete(room.onlineUsers, client.UserID)
	}
	clientCount := len(room.clients)
	room.stream.setClients(clientCount)
	client.closeSend()
	var closedStream *roomStream
	if clientCount == 0 {
		delete(h.rooms, client.RoomID)
		closedStream = room.stream
	}
	room.mu.Unlock()
	h.mu.Unlock()
	if client.reactorManaged && h.reactor != nil {
		h.reactor.removeClient(client)
	}
	if closedStream != nil {
		closedStream.close()
	}
	h.markPresenceDirty(client.RoomID)
}

// markPresenceDirty 仅保存每个房间最新的待处理状态。因此，短时间内集中发生的
// 加入/离开事件在每个周期只会产生一次在线状态更新，而不会为每次连接事件
// 都触发一次全房间广播。
func (h *Hub) markPresenceDirty(roomID uint64) {
	h.presenceMu.Lock()
	h.presenceDirty[roomID] = struct{}{}
	h.presenceMu.Unlock()
}

func (h *Hub) takeDirtyRooms() []uint64 {
	h.presenceMu.Lock()
	roomIDs := make([]uint64, 0, len(h.presenceDirty))
	for roomID := range h.presenceDirty {
		roomIDs = append(roomIDs, roomID)
		delete(h.presenceDirty, roomID)
	}
	h.presenceMu.Unlock()
	return roomIDs
}

func (h *Hub) presenceWorker() {
	ticker := time.NewTicker(h.presencePeriod)
	defer ticker.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-ticker.C:
			for _, roomID := range h.takeDirtyRooms() {
				if h.presenceDue(roomID, time.Now()) {
					h.broadcastOnlineCount(roomID)
				} else {
					h.markPresenceDirty(roomID)
				}
			}
		}
	}
}

func (h *Hub) broadcastOnlineCount(roomID uint64) {
	h.mu.Lock()
	room, ok := h.rooms[roomID]
	if !ok {
		h.mu.Unlock()
		return
	}
	room.mu.RLock()
	h.mu.Unlock()
	onlineCount := len(room.clients)
	likeCount := room.likeCount
	room.mu.RUnlock()

	msg := model.Message{
		Type:   model.MsgTypeSystem,
		RoomID: roomID,
		Data: map[string]interface{}{
			"sub_type":     "room_state",
			"online_count": onlineCount,
			"like_count":   likeCount,
		},
	}
	// 在线状态属于可覆盖的状态更新，因此特意不放入弹幕使用的事件队列。
	h.broadcastStateToRoom(&msg)
}

func (h *Hub) handleStateUpdate(msg *Message) {
	if msg.Data == nil {
		return
	}

	subType, _ := msg.Data["sub_type"].(string)
	switch subType {
	case "like_count":
		likeCount, ok := msg.Data["like_count"].(float64)
		if !ok {
			return
		}
		h.mu.Lock()
		room, exists := h.rooms[msg.RoomID]
		if !exists {
			h.mu.Unlock()
			return
		}
		room.mu.Lock()
		h.mu.Unlock()
		room.likeCount = int64(likeCount)
		room.mu.Unlock()
		h.markPresenceDirty(msg.RoomID)
	case "room_status":
		h.broadcastControlToRoom(msg)

	}

}

func (h *Hub) broadcastStateToRoom(msg *Message) {
	h.metrics.stateBroadcasts.Add(1)
	startedAt := time.Now()
	h.metrics.broadcastMessagesTotal.Add(1)
	defer func() {
		h.metrics.broadcastDuration.observe(time.Since(startedAt))
	}()
	if h.usesReactor() {
		data, err := json.Marshal(msg)
		if err != nil {
			log.Printf("prepare websocket state broadcast failed: %v", err)
			return
		}
		h.reactor.broadcastState(msg.RoomID, encodeWSFrame(wsOpcodeText, data))
		return
	}
	frame, err := prepareMessage(msg)
	if err != nil {
		log.Printf("prepare websocket state broadcast failed: %v", err)
		return
	}
	for shard := 0; shard < fanoutShardCount; shard++ {
		h.mu.Lock()
		room, ok := h.rooms[msg.RoomID]
		if !ok {
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
		clients := room.snapshotShard(shard)
		for _, client := range clients {
			if client.replaceState(frame) == enqueueOK {
				h.metrics.deliveryEnqueuedTotal.Add(1)
			}
		}
	}
}

func (h *Hub) broadcastControlToRoom(msg *Message) {
	if h.usesReactor() {
		data, err := json.Marshal(msg)
		if err != nil {
			log.Printf("prepare websocket control broadcast failed: %v", err)
			return
		}
		raw := encodeWSFrame(wsOpcodeText, data)
		for shard := 0; shard < fanoutShardCount; shard++ {
			h.mu.Lock()
			room := h.rooms[msg.RoomID]
			if room == nil {
				h.mu.Unlock()
				return
			}
			h.mu.Unlock()
			for _, client := range room.snapshotShard(shard) {
				var res enqueueResult
				if client.reactorManaged {
					res = client.trySendReactorControl(raw)
				} else if frame, err := websocket.NewPreparedMessage(websocket.TextMessage, data); err == nil {
					res = client.trySendControl(frame)
				}
				if res == enqueueFull {
					h.metrics.controlQueueFullTotal.Add(1)
					h.requestClientClose(client, 4001, "control_queue_full")
				}
			}
		}
		return
	}
	frame, err := prepareMessage(msg)
	if err != nil {
		log.Printf("prepare websocket control broadcast failed: %v", err)
		return
	}
	for shard := 0; shard < fanoutShardCount; shard++ {
		h.mu.Lock()
		room := h.rooms[msg.RoomID]
		if room == nil {
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
		clients := room.snapshotShard(shard)
		for _, client := range clients {
			if result := client.trySendControl(frame); result == enqueueFull {
				h.metrics.controlQueueFullTotal.Add(1)
				h.requestClientClose(client, 4001, "control_queue_full")
			}
		}
	}
}

func (h *Hub) broadcastToRoom(msg *Message) {
	startedAt := time.Now()
	h.metrics.broadcastMessagesTotal.Add(1)
	defer func() {
		h.metrics.broadcastDuration.observe(time.Since(startedAt))
	}()

	frame, err := prepareMessage(msg)
	if err != nil {
		log.Printf("prepare websocket broadcast failed: %v", err)
		return
	}
	for shard := 0; shard < fanoutShardCount; shard++ {
		h.broadcastToShard(msg.RoomID, shard, frame, msg.RoomSeq, h.roomIsHot(msg.RoomID))
	}
}

func prepareMessage(value any) (*websocket.PreparedMessage, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return websocket.NewPreparedMessage(websocket.TextMessage, data)
}

func (h *Hub) broadcastToShard(
	roomID uint64,
	shard int,
	frame *websocket.PreparedMessage,
	roomSeq uint64,
	hot bool,
) {
	h.mu.Lock()
	room, ok := h.rooms[roomID]
	if !ok {
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()
	h.broadcastRoomShard(room, shard, frame, roomSeq, hot)
}
func (h *Hub) broadcastRoomShard(room *Room, shard int, frame *websocket.PreparedMessage, roomSeq uint64, hot bool) {
	if room == nil {
		return
	}
	clients := room.snapshotShard(shard)

	var enqueued uint64
	shared := wireFrame{message: frame, first: roomSeq, last: roomSeq, count: 1}
	for _, client := range clients {
		enqueued += h.enqueueWire(client, &shared, hot)
	}
	if enqueued > 0 {
		h.metrics.deliveryEnqueuedTotal.Add(enqueued)
	}
}

func (h *Hub) enqueueJSON(client *Client, value any) {
	if client != nil && client.reactorManaged {
		data, err := json.Marshal(value)
		if err != nil {
			log.Printf("prepare websocket response failed: %v", err)
			return
		}
		if result := client.trySendReactorControl(encodeWSFrame(wsOpcodeText, data)); result == enqueueFull {
			h.metrics.controlQueueFullTotal.Add(1)
			h.requestClientClose(client, 4001, "control_queue_full")
		}
		return
	}
	frame, err := prepareMessage(value)
	if err != nil {
		log.Printf("prepare websocket response failed: %v", err)
		return
	}
	if result := client.trySendControl(frame); result == enqueueFull {
		h.metrics.controlQueueFullTotal.Add(1)
		h.requestClientClose(client, 4001, "control_queue_full")
	}
}

func (h *Hub) resyncFrame(client *Client, after, latestSeq uint64) *websocket.PreparedMessage {
	frame, err := prepareMessage(map[string]any{
		"type":       "resync_required",
		"room_id":    client.RoomID,
		"reason":     "live_queue_gap",
		"after_seq":  after,
		"latest_seq": latestSeq,
		"replay_url": fmt.Sprintf("/api/v1/rooms/%d/messages/replay", client.RoomID),
	})
	if err != nil {
		log.Printf("prepare resync control message failed: %v", err)
		return nil
	}
	return frame
}

func (h *Hub) enqueueClient(
	client *Client,
	message *websocket.PreparedMessage,
	roomSeq uint64,
	hot bool,
) {
	if count := h.enqueueClientCount(client, message, roomSeq, hot); count > 0 {
		h.metrics.deliveryEnqueuedTotal.Add(count)
	}
}

// Aggregate normal delivery counters once per shard. Exceptional counters keep
// their existing per-client semantics.
func (h *Hub) enqueueClientCount(client *Client, message *websocket.PreparedMessage, roomSeq uint64, hot bool) uint64 {
	return h.enqueueWire(client, &wireFrame{message: message, first: roomSeq, last: roomSeq, count: 1}, hot)
}
func (h *Hub) enqueueWire(client *Client, f *wireFrame, hot bool) uint64 {
	var enqueued uint64
	result, dropped := client.offer(outboundFrame{message: f.message, roomSeq: f.last, wire: f}, hot, h.adaptive.queueHighWatermark)
	if dropped > 0 {
		h.metrics.droppedOldestTotal.Add(dropped)
	}
	if result == enqueuePolicyLost {
		h.metrics.controlQueueFullTotal.Add(1)
		h.requestClientClose(client, 4001, "policy_queue_full")
		return 0
	}
	switch result {
	case enqueueOK:
		enqueued = uint64(f.count)
	case enqueueClosed:
		// 注销流程已经负责清理已关闭的队列。
	case enqueueDroppedOldest, enqueueFull:
		h.metrics.queueFullTotal.Add(1)
		if result == enqueueDroppedOldest {
			enqueued = uint64(f.count)
		}
		if result == enqueueFull {
			h.metrics.droppedIncoming.Add(uint64(f.count))
		}
	}
	return enqueued
}
