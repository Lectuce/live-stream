package ws

import (
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"
)

var broadcastDurationBounds = [...]time.Duration{
	100 * time.Microsecond,
	500 * time.Microsecond,
	time.Millisecond,
	5 * time.Millisecond,
	10 * time.Millisecond,
	50 * time.Millisecond,
	100 * time.Millisecond,
	500 * time.Millisecond,
	time.Second,
	2 * time.Second,
	5 * time.Second,
}

type durationHistogram struct {
	count    atomic.Uint64
	sumNanos atomic.Uint64
	maxNanos atomic.Uint64
	buckets  [len(broadcastDurationBounds) + 1]atomic.Uint64
}

func (h *durationHistogram) observe(duration time.Duration) {
	if duration < 0 {
		return
	}
	h.count.Add(1)
	h.sumNanos.Add(uint64(duration))
	for {
		previous := h.maxNanos.Load()
		if uint64(duration) <= previous || h.maxNanos.CompareAndSwap(previous, uint64(duration)) {
			break
		}
	}
	for i, upperBound := range broadcastDurationBounds {
		if duration <= upperBound {
			h.buckets[i].Add(1)
			return
		}
	}
	h.buckets[len(h.buckets)-1].Add(1)
}

type hubMetrics struct {
	interruptedMessages                                                    atomic.Uint64
	lateBatch                                                              atomic.Uint64
	batchSizes                                                             [5]atomic.Uint64
	batchCount, batchedMessages, batchBytes, lateMessages, droppedIncoming atomic.Uint64
	batchWait                                                              durationHistogram
	writeCycleDuration                                                     durationHistogram
	writeDeadlineDuration                                                  durationHistogram
	snapshotRebuilds                                                       atomic.Uint64
	enqueueWait                                                            durationHistogram
	closeQueued                                                            atomic.Uint64
	closeOverflow                                                          atomic.Uint64
	stateBroadcasts                                                        atomic.Uint64
	dispatchWait                                                           durationHistogram
	connections                                                            atomic.Int64
	broadcastMessagesTotal                                                 atomic.Uint64
	deliveryEnqueuedTotal                                                  atomic.Uint64
	queueFullTotal                                                         atomic.Uint64
	droppedOldestTotal                                                     atomic.Uint64
	sampledMessagesTotal                                                   atomic.Uint64
	controlQueueFullTotal                                                  atomic.Uint64
	resyncRequiredTotal                                                    atomic.Uint64
	slowClientDisconnectTotal                                              atomic.Uint64
	writeErrorsTotal                                                       atomic.Uint64
	writeTimeoutErrors, writeResetErrors, writePeerClosedErrors            atomic.Uint64
	writeOtherErrors, writeDataErrors, writeControlErrors                  atomic.Uint64
	subscriberQueueDepth, subscriberQueueBytes                             atomic.Int64
	subscriberOldestReadAt                                                 atomic.Int64
	subscriberQueueWait, subscriberEventAge                                durationHistogram
	subscriberQueueBlocked                                                 atomic.Uint64
	writerReadyWait                                                        durationHistogram
	writerReadyOverflow                                                    atomic.Uint64
	writerActive                                                           atomic.Int64
	closedClientsTotal                                                     atomic.Uint64
	ackTotal                                                               atomic.Uint64
	broadcastDuration                                                      durationHistogram
	fanoutShardDuration                                                    durationHistogram
	realtimeMessageAge                                                     durationHistogram
	clientQueueWaitDuration                                                durationHistogram
	socketWriteDuration                                                    durationHistogram
}

type durationHistogramSnapshot struct {
	Count          uint64            `json:"count"`
	SumNanoseconds uint64            `json:"sum_nanoseconds"`
	MaxNanoseconds uint64            `json:"max_nanoseconds"`
	Buckets        map[string]uint64 `json:"buckets"`
}

type MetricsSnapshot struct {
	InterruptedMessages       uint64                    `json:"ws_interrupted_fanout_messages_total"`
	LateBatch                 uint64                    `json:"ws_batch_window_overrun_total"`
	BatchSizes                [5]uint64                 `json:"ws_batch_size_2_4_8_16_more"`
	QueueBytes                int64                     `json:"ws_pending_data_bytes"`
	QueueMessages             int64                     `json:"ws_pending_data_messages"`
	V2                        int64                     `json:"ws_v2_connections"`
	BatchCount                uint64                    `json:"ws_batches_total"`
	BatchedMessages           uint64                    `json:"ws_batched_messages_total"`
	BatchBytes                uint64                    `json:"ws_batch_raw_bytes_total"`
	LateMessages              uint64                    `json:"ws_late_dequeued_messages_total"`
	DroppedIncoming           uint64                    `json:"ws_dropped_incoming_total"`
	WriterReadyWait           durationHistogramSnapshot `json:"ws_writer_ready_wait_duration"`
	ExpiredMessages           uint64                    `json:"ws_expired_messages_total"` // Historical field for age-based discards; late frames are delivered.
	BatchWait                 durationHistogramSnapshot `json:"ws_batch_collect_duration"`
	WriteCycleDuration        durationHistogramSnapshot `json:"ws_write_cycle_duration"`
	WriteDeadlineDuration     durationHistogramSnapshot `json:"ws_write_deadline_duration"`
	SnapshotRebuilds          uint64                    `json:"ws_snapshot_rebuild_total"`
	EnqueueWait               durationHistogramSnapshot `json:"ws_fanout_enqueue_wait_duration"`
	WorkerQueueDepth          []int                     `json:"ws_worker_queue_depth"`
	CloseQueued               uint64                    `json:"ws_close_queued_total"`
	CloseOverflow             uint64                    `json:"ws_close_overflow_total"`
	StateBroadcasts           uint64                    `json:"ws_state_broadcast_total"`
	DispatchWait              durationHistogramSnapshot `json:"ws_fanout_dispatch_wait_duration"`
	Connections               int64                     `json:"ws_connections"`
	BroadcastMessagesTotal    uint64                    `json:"ws_broadcast_messages_total"`
	DeliveryEnqueuedTotal     uint64                    `json:"ws_delivery_enqueued_total"`
	QueueFullTotal            uint64                    `json:"ws_queue_full_total"`
	DroppedOldestTotal        uint64                    `json:"ws_dropped_oldest_total"`
	SampledMessagesTotal      uint64                    `json:"ws_sampled_messages_total"`
	HotRooms                  int                       `json:"ws_hot_rooms"`
	HotRoomPolicies           []RoomPolicyMetric        `json:"ws_hot_room_policies"`
	ControlQueueFullTotal     uint64                    `json:"ws_control_queue_full_total"`
	ResyncRequiredTotal       uint64                    `json:"ws_resync_required_total"`
	SlowClientDisconnectTotal uint64                    `json:"ws_slow_client_disconnect_total"`
	WriteErrorsTotal          uint64                    `json:"ws_write_errors_total"`
	WriteTimeoutErrors        uint64                    `json:"ws_write_timeout_errors_total"`
	WriteResetErrors          uint64                    `json:"ws_write_reset_errors_total"`
	WritePeerClosedErrors     uint64                    `json:"ws_write_peer_closed_errors_total"`
	WriteOtherErrors          uint64                    `json:"ws_write_other_errors_total"`
	WriteDataErrors           uint64                    `json:"ws_write_data_errors_total"`
	WriteControlErrors        uint64                    `json:"ws_write_control_errors_total"`
	SubscriberQueueDepth      int64                     `json:"ws_subscriber_queue_depth"`
	SubscriberQueueBytes      int64                     `json:"ws_subscriber_queue_bytes"`
	SubscriberQueueWait       durationHistogramSnapshot `json:"ws_subscriber_queue_wait_duration"`
	SubscriberEventAge        durationHistogramSnapshot `json:"ws_subscriber_event_age"`
	SubscriberQueueBlocked    uint64                    `json:"ws_subscriber_queue_blocked_total"`
	SubscriberOldestAgeNanos  int64                     `json:"ws_subscriber_oldest_age_nanoseconds"`
	WriterReadyDepth          int                       `json:"ws_writer_ready_depth"`
	WriterReadyCapacity       int                       `json:"ws_writer_ready_capacity"`
	WriterWorkers             int                       `json:"ws_writer_workers"`
	WriterActive              int64                     `json:"ws_writer_active"`
	WriterReadyOverflow       uint64                    `json:"ws_writer_ready_overflow_total"`
	ClosedClientsTotal        uint64                    `json:"ws_closed_clients_total"`
	AckTotal                  uint64                    `json:"ws_ack_total"`
	BroadcastDuration         durationHistogramSnapshot `json:"ws_broadcast_duration"`
	FanoutShardDuration       durationHistogramSnapshot `json:"ws_fanout_shard_duration"`
	RealtimeMessageAge        durationHistogramSnapshot `json:"ws_realtime_message_age"`
	ClientQueueWaitDuration   durationHistogramSnapshot `json:"ws_client_queue_wait_duration"`
	SocketWriteDuration       durationHistogramSnapshot `json:"ws_socket_write_duration"`
	ClientQueueDepth          int64                     `json:"ws_client_queue_depth"`
}

func (h *Hub) MetricsSnapshot() MetricsSnapshot {
	broadcastHistogram := snapshotDurationHistogram(&h.metrics.broadcastDuration)
	fanoutHistogram := snapshotDurationHistogram(&h.metrics.fanoutShardDuration)
	realtimeAgeHistogram := snapshotDurationHistogram(&h.metrics.realtimeMessageAge)
	clientQueueWaitHistogram := snapshotDurationHistogram(&h.metrics.clientQueueWaitDuration)
	socketWriteHistogram := snapshotDurationHistogram(&h.metrics.socketWriteDuration)

	hotRoomPolicies := h.hotRoomPolicies()
	depth := make([]int, len(h.broadcastQueues))
	for i, q := range h.broadcastQueues {
		depth[i] = len(q)
	}
	depthTotal, queueBytes, queueMessages, v2 := h.queueSnapshot()
	var sizes [5]uint64
	for i := range sizes {
		sizes[i] = h.metrics.batchSizes[i].Load()
	}
	subscriberOldestAge := int64(0)
	if readAt := h.metrics.subscriberOldestReadAt.Load(); readAt > 0 {
		subscriberOldestAge = max(0, time.Now().UnixNano()-readAt)
	}
	return MetricsSnapshot{
		InterruptedMessages:   h.metrics.interruptedMessages.Load(),
		LateBatch:             h.metrics.lateBatch.Load(),
		BatchSizes:            sizes,
		QueueBytes:            queueBytes,
		QueueMessages:         queueMessages,
		V2:                    v2,
		BatchCount:            h.metrics.batchCount.Load(),
		BatchedMessages:       h.metrics.batchedMessages.Load(),
		BatchBytes:            h.metrics.batchBytes.Load(),
		LateMessages:          h.metrics.lateMessages.Load(),
		DroppedIncoming:       h.metrics.droppedIncoming.Load(),
		WriterReadyWait:       snapshotDurationHistogram(&h.metrics.writerReadyWait),
		BatchWait:             snapshotDurationHistogram(&h.metrics.batchWait),
		WriteCycleDuration:    snapshotDurationHistogram(&h.metrics.writeCycleDuration),
		WriteDeadlineDuration: snapshotDurationHistogram(&h.metrics.writeDeadlineDuration),
		SnapshotRebuilds:      h.metrics.snapshotRebuilds.Load(),
		EnqueueWait:           snapshotDurationHistogram(&h.metrics.enqueueWait),
		WorkerQueueDepth:      depth, CloseQueued: h.metrics.closeQueued.Load(), CloseOverflow: h.metrics.closeOverflow.Load(), StateBroadcasts: h.metrics.stateBroadcasts.Load(),
		DispatchWait:              snapshotDurationHistogram(&h.metrics.dispatchWait),
		Connections:               h.metrics.connections.Load(),
		BroadcastMessagesTotal:    h.metrics.broadcastMessagesTotal.Load(),
		DeliveryEnqueuedTotal:     h.metrics.deliveryEnqueuedTotal.Load(),
		QueueFullTotal:            h.metrics.queueFullTotal.Load(),
		DroppedOldestTotal:        h.metrics.droppedOldestTotal.Load(),
		SampledMessagesTotal:      h.metrics.sampledMessagesTotal.Load(),
		HotRooms:                  len(hotRoomPolicies),
		HotRoomPolicies:           hotRoomPolicies,
		ControlQueueFullTotal:     h.metrics.controlQueueFullTotal.Load(),
		ResyncRequiredTotal:       h.metrics.resyncRequiredTotal.Load(),
		SlowClientDisconnectTotal: h.metrics.slowClientDisconnectTotal.Load(),
		WriteErrorsTotal:          h.metrics.writeErrorsTotal.Load(),
		WriteTimeoutErrors:        h.metrics.writeTimeoutErrors.Load(),
		WriteResetErrors:          h.metrics.writeResetErrors.Load(),
		WritePeerClosedErrors:     h.metrics.writePeerClosedErrors.Load(),
		WriteOtherErrors:          h.metrics.writeOtherErrors.Load(),
		WriteDataErrors:           h.metrics.writeDataErrors.Load(),
		WriteControlErrors:        h.metrics.writeControlErrors.Load(),
		SubscriberQueueDepth:      h.metrics.subscriberQueueDepth.Load(),
		SubscriberQueueBytes:      h.metrics.subscriberQueueBytes.Load(),
		SubscriberQueueWait:       snapshotDurationHistogram(&h.metrics.subscriberQueueWait),
		SubscriberEventAge:        snapshotDurationHistogram(&h.metrics.subscriberEventAge),
		SubscriberQueueBlocked:    h.metrics.subscriberQueueBlocked.Load(),
		SubscriberOldestAgeNanos:  subscriberOldestAge,
		WriterReadyDepth:          len(h.writerReady),
		WriterReadyCapacity:       cap(h.writerReady),
		WriterWorkers:             h.writerWorkers,
		WriterActive:              h.metrics.writerActive.Load(),
		WriterReadyOverflow:       h.metrics.writerReadyOverflow.Load(),
		ClosedClientsTotal:        h.metrics.closedClientsTotal.Load(),
		AckTotal:                  h.metrics.ackTotal.Load(),
		BroadcastDuration:         broadcastHistogram,
		FanoutShardDuration:       fanoutHistogram,
		RealtimeMessageAge:        realtimeAgeHistogram,
		ClientQueueWaitDuration:   clientQueueWaitHistogram,
		SocketWriteDuration:       socketWriteHistogram,
		ClientQueueDepth:          depthTotal,
	}
}

type RoomPolicyMetric struct {
	RoomID       uint64  `json:"room_id"`
	Connections  int     `json:"connections"`
	SourceQPS    float64 `json:"source_qps"`
	FanoutQPS    float64 `json:"fanout_qps"`
	SampleStride int     `json:"sample_stride"`
}

func (h *Hub) hotRoomPolicies() []RoomPolicyMetric {
	type roomEntry struct {
		id   uint64
		room *Room
	}
	h.mu.Lock()
	rooms := make([]roomEntry, 0, len(h.rooms))
	for roomID, room := range h.rooms {
		rooms = append(rooms, roomEntry{id: roomID, room: room})
	}
	h.mu.Unlock()

	policies := make([]RoomPolicyMetric, 0)
	for _, entry := range rooms {
		entry.room.mu.RLock()
		if entry.room.policy.hot || len(entry.room.clients) >= h.adaptive.hotOnlineThreshold {
			policies = append(policies, RoomPolicyMetric{
				RoomID:       entry.id,
				Connections:  len(entry.room.clients),
				SourceQPS:    entry.room.policy.sourceQPS,
				FanoutQPS:    entry.room.policy.fanoutQPS,
				SampleStride: entry.room.policy.sampleStride,
			})
		}
		entry.room.mu.RUnlock()
	}
	return policies
}

func snapshotDurationHistogram(histogram *durationHistogram) durationHistogramSnapshot {
	buckets := make(map[string]uint64, len(broadcastDurationBounds)+1)
	var cumulative uint64
	for i, upperBound := range broadcastDurationBounds {
		cumulative += histogram.buckets[i].Load()
		buckets[strconv.FormatInt(upperBound.Microseconds(), 10)+"us"] = cumulative
	}
	cumulative += histogram.buckets[len(broadcastDurationBounds)].Load()
	buckets["+Inf"] = cumulative
	return durationHistogramSnapshot{
		Count:          histogram.count.Load(),
		SumNanoseconds: histogram.sumNanos.Load(),
		MaxNanoseconds: histogram.maxNanos.Load(),
		Buckets:        buckets,
	}
}

func (h *Hub) queueSnapshot() (depth, bytes, messages, v2 int64) {
	h.mu.Lock()
	rooms := make([]*Room, 0, len(h.rooms))
	for _, room := range h.rooms {
		rooms = append(rooms, room)
	}
	h.mu.Unlock()

	for _, room := range rooms {
		room.mu.RLock()
		stream := room.stream
		for client := range room.clients {
			bytes += client.queuedBytes.Load()
			messages += client.queuedMessages.Load()
			if client.batchCapable {
				v2++
			}
			depth += int64(len(client.send) + len(client.control) + len(client.state))
		}
		room.mu.RUnlock()
		if stream != nil {
			pendingMessages, pendingBytes := stream.pendingStats()
			messages += pendingMessages
			bytes += pendingBytes
		}
	}
	return depth, bytes, messages, v2
}

func (h *Hub) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json; charset=utf-8")
		if err := json.NewEncoder(writer).Encode(h.MetricsSnapshot()); err != nil {
			log.Printf("encode websocket metrics failed: %v", err)
		}
	})
}

func (h *Hub) metricsWorker() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-ticker.C:
			metrics := h.MetricsSnapshot()
			log.Printf(
				"ws metrics connections=%d hot_rooms=%d sampled_total=%d queue_full_total=%d dropped_oldest_total=%d control_queue_full_total=%d resync_required_total=%d slow_disconnect_total=%d write_errors_total=%d closed_clients_total=%d ack_total=%d client_queue_depth=%d writer_ready=%d writer_active=%d writer_overflow=%d",
				metrics.Connections,
				metrics.HotRooms,
				metrics.SampledMessagesTotal,
				metrics.QueueFullTotal,
				metrics.DroppedOldestTotal,
				metrics.ControlQueueFullTotal,
				metrics.ResyncRequiredTotal,
				metrics.SlowClientDisconnectTotal,
				metrics.WriteErrorsTotal,
				metrics.ClosedClientsTotal,
				metrics.AckTotal,
				metrics.ClientQueueDepth,
				metrics.WriterReadyDepth,
				metrics.WriterActive,
				metrics.WriterReadyOverflow,
			)
		}
	}
}
