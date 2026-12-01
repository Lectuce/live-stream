package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"live-stream/internal/dao"
	"live-stream/internal/diagnostics"
	"live-stream/internal/model"
)

type roomEvent struct {
	message Message
	readAt  time.Time
	bytes   int
}

type subscriberQueue struct {
	bytes atomic.Int64
	freed chan struct{}
	limit int64
	mu    sync.Mutex
	times []time.Time
	head  int
}

func (q *subscriberQueue) push(at time.Time, oldest *atomic.Int64) {
	q.mu.Lock()
	q.times = append(q.times, at)
	oldest.Store(q.times[q.head].UnixNano())
	q.mu.Unlock()
}

func (q *subscriberQueue) pop(oldest *atomic.Int64) {
	q.mu.Lock()
	if q.head < len(q.times) {
		q.head++
	}
	q.compact(oldest)
	q.mu.Unlock()
}

func (q *subscriberQueue) removeLast(oldest *atomic.Int64) {
	q.mu.Lock()
	if len(q.times) > q.head {
		q.times = q.times[:len(q.times)-1]
	}
	q.compact(oldest)
	q.mu.Unlock()
}

func (q *subscriberQueue) compact(oldest *atomic.Int64) {
	if q.head >= len(q.times) {
		q.times = q.times[:0]
		q.head = 0
		oldest.Store(0)
		return
	}
	oldest.Store(q.times[q.head].UnixNano())
	if q.head >= 256 && q.head*2 >= len(q.times) {
		q.times = append(q.times[:0], q.times[q.head:]...)
		q.head = 0
	}
}

func StartRedisSubscriber(ctx context.Context, hub *Hub) error {
	pubSub, err := dao.Subscribe(ctx, dao.DanmuChannel)
	if err != nil {
		return fmt.Errorf("subscribe redis channel: %w", err)
	}
	defer pubSub.Close()
	queueCapacity := 0
	if hub.delivery.SubscriberDecoupling {
		queueCapacity = hub.delivery.SubscriberQueueCapacity
	}
	log.Printf("redis subscriber started, channel=%s decoupled=%t queue=%d/%d", dao.DanmuChannel, hub.delivery.SubscriberDecoupling, queueCapacity, hub.delivery.SubscriberQueueBytes)

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	events := make(chan roomEvent, queueCapacity)
	queue := &subscriberQueue{freed: make(chan struct{}, 1), limit: int64(hub.delivery.SubscriberQueueBytes)}
	readDone := make(chan error, 1)
	dispatchDone := make(chan error, 1)
	go func() { readDone <- readRoomEvents(workerCtx, pubSub.Channel(), events, queue, hub) }()
	go func() { dispatchDone <- dispatchRoomEvents(workerCtx, hub, events, queue) }()

	select {
	case readErr := <-readDone:
		// The reader closes events. Let the dispatcher drain events already
		// accepted from Redis before returning the subscription failure.
		dispatchErr := <-dispatchDone
		cancel()
		return errors.Join(readErr, dispatchErr)
	case dispatchErr := <-dispatchDone:
		// A dispatcher failure must stop the reader, which may be blocked on a
		// full handoff queue.
		cancel()
		readErr := <-readDone
		return errors.Join(dispatchErr, readErr)
	}
}

// readRoomEvents owns Redis Pub/Sub reads and decoding. Its bounded handoff can
// absorb a short fanout stall, while sustained downstream pressure still
// propagates back instead of growing memory without limit.
func readRoomEvents(ctx context.Context, messages <-chan *redis.Message, out chan<- roomEvent, queue *subscriberQueue, hub *Hub) error {
	defer close(out)
	for {
		select {
		case <-ctx.Done():
			return nil
		case redisMessage, ok := <-messages:
			if !ok {
				return fmt.Errorf("redis subscription channel closed")
			}
			readAt := time.Now()
			var message Message
			if err := json.Unmarshal([]byte(redisMessage.Payload), &message); err != nil {
				log.Printf("unmarshal redis message failed, bytes=%d err=%v", len(redisMessage.Payload), err)
				continue
			}
			if message.Type == model.MsgTypeDanma && diagnostics.ShouldTraceDanma(message.RoomID, message.MessageID) {
				diagnostics.RecordDanmaStage(message.RoomID, message.MessageID, "sub_read", readAt)
			}
			queuedAt := time.Now()
			if err := reserveSubscriberBytes(ctx, queue, hub, len(redisMessage.Payload)); err != nil {
				return err
			}
			event := roomEvent{message: message, readAt: readAt, bytes: len(redisMessage.Payload)}
			hub.metrics.subscriberQueueDepth.Add(1)
			queue.push(readAt, &hub.metrics.subscriberOldestReadAt)
			if cap(out) > 0 && len(out) == cap(out) {
				hub.metrics.subscriberQueueBlocked.Add(1)
			}
			select {
			case out <- event:
				hub.metrics.subscriberQueueWait.observe(time.Since(queuedAt))
			case <-ctx.Done():
				hub.metrics.subscriberQueueDepth.Add(-1)
				hub.metrics.subscriberQueueBytes.Add(-int64(event.bytes))
				queue.removeLast(&hub.metrics.subscriberOldestReadAt)
				releaseSubscriberBytes(queue, event.bytes)
				return nil
			}
		}
	}
}

func reserveSubscriberBytes(ctx context.Context, queue *subscriberQueue, hub *Hub, size int) error {
	if int64(size) > queue.limit {
		return fmt.Errorf("redis message size %d exceeds subscriber queue byte limit %d", size, queue.limit)
	}
	blocked := false
	for {
		current := queue.bytes.Load()
		if current+int64(size) <= queue.limit && queue.bytes.CompareAndSwap(current, current+int64(size)) {
			hub.metrics.subscriberQueueBytes.Add(int64(size))
			return nil
		}
		if !blocked {
			hub.metrics.subscriberQueueBlocked.Add(1)
			blocked = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-queue.freed:
		}
	}
}

func releaseSubscriberBytes(queue *subscriberQueue, size int) {
	queue.bytes.Add(-int64(size))
	select {
	case queue.freed <- struct{}{}:
	default:
	}
}

// dispatchRoomEvents is the sole owner of roomBatcher and its timers. This
// preserves the original room order and system-message barrier semantics.
func dispatchRoomEvents(ctx context.Context, hub *Hub, in <-chan roomEvent, queue *subscriberQueue) error {
	var batches *roomBatcher
	var fanoutDone <-chan struct{}
	var deadline, policyTick <-chan time.Time
	if hub.delivery.Batching {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		policyTick = ticker.C
		fanoutDone = hub.fanoutDone
		batches = newRoomBatcher(hub)
		batches.stop = ctx.Done()
		defer batches.close()
	}
	for {
		if batches != nil {
			deadline = batches.deadline()
		}
		select {
		case now := <-policyTick:
			for head := batches.order.Front(); head != nil; head = batches.order.Front() {
				batches.flushRoom(head.Value.(*pendingBatch).id)
			}
			hub.evaluatePolicies(now)
		case <-fanoutDone:
			batches.flushIdleRooms()
		case <-deadline:
			batches.expire(time.Now())
		case <-ctx.Done():
			return nil
		case event, ok := <-in:
			if !ok {
				return nil
			}
			hub.metrics.subscriberQueueDepth.Add(-1)
			hub.metrics.subscriberQueueBytes.Add(-int64(event.bytes))
			queue.pop(&hub.metrics.subscriberOldestReadAt)
			releaseSubscriberBytes(queue, event.bytes)
			hub.metrics.subscriberEventAge.observe(time.Since(event.readAt))
			message := event.message
			if message.Type == model.MsgTypeSystem {
				if batches != nil {
					batches.flushRoom(message.RoomID)
				}
				hub.handleStateUpdate(&message)
				continue
			}
			if message.Type == model.MsgTypeDanma && message.CreatedAt != nil {
				hub.metrics.realtimeMessageAge.observe(time.Since(*message.CreatedAt))
			}
			started := time.Now()
			traceDanma := message.Type == model.MsgTypeDanma && diagnostics.ShouldTraceDanma(message.RoomID, message.MessageID)
			if traceDanma {
				diagnostics.RecordDanmaStage(message.RoomID, message.MessageID, "hub_begin", started)
			}
			hub.receiveDanma(message, batches)
			if traceDanma {
				diagnostics.RecordDanmaStage(message.RoomID, message.MessageID, "hub_end", time.Now())
			}
		}
	}
}
