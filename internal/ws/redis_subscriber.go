package ws

import (
	"context"
	"encoding/json"
	"fmt"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"log"
	"time"
)

func StartRedisSubscriber(ctx context.Context, hub *Hub) error {
	pubSub, err := dao.Subscribe(ctx, dao.DanmuChannel)
	if err != nil {
		return fmt.Errorf("subscribe redis channel: %w", err)
	}
	defer pubSub.Close()

	log.Printf("redis subscriber started, channel=%s", dao.DanmuChannel)

	messageChan := pubSub.Channel()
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

		case redisMessage, ok := <-messageChan:
			if !ok {
				return fmt.Errorf("redis subscription channel closed")
			}

			var message Message
			if err := json.Unmarshal(
				[]byte(redisMessage.Payload),
				&message,
			); err != nil {
				log.Printf(
					"unmarshal redis message failed, payload=%s, err=%v",
					redisMessage.Payload,
					err,
				)
				continue
			}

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
			hub.receiveDanma(message, batches)
		}
	}
}
