package app

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"live-stream/internal/config"
	"live-stream/internal/dao"
	"live-stream/internal/hotrank"
	"live-stream/internal/kafka"
	"live-stream/internal/outbox"
	"live-stream/internal/service"
	"live-stream/internal/ws"
)

func (a *application) startWorkers(ctx context.Context) (<-chan struct{}, error) {
	mediaDone, err := service.StartLiveMedia(ctx)
	if err != nil {
		if os.Getenv("LIVE_MEDIA_SECRET") != "" {
			return mediaDone, fmt.Errorf("start configured live media: %w", err)
		}
		log.Printf("live media disabled: %v", err)
	}

	var workers sync.WaitGroup
	start := func(name string, run func() error) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := run(); err != nil && ctx.Err() == nil {
				log.Printf("%s exited: %v", name, err)
			}
		}()
	}
	start("hub", func() error { a.hub.Run(); return nil })
	start("like reconciler", func() error { runLikeReconciler(ctx); return nil })
	if config.GlobalConfig.Danmaku.HotRanking.Enabled {
		start("hot ranking", func() error { hotrank.New(a.hub).Run(ctx); return nil })
	}
	start("redis subscriber", func() error { return ws.StartRedisSubscriber(ctx, a.hub) })
	start("kafka persistence consumer", func() error { return kafka.StartKafkaConsumer(ctx) })
	start("comment like consumer", func() error { return kafka.StartCommentLikeConsumer(ctx) })
	start("favorite consumer", func() error { return kafka.StartFavoriteConsumer(ctx) })
	start("comment create consumer", func() error { return kafka.StartCommentCreateConsumer(ctx) })
	if a.realtimeCtrl == nil {
		a.realtimeCtrl = newRealtimeConsumerController()
	}
	a.realtimeCtrl.Start(ctx)
	if config.AIReviewSettings().Enabled {
		start("video ai review workers", func() error { service.StartVideoAIReviewWorkers(ctx); return nil })
	}
	contentDone := outbox.Start(ctx, config.GlobalConfig.Kafka.Brokers)
	done := make(chan struct{})
	go func() {
		defer close(done)
		workers.Wait()
		a.realtimeCtrl.Wait()
		<-mediaDone
		<-contentDone
	}()
	return done, nil
}

type realtimeConsumerController struct {
	mu       sync.Mutex
	parent   context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	running  bool
}

func newRealtimeConsumerController() *realtimeConsumerController {
	return &realtimeConsumerController{}
}

func (c *realtimeConsumerController) Start(parent context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.parent = parent
	c.startLocked()
}

func (c *realtimeConsumerController) startLocked() {
	if c.running || c.parent == nil || c.parent.Err() != nil {
		return
	}
	childCtx, cancel := context.WithCancel(c.parent)
	done := make(chan struct{})
	c.cancel = cancel
	c.done = done
	c.running = true
	go func() {
		defer func() {
			close(done)
			c.mu.Lock()
			if c.done == done {
				c.running = false
				c.cancel = nil
			}
			c.mu.Unlock()
		}()
		if err := kafka.StartRealtimeConsumer(childCtx); err != nil && childCtx.Err() == nil && c.parent.Err() == nil {
			log.Printf("kafka realtime consumer exited: %v", err)
		}
	}()
}

func (c *realtimeConsumerController) Pause(timeout time.Duration) error {
	c.mu.Lock()
	if !c.running {
		c.mu.Unlock()
		return nil
	}
	cancel := c.cancel
	done := c.done
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done == nil {
		return nil
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-timer.C:
		return fmt.Errorf("timed out waiting for realtime consumer to pause")
	}
}

func (c *realtimeConsumerController) Resume() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.parent == nil {
		return fmt.Errorf("realtime consumer controller is not initialized")
	}
	if c.parent.Err() != nil {
		return c.parent.Err()
	}
	c.startLocked()
	return nil
}

func (c *realtimeConsumerController) Running() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running
}

func (c *realtimeConsumerController) Wait() {
	c.mu.Lock()
	done := c.done
	c.mu.Unlock()
	if done != nil {
		<-done
	}
}

func runLikeReconciler(ctx context.Context) {
	interval := 30 * time.Second
	if seconds := config.GlobalConfig.Danmaku.Like.ReconcileIntervalSeconds; seconds > 0 {
		interval = time.Duration(seconds) * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := dao.ReconcileRoomLikeCounts(ctx, false); err != nil && ctx.Err() == nil {
				log.Printf("reconcile room like counts: %v", err)
			}
		}
	}
}
