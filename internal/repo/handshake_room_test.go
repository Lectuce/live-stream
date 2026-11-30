package repo

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"live-stream/internal/model"
)

func TestHandshakeLookupCoalescesAndSurvivesFirstCancellation(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	c := newRoomLookupCache(func(ctx context.Context, id uint64) (*model.Room, error) {
		calls.Add(1)
		close(entered)
		select {
		case <-release:
			return &model.Room{RoomID: id, Status: 1}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := c.get(ctx, 7); done <- err }()
	<-entered
	cancel()
	if !errors.Is(<-done, context.Canceled) {
		t.Fatal("first waiter did not cancel")
	}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := c.get(context.Background(), 7)
			if err != nil || r.Status != 1 {
				t.Errorf("lookup: %+v %v", r, err)
			}
		}()
	}
	close(release)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("database calls=%d", calls.Load())
	}
}

func TestHandshakeInvalidationRejectsOldInflightResult(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	c := newRoomLookupCache(func(ctx context.Context, id uint64) (*model.Room, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
			return &model.Room{RoomID: id, Status: 1}, nil
		}
		return &model.Room{RoomID: id, Status: 0}, nil
	})
	old := make(chan HandshakeRoom, 1)
	go func() {
		r, err := c.get(context.Background(), 9)
		if err != nil {
			t.Error(err)
		}
		old <- r
	}()
	<-entered
	c.invalidate(9)
	r, err := c.get(context.Background(), 9)
	if err != nil || r.Status != 0 {
		t.Fatalf("fresh lookup: %+v %v", r, err)
	}
	close(release)
	if r := <-old; r.Status != 0 {
		t.Fatal("old inflight result resurrected live status")
	}
	r, _ = c.get(context.Background(), 9)
	if r.Status != 0 || calls.Load() != 2 {
		t.Fatal("invalid result cached")
	}
}

func TestHandshakeFailuresNotCachedAndTTLExpires(t *testing.T) {
	var calls int
	now := time.Now()
	c := newRoomLookupCache(func(context.Context, uint64) (*model.Room, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("temporary database failure")
		}
		return &model.Room{Status: 1}, nil
	})
	c.now = func() time.Time { return now }
	if _, err := c.get(context.Background(), 1); err == nil {
		t.Fatal("error swallowed")
	}
	if _, err := c.get(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	_, _ = c.get(context.Background(), 1)
	if calls != 2 {
		t.Fatal("cached failure or cache miss")
	}
	now = now.Add(2 * time.Second)
	_, _ = c.get(context.Background(), 1)
	if calls != 3 {
		t.Fatal("cache did not expire")
	}
}

func TestHandshakeCapacityAndSharedDeadline(t *testing.T) {
	entered := make(chan struct{})
	c := newRoomLookupCache(func(ctx context.Context, id uint64) (*model.Room, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	c.limit = 1
	c.timeout = 20 * time.Millisecond
	done := make(chan error, 1)
	go func() { _, err := c.get(context.Background(), 1); done <- err }()
	<-entered
	if _, err := c.get(context.Background(), 2); !errors.Is(err, ErrRoomLookupBusy) {
		t.Fatalf("capacity: %v", err)
	}
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shared deadline: %v", err)
	}
}
