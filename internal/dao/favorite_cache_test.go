package dao

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/redis/go-redis/v9"
	"live-stream/internal/model"
)

type favoriteStubRedisHook struct {
	store map[string]string
}

func (h *favoriteStubRedisHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return nil, errors.New("unexpected dial")
	}
}

func (h *favoriteStubRedisHook) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "evalsha", "eval":
			args := cmd.Args()
			key := args[3].(string)
			desired := args[4].(string)
			cur, ok := h.store[key]
			c := cmd.(*redis.Cmd)
			if !ok {
				c.SetVal(int64(-1))
				return nil
			}
			if cur == desired {
				c.SetVal(int64(0))
				return nil
			}
			h.store[key] = desired
			c.SetVal(int64(1))
			return nil
		case "set", "setnx":
			args := cmd.Args()
			key := args[1].(string)
			val := args[2].(string)
			c := cmd.(*redis.BoolCmd)
			if _, ok := h.store[key]; ok {
				c.SetVal(false)
				return nil
			}
			h.store[key] = val
			c.SetVal(true)
			return nil
		}
		return nil
	}
}

func (h *favoriteStubRedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestApplyFavoriteCacheWarmIdempotentAndFlip(t *testing.T) {
	old := SC
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	hook := &favoriteStubRedisHook{store: map[string]string{}}
	client.AddHook(hook)
	SC = &model.StorageContainer{Redis: client}
	t.Cleanup(func() {
		SC = old
		_ = client.Close()
	})

	warmCalls := 0
	warm := func(context.Context) (bool, error) {
		warmCalls++
		return false, nil
	}

	changed, err := ApplyFavoriteCache(context.Background(), 5, 99, true, warm)
	if err != nil || !changed || warmCalls != 1 {
		t.Fatalf("expected warm+flip on save: changed=%v warmCalls=%d err=%v", changed, warmCalls, err)
	}
	changed, err = ApplyFavoriteCache(context.Background(), 5, 99, true, warm)
	if err != nil || changed || warmCalls != 1 {
		t.Fatalf("expected duplicate PUT to short-circuit: changed=%v warmCalls=%d err=%v", changed, warmCalls, err)
	}
	changed, err = ApplyFavoriteCache(context.Background(), 5, 99, false, warm)
	if err != nil || !changed {
		t.Fatalf("expected DELETE to flip back: changed=%v err=%v", changed, err)
	}
}
