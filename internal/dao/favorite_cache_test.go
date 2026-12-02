package dao

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/redis/go-redis/v9"
	"live-stream/internal/model"
)

type favoriteFolderStubRedisHook struct {
	hashes map[string]map[string]string
}

func (h *favoriteFolderStubRedisHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return nil, errors.New("unexpected dial")
	}
}

func (h *favoriteFolderStubRedisHook) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "evalsha", "eval":
			args := cmd.Args()
			key := args[3].(string)
			field := args[4].(string)
			desired := args[5].(string)
			m := h.hashes[key]
			c := cmd.(*redis.Cmd)
			if m == nil || m[favoriteLoadedField] == "" {
				c.SetVal(int64(-1))
				return nil
			}
			_, exists := m[field]
			if desired == "1" {
				if exists {
					c.SetVal(int64(0))
					return nil
				}
				m[field] = "1"
				c.SetVal(int64(1))
				return nil
			}
			if !exists {
				c.SetVal(int64(0))
				return nil
			}
			delete(m, field)
			c.SetVal(int64(1))
			return nil
		case "hexists":
			args := cmd.Args()
			key := args[1].(string)
			field := args[2].(string)
			m := h.hashes[key]
			c := cmd.(*redis.BoolCmd)
			c.SetVal(m != nil && m[field] != "")
			return nil
		case "hset":
			args := cmd.Args()
			key := args[1].(string)
			if h.hashes[key] == nil {
				h.hashes[key] = map[string]string{}
			}
			for i := 2; i+1 < len(args); i += 2 {
				h.hashes[key][args[i].(string)] = args[i+1].(string)
			}
			cmd.(*redis.IntCmd).SetVal(1)
			return nil
		case "del":
			delete(h.hashes, cmd.Args()[1].(string))
			cmd.(*redis.IntCmd).SetVal(1)
			return nil
		}
		return nil
	}
}

func (h *favoriteFolderStubRedisHook) ProcessPipelineHook(_ redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		hook := h.ProcessHook(nil)
		for _, c := range cmds {
			if err := hook(ctx, c); err != nil {
				return err
			}
		}
		return nil
	}
}

func TestApplyFavoriteCacheWarmIdempotentAndFlip(t *testing.T) {
	old := SC
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	hook := &favoriteFolderStubRedisHook{hashes: map[string]map[string]string{}}
	client.AddHook(hook)
	SC = &model.StorageContainer{Redis: client}
	t.Cleanup(func() {
		SC = old
		_ = client.Close()
	})

	warmCalls := 0
	warmFolder := func(context.Context) ([]uint64, error) {
		warmCalls++
		return []uint64{77}, nil
	}

	// Video 99 is not in preloaded folder (77 is): warm once, then flip 99 -> saved.
	changed, err := ApplyFavoriteCache(context.Background(), 5, 99, true, warmFolder)
	if err != nil || !changed || warmCalls != 1 {
		t.Fatalf("expected warm+flip on save: changed=%v warmCalls=%d err=%v", changed, warmCalls, err)
	}
	// Preloaded video 77 saving again should short-circuit without touching warmFolder.
	changed, err = ApplyFavoriteCache(context.Background(), 5, 77, true, warmFolder)
	if err != nil || changed || warmCalls != 1 {
		t.Fatalf("expected preloaded video 77 PUT to short-circuit: changed=%v warmCalls=%d err=%v", changed, warmCalls, err)
	}
	// Duplicate PUT on 99 short-circuits.
	changed, err = ApplyFavoriteCache(context.Background(), 5, 99, true, warmFolder)
	if err != nil || changed || warmCalls != 1 {
		t.Fatalf("expected duplicate PUT to short-circuit: changed=%v warmCalls=%d err=%v", changed, warmCalls, err)
	}
	// Removing preloaded 77 flips and does not re-warm.
	changed, err = ApplyFavoriteCache(context.Background(), 5, 77, false, warmFolder)
	if err != nil || !changed || warmCalls != 1 {
		t.Fatalf("expected DELETE on 77 to flip: changed=%v warmCalls=%d err=%v", changed, warmCalls, err)
	}
}
