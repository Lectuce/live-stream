package dao

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
	"live-stream/internal/model"
)

type countingVideoRedisHook struct {
	gets  atomic.Int64
	value string
}

func (h *countingVideoRedisHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("unexpected dial")
	}
}

func (h *countingVideoRedisHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "get" {
			h.gets.Add(1)
			sc := cmd.(*redis.StringCmd)
			if h.value == "" {
				sc.SetErr(redis.Nil)
				return redis.Nil
			}
			sc.SetVal(h.value)
			return nil
		}
		return errors.New("unexpected redis command")
	}
}

func (h *countingVideoRedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestVideoSnapshotReadUsesLocalCacheScopedByClient(t *testing.T) {
	old := SC
	defer func() { SC = old }()

	id := "11111111-2222-3333-4444-555555555555"
	raw1, _ := json.Marshal(VideoSnapshot{Mode: "hot", Category: "tech", IDs: []uint64{10, 20}})
	h1 := &countingVideoRedisHook{value: string(raw1)}
	c1 := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	c1.AddHook(h1)
	defer c1.Close()

	SC = &model.StorageContainer{Redis: c1}
	s1, err := VideoSnapshotRead(context.Background(), id)
	if err != nil || len(s1.IDs) != 2 || s1.IDs[0] != 10 {
		t.Fatalf("first read failed: %+v err=%v", s1, err)
	}
	s2, err := VideoSnapshotRead(context.Background(), id)
	if err != nil || len(s2.IDs) != 2 || s2.IDs[1] != 20 {
		t.Fatalf("second read failed: %+v err=%v", s2, err)
	}
	if h1.gets.Load() != 1 {
		t.Fatalf("expected 1 Redis GET due to local cache, got %d", h1.gets.Load())
	}

	// Switching SC.Redis must isolate the local cache cleanly for another client/test.
	raw2, _ := json.Marshal(VideoSnapshot{Mode: "hot", Category: "tech", IDs: []uint64{99}})
	h2 := &countingVideoRedisHook{value: string(raw2)}
	c2 := redis.NewClient(&redis.Options{Addr: "127.0.0.1:2"})
	c2.AddHook(h2)
	defer c2.Close()

	SC = &model.StorageContainer{Redis: c2}
	s3, err := VideoSnapshotRead(context.Background(), id)
	if err != nil || len(s3.IDs) != 1 || s3.IDs[0] != 99 {
		t.Fatalf("client-scoped cache isolation failed: %+v err=%v", s3, err)
	}
}

func TestStatelessVideoDeliveryTokenValidation(t *testing.T) {
	ctx := context.Background()
	tok := VideoDeliveryToken(ctx, []uint64{101, 202, 303})
	if tok == "" {
		t.Fatal("expected non-empty token")
	}
	if !ValidVideoDelivery(ctx, tok, 202) {
		t.Fatal("expected video 202 to be valid")
	}
	if ValidVideoDelivery(ctx, tok, 999) {
		t.Fatal("expected unlisted video 999 to be rejected")
	}
	tampered := strings.Replace(tok, tok[len(tok)-1:], "x", 1)
	if tampered == tok {
		tampered = strings.Replace(tok, tok[len(tok)-1:], "y", 1)
	}
	if ValidVideoDelivery(ctx, tampered, 202) {
		t.Fatal("expected tampered token to be rejected")
	}
}
