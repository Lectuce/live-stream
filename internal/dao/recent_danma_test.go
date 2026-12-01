package dao

import (
	"context"
	"encoding/json"
	"errors"
	"live-stream/internal/model"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type stubRedisHook struct {
	onProcess  func(ctx context.Context, cmd redis.Cmder) error
	onPipeline func(ctx context.Context, cmds []redis.Cmder) error
}

func (h stubRedisHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h stubRedisHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.onProcess != nil {
			return h.onProcess(ctx, cmd)
		}
		return next(ctx, cmd)
	}
}

func (h stubRedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if h.onPipeline != nil {
			return h.onPipeline(ctx, cmds)
		}
		return next(ctx, cmds)
	}
}

func TestCacheAndPublishRecentDanmasContiguousPrefixOnFailure(t *testing.T) {
	previous := SC
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	boom := errors.New("redis write timeout")
	var capturedOps int
	client.AddHook(stubRedisHook{
		onPipeline: func(_ context.Context, cmds []redis.Cmder) error {
			capturedOps = len(cmds)
			for i, cmd := range cmds {
				if i < 2 {
					cmd.(*redis.Cmd).SetVal(int64(1))
				} else {
					cmd.SetErr(boom)
				}
			}
			return boom
		},
	})
	SC = &model.StorageContainer{Redis: client}
	t.Cleanup(func() {
		SC = previous
		_ = client.Close()
	})

	msgs := []model.Message{
		{RoomID: 7, RoomSeq: 1, MessageID: "m1", Type: model.MsgTypeDanma, Content: "a"},
		{RoomID: 7, RoomSeq: 2, MessageID: "m2", Type: model.MsgTypeDanma, Content: "b"},
		{RoomID: 7, RoomSeq: 3, MessageID: "m3", Type: model.MsgTypeDanma, Content: "c"},
	}
	published, err := CacheAndPublishRecentDanmas(context.Background(), DanmuChannel, msgs, 1000, time.Minute, time.Minute)
	if !errors.Is(err, boom) || published != 2 || capturedOps != 3 {
		t.Fatalf("published=%d ops=%d err=%v, want 2/3/boom", published, capturedOps, err)
	}
}

func TestRedactCachedHiddenDanmasAndReplaySelect(t *testing.T) {
	previous := SC
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	hiddenAt := time.Unix(1700000000, 123).UTC()
	payload1, _ := json.Marshal(model.Message{RoomID: 7, RoomSeq: 10, MessageID: "m10", Type: model.MsgTypeDanma, Content: "bad"})
	payload2, _ := json.Marshal(model.Message{RoomID: 7, RoomSeq: 11, MessageID: "m11", Type: model.MsgTypeDanma, Content: "ok"})

	client.AddHook(stubRedisHook{
		onProcess: func(_ context.Context, cmd redis.Cmder) error {
			switch cmd.Name() {
			case "zrange":
				if zcmd, ok := cmd.(*redis.ZSliceCmd); ok {
					zcmd.SetVal([]redis.Z{{Score: 5, Member: string(payload1)}})
					return nil
				}
				scmd := cmd.(*redis.StringSliceCmd)
				scmd.SetVal([]string{string(payload1), string(payload2)})
				return nil
			case "hmget":
				cmd.(*redis.SliceCmd).SetVal([]any{"1700000000000000123", nil})
				return nil
			}
			return nil
		},
	})
	SC = &model.StorageContainer{Redis: client}
	t.Cleanup(func() {
		SC = previous
		_ = client.Close()
	})

	items, covered, err := SelectRecentDanmasAfterSeq(context.Background(), 7, 9, 10)
	if err != nil || !covered || len(items) != 2 {
		t.Fatalf("items=%d covered=%v err=%v", len(items), covered, err)
	}
	if err := RedactCachedHiddenDanmas(context.Background(), 7, items); err != nil {
		t.Fatal(err)
	}
	if items[0].Content != "该弹幕已被隐藏" || items[0].HiddenAt == nil || !items[0].HiddenAt.Equal(hiddenAt) {
		t.Fatalf("expected hidden danma to be redacted, got %+v", items[0])
	}
	if items[1].Content != "ok" || items[1].HiddenAt != nil {
		t.Fatalf("expected visible danma unchanged, got %+v", items[1])
	}
}
