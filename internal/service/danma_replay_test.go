package service

import (
	"context"
	"encoding/json"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"net"
	"testing"

	"github.com/redis/go-redis/v9"
)

type replayStubRedisHook struct{}

func (replayStubRedisHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (replayStubRedisHook) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "zrange":
			payload, _ := json.Marshal(model.Message{
				RoomID:    10,
				RoomSeq:   25,
				MessageID: "msg-25",
				Type:      model.MsgTypeDanma,
				Content:   "cached-text",
			})
			if zcmd, ok := cmd.(*redis.ZSliceCmd); ok {
				zcmd.SetVal([]redis.Z{{Score: 20, Member: string(payload)}})
				return nil
			}
			cmd.(*redis.StringSliceCmd).SetVal([]string{string(payload)})
			return nil
		case "hmget":
			cmd.(*redis.SliceCmd).SetVal([]any{nil})
			return nil
		}
		return nil
	}
}

func (replayStubRedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestReplayDanmaHistoryRedisHitBypassesMySQLAndSlots(t *testing.T) {
	previous := dao.SC
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	client.AddHook(replayStubRedisHook{})
	// Leave SC.Db nil to prove the Redis hit path never touches MySQL, and
	// exhaust replayDatabaseSlots to prove Redis hits do not contend for MySQL slots.
	dao.SC = &model.StorageContainer{Redis: client, Db: nil}
	t.Cleanup(func() {
		dao.SC = previous
		_ = client.Close()
	})

	replaySlotsOnce.Do(func() { replayDatabaseSlots = make(chan struct{}, 2) })
	for i := 0; i < cap(replayDatabaseSlots); i++ {
		replayDatabaseSlots <- struct{}{}
	}
	t.Cleanup(func() {
		for i := 0; i < cap(replayDatabaseSlots); i++ {
			<-replayDatabaseSlots
		}
	})

	dto, err := ReplayDanmaHistory(context.Background(), 10, 20, 50)
	if err != nil {
		t.Fatalf("unexpected error on Redis hit: %v", err)
	}
	if dto.Source != "redis" || dto.NextSeq != 25 || len(dto.Items) != 1 || dto.Items[0].Content != "cached-text" {
		t.Fatalf("unexpected replay dto: %+v", dto)
	}
}
