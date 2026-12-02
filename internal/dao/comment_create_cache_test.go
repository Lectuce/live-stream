package dao

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"live-stream/internal/model"
)

type commentReserveStubHook struct {
	kv map[string]string
}

func (h *commentReserveStubHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("unexpected dial")
	}
}

func (h *commentReserveStubHook) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "evalsha", "eval":
			args := cmd.Args()
			key := args[3].(string)
			payload := args[4].(string)
			c := cmd.(*redis.Cmd)
			if existing, ok := h.kv[key]; ok {
				c.SetVal([]any{int64(0), existing})
				return nil
			}
			h.kv[key] = payload
			c.SetVal([]any{int64(1), payload})
			return nil
		case "del":
			delete(h.kv, cmd.Args()[1].(string))
			cmd.(*redis.IntCmd).SetVal(1)
			return nil
		}
		return nil
	}
}

func (h *commentReserveStubHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestNextCommentIDAndReserveCommentRequest(t *testing.T) {
	id1 := NextCommentID()
	id2 := NextCommentID()
	if id1 == 0 || id2 <= id1 {
		t.Fatalf("expected strictly increasing Snowflake IDs, got %d, %d", id1, id2)
	}

	old := SC
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	hook := &commentReserveStubHook{kv: map[string]string{}}
	client.AddHook(hook)
	SC = &model.StorageContainer{Redis: client}
	t.Cleanup(func() {
		SC = old
		_ = client.Close()
	})

	c1 := model.Comment{
		ID:         id1,
		TargetType: "video",
		TargetID:   7,
		UserID:     9,
		RequestID:  "req-abc",
		Content:    "first",
		CreatedAt:  time.Now().UTC().Truncate(time.Microsecond),
	}
	res1, created1, err := ReserveCommentRequest(context.Background(), c1)
	if err != nil || !created1 || res1.ID != id1 {
		t.Fatalf("first reserve unexpected: res=%+v created=%v err=%v", res1, created1, err)
	}

	c2 := c1
	c2.ID = id2
	c2.Content = "tampered"
	res2, created2, err := ReserveCommentRequest(context.Background(), c2)
	if err != nil || created2 || res2.ID != id1 || res2.Content != "first" || res2.RequestID != "req-abc" {
		t.Fatalf("duplicate reserve unexpected: res=%+v created=%v err=%v", res2, created2, err)
	}

	ReleaseCommentRequestReservation(context.Background(), 9, "req-abc")
	res3, created3, err := ReserveCommentRequest(context.Background(), c2)
	if err != nil || !created3 || res3.ID != id2 {
		t.Fatalf("post-release reserve unexpected: res=%+v created=%v err=%v", res3, created3, err)
	}
}
