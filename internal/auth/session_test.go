package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
	"live-stream/internal/dao"
	"live-stream/internal/model"
)

type sessionCountingHook struct {
	gets   atomic.Int64
	values map[string]string
}

func (h *sessionCountingHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("unexpected dial")
	}
}

func (h *sessionCountingHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "get":
			h.gets.Add(1)
			sc := cmd.(*redis.StringCmd)
			v, ok := h.values[cmd.Args()[1].(string)]
			if !ok {
				sc.SetErr(redis.Nil)
				return redis.Nil
			}
			sc.SetVal(v)
			return nil
		case "set":
			h.values[cmd.Args()[1].(string)] = cmd.Args()[2].(string)
			cmd.(*redis.StatusCmd).SetVal("OK")
			return nil
		case "del":
			delete(h.values, cmd.Args()[1].(string))
			cmd.(*redis.IntCmd).SetVal(1)
			return nil
		default:
			return errors.New("unexpected command")
		}
	}
}

func (h *sessionCountingHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestSessionLocalCacheHitsAndInvalidatesOnDelete(t *testing.T) {
	old := dao.SC
	defer func() { dao.SC = old }()

	tok := "test-session-token-123"
	sum := sha256.Sum256([]byte(tok))
	key := "session:" + hex.EncodeToString(sum[:])

	hook := &sessionCountingHook{values: map[string]string{key: "42"}}
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	client.AddHook(hook)
	defer client.Close()
	dao.SC = &model.StorageContainer{Redis: client}

	ctx := context.Background()
	uid1, err := GetSessionByToken(ctx, tok)
	if err != nil || uid1 != 42 {
		t.Fatalf("first lookup failed: uid=%d err=%v", uid1, err)
	}
	uid2, err := GetSessionByToken(ctx, tok)
	if err != nil || uid2 != 42 {
		t.Fatalf("cached lookup failed: uid=%d err=%v", uid2, err)
	}
	if hook.gets.Load() != 1 {
		t.Fatalf("expected 1 Redis GET after cache warm, got %d", hook.gets.Load())
	}

	if err := DelSession(ctx, tok); err != nil {
		t.Fatalf("DelSession failed: %v", err)
	}
	uid3, err := GetSessionByToken(ctx, tok)
	if err != nil || uid3 != 0 {
		t.Fatalf("expected deleted session uid=0, got uid=%d err=%v", uid3, err)
	}
}
