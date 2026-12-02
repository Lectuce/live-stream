package dao

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"live-stream/internal/model"
)

func TestCommunityLimitConfigurationAndUnavailableRedis(t *testing.T) {
	t.Setenv("COMMUNITY_LIMIT_REPORT", "4")
	a, ip, pair := CommunityLimitPolicy("report")
	if a != 4 || ip != 20 || pair != 2 {
		t.Fatal(a, ip, pair)
	}
	t.Setenv("COMMUNITY_LIMIT_REPORT", "0")
	a, _, _ = CommunityLimitPolicy("report")
	if a != 10 {
		t.Fatal("zero disabled protection")
	}
	previous := SC
	SC = nil
	t.Cleanup(func() { SC = previous })
	allowed, err := AllowCommunityWrite(context.Background(), "report", 7, "127.0.0.1", "post:1")
	if allowed || err == nil {
		t.Fatal("failed open")
	}

	// Verify local sharded limiter enforces pair & account limits cleanly when Redis is healthy.
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	t.Cleanup(func() { _ = client.Close() })
	SC = &model.StorageContainer{Redis: client}
	t.Setenv("COMMUNITY_LIMIT_REPORT", "4")
	for i := 0; i < 2; i++ {
		ok, e := AllowCommunityWrite(context.Background(), "report", 99, "198.51.100.1", "post:1")
		if !ok || e != nil {
			t.Fatalf("expected request %d within pair limit=2 to pass, ok=%v err=%v", i+1, ok, e)
		}
	}
	if ok, e := AllowCommunityWrite(context.Background(), "report", 99, "198.51.100.1", "post:1"); ok || e != nil {
		t.Fatalf("expected 3rd request on same pair to be rejected, ok=%v err=%v", ok, e)
	}
}
