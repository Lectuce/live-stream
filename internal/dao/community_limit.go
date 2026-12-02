package dao

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type communityWindowCounter struct {
	window int64
	count  int
}

type communityLimitShard struct {
	mu      sync.Mutex
	entries map[string]communityWindowCounter
}

var communityLimiter = func() [64]communityLimitShard {
	var shards [64]communityLimitShard
	for i := range shards {
		shards[i].entries = make(map[string]communityWindowCounter, 64)
	}
	return shards
}()

func communityShardIndex(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() & 63)
}

func pruneCommunityShardLocked(s *communityLimitShard, win int64) {
	if len(s.entries) <= 2048 {
		return
	}
	for k, v := range s.entries {
		if v.window != win {
			delete(s.entries, k)
		}
	}
	if len(s.entries) > 4096 {
		s.entries = make(map[string]communityWindowCounter, 64)
	}
}

func allowLocalCommunityWrite(action string, actor uint64, ip, target string, now time.Time) bool {
	account, network, pair := CommunityLimitPolicy(action)
	win := now.Unix() / 60

	actorKey := fmt.Sprintf("u:%s:%d", action, actor)
	pairKey := fmt.Sprintf("ut:%s:%d:%s", action, actor, target)
	ipKey := fmt.Sprintf("ip:%s:%s", action, ip)

	idxActor := communityShardIndex(actorKey)
	idxIP := communityShardIndex(ipKey)

	if idxActor == idxIP {
		s := &communityLimiter[idxActor]
		s.mu.Lock()
		defer s.mu.Unlock()
		return checkAndIncrLocalCommunity(s, s, win, actorKey, pairKey, ipKey, account, network, pair)
	}
	if idxActor < idxIP {
		sa := &communityLimiter[idxActor]
		sb := &communityLimiter[idxIP]
		sa.mu.Lock()
		sb.mu.Lock()
		defer sb.mu.Unlock()
		defer sa.mu.Unlock()
		return checkAndIncrLocalCommunity(sa, sb, win, actorKey, pairKey, ipKey, account, network, pair)
	}
	sb := &communityLimiter[idxIP]
	sa := &communityLimiter[idxActor]
	sb.mu.Lock()
	sa.mu.Lock()
	defer sa.mu.Unlock()
	defer sb.mu.Unlock()
	return checkAndIncrLocalCommunity(sa, sb, win, actorKey, pairKey, ipKey, account, network, pair)
}

func getWindowCount(s *communityLimitShard, key string, win int64) int {
	v, ok := s.entries[key]
	if !ok || v.window != win {
		return 0
	}
	return v.count
}

func checkAndIncrLocalCommunity(
	actorShard, ipShard *communityLimitShard,
	win int64,
	actorKey, pairKey, ipKey string,
	accountLimit, networkLimit, pairLimit int,
) bool {
	if getWindowCount(actorShard, actorKey, win) >= accountLimit ||
		getWindowCount(ipShard, ipKey, win) >= networkLimit ||
		getWindowCount(actorShard, pairKey, win) >= pairLimit {
		return false
	}
	pruneCommunityShardLocked(actorShard, win)
	if ipShard != actorShard {
		pruneCommunityShardLocked(ipShard, win)
	}
	actorShard.entries[actorKey] = communityWindowCounter{window: win, count: getWindowCount(actorShard, actorKey, win) + 1}
	actorShard.entries[pairKey] = communityWindowCounter{window: win, count: getWindowCount(actorShard, pairKey, win) + 1}
	ipShard.entries[ipKey] = communityWindowCounter{window: win, count: getWindowCount(ipShard, ipKey, win) + 1}
	return true
}

var communityLimitScript = redis.NewScript(`
for i,key in ipairs(KEYS) do
 if tonumber(redis.call('GET',key) or '0') >= tonumber(ARGV[i]) then return 0 end
end
for _,key in ipairs(KEYS) do
 local n=redis.call('INCR',key)
 if n==1 then redis.call('EXPIRE',key,60) end
end
return 1`)

func CommunityLimitPolicy(action string) (int, int, int) {
	account := 120
	switch action {
	case "comment":
		account = 40
	case "follow":
		account = 60
	case "report":
		account = 10
	case "danmaku":
		account = 120
	}
	if value, err := strconv.Atoi(os.Getenv("COMMUNITY_LIMIT_" + strings.ToUpper(action))); err == nil && value >= 1 && value <= 10000 {
		account = value
	}
	return account, account * 5, max(1, account/2)
}

// One fixed 60-second window per account, client IP and account/target pair.
// Defaults to an in-process sharded limiter when Redis is healthy so hot writes
// skip a synchronous Lua RTT; set COMMUNITY_LIMIT_REDIS=1 for distributed enforcement.
func AllowCommunityWrite(ctx context.Context, action string, actor uint64, ip, target string) (bool, error) {
	if SC == nil || SC.Redis == nil {
		return false, errors.New("rate limiter unavailable")
	}
	if os.Getenv("COMMUNITY_LIMIT_REDIS") != "1" {
		return allowLocalCommunityWrite(action, actor, ip, target, time.Now()), nil
	}
	account, network, pair := CommunityLimitPolicy(action)
	keys := []string{fmt.Sprintf("community:rate:%s:u:%d", action, actor), fmt.Sprintf("community:rate:%s:ip:%x", action, sha256.Sum256([]byte(ip))), fmt.Sprintf("community:rate:%s:ut:%d:%x", action, actor, sha256.Sum256([]byte(target)))}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	n, err := communityLimitScript.Run(ctx, SC.Redis, keys, account, network, pair).Int()
	return n == 1, err
}
