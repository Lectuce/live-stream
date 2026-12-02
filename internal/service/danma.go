package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"live-stream/internal/config"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"live-stream/internal/repo"
	"log"
	"sync"
	"time"
)

const defaultDanmakuHistoryMaxItems = 500

func DanmakuHistoryMaxItems() int {
	if config.GlobalConfig != nil && config.GlobalConfig.Danmaku.History.MaxItems > 0 {
		return config.GlobalConfig.Danmaku.History.MaxItems
	}
	return defaultDanmakuHistoryMaxItems
}

func GetDanmaHistory(ctx context.Context, roomID uint64, cursor uint64, limit int) (*model.MessageCursorDTO, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}

	floorID, err := repo.SelectRoomHistoryFloorID(ctx, roomID, DanmakuHistoryMaxItems())
	if err != nil {
		log.Printf("get danmas history floor failed: %v", err)
		return nil, err
	}
	if cursor > 0 && floorID > 0 && cursor <= floorID {
		return &model.MessageCursorDTO{
			Items:      []model.Danma{},
			NextCursor: 0,
			HasMore:    false,
		}, nil
	}

	danmas, err := repo.SelectMessageByCursor(ctx, roomID, cursor, limit+1, floorID)
	if err != nil {
		log.Printf("get danmas history failed: %v", err)
		return nil, err
	}
	hasMore := len(danmas) > limit
	if hasMore {
		danmas = danmas[:limit]
	}

	var nextCursor uint64
	if hasMore && len(danmas) > 0 {
		nextCursor = danmas[len(danmas)-1].ID
	}
	if err := repo.RedactHiddenDanmas(ctx, danmas); err != nil {
		return nil, err
	}
	return &model.MessageCursorDTO{
		Items:      danmas,
		NextCursor: nextCursor,
		HasMore:    hasMore,
	}, nil
}

var replayDatabaseSlots chan struct{}
var replaySlotsOnce sync.Once
var ErrReplayBusy = errors.New("replay database busy")
var ErrReplayRateLimited = errors.New("replay rate limited")

type cachedReplayEntry struct {
	dto     *model.MessageReplayDTO
	rawJSON []byte
}

var replayPageCache = newTTLPageCache(3*time.Second, 1024, func(v cachedReplayEntry) cachedReplayEntry {
	if v.dto == nil {
		return v
	}
	cp := *v.dto
	return cachedReplayEntry{
		dto:     &cp,
		rawJSON: v.rawJSON,
	}
})

func buildReplayDTO(messages []model.Danma, afterSeq uint64, hasMore bool, source string) *model.MessageReplayDTO {
	nextSeq := afterSeq
	if len(messages) > 0 {
		nextSeq = messages[len(messages)-1].RoomSeq
	}
	return &model.MessageReplayDTO{
		Items:   messages,
		NextSeq: nextSeq,
		HasMore: hasMore,
		Source:  source,
	}
}

func loadReplayDanmaHistory(ctx context.Context, roomID, afterSeq uint64, limit int) (*model.MessageReplayDTO, error) {
	messages, covered, cacheErr := dao.SelectRecentDanmasAfterSeq(ctx, roomID, afterSeq, limit+1)
	if cacheErr != nil {
		log.Printf("read recent danmaku cache failed, fallback to mysql: %v", cacheErr)
	}
	var cachedHasMore bool
	if cacheErr == nil && covered {
		cachedHasMore = len(messages) > limit
		if cachedHasMore {
			messages = messages[:limit]
		}
		if redactErr := dao.RedactCachedHiddenDanmas(ctx, roomID, messages); redactErr == nil {
			return buildReplayDTO(messages, afterSeq, cachedHasMore, "redis"), nil
		} else {
			log.Printf("redact cached danmaku failed, fallback to mysql: %v", redactErr)
		}
	}

	// Only fall back to the bounded MySQL permit when Redis cannot cover or redact the page.
	replaySlotsOnce.Do(func() { replayDatabaseSlots = make(chan struct{}, config.ReplaySettings().MaxMysqlInflight) })
	select {
	case replayDatabaseSlots <- struct{}{}:
		defer func() { <-replayDatabaseSlots }()
	default:
		return nil, ErrReplayBusy
	}

	source := "redis"
	hasMore := cachedHasMore
	if cacheErr != nil || !covered {
		var err error
		messages, err = repo.SelectMessagesAfterSeq(ctx, roomID, afterSeq, limit+1)
		if err != nil {
			return nil, err
		}
		source = "mysql"
		hasMore = len(messages) > limit
		if hasMore {
			messages = messages[:limit]
		}
	}
	if err := repo.RedactHiddenDanmas(ctx, messages); err != nil {
		return nil, err
	}
	return buildReplayDTO(messages, afterSeq, hasMore, source), nil
}

func ReplayDanmaHistory(ctx context.Context, roomID, afterSeq uint64, limit int) (*model.MessageReplayDTO, error) {
	_, dto, err := GetOrLoadReplayResponse(ctx, roomID, afterSeq, limit, nil)
	return dto, err
}

// GetOrLoadReplayResponse serves replay pages from a short-TTL singleflight cache
// keyed by (roomID, afterSeq, limit, roomEpoch) with pre-serialized HTTP JSON so
// bursty reconnect/hot-room replay storms avoid repeating 100-item JSON decode/encode
// and only consume ReplayGate budget once per cache-miss key.
func GetOrLoadReplayResponse(
	ctx context.Context,
	roomID, afterSeq uint64,
	limit int,
	acquire func(roomID uint64) (release func(responseBytes int), timeout time.Duration, ok bool),
) ([]byte, *model.MessageReplayDTO, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > config.ReplaySettings().MaxPageSize {
		limit = config.ReplaySettings().MaxPageSize
	}
	loadEntry := func() (cachedReplayEntry, error) {
		runCtx := ctx
		var release func(int)
		if acquire != nil {
			var timeout time.Duration
			var ok bool
			release, timeout, ok = acquire(roomID)
			if !ok {
				return cachedReplayEntry{}, ErrReplayRateLimited
			}
			if timeout > 0 {
				var cancel context.CancelFunc
				runCtx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}
		}
		dto, err := loadReplayDanmaHistory(runCtx, roomID, afterSeq, limit)
		if err != nil {
			if release != nil {
				release(0)
			}
			return cachedReplayEntry{}, err
		}
		raw, merr := json.Marshal(struct {
			Data    *model.MessageReplayDTO `json:"data"`
			Message string                  `json:"message"`
		}{
			Data:    dto,
			Message: "恢复历史弹幕成功",
		})
		if merr != nil {
			raw = nil
		}
		if release != nil {
			release(len(raw))
		}
		return cachedReplayEntry{dto: dto, rawJSON: raw}, nil
	}
	if dao.SC == nil || (dao.SC.Db == nil && dao.SC.Redis == nil) {
		entry, err := loadEntry()
		return entry.rawJSON, entry.dto, err
	}
	key := fmt.Sprintf("%d:%d:%d:%d", roomID, afterSeq, limit, dao.ReplayRoomEpoch(roomID))
	entry, err := replayPageCache.getOrLoad(ctx, dao.SC.Db, dao.SC.Redis, key, loadEntry)
	return entry.rawJSON, entry.dto, err
}
