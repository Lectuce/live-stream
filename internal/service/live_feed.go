package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"live-stream/internal/repo"
	"sync"
	"time"
)

const (
	hotLiveFeedCursorVersion    = 1
	hotLiveFeedCandidates       = 500
	hotLiveFeedSnapshotTTL      = 5 * time.Minute
	hotLiveCurrentSnapshotTTL   = 3 * time.Second
)

type liveSnapshotFlight struct {
	done       chan struct{}
	snapshotID string
	roomIDs    []uint64
	err        error
}

var (
	liveSnapshotMu     sync.Mutex
	liveSnapshotActive *liveSnapshotFlight
	liveFeedPageCache  = newTTLPageCache(1500*time.Millisecond, 256, func(p *model.LiveFeedPage) *model.LiveFeedPage {
		if p == nil {
			return nil
		}
		cp := *p
		return &cp
	})
)

func loadOrBuildHotLiveSnapshot(ctx context.Context) (string, []uint64, error) {
	if currentID, err := dao.ReadCurrentLiveFeedSnapshotID(ctx); err == nil && currentID != "" {
		if ids, readErr := dao.ReadLiveFeedSnapshot(ctx, currentID); readErr == nil {
			return currentID, ids, nil
		}
	}

	liveSnapshotMu.Lock()
	if call := liveSnapshotActive; call != nil {
		liveSnapshotMu.Unlock()
		select {
		case <-call.done:
			return call.snapshotID, call.roomIDs, call.err
		case <-ctx.Done():
			return "", nil, ctx.Err()
		}
	}
	call := &liveSnapshotFlight{done: make(chan struct{})}
	liveSnapshotActive = call
	liveSnapshotMu.Unlock()

	buildCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	defer func() {
		close(call.done)
		liveSnapshotMu.Lock()
		if liveSnapshotActive == call {
			liveSnapshotActive = nil
		}
		liveSnapshotMu.Unlock()
	}()

	rooms, err := repo.SelectRankedRooms(buildCtx, hotLiveFeedCandidates)
	if err != nil {
		call.err = fmt.Errorf("select rooms error")
		return "", nil, call.err
	}
	roomIDs := make([]uint64, 0, len(rooms))
	for _, room := range rooms {
		roomIDs = append(roomIDs, room.RoomID)
	}
	snapshotID, err := dao.CreateLiveFeedSnapshot(buildCtx, roomIDs, hotLiveFeedSnapshotTTL)
	if err != nil {
		call.err = fmt.Errorf("create snapshot error")
		return "", nil, call.err
	}
	_ = dao.WriteCurrentLiveFeedSnapshotID(buildCtx, snapshotID, hotLiveCurrentSnapshotTTL)
	call.snapshotID = snapshotID
	call.roomIDs = roomIDs
	return snapshotID, roomIDs, nil
}

var (
	ErrInvalidFeedCursor   = errors.New("invalid feed cursor")
	ErrFeedSnapshotExpired = errors.New("feed snapshot expired")
)

type hotLiveFeedCursor struct {
	Version    int    `json:"version"`
	SnapshotID string `json:"snapshot_id"`
	Offset     int    `json:"offset"`
}

func GetHotLiveFeed(ctx context.Context, cursorText string, limit int) (*model.LiveFeedPage, error) {

	if limit < 1 || limit > 50 {
		return nil, fmt.Errorf("invalid limit")
	}

	var snapshotID string

	roomIDs := make([]uint64, 0)
	var offset int

	if cursorText == "" {
		var err error
		snapshotID, roomIDs, err = loadOrBuildHotLiveSnapshot(ctx)
		if err != nil {
			return nil, err
		}

	} else {
		cursor, err := decodeHotLiveFeedCursor(cursorText)
		if err != nil {
			return nil, err
		}

		snapshotID = cursor.SnapshotID
		offset = cursor.Offset

		roomIDs, err = dao.ReadLiveFeedSnapshot(ctx, snapshotID)
		if errors.Is(err, dao.ErrLiveFeedSnapshotNotFound) {
			return nil, ErrFeedSnapshotExpired
		}
		if err != nil {
			return nil, err
		}

		if offset > len(roomIDs) {
			return nil, ErrInvalidFeedCursor
		}
	}

	buildPage := func() (*model.LiveFeedPage, error) {
		curOffset := offset
		items := make([]model.HotRoomDTO, 0, limit)
		for len(items) < limit && curOffset < len(roomIDs) {
			remaining := limit - len(items)
			end := min(curOffset+remaining, len(roomIDs))
			candidateIDs := roomIDs[curOffset:end]
			// 将变量 end 赋值给变量 curOffset。
			// 表示候选 ID 已经被扫描，即使其中部分直播间已经下播也不回退。
			curOffset = end
			rooms, err := repo.SelectActiveRoomDTOsByIDs(ctx, candidateIDs)
			if err != nil {
				return nil, err
			}
			items = append(items, orderLiveFeedRooms(candidateIDs, rooms)...)
		}
		for i := range items {
			items[i].CoverURL = DefaultRoomCoverURL(items[i].RoomID, items[i].CoverURL, items[i].PlayURL, 1)
		}

		hasMore := curOffset < len(roomIDs)
		nextCursor := ""
		if hasMore {
			encoded, err := encodeHotLiveFeedCursor(hotLiveFeedCursor{
				Version:    hotLiveFeedCursorVersion,
				SnapshotID: snapshotID,
				Offset:     curOffset,
			})
			if err != nil {
				return nil, err
			}
			nextCursor = encoded
		}

		return &model.LiveFeedPage{
			Items:      items,
			NextCursor: nextCursor,
			HasMore:    hasMore,
		}, nil
	}

	if dao.SC != nil && (dao.SC.Db != nil || dao.SC.Redis != nil) {
		cacheKey := fmt.Sprintf("%s:%d:%d", snapshotID, offset, limit)
		return liveFeedPageCache.getOrLoad(ctx, dao.SC.Db, dao.SC.Redis, cacheKey, buildPage)
	}
	return buildPage()
}

func orderLiveFeedRooms(
	roomIDs []uint64,
	rooms []model.HotRoomDTO,
) []model.HotRoomDTO {
	byID := make(map[uint64]model.HotRoomDTO, len(rooms))
	for _, room := range rooms {
		byID[room.RoomID] = room
	}

	ordered := make([]model.HotRoomDTO, 0, len(rooms))
	for _, roomID := range roomIDs {
		if room, exists := byID[roomID]; exists {
			ordered = append(ordered, room)
		}
	}

	return ordered
}

func encodeHotLiveFeedCursor(
	cursor hotLiveFeedCursor,
) (string, error) {
	payload, err := json.Marshal(cursor)
	if err != nil {
		return "", fmt.Errorf("marshal feed cursor: %w", err)
	}

	return base64.RawURLEncoding.EncodeToString(payload), nil
}

func decodeHotLiveFeedCursor(value string) (hotLiveFeedCursor, error) {
	var cursor hotLiveFeedCursor

	payload, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return cursor, ErrInvalidFeedCursor
	}

	err = json.Unmarshal(payload, &cursor)
	if err != nil {
		return cursor, ErrInvalidFeedCursor
	}

	if cursor.Version != hotLiveFeedCursorVersion || cursor.SnapshotID == "" || cursor.Offset < 0 {
		return cursor, ErrInvalidFeedCursor
	}

	return cursor, nil

}
