package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"live-stream/internal/dao"
	"live-stream/internal/model"
)

type feedCountRedisHook struct {
	mu      sync.Mutex
	strings map[string]string
	ranking []redis.Z
}

func (h *feedCountRedisHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("unexpected network dial in unit test")
	}
}

func (h *feedCountRedisHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		return h.process(cmd)
	}
}

func (h *feedCountRedisHook) process(cmd redis.Cmder) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	switch cmd.Name() {
	case "get":
		sc := cmd.(*redis.StringCmd)
		key := fmt.Sprint(cmd.Args()[1])
		v, ok := h.strings[key]
		if !ok {
			sc.SetErr(redis.Nil)
			return redis.Nil
		}
		sc.SetVal(v)
		return nil
	case "set":
		key := fmt.Sprint(cmd.Args()[1])
		var val string
		switch raw := cmd.Args()[2].(type) {
		case []byte:
			val = string(raw)
		case string:
			val = raw
		default:
			val = fmt.Sprint(raw)
		}
		_, existed := h.strings[key]
		h.strings[key] = val
		switch typed := cmd.(type) {
		case *redis.StatusCmd:
			typed.SetVal("OK")
		case *redis.BoolCmd:
			typed.SetVal(!existed)
		default:
			return fmt.Errorf("unexpected SET command type %T", cmd)
		}
		return nil
	case "setnx":
		key := fmt.Sprint(cmd.Args()[1])
		val := fmt.Sprint(cmd.Args()[2])
		_, exists := h.strings[key]
		if !exists {
			h.strings[key] = val
		}
		cmd.(*redis.BoolCmd).SetVal(!exists)
		return nil
	case "zrevrangewithscores", "zrevrange":
		zs := cmd.(*redis.ZSliceCmd)
		zs.SetVal(append([]redis.Z(nil), h.ranking...))
		return nil
	default:
		return fmt.Errorf("unexpected redis command: %s", cmd.Name())
	}
}

func (h *feedCountRedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if err := h.process(cmd); err != nil {
				return err
			}
		}
		return nil
	}
}

func setupSQLCountStorage(t *testing.T, hook *feedCountRedisHook) (sqlmock.Sqlmock, *int) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	g, err := gorm.Open(mysql.New(mysql.Config{
		Conn:                      db,
		SkipInitializeWithVersion: true,
	}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("gorm.Open: %v", err)
	}

	sqlCount := 0
	countSQL := func(tx *gorm.DB) {
		if !tx.DryRun {
			sqlCount++
		}
	}
	_ = g.Callback().Query().Before("gorm:query").Register("test:count_query", countSQL)
	_ = g.Callback().Raw().Before("gorm:raw").Register("test:count_raw", countSQL)
	_ = g.Callback().Row().Before("gorm:row").Register("test:count_row", countSQL)

	old := dao.SC
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	if hook != nil {
		client.AddHook(hook)
	}
	dao.SC = &model.StorageContainer{Db: g, Redis: client}
	t.Cleanup(func() {
		dao.SC = old
		_ = client.Close()
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet sqlmock expectations: %v", err)
		}
		_ = db.Close()
	})
	return mock, &sqlCount
}

func makeHotRoomRows(ids []uint64) *sqlmock.Rows {
	rows := sqlmock.NewRows([]string{"room_id", "room_title", "owner_id", "owner_username", "like_count", "play_url"})
	for _, id := range ids {
		rows.AddRow(id, fmt.Sprintf("room-%d", id), id+1000, fmt.Sprintf("user-%d", id), int64(id*10), "http://example.com/live.m3u8")
	}
	return rows
}

func makeVideoCardRows(ids []uint64) *sqlmock.Rows {
	now := time.Now().UTC()
	rows := sqlmock.NewRows([]string{"video_id", "owner_id", "owner_name", "title", "cover_url", "category", "duration_ms", "published_at"})
	for i, id := range ids {
		rows.AddRow(id, uint64(i%7+1), fmt.Sprintf("author-%d", i%7+1), fmt.Sprintf("video-%d", id), "", "general", uint64(60000), now.Add(-time.Duration(i)*time.Minute))
	}
	return rows
}

func TestFeedSQLCount_HotLiveFeed(t *testing.T) {
	pageSizes := []int{10, 20, 50}
	// SelectRankedRooms asks for the bounded 500-room candidate set. Supplying
	// fewer candidates would intentionally invoke its newest-live fallback and
	// turn this page-size test into a fallback-path test.
	allIDs := make([]uint64, hotLiveFeedCandidates)
	ranking := make([]redis.Z, hotLiveFeedCandidates)
	for i := range allIDs {
		id := uint64(i + 1)
		allIDs[i] = id
		ranking[i] = redis.Z{Member: fmt.Sprint(id), Score: float64(1000 - i)}
	}

	firstCounts := make(map[int]int)
	nextCounts := make(map[int]int)

	for _, limit := range pageSizes {
		hook := &feedCountRedisHook{
			strings: make(map[string]string),
			ranking: ranking,
		}
		mock, sqlCount := setupSQLCountStorage(t, hook)

		// First page: 1 SQL for ranking candidate lookup + 1 SQL for page rooms.
		mock.ExpectQuery("SELECT room.room_id.*FROM rooms room.*WHERE room.status = \\? AND room.room_id IN").
			WillReturnRows(makeHotRoomRows(allIDs))
		mock.ExpectQuery("SELECT room.room_id.*FROM rooms room.*WHERE room.status = \\? AND room.room_id IN").
			WillReturnRows(makeHotRoomRows(allIDs[:limit]))

		*sqlCount = 0
		firstPage, err := GetHotLiveFeed(context.Background(), "", limit)
		if err != nil {
			t.Fatalf("GetHotLiveFeed first page limit=%d: %v", limit, err)
		}
		if len(firstPage.Items) != limit || !firstPage.HasMore || firstPage.NextCursor == "" {
			t.Fatalf("unexpected first page result for limit=%d: len=%d hasMore=%v", limit, len(firstPage.Items), firstPage.HasMore)
		}
		firstCounts[limit] = *sqlCount

		// Subsequent page: snapshot hit in Redis + 1 SQL for page rooms.
		mock.ExpectQuery("SELECT room.room_id.*FROM rooms room.*WHERE room.status = \\? AND room.room_id IN").
			WillReturnRows(makeHotRoomRows(allIDs[limit : limit*2]))

		*sqlCount = 0
		nextPage, err := GetHotLiveFeed(context.Background(), firstPage.NextCursor, limit)
		if err != nil {
			t.Fatalf("GetHotLiveFeed next page limit=%d: %v", limit, err)
		}
		if len(nextPage.Items) != limit {
			t.Fatalf("unexpected next page len=%d for limit=%d", len(nextPage.Items), limit)
		}
		nextCounts[limit] = *sqlCount
	}

	for _, limit := range pageSizes {
		if firstCounts[limit] != 2 || nextCounts[limit] != 1 {
			t.Fatalf("HotLiveFeed SQL count changed: first=%v next=%v", firstCounts, nextCounts)
		}
		if firstCounts[limit] != firstCounts[10] {
			t.Fatalf("HotLiveFeed first page SQL count grew with page size: %v", firstCounts)
		}
		if nextCounts[limit] != nextCounts[10] {
			t.Fatalf("HotLiveFeed next page SQL count grew with page size: %v", nextCounts)
		}
	}
	t.Logf("HotLiveFeed SQL counts -> first_page(10/20/50)=%d/%d/%d, next_page(10/20/50)=%d/%d/%d",
		firstCounts[10], firstCounts[20], firstCounts[50],
		nextCounts[10], nextCounts[20], nextCounts[50])
}

func TestFeedSQLCount_VideoDiscovery(t *testing.T) {
	pageSizes := []int{10, 20, 50}
	allIDs := make([]uint64, 120)
	for i := range allIDs {
		allIDs[i] = uint64(i + 1)
	}

	latestCounts := make(map[int]int)
	hotPageCounts := make(map[int]int)
	recColdCounts := make(map[int]int)

	for _, limit := range pageSizes {
		// 1) mode="latest": single keyset query
		{
			mock, sqlCount := setupSQLCountStorage(t, &feedCountRedisHook{strings: map[string]string{}})
			rowsIDs := make([]uint64, limit+1)
			for i := range rowsIDs {
				rowsIDs[i] = uint64(1000 - i)
			}
			mock.ExpectQuery("SELECT .* FROM videos v JOIN users u").
				WillReturnRows(makeVideoCardRows(rowsIDs))

			*sqlCount = 0
			page, err := GetVideoDiscovery(context.Background(), "latest", "", "", limit)
			if err != nil {
				t.Fatalf("latest limit=%d: %v", limit, err)
			}
			if len(page.Items) != limit {
				t.Fatalf("latest len=%d want=%d", len(page.Items), limit)
			}
			latestCounts[limit] = *sqlCount
		}

		// 2) mode="hot" with existing Redis snapshot: single IN query
		{
			snapID := "bf08be4c-bcd7-47de-9519-2fc448578143"
			rawSnap, _ := json.Marshal(dao.VideoSnapshot{Mode: "hot", IDs: allIDs})
			hook := &feedCountRedisHook{strings: map[string]string{
				"feed:video:current:hot:":       snapID,
				"feed:video:snapshot:" + snapID: string(rawSnap),
			}}
			mock, sqlCount := setupSQLCountStorage(t, hook)
			mock.ExpectQuery("SELECT .* FROM videos v JOIN users u .*v.video_id IN").
				WillReturnRows(makeVideoCardRows(allIDs[:limit]))

			*sqlCount = 0
			page, err := GetVideoDiscovery(context.Background(), "hot", "", "", limit)
			if err != nil {
				t.Fatalf("hot cached limit=%d: %v", limit, err)
			}
			if len(page.Items) != limit {
				t.Fatalf("hot len=%d want=%d", len(page.Items), limit)
			}
			hotPageCounts[limit] = *sqlCount
		}

		// 3) A recommended cold build uses seven fixed queries; serving the
		// resulting snapshot uses one more. Test the two phases separately so
		// this SQL-count test does not need to reimplement Redis transactions.
		{
			hook := &feedCountRedisHook{strings: map[string]string{
				"feed:video:maintenance": "1", // skip maintenance prune in SQL count check
			}}
			mock, sqlCount := setupSQLCountStorage(t, hook)
			mock.ExpectQuery("SELECT .* FROM videos v JOIN users u").WillReturnRows(makeVideoCardRows(allIDs[:60]))
			hotMetricRows := sqlmock.NewRows([]string{"video_id"})
			for _, id := range allIDs[60:] {
				hotMetricRows.AddRow(id)
			}
			mock.ExpectQuery("SELECT m.video_id FROM video_metrics m").WillReturnRows(hotMetricRows)
			mock.ExpectQuery("SELECT .* FROM videos v JOIN users u .*v.video_id IN").WillReturnRows(makeVideoCardRows(allIDs))
			mock.ExpectQuery("SELECT video_id,SUM\\(plays").WillReturnRows(sqlmock.NewRows([]string{"video_id", "plays", "clicks"}))
			mock.ExpectQuery("SELECT target_id AS video_id,COUNT\\(\\*\\) AS likes FROM .*content_likes").WillReturnRows(sqlmock.NewRows([]string{"video_id", "likes"}))
			mock.ExpectQuery("SELECT f.video_id,COUNT\\(DISTINCT d.owner_id\\) AS favorites FROM favorite_items").WillReturnRows(sqlmock.NewRows([]string{"video_id", "favorites"}))
			mock.ExpectQuery("SELECT target_id AS video_id,COUNT\\(DISTINCT user_id\\) AS comments FROM .*comments").WillReturnRows(sqlmock.NewRows([]string{"video_id", "comments"}))
			*sqlCount = 0
			ids, err := videoCandidates(context.Background(), "recommended", "")
			if err != nil {
				t.Fatalf("recommended candidate build limit=%d: %v", limit, err)
			}
			if len(ids) == 0 {
				t.Fatalf("recommended candidate build returned no IDs")
			}
			snapID := "bf08be4c-bcd7-47de-9519-2fc448578143"
			rawSnap, _ := json.Marshal(dao.VideoSnapshot{Mode: "recommended", IDs: ids})
			hook.strings["feed:video:current:recommended:"] = snapID
			hook.strings["feed:video:snapshot:"+snapID] = string(rawSnap)
			mock.ExpectQuery("SELECT .* FROM videos v JOIN users u .*v.video_id IN").WillReturnRows(makeVideoCardRows(ids[:limit]))
			page, err := GetVideoDiscovery(context.Background(), "recommended", "", "", limit)
			if err != nil {
				t.Fatalf("recommended cold limit=%d: %v", limit, err)
			}
			if len(page.Items) != limit {
				t.Fatalf("recommended len=%d want=%d", len(page.Items), limit)
			}
			recColdCounts[limit] = *sqlCount
		}
	}

	for _, limit := range pageSizes {
		if latestCounts[limit] != 1 || hotPageCounts[limit] != 1 || recColdCounts[limit] != 8 {
			t.Fatalf("VideoDiscovery unexpected SQL count: latest=%v hot=%v rec_cold=%v", latestCounts, hotPageCounts, recColdCounts)
		}
		if latestCounts[limit] != latestCounts[10] || hotPageCounts[limit] != hotPageCounts[10] || recColdCounts[limit] != recColdCounts[10] {
			t.Fatalf("VideoDiscovery SQL count grew with page size: latest=%v hot=%v rec_cold=%v", latestCounts, hotPageCounts, recColdCounts)
		}
	}
	t.Logf("VideoDiscovery SQL counts -> latest(10/20/50)=%d/%d/%d, snapshot_page(10/20/50)=%d/%d/%d, cold_snapshot(10/20/50)=%d/%d/%d",
		latestCounts[10], latestCounts[20], latestCounts[50],
		hotPageCounts[10], hotPageCounts[20], hotPageCounts[50],
		recColdCounts[10], recColdCounts[20], recColdCounts[50])
}

func TestFeedSQLCount_FollowingFeed(t *testing.T) {
	pageSizes := []int{10, 20, 50}
	counts := make(map[int]int)
	now := time.Now().UTC().Truncate(time.Microsecond)

	for _, limit := range pageSizes {
		mock, sqlCount := setupSQLCountStorage(t, &feedCountRedisHook{strings: map[string]string{}})

		rows := sqlmock.NewRows([]string{
			"id", "event_id", "event_type", "actor_id", "target_id", "published_at",
			"user_name", "avatar_url", "video_title", "cover_url", "duration_ms",
			"post_content", "post_version", "post_created_at", "post_updated_at", "post_published_at",
			"live_room_id", "live_title", "live_status",
		})
		imgRows := sqlmock.NewRows([]string{"id", "owner_id", "post_id", "position", "filename", "created_at"})
		for i := 0; i < limit+1; i++ {
			id := uint64(5000 - i)
			switch i % 3 {
			case 0:
				rows.AddRow(id, fmt.Sprintf("ev-%d", id), "video.published", uint64(10+i), uint64(100+i), now, "u1", "", "vtitle", "", uint64(1000), "", uint64(0), nil, nil, nil, uint64(0), "", "")
			case 1:
				pid := uint64(200 + i)
				rows.AddRow(id, fmt.Sprintf("ev-%d", id), "post.published", uint64(10+i), pid, now, "u2", "", "", "", uint64(0), "hello", uint64(1), now, now, now, uint64(0), "", "")
				if i < limit {
					imgRows.AddRow(fmt.Sprintf("img-%d", i), uint64(10+i), pid, 0, "a.jpg", now)
				}
			default:
				rows.AddRow(id, fmt.Sprintf("ev-%d", id), "live.started", uint64(10+i), uint64(300+i), now, "u3", "", "", "", uint64(0), "", uint64(0), nil, nil, nil, uint64(300+i), "live", "live")
			}
		}

		mock.ExpectQuery("SELECT e.id,e.event_id,e.event_type.*FROM feed_events AS e").WillReturnRows(rows)
		mock.ExpectQuery("SELECT \\* FROM `post_images` WHERE post_id IN").WillReturnRows(imgRows)

		*sqlCount = 0
		page, err := GetFollowingFeed(context.Background(), 42, "", limit)
		if err != nil {
			t.Fatalf("GetFollowingFeed limit=%d: %v", limit, err)
		}
		if len(page.Items) != limit || !page.HasMore {
			t.Fatalf("GetFollowingFeed unexpected len=%d hasMore=%v", len(page.Items), page.HasMore)
		}
		counts[limit] = *sqlCount
	}

	for _, limit := range pageSizes {
		if counts[limit] != 2 {
			t.Fatalf("FollowingFeed SQL count=%d want=2 (all=%v)", counts[limit], counts)
		}
		if counts[limit] != counts[10] {
			t.Fatalf("FollowingFeed SQL count grew with page size: %v", counts)
		}
	}
	t.Logf("FollowingFeed SQL counts (with mixed posts+images) -> 10/20/50=%d/%d/%d",
		counts[10], counts[20], counts[50])
}
