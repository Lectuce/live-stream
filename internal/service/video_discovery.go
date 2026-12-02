package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"live-stream/internal/repo"
)

type videoFeedCursor struct {
	V                        int
	Mode, Category, Snapshot string
	Offset                   int
	Time                     time.Time
	ID                       uint64
}

func encodeVideoCursor(c videoFeedCursor) string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}
func decodeVideoCursor(raw, mode, category string) (videoFeedCursor, error) {
	c := videoFeedCursor{V: 1, Mode: mode, Category: category}
	if raw == "" {
		return c, nil
	}
	if len(raw) > 1024 {
		return c, ErrInvalidFeedCursor
	}
	b, e := base64.RawURLEncoding.DecodeString(raw)
	if e != nil || json.Unmarshal(b, &c) != nil || c.V != 1 || c.Mode != mode || c.Category != category {
		return c, ErrInvalidFeedCursor
	}
	if mode == "latest" {
		if c.ID == 0 || c.Time.IsZero() || c.Snapshot != "" {
			return c, ErrInvalidFeedCursor
		}
	} else {
		if _, err := uuid.Parse(c.Snapshot); err != nil || c.Offset < 0 || c.Offset > 500 {
			return c, ErrInvalidFeedCursor
		}
	}
	return c, nil
}
func videoWeight(name string, fallback float64) float64 {
	n, e := strconv.ParseFloat(os.Getenv("VIDEO_RANK_"+name), 64)
	if e != nil || math.IsNaN(n) || math.IsInf(n, 0) || n < 0 || n > 100 {
		return fallback
	}
	return n
}
func rankVideoCandidates(items []model.VideoCard, signals map[uint64]model.VideoSignals, mode string, now time.Time) []uint64 {
	ranked := append([]model.VideoCard(nil), items...)
	play, click, like, fav, comment := videoWeight("PLAY", 3), videoWeight("CLICK", 0.25), videoWeight("LIKE", 2), videoWeight("FAVORITE", 4), videoWeight("COMMENT", 2)
	score := func(v model.VideoCard) float64 {
		s := signals[v.VideoID]
		age := math.Max(0, now.Sub(v.PublishedAt).Hours())
		return (1 + play*math.Log1p(s.Plays) + click*math.Log1p(s.Clicks) + like*math.Log1p(s.Likes) + fav*math.Log1p(s.Favorites) + comment*math.Log1p(s.Comments)) / math.Pow(1+age/24, 0.6)
	}
	sort.Slice(ranked, func(i, j int) bool {
		a, b := score(ranked[i]), score(ranked[j])
		if a == b {
			return ranked[i].VideoID > ranked[j].VideoID
		}
		return a > b
	})
	if mode == "hot" {
		ids := make([]uint64, 0, len(ranked))
		for _, v := range ranked {
			ids = append(ids, v.VideoID)
		}
		return ids
	}
	fresh := append([]model.VideoCard(nil), items...)
	sort.Slice(fresh, func(i, j int) bool {
		if fresh[i].PublishedAt.Equal(fresh[j].PublishedAt) {
			return fresh[i].VideoID > fresh[j].VideoID
		}
		return fresh[i].PublishedAt.After(fresh[j].PublishedAt)
	})
	used := map[uint64]bool{}
	ordered := make([]model.VideoCard, 0, len(items))
	ids := make([]uint64, 0, len(items))
	for len(ordered) < len(items) {
		pool := ranked
		if len(ordered)%5 == 0 {
			pool = fresh
		}
		choose := -1
		for pass := 0; pass < 3 && choose < 0; pass++ {
			for i, v := range pool {
				if used[v.VideoID] {
					continue
				}
				author, category := 0, 0
				for _, last := range ordered[max(0, len(ordered)-9):] {
					if last.OwnerID == v.OwnerID {
						author++
					}
					if last.Category == v.Category {
						category++
					}
				}
				if pass == 2 || (author < 2 && (category < 4 || pass == 1)) {
					choose = i
					break
				}
			}
		}
		if choose < 0 {
			break
		}
		v := pool[choose]
		used[v.VideoID] = true
		ordered = append(ordered, v)
		ids = append(ids, v.VideoID)
	}
	return ids
}
func videoCandidates(ctx context.Context, mode, category string) ([]uint64, error) {
	latest, e := repo.LatestVideoCards(ctx, category, time.Time{}, 0, 250)
	if e != nil {
		return nil, e
	}
	hot, e := repo.HotVideoCandidates(ctx, category)
	if e != nil {
		return nil, e
	}
	set := map[uint64]bool{}
	ids := make([]uint64, 0, 500)
	for _, v := range latest {
		set[v.VideoID] = true
		ids = append(ids, v.VideoID)
	}
	for _, id := range hot {
		if !set[id] {
			ids = append(ids, id)
			set[id] = true
		}
	}
	cards, e := repo.VideoCards(ctx, ids, category)
	if e != nil {
		return nil, e
	}
	signals, e := repo.VideoRankingSignals(ctx, ids)
	if e != nil {
		return nil, e
	}
	maintenance, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	defer stop()
	if dao.SC.Redis.SetNX(maintenance, "feed:video:maintenance", "1", time.Minute).Val() {
		repo.PruneVideoDiscovery(maintenance)
	}
	return rankVideoCandidates(cards, signals, mode, time.Now().UTC()), nil
}
const videoDiscoveryFirstPageCacheTTL = 1500 * time.Millisecond

type cachedVideoPage struct {
	page      model.VideoDiscoveryPage
	expiresAt time.Time
}

type videoPageFlightCall struct {
	done chan struct{}
	page *model.VideoDiscoveryPage
	err  error
}

var (
	videoPageCacheMu    sync.RWMutex
	videoPageCacheDB    *gorm.DB
	videoPageCacheRedis *redis.Client
	videoPageCache      = make(map[string]cachedVideoPage)

	videoPageFlightMu    sync.Mutex
	videoPageFlightDB    *gorm.DB
	videoPageFlightRedis *redis.Client
	videoPageFlights     = make(map[string]*videoPageFlightCall)
)

func cloneVideoDiscoveryPage(p model.VideoDiscoveryPage) *model.VideoDiscoveryPage {
	cp := p
	return &cp
}

func getCachedVideoFirstPage(db *gorm.DB, rdb *redis.Client, key string) (*model.VideoDiscoveryPage, bool) {
	now := time.Now()
	videoPageCacheMu.RLock()
	defer videoPageCacheMu.RUnlock()
	if videoPageCacheDB != db || videoPageCacheRedis != rdb {
		return nil, false
	}
	entry, ok := videoPageCache[key]
	if !ok || now.After(entry.expiresAt) {
		return nil, false
	}
	return cloneVideoDiscoveryPage(entry.page), true
}

func putCachedVideoFirstPage(db *gorm.DB, rdb *redis.Client, key string, page *model.VideoDiscoveryPage) {
	if page == nil {
		return
	}
	now := time.Now()
	videoPageCacheMu.Lock()
	defer videoPageCacheMu.Unlock()
	if videoPageCacheDB != db || videoPageCacheRedis != rdb {
		videoPageCacheDB = db
		videoPageCacheRedis = rdb
		videoPageCache = make(map[string]cachedVideoPage)
	}
	if len(videoPageCache) >= 256 {
		for k, v := range videoPageCache {
			if now.After(v.expiresAt) {
				delete(videoPageCache, k)
			}
		}
		if len(videoPageCache) >= 256 {
			videoPageCache = make(map[string]cachedVideoPage)
		}
	}
	videoPageCache[key] = cachedVideoPage{
		page:      *page,
		expiresAt: now.Add(videoDiscoveryFirstPageCacheTTL),
	}
}

func loadOrCacheVideoFirstPage(ctx context.Context, key string, loader func() (*model.VideoDiscoveryPage, error)) (*model.VideoDiscoveryPage, error) {
	if dao.SC == nil || dao.SC.Db == nil {
		return loader()
	}
	db, rdb := dao.SC.Db, dao.SC.Redis
	if cached, ok := getCachedVideoFirstPage(db, rdb, key); ok {
		return cached, nil
	}
	videoPageFlightMu.Lock()
	if videoPageFlightDB != db || videoPageFlightRedis != rdb {
		videoPageFlightDB = db
		videoPageFlightRedis = rdb
		videoPageFlights = make(map[string]*videoPageFlightCall)
	}
	if existing, ok := videoPageFlights[key]; ok {
		videoPageFlightMu.Unlock()
		select {
		case <-existing.done:
			if existing.err != nil {
				return nil, existing.err
			}
			return cloneVideoDiscoveryPage(*existing.page), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &videoPageFlightCall{done: make(chan struct{})}
	videoPageFlights[key] = call
	videoPageFlightMu.Unlock()

	defer func() {
		videoPageFlightMu.Lock()
		delete(videoPageFlights, key)
		videoPageFlightMu.Unlock()
		close(call.done)
	}()

	call.page, call.err = loader()
	if call.err != nil {
		return nil, call.err
	}
	putCachedVideoFirstPage(db, rdb, key, call.page)
	return cloneVideoDiscoveryPage(*call.page), nil
}

func GetVideoDiscovery(ctx context.Context, mode, category, raw string, limit int) (*model.VideoDiscoveryPage, error) {
	if limit < 1 || limit > 50 || (mode != "latest" && mode != "hot" && mode != "recommended") || (category != "" && !model.ValidVideoCategory(category)) {
		return nil, ErrInvalidFeedCursor
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	c, e := decodeVideoCursor(raw, mode, category)
	if e != nil {
		return nil, e
	}
	if mode == "latest" {
		buildLatest := func() (*model.VideoDiscoveryPage, error) {
			page := &model.VideoDiscoveryPage{Items: make([]model.VideoCard, 0), Mode: mode}
			items, err := repo.LatestVideoCards(ctx, category, c.Time, c.ID, limit+1)
			if err != nil {
				return nil, err
			}
			page.HasMore = len(items) > limit
			if page.HasMore {
				items = items[:limit]
				last := items[len(items)-1]
				cur := c
				cur.Time, cur.ID = last.PublishedAt, last.VideoID
				page.NextCursor = encodeVideoCursor(cur)
			}
			page.Items = items
			ids := make([]uint64, 0, len(page.Items))
			for _, v := range page.Items {
				ids = append(ids, v.VideoID)
			}
			page.DeliveryToken = dao.VideoDeliveryToken(ctx, ids)
			return page, nil
		}
		if raw == "" {
			key := fmt.Sprintf("latest:%s:%d", category, limit)
			return loadOrCacheVideoFirstPage(ctx, key, buildLatest)
		}
		return buildLatest()
	}

	var snapshot dao.VideoSnapshot
	redisCtx, stop := context.WithTimeout(ctx, time.Second)
	if raw != "" {
		snapshot, e = dao.VideoSnapshotRead(redisCtx, c.Snapshot)
		stop()
	} else {
		stop()
		c.Snapshot, snapshot, e = dao.VideoSnapshotCurrent(ctx, mode, category, func() ([]uint64, error) { return videoCandidates(ctx, mode, category) })
	}
	if e != nil {
		if raw == "" && (errors.Is(e, dao.ErrVideoDiscoveryUnavailable) || errors.Is(e, dao.ErrVideoSnapshotExpired)) {
			fallback, err := GetVideoDiscovery(ctx, "latest", category, "", limit)
			if fallback != nil {
				fallback.Degraded = true
			}
			return fallback, err
		}
		return nil, e
	}
	if snapshot.Mode != mode || snapshot.Category != category || c.Offset > len(snapshot.IDs) {
		return nil, ErrInvalidFeedCursor
	}
	buildSnapshotPage := func() (*model.VideoDiscoveryPage, error) {
		cur := c
		page := &model.VideoDiscoveryPage{Items: make([]model.VideoCard, 0), Mode: mode}
		// Fetch a bounded window first (min 60) to avoid fetching 480+ rows on every page;
		// only fall back to the remaining tail if heavy tombstones prevent filling limit.
		batchEnd := min(len(snapshot.IDs), cur.Offset+max(limit*3, 60))
		cards, err := repo.VideoCards(ctx, snapshot.IDs[cur.Offset:batchEnd], category)
		if err != nil {
			return nil, err
		}
		byID := map[uint64]model.VideoCard{}
		for _, v := range cards {
			byID[v.VideoID] = v
		}
		consumeWindow := func(end int) {
			for cur.Offset < end && len(page.Items) < limit {
				id := snapshot.IDs[cur.Offset]
				cur.Offset++
				if v, ok := byID[id]; ok {
					page.Items = append(page.Items, v)
				}
			}
		}
		consumeWindow(batchEnd)
		if len(page.Items) < limit && batchEnd < len(snapshot.IDs) {
			tailCards, tailErr := repo.VideoCards(ctx, snapshot.IDs[batchEnd:], category)
			if tailErr != nil {
				return nil, tailErr
			}
			for _, v := range tailCards {
				byID[v.VideoID] = v
			}
			consumeWindow(len(snapshot.IDs))
		}
		// Skip a hidden tail so has_more=false is accurate for this read.
		for cur.Offset < len(snapshot.IDs) {
			if _, ok := byID[snapshot.IDs[cur.Offset]]; ok {
				break
			}
			if cur.Offset >= batchEnd {
				break
			}
			cur.Offset++
		}
		page.HasMore = cur.Offset < len(snapshot.IDs)
		if page.HasMore {
			page.NextCursor = encodeVideoCursor(cur)
		}
		ids := make([]uint64, 0, len(page.Items))
		for _, v := range page.Items {
			ids = append(ids, v.VideoID)
		}
		page.DeliveryToken = dao.VideoDeliveryToken(ctx, ids)
		return page, nil
	}
	if raw == "" {
		key := fmt.Sprintf("%s:%s:%d:%s", mode, category, limit, c.Snapshot)
		return loadOrCacheVideoFirstPage(ctx, key, buildSnapshotPage)
	}
	return buildSnapshotPage()
}

type discoverySearchCursor struct {
	V          int
	Kind, Term string
	ID         uint64
}
type DiscoverySearchPage struct {
	Items      []model.SearchItem `json:"items"`
	NextCursor string             `json:"next_cursor"`
	HasMore    bool               `json:"has_more"`
	Scope      string             `json:"scope"`
}

func SearchDiscovery(ctx context.Context, kind, term, raw string, limit int) (*DiscoverySearchPage, error) {
	if (kind != "video" && kind != "user" && kind != "live") || !utf8.ValidString(term) || len([]rune(term)) < 1 || len([]rune(term)) > 50 || limit < 1 || limit > 50 {
		return nil, ErrInvalidFeedCursor
	}
	c := discoverySearchCursor{V: 1, Kind: kind, Term: term}
	if raw != "" {
		b, e := base64.RawURLEncoding.DecodeString(raw)
		if len(raw) > 1024 || e != nil || json.Unmarshal(b, &c) != nil || c.V != 1 || c.Kind != kind || c.Term != term || c.ID == 0 {
			return nil, ErrInvalidFeedCursor
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	items, e := repo.SearchDiscovery(ctx, kind, term, c.ID, limit+1)
	if e != nil {
		return nil, e
	}
	p := &DiscoverySearchPage{Items: items, HasMore: len(items) > limit, Scope: "recent_5000"}
	if p.HasMore {
		p.Items = items[:limit]
		c.ID = p.Items[limit-1].ID
		b, _ := json.Marshal(c)
		p.NextCursor = base64.RawURLEncoding.EncodeToString(b)
	}
	return p, nil
}
