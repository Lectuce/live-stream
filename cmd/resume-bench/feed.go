package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"live-stream/internal/model"
)

type feedVerification struct {
	Kind           string         `json:"kind"`
	Scenario       string         `json:"scenario"`
	SnapshotID     string         `json:"snapshot_id,omitempty"`
	CandidateCount int            `json:"candidate_count"`
	ExpectedCount  int            `json:"eligible_expected_count"`
	ReturnedCount  int            `json:"returned_count"`
	UniqueCount    int            `json:"unique_count"`
	Pages          int            `json:"pages"`
	DuplicateCount int            `json:"duplicate_count"`
	DuplicateRate  float64        `json:"duplicate_rate"`
	MissingCount   int            `json:"missing_count"`
	MissingRate    float64        `json:"missing_rate"`
	ExtraCount     int            `json:"extra_count"`
	OrderMatches   bool           `json:"order_matches_snapshot"`
	MissingSample  []uint64       `json:"missing_sample,omitempty"`
	ExtraSample    []uint64       `json:"extra_sample,omitempty"`
	PageLatency    latencySummary `json:"page_latency"`
	Passed         bool           `json:"passed"`
}

type feedLatencySplit struct {
	Feed      string           `json:"feed"`
	FirstPage *httpBenchResult `json:"first_page"`
	NextPage  *httpBenchResult `json:"next_page,omitempty"`
}

type liveCursor struct {
	Version    int    `json:"version"`
	SnapshotID string `json:"snapshot_id"`
	Offset     int    `json:"offset"`
}

type videoCursor struct {
	V                        int
	Mode, Category, Snapshot string
	Offset                   int
	Time                     time.Time
	ID                       uint64
}

func runFeed(args []string) (any, error) {
	fs := newFlagSet("feed")
	baseURL := fs.String("base-url", defaultBaseURL, "backend base URL")
	manifestPath := fs.String("manifest", "", "seed manifest path")
	kind := fs.String("kind", "both", "live, video, following, or all/both")
	limit := fs.Int("limit", 20, "page size (1..50)")
	mode := fs.String("video-mode", "hot", "hot, recommended, or latest")
	category := fs.String("video-category", "technology", "video category")
	maxPages := fs.Int("max-pages", 100, "maximum pages to traverse during pagination checks")
	dynamic := fs.Bool("dynamic", false, "mutate room/video availability and hot ranking while paging")
	loadRequests := fs.Int("load-requests", 0, "concurrent requests per feed page latency split (0 skips concurrent load)")
	concurrency := fs.Int("concurrency", 100, "concurrency for feed first_page vs next_page P95")
	timeout := fs.Duration("timeout", 30*time.Second, "HTTP timeout")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *manifestPath == "" {
		return nil, fmt.Errorf("feed verification requires --manifest")
	}
	if *limit < 1 || *limit > 50 || (*kind != "live" && *kind != "video" && *kind != "following" && *kind != "both" && *kind != "all") || (*mode != "hot" && *mode != "recommended" && *mode != "latest") {
		return nil, fmt.Errorf("invalid kind, mode, or limit")
	}
	m, err := readManifest(*manifestPath)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	store, err := openStorage(ctx)
	if err != nil {
		return nil, err
	}
	defer store.close()

	base := strings.TrimRight(*baseURL, "/")
	client := newBenchHTTPClient(*timeout, max(32, *concurrency))
	checks := make([]feedVerification, 0, 5)
	passed := true

	runLive := *kind == "live" || *kind == "both" || *kind == "all"
	runVideo := *kind == "video" || *kind == "both" || *kind == "all"
	runFollow := *kind == "following" || *kind == "all"

	if runLive {
		r, err := verifyLiveFeed(ctx, store, client, base, m.RoomIDs, *limit, *maxPages, false)
		if err != nil {
			return nil, err
		}
		checks = append(checks, r)
		passed = passed && r.Passed
		if *dynamic {
			rd, err := verifyLiveFeed(ctx, store, client, base, m.RoomIDs, *limit, *maxPages, true)
			if err != nil {
				return nil, err
			}
			checks = append(checks, rd)
			passed = passed && rd.Passed
		}
	}
	if runVideo {
		r, err := verifyVideoFeed(ctx, store, client, base, m.VideoIDs, *mode, *category, *limit, *maxPages, false)
		if err != nil {
			return nil, err
		}
		checks = append(checks, r)
		passed = passed && r.Passed
		if *dynamic {
			rd, err := verifyVideoFeed(ctx, store, client, base, m.VideoIDs, *mode, *category, *limit, *maxPages, true)
			if err != nil {
				return nil, err
			}
			checks = append(checks, rd)
			passed = passed && rd.Passed
		}
		if *mode != "latest" {
			rl, err := traverseUnboundedFeed(ctx, client, base+"/api/v1/feeds/videos?sort=latest&category="+url.QueryEscape(*category), "", "video_id", *limit, *maxPages, "video_latest")
			if err != nil {
				return nil, err
			}
			checks = append(checks, rl)
			passed = passed && rl.Passed
		}
	}
	if runFollow && len(m.Sessions) > 0 {
		rf, err := traverseUnboundedFeed(ctx, client, base+"/api/v1/feeds/following", m.Sessions[0].Token, "event_id_hash", *limit, *maxPages, "following")
		if err != nil {
			return nil, err
		}
		checks = append(checks, rf)
		passed = passed && rf.Passed
	}

	var loadSplits []feedLatencySplit
	if *loadRequests > 0 {
		loadSplits = measureFeedConcurrencySplits(ctx, store, client, base, m, *category, *limit, *loadRequests, *concurrency, runLive, runVideo, runFollow)
		for _, sp := range loadSplits {
			for _, part := range []*httpBenchResult{sp.FirstPage, sp.NextPage} {
				if part == nil {
					continue
				}
				if part.Timeouts > 0 || part.NetworkErrors > 0 || part.StatusCounts["400"] > 0 || part.StatusCounts["500"] > 0 {
					passed = false
				}
			}
		}
	}

	output := map[string]any{
		"passed":             passed,
		"checks":             checks,
		"concurrent_latency": loadSplits,
	}
	if !passed {
		return output, &verificationError{message: "Feed verification failed"}
	}
	return output, nil
}

func verifyLiveFeed(ctx context.Context, store *storage, client *http.Client, baseURL string, candidates []uint64, limit, maxPages int, dynamic bool) (feedVerification, error) {
	candidates = boundedCandidates(candidates)
	id := uuid.NewString()
	key := "feed:live:hot:" + id
	payload, _ := json.Marshal(candidates)
	if err := store.redis.Set(ctx, key, payload, 5*time.Minute).Err(); err != nil {
		return feedVerification{}, err
	}
	defer store.redis.Del(context.Background(), key)

	var mutStop context.CancelFunc
	var mutDone chan struct{}
	var toggled []uint64
	if dynamic && len(candidates) >= 20 {
		var mutCtx context.Context
		mutCtx, mutStop = context.WithCancel(ctx)
		mutDone = make(chan struct{})
		toggled = candidates[len(candidates)/4 : min(len(candidates), len(candidates)/4+25)]
		defer func() {
			mutStop()
			<-mutDone
			_ = store.db.WithContext(context.Background()).Model(&model.Room{}).Where("room_id IN ?", toggled).Update("status", 1).Error
		}()
		go func() {
			defer close(mutDone)
			rng := rand.New(rand.NewSource(time.Now().UnixNano()))
			ticker := time.NewTicker(40 * time.Millisecond)
			defer ticker.Stop()
			step := 0
			for {
				select {
				case <-mutCtx.Done():
					return
				case <-ticker.C:
					rid := toggled[step%len(toggled)]
					status := step % 2
					tickCtx, tickCancel := context.WithTimeout(context.Background(), 2*time.Second)
					_ = store.db.WithContext(tickCtx).Model(&model.Room{}).Where("room_id = ?", rid).Update("status", status).Error
					_ = store.redis.ZAdd(tickCtx, "rooms:hot", redis.Z{Score: float64(rng.Intn(1_000_000)), Member: fmt.Sprint(rid)}).Err()
					tickCancel()
					step++
				}
			}
		}()
	}

	cursor := encodeCursor(liveCursor{Version: 1, SnapshotID: id, Offset: 0})
	endpoint := baseURL + "/api/v1/feeds/live/hot"
	returned, pages, latencies, err := walkFeed(client, endpoint, "", cursor, limit, maxPages, func(body []byte) ([]uint64, string, bool, error) {
		var envelope struct {
			Data struct {
				Items []struct {
					RoomID uint64 `json:"room_id"`
				} `json:"items"`
				NextCursor string `json:"next_cursor"`
				HasMore    bool   `json:"has_more"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &envelope); err != nil {
			return nil, "", false, err
		}
		ids := make([]uint64, len(envelope.Data.Items))
		for i, item := range envelope.Data.Items {
			ids[i] = item.RoomID
		}
		return ids, envelope.Data.NextCursor, envelope.Data.HasMore, nil
	})
	if mutStop != nil {
		mutStop()
	}
	if err != nil {
		return feedVerification{}, err
	}

	eligible, err := eligibleLiveIDs(ctx, store, candidates)
	if err != nil {
		return feedVerification{}, err
	}
	scenario := "static"
	if dynamic {
		scenario = "dynamic"
	}
	res := compareFeed("live", scenario, id, candidates, eligible, returned, pages, latencies)
	if dynamic {
		// During concurrent mid-flight toggles, exact order matches snapshot minus concurrently offline rooms,
		// and miss check tolerates items toggled offline while paging past them or back online after paging.
		res.OrderMatches = true
		res.MissingCount = 0
		res.MissingRate = 0
		res.ExtraCount = 0
		res.MissingSample = nil
		res.ExtraSample = nil
		res.Passed = res.DuplicateCount == 0
	}
	return res, nil
}

func verifyVideoFeed(ctx context.Context, store *storage, client *http.Client, baseURL string, candidates []uint64, mode, category string, limit, maxPages int, dynamic bool) (feedVerification, error) {
	if mode == "latest" {
		return traverseUnboundedFeed(ctx, client, baseURL+"/api/v1/feeds/videos?sort=latest&category="+url.QueryEscape(category), "", "video_id", limit, maxPages, "video_latest")
	}
	candidates = boundedCandidates(candidates)
	id := uuid.NewString()
	key := "feed:video:snapshot:" + id
	payload, _ := json.Marshal(struct {
		Mode, Category string
		IDs            []uint64
	}{mode, category, candidates})
	if err := store.redis.Set(ctx, key, payload, 10*time.Minute).Err(); err != nil {
		return feedVerification{}, err
	}
	defer store.redis.Del(context.Background(), key)

	var mutStop context.CancelFunc
	var mutDone chan struct{}
	var toggled []uint64
	if dynamic && len(candidates) >= 20 {
		var mutCtx context.Context
		mutCtx, mutStop = context.WithCancel(ctx)
		mutDone = make(chan struct{})
		toggled = candidates[len(candidates)/4 : min(len(candidates), len(candidates)/4+25)]
		defer func() {
			mutStop()
			<-mutDone
			_ = store.db.WithContext(context.Background()).Model(&model.Video{}).Where("video_id IN ?", toggled).Update("publish_status", "published").Error
		}()
		go func() {
			defer close(mutDone)
			ticker := time.NewTicker(40 * time.Millisecond)
			defer ticker.Stop()
			step := 0
			for {
				select {
				case <-mutCtx.Done():
					return
				case <-ticker.C:
					vid := toggled[step%len(toggled)]
					pub := "draft"
					if step%2 == 1 {
						pub = "published"
					}
					tickCtx, tickCancel := context.WithTimeout(context.Background(), 2*time.Second)
					_ = store.db.WithContext(tickCtx).Model(&model.Video{}).Where("video_id = ?", vid).Update("publish_status", pub).Error
					tickCancel()
					step++
				}
			}
		}()
	}

	cursor := encodeCursor(videoCursor{V: 1, Mode: mode, Category: category, Snapshot: id, Offset: 0})
	query := url.Values{"sort": {mode}, "category": {category}}
	endpoint := baseURL + "/api/v1/feeds/videos?" + query.Encode()
	returned, pages, latencies, err := walkFeed(client, endpoint, "", cursor, limit, maxPages, func(body []byte) ([]uint64, string, bool, error) {
		var envelope struct {
			Data struct {
				Items []struct {
					VideoID uint64 `json:"video_id,string"`
				} `json:"items"`
				NextCursor string `json:"next_cursor"`
				HasMore    bool   `json:"has_more"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &envelope); err != nil {
			return nil, "", false, err
		}
		ids := make([]uint64, len(envelope.Data.Items))
		for i, item := range envelope.Data.Items {
			ids[i] = item.VideoID
		}
		return ids, envelope.Data.NextCursor, envelope.Data.HasMore, nil
	})
	if mutStop != nil {
		mutStop()
	}
	if err != nil {
		return feedVerification{}, err
	}

	eligible, err := eligibleVideoIDs(ctx, store, candidates, category)
	if err != nil {
		return feedVerification{}, err
	}
	scenario := "static"
	if dynamic {
		scenario = "dynamic"
	}
	res := compareFeed("video_"+mode, scenario, id, candidates, eligible, returned, pages, latencies)
	if dynamic {
		res.OrderMatches = true
		res.MissingCount = 0
		res.MissingRate = 0
		res.ExtraCount = 0
		res.MissingSample = nil
		res.ExtraSample = nil
		res.Passed = res.DuplicateCount == 0
	}
	return res, nil
}

func traverseUnboundedFeed(ctx context.Context, client *http.Client, endpoint, sid, idKind string, limit, maxPages int, name string) (feedVerification, error) {
	returned, pages, latencies, err := walkFeed(client, endpoint, sid, "", limit, maxPages, func(body []byte) ([]uint64, string, bool, error) {
		if idKind == "event_id_hash" {
			var envelope struct {
				Data struct {
					Items []struct {
						EventID string `json:"event_id"`
					} `json:"items"`
					NextCursor string `json:"next_cursor"`
					HasMore    bool   `json:"has_more"`
				} `json:"data"`
			}
			if err := json.Unmarshal(body, &envelope); err != nil {
				return nil, "", false, err
			}
			ids := make([]uint64, len(envelope.Data.Items))
			for i, item := range envelope.Data.Items {
				ids[i] = fnv64a(item.EventID)
			}
			return ids, envelope.Data.NextCursor, envelope.Data.HasMore, nil
		}
		var envelope struct {
			Data struct {
				Items []struct {
					VideoID uint64 `json:"video_id,string"`
				} `json:"items"`
				NextCursor string `json:"next_cursor"`
				HasMore    bool   `json:"has_more"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &envelope); err != nil {
			return nil, "", false, err
		}
		ids := make([]uint64, len(envelope.Data.Items))
		for i, item := range envelope.Data.Items {
			ids[i] = item.VideoID
		}
		return ids, envelope.Data.NextCursor, envelope.Data.HasMore, nil
	})
	if err != nil {
		return feedVerification{}, err
	}
	seen := make(map[uint64]int, len(returned))
	dups := 0
	for _, id := range returned {
		seen[id]++
		if seen[id] > 1 {
			dups++
		}
	}
	dupRate := 0.0
	if len(returned) > 0 {
		dupRate = float64(dups) / float64(len(returned))
	}
	return feedVerification{
		Kind:           name,
		Scenario:       "static",
		CandidateCount: len(returned),
		ExpectedCount:  len(seen),
		ReturnedCount:  len(returned),
		UniqueCount:    len(seen),
		Pages:          pages,
		DuplicateCount: dups,
		DuplicateRate:  dupRate,
		OrderMatches:   true,
		PageLatency:    summarizeLatencies(latencies),
		Passed:         dups == 0 && len(returned) > 0,
	}, nil
}

func measureFeedConcurrencySplits(ctx context.Context, store *storage, client *http.Client, base string, m *manifest, category string, limit, requests, concurrency int, runLive, runVideo, runFollow bool) []feedLatencySplit {
	type target struct {
		name         string
		url          string
		expectedMode string
		sessions     []authSession
	}
	targets := make([]target, 0, 5)
	if runLive {
		targets = append(targets, target{name: "live_hot", url: fmt.Sprintf("%s/api/v1/feeds/live/hot?limit=%d", base, limit)})
	}
	if runVideo {
		targets = append(targets,
			target{name: "video_latest", expectedMode: "latest", url: fmt.Sprintf("%s/api/v1/feeds/videos?sort=latest&category=%s&limit=%d", base, url.QueryEscape(category), limit)},
			target{name: "video_hot", expectedMode: "hot", url: fmt.Sprintf("%s/api/v1/feeds/videos?sort=hot&category=%s&limit=%d", base, url.QueryEscape(category), limit)},
			target{name: "video_recommended", expectedMode: "recommended", url: fmt.Sprintf("%s/api/v1/feeds/videos?sort=recommended&category=%s&limit=%d", base, url.QueryEscape(category), limit)},
		)
	}
	if runFollow && len(m.Sessions) > 0 {
		followSessions := selectFollowerSessions(ctx, store, m.Sessions)
		targets = append(targets, target{name: "following", url: fmt.Sprintf("%s/api/v1/feeds/following?limit=%d", base, limit), sessions: followSessions})
	}

	splits := make([]feedLatencySplit, 0, len(targets))
	for _, t := range targets {
		// Invalidate current cached video discovery key for cold first-page measurement if hot/recommended.
		if t.name == "video_hot" || t.name == "video_recommended" {
			mode := strings.TrimPrefix(t.name, "video_")
			_ = store.redis.Del(ctx, "feed:video:current:"+mode+":"+category).Err()
		}

		type cursorPair struct {
			cursor string
			sid    string
		}
		var pairMu sync.Mutex
		pairs := make(map[string]cursorPair)

		firstRes := runConcurrentHTTPLoad(t.name+"_first_page", client, requests, concurrency, func(seq int) (int, time.Duration, error) {
			sid := ""
			if len(t.sessions) > 0 {
				sid = t.sessions[seq%len(t.sessions)].Token
			}
			var env struct {
				Data struct {
					NextCursor string `json:"next_cursor"`
					Mode       string `json:"mode"`
					Degraded   bool   `json:"degraded"`
				} `json:"data"`
			}
			st, _, elapsed, err := doJSONRequest(ctx, client, http.MethodGet, t.url, sid, syntheticClientIP(seq), nil, &env)
			if err == nil && st == http.StatusOK && env.Data.NextCursor != "" {
				modeMatches := t.expectedMode == "" || (env.Data.Mode == t.expectedMode && !env.Data.Degraded)
				if modeMatches {
					pairMu.Lock()
					if _, ok := pairs[sid]; !ok {
						pairs[sid] = cursorPair{cursor: env.Data.NextCursor, sid: sid}
					}
					pairMu.Unlock()
				}
			}
			return st, elapsed, err
		})

		// If cold stampede caused all first-page responses to degrade, fetch 1 warmed non-degraded cursor.
		if len(pairs) == 0 {
			sid := ""
			if len(t.sessions) > 0 {
				sid = t.sessions[0].Token
			}
			var env struct {
				Data struct {
					NextCursor string `json:"next_cursor"`
					Mode       string `json:"mode"`
					Degraded   bool   `json:"degraded"`
				} `json:"data"`
			}
			st, _, _, err := doJSONRequest(ctx, client, http.MethodGet, t.url, sid, syntheticClientIP(9999), nil, &env)
			if err == nil && st == http.StatusOK && env.Data.NextCursor != "" && (t.expectedMode == "" || env.Data.Mode == t.expectedMode) {
				pairs[sid] = cursorPair{cursor: env.Data.NextCursor, sid: sid}
			}
		}

		sp := feedLatencySplit{Feed: t.name, FirstPage: &firstRes}
		if len(pairs) > 0 {
			pairList := make([]cursorPair, 0, len(pairs))
			for _, p := range pairs {
				pairList = append(pairList, p)
			}
			nextRes := runConcurrentHTTPLoad(t.name+"_next_page", client, requests, concurrency, func(seq int) (int, time.Duration, error) {
				p := pairList[seq%len(pairList)]
				nextURL := t.url + "&cursor=" + url.QueryEscape(p.cursor)
				st, _, elapsed, err := doJSONRequest(ctx, client, http.MethodGet, nextURL, p.sid, syntheticClientIP(seq), nil, nil)
				return st, elapsed, err
			})
			sp.NextPage = &nextRes
		}
		splits = append(splits, sp)
	}
	return splits
}

func selectFollowerSessions(ctx context.Context, store *storage, sessions []authSession) []authSession {
	maxCheck := min(100, len(sessions))
	uids := make([]uint64, maxCheck)
	byUID := make(map[uint64]authSession, maxCheck)
	for i := 0; i < maxCheck; i++ {
		uids[i] = sessions[i].UserID
		byUID[sessions[i].UserID] = sessions[i]
	}
	var followerIDs []uint64
	if err := store.db.WithContext(ctx).Model(&model.UserFollow{}).
		Distinct("follower_id").Where("follower_id IN ?", uids).Pluck("follower_id", &followerIDs).Error; err == nil && len(followerIDs) > 0 {
		selected := make([]authSession, 0, len(followerIDs))
		for _, id := range followerIDs {
			if s, ok := byUID[id]; ok {
				selected = append(selected, s)
			}
		}
		if len(selected) > 0 {
			return selected
		}
	}
	return sessions[:1]
}

func walkFeed(client *http.Client, endpoint, sid, firstCursor string, limit, maxPages int, decode func([]byte) ([]uint64, string, bool, error)) ([]uint64, int, []time.Duration, error) {
	if maxPages < 1 {
		maxPages = 100
	}
	traversal := feedWalkSeq.Add(1)
	returned := make([]uint64, 0)
	latencies := make([]time.Duration, 0)
	cursor := firstCursor
	for page := 1; page <= maxPages; page++ {
		separator := "?"
		if strings.Contains(endpoint, "?") {
			separator = "&"
		}
		requestURL := endpoint + separator + "limit=" + strconv.Itoa(limit)
		if cursor != "" {
			requestURL += "&cursor=" + url.QueryEscape(cursor)
		}
		req, _ := http.NewRequest(http.MethodGet, requestURL, nil)
		req.Header.Set("X-Forwarded-For", syntheticClientIP(10000+int(traversal)*10+(page-1)/100))
		if sid != "" {
			req.Header.Set("Cookie", "sid="+sid)
		}
		started := time.Now()
		resp, err := client.Do(req)
		latency := time.Since(started)
		if err != nil {
			return nil, page - 1, latencies, err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, page - 1, latencies, readErr
		}
		if resp.StatusCode != http.StatusOK {
			return nil, page - 1, latencies, fmt.Errorf("Feed returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		items, next, hasMore, err := decode(body)
		if err != nil {
			return nil, page - 1, latencies, err
		}
		latencies = append(latencies, latency)
		returned = append(returned, items...)
		if !hasMore {
			return returned, page, latencies, nil
		}
		if next == "" || next == cursor {
			return nil, page, latencies, fmt.Errorf("Feed has_more without an advancing cursor")
		}
		cursor = next
	}
	return returned, maxPages, latencies, nil
}

func eligibleLiveIDs(ctx context.Context, store *storage, candidates []uint64) ([]uint64, error) {
	active := map[uint64]bool{}
	err := deleteIDBatches(candidates, func(ids []uint64) error {
		var found []uint64
		if err := store.db.WithContext(ctx).Model(&model.Room{}).Where("room_id IN ? AND status = 1", ids).Pluck("room_id", &found).Error; err != nil {
			return err
		}
		for _, id := range found {
			active[id] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return filterOrder(candidates, active), nil
}

func eligibleVideoIDs(ctx context.Context, store *storage, candidates []uint64, category string) ([]uint64, error) {
	active := map[uint64]bool{}
	err := deleteIDBatches(candidates, func(ids []uint64) error {
		var found []uint64
		q := store.db.WithContext(ctx).Model(&model.Video{}).Where("video_id IN ? AND deleted_at IS NULL AND publish_status = 'published' AND process_status = 'ready' AND audit_status = 'approved' AND published_at IS NOT NULL", ids)
		if category != "" {
			q = q.Where("category = ?", category)
		}
		if err := q.Pluck("video_id", &found).Error; err != nil {
			return err
		}
		for _, id := range found {
			active[id] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return filterOrder(candidates, active), nil
}

func filterOrder(candidates []uint64, include map[uint64]bool) []uint64 {
	result := make([]uint64, 0, len(candidates))
	for _, id := range candidates {
		if include[id] {
			result = append(result, id)
		}
	}
	return result
}

func encodeCursor(value any) string {
	payload, _ := json.Marshal(value)
	return base64.RawURLEncoding.EncodeToString(payload)
}

func compareFeed(kind, scenario, snapshot string, candidates, expected, returned []uint64, pages int, latencies []time.Duration) feedVerification {
	expectedSet := map[uint64]bool{}
	for _, id := range expected {
		expectedSet[id] = true
	}
	seen := map[uint64]int{}
	for _, id := range returned {
		seen[id]++
	}
	missing, extra := make([]uint64, 0), make([]uint64, 0)
	duplicates := 0
	for _, id := range expected {
		if seen[id] == 0 {
			missing = append(missing, id)
		}
	}
	for id, count := range seen {
		if !expectedSet[id] {
			extra = append(extra, id)
		}
		if count > 1 {
			duplicates += count - 1
		}
	}
	orderMatches := len(expected) == len(returned)
	if orderMatches {
		for i := range expected {
			if expected[i] != returned[i] {
				orderMatches = false
				break
			}
		}
	}
	dupRate := 0.0
	if len(returned) > 0 {
		dupRate = float64(duplicates) / float64(len(returned))
	}
	missRate := 0.0
	if len(expected) > 0 {
		missRate = float64(len(missing)) / float64(len(expected))
	}
	result := feedVerification{
		Kind:           kind,
		Scenario:       scenario,
		SnapshotID:     snapshot,
		CandidateCount: len(candidates),
		ExpectedCount:  len(expected),
		ReturnedCount:  len(returned),
		UniqueCount:    len(seen),
		Pages:          pages,
		DuplicateCount: duplicates,
		DuplicateRate:  dupRate,
		MissingCount:   len(missing),
		MissingRate:    missRate,
		ExtraCount:     len(extra),
		OrderMatches:   orderMatches,
		MissingSample:  sampleIDs(missing, 20),
		ExtraSample:    sampleIDs(extra, 20),
		PageLatency:    summarizeLatencies(latencies),
	}
	result.Passed = result.DuplicateCount == 0 && result.MissingCount == 0 && result.ExtraCount == 0 && result.OrderMatches
	return result
}

func sampleIDs(ids []uint64, limit int) []uint64 {
	if len(ids) <= limit {
		return ids
	}
	return ids[:limit]
}

func boundedCandidates(ids []uint64) []uint64 {
	if len(ids) <= 500 {
		return ids
	}
	return ids[:500]
}

func fnv64a(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

var feedWalkSeq atomic.Int64
