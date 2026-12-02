package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"live-stream/internal/model"
)

type seedResult struct {
	Namespace string         `json:"namespace"`
	Manifest  string         `json:"manifest"`
	Counts    map[string]int `json:"counts"`
	Replay    replayFixture  `json:"replay"`
}

func runSeed(args []string) (any, error) {
	fs := newFlagSet("seed")
	confirm := fs.Bool("confirm-test-data", false, "required: acknowledge writes to configured MySQL and Redis")
	usersN := fs.Int("users", 1000, "users to create (plus 1 dedicated admin)")
	roomsN := fs.Int("rooms", 500, "active rooms to create (must not exceed users)")
	videosN := fs.Int("videos", 500, "public videos to create")
	followsN := fs.Int("follows", -1, "follow edges from primary viewer (-1 = min(users,1000))")
	commentsN := fs.Int("comments", 10000, "total comments (or root count when --replies-per-root >= 0)")
	repliesPerRoot := fs.Int("replies-per-root", -1, "replies per root comment (-1 = legacy 4:1 split of --comments)")
	likesPerComment := fs.Int("likes-per-comment", 2, "distinct likes per comment")
	totalCommentLikes := fs.Int("total-comment-likes", -1, "exact total comment likes override (-1 = comments * likes-per-comment)")
	danmasN := fs.Int("danmas", 2000, "danmaku rows for Replay fixtures")
	sessionsN := fs.Int("sessions", -1, "Redis login sessions to pre-create (-1 = min(users,500))")
	manifestPath := fs.String("manifest", "", "manifest output path")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if !*confirm {
		return nil, fmt.Errorf("refusing to write data without --confirm-test-data")
	}
	if *usersN < 2 || *roomsN < 1 || *videosN < 1 || *commentsN < 0 || *danmasN < 2 || *roomsN > *usersN || *likesPerComment < 0 || *likesPerComment > *usersN {
		return nil, fmt.Errorf("invalid counts: require users>=2, users>=rooms>=1, videos>=1, danmas>=2, 0<=likes-per-comment<=users")
	}
	if *followsN < 0 {
		*followsN = min(*usersN, 1000)
	}
	if *followsN > *usersN {
		*followsN = *usersN
	}
	if *sessionsN < 0 {
		*sessionsN = min(*usersN, 500)
	}
	if *sessionsN > *usersN {
		*sessionsN = *usersN
	}

	namespace := "rb" + time.Now().Format("20060102T150405") + uuid.NewString()[:6]
	if *manifestPath == "" {
		*manifestPath = filepath.Join("test-results", namespace+"-manifest.json")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	store, err := openStorage(ctx)
	if err != nil {
		return nil, err
	}
	defer store.close()

	m := &manifest{Version: 1, Namespace: namespace, CreatedAt: time.Now().UTC()}
	flushManifest := func() error {
		return writeManifest(*manifestPath, m)
	}

	// 1. Seed users (chunked batches) + 1 dedicated admin user at the tail.
	totalUsers := *usersN + 1
	users := make([]model.User, totalUsers)
	for i := 0; i < *usersN; i++ {
		users[i] = model.User{
			Role: "user", UserName: fmt.Sprintf("%s_u_%06d", namespace, i),
			UserEmail:    fmt.Sprintf("%s_u_%06d@example.invalid", namespace, i),
			PasswordHash: "resume-bench-not-for-login",
		}
	}
	users[*usersN] = model.User{
		Role: "admin", UserName: fmt.Sprintf("%s_admin", namespace),
		UserEmail:    fmt.Sprintf("%s_admin@example.invalid", namespace),
		PasswordHash: "resume-bench-not-for-login",
	}
	if err := insertBatchedTX(ctx, store.db, users, 1000, func(chunk []model.User) {
		for _, u := range chunk {
			m.UserIDs = append(m.UserIDs, u.UserID)
		}
	}); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert users: %w", err)
	}
	for i := range users {
		users[i].UserID = m.UserIDs[i]
	}
	adminUser := users[*usersN]
	regularUsers := users[:*usersN]
	if err := flushManifest(); err != nil {
		return nil, err
	}

	now := time.Now().UTC().Truncate(time.Microsecond)

	// 2. Seed rooms.
	rooms := make([]model.Room, *roomsN)
	for i := range rooms {
		started := now.Add(-time.Duration(i%300) * time.Second)
		rooms[i] = model.Room{
			OwnerID: regularUsers[i].UserID, RoomTitle: fmt.Sprintf("%s live %06d", namespace, i),
			Status: 1, StartAt: &started, LikeCount: int64(*roomsN - i), PlayURL: "/bench/live.m3u8",
		}
	}
	if err := insertBatchedTX(ctx, store.db, rooms, 1000, func(chunk []model.Room) {
		for _, r := range chunk {
			m.RoomIDs = append(m.RoomIDs, r.RoomID)
		}
	}); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert rooms: %w", err)
	}
	for i := range rooms {
		rooms[i].RoomID = m.RoomIDs[i]
	}
	if err := flushManifest(); err != nil {
		return nil, err
	}

	// 3. Seed videos (with video_metrics for hot ranking coverage).
	videos := make([]model.Video, *videosN)
	for i := range videos {
		published := now.Add(-time.Duration(i) * time.Millisecond)
		videos[i] = model.Video{
			OwnerID: regularUsers[i%len(regularUsers)].UserID, Category: "technology",
			Title: fmt.Sprintf("%s video %06d", namespace, i), Description: "resume benchmark fixture",
			CoverURL: "/bench/cover.jpg", PlayURL: "/bench/video.mp4", MediaFile: "bench.mp4", DurationMS: 120000,
			ProcessStatus: "ready", PublishStatus: "published", AuditStatus: "approved", ContentVersion: 1,
			PublishedAt: &published, SubmittedAt: &published,
		}
	}
	if err := insertBatchedTX(ctx, store.db, videos, 1000, func(chunk []model.Video) {
		for _, v := range chunk {
			m.VideoIDs = append(m.VideoIDs, v.VideoID)
		}
	}); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert videos: %w", err)
	}
	for i := range videos {
		videos[i].VideoID = m.VideoIDs[i]
	}
	if err := flushManifest(); err != nil {
		return nil, err
	}

	// 4. Seed root & reply comments.
	var rootCount, replyCount int
	if *repliesPerRoot >= 0 {
		rootCount = *commentsN
		replyCount = rootCount * *repliesPerRoot
	} else {
		rootCount = *commentsN
		if rootCount > 0 {
			rootCount = (rootCount*4 + 4) / 5
		}
		replyCount = *commentsN - rootCount
	}
	totalComments := rootCount + replyCount

	commentLikeTargets := make([]int, totalComments)
	actualCommentLikes := 0
	if *totalCommentLikes >= 0 {
		if totalComments > 0 {
			for k := 0; k < *totalCommentLikes; k++ {
				idx := k % totalComments
				if commentLikeTargets[idx] < len(regularUsers) {
					commentLikeTargets[idx]++
					actualCommentLikes++
				}
			}
		}
	} else {
		for idx := range commentLikeTargets {
			commentLikeTargets[idx] = *likesPerComment
			actualCommentLikes += *likesPerComment
		}
	}

	rootReplyTargets := make([]int64, rootCount)
	if replyCount > 0 && rootCount > 0 {
		for i := 0; i < replyCount; i++ {
			rootIdx := i % rootCount
			if *repliesPerRoot > 0 {
				rootIdx = i / (*repliesPerRoot)
			}
			rootReplyTargets[rootIdx]++
		}
	}

	roots := make([]model.Comment, rootCount)
	for i := range roots {
		video := videos[i%len(videos)]
		roots[i] = model.Comment{
			VideoID: video.VideoID, TargetType: model.CommentTargetVideo, TargetID: video.VideoID,
			UserID: regularUsers[i%len(regularUsers)].UserID, RequestID: uuid.NewString(),
			Content: fmt.Sprintf("%s root %06d", namespace, i), CreatedAt: now.Add(time.Duration(i) * time.Microsecond),
			Version: 1, AuditStatus: "approved", LikeCount: int64(commentLikeTargets[i]), ReplyCount: rootReplyTargets[i],
		}
	}
	if err := insertBatchedTX(ctx, store.db, roots, 1000, func(chunk []model.Comment) {
		for _, c := range chunk {
			m.RootCommentIDs = append(m.RootCommentIDs, c.ID)
			m.CommentIDs = append(m.CommentIDs, c.ID)
		}
	}); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert root comments: %w", err)
	}
	for i := range roots {
		roots[i].ID = m.RootCommentIDs[i]
	}

	replies := make([]model.Comment, replyCount)
	if replyCount > 0 && len(roots) > 0 {
		for i := range replies {
			var root model.Comment
			if *repliesPerRoot > 0 {
				root = roots[i/(*repliesPerRoot)]
			} else {
				root = roots[i%len(roots)]
			}
			replies[i] = model.Comment{
				VideoID: root.TargetID, TargetType: root.TargetType, TargetID: root.TargetID,
				UserID: regularUsers[(i+1)%len(regularUsers)].UserID, RootID: root.ID, ParentID: root.ID, ReplyToUserID: root.UserID,
				RequestID: uuid.NewString(), Content: fmt.Sprintf("%s reply %06d", namespace, i),
				CreatedAt: now.Add(time.Duration(rootCount+i) * time.Microsecond), Version: 1, AuditStatus: "approved",
				LikeCount: int64(commentLikeTargets[rootCount+i]),
			}
		}
		if err := insertBatchedTX(ctx, store.db, replies, 1000, func(chunk []model.Comment) {
			for _, c := range chunk {
				m.CommentIDs = append(m.CommentIDs, c.ID)
			}
		}); err != nil {
			_ = flushManifest()
			return nil, fmt.Errorf("insert reply comments: %w", err)
		}
	}
	if err := flushManifest(); err != nil {
		return nil, err
	}

	// 5. Seed comment likes in chunked batches (never build giant slice if large).
	if actualCommentLikes > 0 && len(m.CommentIDs) > 0 {
		batch := make([]model.CommentLike, 0, 2000)
		flushLikes := func() error {
			if len(batch) == 0 {
				return nil
			}
			if err := store.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
				return tx.Create(&batch).Error
			}); err != nil {
				return err
			}
			batch = batch[:0]
			return nil
		}
		for i, cid := range m.CommentIDs {
			cnt := commentLikeTargets[i]
			for j := 0; j < cnt; j++ {
				batch = append(batch, model.CommentLike{
					CommentID: cid, UserID: regularUsers[(i+j)%len(regularUsers)].UserID, CreatedAt: now,
				})
				if len(batch) >= 2000 {
					if err := flushLikes(); err != nil {
						_ = flushManifest()
						return nil, fmt.Errorf("insert comment likes: %w", err)
					}
				}
			}
		}
		if err := flushLikes(); err != nil {
			_ = flushManifest()
			return nil, fmt.Errorf("insert comment likes: %w", err)
		}
	}

	// 6. Seed content likes & content stats for videos.
	contentLikes := make([]model.ContentLike, len(videos))
	contentStats := make([]model.ContentStat, len(videos))
	for i, video := range videos {
		contentLikes[i] = model.ContentLike{TargetType: "video", TargetID: video.VideoID, UserID: regularUsers[(i+1)%len(regularUsers)].UserID, CreatedAt: now}
		contentStats[i] = model.ContentStat{TargetType: "video", TargetID: video.VideoID, LikeCount: 1}
	}
	if err := insertBatchedTX(ctx, store.db, contentLikes, 1000, nil); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert content likes: %w", err)
	}
	if err := insertBatchedTX(ctx, store.db, contentStats, 1000, nil); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert content stats: %w", err)
	}

	// 7. Seed feed events and user follows (primary viewer follows --follows authors).
	feedEvents := make([]model.FeedEvent, len(videos))
	for i, video := range videos {
		published := *video.PublishedAt
		feedEvents[i] = model.FeedEvent{ContentEvent: model.ContentEvent{
			EventID: uuid.NewString(), BusinessKey: fmt.Sprintf("%s:video:%d", namespace, video.VideoID), ActorID: video.OwnerID,
			EventType: "video.published", TargetID: video.VideoID, PublishedAt: published,
		}}
	}
	if err := insertBatchedTX(ctx, store.db, feedEvents, 1000, func(chunk []model.FeedEvent) {
		for _, fe := range chunk {
			m.FeedEventIDs = append(m.FeedEventIDs, fe.ID)
		}
	}); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert feed events: %w", err)
	}

	followRows := make([]model.UserFollow, 0, *followsN)
	if *followsN > 0 && len(regularUsers) > 1 {
		primaryCap := min(*followsN, min(len(regularUsers)-1, 300))
		for i := 1; i <= primaryCap && len(followRows) < *followsN; i++ {
			followRows = append(followRows, model.UserFollow{FollowerID: regularUsers[0].UserID, FolloweeID: regularUsers[i].UserID, CreatedAt: now})
		}
		followerSlots := min(*sessionsN, len(regularUsers))
		for round := 0; len(followRows) < *followsN && followerSlots > 1; round++ {
			addedInRound := false
			for fIdx := 1; fIdx < followerSlots && len(followRows) < *followsN; fIdx++ {
				targetIdx := (fIdx + 1 + round) % len(regularUsers)
				if targetIdx == fIdx {
					targetIdx = (targetIdx + 1) % len(regularUsers)
				}
				if round >= len(regularUsers)-1 {
					continue
				}
				followRows = append(followRows, model.UserFollow{
					FollowerID: regularUsers[fIdx].UserID,
					FolloweeID: regularUsers[targetIdx].UserID,
					CreatedAt:  now,
				})
				addedInRound = true
			}
			if !addedInRound {
				break
			}
		}
	}
	if err := insertBatchedTX(ctx, store.db, followRows, 1000, nil); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert user follows: %w", err)
	}
	m.FollowCount = len(followRows)

	// 8. Seed default favorite folders for session users.
	folders := make([]model.FavoriteFolder, *sessionsN)
	for i := 0; i < *sessionsN; i++ {
		folders[i] = model.FavoriteFolder{
			OwnerID: regularUsers[i].UserID, Slot: "default", Name: "默认收藏夹", IsDefault: true, CreatedAt: now,
		}
	}
	if err := insertBatchedTX(ctx, store.db, folders, 1000, func(chunk []model.FavoriteFolder) {
		for _, f := range chunk {
			m.FolderIDs = append(m.FolderIDs, f.ID)
		}
	}); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert favorite folders: %w", err)
	}
	for i := range folders {
		folders[i].ID = m.FolderIDs[i]
	}

	// 9. Seed Danmaku rows for Replay fixtures.
	roomID := rooms[0].RoomID
	danmas := make([]model.Danma, *danmasN)
	for i := range danmas {
		created := now.Add(time.Duration(i) * time.Microsecond)
		danmas[i] = model.Danma{
			MessageID: fmt.Sprintf("%s-d-%08d", namespace, i+1), RoomID: roomID, RoomSeq: uint64(i + 1),
			UserID: regularUsers[i%len(regularUsers)].UserID, UserName: regularUsers[i%len(regularUsers)].UserName,
			Content: fmt.Sprintf("bench danmaku %d", i+1), CreatedAt: created,
		}
	}
	if err := insertBatchedTX(ctx, store.db, danmas, 1000, func(chunk []model.Danma) {
		for _, d := range chunk {
			m.DanmaIDs = append(m.DanmaIDs, d.ID)
		}
	}); err != nil {
		_ = flushManifest()
		return nil, fmt.Errorf("insert danmaku: %w", err)
	}

	// 10. Generate Redis sessions (admin + N test users) & Replay/Hot-ranking fixtures.
	recentKey := fmt.Sprintf("room:recent:%d", rooms[0].RoomID)
	oldest := max(1, len(danmas)-999)
	m.RedisKeys = []string{recentKey}
	m.Replay = replayFixture{RoomID: rooms[0].RoomID, RedisAfterSeq: uint64(oldest), MySQLAfterSeq: 0, RecentRedisKey: recentKey}

	adminToken, err := randomHexToken()
	if err != nil {
		return nil, err
	}
	m.AdminSession = authSession{UserID: adminUser.UserID, UserName: adminUser.UserName, Token: adminToken}
	m.SessionRedisKeys = append(m.SessionRedisKeys, sessionRedisKey(adminToken))

	m.Sessions = make([]authSession, *sessionsN)
	sessionIndexByUID := make(map[uint64]int, *sessionsN)
	for i := 0; i < *sessionsN; i++ {
		tok, err := randomHexToken()
		if err != nil {
			return nil, err
		}
		m.Sessions[i] = authSession{
			UserID: regularUsers[i].UserID, UserName: regularUsers[i].UserName,
			Token: tok, FolderID: folders[i].ID,
		}
		sessionIndexByUID[regularUsers[i].UserID] = i
		m.SessionRedisKeys = append(m.SessionRedisKeys, sessionRedisKey(tok))
	}
	followerIdxSeen := make(map[int]bool, len(m.Sessions))
	for _, fr := range followRows {
		if idx, ok := sessionIndexByUID[fr.FollowerID]; ok && !followerIdxSeen[idx] {
			followerIdxSeen[idx] = true
			m.FollowerSessionIndices = append(m.FollowerSessionIndices, idx)
		}
	}
	m.Scale = seedScale{
		Users: totalUsers, Rooms: len(rooms), Videos: len(videos), Follows: m.FollowCount,
		RootComments: rootCount, ReplyComments: replyCount, CommentLikes: actualCommentLikes,
		Danmas: len(danmas), Sessions: len(m.Sessions),
	}

	if err := flushManifest(); err != nil {
		return nil, fmt.Errorf("write manifest after MySQL commit: %w", err)
	}

	pipe := store.redis.Pipeline()
	pipe.Set(ctx, m.SessionRedisKeys[0], m.AdminSession.UserID, 7*24*time.Hour)
	for i, s := range m.Sessions {
		pipe.Set(ctx, m.SessionRedisKeys[i+1], s.UserID, 7*24*time.Hour)
	}
	for i, room := range rooms {
		pipe.ZAdd(ctx, "rooms:hot", redis.Z{Score: 1_000_000_000 - float64(i), Member: fmt.Sprint(room.RoomID)})
	}
	for i := oldest - 1; i < len(danmas); i++ {
		created := danmas[i].CreatedAt
		payload, marshalErr := json.Marshal(model.Message{
			MessageID: danmas[i].MessageID, RoomID: danmas[i].RoomID, RoomSeq: danmas[i].RoomSeq,
			UserID: danmas[i].UserID, UserName: danmas[i].UserName, Content: danmas[i].Content, Type: model.MsgTypeDanma, CreatedAt: &created,
		})
		if marshalErr != nil {
			return nil, marshalErr
		}
		pipe.ZAdd(ctx, recentKey, redis.Z{Score: float64(danmas[i].RoomSeq), Member: payload})
	}
	pipe.Expire(ctx, recentKey, 30*time.Minute)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("seed redis fixtures (cleanup manifest preserved at %s): %w", *manifestPath, err)
	}
	absManifest, _ := filepath.Abs(*manifestPath)
	return seedResult{
		Namespace: namespace, Manifest: absManifest, Replay: m.Replay,
		Counts: map[string]int{
			"users": totalUsers, "rooms": len(rooms), "videos": len(videos), "follows": m.FollowCount,
			"root_comments": rootCount, "reply_comments": replyCount, "comments": len(m.CommentIDs),
			"comment_likes": actualCommentLikes, "danmas": len(danmas), "feed_events": len(feedEvents),
			"sessions": len(m.Sessions),
		},
	}, nil
}

func insertBatchedTX[T any](ctx context.Context, db *gorm.DB, items []T, batchSize int, onBatch func([]T)) error {
	for start := 0; start < len(items); start += batchSize {
		end := min(start+batchSize, len(items))
		chunk := items[start:end]
		if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			return tx.Create(&chunk).Error
		}); err != nil {
			return err
		}
		if onBatch != nil {
			onBatch(chunk)
		}
	}
	return nil
}

func randomHexToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func sessionRedisKey(token string) string {
	h := sha256.Sum256([]byte(token))
	return "session:" + hex.EncodeToString(h[:])
}
