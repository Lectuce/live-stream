package repo

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"time"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"live-stream/internal/dao"
	"live-stream/internal/model"
)

var ErrCommentTarget = errors.New("invalid comment parent")
var ErrCommentClosed = errors.New("deleted comment cannot receive replies")
var ErrCommentRequest = errors.New("comment request ID reused with different content")

func publicCommentTarget(db *gorm.DB, targetType string, targetID uint64, lock bool) error {
	if lock {
		db = db.Clauses(clause.Locking{Strength: "SHARE"})
	}
	switch targetType {
	case model.CommentTargetVideo:
		var video model.Video
		return db.Select("video_id").Where("video_id = ? AND publish_status = 'published' AND process_status = 'ready' AND audit_status = 'approved'", targetID).First(&video).Error
	case model.CommentTargetPost:
		var post model.Post
		return db.Select("post_id").Where("post_id = ? AND status = 'published'", targetID).First(&post).Error
	default:
		return ErrCommentTarget
	}
}

func matchCommentRequest(comment *model.Comment, targetType string, targetID uint64, req model.CreateCommentRequest) error {
	if comment.DeletedAt != nil {
		return ErrCommentClosed
	}
	if comment.TargetType != targetType || comment.TargetID != targetID || comment.ParentID != req.ParentID || comment.Content != req.Content {
		return ErrCommentRequest
	}
	return nil
}

// MatchCommentRequest verifies whether an already-persisted comment satisfies a
// repeated idempotency request_id without creating a duplicate row.
func MatchCommentRequest(comment *model.Comment, targetType string, targetID uint64, req model.CreateCommentRequest) error {
	return matchCommentRequest(comment, targetType, targetID, req)
}

func existingComment(db *gorm.DB, userID uint64, requestID string) (*model.Comment, error) {
	var c model.Comment
	result := db.Where("user_id = ? AND request_id = ?", userID, requestID).Limit(1).Find(&c)
	if result.Error != nil {
		return nil, result.Error
	}
	if result.RowsAffected == 0 {
		return nil, nil
	}
	return &c, nil
}

func CreateComment(ctx context.Context, targetType string, targetID, userID uint64, req model.CreateCommentRequest) (*model.Comment, error) {
	var comment model.Comment
	err := dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Publishing/unpublishing/deleting takes an exclusive content lock. No new comment commits after a preceding unpublish.
		if err := publicCommentTarget(tx, targetType, targetID, true); err != nil {
			return err
		}
		comment = model.Comment{TargetType: targetType, TargetID: targetID, UserID: userID, ParentID: req.ParentID, Content: req.Content, RequestID: req.RequestID, CreatedAt: time.Now().UTC().Truncate(time.Microsecond), Version: 1, AuditStatus: "pending"}
		if targetType == model.CommentTargetVideo {
			comment.VideoID = targetID
		}
		if req.ParentID != 0 {
			var parent model.Comment
			if err := tx.Where("id = ? AND target_type = ? AND target_id = ?", req.ParentID, targetType, targetID).First(&parent).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return ErrCommentTarget
				}
				return err
			}
			rootID := parent.RootID
			if rootID == 0 {
				rootID = parent.ID
			}
			var root model.Comment
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ? AND target_type = ? AND target_id = ? AND root_id = 0", rootID, targetType, targetID).First(&root).Error; err != nil {
				return err
			}
			if root.DeletedAt != nil || root.AuditStatus != "approved" {
				return ErrCommentClosed
			}
			if parent.ID == root.ID {
				parent = root
			} else {
				// Re-read after locking the root. A concurrent delete must finish before we accept the reply.
				var lockedParent model.Comment
				if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).Where("id = ? AND target_type = ? AND target_id = ? AND root_id = ?", parent.ID, targetType, targetID, rootID).First(&lockedParent).Error; err != nil {
					return err
				}
				parent = lockedParent
			}
			if parent.DeletedAt != nil || parent.AuditStatus != "approved" {
				return ErrCommentClosed
			}
			comment.RootID = rootID
			comment.ReplyToUserID = parent.UserID
		}
		return tx.Create(&comment).Error
	})
	var duplicate *mysql.MySQLError
	if errors.As(err, &duplicate) && duplicate.Number == 1062 {
		// A simultaneous retry may have committed first. Compare the original command, never create another row.
		existing, lookupErr := existingComment(dao.SC.Db.WithContext(ctx), userID, req.RequestID)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if existing != nil {
			return existing, matchCommentRequest(existing, targetType, targetID, req)
		}
	}
	return &comment, err
}

func ListComments(ctx context.Context, targetType string, targetID, rootID uint64, before time.Time, beforeID uint64, limit int) ([]model.CommentView, error) {
	db := dao.SC.Db.WithContext(ctx)
	if err := publicCommentTarget(db, targetType, targetID, false); err != nil {
		return nil, err
	}
	if rootID != 0 {
		var root model.Comment
		if err := db.Select("id").Where("id = ? AND target_type = ? AND target_id = ? AND root_id = 0 AND audit_status = 'approved'", rootID, targetType, targetID).First(&root).Error; err != nil {
			return nil, err
		}
	}
	items := make([]model.CommentView, 0)
	q := publicCommentQuery(db, targetType, targetID).Where("c.root_id = ?", rootID)
	if beforeID > 0 {
		q = q.Where("(c.created_at < ? OR (c.created_at = ? AND c.id < ?))", before, before, beforeID)
	}
	err := q.Order("c.created_at DESC, c.id DESC").Limit(limit).Scan(&items).Error
	return items, err
}

func DeleteComment(ctx context.Context, targetType string, targetID, commentID, userID uint64) error {
	return dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var c model.Comment
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ? AND target_type = ? AND target_id = ? AND user_id = ?", commentID, targetType, targetID, userID).First(&c).Error; err != nil {
			return err
		}
		if c.DeletedAt != nil {
			return nil
		}
		if err := recordCommentReview(tx, &c, userID, "deleted", ""); err != nil {
			return err
		}
		return tx.Model(&c).Updates(map[string]any{"deleted_at": time.Now().UTC(), "content": "", "version": gorm.Expr("version + 1")}).Error
	})
}

// Existing video callers share the target-scoped implementation.
func CreateVideoComment(ctx context.Context, videoID, userID uint64, req model.CreateCommentRequest) (*model.Comment, error) {
	return CreateComment(ctx, model.CommentTargetVideo, videoID, userID, req)
}

type RootCommentBatchInput struct {
	TargetType string
	TargetID   uint64
	UserID     uint64
	Req        model.CreateCommentRequest
}

type RootCommentBatchResult struct {
	Comment *model.Comment
	Err     error
}

// CreateRootCommentsBatch persists multiple independent root comments in one
// MySQL READ COMMITTED transaction using shared target locking and multi-row
// INSERT ON DUPLICATE KEY DO NOTHING so concurrent writes amortize fsync/RTT.
func CreateRootCommentsBatch(ctx context.Context, db *gorm.DB, inputs []RootCommentBatchInput) []RootCommentBatchResult {
	results := make([]RootCommentBatchResult, len(inputs))
	if len(inputs) == 0 {
		return results
	}
	if db == nil {
		db = dao.SC.Db
	}

	type reqKey struct {
		userID    uint64
		requestID string
	}
	uniqueIdx := make(map[reqKey]int, len(inputs))
	dedup := make([]int, 0, len(inputs))
	dupOf := make([]int, len(inputs))
	videoSet := make(map[uint64]struct{})
	postSet := make(map[uint64]struct{})

	for i, in := range inputs {
		dupOf[i] = -1
		if in.TargetType != model.CommentTargetVideo && in.TargetType != model.CommentTargetPost {
			results[i].Err = ErrCommentTarget
			continue
		}
		k := reqKey{userID: in.UserID, requestID: in.Req.RequestID}
		if first, exists := uniqueIdx[k]; exists {
			dupOf[i] = first
			continue
		}
		uniqueIdx[k] = i
		dedup = append(dedup, i)
		if in.TargetType == model.CommentTargetVideo {
			videoSet[in.TargetID] = struct{}{}
		} else {
			postSet[in.TargetID] = struct{}{}
		}
	}
	if len(dedup) == 0 {
		return results
	}

	videoIDs := make([]uint64, 0, len(videoSet))
	for id := range videoSet {
		videoIDs = append(videoIDs, id)
	}
	sort.Slice(videoIDs, func(i, j int) bool { return videoIDs[i] < videoIDs[j] })

	postIDs := make([]uint64, 0, len(postSet))
	for id := range postSet {
		postIDs = append(postIDs, id)
	}
	sort.Slice(postIDs, func(i, j int) bool { return postIDs[i] < postIDs[j] })

	txErr := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		validVideos := make(map[uint64]bool, len(videoIDs))
		if len(videoIDs) > 0 {
			var okIDs []uint64
			if err := tx.Model(&model.Video{}).
				Where("video_id IN ? AND publish_status = 'published' AND process_status = 'ready' AND audit_status = 'approved'", videoIDs).
				Pluck("video_id", &okIDs).Error; err != nil {
				return err
			}
			for _, id := range okIDs {
				validVideos[id] = true
			}
		}

		validPosts := make(map[uint64]bool, len(postIDs))
		if len(postIDs) > 0 {
			var okIDs []uint64
			if err := tx.Model(&model.Post{}).
				Where("post_id IN ? AND status = 'published'", postIDs).
				Pluck("post_id", &okIDs).Error; err != nil {
				return err
			}
			for _, id := range okIDs {
				validPosts[id] = true
			}
		}

		now := time.Now().UTC().Truncate(time.Microsecond)
		validIndices := make([]int, 0, len(dedup))
		rows := make([]model.Comment, 0, len(dedup))
		for _, idx := range dedup {
			in := inputs[idx]
			ok := (in.TargetType == model.CommentTargetVideo && validVideos[in.TargetID]) ||
				(in.TargetType == model.CommentTargetPost && validPosts[in.TargetID])
			if !ok {
				results[idx].Err = gorm.ErrRecordNotFound
				continue
			}
			c := model.Comment{
				TargetType:  in.TargetType,
				TargetID:    in.TargetID,
				UserID:      in.UserID,
				ParentID:    0,
				Content:     in.Req.Content,
				RequestID:   in.Req.RequestID,
				CreatedAt:   now,
				Version:     1,
				AuditStatus: "pending",
			}
			if in.TargetType == model.CommentTargetVideo {
				c.VideoID = in.TargetID
			}
			validIndices = append(validIndices, idx)
			rows = append(rows, c)
		}
		if len(rows) == 0 {
			return nil
		}

		res := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&rows)
		if res.Error != nil {
			return res.Error
		}
		if len(rows) == 1 && res.RowsAffected == 1 && rows[0].ID > 0 {
			cp := rows[0]
			results[validIndices[0]].Comment = &cp
			return nil
		}

		pairs := make([][]any, 0, len(rows))
		for _, r := range rows {
			pairs = append(pairs, []any{r.UserID, r.RequestID})
		}
		var persisted []model.Comment
		if err := tx.Where("(user_id, request_id) IN ?", pairs).Find(&persisted).Error; err != nil {
			return err
		}
		byKey := make(map[reqKey]model.Comment, len(persisted))
		for _, p := range persisted {
			byKey[reqKey{userID: p.UserID, requestID: p.RequestID}] = p
		}
		for _, idx := range validIndices {
			in := inputs[idx]
			existing, ok := byKey[reqKey{userID: in.UserID, requestID: in.Req.RequestID}]
			if !ok {
				results[idx].Err = gorm.ErrRecordNotFound
				continue
			}
			if err := matchCommentRequest(&existing, in.TargetType, in.TargetID, in.Req); err != nil {
				results[idx].Err = err
				continue
			}
			cp := existing
			results[idx].Comment = &cp
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})

	if txErr != nil {
		for _, idx := range dedup {
			if results[idx].Err == nil && results[idx].Comment == nil {
				results[idx].Err = txErr
			}
		}
	}

	for i, first := range dupOf {
		if first < 0 {
			continue
		}
		if results[first].Err != nil {
			results[i].Err = results[first].Err
			continue
		}
		if results[first].Comment == nil {
			results[i].Err = gorm.ErrRecordNotFound
			continue
		}
		in := inputs[i]
		if err := matchCommentRequest(results[first].Comment, in.TargetType, in.TargetID, in.Req); err != nil {
			results[i].Err = err
			continue
		}
		cp := *results[first].Comment
		results[i].Comment = &cp
	}
	return results
}

// PersistCommentCreateBatch flushes a Kafka batch of async-created root comments
// in one READ COMMITTED transaction using ON DUPLICATE KEY DO NOTHING so retries
// remain strictly idempotent on (user_id, request_id).
func PersistCommentCreateBatch(ctx context.Context, items []model.Comment) error {
	if len(items) == 0 {
		return nil
	}
	type reqKey struct {
		userID    uint64
		requestID string
	}
	seen := make(map[reqKey]struct{}, len(items))
	deduped := make([]model.Comment, 0, len(items))
	for _, it := range items {
		if it.UserID == 0 || it.RequestID == "" {
			continue
		}
		k := reqKey{userID: it.UserID, requestID: it.RequestID}
		if _, exists := seen[k]; exists {
			continue
		}
		seen[k] = struct{}{}
		deduped = append(deduped, it)
	}
	if len(deduped) == 0 {
		return nil
	}
	return dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&deduped).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}
func ListVideoComments(ctx context.Context, videoID, rootID uint64, before time.Time, beforeID uint64, limit int) ([]model.CommentView, error) {
	return ListComments(ctx, model.CommentTargetVideo, videoID, rootID, before, beforeID, limit)
}
func DeleteVideoComment(ctx context.Context, videoID, commentID, userID uint64) error {
	return DeleteComment(ctx, model.CommentTargetVideo, videoID, commentID, userID)
}
