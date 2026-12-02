package service

import (
	"context"
	"fmt"
	"sync"
	"time"

	"gorm.io/gorm"
	"live-stream/internal/dao"
	"live-stream/internal/kafka"
	"live-stream/internal/model"
	"live-stream/internal/repo"
)

const rootCommentMaxBatch = 128

type rootCommentTask struct {
	db    *gorm.DB
	input repo.RootCommentBatchInput
	res   repo.RootCommentBatchResult
	done  chan struct{}
}

type rootCommentShard struct {
	mu    sync.Mutex
	busy  bool
	queue []*rootCommentTask
}

var rootCommentShards [4]rootCommentShard

func cloneComment(c *model.Comment) *model.Comment {
	if c == nil {
		return nil
	}
	cp := *c
	return &cp
}

var (
	commentRequestCache = newTTLPageCache(30*time.Second, 8192, cloneComment)
	publicPostMetaCache = newTTLPageCache(5*time.Second, 8192, func(ok bool) bool { return ok })
)

func ensurePublicCommentTarget(ctx context.Context, targetType string, targetID uint64) error {
	switch targetType {
	case model.CommentTargetVideo:
		return ensurePublicVideoTarget(ctx, targetID)
	case model.CommentTargetPost:
		if dao.SC != nil && dao.SC.Db != nil {
			_, err := publicPostMetaCache.getOrLoad(ctx, dao.SC.Db, dao.SC.Redis, fmt.Sprint(targetID), func() (bool, error) {
				if err := repo.CheckPublicPost(ctx, targetID); err != nil {
					return false, err
				}
				return true, nil
			})
			return err
		}
		return repo.CheckPublicPost(ctx, targetID)
	default:
		return repo.ErrCommentTarget
	}
}

func submitRootCommentBatch(ctx context.Context, db *gorm.DB, input repo.RootCommentBatchInput) (*model.Comment, error) {
	shard := &rootCommentShards[input.TargetID&3]
	task := &rootCommentTask{
		db:    db,
		input: input,
		done:  make(chan struct{}),
	}

	shard.mu.Lock()
	shard.queue = append(shard.queue, task)
	becomeLeader := !shard.busy
	if becomeLeader {
		shard.busy = true
	}
	shard.mu.Unlock()

	if becomeLeader {
		for {
			shard.mu.Lock()
			if len(shard.queue) == 0 {
				shard.busy = false
				shard.mu.Unlock()
				break
			}
			headDB := shard.queue[0].db
			batch := make([]*rootCommentTask, 0, min(len(shard.queue), rootCommentMaxBatch))
			remaining := shard.queue[:0]
			for _, item := range shard.queue {
				if item.db == headDB && len(batch) < rootCommentMaxBatch {
					batch = append(batch, item)
				} else {
					remaining = append(remaining, item)
				}
			}
			shard.queue = remaining
			shard.mu.Unlock()

			inputs := make([]repo.RootCommentBatchInput, len(batch))
			for i, item := range batch {
				inputs[i] = item.input
			}
			batchCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			results := repo.CreateRootCommentsBatch(batchCtx, headDB, inputs)
			cancel()

			for i, item := range batch {
				item.res = results[i]
				close(item.done)
			}
		}
	}

	select {
	case <-task.done:
		return cloneComment(task.res.Comment), task.res.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func createRootCommentCoalesced(ctx context.Context, targetType string, targetID, userID uint64, req model.CreateCommentRequest) (*model.Comment, error) {
	db := dao.SC.Db
	key := fmt.Sprintf("%d:%s", userID, req.RequestID)
	useAsync := dao.SC != nil && dao.SC.Redis != nil && kafka.CommentCreateProducerReady()

	comment, err := commentRequestCache.getOrLoad(ctx, db, dao.SC.Redis, key, func() (*model.Comment, error) {
		if useAsync {
			if err := ensurePublicCommentTarget(ctx, targetType, targetID); err != nil {
				return nil, err
			}
			candidate := model.Comment{
				ID:          dao.NextCommentID(),
				TargetType:  targetType,
				TargetID:    targetID,
				UserID:      userID,
				ParentID:    0,
				Content:     req.Content,
				RequestID:   req.RequestID,
				CreatedAt:   time.Now().UTC().Truncate(time.Microsecond),
				Version:     1,
				AuditStatus: "pending",
			}
			if targetType == model.CommentTargetVideo {
				candidate.VideoID = targetID
			}
			reserved, created, reserveErr := dao.ReserveCommentRequest(ctx, candidate)
			if reserveErr == nil {
				if !created {
					return reserved, nil
				}
				if sendErr := kafka.SendCommentCreateEvent(ctx, *reserved); sendErr == nil {
					return reserved, nil
				}
				dao.ReleaseCommentRequestReservation(ctx, userID, req.RequestID)
			}
		}
		return submitRootCommentBatch(ctx, db, repo.RootCommentBatchInput{
			TargetType: targetType,
			TargetID:   targetID,
			UserID:     userID,
			Req:        req,
		})
	})
	if err != nil {
		return nil, err
	}
	if comment != nil {
		if err := repo.MatchCommentRequest(comment, targetType, targetID, req); err != nil {
			return nil, err
		}
	}
	return cloneComment(comment), nil
}
