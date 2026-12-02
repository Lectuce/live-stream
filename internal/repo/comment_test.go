package repo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"live-stream/internal/model"
)

const commentRequestID = "ae9334e0-e17b-4c58-8a90-95127fbc960e"

func expectCommentVideo(mock sqlmock.Sqlmock, exists, lock bool) {
	query := "SELECT `video_id` FROM `videos` WHERE .*publish_status = 'published'.*process_status = 'ready'.*audit_status = 'approved'.*deleted_at.*LIMIT \\?"
	if lock {
		query += " FOR SHARE"
	}
	rows := sqlmock.NewRows([]string{"video_id"})
	if exists {
		rows.AddRow(7)
	}
	mock.ExpectQuery(query).WithArgs(uint64(7), 1).WillReturnRows(rows)
}

func expectNoPriorComment(mock sqlmock.Sqlmock) {
	mock.ExpectQuery("SELECT .* FROM `comments` WHERE user_id = \\? AND request_id = \\? LIMIT \\?").WithArgs(uint64(9), commentRequestID, 1).WillReturnRows(sqlmock.NewRows([]string{"id"}))
}

func TestCreateCommentRequiresPublicVideo(t *testing.T) {
	mock := communityDB(t)
	mock.ExpectBegin()
	expectCommentVideo(mock, false, true)
	mock.ExpectRollback()
	_, err := CreateVideoComment(context.Background(), 7, 9, model.CreateCommentRequest{Content: "hello", RequestID: commentRequestID})
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatal(err)
	}
}

func TestCreateCommentDerivesRootAndReplyUser(t *testing.T) {
	mock := communityDB(t)
	mock.ExpectBegin()
	expectCommentVideo(mock, true, true)
	mock.ExpectQuery("SELECT .* FROM `comments` WHERE id = \\? AND target_type = \\? AND target_id = \\?.*LIMIT \\?").WithArgs(uint64(22), "video", uint64(7), 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "video_id", "root_id", "user_id", "audit_status"}).AddRow(22, 7, 11, 8, "approved"))
	mock.ExpectQuery("SELECT .* FROM `comments` WHERE id = \\? AND target_type = \\? AND target_id = \\? AND root_id = 0.*FOR UPDATE").WithArgs(uint64(11), "video", uint64(7), 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "video_id", "root_id", "user_id", "audit_status"}).AddRow(11, 7, 0, 6, "approved"))
	mock.ExpectQuery("SELECT .* FROM `comments` WHERE id = \\? AND target_type = \\? AND target_id = \\? AND root_id = \\?.*FOR SHARE").WithArgs(uint64(22), "video", uint64(7), uint64(11), 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "video_id", "root_id", "user_id", "audit_status"}).AddRow(22, 7, 11, 8, "approved"))
	mock.ExpectExec("INSERT INTO `comments`").WithArgs(uint64(7), "video", uint64(7), uint64(9), uint64(11), uint64(22), uint64(8), commentRequestID, "reply", sqlmock.AnyArg(), nil, uint64(1), "pending", "", int64(0), int64(0)).WillReturnResult(sqlmock.NewResult(33, 1))
	mock.ExpectCommit()
	c, err := CreateVideoComment(context.Background(), 7, 9, model.CreateCommentRequest{Content: "reply", ParentID: 22, RequestID: commentRequestID})
	if err != nil {
		t.Fatal(err)
	}
	if c.RootID != 11 || c.ParentID != 22 || c.ReplyToUserID != 8 {
		t.Fatalf("%+v", c)
	}
}

func TestCrossVideoAndDeletedThreadRejectReplies(t *testing.T) {
	for _, scenario := range []string{"cross video", "deleted root", "deleted parent"} {
		t.Run(scenario, func(t *testing.T) {
			mock := communityDB(t)
			mock.ExpectBegin()
			expectCommentVideo(mock, true, true)
			parentRows := sqlmock.NewRows([]string{"id", "video_id", "root_id", "user_id"})
			if scenario != "cross video" {
				parentRows.AddRow(22, 7, 11, 8)
			}
			mock.ExpectQuery("SELECT .* FROM `comments` WHERE id = \\? AND target_type = \\? AND target_id = \\?.*LIMIT \\?").WithArgs(uint64(22), "video", uint64(7), 1).WillReturnRows(parentRows)
			if scenario != "cross video" {
				var deleted any
				if scenario == "deleted root" {
					deleted = time.Now()
				}
				mock.ExpectQuery("SELECT .* FROM `comments`.*root_id = 0.*FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"id", "video_id", "deleted_at", "audit_status"}).AddRow(11, 7, deleted, "approved"))
				if scenario == "deleted parent" {
					mock.ExpectQuery("SELECT .* FROM `comments`.*FOR SHARE").WillReturnRows(sqlmock.NewRows([]string{"id", "video_id", "root_id", "deleted_at"}).AddRow(22, 7, 11, time.Now()))
				}
			}
			mock.ExpectRollback()
			_, err := CreateVideoComment(context.Background(), 7, 9, model.CreateCommentRequest{Content: "reply", ParentID: 22, RequestID: commentRequestID})
			want := ErrCommentClosed
			if scenario == "cross video" {
				want = ErrCommentTarget
			}
			if !errors.Is(err, want) {
				t.Fatal(err)
			}
		})
	}
}

func TestCommentRetryDoesNotInsertAgain(t *testing.T) {
	for _, content := range []string{"same", "different"} {
		t.Run(content, func(t *testing.T) {
			mock := communityDB(t)
			mock.ExpectBegin()
			expectCommentVideo(mock, true, true)
			mock.ExpectExec("INSERT INTO `comments`").WillReturnError(&mysql.MySQLError{Number: 1062})
			mock.ExpectRollback()
			mock.ExpectQuery("SELECT .* FROM `comments` WHERE user_id = \\? AND request_id = \\? LIMIT \\?").WithArgs(uint64(9), commentRequestID, 1).
				WillReturnRows(sqlmock.NewRows([]string{"id", "target_type", "target_id", "user_id", "parent_id", "content"}).AddRow(5, "video", 7, 9, 0, "same"))
			c, err := CreateVideoComment(context.Background(), 7, 9, model.CreateCommentRequest{Content: content, RequestID: commentRequestID})
			if content == "same" {
				if err != nil || c.ID != 5 {
					t.Fatalf("%+v %v", c, err)
				}
			} else if !errors.Is(err, ErrCommentRequest) {
				t.Fatal(err)
			}
		})
	}
}

func TestDeleteCommentClearsBodyPreservesTreeAndChecksOwner(t *testing.T) {
	for _, scenario := range []string{"delete", "retry", "wrong owner"} {
		t.Run(scenario, func(t *testing.T) {
			mock := communityDB(t)
			mock.ExpectBegin()
			rows := sqlmock.NewRows([]string{"id", "video_id", "user_id", "deleted_at"})
			var deleted any
			if scenario == "retry" {
				deleted = time.Now()
			}
			if scenario != "wrong owner" {
				rows.AddRow(5, 7, 9, deleted)
			}
			mock.ExpectQuery("SELECT .* FROM `comments` WHERE id = \\? AND target_type = \\? AND target_id = \\? AND user_id = \\?.*FOR UPDATE").WithArgs(uint64(5), "video", uint64(7), uint64(9), 1).WillReturnRows(rows)
			if scenario == "delete" {
				mock.ExpectExec("INSERT INTO `comment_reviews`").WillReturnResult(sqlmock.NewResult(1, 1))
				mock.ExpectExec("UPDATE `comments` SET `content`=\\?,`deleted_at`=\\?,`version`=version \\+ 1 WHERE `id` = \\?").WithArgs("", sqlmock.AnyArg(), uint64(5)).WillReturnResult(sqlmock.NewResult(0, 1))
			}
			if scenario == "wrong owner" {
				mock.ExpectRollback()
			} else {
				mock.ExpectCommit()
			}
			err := DeleteVideoComment(context.Background(), 7, 5, 9)
			if scenario == "wrong owner" {
				if !errors.Is(err, gorm.ErrRecordNotFound) {
					t.Fatal(err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCommentListRetainsTombstonesAndFiltersVideo(t *testing.T) {
	mock := communityDB(t)
	expectCommentVideo(mock, true, false)
	stamp := time.Now().Truncate(time.Microsecond)
	mock.ExpectQuery("SELECT .*CASE WHEN c.deleted_at IS NULL THEN c.content ELSE '' END AS content.*JOIN videos AS v.*v.publish_status = 'published'.*v.audit_status = 'approved'.*v.deleted_at IS NULL.*WHERE .*c.target_type = \\? AND c.target_id = \\?.*c.audit_status = 'approved'.*root.audit_status = 'approved'.*c.root_id = \\?.*c.created_at < \\?.*c.id < \\?.*ORDER BY c.created_at DESC, c.id DESC LIMIT \\?").WithArgs("video", uint64(7), uint64(0), stamp, stamp, uint64(10), 21).
		WillReturnRows(sqlmock.NewRows([]string{"id", "content", "deleted_at", "reply_count"}).AddRow(5, "", stamp, 3))
	items, err := ListVideoComments(context.Background(), 7, 0, stamp, 10, 21)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].Content != "" || items[0].DeletedAt == nil || items[0].ReplyCount != 3 {
		t.Fatal(items)
	}
}

func TestCreateRootCommentsBatchMixedValidityAndIdempotency(t *testing.T) {
	mock := communityDB(t)
	reqA := "11111111-1111-4111-8111-111111111111"
	reqB := "22222222-2222-4222-8222-222222222222"
	reqC := "33333333-3333-4333-8333-333333333333"

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT `video_id` FROM `videos` WHERE .*video_id IN .*").
		WithArgs(uint64(7), uint64(8)).
		WillReturnRows(sqlmock.NewRows([]string{"video_id"}).AddRow(7))
	mock.ExpectExec("INSERT INTO `comments`.*ON DUPLICATE KEY UPDATE").
		WillReturnResult(sqlmock.NewResult(501, 2))
	mock.ExpectQuery("SELECT .* FROM `comments` WHERE \\(user_id, request_id\\) IN").
		WillReturnRows(sqlmock.NewRows([]string{"id", "target_type", "target_id", "user_id", "parent_id", "request_id", "content"}).
			AddRow(501, "video", 7, 9, 0, reqA, "hello A").
			AddRow(502, "video", 7, 10, 0, reqB, "hello B"))
	mock.ExpectCommit()

	res := CreateRootCommentsBatch(context.Background(), nil, []RootCommentBatchInput{
		{TargetType: "video", TargetID: 7, UserID: 9, Req: model.CreateCommentRequest{Content: "hello A", RequestID: reqA}},
		{TargetType: "video", TargetID: 8, UserID: 11, Req: model.CreateCommentRequest{Content: "missing video", RequestID: reqC}},
		{TargetType: "video", TargetID: 7, UserID: 10, Req: model.CreateCommentRequest{Content: "hello B", RequestID: reqB}},
		{TargetType: "video", TargetID: 7, UserID: 9, Req: model.CreateCommentRequest{Content: "tampered A", RequestID: reqA}},
	})
	if res[0].Err != nil || res[0].Comment == nil || res[0].Comment.ID != 501 {
		t.Fatalf("item 0 unexpected: %+v", res[0])
	}
	if !errors.Is(res[1].Err, gorm.ErrRecordNotFound) {
		t.Fatalf("item 1 expected ErrRecordNotFound, got %+v", res[1])
	}
	if res[2].Err != nil || res[2].Comment == nil || res[2].Comment.ID != 502 {
		t.Fatalf("item 2 unexpected: %+v", res[2])
	}
	if !errors.Is(res[3].Err, ErrCommentRequest) {
		t.Fatalf("item 3 expected ErrCommentRequest, got %+v", res[3])
	}
}

func TestPersistCommentCreateBatchDeduplicatesAndIgnoresConflicts(t *testing.T) {
	mock := communityDB(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO `comments`.*ON DUPLICATE KEY UPDATE").
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	err := PersistCommentCreateBatch(context.Background(), []model.Comment{
		{ID: 1001, TargetType: "video", TargetID: 7, VideoID: 7, UserID: 9, RequestID: "r1", Content: "a", CreatedAt: now, Version: 1, AuditStatus: "pending"},
		{ID: 1002, TargetType: "video", TargetID: 7, VideoID: 7, UserID: 9, RequestID: "r1", Content: "a", CreatedAt: now, Version: 1, AuditStatus: "pending"},
		{ID: 1003, TargetType: "video", TargetID: 7, VideoID: 7, UserID: 10, RequestID: "r2", Content: "b", CreatedAt: now, Version: 1, AuditStatus: "pending"},
	})
	if err != nil {
		t.Fatalf("PersistCommentCreateBatch failed: %v", err)
	}
}
