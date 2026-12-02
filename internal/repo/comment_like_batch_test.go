package repo

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestFoldAndPersistCommentLikeBatch(t *testing.T) {
	items := []CommentLikeBatchItem{
		{CommentID: 10, UserID: 1, Liked: true},
		{CommentID: 10, UserID: 1, Liked: false}, // cancelled in same batch
		{CommentID: 10, UserID: 2, Liked: true},
		{CommentID: 20, UserID: 3, Liked: false},
	}
	folded, cids := FoldCommentLikeBatch(items)
	if len(folded) != 3 || len(cids) != 2 {
		t.Fatalf("unexpected fold: folded=%+v cids=%v", folded, cids)
	}

	mock := communityDB(t)
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO `comment_likes`.*ON DUPLICATE KEY UPDATE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("DELETE FROM `comment_likes` WHERE \\(comment_id, user_id\\) IN").WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec("UPDATE comments c").WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	if err := PersistCommentLikeBatch(context.Background(), items); err != nil {
		t.Fatalf("PersistCommentLikeBatch failed: %v", err)
	}
}
