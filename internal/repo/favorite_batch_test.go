package repo

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestFoldAndPersistFavoriteBatch(t *testing.T) {
	items := []FavoriteBatchItem{
		{FolderID: 10, VideoID: 1, Saved: true},
		{FolderID: 10, VideoID: 1, Saved: false}, // cancelled in same batch
		{FolderID: 10, VideoID: 2, Saved: true},
		{FolderID: 20, VideoID: 3, Saved: false},
	}
	folded := FoldFavoriteBatch(items)
	if len(folded) != 3 {
		t.Fatalf("unexpected fold count: %+v", folded)
	}

	mock := communityDB(t)
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT `id` FROM `favorite_folders` WHERE id IN").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(10))
	mock.ExpectExec("INSERT INTO `favorite_items`.*ON DUPLICATE KEY UPDATE").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("DELETE FROM `favorite_items` WHERE \\(folder_id, video_id\\) IN").
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	if err := PersistFavoriteBatch(context.Background(), items); err != nil {
		t.Fatalf("PersistFavoriteBatch failed: %v", err)
	}
}
