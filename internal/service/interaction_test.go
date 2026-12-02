package service

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"live-stream/internal/dao"
	"live-stream/internal/model"
)

func TestFavoriteFolderAndPublicVideoMetaCaching(t *testing.T) {
	conn, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: conn, SkipInitializeWithVersion: true}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	previous := dao.SC
	dao.SC = &model.StorageContainer{Db: db}
	defer func() { dao.SC = previous }()

	mock.ExpectQuery("SELECT `id` FROM `favorite_folders` WHERE id = \\? AND owner_id = \\?").
		WithArgs(uint64(3), uint64(9), 1).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(3))
	mock.ExpectQuery("SELECT `video_id` FROM `videos` WHERE .*").
		WithArgs(uint64(7), 1).
		WillReturnRows(sqlmock.NewRows([]string{"video_id"}).AddRow(7))

	if err := ensureFavoriteFolderOwner(context.Background(), 3, 9); err != nil {
		t.Fatalf("first folder check failed: %v", err)
	}
	if err := ensureFavoriteFolderOwner(context.Background(), 3, 9); err != nil {
		t.Fatalf("cached folder check failed: %v", err)
	}
	if err := ensurePublicVideoTarget(context.Background(), 7); err != nil {
		t.Fatalf("first public video check failed: %v", err)
	}
	if err := ensurePublicVideoTarget(context.Background(), 7); err != nil {
		t.Fatalf("cached public video check failed: %v", err)
	}

	InvalidateFavoriteFolderOwner(3, 9)
	InvalidatePublicVideoCache(7)
	mock.ExpectQuery("SELECT `id` FROM `favorite_folders` WHERE id = \\? AND owner_id = \\?").
		WithArgs(uint64(3), uint64(9), 1).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	if err := ensureFavoriteFolderOwner(context.Background(), 3, 9); err == nil {
		t.Fatal("expected invalidated folder lookup to hit DB and return error")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
