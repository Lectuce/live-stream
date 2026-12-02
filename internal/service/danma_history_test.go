package service

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"live-stream/internal/dao"
	"live-stream/internal/model"
)

func setupDanmaHistoryTestDB(t *testing.T) sqlmock.Sqlmock {
	t.Helper()
	conn, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: conn, SkipInitializeWithVersion: true}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	prev := dao.SC
	dao.SC = &model.StorageContainer{Db: db}
	t.Cleanup(func() {
		dao.SC = prev
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
		conn.Close()
	})
	return mock
}

func TestGetDanmaHistoryUsesRoomCapacityWindow(t *testing.T) {
	mock := setupDanmaHistoryTestDB(t)
	now := time.Now()

	// Room has > max_items rows; floor id=50 evicts id < 50 without any clock TTL.
	mock.ExpectQuery("SELECT `id` FROM `danmas` WHERE room_id = \\? ORDER BY id DESC LIMIT \\? OFFSET \\?").
		WithArgs(uint64(12), 1, defaultDanmakuHistoryMaxItems-1).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(uint64(50)))
	mock.ExpectQuery("SELECT .* FROM `danmas` WHERE room_id = \\? AND id >= \\? ORDER BY id DESC LIMIT \\?").
		WithArgs(uint64(12), uint64(50), 11).
		WillReturnRows(sqlmock.NewRows([]string{
			"id", "message_id", "room_id", "room_seq", "user_id", "user_name", "content", "created_at", "hidden_at", "moderation_version",
		}).AddRow(uint64(55), "m-55", uint64(12), uint64(9), uint64(3), "alice", "fresh", now, nil, uint64(1)))
	mock.ExpectQuery("SELECT message_id,hidden_at FROM `danmas` WHERE message_id IN \\(\\?\\) AND hidden_at IS NOT NULL").
		WithArgs("m-55").
		WillReturnRows(sqlmock.NewRows([]string{"message_id", "hidden_at"}))

	page, err := GetDanmaHistory(context.Background(), 12, 0, 10)
	if err != nil {
		t.Fatalf("GetDanmaHistory error: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].MessageID != "m-55" || page.HasMore {
		t.Fatalf("unexpected history page: %+v", page)
	}

	// Cursor at/below evicted floor returns empty cleanly without hitting cursor query.
	mock.ExpectQuery("SELECT `id` FROM `danmas` WHERE room_id = \\? ORDER BY id DESC LIMIT \\? OFFSET \\?").
		WithArgs(uint64(12), 1, defaultDanmakuHistoryMaxItems-1).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(uint64(50)))

	emptyPage, err := GetDanmaHistory(context.Background(), 12, 50, 10)
	if err != nil {
		t.Fatalf("GetDanmaHistory at floor error: %v", err)
	}
	if len(emptyPage.Items) != 0 || emptyPage.HasMore {
		t.Fatalf("expected empty page at floor, got %+v", emptyPage)
	}
}
