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

func TestGetUserByIDReadYourWritesEpoch(t *testing.T) {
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

	now := time.Now()
	cols := []string{"role", "user_id", "user_name", "user_email", "password_hash", "avatar_url", "bio", "profile_version", "created_at", "updated_at"}
	oldURL := LocalAvatarURLPrefix + "11111111-1111-4111-8111-111111111111"
	newURL := LocalAvatarURLPrefix + "22222222-2222-4222-8222-222222222222"

	// 1. First read populates cache under current epoch.
	mock.ExpectQuery("SELECT .* FROM `users` WHERE user_id = \\?").
		WithArgs(uint64(42), 1).
		WillReturnRows(sqlmock.NewRows(cols).AddRow("user", uint64(42), "bob", "bob@example.com", "h", oldURL, "", uint64(1), now, now))

	u1, err := GetUserByID(context.Background(), 42)
	if err != nil || u1.AvatarURL != oldURL {
		t.Fatalf("expected old avatar, got u=%+v err=%v", u1, err)
	}
	// 2. Second read hits cache (no DB expectation).
	u2, err := GetUserByID(context.Background(), 42)
	if err != nil || u2.AvatarURL != oldURL {
		t.Fatalf("expected cached old avatar, got u=%+v err=%v", u2, err)
	}

	// 3. Update advances profile epoch.
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT .* FROM `users` WHERE user_id = \\? LIMIT \\? FOR UPDATE").
		WithArgs(uint64(42), 1).
		WillReturnRows(sqlmock.NewRows([]string{"user_id", "avatar_url", "profile_version"}).AddRow(uint64(42), oldURL, uint64(1)))
	mock.ExpectExec("UPDATE `users` SET .* WHERE user_id = \\?").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT .* FROM `users` WHERE user_id = \\?").
		WithArgs(uint64(42), 1).
		WillReturnRows(sqlmock.NewRows(cols).AddRow("user", uint64(42), "bob", "bob@example.com", "h", newURL, "", uint64(2), now, now))
	mock.ExpectCommit()

	prevAvatar, updated, err := UpdateUserAvatar(context.Background(), 42, 1, newURL)
	if err != nil || prevAvatar != oldURL || updated.AvatarURL != newURL || updated.ProfileVersion != 2 {
		t.Fatalf("unexpected update result: prev=%s updated=%+v err=%v", prevAvatar, updated, err)
	}

	// 4. Subsequent read immediately sees new avatar (read-your-writes).
	mock.ExpectQuery("SELECT .* FROM `users` WHERE user_id = \\?").
		WithArgs(uint64(42), 1).
		WillReturnRows(sqlmock.NewRows(cols).AddRow("user", uint64(42), "bob", "bob@example.com", "h", newURL, "", uint64(2), now, now))

	u3, err := GetUserByID(context.Background(), 42)
	if err != nil || u3.AvatarURL != newURL || u3.ProfileVersion != 2 {
		t.Fatalf("expected read-your-writes new avatar, got u=%+v err=%v", u3, err)
	}
}
