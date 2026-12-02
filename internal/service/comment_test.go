package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"live-stream/internal/repo"
)

func TestNormalizeComment(t *testing.T) {
	valid := model.CreateCommentRequest{Content: " 你好 \n", RequestID: "ae9334e0-e17b-4c58-8a90-95127fbc960e"}
	got, err := normalizeComment(valid)
	if err != nil || got.Content != "你好" {
		t.Fatal(got, err)
	}
	for _, content := range []string{"", " \n ", strings.Repeat("字", 2001)} {
		req := valid
		req.Content = content
		if _, err := normalizeComment(req); err == nil {
			t.Fatal("invalid content accepted")
		}
	}
	valid.RequestID = "invalid"
	if _, err := normalizeComment(valid); err == nil {
		t.Fatal("invalid request ID")
	}
}

func TestCommentCursorScope(t *testing.T) {
	stamp := time.Date(2026, 11, 14, 1, 2, 3, 123456000, time.UTC)
	encode := func(c commentCursor) string {
		data, _ := json.Marshal(c)
		return base64.RawURLEncoding.EncodeToString(data)
	}
	valid := commentCursor{Version: 3, Sort: "latest", TargetType: "video", TargetID: 7, RootID: 11, ID: 22, Time: stamp}
	if _, err := decodeCommentCursor(encode(valid), "video", 7, 11); err != nil {
		t.Fatal(err)
	}
	if _, err := decodeCommentCursor(encode(valid), "post", 7, 11); err == nil {
		t.Fatal("video cursor accepted by a post with the same numeric ID")
	}
	post := valid
	post.TargetType = "post"
	if _, err := decodeCommentCursor(encode(post), "post", 7, 11); err != nil {
		t.Fatal(err)
	}
	if _, err := decodeCommentCursor(encode(post), "video", 7, 11); err == nil {
		t.Fatal("post cursor accepted by a video with the same numeric ID")
	}
	legacy := base64.RawURLEncoding.EncodeToString([]byte(`{"v":1,"video_id":"7","root_id":"11","id":"22","t":"2026-11-14T01:02:03Z"}`))
	if _, err := decodeCommentCursor(legacy, "video", 7, 11); err == nil {
		t.Fatal("legacy cursor must ask the client to refresh")
	}
	for _, scope := range [][2]uint64{{8, 11}, {7, 12}, {7, 0}} {
		if _, err := decodeCommentCursor(encode(valid), "video", scope[0], scope[1]); err == nil {
			t.Fatal("cross-scope cursor accepted")
		}
	}
	for _, value := range []string{"invalid", strings.Repeat("x", 1025), encode(commentCursor{Version: 3, Sort: "latest", TargetType: "video", TargetID: 7, RootID: 11, ID: 0, Time: stamp})} {
		if _, err := decodeCommentCursor(value, "video", 7, 11); err == nil {
			t.Fatal("invalid cursor accepted")
		}
	}
}

func TestCommentPaginationCursorUsesLastReturnedRow(t *testing.T) {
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
	stamp := time.Now().UTC().Truncate(time.Microsecond)
	mock.ExpectQuery("SELECT `video_id` FROM `videos`").WillReturnRows(sqlmock.NewRows([]string{"video_id"}).AddRow(7))
	mock.ExpectQuery("SELECT .*FROM comments AS c.*LIMIT \\?").WithArgs("video", uint64(7), uint64(0), 3).WillReturnRows(sqlmock.NewRows([]string{"id", "video_id", "created_at"}).AddRow(30, 7, stamp).AddRow(20, 7, stamp).AddRow(10, 7, stamp))
	page, err := ListVideoComments(context.Background(), 7, 0, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || !page.HasMore {
		t.Fatal(page)
	}
	cursor, err := decodeCommentCursor(page.NextCursor, "video", 7, 0)
	if err != nil || cursor.ID != 20 || !cursor.Time.Equal(stamp) {
		t.Fatal(cursor, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateCommentCoalescesConcurrentRetriesAndRejectsTamper(t *testing.T) {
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

	reqID := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT `video_id` FROM `videos` WHERE .*video_id IN .*FOR SHARE").
		WithArgs(uint64(7)).
		WillReturnRows(sqlmock.NewRows([]string{"video_id"}).AddRow(7))
	mock.ExpectExec("INSERT INTO `comments`.*ON DUPLICATE KEY UPDATE").
		WillReturnResult(sqlmock.NewResult(777, 1))
	mock.ExpectCommit()

	var wg sync.WaitGroup
	ids := make([]uint64, 20)
	errs := make([]error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c, callErr := CreateVideoComment(context.Background(), 7, 9, model.CreateCommentRequest{
				Content:   "same comment",
				RequestID: reqID,
			})
			errs[idx] = callErr
			if c != nil {
				ids[idx] = c.ID
			}
		}(i)
	}
	wg.Wait()

	for i := 0; i < 20; i++ {
		if errs[i] != nil || ids[i] != 777 {
			t.Fatalf("caller %d failed: id=%d err=%v", i, ids[i], errs[i])
		}
	}

	_, tamperErr := CreateVideoComment(context.Background(), 7, 9, model.CreateCommentRequest{
		Content:   "tampered comment",
		RequestID: reqID,
	})
	if !errors.Is(tamperErr, repo.ErrCommentRequest) {
		t.Fatalf("expected ErrCommentRequest on tampered retry, got %v", tamperErr)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
