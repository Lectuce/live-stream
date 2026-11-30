package ws

import (
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/gin-gonic/gin"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"live-stream/internal/repo"
)

func TestHandshakeDistinguishesRoomAndDatabaseErrors(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	g, err := gorm.Open(mysql.New(mysql.Config{Conn: db, SkipInitializeWithVersion: true}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	old := dao.SC
	dao.SC = &model.StorageContainer{Db: g}
	defer func() { dao.SC = old }()
	h := newHub(1)
	defer h.Stop()
	r := gin.New()
	r.GET("/ws", func(c *gin.Context) { ServeWs(h, c) })
	for _, tc := range []struct {
		err    error
		rows   *sqlmock.Rows
		status int
	}{
		{err: gorm.ErrRecordNotFound, status: 404},
		{err: errors.New("database unavailable"), status: 503},
		{rows: sqlmock.NewRows([]string{"room_id", "status"}).AddRow(7331, 0), status: 403},
	} {
		repo.InvalidateHandshakeRoom(7331)
		expect := mock.ExpectQuery("SELECT .*rooms.*").WithArgs(uint64(7331), 1)
		if tc.err != nil {
			expect.WillReturnError(tc.err)
		} else {
			expect.WillReturnRows(tc.rows)
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", "/ws?room_id=7331", nil))
		if w.Code != tc.status {
			t.Fatalf("status=%d want=%d body=%s", w.Code, tc.status, w.Body.String())
		}
	}
	repo.InvalidateHandshakeRoom(7331)
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestHeartbeatStartsSpreadBeforeReadDeadline(t *testing.T) {
	seen := map[int64]bool{}
	for id := uint64(1); id <= 8000; id++ {
		d := initialPingDelay(id)
		if d < pingPeriod/2 || d >= pingPeriod || d+writeWait >= pongWait {
			t.Fatalf("unsafe heartbeat: %v", d)
		}
		seen[int64(d)] = true
	}
	if len(seen) != 8000 {
		t.Fatal("first heartbeats are synchronized")
	}
}
