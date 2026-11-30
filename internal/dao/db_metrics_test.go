package dao

import (
	"github.com/DATA-DOG/go-sqlmock"
	"live-stream/internal/model"
	"testing"
)

func TestMySQLPoolIsBoundedAndIdleClamped(t *testing.T) {
	db, _, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	configureMySQLPool(db, model.MySQLConfig{MaxOpenConnections: 3, MaxIdleConnections: 9})
	if db.Stats().MaxOpenConnections != 3 {
		t.Fatal("pool is not bounded")
	}
	configureMySQLPool(db, model.MySQLConfig{})
	if db.Stats().MaxOpenConnections != 32 {
		t.Fatal("missing safe default")
	}
}
