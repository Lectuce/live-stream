package dao

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"time"

	"live-stream/internal/model"
)

func configureMySQLPool(db *sql.DB, cfg model.MySQLConfig) {
	open, idle := cfg.MaxOpenConnections, cfg.MaxIdleConnections
	if open <= 0 {
		open = 32
	}
	if raw := os.Getenv("MYSQL_MAX_OPEN_CONNS"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			open = n
		}
	}
	if idle < 0 {
		idle = 0
	}
	if raw := os.Getenv("MYSQL_MAX_IDLE_CONNS"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			idle = n
		}
	}
	if idle > open {
		idle = open
	}
	lifetime, idleTime := cfg.ConnectionMaxLifetimeSeconds, cfg.ConnectionMaxIdleSeconds
	if lifetime <= 0 {
		lifetime = 600
	}
	if idleTime <= 0 {
		idleTime = 180
	}
	db.SetMaxOpenConns(open)
	db.SetMaxIdleConns(idle)
	db.SetConnMaxLifetime(time.Duration(lifetime) * time.Second)
	db.SetConnMaxIdleTime(time.Duration(idleTime) * time.Second)
}

func MySQLMetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if SC == nil || SC.Db == nil {
			http.Error(w, `{"error":"database unavailable"}`, 503)
			return
		}
		db, err := SC.Db.DB()
		if err != nil {
			http.Error(w, `{"error":"database unavailable"}`, 503)
			return
		}
		s := db.Stats()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"max_open_connections": s.MaxOpenConnections, "open_connections": s.OpenConnections,
			"in_use": s.InUse, "idle": s.Idle, "wait_count": s.WaitCount, "wait_duration_nanoseconds": s.WaitDuration.Nanoseconds(),
			"max_idle_closed": s.MaxIdleClosed, "max_idle_time_closed": s.MaxIdleTimeClosed, "max_lifetime_closed": s.MaxLifetimeClosed,
		})
	})
}
