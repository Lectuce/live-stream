package app

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"time"

	"encoding/json"
	"github.com/gin-gonic/gin"
	"live-stream/internal/dao"
	"live-stream/internal/diagnostics"
	"live-stream/internal/kafka"
	"live-stream/internal/middleware"
	"live-stream/internal/repo"
	"live-stream/internal/rousters"
	"live-stream/internal/ws"
)

func newHTTPServer(hub *ws.Hub) (*http.Server, error) {
	if os.Getenv("GIN_MODE") == "" {
		gin.SetMode(gin.ReleaseMode)
	}
	router := gin.New()
	if os.Getenv("HTTP_ACCESS_LOG") == "1" {
		router.Use(gin.Logger())
	}
	router.Use(gin.Recovery())
	if err := router.SetTrustedProxies([]string{"127.0.0.1", "::1"}); err != nil {
		return nil, fmt.Errorf("configure trusted proxies: %w", err)
	}
	rousters.SetUpRousters(router, hub)
	return &http.Server{Addr: ":9000", Handler: router, ReadHeaderTimeout: 5 * time.Second}, nil
}

func newDiagnosticsServer(hub *ws.Hub, realtimeCtrl *realtimeConsumerController) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.Handle("/debug/ws/metrics", hub.MetricsHandler())
	mux.Handle("/debug/replay/metrics", middleware.ReplayMetricsHandler())
	mux.Handle("/debug/kafka/realtime", kafka.RealtimeMetricsHandler())
	mux.Handle("/debug/comment-likes/metrics", kafka.CommentLikeMetricsHandler())
	mux.Handle("/debug/favorites/metrics", kafka.FavoriteMetricsHandler())
	mux.Handle("/debug/comments/metrics", kafka.CommentCreateMetricsHandler())
	if os.Getenv("BENCH_DIAGNOSTICS_CONSUMER_CONTROL") == "1" && realtimeCtrl != nil {
		mux.HandleFunc("/debug/kafka/realtime/pause", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			if err := realtimeCtrl.Pause(15 * time.Second); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"running": realtimeCtrl.Running(), "paused": !realtimeCtrl.Running()})
		})
		mux.HandleFunc("/debug/kafka/realtime/resume", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			if err := realtimeCtrl.Resume(); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"running": realtimeCtrl.Running()})
		})
		mux.HandleFunc("/debug/kafka/realtime/status", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"running": realtimeCtrl.Running()})
		})
	}
	mux.Handle("/debug/mysql/metrics", dao.MySQLMetricsHandler())
	mux.HandleFunc("/debug/danma-trace/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(diagnostics.DanmaTraceMetrics())
	})
	mux.HandleFunc("/debug/ws/handshake", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(repo.HandshakeRoomMetrics())
	})
	return &http.Server{Addr: "127.0.0.1:6060", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
}

// Bind all ports before starting workers; roll back earlier listeners on failure.
func listenServers(servers []*http.Server) ([]net.Listener, error) {
	listeners := make([]net.Listener, 0, len(servers))
	for _, server := range servers {
		listener, err := net.Listen("tcp", server.Addr)
		if err != nil {
			for _, opened := range listeners {
				_ = opened.Close()
			}
			return nil, fmt.Errorf("listen on %s: %w", server.Addr, err)
		}
		listeners = append(listeners, listener)
	}
	return listeners, nil
}

func shutdownServers(ctx context.Context, servers []*http.Server) error {
	results := make(chan error, len(servers))
	for _, server := range servers {
		go func() {
			err := server.Shutdown(ctx)
			if err != nil {
				_ = server.Close()
				err = fmt.Errorf("shutdown %s: %w", server.Addr, err)
			}
			results <- err
		}()
	}
	var result error
	for range servers {
		result = errors.Join(result, <-results)
	}
	return result
}
