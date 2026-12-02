package handler

import (
	"github.com/gin-gonic/gin"
	"live-stream/internal/dao"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDiscoveryRejectsInvalidInputBeforeSQL(t *testing.T) {
	old := dao.SC
	dao.SC = nil
	t.Cleanup(func() { dao.SC = old })
	r := gin.New()
	r.GET("/feed", VideoDiscovery)
	r.GET("/search", SearchDiscovery)
	r.POST("/videos/:video_id/behavior", VideoBehavior)
	r.PUT("/videos/:video_id/play-sessions", VideoPlaySession)
	for _, url := range []string{"/feed?limit=0", "/feed?sort=unknown", "/feed?category=unknown", "/feed?cursor=invalid", "/search?q=x&type=private", "/search?q="} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", url, nil))
		if w.Code != 400 {
			t.Fatal(url, w.Code, w.Body.String())
		}
	}
	for _, route := range []struct{ method, path string }{{"POST", "/videos/1/behavior"}, {"PUT", "/videos/1/play-sessions"}} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(route.method, route.path, strings.NewReader(`{}`)))
		if w.Code != 401 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}

func TestDiscoveryLocalIPLimiterBoundsTraffic(t *testing.T) {
	now := time.Now()
	ipA := "203.0.113.10"
	ipB := "203.0.113.11"
	for i := 0; i < 120; i++ {
		if !allowLocalDiscoveryIP(ipA, now) {
			t.Fatalf("expected request %d for ipA to be allowed", i+1)
		}
	}
	if allowLocalDiscoveryIP(ipA, now) {
		t.Fatal("expected 121st request for ipA in same minute to be rate limited")
	}
	if !allowLocalDiscoveryIP(ipB, now) {
		t.Fatal("expected independent ipB not to be affected by ipA limit")
	}
	if !allowLocalDiscoveryIP(ipA, now.Add(time.Minute)) {
		t.Fatal("expected ipA counter to reset in next 60s window")
	}
}
