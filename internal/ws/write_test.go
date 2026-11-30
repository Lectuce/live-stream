package ws

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func socketTestClient(t *testing.T) (*Client, *websocket.Conn) {
	t.Helper()
	connections := make(chan *websocket.Conn, 1)
	u := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := u.Upgrade(w, r, nil)
		if err == nil {
			connections <- c
		}
	}))
	t.Cleanup(s.Close)
	peer, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	client := NewClient(newHub(1), <-connections, 1, 1, "writer")
	t.Cleanup(func() { client.closeConnection(); client.closeSend() })
	return client, peer
}

func TestWriteFailureCountedWithoutAdvancingCursor(t *testing.T) {
	c, _ := socketTestClient(t)
	// Close transport directly, without marking the Client intentionally closing.
	_ = c.conn.Close()
	frame, _ := prepareMessage(map[string]any{"type": "danma"})
	if c.writeData(outboundFrame{message: frame, roomSeq: 7, enqueuedAt: time.Now()}) {
		t.Fatal("write unexpectedly succeeded")
	}
	m := c.hub.MetricsSnapshot()
	if m.WriteErrorsTotal != 1 || m.WriteCycleDuration.Count != 1 || m.ClientQueueWaitDuration.Count != 1 || c.lastWrittenSeq.Load() != 0 {
		t.Fatalf("failed write accounting: %+v", m)
	}
}

func TestWritePriorityBurstStillDeliversData(t *testing.T) {
	c, peer := socketTestClient(t)
	control, _ := prepareMessage(map[string]any{"type": "accepted"})
	for i := 0; i < 8; i++ {
		c.trySendControl(control)
	}
	data, _ := prepareMessage(map[string]any{"type": "danma"})
	c.trySendData(data, 7, false, clientQueueSize)
	state, _ := prepareMessage(map[string]any{"type": "system"})
	c.replaceState(state)
	done := make(chan struct{})
	go func() { c.writePump(); close(done) }()
	t.Cleanup(func() {
		c.closeConnection()
		c.closeSend()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("write pump leaked")
		}
	})
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	for i := 0; i < 9; i++ {
		var message map[string]any
		if err := peer.ReadJSON(&message); err != nil {
			t.Fatal(err)
		}
		if i < 8 && message["type"] != "accepted" {
			t.Fatal("control priority lost")
		}
		if i == 8 && message["type"] != "danma" {
			t.Fatal("data starved by state/control messages")
		}
	}
}
