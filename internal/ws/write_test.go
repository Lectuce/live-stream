package ws

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestSharedWriterPoolKeepsOneReadyEntryAndFIFO(t *testing.T) {
	c, peer := socketTestClient(t)
	h := c.hub
	h.sharedWriters = true
	h.writerReady = make(chan *Client, 256)
	h.writerWorkers = 8
	h.writerQuantum = 4
	const messages = 100
	for sequence := 1; sequence <= messages; sequence++ {
		frame, err := prepareMessage(map[string]any{"type": "danma", "room_seq": sequence})
		if err != nil {
			t.Fatal(err)
		}
		if got := c.trySendData(frame, uint64(sequence), false, clientQueueSize); got != enqueueOK {
			t.Fatalf("enqueue %d = %v", sequence, got)
		}
	}
	if depth := len(h.writerReady); depth != 1 {
		t.Fatalf("ready depth=%d, want one entry for one connection", depth)
	}
	for range h.writerWorkers {
		h.workers.Add(1)
		go func() { defer h.workers.Done(); h.writerWorker() }()
	}
	t.Cleanup(func() {
		h.cancel()
		h.workers.Wait()
	})
	_ = peer.SetReadDeadline(time.Now().Add(3 * time.Second))
	for sequence := 1; sequence <= messages; sequence++ {
		var message struct {
			Sequence int `json:"room_seq"`
		}
		if err := peer.ReadJSON(&message); err != nil {
			t.Fatal(err)
		}
		if message.Sequence != sequence {
			t.Fatal(fmt.Sprintf("sequence=%d, want %d", message.Sequence, sequence))
		}
	}
	deadline := time.Now().Add(time.Second)
	for c.writerScheduled.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if c.writerScheduled.Load() || len(h.writerReady) != 0 || c.lastWrittenSeq.Load() != messages {
		t.Fatalf("writer did not drain: scheduled=%v ready=%d cursor=%d", c.writerScheduled.Load(), len(h.writerReady), c.lastWrittenSeq.Load())
	}
}

func TestSharedWriterFanoutQueuesEachConnectionOnce(t *testing.T) {
	h := newHub(4)
	h.sharedWriters = true
	h.writerReady = make(chan *Client, 10000)
	const connections = 8000
	for index := 0; index < connections; index++ {
		h.handleRegister(NewClient(h, nil, 1, uint64(index+1), "viewer"))
	}
	h.broadcastToRoom(&Message{RoomID: 1, RoomSeq: 1, Type: "danma"})
	h.broadcastToRoom(&Message{RoomID: 1, RoomSeq: 2, Type: "danma"})
	if got := len(h.writerReady); got != connections {
		t.Fatalf("ready connections=%d, want %d", got, connections)
	}
	room := h.lookupRoom(1)
	for client := range room.clients {
		if len(client.send) != 2 || !client.writerScheduled.Load() {
			t.Fatalf("connection queued=%d scheduled=%v", len(client.send), client.writerScheduled.Load())
		}
	}
}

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
