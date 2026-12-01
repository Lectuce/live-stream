package ws

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestDeliverySettingsRetiresSharedWriters(t *testing.T) {
	d := deliverySettings()
	if d.SharedWriters {
		t.Fatal("shared_writers must stay retired")
	}
	if d.StreamIdleWindowMS != 0 || d.StreamMinWindowMS != 20 || d.StreamMaxWindowMS != 150 || d.ReactorWorkers < 4 {
		t.Fatalf("unexpected adaptive stream / reactor settings: %+v", d)
	}
}

func TestRoomStreamAdaptiveWindowRange(t *testing.T) {
	h := newHub(1)
	s := newRoomStream(h, 1)
	s.setClients(100)

	s.mu.Lock()
	if w := s.aggregationWindowLocked(); w != 0 {
		s.mu.Unlock()
		t.Fatalf("small-room initial window=%s, want 0", w)
	}
	// Small room (100 clients * 10 msg/s = 1000/s <= 10k/s): stays at idle window (0ms).
	s.ewmaInterval = 100 * time.Millisecond
	if w := s.aggregationWindowLocked(); w != 0 {
		s.mu.Unlock()
		t.Fatalf("small-room window=%s, want 0", w)
	}
	// Moderate fanout on 8000 clients (8000 * 4/s = 32k/s): expands between 20ms and 150ms.
	s.clients.Store(8000)
	s.ewmaInterval = 250 * time.Millisecond
	mid := s.aggregationWindowLocked()
	if mid <= 20*time.Millisecond || mid >= 150*time.Millisecond {
		s.mu.Unlock()
		t.Fatalf("mid fanout window=%s, want strictly between 20ms and 150ms", mid)
	}
	// Heavy fanout (8000 * 10/s = 80k/s >= 60k/s): reaches max 150ms.
	s.ewmaInterval = 100 * time.Millisecond
	if w := s.aggregationWindowLocked(); w != 150*time.Millisecond {
		s.mu.Unlock()
		t.Fatalf("heavy fanout window=%s, want 150ms", w)
	}
	s.mu.Unlock()
}

func TestRoomStreamCoalescesUnreadRangeAndTracksJoinFloor(t *testing.T) {
	h := newHub(1)
	h.delivery.RoomStreamEnabled = true
	h.delivery.RoomStreamBatches = 2
	h.delivery.MaxMessages = 2
	h.delivery.StreamIdleWindowMS = 10

	s := newRoomStream(h, 9)
	now := time.Now()
	for seq := uint64(1); seq <= 4; seq++ {
		raw, _ := json.Marshal(Message{RoomID: 9, RoomSeq: seq, MessageID: strconv.FormatUint(seq, 10), Type: "danma", Content: "m"})
		s.append(encodedDanma{raw: raw, seq: seq}, now)
	}

	// Two unread batches (seq 1..2 and 3..4) are read sequentially with shared frames.
	firstRead := s.read(1)
	secondRead := s.read(firstRead.next)
	if firstRead.overwritten || firstRead.batch == nil || firstRead.batch.last != 2 || secondRead.batch == nil || secondRead.batch.last != 4 || secondRead.next != 3 {
		t.Fatalf("unexpected sequential stream reads: first=%+v second=%+v", firstRead, secondRead)
	}

	// Join after seq 4 is stored, then overwrite the ring before this client reads.
	c := NewClient(h, nil, 9, 1, "viewer")
	pos, floor := s.join()
	c.streamNext, c.streamFloorSeq = pos, floor
	if floor != 4 {
		t.Fatalf("join floor=%d, want 4", floor)
	}
	for seq := uint64(5); seq <= 10; seq++ {
		raw, _ := json.Marshal(Message{RoomID: 9, RoomSeq: seq, MessageID: strconv.FormatUint(seq, 10), Type: "danma", Content: "m"})
		s.append(encodedDanma{raw: raw, seq: seq}, now)
	}

	readAfterOverwrite := s.read(c.streamNext)
	if !readAfterOverwrite.overwritten {
		t.Fatal("expected overwrite notice when ring wrapped past join cursor")
	}
	after := max(c.lastWrittenSeq.Load(), c.streamFloorSeq)
	if after != 4 || readAfterOverwrite.latestLost != 6 {
		t.Fatalf("after=%d latestLost=%d, want 4 and 6", after, readAfterOverwrite.latestLost)
	}
}

func TestRoomStreamWritePumpBatchesWithoutBroadcastWorkers(t *testing.T) {
	h := newHub(1)
	h.delivery.RoomStreamEnabled = true
	h.delivery.Batching = true
	h.delivery.MaxMessages = 8
	h.delivery.StreamIdleWindowMS = 10
	h.delivery.StreamMinWindowMS = 20
	h.delivery.StreamMaxWindowMS = 200
	go h.Run()
	defer h.Stop()

	ready := make(chan *Client, 2)
	u := upgrader
	u.CheckOrigin = func(*http.Request) bool { return true }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := u.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c := NewClient(h, conn, 42, 0, "")
		h.register <- c
		go c.writePump()
		ready <- c
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	dialerV2 := websocket.Dialer{Subprotocols: []string{batchProtocol}}
	peerV2, _, err := dialerV2.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peerV2.Close()
	cV2 := <-ready

	dialerV1 := websocket.Dialer{Subprotocols: []string{"vite-live-stream-v1"}}
	peerV1, _, err := dialerV1.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peerV1.Close()
	cV1 := <-ready

	// Wait until handleRegister attaches both clients to room 42's stream.
	deadline := time.Now().Add(time.Second)
	for (!cV2.streamAttached.Load() || !cV1.streamAttached.Load()) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	for _, seq := range []uint64{10, 11, 12} {
		h.enqueueBroadcast(Message{RoomID: 42, RoomSeq: seq, MessageID: strconv.FormatUint(seq, 10), Type: "danma", Content: "hello"})
	}

	_ = peerV2.SetReadDeadline(time.Now().Add(2 * time.Second))
	var batch struct {
		Type     string    `json:"type"`
		Messages []Message `json:"messages"`
	}
	if err := peerV2.ReadJSON(&batch); err != nil {
		t.Fatal(err)
	}
	if batch.Type != "danma_batch" || len(batch.Messages) != 3 || batch.Messages[0].RoomSeq != 10 || batch.Messages[2].RoomSeq != 12 {
		t.Fatalf("unexpected v2 batch: %+v", batch)
	}

	_ = peerV1.SetReadDeadline(time.Now().Add(2 * time.Second))
	for _, wantSeq := range []uint64{10, 11, 12} {
		var msg Message
		if err := peerV1.ReadJSON(&msg); err != nil {
			t.Fatal(err)
		}
		if msg.Type != "danma" || msg.RoomSeq != wantSeq {
			t.Fatalf("unexpected v1 message: %+v, want seq=%d", msg, wantSeq)
		}
	}

	if len(cV2.send) != 0 || len(cV1.send) != 0 {
		t.Fatal("ordinary danmaku should not be copied into per-client send queues")
	}
}
