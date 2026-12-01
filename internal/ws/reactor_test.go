package ws

import (
	"bytes"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestEncodeWSFrameLengthsAndRoundTrip(t *testing.T) {
	for _, size := range []int{0, 1, 125, 126, 512, 65535, 65536} {
		payload := bytes.Repeat([]byte("a"), size)
		frame := encodeWSFrame(wsOpcodeText, payload)
		if frame[0] != 0x81 {
			t.Fatalf("size=%d first byte=0x%x, want 0x81", size, frame[0])
		}
		var headerLen int
		switch {
		case size < 126:
			headerLen = 2
			if int(frame[1]) != size {
				t.Fatalf("size=%d short len=%d", size, frame[1])
			}
		case size <= 65535:
			headerLen = 4
			if frame[1] != 126 || int(binary.BigEndian.Uint16(frame[2:4])) != size {
				t.Fatalf("size=%d 16-bit header mismatch", size)
			}
		default:
			headerLen = 10
			if frame[1] != 127 || int(binary.BigEndian.Uint64(frame[2:10])) != size {
				t.Fatalf("size=%d 64-bit header mismatch", size)
			}
		}
		if !bytes.Equal(frame[headerLen:], payload) {
			t.Fatalf("size=%d payload mismatch", size)
		}
	}
}

func TestShardReactorDeliversWithoutWritePumpGoroutines(t *testing.T) {
	h := newHub(1)
	h.delivery.RoomStreamEnabled = true
	h.delivery.ReactorEnabled = true
	h.delivery.ReactorWorkers = 4
	h.delivery.Batching = true
	h.delivery.MaxMessages = 8
	h.delivery.StreamIdleWindowMS = 0
	h.delivery.StreamMinWindowMS = 15
	h.delivery.StreamMaxWindowMS = 100
	h.enableReactor()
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
		c := NewClient(h, conn, 77, 0, "")
		h.register <- c
		ready <- c
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	peerV2, _, err := (&websocket.Dialer{Subprotocols: []string{batchProtocol}}).Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peerV2.Close()
	cV2 := <-ready

	peerV1, _, err := (&websocket.Dialer{Subprotocols: []string{"vite-live-stream-v1"}}).Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peerV1.Close()
	cV1 := <-ready

	if !cV2.reactorManaged || cV2.send != nil || cV2.gapWake != nil {
		t.Fatalf("expected reactor client to skip per-connection channel allocation: managed=%v send=%v", cV2.reactorManaged, cV2.send != nil)
	}

	deadline := time.Now().Add(2 * time.Second)
	for (func() int {
		sh := h.reactor.shardFor(cV2)
		sh.mu.Lock()
		n := len(sh.cmds)
		sh.mu.Unlock()
		return n
	}() > 0 || !cV2.streamAttached.Load() || !cV1.streamAttached.Load()) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// Let handleAdd run on both shards before sending.
	time.Sleep(20 * time.Millisecond)

	// Control, state, and immediate (0ms idle window) danmaku should all flow through Reactor.
	h.enqueueJSON(cV2, map[string]any{"type": "accepted", "message_id": "m-ctrl"})
	h.enqueueBroadcast(Message{RoomID: 77, RoomSeq: 1, MessageID: strconv.Itoa(1), Type: "danma", Content: "fast"})

	_ = peerV2.SetReadDeadline(time.Now().Add(2 * time.Second))
	var ctrl struct {
		Type      string `json:"type"`
		MessageID string `json:"message_id"`
	}
	if err := peerV2.ReadJSON(&ctrl); err != nil {
		t.Fatalf("v2 read ctrl: %v", err)
	}
	if ctrl.Type != "accepted" || ctrl.MessageID != "m-ctrl" {
		t.Fatalf("unexpected v2 ctrl: %+v", ctrl)
	}

	var msgV2 Message
	if err := peerV2.ReadJSON(&msgV2); err != nil {
		t.Fatalf("v2 read danma: %v", err)
	}
	if msgV2.Type != "danma" || msgV2.RoomSeq != 1 || msgV2.Content != "fast" {
		t.Fatalf("unexpected v2 danma: %+v", msgV2)
	}

	_ = peerV1.SetReadDeadline(time.Now().Add(2 * time.Second))
	var msgV1 Message
	if err := peerV1.ReadJSON(&msgV1); err != nil {
		t.Fatalf("v1 read danma: %v", err)
	}
	if msgV1.Type != "danma" || msgV1.RoomSeq != 1 || msgV1.Content != "fast" {
		t.Fatalf("unexpected v1 danma: %+v", msgV1)
	}

	// Verify state broadcast also flows cleanly through Reactor.
	h.broadcastStateToRoom(&Message{
		Type:   "system",
		RoomID: 77,
		Data:   map[string]any{"sub_type": "room_state", "online_count": 2},
	})
	var stateMsg struct {
		Type string         `json:"type"`
		Data map[string]any `json:"data"`
	}
	if err := peerV2.ReadJSON(&stateMsg); err != nil {
		t.Fatalf("v2 read state: %v", err)
	}
	if stateMsg.Type != "system" || stateMsg.Data["sub_type"] != "room_state" {
		t.Fatalf("unexpected state msg: %+v", stateMsg)
	}
}

func TestShardReactorPartialWriteRecovery(t *testing.T) {
	c, peer := socketTestClient(t)
	h := c.hub
	h.delivery.RoomStreamEnabled = true
	h.delivery.ReactorEnabled = true
	h.enableReactor()

	c.reactorManaged = true
	c.netConn, c.rawConn, c.rawFD = extractRawConn(c.conn)
	sh := h.reactor.shardFor(c)
	sh.handleAdd(c, nil)

	payload := []byte(`{"type":"danma","room_seq":99,"content":"split-frame"}`)
	frame := encodeWSFrame(wsOpcodeText, payload)
	split := len(frame) / 2
	if _, _, err := sh.writeRawOnce(c, frame[:split]); err != nil {
		t.Fatalf("first partial write failed: %v", err)
	}
	sh.armPartialWrite(c, frame[split:], time.Now())
	if len(c.pendingTail) == 0 {
		t.Fatal("expected pendingTail to be armed")
	}

	sh.resumeBlockedClient(c)
	if len(c.pendingTail) != 0 {
		t.Fatalf("expected pendingTail to drain, remaining=%d", len(c.pendingTail))
	}

	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	var got Message
	if err := peer.ReadJSON(&got); err != nil {
		t.Fatalf("peer read split frame failed: %v", err)
	}
	if got.RoomSeq != 99 || got.Content != "split-frame" {
		t.Fatalf("unexpected decoded message: %+v", got)
	}
}
