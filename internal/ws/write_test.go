package ws

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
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
	return socketClientOnHub(t, newHub(1))
}

// Accept the pipe for the first handshake. Its zero-sized transport buffer
// makes a stopped reader reproducible independently of TCP autotuning.
type pipeListener struct {
	net.Listener
	first net.Conn
}

func (l *pipeListener) Accept() (net.Conn, error) {
	if l.first != nil {
		c := l.first
		l.first = nil
		return c, nil
	}
	return l.Listener.Accept()
}

func socketClientOnHub(t *testing.T, h *Hub) (*Client, *websocket.Conn) {
	t.Helper()
	return socketClientOnTransport(t, h, false)
}

func socketClientOnTransport(t *testing.T, h *Hub, unbuffered bool) (*Client, *websocket.Conn) {
	t.Helper()
	connections := make(chan *websocket.Conn, 1)
	u := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := u.Upgrade(w, r, nil)
		if err == nil {
			connections <- c
		}
	}))
	dialer := *websocket.DefaultDialer
	if unbuffered {
		server, peer := net.Pipe()
		s.Listener = &pipeListener{Listener: s.Listener, first: server}
		dialer.NetDialContext = func(context.Context, string, string) (net.Conn, error) { return peer, nil }
	}
	s.Start()
	t.Cleanup(s.Close)
	peer, _, err := dialer.Dial("ws"+strings.TrimPrefix(s.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	client := NewClient(h, <-connections, 1, 1, "writer")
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

func TestWriteTimeoutDependsOnWriterMode(t *testing.T) {
	h := newHub(1)
	h.delivery.WriteTimeoutMS = 200
	c := NewClient(h, nil, 1, 1, "writer")
	if timeout := c.writeTimeout(); timeout != writeWait {
		t.Fatalf("per-connection timeout=%s, want %s", timeout, writeWait)
	}
	h.sharedWriters = true
	if timeout := c.writeTimeout(); timeout != 200*time.Millisecond {
		t.Fatalf("shared-writer timeout=%s, want 200ms", timeout)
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

func startTestWriters(t *testing.T, h *Hub, clients []*Client) {
	t.Helper()
	if h.sharedWriters {
		for range 2 {
			h.workers.Go(h.writerWorker)
		}
	} else {
		for _, c := range clients {
			h.workers.Go(c.writePump)
		}
	}
	t.Cleanup(func() { h.cancel(); h.workers.Wait() })
}

func TestRoomWritersRecoverTogether(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run("shared="+strconv.FormatBool(shared), func(t *testing.T) {
			h := newHub(1)
			h.sharedWriters, h.writerQuantum = shared, 4
			h.writerReady = make(chan *Client, 64)
			h.delivery.QueueAgeMS = 2000
			h.delivery.Batching = true
			const viewers = 32
			var clients []*Client
			var peers []*websocket.Conn
			for range viewers {
				c, peer := socketClientOnHub(t, h)
				h.handleRegister(c)
				clients, peers = append(clients, c), append(peers, peer)
			}
			for _, seq := range []uint64{3, 7} {
				h.broadcastToRoom(&Message{RoomID: 1, Type: "danma", RoomSeq: seq})
			}
			// Pause all writers before their first dequeue. Inject an old enqueue
			// timestamp to reproduce the two-second backlog deterministically.
			for _, c := range clients {
				for range 2 {
					f := <-c.send
					f.enqueuedAt = time.Now().Add(-3 * time.Second)
					c.send <- f
				}
			}
			startTestWriters(t, h, clients)
			for _, peer := range peers {
				_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
				for _, seq := range []uint64{3, 7} {
					var m Message
					if err := peer.ReadJSON(&m); err != nil || m.RoomSeq != seq || m.Type != "danma" {
						t.Fatalf("want data %d, received %+v (%v)", seq, m, err)
					}
				}
			}
			m := h.MetricsSnapshot()
			if m.LateMessages != 2*viewers || m.ExpiredMessages != 0 || m.ResyncRequiredTotal != 0 || m.CloseQueued != 0 || m.QueueFullTotal != 0 || m.WriteErrorsTotal != 0 || (shared && m.WriterReadyWait.Count < viewers) || (!shared && m.WriterReadyWait.Count != 0) {
				t.Fatalf("unexpected pause recovery metrics: %+v", m)
			}
		})
	}
}

func TestStoppedReaderDoesNotBlockOtherViewer(t *testing.T) {
	h := newHub(1)
	h.sharedWriters, h.writerQuantum = true, 4
	h.writerReady = make(chan *Client, 4)
	h.delivery.WriteTimeoutMS = 200
	slow, _ := socketClientOnTransport(t, h, true)
	healthy, peer := socketClientOnHub(t, h)
	small, _ := prepareMessage(map[string]string{"type": "danma"})
	slow.trySendData(small, 1, false, clientQueueSize)
	healthy.trySendData(small, 1, false, clientQueueSize)
	startTestWriters(t, h, []*Client{slow, healthy})
	_ = peer.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := peer.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	select {
	case c := <-h.unregister:
		if c != slow || slow.lastWrittenSeq.Load() != 0 {
			t.Fatal("wrong connection closed or cursor advanced")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("blocked write did not terminate")
	}
	healthy.trySendData(small, 2, false, clientQueueSize)
	if _, _, err := peer.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	if h.metrics.writeErrorsTotal.Load() != 1 || healthy.isClosing() {
		t.Fatal("slow viewer affected healthy writer")
	}
}
