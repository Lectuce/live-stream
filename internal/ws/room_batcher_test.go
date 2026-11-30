package ws

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// The test reads one viewer at a time, without TLS or control traffic.
type countingConn struct {
	net.Conn
	received int
}

func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.received += n
	return n, err
}

func TestMixedRoomBatchDelivery(t *testing.T) {
	h := newHub(1)
	h.delivery.Batching = true
	h.delivery.Compression = true
	h.delivery.MaxMessages = 2
	h.delivery.CompressBytes = 1
	h.delivery.WindowMS = 100
	ready := make(chan *Client, 1)
	u := upgrader
	u.CheckOrigin = func(*http.Request) bool { return true }
	u.EnableCompression = true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := u.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		client := NewClient(h, conn, 7, 0, "")
		h.handleRegister(client)
		ready <- client
	}))
	defer server.Close()
	type viewer struct {
		peer       *websocket.Conn
		client     *Client
		wire       *countingConn
		compressed bool
	}
	var viewers []viewer
	for i, proto := range []string{batchProtocol, batchProtocol, "vite-live-stream-v1", ""} {
		dialer := websocket.Dialer{EnableCompression: i == 0}
		var wire *countingConn
		dialer.NetDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := new(net.Dialer).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			wire = &countingConn{Conn: conn}
			return wire, nil
		}
		if proto != "" {
			dialer.Subprotocols = []string{proto}
		}
		peer, response, err := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		if peer.Subprotocol() != proto || (response.Header.Get("Sec-WebSocket-Extensions") != "") != dialer.EnableCompression {
			t.Fatal("negotiation", proto)
		}
		defer peer.Close()
		c := <-ready
		defer c.closeConnection()
		viewers = append(viewers, viewer{peer, c, wire, dialer.EnableCompression})
	}
	room := h.lookupRoom(7)
	room.policy.batching = true
	b := newRoomBatcher(h)
	defer b.close()
	for _, seq := range []uint64{11, 15} {
		h.receiveDanma(Message{RoomID: 7, RoomSeq: seq, MessageID: strconv.FormatUint(seq, 10), Type: "danma", Content: strings.Repeat("abc", 100)}, b)
	}
	for i := 0; i < fanoutShardCount; i++ {
		h.broadcastGroup(<-h.broadcastQueues[0])
	}
	var compressed, plain int
	for _, v := range viewers {
		start := v.wire.received
		_ = v.peer.SetReadDeadline(time.Now().Add(time.Second))
		write := func() {
			t.Helper()
			select {
			case frame := <-v.client.send:
				if !v.client.writeData(frame) {
					t.Fatal("write")
				}
			default:
				t.Fatal("missing frame")
			}
		}
		if v.client.batchCapable {
			write()
			var batch struct {
				Type     string
				Messages []Message
			}
			if err := v.peer.ReadJSON(&batch); err != nil || batch.Type != "danma_batch" || len(batch.Messages) != 2 || batch.Messages[0].RoomSeq != 11 || batch.Messages[1].RoomSeq != 15 {
				t.Fatal(batch, err)
			}
		} else {
			for _, seq := range []uint64{11, 15} {
				write()
				var msg Message
				if err := v.peer.ReadJSON(&msg); err != nil || msg.RoomSeq != seq {
					t.Fatal(msg, err)
				}
			}
		}
		if v.client.batchCapable {
			if v.compressed {
				compressed = v.wire.received - start
			} else {
				plain = v.wire.received - start
			}
		}
		if v.client.queuedBytes.Load() != 0 || v.client.queuedMessages.Load() != 0 || v.client.lastWrittenSeq.Load() != 15 {
			t.Fatal("queue/cursor mismatch")
		}
	}
	if compressed <= 0 || compressed >= plain {
		t.Fatal("wire bytes", compressed, plain)
	}
	t.Logf("same batch: deflate=%d bytes, plain=%d bytes including WS framing", compressed, plain)
	if m := h.MetricsSnapshot(); m.BatchCount != 1 || m.BatchedMessages != 2 || m.DeliveryEnqueuedTotal != 8 || m.WriteCycleDuration.Count != 6 {
		t.Fatalf("bad accounting %+v", m)
	}
}

func TestBatchWindowAndRoomReplacement(t *testing.T) {
	h := newHub(1)
	room := &Room{}
	room.policy.batching = true
	b := newRoomBatcher(h)
	defer b.close()
	now := time.Now()
	add := func(r *Room, seq uint64, at time.Time) {
		b.add(r, 1, encodedDanma{raw: json.RawMessage(`{}`), seq: seq}, at)
	}
	check := func(r *Room, first, last uint64) {
		t.Helper()
		for i := 0; i < fanoutShardCount; i++ {
			select {
			case job := <-h.broadcastQueues[0]:
				if job.room != r || job.group.frame.first != first || job.group.frame.last != last {
					t.Fatal("wrong group")
				}
			default:
				t.Fatal("missing job")
			}
		}
	}
	add(room, 1, now)
	add(room, 3, now.Add(9*time.Millisecond))
	b.expire(now.Add(10 * time.Millisecond))
	check(room, 1, 3)
	add(room, 5, now.Add(time.Second))
	other := &Room{}
	add(other, 7, now.Add(time.Second+time.Millisecond))
	check(room, 5, 5)
	check(other, 7, 7)
	h.delivery.MaxBytes = len(batchPrefix(1)) + 2 + 4
	add(room, 9, now.Add(2*time.Second))
	add(room, 11, now.Add(2*time.Second))
	check(room, 9, 9)
	b.close()
	check(room, 11, 11)
}

func TestBatchEvictionCountsBusinessMessages(t *testing.T) {
	h := newHub(1)
	h.delivery.Batching = true
	h.delivery.QueueBytes = 100
	c := NewClient(h, nil, 1, 0, "")
	f := &wireFrame{count: 3, bytes: 80, first: 1, last: 3}
	h.enqueueWire(c, f, false)
	next := &wireFrame{count: 2, bytes: 70, first: 4, last: 6}
	h.enqueueWire(c, next, false)
	if c.queuedBytes.Load() != 70 || c.queuedMessages.Load() != 2 || h.metrics.droppedOldestTotal.Load() != 3 || len(c.control) != 1 {
		t.Fatal("eviction/notification mismatch")
	}
	c.closeSend()
	if c.queuedBytes.Load() != 0 || c.queuedMessages.Load() != 0 {
		t.Fatal("closed accounting")
	}
}

func TestIdleDeadlineAndDeferredRecovery(t *testing.T) {
	h := newHub(1)
	b := newRoomBatcher(h)
	defer b.close()
	room := &Room{}
	room.policy.batching = true
	b.add(room, 7, encodedDanma{raw: json.RawMessage(`{}`), seq: 1}, time.Now())
	select {
	case <-b.deadline():
		b.expire(time.Now())
	case <-time.After(time.Second):
		t.Fatal("last item stranded")
	}
	if b.order.Len() != 0 || len(h.broadcastQueues[0]) != fanoutShardCount {
		t.Fatal("idle batch did not flush")
	}
	c, peer := socketTestClient(t)
	c.rememberGap(10, 18)
	c.rememberGap(16, 25)
	if !c.sendDeferredGap() {
		t.Fatal("recovery write failed")
	}
	var hint struct {
		After  uint64 `json:"after_seq"`
		Latest uint64 `json:"latest_seq"`
	}
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if err := peer.ReadJSON(&hint); err != nil || hint.After != 10 || hint.Latest != 25 {
		t.Fatal(hint, err)
	}
}

func TestFairWriterServicesStateDuringBurst(t *testing.T) {
	c, peer := socketTestClient(t)
	c.hub.delivery.FairScheduling = true
	data, _ := prepareMessage(map[string]string{"type": "danma"})
	state, _ := prepareMessage(map[string]string{"type": "state"})
	for i := 1; i <= 12; i++ {
		c.trySendData(data, uint64(i), false, clientQueueSize)
	}
	c.replaceState(state)
	done := make(chan struct{})
	go func() { c.writePump(); close(done) }()
	defer func() { c.closeSend(); <-done }()
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	for i := 0; i < 9; i++ {
		var msg map[string]string
		if err := peer.ReadJSON(&msg); err != nil {
			t.Fatal(err)
		}
		want := "danma"
		if i == 8 {
			want = "state"
		}
		if msg["type"] != want {
			t.Fatalf("frame %d: %v, want %s", i, msg, want)
		}
	}
}

// One iteration delivers the same eight messages to 8000 in-memory queues.
// It includes encoding and queue bookkeeping, but no socket writes or batch wait.
func BenchmarkRoomBatchFanout8000(b *testing.B) {
	for _, width := range []int{1, 8} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			h := newHub(1)
			h.delivery.Batching = width > 1
			clients := make([]*Client, 8000)
			for i := range clients {
				c := NewClient(h, nil, 1, uint64(i), "viewer")
				c.batchCapable = true
				h.handleRegister(c)
				clients[i] = c
			}
			room := h.lookupRoom(1)
			for shard := 0; shard < fanoutShardCount; shard++ {
				room.snapshotShard(shard)
			}
			var items [8]encodedDanma
			for i := range items {
				seq := uint64(i + 1)
				raw, err := json.Marshal(Message{RoomID: 1, RoomSeq: seq, MessageID: strconv.Itoa(i), Type: "danma", Content: "hello"})
				if err != nil {
					b.Fatal(err)
				}
				items[i] = encodedDanma{raw: raw, seq: seq}
			}
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				for offset := 0; offset < len(items); offset += width {
					group, err := makeWireGroup(1, items[offset:offset+width])
					if err != nil {
						b.Fatal(err)
					}
					for shard := 0; shard < fanoutShardCount; shard++ {
						h.broadcastGroup(fanoutJob{room: room, shard: shard, group: group})
					}
					for _, c := range clients {
						c.account(<-c.send, -1)
					}
				}
			}
		})
	}
}
