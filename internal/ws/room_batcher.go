package ws

import (
	"container/list"
	"context"
	"encoding/binary"
	"encoding/json"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"live-stream/internal/config"
	"live-stream/internal/model"
)

const batchProtocol = "vite-live-stream-v2"

func deliverySettings() model.DeliveryConfig {
	var d model.DeliveryConfig
	if config.GlobalConfig != nil {
		d = config.GlobalConfig.Danmaku.Delivery
	}
	positive := func(value, fallback, limit int) int {
		if value <= 0 {
			return fallback
		}
		return min(value, limit)
	}
	d.WindowMS = positive(d.WindowMS, 10, 100)
	d.MaxMessages = positive(d.MaxMessages, 16, 128)
	d.MaxBytes = positive(d.MaxBytes, 16384, 65536)
	d.QueueBytes = positive(d.QueueBytes, 262144, 1<<24)
	d.QueueAgeMS = positive(d.QueueAgeMS, 2000, 60000)
	d.CompressBytes = positive(d.CompressBytes, 1024, 65536)
	d.WriterWorkers = positive(d.WriterWorkers, max(64, 64*runtime.NumCPU()), 512)
	d.WriterQuantum = positive(d.WriterQuantum, 4, 32)
	d.WriteTimeoutMS = positive(d.WriteTimeoutMS, 1000, 10000)
	d.SubscriberQueueCapacity = positive(d.SubscriberQueueCapacity, 1024, 16384)
	d.SubscriberQueueBytes = positive(d.SubscriberQueueBytes, 16<<20, 256<<20)
	d.RoomStreamBatches = positive(d.RoomStreamBatches, 1024, 16384)
	d.RoomStreamBytes = positive(d.RoomStreamBytes, 16<<20, 256<<20)
	if d.StreamIdleWindowMS < 0 {
		d.StreamIdleWindowMS = 0
	} else if d.StreamIdleWindowMS > 50 {
		d.StreamIdleWindowMS = 50
	}
	d.StreamMinWindowMS = positive(d.StreamMinWindowMS, 15, 200)
	d.StreamMaxWindowMS = positive(d.StreamMaxWindowMS, 100, 1000)
	if d.StreamMaxWindowMS < d.StreamMinWindowMS {
		d.StreamMaxWindowMS = d.StreamMinWindowMS
	}
	d.ReactorWorkers = positive(d.ReactorWorkers, max(4, runtime.NumCPU()*2), 64)
	// This code path is deliberately retired. Keep the fields only so older
	// configuration files continue to decode without changing wire behavior.
	d.SharedWriters = false
	return d
}

const (
	wsOpcodeText  byte = 0x1
	wsOpcodeClose byte = 0x8
	wsOpcodePing  byte = 0x9
)

var staticPingFrame = []byte{0x80 | wsOpcodePing, 0x00}

// encodeWSFrame builds an unmasked RFC 6455 server-to-client frame once so all
// connections in a room can share and write the exact same backing slice.
func encodeWSFrame(opcode byte, payload []byte) []byte {
	n := len(payload)
	headerLen := 2
	if n >= 126 && n <= 65535 {
		headerLen = 4
	} else if n > 65535 {
		headerLen = 10
	}
	frame := make([]byte, headerLen+n)
	frame[0] = 0x80 | opcode
	switch headerLen {
	case 2:
		frame[1] = byte(n)
	case 4:
		frame[1] = 126
		binary.BigEndian.PutUint16(frame[2:4], uint16(n))
	case 10:
		frame[1] = 127
		binary.BigEndian.PutUint64(frame[2:10], uint64(n))
	}
	copy(frame[headerLen:], payload)
	return frame
}

type encodedDanma struct {
	raw json.RawMessage
	seq uint64
}
type wireFrame struct {
	raw          []byte
	message      *websocket.PreparedMessage
	policy       bool
	first, last  uint64
	count, bytes int
}
type wireGroup struct {
	frame   wireFrame
	singles func() ([]wireFrame, error)
}

func batchPrefix(roomID uint64) string {
	return `{"type":"danma_batch","room_id":` + strconv.FormatUint(roomID, 10) + `,"messages":[`
}

func makeWireGroup(id uint64, items []encodedDanma) (*wireGroup, error) {
	return makeWireGroupWithPrepared(id, items, true)
}

func makeWireGroupWithPrepared(id uint64, items []encodedDanma, includePrepared bool) (*wireGroup, error) {
	prepare := func(data []byte, first, last uint64, count int) (wireFrame, error) {
		raw := encodeWSFrame(wsOpcodeText, data)
		var msg *websocket.PreparedMessage
		if includePrepared {
			var err error
			msg, err = websocket.NewPreparedMessage(websocket.TextMessage, data)
			if err != nil {
				return wireFrame{}, err
			}
		}
		return wireFrame{raw: raw, message: msg, first: first, last: last, count: count, bytes: len(data)}, nil
	}
	data := items[0].raw
	if len(items) > 1 {
		data = []byte(batchPrefix(id))
		for i, item := range items {
			if i > 0 {
				data = append(data, ',')
			}
			data = append(data, item.raw...)
		}
		data = append(data, ']', '}')
	}
	frame, err := prepare(data, items[0].seq, items[len(items)-1].seq, len(items))
	if err != nil {
		return nil, err
	}
	group := &wireGroup{frame: frame}
	if len(items) > 1 {
		group.singles = sync.OnceValues(func() ([]wireFrame, error) {
			out := make([]wireFrame, len(items))
			for i, item := range items {
				f, err := prepare(item.raw, item.seq, item.seq, 1)
				if err != nil {
					return nil, err
				}
				out[i] = f
			}
			return out, nil
		})
	}
	return group, nil
}

func (h *Hub) broadcastGroup(job fanoutJob) {
	var n uint64
	for _, c := range job.room.snapshotShard(job.shard) {
		if job.group.singles != nil && !c.batchCapable {
			frames, err := job.group.singles()
			if err != nil {
				h.requestClientClose(c, 1011, "encode_failed")
				continue
			}
			for i := range frames {
				n += h.enqueueWire(c, &frames[i], job.hot)
			}
		} else {
			n += h.enqueueWire(c, &job.group.frame, job.hot)
		}
	}
	if n > 0 {
		h.metrics.deliveryEnqueuedTotal.Add(n)
	}
}

// The Redis subscriber owns the pending rooms and the single deadline timer.
// Deadlines are ordered because the window starts at the first arrival.
type roomBatcher struct {
	stop    <-chan struct{}
	hub     *Hub
	pending map[uint64]*list.Element
	order   list.List
	timer   *time.Timer
	armed   time.Time
}
type pendingBatch struct {
	id           uint64
	room         *Room
	items        []encodedDanma
	size         int
	started, due time.Time
}

func newRoomBatcher(h *Hub) *roomBatcher {
	t := time.NewTimer(time.Hour)
	t.Stop()
	return &roomBatcher{hub: h, pending: make(map[uint64]*list.Element), timer: t}
}
func (b *roomBatcher) deadline() <-chan time.Time {
	head := b.order.Front()
	if head == nil {
		b.timer.Stop()
		b.armed = time.Time{}
		return nil
	}
	due := head.Value.(*pendingBatch).due
	if !due.Equal(b.armed) {
		b.timer.Reset(time.Until(due))
		b.armed = due
	}
	return b.timer.C
}
func (b *roomBatcher) expire(now time.Time) {
	for e := b.order.Front(); e != nil; e = b.order.Front() {
		p := e.Value.(*pendingBatch)
		if now.Before(p.due) {
			return
		}
		b.flushRoom(p.id)
	}
}
func (b *roomBatcher) flushRoom(id uint64) {
	e := b.pending[id]
	if e == nil {
		return
	}
	p := e.Value.(*pendingBatch)
	delete(b.pending, id)
	b.order.Remove(e)
	if time.Now().After(p.due) {
		b.hub.metrics.lateBatch.Add(1)
	}
	b.hub.metrics.batchWait.observe(time.Since(p.started))
	b.hub.submitGroup(p.room, p.id, p.items, b.stop)
}
func (b *roomBatcher) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	b.stop = ctx.Done()
	b.timer.Stop()
	for e := b.order.Front(); e != nil; e = b.order.Front() {
		b.flushRoom(e.Value.(*pendingBatch).id)
	}
}
func (b *roomBatcher) flushIdleRooms() {
	for e := b.order.Front(); e != nil; {
		p := e.Value.(*pendingBatch)
		e = e.Next()
		if p.room.fanoutPending.Load() == 0 {
			b.flushRoom(p.id)
		}
	}
}

func (b *roomBatcher) add(room *Room, id uint64, item encodedDanma, now time.Time) {
	b.expire(now)
	cfg := b.hub.delivery
	e := b.pending[id]
	if e != nil {
		p := e.Value.(*pendingBatch)
		if p.room != room || p.size+1+len(item.raw) > cfg.MaxBytes {
			b.flushRoom(id)
			e = nil
		}
	}
	base := len(batchPrefix(id)) + 2
	if (e == nil && room.fanoutPending.Load() == 0) || base+len(item.raw) >= cfg.MaxBytes || cfg.MaxMessages == 1 {
		b.hub.submitGroup(room, id, []encodedDanma{item}, b.stop)
		return
	}
	if e == nil {
		// Bound the pending payload to at most 128 * configured batch bytes.
		if b.order.Len() >= 128 {
			b.flushRoom(b.order.Front().Value.(*pendingBatch).id)
		}
		p := &pendingBatch{id: id, room: room, size: base, started: now, due: now.Add(time.Duration(cfg.WindowMS) * time.Millisecond)}
		e = b.order.PushBack(p)
		b.pending[id] = e
	}
	p := e.Value.(*pendingBatch)
	if len(p.items) > 0 {
		p.size++
	}
	p.items = append(p.items, item)
	p.size += len(item.raw)
	if room.fanoutPending.Load() == 0 || len(p.items) >= cfg.MaxMessages || p.size >= cfg.MaxBytes {
		b.flushRoom(id)
	}
}
