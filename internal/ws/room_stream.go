package ws

import (
	"sync"
	"sync/atomic"
	"time"
)

var closedStreamSignal = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

// streamBatch is immutable after publication. Every client in a room points to
// this same object; only its cursor is connection-local.
type streamBatch struct {
	group     *wireGroup
	first     uint64
	last      uint64
	count     int
	bytes     int
	createdAt time.Time
}

type streamRead struct {
	batch       *streamBatch
	next        uint64
	overwritten bool
	latestLost  uint64
}

// streamView is an immutable snapshot published on every room batch flush so
// thousands of connection writers can read and wait lock-free.
type streamView struct {
	batches     []*streamBatch
	firstPos    uint64
	nextPos     uint64
	latestSeq   uint64
	evictedLast uint64
	notify      chan struct{}
	closed      bool
}

// roomStream is a bounded circular log of prepared room batches. Positions are
// monotonic batch positions and are intentionally independent of room_seq.
type roomStream struct {
	mu           sync.Mutex
	view         atomic.Pointer[streamView]
	roomID       uint64
	hub          *Hub
	ring         []*streamBatch
	head         int
	size         int
	bytes        int
	next         uint64
	latestSeq    uint64
	evictedLast  uint64
	notify       chan struct{}
	closed       bool
	clients      atomic.Int64
	pending      []encodedDanma
	pendingBytes int
	pendingAt    time.Time
	timer        *time.Timer
	timerGen     uint64
	lastArrival  time.Time
	ewmaInterval time.Duration
}

func newRoomStream(h *Hub, roomID uint64) *roomStream {
	notify := make(chan struct{})
	s := &roomStream{
		roomID:  roomID,
		hub:     h,
		ring:    make([]*streamBatch, h.delivery.RoomStreamBatches),
		next:    1,
		notify:  notify,
		pending: make([]encodedDanma, 0, h.delivery.MaxMessages),
	}
	s.view.Store(&streamView{
		firstPos: 1,
		nextPos:  1,
		notify:   notify,
	})
	return s
}

func (s *roomStream) setClients(n int) {
	if s == nil {
		return
	}
	s.clients.Store(int64(n))
}

func (s *roomStream) join() (next, latestSeq uint64) {
	v := s.view.Load()
	return v.nextPos, v.latestSeq
}

func (s *roomStream) pendingStats() (messages, bytes int64) {
	if s == nil {
		return 0, 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return int64(len(s.pending)), int64(s.pendingBytes)
}

func (s *roomStream) aggregationWindowLocked() time.Duration {
	idleWindow := time.Duration(s.hub.delivery.StreamIdleWindowMS) * time.Millisecond
	if idleWindow < 0 {
		idleWindow = 0
	}
	minWindow := time.Duration(s.hub.delivery.StreamMinWindowMS) * time.Millisecond
	maxWindow := time.Duration(s.hub.delivery.StreamMaxWindowMS) * time.Millisecond
	if minWindow <= 0 {
		minWindow = 20 * time.Millisecond
	}
	if maxWindow <= minWindow {
		return max(minWindow, idleWindow)
	}
	clients := s.clients.Load()
	if s.ewmaInterval <= 0 {
		if clients >= 2000 {
			return minWindow
		}
		return idleWindow
	}
	inboundQPS := 1.0 / s.ewmaInterval.Seconds()
	var loadRatio float64
	if clients > 0 {
		// Scale batching by actual per-second frame fanout (clients * inboundQPS)
		// so small rooms stay instant while 8k-viewer rooms batch syscalls safely.
		fanoutRate := float64(clients) * inboundQPS
		const lowFanoutRate = 10000.0
		const highFanoutRate = 60000.0
		if fanoutRate <= lowFanoutRate {
			return idleWindow
		}
		if fanoutRate >= highFanoutRate {
			return maxWindow
		}
		loadRatio = (fanoutRate - lowFanoutRate) / (highFanoutRate - lowFanoutRate)
	} else {
		const lowInboundQPS = 20.0
		const highInboundQPS = 100.0
		if inboundQPS <= lowInboundQPS {
			return idleWindow
		}
		if inboundQPS >= highInboundQPS {
			return maxWindow
		}
		loadRatio = (inboundQPS - lowInboundQPS) / (highInboundQPS - lowInboundQPS)
	}
	return minWindow + time.Duration(loadRatio*float64(maxWindow-minWindow))
}

func (s *roomStream) append(item encodedDanma, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if !s.lastArrival.IsZero() {
		interval := now.Sub(s.lastArrival)
		if interval > 0 {
			if s.ewmaInterval == 0 {
				s.ewmaInterval = interval
			} else {
				// Alpha=1/4 smooths jitter while reacting within a few messages.
				s.ewmaInterval = (3*s.ewmaInterval + interval) / 4
			}
		}
	}
	s.lastArrival = now
	if item.seq > s.latestSeq {
		s.latestSeq = item.seq
	}

	base := len(batchPrefix(s.roomID)) + 2
	itemBytes := len(item.raw)
	if len(s.pending) > 0 && s.pendingBytes+1+itemBytes > s.hub.delivery.MaxBytes {
		s.flushLocked()
	}
	immediate := false
	if len(s.pending) == 0 {
		s.pendingAt = now
		s.pendingBytes = base
		window := s.aggregationWindowLocked()
		if window <= 0 {
			immediate = true
		} else {
			s.timerGen++
			generation := s.timerGen
			s.timer = time.AfterFunc(window, func() { s.flushGeneration(generation) })
		}
	} else {
		s.pendingBytes++
	}
	s.pending = append(s.pending, item)
	s.pendingBytes += itemBytes
	if immediate || s.timer == nil || len(s.pending) >= s.hub.delivery.MaxMessages || s.pendingBytes >= s.hub.delivery.MaxBytes {
		s.flushLocked()
	}
}

func (s *roomStream) flushGeneration(generation uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if generation != s.timerGen {
		return
	}
	if s.hub.reactorBusy() && len(s.pending) > 0 && len(s.pending) < s.hub.delivery.MaxMessages && s.pendingBytes < s.hub.delivery.MaxBytes {
		maxHold := time.Duration(s.hub.delivery.StreamMaxWindowMS)*time.Millisecond + 40*time.Millisecond
		if time.Since(s.pendingAt) < maxHold {
			s.timerGen++
			nextGen := s.timerGen
			s.timer = time.AfterFunc(15*time.Millisecond, func() { s.flushGeneration(nextGen) })
			return
		}
	}
	s.flushLocked()
}

func (s *roomStream) flushLocked() {
	if len(s.pending) == 0 || s.closed {
		return
	}
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	s.timerGen++
	items := append([]encodedDanma(nil), s.pending...)
	group, err := makeWireGroupWithPrepared(s.roomID, items, !s.hub.usesReactor())
	if err != nil {
		s.pending = s.pending[:0]
		s.pendingBytes = 0
		return
	}
	batch := &streamBatch{
		group: group, first: items[0].seq, last: items[len(items)-1].seq,
		count: len(items), bytes: group.frame.bytes, createdAt: s.pendingAt,
	}
	s.pending = s.pending[:0]
	s.pendingBytes = 0
	s.hub.metrics.batchWait.observe(time.Since(batch.createdAt))
	if batch.count > 1 {
		i := 0
		for i < 4 && batch.count > 2<<i {
			i++
		}
		s.hub.metrics.batchSizes[i].Add(1)
		s.hub.metrics.batchCount.Add(1)
		s.hub.metrics.batchedMessages.Add(uint64(batch.count))
		s.hub.metrics.batchBytes.Add(uint64(batch.bytes))
	}

	for s.size == len(s.ring) || (s.size > 0 && s.bytes+batch.bytes > s.hub.delivery.RoomStreamBytes) {
		s.evictLocked()
	}
	index := (s.head + s.size) % len(s.ring)
	s.ring[index] = batch
	s.size++
	s.bytes += batch.bytes
	s.next++

	if s.hub.usesReactor() {
		s.publishViewLocked(s.notify)
		s.hub.notifyReactorStream(s)
		return
	}
	oldNotify := s.notify
	nextNotify := make(chan struct{})
	s.notify = nextNotify
	s.publishViewLocked(nextNotify)
	close(oldNotify)
}

func (s *roomStream) publishViewLocked(notify chan struct{}) {
	batches := make([]*streamBatch, s.size)
	for i := 0; i < s.size; i++ {
		batches[i] = s.ring[(s.head+i)%len(s.ring)]
	}
	s.view.Store(&streamView{
		batches:     batches,
		firstPos:    s.next - uint64(s.size),
		nextPos:     s.next,
		latestSeq:   s.latestSeq,
		evictedLast: s.evictedLast,
		notify:      notify,
		closed:      s.closed,
	})
}

func (s *roomStream) evictLocked() {
	if s.size == 0 {
		return
	}
	old := s.ring[s.head]
	s.ring[s.head] = nil
	s.head = (s.head + 1) % len(s.ring)
	s.size--
	s.bytes -= old.bytes
	s.evictedLast = old.last
}

func (s *roomStream) read(position uint64) streamRead {
	v := s.view.Load()
	result := streamRead{next: position}
	if position < v.firstPos {
		result.overwritten = true
		result.latestLost = v.evictedLast
		position = v.firstPos
		result.next = v.firstPos
	}
	if position >= v.nextPos || len(v.batches) == 0 {
		return result
	}
	result.batch = v.batches[position-v.firstPos]
	result.next = position + 1
	return result
}

func (s *roomStream) signal(position uint64) <-chan struct{} {
	v := s.view.Load()
	if position < v.firstPos || position < v.nextPos {
		return closedStreamSignal
	}
	if v.closed {
		return nil
	}
	return v.notify
}

func (s *roomStream) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
	}
	s.publishViewLocked(s.notify)
	close(s.notify)
}
