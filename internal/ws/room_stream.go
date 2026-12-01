package ws

import (
	"sync"
	"sync/atomic"
	"time"
)

// streamBatch is immutable after publication. Every client in a room points to
// this same object; only its cursor is connection-local.
type streamBatch struct {
	group     *wireGroup
	items     []encodedDanma
	first     uint64
	last      uint64
	count     int
	bytes     int
	createdAt time.Time
}

type streamRead struct {
	batches     []*streamBatch
	next        uint64
	overwritten bool
	latestLost  uint64
}

// roomStream is a bounded circular log of prepared room batches. Positions are
// monotonic batch positions and are intentionally independent of room_seq.
type roomStream struct {
	mu           sync.Mutex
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
	return &roomStream{
		roomID:  roomID,
		hub:     h,
		ring:    make([]*streamBatch, h.delivery.RoomStreamBatches),
		next:    1,
		notify:  make(chan struct{}),
		pending: make([]encodedDanma, 0, h.delivery.MaxMessages),
	}
}

func (s *roomStream) setClients(n int) {
	if s == nil {
		return
	}
	s.clients.Store(int64(n))
}

func (s *roomStream) join() (next, latestSeq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.next, s.latestSeq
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
	minWindow := time.Duration(s.hub.delivery.StreamMinWindowMS) * time.Millisecond
	maxWindow := time.Duration(s.hub.delivery.StreamMaxWindowMS) * time.Millisecond
	if minWindow <= 0 {
		minWindow = 20 * time.Millisecond
	}
	if maxWindow <= minWindow {
		return minWindow
	}
	if s.ewmaInterval <= 0 {
		return minWindow
	}
	clients := s.clients.Load()
	var loadRatio float64
	if clients > 0 {
		// Estimate fanout deliveries/sec. Low fanout keeps minWindow (20ms) for
		// snappy delivery; high fanout expands up to maxWindow (200ms) to coalesce batches.
		fanoutRate := float64(clients) / s.ewmaInterval.Seconds()
		const lowFanoutRate = 10000.0
		const highFanoutRate = 50000.0
		loadRatio = (fanoutRate - lowFanoutRate) / (highFanoutRate - lowFanoutRate)
	} else {
		// Standalone stream fallback without Hub registrations:
		// sparse arrivals (>= maxWindow) stay at minWindow; dense arrivals (<= minWindow) expand to maxWindow.
		loadRatio = float64(maxWindow-s.ewmaInterval) / float64(maxWindow-minWindow)
	}
	if loadRatio <= 0 {
		return minWindow
	}
	if loadRatio >= 1 {
		return maxWindow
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
	if len(s.pending) == 0 {
		s.pendingAt = now
		s.pendingBytes = base
		window := s.aggregationWindowLocked()
		s.timerGen++
		generation := s.timerGen
		s.timer = time.AfterFunc(window, func() { s.flushGeneration(generation) })
	} else {
		s.pendingBytes++
	}
	s.pending = append(s.pending, item)
	s.pendingBytes += itemBytes
	if len(s.pending) >= s.hub.delivery.MaxMessages || s.pendingBytes >= s.hub.delivery.MaxBytes {
		s.flushLocked()
	}
}

func (s *roomStream) flushGeneration(generation uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if generation != s.timerGen {
		return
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
	group, err := makeWireGroup(s.roomID, items)
	if err != nil {
		s.pending = s.pending[:0]
		s.pendingBytes = 0
		return
	}
	batch := &streamBatch{
		group: group, items: items, first: items[0].seq, last: items[len(items)-1].seq,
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
	close(s.notify)
	s.notify = make(chan struct{})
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

func (s *roomStream) readRange(position uint64, coalesce bool, maxMessages, maxBytes int) streamRead {
	s.mu.Lock()
	defer s.mu.Unlock()
	oldest := s.next - uint64(s.size)
	result := streamRead{next: position}
	if position < oldest {
		result.overwritten = true
		result.latestLost = s.evictedLast
		position = oldest
		result.next = oldest
	}
	if position >= s.next || s.size == 0 {
		return result
	}
	firstIndex := (s.head + int(position-oldest)) % len(s.ring)
	first := s.ring[firstIndex]
	if !coalesce || position+1 >= s.next {
		result.batches = []*streamBatch{first}
		result.next = position + 1
		return result
	}

	batches := make([]*streamBatch, 0, 4)
	batches = append(batches, first)
	totalMessages := first.count
	totalBytes := first.bytes
	nextPos := position + 1
	for nextPos < s.next {
		idx := (s.head + int(nextPos-oldest)) % len(s.ring)
		candidate := s.ring[idx]
		if (maxMessages > 0 && totalMessages+candidate.count > maxMessages) ||
			(maxBytes > 0 && totalBytes+candidate.bytes > maxBytes) {
			break
		}
		batches = append(batches, candidate)
		totalMessages += candidate.count
		totalBytes += candidate.bytes
		nextPos++
	}
	result.batches = batches
	result.next = nextPos
	return result
}

func (s *roomStream) signal(position uint64) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	oldest := s.next - uint64(s.size)
	if position < oldest || position < s.next {
		ready := make(chan struct{})
		close(ready)
		return ready
	}
	if s.closed {
		return nil
	}
	return s.notify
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
	close(s.notify)
}
