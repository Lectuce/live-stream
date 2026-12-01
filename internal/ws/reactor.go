package ws

import (
	"encoding/json"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

type reactorCmdKind uint8

const (
	reactorCmdAdd reactorCmdKind = iota
	reactorCmdRemove
	reactorCmdClose
)

type reactorCmd struct {
	kind   reactorCmdKind
	client *Client
	stream *roomStream
	code   int
	reason string
}

type reactorStateUpdate struct {
	roomID uint64
	raw    []byte
}

type reactorHub struct {
	hub        *Hub
	shards     []*shardReactor
	busyShards atomic.Int32
}

func newReactorHub(hub *Hub, workerCount int) *reactorHub {
	if workerCount < 1 {
		workerCount = 1
	}
	r := &reactorHub{
		hub:    hub,
		shards: make([]*shardReactor, workerCount),
	}
	for i := range r.shards {
		r.shards[i] = newShardReactor(i, hub)
	}
	return r
}

func (r *reactorHub) start() {
	for _, s := range r.shards {
		shard := s
		r.hub.workers.Add(1)
		go func() {
			defer r.hub.workers.Done()
			shard.run()
		}()
	}
}

func (r *reactorHub) shardFor(c *Client) *shardReactor {
	return r.shards[c.connectionID%uint64(len(r.shards))]
}

func (r *reactorHub) addClient(c *Client, stream *roomStream) {
	if r == nil || c == nil {
		return
	}
	s := r.shardFor(c)
	c.reactorPoller = s.poller
	s.enqueueCmd(reactorCmd{
		kind:   reactorCmdAdd,
		client: c,
		stream: stream,
	})
}

func (r *reactorHub) removeClient(c *Client) {
	if r == nil || c == nil {
		return
	}
	r.shardFor(c).enqueueCmd(reactorCmd{
		kind:   reactorCmdRemove,
		client: c,
	})
}

func (r *reactorHub) closeClient(c *Client, code int, reason string) {
	if r == nil || c == nil {
		return
	}
	r.shardFor(c).enqueueCmd(reactorCmd{
		kind:   reactorCmdClose,
		client: c,
		code:   code,
		reason: reason,
	})
}

func (r *reactorHub) notifyStream(stream *roomStream) {
	if r == nil || stream == nil {
		return
	}
	for _, s := range r.shards {
		s.enqueueReadyRoom(stream)
	}
}

func (r *reactorHub) enqueueControl(c *Client) {
	if r == nil || c == nil {
		return
	}
	r.shardFor(c).enqueueCtrlClient(c)
}

func (r *reactorHub) broadcastState(roomID uint64, raw []byte) {
	if r == nil || len(raw) == 0 {
		return
	}
	for _, s := range r.shards {
		s.enqueueStateUpdate(reactorStateUpdate{roomID: roomID, raw: raw})
	}
}

type shardReactor struct {
	id     int
	hub    *Hub
	poller *reactorPoller

	mu           sync.Mutex
	woken        bool
	cmds         []reactorCmd
	readyRooms   map[uint64]*roomStream
	ctrlClients  map[*Client]struct{}
	stateUpdates map[uint64][]byte

	// Owned exclusively by this shard goroutine inside run().
	clients     []*Client
	rooms       map[uint64][]*Client
	roomStreams map[uint64]*roomStream
	byFD        map[int]*Client
	blocked     map[*Client]struct{}
	lastSweep   time.Time

	// Reusable raw write state owned solely by this shard goroutine (0 allocs/write).
	writeData  []byte
	writeN     int
	writeErr   error
	writeBlock bool
	writeFn    func(fd uintptr) bool
}

func newShardReactor(id int, hub *Hub) *shardReactor {
	poller, err := newReactorPoller()
	if err != nil {
		poller = newFallbackReactorPoller()
	}
	s := &shardReactor{
		id:           id,
		hub:          hub,
		poller:       poller,
		readyRooms:   make(map[uint64]*roomStream, 16),
		ctrlClients:  make(map[*Client]struct{}, 64),
		stateUpdates: make(map[uint64][]byte, 16),
		rooms:        make(map[uint64][]*Client, 16),
		roomStreams:  make(map[uint64]*roomStream, 16),
		byFD:         make(map[int]*Client, 256),
		blocked:      make(map[*Client]struct{}, 32),
		lastSweep:    time.Now(),
	}
	s.initWriteFn()
	return s
}

func (s *shardReactor) wakeLocked() {
	if !s.woken {
		s.woken = true
		s.poller.wake()
	}
}

func (s *shardReactor) enqueueCmd(cmd reactorCmd) {
	s.mu.Lock()
	s.cmds = append(s.cmds, cmd)
	s.wakeLocked()
	s.mu.Unlock()
}

func (s *shardReactor) enqueueReadyRoom(stream *roomStream) {
	s.mu.Lock()
	s.readyRooms[stream.roomID] = stream
	s.wakeLocked()
	s.mu.Unlock()
}

func (s *shardReactor) enqueueCtrlClient(c *Client) {
	s.mu.Lock()
	s.ctrlClients[c] = struct{}{}
	s.wakeLocked()
	s.mu.Unlock()
}

func (s *shardReactor) enqueueStateUpdate(update reactorStateUpdate) {
	s.mu.Lock()
	s.stateUpdates[update.roomID] = update.raw
	s.wakeLocked()
	s.mu.Unlock()
}

func (s *shardReactor) drainInbox() (
	cmds []reactorCmd,
	readyRooms map[uint64]*roomStream,
	ctrlClients map[*Client]struct{},
	stateUpdates map[uint64][]byte,
) {
	s.mu.Lock()
	s.woken = false
	if len(s.cmds) > 0 {
		cmds = s.cmds
		s.cmds = nil
	}
	if len(s.readyRooms) > 0 {
		readyRooms = s.readyRooms
		s.readyRooms = make(map[uint64]*roomStream, 16)
	}
	if len(s.ctrlClients) > 0 {
		ctrlClients = s.ctrlClients
		s.ctrlClients = make(map[*Client]struct{}, 64)
	}
	if len(s.stateUpdates) > 0 {
		stateUpdates = s.stateUpdates
		s.stateUpdates = make(map[uint64][]byte, 16)
	}
	s.mu.Unlock()
	return cmds, readyRooms, ctrlClients, stateUpdates
}

func (s *shardReactor) run() {
	defer s.poller.close()
	var writableFDs []int
	var closedFDs []int

	for {
		cmds, readyRooms, ctrlClients, stateUpdates := s.drainInbox()
		for _, cmd := range cmds {
			switch cmd.kind {
			case reactorCmdAdd:
				s.handleAdd(cmd.client, cmd.stream)
			case reactorCmdRemove:
				s.handleRemove(cmd.client)
			case reactorCmdClose:
				s.handleClose(cmd.client, cmd.code, cmd.reason)
			}
		}

		for c := range ctrlClients {
			s.flushClientControl(c)
		}

		for roomID, raw := range stateUpdates {
			clients := s.rooms[roomID]
			for i := len(clients) - 1; i >= 0; i-- {
				c := clients[i]
				if c.closing.Load() {
					continue
				}
				c.reactorState = raw
				s.flushClientState(c)
			}
		}

		for roomID, stream := range readyRooms {
			s.roomStreams[roomID] = stream
			if s.flushRoom(roomID, stream) {
				s.enqueueReadyRoom(stream)
			}
		}

		now := time.Now()
		if now.Sub(s.lastSweep) >= time.Second {
			s.sweepClients(now)
			s.lastSweep = now
		}

		if s.hub.ctx.Err() != nil {
			s.shutdownAll()
			return
		}

		s.mu.Lock()
		hasPending := len(s.cmds) > 0 || len(s.readyRooms) > 0 || len(s.ctrlClients) > 0 || len(s.stateUpdates) > 0
		if hasPending {
			s.mu.Unlock()
			continue
		}
		s.mu.Unlock()

		waitDur := time.Until(s.lastSweep.Add(time.Second))
		if waitDur < 10*time.Millisecond {
			waitDur = 10 * time.Millisecond
		}
		writableFDs = writableFDs[:0]
		closedFDs = closedFDs[:0]
		s.poller.wait(waitDur, &writableFDs, &closedFDs)

		for _, fd := range closedFDs {
			if c := s.byFD[fd]; c != nil {
				s.dropClient(c)
			}
		}
		for _, fd := range writableFDs {
			if c := s.byFD[fd]; c != nil {
				s.resumeBlockedClient(c)
			}
		}
	}
}

func (s *shardReactor) handleAdd(c *Client, stream *roomStream) {
	if c == nil || c.closing.Load() || c.reactorIdx >= 0 {
		return
	}
	c.reactorIdx = len(s.clients)
	s.clients = append(s.clients, c)

	roomList := s.rooms[c.RoomID]
	c.reactorRoomIdx = len(roomList)
	s.rooms[c.RoomID] = append(roomList, c)
	if stream != nil {
		s.roomStreams[c.RoomID] = stream
	}
	if c.rawFD >= 0 {
		s.byFD[c.rawFD] = c
	}

	if !s.flushClientControl(c) {
		return
	}
	if !s.flushClientState(c) {
		return
	}
	if stream != nil {
		s.flushClientStream(c, stream, stream.view.Load())
	}
}

func (s *shardReactor) handleRemove(c *Client) {
	if c == nil || c.reactorIdx < 0 {
		return
	}
	if c.rawFD >= 0 {
		if c.reactorArmed.Swap(false) {
			s.poller.disarm(c.rawFD)
		}
		if cur := s.byFD[c.rawFD]; cur == c {
			delete(s.byFD, c.rawFD)
		}
	}
	delete(s.blocked, c)
	c.pendingTail = nil
	c.reactorState = nil

	idx := c.reactorIdx
	last := len(s.clients) - 1
	if idx != last {
		moved := s.clients[last]
		s.clients[idx] = moved
		moved.reactorIdx = idx
	}
	s.clients[last] = nil
	s.clients = s.clients[:last]
	c.reactorIdx = -1

	if roomList := s.rooms[c.RoomID]; c.reactorRoomIdx >= 0 && c.reactorRoomIdx < len(roomList) {
		rIdx := c.reactorRoomIdx
		rLast := len(roomList) - 1
		if rIdx != rLast {
			moved := roomList[rLast]
			roomList[rIdx] = moved
			moved.reactorRoomIdx = rIdx
		}
		roomList[rLast] = nil
		roomList = roomList[:rLast]
		if len(roomList) == 0 {
			delete(s.rooms, c.RoomID)
			delete(s.roomStreams, c.RoomID)
		} else {
			s.rooms[c.RoomID] = roomList
		}
	}
	c.reactorRoomIdx = -1
}

func (s *shardReactor) handleClose(c *Client, code int, reason string) {
	if c == nil {
		return
	}
	if c.reactorIdx >= 0 && len(c.pendingTail) == 0 && c.conn != nil {
		frame := encodeWSFrame(wsOpcodeClose, websocket.FormatCloseMessage(code, reason))
		_, _, _ = s.writeRawOnce(c, frame)
	}
	s.handleRemove(c)
	c.closeConnection()
	c.signalUnregister()
}

func (s *shardReactor) dropClient(c *Client) {
	s.handleRemove(c)
	c.closeConnection()
	c.signalUnregister()
}

func (s *shardReactor) shutdownAll() {
	for len(s.clients) > 0 {
		s.dropClient(s.clients[len(s.clients)-1])
	}
}

func (s *shardReactor) drainControlAndState() {
	var ctrlClients map[*Client]struct{}
	var stateUpdates map[uint64][]byte

	s.mu.Lock()
	if len(s.ctrlClients) > 0 {
		ctrlClients = s.ctrlClients
		s.ctrlClients = make(map[*Client]struct{}, 64)
	}
	if len(s.stateUpdates) > 0 {
		stateUpdates = s.stateUpdates
		s.stateUpdates = make(map[uint64][]byte, 16)
	}
	s.mu.Unlock()

	for c := range ctrlClients {
		s.flushClientControl(c)
	}
	for roomID, raw := range stateUpdates {
		clients := s.rooms[roomID]
		for i := len(clients) - 1; i >= 0; i-- {
			c := clients[i]
			if c.closing.Load() {
				continue
			}
			c.reactorState = raw
			s.flushClientState(c)
		}
	}
}

func (s *shardReactor) flushRoom(roomID uint64, stream *roomStream) bool {
	if stream == nil || len(s.rooms[roomID]) == 0 {
		return false
	}
	if s.hub.reactor != nil {
		s.hub.reactor.busyShards.Add(1)
		defer s.hub.reactor.busyShards.Add(-1)
	}

	s.drainControlAndState()
	clients := s.rooms[roomID]
	if len(clients) == 0 || s.hub.ctx.Err() != nil {
		return false
	}
	view := stream.view.Load()
	if view == nil {
		return false
	}

	minPos := uint64(0)
	for i := len(clients) - 1; i >= 0; i-- {
		c := clients[i]
		if c.closing.Load() {
			continue
		}
		if c.streamNext < view.firstPos {
			after := max(c.lastWrittenSeq.Load(), c.streamFloorSeq)
			if view.evictedLast > after {
				c.rememberGap(after, view.evictedLast)
			}
			c.streamNext = view.firstPos
			if !s.flushGapIfDue(c) {
				continue
			}
		}
		if len(c.pendingTail) > 0 {
			continue
		}
		if c.streamNext < view.nextPos && (minPos == 0 || c.streamNext < minPos) {
			minPos = c.streamNext
		}
	}
	if minPos == 0 {
		return false
	}

	read := readFromView(view, minPos)
	if read.batch == nil {
		return false
	}
	batch := read.batch
	wait := time.Since(batch.createdAt)
	var v1Frames []wireFrame
	var v1Err error

	for i := len(clients) - 1; i >= 0; i-- {
		c := clients[i]
		if c.closing.Load() || len(c.pendingTail) > 0 || c.streamNext != minPos {
			continue
		}
		if !s.flushGapIfDue(c) || !s.flushClientControl(c) {
			continue
		}
		s.hub.metrics.clientQueueWaitDuration.observe(wait)
		if wait > time.Duration(s.hub.delivery.QueueAgeMS)*time.Millisecond {
			s.hub.metrics.lateMessages.Add(uint64(batch.count))
		}

		frames := []wireFrame{batch.group.frame}
		if !c.batchCapable && batch.group.singles != nil {
			if v1Frames == nil && v1Err == nil {
				v1Frames, v1Err = batch.group.singles()
			}
			if v1Err != nil {
				s.dropClient(c)
				continue
			}
			frames = v1Frames
		}
		if !s.writeWireFrames(c, frames) {
			continue
		}
		c.streamNext = read.next
		if batch.last > 0 {
			c.lastWrittenSeq.Store(batch.last)
		}
		s.hub.metrics.deliveryEnqueuedTotal.Add(uint64(batch.count))
	}
	return read.next < stream.view.Load().nextPos
}

func (s *shardReactor) flushClientStream(c *Client, stream *roomStream, view *streamView) {
	if view == nil || c.closing.Load() {
		return
	}
	if len(c.pendingTail) > 0 {
		if c.streamNext < view.firstPos {
			after := max(c.lastWrittenSeq.Load(), c.streamFloorSeq)
			if view.evictedLast > after {
				c.rememberGap(after, view.evictedLast)
			}
			c.streamNext = view.firstPos
		}
		return
	}
	if !s.flushGapIfDue(c) {
		return
	}
	if !s.flushClientControl(c) {
		return
	}
	for {
		read := readFromView(view, c.streamNext)
		if read.overwritten {
			after := max(c.lastWrittenSeq.Load(), c.streamFloorSeq)
			if read.latestLost > after {
				c.rememberGap(after, read.latestLost)
			}
			c.streamNext = read.next
			if !s.flushGapIfDue(c) {
				return
			}
		}
		if read.batch == nil {
			return
		}
		batch := read.batch
		wait := time.Since(batch.createdAt)
		s.hub.metrics.clientQueueWaitDuration.observe(wait)
		if wait > time.Duration(s.hub.delivery.QueueAgeMS)*time.Millisecond {
			s.hub.metrics.lateMessages.Add(uint64(batch.count))
		}

		frames := []wireFrame{batch.group.frame}
		if !c.batchCapable && batch.group.singles != nil {
			var err error
			frames, err = batch.group.singles()
			if err != nil {
				s.dropClient(c)
				return
			}
		}

		if !s.writeWireFrames(c, frames) {
			return
		}
		c.streamNext = read.next
		if batch.last > 0 {
			c.lastWrittenSeq.Store(batch.last)
		}
		s.hub.metrics.deliveryEnqueuedTotal.Add(uint64(batch.count))
		if len(c.pendingTail) > 0 {
			return
		}
	}
}

func (s *shardReactor) writeWireFrames(c *Client, frames []wireFrame) bool {
	if len(frames) == 1 {
		started := time.Now()
		n, wouldBlock, err := s.writeRawOnce(c, frames[0].raw)
		elapsed := time.Since(started)
		s.hub.metrics.socketWriteDuration.observe(elapsed)
		s.hub.metrics.writeCycleDuration.observe(elapsed)
		if err != nil {
			c.recordWriteErrorFor("data", err)
			s.dropClient(c)
			return false
		}
		if wouldBlock || n < len(frames[0].raw) {
			s.armPartialWrite(c, frames[0].raw[n:], started)
		}
		return true
	}

	for i := range frames {
		started := time.Now()
		n, wouldBlock, err := s.writeRawOnce(c, frames[i].raw)
		elapsed := time.Since(started)
		s.hub.metrics.socketWriteDuration.observe(elapsed)
		s.hub.metrics.writeCycleDuration.observe(elapsed)
		if err != nil {
			c.recordWriteErrorFor("data", err)
			s.dropClient(c)
			return false
		}
		if wouldBlock || n < len(frames[i].raw) {
			rem := len(frames[i].raw) - n
			for j := i + 1; j < len(frames); j++ {
				rem += len(frames[j].raw)
			}
			tail := make([]byte, 0, rem)
			tail = append(tail, frames[i].raw[n:]...)
			for j := i + 1; j < len(frames); j++ {
				tail = append(tail, frames[j].raw...)
			}
			s.armPartialWrite(c, tail, started)
			return true
		}
	}
	return true
}

func (s *shardReactor) armPartialWrite(c *Client, tail []byte, now time.Time) {
	if len(tail) == 0 {
		return
	}
	c.pendingTail = tail
	if c.blockedSince.IsZero() {
		c.blockedSince = now
	}
	s.blocked[c] = struct{}{}
	if c.rawFD >= 0 && !c.reactorArmed.Load() {
		if s.poller.armWrite(c.rawFD) == nil {
			c.reactorArmed.Store(true)
		}
	}
}

func (s *shardReactor) resumeBlockedClient(c *Client) {
	if c == nil || c.closing.Load() {
		return
	}
	if len(c.pendingTail) > 0 {
		started := time.Now()
		n, wouldBlock, err := s.writeRawOnce(c, c.pendingTail)
		elapsed := time.Since(started)
		s.hub.metrics.socketWriteDuration.observe(elapsed)
		s.hub.metrics.writeCycleDuration.observe(elapsed)
		if err != nil {
			c.recordWriteErrorFor("data", err)
			s.dropClient(c)
			return
		}
		if n < len(c.pendingTail) || wouldBlock {
			c.pendingTail = c.pendingTail[n:]
			return
		}
		c.pendingTail = nil
		c.blockedSince = time.Time{}
		delete(s.blocked, c)
		if c.rawFD >= 0 && c.reactorArmed.Swap(false) {
			s.poller.disarm(c.rawFD)
		}
	}
	if stream := s.roomStreams[c.RoomID]; stream != nil {
		s.flushClientStream(c, stream, stream.view.Load())
	} else {
		if !s.flushClientControl(c) {
			return
		}
		s.flushClientState(c)
	}
}

func (s *shardReactor) flushClientControl(c *Client) bool {
	if c == nil || c.closing.Load() || len(c.pendingTail) > 0 {
		return true
	}
	for {
		raw, ok := c.popReactorControl()
		if !ok {
			return true
		}
		n, wouldBlock, err := s.writeRawOnce(c, raw)
		if err != nil {
			c.recordWriteErrorFor("control", err)
			s.dropClient(c)
			return false
		}
		if wouldBlock || n < len(raw) {
			s.armPartialWrite(c, raw[n:], time.Now())
			return true
		}
	}
}

func (s *shardReactor) flushClientState(c *Client) bool {
	if c == nil || c.closing.Load() || len(c.pendingTail) > 0 || len(c.reactorState) == 0 {
		return true
	}
	raw := c.reactorState
	c.reactorState = nil
	n, wouldBlock, err := s.writeRawOnce(c, raw)
	if err != nil {
		c.recordWriteErrorFor("state", err)
		s.dropClient(c)
		return false
	}
	s.hub.metrics.deliveryEnqueuedTotal.Add(1)
	if wouldBlock || n < len(raw) {
		s.armPartialWrite(c, raw[n:], time.Now())
	}
	return true
}

func (s *shardReactor) flushGapIfDue(c *Client) bool {
	if c.pendingGap.Load() == nil || len(c.pendingTail) > 0 {
		return true
	}
	last := c.lastGapNotice.Load()
	now := time.Now().UnixNano()
	if now-last < int64(gapNoticeInterval) || !c.lastGapNotice.CompareAndSwap(last, now) {
		return true
	}
	gap := c.pendingGap.Swap(nil)
	if gap == nil {
		return true
	}
	payload, err := json.Marshal(map[string]any{
		"type":       "resync_required",
		"room_id":    c.RoomID,
		"reason":     "live_queue_gap",
		"after_seq":  gap.after,
		"latest_seq": gap.latest,
		"replay_url": "/api/v1/rooms/" + uintToStr(c.RoomID) + "/messages/replay",
	})
	if err != nil {
		return false
	}
	s.hub.metrics.resyncRequiredTotal.Add(1)
	raw := encodeWSFrame(wsOpcodeText, payload)
	n, wouldBlock, err := s.writeRawOnce(c, raw)
	if err != nil {
		c.recordWriteErrorFor("control", err)
		s.dropClient(c)
		return false
	}
	if wouldBlock || n < len(raw) {
		s.armPartialWrite(c, raw[n:], time.Now())
	}
	return true
}

func (s *shardReactor) sweepClients(now time.Time) {
	timeout := writeWait
	if s.hub.delivery.WriteTimeoutMS > 0 {
		configured := time.Duration(s.hub.delivery.WriteTimeoutMS) * time.Millisecond
		if configured > timeout {
			timeout = configured
		}
	}
	nowUnix := now.UnixNano()
	for i := len(s.clients) - 1; i >= 0; i-- {
		c := s.clients[i]
		if c.closing.Load() {
			s.dropClient(c)
			continue
		}
		if len(c.pendingTail) > 0 {
			if !c.blockedSince.IsZero() && now.Sub(c.blockedSince) > timeout {
				c.recordWriteErrorFor("data", errReactorWriteTimeout)
				s.dropClient(c)
				continue
			}
			s.resumeBlockedClient(c)
			continue
		}
		if next := c.nextPingAt.Load(); next > 0 && nowUnix >= next {
			n, wouldBlock, err := s.writeRawOnce(c, staticPingFrame)
			if err != nil {
				c.recordWriteErrorFor("ping", err)
				s.dropClient(c)
				continue
			}
			if wouldBlock || n < len(staticPingFrame) {
				s.armPartialWrite(c, staticPingFrame[n:], now)
			}
			c.nextPingAt.Store(now.Add(pingPeriod).UnixNano())
		}
	}
}

type reactorTimeoutErr struct{}

func (reactorTimeoutErr) Error() string   { return "reactor write timeout" }
func (reactorTimeoutErr) Timeout() bool   { return true }
func (reactorTimeoutErr) Temporary() bool { return true }

var errReactorWriteTimeout net.Error = reactorTimeoutErr{}

func readFromView(v *streamView, position uint64) streamRead {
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

func extractRawConn(conn *websocket.Conn) (net.Conn, syscall.RawConn, int) {
	if conn == nil {
		return nil, nil, -1
	}
	nc := conn.NetConn()
	if nc == nil {
		return nil, nil, -1
	}
	sc, ok := nc.(syscall.Conn)
	if !ok {
		return nc, nil, -1
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return nc, nil, -1
	}
	fd := -1
	_ = rc.Control(func(rawFD uintptr) {
		fd = int(rawFD)
	})
	return nc, rc, fd
}

func uintToStr(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

func writeRawConnFallback(c *Client, data []byte) (int, bool, error) {
	if c.netConn == nil {
		return len(data), false, nil
	}
	_ = c.netConn.SetWriteDeadline(time.Now().Add(c.writeTimeout()))
	n, err := c.netConn.Write(data)
	if err != nil {
		return n, false, err
	}
	return n, false, nil
}
