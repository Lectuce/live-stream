package ws

import (
	"time"

	"github.com/gorilla/websocket"
)

// scheduleWrite gives a connection at most one position in the ready queue.
// The queue holds connection pointers while a bounded set of workers performs
// socket writes, so one room broadcast does not wake every connection goroutine.
func (h *Hub) scheduleWrite(client *Client) {
	if !h.sharedWriters || client == nil || client.isClosing() {
		return
	}
	if !client.writerScheduled.CompareAndSwap(false, true) {
		return
	}
	client.writerReadyAt = time.Now()
	select {
	case h.writerReady <- client:
	case <-h.ctx.Done():
		client.writerScheduled.Store(false)
	default:
		client.writerScheduled.Store(false)
		h.metrics.writerReadyOverflow.Add(1)
		h.requestClientClose(client, 4001, "writer_queue_full")
	}
}

func (h *Hub) writerWorker() {
	for {
		select {
		case <-h.ctx.Done():
			return
		case client := <-h.writerReady:
			h.metrics.writerReadyWait.observe(time.Since(client.writerReadyAt))
			h.metrics.writerActive.Add(1)
			alive := client.writeQuantum(h.writerQuantum)
			h.metrics.writerActive.Add(-1)
			if !alive {
				client.closeConnection()
				client.writerScheduled.Store(false)
				client.signalUnregister()
				continue
			}
			client.writerScheduled.Store(false)
			if client.hasWriteWork(time.Now()) {
				h.scheduleWrite(client)
			}
		}
	}
}

func (h *Hub) writerHeartbeatWorker() {
	// One scan per second is sufficient for a 20 second heartbeat and avoids
	// maintaining one runtime timer per connection.
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case now := <-ticker.C:
			h.scheduleDueWriters(now)
		}
	}
}

func (h *Hub) scheduleDueWriters(now time.Time) {
	h.mu.Lock()
	rooms := make([]*Room, 0, len(h.rooms))
	for _, room := range h.rooms {
		rooms = append(rooms, room)
	}
	h.mu.Unlock()
	for _, room := range rooms {
		room.mu.RLock()
		for client := range room.clients {
			if client.hasTimedWrite(now) {
				h.scheduleWrite(client)
			}
		}
		room.mu.RUnlock()
	}
}

func (c *Client) hasTimedWrite(now time.Time) bool {
	if c.isClosing() {
		return false
	}
	if now.UnixNano() >= c.nextPingAt.Load() {
		return true
	}
	if c.pendingGap.Load() != nil {
		last := c.lastGapNotice.Load()
		return last == 0 || now.UnixNano()-last >= int64(gapNoticeInterval)
	}
	return false
}

func (c *Client) hasWriteWork(now time.Time) bool {
	return !c.isClosing() && (len(c.control) > 0 || len(c.send) > 0 || len(c.state) > 0 || c.hasTimedWrite(now))
}

func (c *Client) writePing(now time.Time) bool {
	if !c.recordWriteErrorFor("ping", c.conn.WriteControl(websocket.PingMessage, nil, now.Add(time.Second))) {
		return false
	}
	c.nextPingAt.Store(now.Add(pingPeriod).UnixNano())
	return true
}

// writeQuantum writes a small amount for one connection and then yields it to
// the back of the ready queue. A connection is owned by only one worker at a
// time because writerScheduled stays true for this whole call.
func (c *Client) writeQuantum(limit int) bool {
	if limit < 1 {
		limit = 1
	}
	for written := 0; written < limit; written++ {
		if c.isClosing() {
			return false
		}
		now := time.Now()
		if now.UnixNano() >= c.nextPingAt.Load() {
			if !c.writePing(now) {
				return false
			}
			continue
		}
		if !c.sendDeferredGap() {
			return false
		}
		select {
		case message, ok := <-c.control:
			if !ok {
				return false
			}
			if !c.writePrepared(message, false) {
				return false
			}
			continue
		default:
		}
		if c.writerDataBurst >= 8 {
			select {
			case message, ok := <-c.state:
				if !ok {
					return false
				}
				if !c.writePrepared(message, false) {
					return false
				}
				c.writerDataBurst = 0
				continue
			default:
			}
		}
		select {
		case frame, ok := <-c.send:
			if !ok {
				return false
			}
			if !c.writeData(frame) {
				return false
			}
			c.writerDataBurst++
			continue
		default:
		}
		select {
		case message, ok := <-c.state:
			if !ok {
				return false
			}
			if !c.writePrepared(message, false) {
				return false
			}
			c.writerDataBurst = 0
		default:
			return true
		}
	}
	return true
}
