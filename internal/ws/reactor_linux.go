//go:build linux

package ws

import (
	"time"

	"golang.org/x/sys/unix"
)

type reactorPoller struct {
	epfd       int
	evfd       int
	events     []unix.EpollEvent
	fallbackCh chan struct{}
}

func newReactorPoller() (*reactorPoller, error) {
	epfd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}
	evfd, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		_ = unix.Close(epfd)
		return nil, err
	}
	ev := &unix.EpollEvent{
		Events: unix.EPOLLIN,
		Fd:     int32(evfd),
	}
	if err := unix.EpollCtl(epfd, unix.EPOLL_CTL_ADD, evfd, ev); err != nil {
		_ = unix.Close(evfd)
		_ = unix.Close(epfd)
		return nil, err
	}
	return &reactorPoller{
		epfd:   epfd,
		evfd:   evfd,
		events: make([]unix.EpollEvent, 256),
	}, nil
}

func newFallbackReactorPoller() *reactorPoller {
	return &reactorPoller{
		epfd:       -1,
		evfd:       -1,
		fallbackCh: make(chan struct{}, 1),
	}
}

func (p *reactorPoller) wake() {
	if p.fallbackCh != nil {
		select {
		case p.fallbackCh <- struct{}{}:
		default:
		}
		return
	}
	var buf [8]byte
	buf[0] = 1
	_, _ = unix.Write(p.evfd, buf[:])
}

func (p *reactorPoller) armWrite(fd int) error {
	if p.epfd < 0 || fd < 0 {
		return nil
	}
	ev := &unix.EpollEvent{
		Events: unix.EPOLLOUT | unix.EPOLLET | unix.EPOLLRDHUP | unix.EPOLLHUP | unix.EPOLLERR,
		Fd:     int32(fd),
	}
	err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, fd, ev)
	if err == unix.EEXIST {
		err = unix.EpollCtl(p.epfd, unix.EPOLL_CTL_MOD, fd, ev)
	}
	return err
}

func (p *reactorPoller) disarm(fd int) {
	if p.epfd < 0 || fd < 0 {
		return
	}
	_ = unix.EpollCtl(p.epfd, unix.EPOLL_CTL_DEL, fd, nil)
}

func (p *reactorPoller) wait(timeout time.Duration, writableFDs *[]int, closedFDs *[]int) {
	if p.fallbackCh != nil {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-p.fallbackCh:
		case <-timer.C:
		}
		return
	}
	ms := int(timeout.Milliseconds())
	if ms < 1 {
		ms = 1
	}
	n, err := unix.EpollWait(p.epfd, p.events, ms)
	if err != nil {
		if err == unix.EINTR {
			return
		}
		time.Sleep(time.Millisecond)
		return
	}
	for i := 0; i < n; i++ {
		ev := p.events[i]
		fd := int(ev.Fd)
		if fd == p.evfd {
			var buf [64]byte
			for {
				_, readErr := unix.Read(p.evfd, buf[:])
				if readErr != nil {
					break
				}
			}
			continue
		}
		if ev.Events&(unix.EPOLLERR|unix.EPOLLHUP|unix.EPOLLRDHUP) != 0 {
			*closedFDs = append(*closedFDs, fd)
			continue
		}
		if ev.Events&unix.EPOLLOUT != 0 {
			*writableFDs = append(*writableFDs, fd)
		}
	}
}

func (p *reactorPoller) close() {
	if p.evfd >= 0 {
		_ = unix.Close(p.evfd)
		p.evfd = -1
	}
	if p.epfd >= 0 {
		_ = unix.Close(p.epfd)
		p.epfd = -1
	}
}

func (s *shardReactor) initWriteFn() {
	s.writeFn = func(fd uintptr) bool {
		n, err := unix.Write(int(fd), s.writeData)
		if n > 0 {
			s.writeN = n
		} else {
			s.writeN = 0
		}
		if err == unix.EAGAIN || err == unix.EWOULDBLOCK {
			s.writeBlock = true
			s.writeErr = nil
			return true
		}
		s.writeBlock = false
		s.writeErr = err
		return true
	}
}

func (s *shardReactor) writeRawOnce(c *Client, data []byte) (int, bool, error) {
	if len(data) == 0 {
		return 0, false, nil
	}
	if c.rawConn == nil {
		return writeRawConnFallback(c, data)
	}
	s.writeData = data
	s.writeN = 0
	s.writeErr = nil
	s.writeBlock = false
	ctrlErr := c.rawConn.Write(s.writeFn)
	s.writeData = nil
	if ctrlErr != nil {
		return s.writeN, false, ctrlErr
	}
	if s.writeErr != nil {
		return s.writeN, false, s.writeErr
	}
	if s.writeN < len(data) {
		s.writeBlock = true
	}
	return s.writeN, s.writeBlock, nil
}
