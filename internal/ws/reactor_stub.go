//go:build !linux

package ws

import "time"

type reactorPoller struct {
	wakeCh chan struct{}
}

func newReactorPoller() (*reactorPoller, error) {
	return &reactorPoller{wakeCh: make(chan struct{}, 1)}, nil
}

func newFallbackReactorPoller() *reactorPoller {
	return &reactorPoller{wakeCh: make(chan struct{}, 1)}
}

func (p *reactorPoller) wake() {
	select {
	case p.wakeCh <- struct{}{}:
	default:
	}
}

func (p *reactorPoller) armWrite(int) error {
	return nil
}

func (p *reactorPoller) disarm(int) {}

func (p *reactorPoller) wait(timeout time.Duration, _ *[]int, _ *[]int) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-p.wakeCh:
	case <-timer.C:
	}
}

func (p *reactorPoller) close() {}

func (s *shardReactor) initWriteFn() {}

func (s *shardReactor) writeRawOnce(c *Client, data []byte) (int, bool, error) {
	if len(data) == 0 {
		return 0, false, nil
	}
	return writeRawConnFallback(c, data)
}
