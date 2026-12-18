package agents

import (
	"context"
	"sync"
	"time"
)

// checkpointCallbackReenter bounds same-thread retention of the locks reached
// below; it cannot impose a deadline on arbitrary future Snapshot locking.
func checkpointCallbackReenter(h *Collaboration, timeout time.Duration) error {
	probe := func() bool {
		if !h.mu.TryLock() {
			return false
		}
		defer h.mu.Unlock()
		locks := []*sync.Mutex{&h.journal.mu}
		for _, lease := range h.leases {
			locks = append(locks, &lease.agent.c.mu)
		}
		for _, mu := range locks {
			if !mu.TryLock() {
				return false
			}
			mu.Unlock()
		}
		return true
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !probe() {
		select {
		case <-deadline.C:
			return context.DeadlineExceeded
		case <-tick.C:
		}
	}
	_ = h.Snapshot()
	if h.journal != nil {
		_, _, err := h.journal.read()
		return err
	}
	return nil
}
