package agents

import (
	"context"
	"errors"
	"testing"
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
		for _, lease := range h.leases {
			if !lease.agent.c.mu.TryLock() {
				return false
			}
			lease.agent.c.mu.Unlock()
		}
		if h.journal != nil {
			if !h.journal.mu.TryLock() {
				return false
			}
			h.journal.mu.Unlock()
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

func TestCheckpointCallbackReenter(t *testing.T) {
	f, _ := checkpointTimerFixture(t, true, nil)
	for _, name := range []string{"owner", "controller", "journal", "unlocked"} {
		t.Run(name, func(t *testing.T) {
			switch name {
			case "owner":
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
			case "controller":
				f.agents[0].c.mu.Lock()
				defer f.agents[0].c.mu.Unlock()
			case "journal":
				f.h.journal.mu.Lock()
				defer f.h.journal.mu.Unlock()
			}
			timeout := time.Millisecond
			if name == "unlocked" {
				timeout = time.Second
			}
			err := checkpointCallbackReenter(f.h, timeout)
			if name == "unlocked" {
				journalError(t, err, nil)
			} else if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("held %s: %v", name, err)
			}
		})
	}
}
