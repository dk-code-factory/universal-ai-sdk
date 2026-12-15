package agents

import (
	"context"
	"errors"
	"runtime"
	"time"
)

// InterruptState describes settlement, independently of host work completion.
type InterruptState string

const (
	InterruptInterrupted InterruptState = "interrupted"
	InterruptCompleted   InterruptState = "completed"
	InterruptQueued      InterruptState = "queued_cancelled"
	InterruptUncertain   InterruptState = "uncertain"
)

// InterruptRequest identifies exactly one SDK turn. Native identifiers stay private.
type InterruptRequest struct{ AgentID, TaskID string }

// InterruptResult is a host-stamped receipt. Reusable is true only after the
// targeted turn has settled and its original Run has returned. It does not
// promise rollback of tool effects or termination of background native children.
// Queued cancellation reports no native-reuse assertion (Reusable remains false).
type InterruptResult struct {
	Correlation
	AgentID  string
	TaskID   string
	State    InterruptState
	Reusable bool
}

// BackendInterrupter is optional; Backend remains unchanged. Implementations
// must honor ctx, target exactly TaskID, and return only after original Run has
// returned. They must also implement BackendCapabilities. A zero receipt with
// unsupported/unavailable means no interruption was attempted. Once delivery is
// uncertain, return InterruptUncertain and permanently reject conversation reuse.
// Never infer settlement from a request acknowledgement or ErrInterrupted alone.
type BackendInterrupter interface {
	Interrupt(context.Context, InterruptRequest) (InterruptResult, error)
}

const interruptTimeout = 5 * time.Second

type interruptAttempt struct{ done chan struct{} }

// Interrupt stops the current message gracefully where reviewed capabilities
// allow it. Work waiting for execution is canceled without invoking a backend.
// Direct control of a collaboration-owned Agent returns ErrAgentLeased. A call
// is bounded by ctx and at most five seconds. Context cancellation, collaboration
// Close and Agent.Close retain their hard cancellation semantics.
func (a *Agent) Interrupt(ctx context.Context) (InterruptResult, error) {
	defer runtime.KeepAlive(a)
	if a == nil || a.c == nil {
		return InterruptResult{}, ErrClosed
	}
	return a.c.interrupt(ctx, nil, nil)
}

// Interrupt gracefully stops exactly the admitted work ID under its lease.
// It never changes another work item or closes a borrowed Agent. Wait for the
// WorkOutcome before detaching; the original execution alone publishes accounting.
func (h *Collaboration) Interrupt(ctx context.Context, workID string) (InterruptResult, error) {
	if ctx == nil {
		return InterruptResult{}, typed(ErrUnavailable, "interruption context is required")
	}
	ctx, cancel := context.WithTimeout(ctx, interruptTimeout)
	defer cancel()
	h.mu.Lock()
	w := h.byID[workID]
	if w == nil {
		h.mu.Unlock()
		return InterruptResult{}, typed(ErrUnavailable, "work is not admitted")
	}
	lease := h.leases[w.row.Participant]
	if h.finished || w.row.Outcome != nil || lease == nil || lease.agent.c.id != w.row.AgentID {
		h.mu.Unlock()
		return InterruptResult{}, typed(ErrUnavailable, "work is no longer active")
	}
	ready := w.ready
	h.mu.Unlock()
	select {
	case <-ready:
	case <-ctx.Done():
		return InterruptResult{}, ctx.Err()
	}
	h.mu.Lock()
	task := w.task
	h.mu.Unlock()
	if task == nil {
		return InterruptResult{}, typed(ErrUnavailable, "work has no accepted message")
	}
	defer runtime.KeepAlive(lease.agent)
	return lease.agent.c.interrupt(ctx, h, task)
}

func interruptCapability(b Backend, id string) error {
	if _, ok := b.(BackendInterrupter); !ok {
		return typed(ErrUnsupportedFeature, "backend has no graceful interruption operation")
	}
	provider, ok := b.(BackendCapabilities)
	if !ok {
		return typed(ErrUnsupportedFeature, "backend has no reviewed interruption capability")
	}
	s, err := provider.Capabilities(id)
	if err != nil {
		return err
	}
	v := s.Lookup(FeatureInterrupt)
	if v.Support == SupportUnsupported {
		return typed(ErrUnsupportedFeature, "graceful interruption is unsupported")
	}
	if v.Support != SupportSupported || v.Availability != AvailabilityAvailable {
		return typed(ErrUnavailable, "graceful interruption availability is not confirmed")
	}
	return nil
}
func uncertainInterrupt(err error) error {
	return errors.Join(typed(ErrConversationLost, "interruption did not confirm a reusable conversation"), err)
}
func (c *controller) interrupt(ctx context.Context, owner *Collaboration, task *TaskHandle) (receipt InterruptResult, err error) {
	if ctx == nil {
		return receipt, typed(ErrUnavailable, "interruption context is required")
	}
	ctx, cancel := context.WithTimeout(ctx, interruptTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return receipt, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return receipt, ErrClosed
	}
	if c.interruptLost {
		c.mu.Unlock()
		return receipt, uncertainInterrupt(nil)
	}
	if c.lease != owner {
		c.mu.Unlock()
		return receipt, ErrAgentLeased
	}
	m := c.running
	if task == nil && m == nil && len(c.queue) > 0 {
		m = c.queue[0]
	}
	if task != nil {
		if m == nil || m.handle != task {
			m = nil
			for _, queued := range c.queue {
				if queued.handle == task {
					m = queued
					break
				}
			}
		}
	}
	if m == nil {
		c.mu.Unlock()
		return receipt, typed(ErrUnavailable, "no current message")
	}
	receipt = InterruptResult{Correlation: m.correlation, AgentID: c.id, TaskID: m.id}
	if m.interrupt != nil {
		c.mu.Unlock()
		return receipt, typed(ErrOwnershipConflict, "interruption already in progress")
	}
	if !m.invoked {
		m.cancel()
		c.mu.Unlock()
		c.cancelQueued(m.handle)
		select {
		case <-m.handle.done:
		case <-ctx.Done():
			return receipt, ctx.Err()
		}
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return receipt, ErrClosed
		}
		receipt.State = InterruptQueued
		return receipt, nil
	}
	if m.returned {
		c.mu.Unlock()
		return receipt, typed(ErrUnavailable, "message already settled")
	}
	attempt := &interruptAttempt{done: make(chan struct{})}
	m.interrupt = attempt
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		if m.interrupt == attempt {
			m.interrupt = nil
		}
		close(attempt.done)
		c.mu.Unlock()
	}()
	if err = interruptCapability(c.team.backend, c.id); err != nil {
		return receipt, err
	}
	// Cancellation/Close can win during the cached capability query.
	if err = ctx.Err(); err != nil {
		return receipt, err
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return receipt, ErrClosed
	}
	native, err := c.team.backend.(BackendInterrupter).Interrupt(ctx, InterruptRequest{AgentID: c.id, TaskID: m.id})
	if err != nil && native.State == "" && (errors.Is(err, ErrUnsupportedFeature) || errors.Is(err, ErrUnavailable)) {
		return receipt, err
	}
	valid := err == nil && native.AgentID == c.id && native.TaskID == m.id && native.Reusable && (native.State == InterruptInterrupted || native.State == InterruptCompleted)
	if valid {
		select {
		case <-m.runDone:
		case <-ctx.Done():
			valid = false
			err = ctx.Err()
		}
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return receipt, ErrClosed
	}
	if valid && ctx.Err() != nil {
		valid = false
		err = ctx.Err()
	}
	if valid && ((native.State == InterruptCompleted && m.runErr != nil) || (native.State == InterruptInterrupted && !errors.Is(m.runErr, ErrInterrupted))) {
		valid = false
		err = typed(ErrProtocolFailure, "interruption disagrees with original execution")
	}
	if !valid {
		c.interruptLost = true
		m.cancel()
		c.mu.Unlock()
		receipt.State = InterruptUncertain
		if err == nil {
			err = typed(ErrProtocolFailure, "invalid interruption receipt")
		}
		return receipt, uncertainInterrupt(err)
	}
	c.mu.Unlock()
	receipt.State, receipt.Reusable = native.State, true
	return receipt, nil
}

// backendReturned publishes original Run completion before control settlement.
// The controller releases execution/spending capacity before waitInterrupt; its
// FIFO successor remains fenced by execute until the control attempt finishes.
func (c *controller) backendReturned(m *message, err error) {
	safe := checkpointClassifyError(err)
	c.mu.Lock()
	update, _ := m.checkpoint.prepare("returned", m.id, true, nil, safe)
	m.returned = true
	m.runErr = err
	close(m.runDone)
	update.commit()
	c.mu.Unlock()
}
func (c *controller) waitInterrupt(m *message) {
	c.mu.Lock()
	a := m.interrupt
	c.mu.Unlock()
	if a != nil {
		<-a.done
	}
}
