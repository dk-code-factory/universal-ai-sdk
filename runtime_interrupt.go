package agents

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
)

type nativeInterrupt struct {
	acknowledged chan struct{}
	err          error // Protected by nativeRouter.mu.
}

var errSettledInterrupt = typed(ErrInterrupted, "native turn interrupted")

// Interrupt uses the same native instance and the router's single notification
// reader. RPC acknowledgement alone is never a reusable-settlement receipt.
func (r *SDKRuntime) Interrupt(ctx context.Context, request InterruptRequest) (InterruptResult, error) {
	receipt := InterruptResult{AgentID: request.AgentID, TaskID: request.TaskID}
	if request.AgentID == "" || request.TaskID == "" {
		return receipt, typed(ErrUnavailable, "exact SDK agent and task identity are required")
	}
	if ctx == nil {
		return receipt, typed(ErrUnavailable, "interruption context is required")
	}
	ctx, cancel := context.WithTimeout(ctx, interruptTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return receipt, err
	}
	r.mu.Lock()
	n := r.agents[request.AgentID]
	r.mu.Unlock()
	if n == nil {
		return InterruptResult{}, typed(ErrUnavailable, "agent is not initialized")
	}
	if n.config.Provider != Codex && n.config.Provider != OpenCode {
		return InterruptResult{}, typed(ErrUnsupportedFeature, "reviewed reusable interruption is unsupported")
	}
	router := n.router
	router.mu.Lock()
	s := router.active
	if router.err != nil {
		router.mu.Unlock()
		receipt.State = InterruptUncertain
		return receipt, uncertainInterrupt(nil)
	}
	if s == nil || s.request.TaskID != request.TaskID || s.turn == "" || s.finishing {
		router.mu.Unlock()
		return InterruptResult{}, typed(ErrUnavailable, "target native turn is not active")
	}
	if s.interrupt != nil {
		router.mu.Unlock()
		return InterruptResult{}, typed(ErrOwnershipConflict, "native interruption already in progress")
	}
	a := &nativeInterrupt{acknowledged: make(chan struct{})}
	s.interrupt = a
	thread, turn := router.root, s.turn
	router.mu.Unlock()
	fail := func(err error) { s.cancel(); n.conn.fail(uncertainInterrupt(err)) }
	stop := context.AfterFunc(ctx, func() { fail(ctx.Err()) })
	defer stop()
	var err error
	if n.config.Provider == OpenCode {
		// Acknowledgement alone is insufficient: Run must observe the original
		// execution terminal and wait for native settlement before reuse.
		var acknowledgement struct {
			Interrupted *bool `json:"interrupted"`
		}
		err = n.openCode.request(ctx, "POST", "/api/session/"+url.PathEscape(thread)+"/interrupt", nil, &acknowledgement)
		if err == nil && acknowledgement.Interrupted == nil {
			err = typed(ErrProtocolFailure, "invalid OpenCode interruption acknowledgement")
		}
	} else {
		var acknowledgement map[string]json.RawMessage
		err = n.conn.call(ctx, "turn/interrupt", map[string]any{"threadId": thread, "turnId": turn}, &acknowledgement)
		if err == nil && acknowledgement == nil {
			err = typed(ErrProtocolFailure, "invalid native interruption acknowledgement")
		}
	}
	router.mu.Lock()
	a.err = err
	close(a.acknowledged)
	router.mu.Unlock()
	if err != nil {
		fail(err)
	}
	select {
	case <-s.runDone:
	case <-ctx.Done():
		fail(ctx.Err())
		receipt.State = InterruptUncertain
		return receipt, uncertainInterrupt(ctx.Err())
	}
	router.mu.Lock()
	state, reusable := s.interruptState, s.reusable
	router.mu.Unlock()
	if ctx.Err() != nil {
		err = errors.Join(err, ctx.Err())
	}
	if err != nil || !reusable {
		receipt.State = InterruptUncertain
		return receipt, uncertainInterrupt(err)
	}
	receipt.State, receipt.Reusable = state, true
	return receipt, nil
}

// interruptSettlement atomically prevents a new control reservation at the end
// of Run, then joins any request already in flight before deciding reuse.
func (n *nativeAgent) interruptSettlement(ctx context.Context, s *nativeTurnScope, err error) (error, bool) {
	n.router.mu.Lock()
	s.finishing = true
	a := s.interrupt
	state := s.interruptState
	n.router.mu.Unlock()
	if a == nil {
		return err, false
	}
	select {
	case <-a.acknowledged:
	case <-ctx.Done():
		return errors.Join(err, ctx.Err()), false
	case <-n.conn.done:
		return errors.Join(err, n.conn.failure()), false
	}
	n.router.mu.Lock()
	ackErr := a.err
	n.router.mu.Unlock()
	if ackErr != nil {
		return errors.Join(err, uncertainInterrupt(ackErr)), false
	}
	// Equality deliberately excludes unrelated errors joined to ErrInterrupted,
	// such as stream backpressure, process loss and cancellation.
	confirmed := (state == InterruptInterrupted && err == errSettledInterrupt) || (state == InterruptCompleted && err == nil)
	return err, confirmed
}
func (n *nativeAgent) terminalInterrupt(s *nativeTurnScope, state InterruptState) {
	n.router.mu.Lock()
	s.interruptState = state
	n.router.mu.Unlock()
}
