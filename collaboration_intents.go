package agents

import (
	"context"
	"runtime"
	"sync/atomic"
	"time"
)

// collaborationNativeIntent is the shared submission/actual-settlement boundary
// for host work, peer fallback and coordinator repairs. Coordination never
// acquires execution permits here; submitOwned and the controller remain the
// sole owners of provider/global/spending admission and accepted task accounting.
// Configured delivery orders this boundary without adding a second delivery
// claim, accounting owner, or guessed native completion.
type collaborationNativeIntent struct {
	supervisor         *supervisorRequest
	rootID, proposalID string
	deliveryID         string
	deadline           time.Time

	ping        *workLivenessPing
	kind        string
	assignment  *assignedAssignment
	lease       *collaborationLease
	correlation Correlation
	prompt      string
	event       func(Event)
}

// nativeIntentGuard is a concrete SDK authorization claim, not a host callback.
// The controller consumes it under c.mu immediately before workload acceptance.
// Future internal predicates compose here, using the same key and submit path.
type nativeIntentGuardKey struct{}
type nativeIntentGuard struct {
	pipelineDone    []<-chan struct{} // Frozen graph source/target authority, sampled at the same final claim.
	liveness        *workLivenessPing
	state           atomic.Uint32
	manual          *manualCollaborationClockState
	deadline        time.Time
	expired         error // SDK-owned immutable cause; never a host error callback
	done, leaseDone <-chan struct{}
}

func (g *nativeIntentGuard) authorization() *atomic.Uint32 {
	if g.liveness != nil {
		return &g.liveness.acceptance
	}
	return &g.state
}
func (g *nativeIntentGuard) invalidate() { g.authorization().CompareAndSwap(0, 2) }
func (g *nativeIntentGuard) claim() error {
	if g == nil {
		return nil
	}
	if g.manual != nil {
		g.manual.mu.Lock()
		defer g.manual.mu.Unlock()
	}
	if !g.deadline.IsZero() {
		now := time.Now()
		if g.manual != nil {
			now = g.manual.now
		}
		if !now.Before(g.deadline) {
			g.invalidate()
			return g.expired
		}
	}
	select {
	case <-g.done:
		g.invalidate()
		return context.Canceled
	default:
	}
	select {
	case <-g.leaseDone:
		g.invalidate()
		return ErrClosed
	default:
	}
	for _, done := range g.pipelineDone {
		select {
		case <-done:
			g.invalidate()
			return ErrPipeline
		default:
		}
	}
	if !g.authorization().CompareAndSwap(0, 1) {
		return ErrWorkStatusStale
	}
	return nil
}

func (h *Collaboration) runNativeIntent(ctx context.Context, intent collaborationNativeIntent) (Result, error) {
	defer runtime.KeepAlive(intent.lease.agent)
	h.mu.Lock()
	r := h.enqueueNativeIntentLocked(ctx, intent, -1)
	if turn, ok := ctx.Value(supervisorExecutionKey{}).(*supervisorExecutionView); ok {
		turn.native = r
	}
	h.mu.Unlock()
	return h.awaitNativeIntent(r)
}

// workSettledLocked includes physical execution/routing/policy settlement.
// Assigned work also requires its committed aggregate status and settlement.
func (h *Collaboration) workSettledLocked(w *collaborationWork) bool {
	if w.assigned != nil {
		return w.assigned.row.Settled
	}
	if w.row.Outcome == nil || w.callbacks != 0 || w.peerActive != 0 || w.nativeActive != 0 || w.supervisorActive != 0 || h.liveness.workWorkersLocked(w) != 0 {
		return false
	}
	if h.coordinator != nil {
		for _, r := range h.coordinator.records {
			if r.route.work == w && r.validating {
				return false
			}
		}
	}
	return true
}
