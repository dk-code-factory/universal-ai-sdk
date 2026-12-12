package agents

import (
	"context"
	"runtime"
)

// collaborationNativeIntent is the shared submission/actual-settlement boundary
// for host work, peer fallback and coordinator repairs. Coordination never
// acquires execution permits here; submitOwned and the controller remain the
// sole owners of provider/global/spending admission and accepted task accounting.
// Configured delivery orders this boundary without adding a second delivery
// claim, accounting owner, or guessed native completion.
type collaborationNativeIntent struct {
	kind        string
	assignment  *assignedAssignment
	lease       *collaborationLease
	correlation Correlation
	prompt      string
	event       func(Event)
}

func (h *Collaboration) runNativeIntent(ctx context.Context, intent collaborationNativeIntent) (Result, error) {
	defer runtime.KeepAlive(intent.lease.agent)
	h.mu.Lock()
	r := h.enqueueNativeIntentLocked(ctx, intent, -1)
	h.mu.Unlock()
	return h.awaitNativeIntent(r)
}

// workSettledLocked includes physical execution/routing/policy settlement.
// Assigned work also requires its committed aggregate status and settlement.
func (h *Collaboration) workSettledLocked(w *collaborationWork) bool {
	if w.assigned != nil {
		return w.assigned.row.Settled
	}
	if w.row.Outcome == nil || w.peerActive != 0 || w.nativeActive != 0 || w.supervisorActive != 0 {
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
