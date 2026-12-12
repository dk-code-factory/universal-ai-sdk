package agents

import (
	"context"
	"runtime"
)

// collaborationNativeIntent is the shared submission/actual-settlement boundary
// for host work, peer fallback and coordinator repairs. Coordination never
// acquires execution permits here; submitOwned and the controller remain the
// sole owners of provider/global/spending admission and accepted task accounting.
// Future activation policy can gate this boundary without adding a second
// delivery claim, scheduler, or guessed native completion.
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
	h.nativeActive++
	w := h.byID[intent.correlation.WorkID]
	if w != nil {
		w.nativeActive++
	}
	// Bind reports to the exact SDK assignment in each actual Run context,
	// including same-assignee peer/repair turns, never a model-provided label.
	assignment := intent.assignment
	if assignment == nil && w != nil && w.assigned != nil {
		for _, a := range w.assigned.assignments {
			if a.lease == intent.lease {
				assignment = a
				break
			}
		}
	}
	if assignment != nil {
		ctx = context.WithValue(ctx, assignmentContextKey{}, assignment)
	}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.nativeActive--
		if w != nil {
			w.nativeActive--
		}
		h.signal()
		h.mu.Unlock()
	}()
	c := intent.lease.agent.c
	task, err := c.submitOwned(ctx, intent.prompt, nil, MessageOptions{Correlation: intent.correlation}, h, intent.event)
	if intent.kind == "work" && w != nil {
		// Controls target only the original submission, including a failed
		// admission. Peer and repair turns share WorkID, never this handle.
		h.mu.Lock()
		w.task = task
		close(w.ready)
		h.mu.Unlock()
	}
	if intent.kind == "assignment" && assignment != nil {
		h.mu.Lock()
		assignment.task = task
		close(assignment.ready)
		h.mu.Unlock()
	}
	if err != nil {
		return Result{}, err
	}
	select {
	case <-task.done:
	case <-ctx.Done():
		c.cancelQueued(task)
	case <-intent.lease.context.Done():
		c.cancelQueued(task)
	}
	// Dequeued work preserves actual backend partial results and final accounting.
	return task.Wait(context.Background())
}

// workSettledLocked includes physical execution/routing/policy settlement.
// Assigned work also requires its committed aggregate status and settlement.
func (h *Collaboration) workSettledLocked(w *collaborationWork) bool {
	if w.assigned != nil {
		return w.assigned.row.Settled
	}
	if w.row.Outcome == nil || w.peerActive != 0 || w.nativeActive != 0 {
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
