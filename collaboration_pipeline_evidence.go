package agents

import (
	"context"
	"time"
)

// pipelineEvidence lives in C3. A claim is reserved once, then its result is
// frozen. Eligibility and projections are derived by scanning these records;
// there is no independent writable pipeline status table.
type pipelineCapacity struct {
	work      *collaborationWork
	remaining int
	terminal  []bool
}

type pipelineEvidence struct {
	historical      bool
	work            *collaborationWork
	assignment      *assignedAssignment
	row             PipelineRecord
	pending         bool
	stamp           string
	cancel          context.CancelCauseFunc
	deadlineContext context.Context
	deadline        time.Time
	scope           pipelineClaimScope
	checkpointDone  bool
	checkpoint      *checkpointStateOwner
	dependencies    []PipelineDependencyInput
}

func (h *Collaboration) pipelineRecordLocked(w *collaborationWork, a *assignedAssignment, kind string) *pipelineEvidence {
	if h.coordinator == nil {
		return nil
	}
	for i := len(h.coordinator.pipeline) - 1; i >= 0; i-- {
		r := h.coordinator.pipeline[i]
		if r.work == w && r.assignment == a && r.row.Epoch == a.row.Epoch && r.row.Kind == kind {
			return r
		}
	}
	return nil
}
func (h *Collaboration) pipelineAppendCapacityLocked(w *collaborationWork, a *assignedAssignment, kind string) (*pipelineCapacity, bool) {
	if w.historical {
		return nil, false
	}
	var capacity *pipelineCapacity
	for _, r := range h.coordinator.pipelineCapacity {
		if r.work == w {
			capacity = r
			break
		}
	}
	if capacity == nil {
		h.stopLocked(ErrWorkLimit)
		return nil, false
	}
	reserved := 0
	for _, used := range capacity.terminal {
		if !used {
			reserved++
		}
	}
	terminal := (kind == "seal" || (kind == "skipped" && a.initial == nil && h.pipelineSourceSettledLocked(w, a)) || kind == "terminal") && !capacity.terminal[a.pipelineStage]
	if capacity.remaining == 0 || (!terminal && capacity.remaining <= reserved) || w.recipeRevision == ^uint64(0) {
		h.stopLocked(ErrWorkLimit)
		return nil, false
	}
	return capacity, terminal
}
func (h *Collaboration) pipelineAppendLocked(w *collaborationWork, a *assignedAssignment, kind, state string) *pipelineEvidence {
	capacity, terminal := h.pipelineAppendCapacityLocked(w, a, kind)
	if capacity == nil {
		return nil
	}
	capacity.remaining--
	if terminal {
		capacity.terminal[a.pipelineStage] = true
	}
	w.recipeRevision++
	r := &pipelineEvidence{work: w, assignment: a, row: PipelineRecord{ID: newID(), WorkID: w.row.WorkID, StageID: h.pipeline.Graph.graph.Stages[a.pipelineStage].ID, AssignmentID: a.row.AssignmentID, Epoch: a.row.Epoch, Revision: w.recipeRevision, Kind: kind, State: state}}
	h.coordinator.pipeline = append(h.coordinator.pipeline, r)
	return r
}
func (h *Collaboration) pipelineClaimLocked(w *collaborationWork, a *assignedAssignment, kind string, dependencies ...PipelineDependencyInput) *pipelineEvidence {
	if h.pipelineRecordLocked(w, a, kind) != nil {
		return nil
	}
	if h.callbackRevision == ^uint64(0) {
		h.assignedCancelLocked(w, ErrWorkLimit)
		return nil
	}
	if h.callbackActive >= h.pipeline.Graph.graph.Limits.MaxWorkers {
		return nil
	}
	r := h.pipelineAppendLocked(w, a, kind, "claimed")
	if r == nil {
		return nil
	}
	// Occupancy precedes the readset stamp, and remains through actual return.
	h.callbackActive++
	h.callbackRevision++
	w.callbacks++
	r.pending = true
	r.deadlineContext, r.cancel = context.WithCancelCause(w.context)
	r.deadline = h.policyNow().Add(h.pipeline.Graph.graph.Limits.CallbackTimeout)
	if w.limitDeadline.Before(r.deadline) {
		r.deadline = w.limitDeadline
	}
	if err := h.pipelineCaptureScopeLocked(r, dependencies); err != nil {
		r.cancel(err)
		r.pending = false
		r.row.State = "rejected"
		r.row.Err = err
		h.callbackActive--
		w.callbacks--
		s := h.pipeline.Graph.graph.Stages[a.pipelineStage]
		policy := PipelineCancelWork
		if kind == "branch" {
			policy = s.Branch.OnError
		} else if s.Join != nil {
			policy = s.Join.Unsatisfied
		}
		h.pipelineUnsatisfiedLocked(w, a, policy, err)
		h.signal()
		return nil
	}
	return r
}
func (h *Collaboration) pipelineClaimResultLocked(r *pipelineEvidence, err error) (func(), error) {
	unlock, authorityErr := h.pipelineScopeAuthorityLocked(r)
	if err == nil {
		err = context.Cause(r.deadlineContext)
		if err == nil && !h.policyNow().Before(r.deadline) {
			err = context.DeadlineExceeded
		}
	}
	if err == nil {
		err = authorityErr
	}
	if err == nil && (r.work.context.Err() != nil || r.work.assigned.row.Status.terminal() || r.assignment.retired || r.assignment.blocked || r.assignment.row.Epoch != r.row.Epoch || r.stamp != h.pipelineScopeFingerprintLocked(r)) {
		err = ErrPipeline
	}
	r.cancel(context.Canceled)
	// The caller commits its immutable payload under this same lock immediately
	// after this exact check. No callback or other writer intervenes.
	r.pending = false
	r.row.State = "committed"
	if err != nil {
		r.row.State = "rejected"
	}
	r.row.Err = err
	h.callbackActive--
	r.work.callbacks--
	h.signal()
	return unlock, err
}

func (h *Collaboration) pipelineSourceSettledLocked(w *collaborationWork, a *assignedAssignment) bool {
	for _, claim := range h.coordinator.pipeline {
		if claim.assignment == a && claim.pending {
			return false
		}
	}
	if a.callbacks != 0 {
		return false
	}
	for _, intent := range a.intents {
		if !intent.finished {
			return false
		}
	}
	if a.initial != nil && a.row.Outcome == nil {
		return false
	}
	if h.ownership != nil {
		for _, e := range h.ownership.effects {
			if e.assignment == a && !e.row.Settled {
				return false
			}
		}
	}
	if h.liveness.assignmentOutstandingLocked(w, a) {
		return false
	}
	for _, report := range w.assigned.reports {
		if report.report.AssignmentID == a.row.AssignmentID && report.report.Epoch == a.row.Epoch && report.result.State == "pending" {
			return false
		}
	}
	for _, r := range h.coordinator.records {
		if r.route != nil && r.route.assignment == a && r.validating {
			return false
		}
	}
	if h.peers != nil {
		for _, route := range h.peers.routes {
			source := route.assignment == a
			if source && !route.terminal {
				return false
			}
			for _, d := range route.deliveries {
				if (source || d.assignment == a) && !d.terminal {
					return false
				}
			}
		}
	}
	if h.supervisor != nil {
		for _, r := range h.supervisor.records {
			if r.source != nil && r.source.route != nil && r.source.route.assignment == a && (!r.finished || r.statusPending || r.workActive) {
				return false
			}
		}
	}
	return true
}

func (h *Collaboration) pipelineOutputLocked(w *collaborationWork, a *assignedAssignment) *pipelineEvidence {
	if old := h.pipelineRecordLocked(w, a, "output"); old != nil {
		return old
	}
	if a.row.Outcome == nil {
		return nil
	}
	r := h.pipelineAppendLocked(w, a, "output", "captured")
	if r == nil {
		return nil
	}
	g := h.pipeline.Graph
	s := g.graph.Stages[a.pipelineStage]
	value := PipelineValue{Kind: s.Output.Kind}
	if value.Kind == PipelineText {
		value.Text = a.row.Outcome.Result.Text
	} else {
		value.Structured = a.row.Outcome.Result.Structured
	}
	r.row.Value, r.row.Err = pipelineValidatedValue(s.Output, g.outputs[a.pipelineStage], value)
	return r
}

func copyPipelineReports(in []WorkReport) []WorkReport { return append([]WorkReport(nil), in...) }
func copyPipelineStatusResults(in []WorkStatusResult) []WorkStatusResult {
	out := append([]WorkStatusResult(nil), in...)
	for i := range out {
		out[i].Stage = copyPipelineStageDecision(out[i].Stage)
	}
	return out
}
