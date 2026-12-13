package agents

import "context"

// PipelineWorkReport adds exact stage evidence to the unchanged W1 report.
// Stage is nil for aggregate host/model status proposals. Native recovery
// history is privileged and may include payloads rejected by graph validation.
type PipelineWorkReport struct {
	WorkReport
	Stage *PipelineStageReport
}

// PipelineStatusDecision is the pipeline policy's mutually exclusive aggregate
// or scoped stage decision. It is evaluated by the existing bounded W1 worker.
type PipelineStatusDecision struct {
	Revision uint64
	Status   WorkStatus
	Reason   string
	Stage    *PipelineStageDecision
}

// PipelineRouteTarget projects the exact graph slot named by a peer proposal.
// Empty StageID preserves ordinary unambiguous routing; it never selects the
// first of several stages sharing an alias.
type PipelineRouteTarget struct{ ProposalID, StageID string }

// PipelineWorkSnapshot is a copied host projection of existing W1/C3 evidence.
// It adds no runtime state owner. Reports preserve stage policy attribution;
// native raw recovery outcomes remain in AssignedWorkSnapshot.Assignments.
type PipelineWorkSnapshot struct {
	AssignedWorkSnapshot
	Pipeline     []PipelineRecord
	StageReports []PipelineWorkReport
	RouteTargets []PipelineRouteTarget
}

// NewPipelineCollaboration installs a graph on the common collaboration engine
// without changing the legacy CollaborationOptions layout. StatusPolicy is
// mandatory and governs both scoped stage acceptance and aggregate completion.
func NewPipelineCollaboration(ctx context.Context, options CollaborationOptions, pipeline CollaborationPipelineOptions) (*Collaboration, error) {
	return newCollaboration(ctx, collaborationOptions{CollaborationOptions: options, Pipeline: &pipeline})
}

func (h *Collaboration) hasAssignedStatusPolicy() bool {
	if h.assigned == nil {
		return false
	}
	if h.pipeline != nil {
		return h.pipeline.StatusPolicy != nil
	}
	return h.assigned.options.StatusPolicy != nil
}
func copyPipelineStageReport(in *PipelineStageReport) *PipelineStageReport {
	if in == nil {
		return nil
	}
	out := *in
	out.Value = copyPipelineValue(out.Value)
	out.Outcome.Result = copyResult(out.Outcome.Result)
	return &out
}
func copyPipelineStageDecision(in *PipelineStageDecision) *PipelineStageDecision {
	if in == nil {
		return nil
	}
	out := *in
	return &out
}
func copyPipelineWorkSnapshot(s PipelineWorkSnapshot) PipelineWorkSnapshot {
	s.AssignedWorkSnapshot = copyAssignedWork(s.AssignedWorkSnapshot)
	s.Pipeline = append([]PipelineRecord(nil), s.Pipeline...)
	for i := range s.Pipeline {
		s.Pipeline[i] = copyPipelineRecord(s.Pipeline[i])
	}
	s.StageReports = append([]PipelineWorkReport(nil), s.StageReports...)
	for i := range s.StageReports {
		s.StageReports[i].Stage = copyPipelineStageReport(s.StageReports[i].Stage)
	}
	s.RouteTargets = append([]PipelineRouteTarget(nil), s.RouteTargets...)
	return s
}
func (h *Collaboration) pipelineWorkSnapshotLocked(w *collaborationWork, base AssignedWorkSnapshot) PipelineWorkSnapshot {
	s := PipelineWorkSnapshot{AssignedWorkSnapshot: base}
	if w.pipeline == nil {
		return s
	}
	s.Pipeline = h.pipelineSnapshotLocked(w)
	for _, report := range base.Reports {
		for _, rec := range w.assigned.reports {
			if rec.report.ID == report.ID && rec.stage != nil {
				s.StageReports = append(s.StageReports, PipelineWorkReport{WorkReport: report, Stage: copyPipelineStageReport(rec.stage)})
				break
			}
		}
	}
	if h.peers != nil {
		for _, route := range h.peers.routes {
			if route.work == w {
				s.RouteTargets = append(s.RouteTargets, PipelineRouteTarget{ProposalID: route.row.Proposal.ProposalID, StageID: route.pipelineTarget})
			}
		}
	}
	return s
}

// PipelineSnapshot returns admission-ordered pipeline work with independently
// copied causal history, stage reports and exact peer target projections.
func (h *Collaboration) PipelineSnapshot() []PipelineWorkSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	var rows []PipelineWorkSnapshot
	for _, w := range h.work {
		if w.pipeline != nil {
			rows = append(rows, h.pipelineWorkSnapshotLocked(w, h.assignedSnapshotLocked(w)))
		}
	}
	return rows
}
