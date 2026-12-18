package agents

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"time"
)

// ErrPipeline identifies invalid or stale runtime pipeline evidence.
var ErrPipeline = errors.New("invalid or stale pipeline evidence")

// PipelineWork supplies one typed root value. Input and Context remain caller
// owned. WorkID shares the common assigned-work namespace.
type PipelineWork struct {
	ID, Goal string
	Input    PipelineValue
	Context  context.Context
	Limits   WorkLimits
}

// CollaborationPipelineOptions installs a fixed compiled graph on the common
// room engine. Work is consumed directly by its intake loop. Run bounds are
// paired; zero selects persistent operation with finite retained history.
type CollaborationPipelineOptions struct {
	Graph           *CompiledPipelineGraph
	Work            <-chan PipelineWork
	MaxAdmittedWork int
	MaxElapsed      time.Duration
	StatusPolicy    func(context.Context, PipelineWorkReport, PipelineWorkSnapshot) (PipelineStatusDecision, error)
}

// PipelineStageReport is a W1 policy request about one exact native output.
// Its identifiers select immutable SDK evidence; they confer no model authority.
type PipelineStageReport struct {
	StageID, AssignmentID, OutputID string
	Epoch                           uint64
	Value                           PipelineValue
	Outcome                         Outcome
}

// PipelineStageDecision is mutually exclusive with WorkStatusDecision.Status.
// Acceptance is explicit host authority. A successful native return alone never
// supplies it. Rejecting a stage is a finite decision, never an implicit retry.
type PipelineStageDecision struct {
	StageID, AssignmentID, OutputID string
	Epoch                           uint64
	Accept                          bool
	State                           PipelineDependencyState
}

// PipelineRecord is copied causal history from the common coordinator owner.
// Claims are retained even after cancellation and are never automatically replayed.
type PipelineRecord struct {
	ID, WorkID, StageID, AssignmentID, Kind, State string
	Epoch, Revision                                uint64
	Value                                          PipelineValue
	Dependency                                     *PipelineDependencyInput
	Consumed, Selected                             []string
	Inputs                                         []PipelineDependencyInput
	Err                                            error
}

type pipelineRoot struct{ input PipelineValue }

func normalizePipelineOptions(o *collaborationOptions) error {
	if o.Pipeline == nil {
		return nil
	}
	p := *o.Pipeline
	if p.StatusPolicy == nil {
		return ErrWorkStatusPolicy
	}
	if p.Graph == nil || o.Connection != nil || o.Room != nil || o.Work != nil || (o.AssignedWork != nil && o.AssignedWork.Work != nil) {
		return ErrPipeline
	}
	if p.MaxAdmittedWork < 0 || p.MaxElapsed < 0 || (p.MaxAdmittedWork == 0) != (p.MaxElapsed == 0) {
		return ErrPipeline
	}
	required := map[string]bool{}
	for _, s := range p.Graph.graph.Stages {
		required[s.Participant] = true
	}
	aliases := make([]string, 0, len(required))
	for alias := range required {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	r := &CollaborationRoomOptions{MaxAdmittedWork: p.MaxAdmittedWork, MaxElapsed: p.MaxElapsed}
	for _, alias := range aliases {
		r.Required = append(r.Required, RoomParticipantRequirement{Participant: alias})
	}
	o.Room = r
	if o.AssignedWork == nil {
		o.AssignedWork = &AssignedWorkOptions{}
	} else {
		a := *o.AssignedWork
		o.AssignedWork = &a
	}
	if o.AssignedWork.MaxAssignments == 0 {
		o.AssignedWork.MaxAssignments = len(p.Graph.graph.Stages)
	}
	if o.AssignedWork.MaxReports == 0 {
		o.AssignedWork.MaxReports = p.Graph.graph.Limits.MaxHistory
	}
	o.Pipeline = &p
	return nil
}

func (h *Collaboration) admitPipeline(p PipelineWork) {
	value, err := pipelineRootValue(h.pipeline.Graph, p.Input)
	if err != nil {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.accepting {
			select {
			case h.assigned.admissions <- AssignedWorkAdmission{CollaborationID: h.id, WorkID: p.ID, Err: err}:
			default:
				h.stopLocked(ErrCollaborationOverflow)
			}
		}
		return
	}
	input := AssignedWork{ID: p.ID, Goal: p.Goal, Context: p.Context, Limits: p.Limits}
	for _, s := range h.pipeline.Graph.graph.Stages {
		input.Assignments = append(input.Assignments, WorkAssignment{Participant: s.Participant, Responsibility: s.Responsibility})
	}
	h.admitAssignedProfile(input, &pipelineRoot{input: value})
}

// Called with the same sorted controller locks as the common readiness commit.
func (h *Collaboration) pipelineReadinessLocked(input *AssignedWork) error {
	if h.pipeline == nil {
		return nil
	}
	if h.coordinator == nil {
		return ErrPipeline
	}
	g := h.pipeline.Graph
	if input != nil && len(input.Assignments) != len(g.graph.Stages) {
		return ErrPipeline
	}
	for i, s := range g.graph.Stages {
		if input != nil {
			a := input.Assignments[i]
			if a.Claimable || a.Supervisor || a.Participant != s.Participant || a.Responsibility != s.Responsibility {
				return ErrPipeline
			}
		}
		lease := h.leases[s.Participant]
		if lease == nil {
			return ErrPipeline
		}
		c := lease.agent.c
		installed := c.team.outputs[c.name]
		expected := g.outputs[i]
		if (installed == nil) != (expected == nil) || (installed != nil && !reflect.DeepEqual(installed.document, expected.document)) {
			return ErrPipeline
		}
	}
	// All slots and terminal records are reserved before the admission receipt.
	if g.records > g.graph.Limits.MaxHistory {
		return ErrWorkLimit
	}
	return nil
}

func copyPipelineValue(v PipelineValue) PipelineValue {
	v.Structured = append(json.RawMessage(nil), v.Structured...)
	return v
}
func copyPipelineDependency(d PipelineDependencyInput) PipelineDependencyInput {
	if d.Outcome != nil {
		o := *d.Outcome
		o.Result = copyResult(o.Result)
		d.Outcome = &o
	}
	return d
}
func copyPipelineRecord(r PipelineRecord) PipelineRecord {
	r.Inputs = append([]PipelineDependencyInput(nil), r.Inputs...)
	for i, d := range r.Inputs {
		r.Inputs[i] = copyPipelineDependency(d)
	}
	r.Value = copyPipelineValue(r.Value)
	r.Consumed = append([]string(nil), r.Consumed...)
	r.Selected = append([]string(nil), r.Selected...)
	if r.Dependency != nil {
		d := copyPipelineDependency(*r.Dependency)
		r.Dependency = &d
	}
	return r
}
func (h *Collaboration) pipelineSnapshotLocked(w *collaborationWork) []PipelineRecord {
	if w.pipeline == nil || h.coordinator == nil {
		return nil
	}
	var rows []PipelineRecord
	for _, r := range h.coordinator.pipeline {
		if r.work == w {
			rows = append(rows, copyPipelineRecord(r.row))
		}
	}
	return rows
}

func (h *Collaboration) pipelineTargetEligibleLocked(w *collaborationWork, a *assignedAssignment) bool {
	return a != nil && !a.retired && !a.blocked && h.pipelineEligibleLocked(w, a) && h.pipelineRecordLocked(w, a, "seal") == nil && a.lease != nil && h.leases[a.row.Participant] == a.lease
}
func (h *Collaboration) pipelineTargetLocked(route *peerRoute, lease *collaborationLease) (*assignedAssignment, error) {
	var target *assignedAssignment
	for _, a := range route.work.assigned.assignments {
		if a.lease != lease {
			continue
		}
		if route.pipelineTarget != "" && h.pipeline.Graph.graph.Stages[a.pipelineStage].ID != route.pipelineTarget {
			continue
		}
		if target != nil {
			return nil, ErrPipeline
		}
		target = a
	}
	if !h.pipelineTargetEligibleLocked(route.work, target) {
		return nil, ErrPipeline
	}
	return target, nil
}

func (h *Collaboration) pipelineSourceSealedLocked(a *assignedAssignment, workID string) bool {
	w := h.byID[workID]
	return w != nil && w.pipeline != nil && a != nil && h.pipelineRecordLocked(w, a, "seal") != nil
}

// PipelineStageProposal requests a fresh, bounded W1 policy evaluation of an
// existing output after a refused/stale decision. It cannot rewrite old evidence
// or replay a transform/native task. Revision and Key have normal W1 semantics.
type PipelineStageProposal struct {
	WorkID, OutputID, Key string
	Revision              uint64
}

func (h *Collaboration) ProposePipelineStage(p PipelineStageProposal) (WorkStatusResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	w := h.byID[p.WorkID]
	if w != nil && w.historical {
		return WorkStatusResult{}, ErrWorkUnresolved
	}
	if h.pipeline == nil || w == nil || w.pipeline == nil || h.protocolStoppedLocked() {
		return WorkStatusResult{}, ErrPipeline
	}
	// Resolve committed receipts before current stage eligibility or capacity.
	// A lost response must never create another policy evaluation.
	for _, old := range w.assigned.reports {
		if old.report.Host && old.stage != nil && old.report.Proposal.Key == p.Key {
			if old.stage.OutputID != p.OutputID || old.report.Proposal.Revision != p.Revision {
				return WorkStatusResult{}, ErrWorkReportConflict
			}
			return copyPipelineStatusResults([]WorkStatusResult{old.result})[0], nil
		}
	}
	for _, a := range w.assigned.assignments {
		output := h.pipelineRecordLocked(w, a, "output")
		if output == nil || output.row.ID != p.OutputID || h.pipelineRecordLocked(w, a, "seal") != nil || h.pipelineRecordLocked(w, a, "acceptance") != nil {
			continue
		}
		attempts := 0
		for _, r := range w.assigned.reports {
			if r.stage != nil && r.stage.OutputID == p.OutputID {
				attempts++
			}
		}
		if attempts >= h.pipeline.Graph.graph.Limits.MaxAttempts {
			return WorkStatusResult{}, ErrWorkLimit
		}
		stage := &PipelineStageReport{StageID: output.row.StageID, AssignmentID: a.row.AssignmentID, Epoch: a.row.Epoch, OutputID: p.OutputID, Value: copyPipelineValue(output.row.Value), Outcome: *a.row.Outcome}
		stage.Outcome.Result = copyResult(stage.Outcome.Result)
		return h.admitPipelineReportLocked(w, WorkReport{Host: true, AssignmentID: a.row.AssignmentID, AgentID: a.row.AgentID, TaskID: a.row.TaskID, Epoch: a.row.Epoch, Proposal: WorkStatusProposal{WorkID: p.WorkID, Key: p.Key, Revision: p.Revision, Kind: "completion", Content: "Explicit host stage-output policy revision"}}, stage)
	}
	return WorkStatusResult{}, ErrPipeline
}
