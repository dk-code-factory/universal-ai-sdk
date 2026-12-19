package agents

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
)

func (h *Collaboration) pipelineEligibleLocked(w *collaborationWork, a *assignedAssignment) bool {
	if w.pipeline == nil {
		return true
	}
	r := h.pipelineRecordLocked(w, a, "transform")
	return r != nil && r.row.State == "committed" && h.pipelineRecordLocked(w, a, "skipped") == nil && !w.assigned.row.Status.terminal() && w.context.Err() == nil
}
func (h *Collaboration) pipelinePromptLocked(w *collaborationWork, a *assignedAssignment) []byte {
	r := h.pipelineRecordLocked(w, a, "transform")
	if r == nil || r.row.State != "committed" {
		return nil
	}
	// Store only concrete typed fields: no privileged errors, callbacks or arbitrary
	// host JSON serializers are traversed while an SDK lock is held.
	data, err := pipelineEncodeInputValue(h.pipeline.Graph, a.pipelineStage, r.row.Value, h.options.Delivery.MaxIntentBytes)
	if err != nil {
		return nil
	}
	notice := struct {
		WorkID, StageID, AssignmentID string
		Goal                          string
		Epoch                         uint64
		Responsibility                string
		Continuation                  string `json:",omitempty"`
		Input                         json.RawMessage
		Tools                         string
	}{w.row.WorkID, r.row.StageID, a.row.AssignmentID, w.row.Goal, a.row.Epoch, a.row.Responsibility, a.content, data, "Use work.inspect/progress/change/completion with your exact assignmentId and epoch. Native answers and reports never set host work status."}
	if w.freshInstructions {
		notice.Goal, notice.Responsibility = a.content, a.content
	}
	encoded, err := json.Marshal(notice)
	if err != nil || len(encoded) > h.options.Delivery.MaxIntentBytes {
		return nil
	}
	return encoded
}
func (h *Collaboration) pipelineSkipLocked(w *collaborationWork, a *assignedAssignment, state PipelineDependencyState) {
	if h.pipelineRecordLocked(w, a, "seal") != nil || h.pipelineRecordLocked(w, a, "skipped") != nil {
		return
	}
	r := h.pipelineAppendLocked(w, a, "skipped", "committed")
	if r == nil {
		return
	}
	d := PipelineDependencyInput{WorkID: w.row.WorkID, StageID: r.row.StageID, AssignmentID: a.row.AssignmentID, Epoch: a.row.Epoch, GraphRevision: 1, EvidenceID: r.row.ID, EvidenceRevision: r.row.Revision, State: state, PhysicallySettled: h.pipelineSourceSettledLocked(w, a)}
	r.row.Dependency = &d
	if a.pipelineCancel != nil {
		a.pipelineCancel()
	}
	// Retire exact routing claims while their already accepted physical turns
	// remain retained by the common delivery owner until actual return.
	h.retireAssignmentDeliveriesLocked(w, a)
	for _, claim := range h.coordinator.pipeline {
		if claim.assignment == a && claim.pending {
			claim.cancel(context.Canceled)
		}
	}
	if a.initial != nil {
		d.AgentID = a.row.AgentID
		d.TaskID = a.row.TaskID
		if a.row.Outcome != nil {
			outcome := *a.row.Outcome
			outcome.Result = copyResult(outcome.Result)
			d.Outcome = &outcome
		}
		d.PhysicallySettled = h.pipelineSourceSettledLocked(w, a)
	}
	if h.liveness != nil {
		if live := h.liveness.byKey[workLivenessKey{w, a}]; live != nil {
			h.liveness.retireLocked(live, "pipeline_unselected")
		}
	}
}
func (h *Collaboration) pipelineUnsatisfiedLocked(w *collaborationWork, a *assignedAssignment, policy PipelineUnsatisfiedPolicy, err error) {
	// An obsolete callback still records rejection and releases actual occupancy,
	// but cannot replace an immutable disposition or cancel its successor.
	if w.assigned.row.Status.terminal() || w.context.Err() != nil || a.retired || a.blocked || w.assigned.assignments[a.pipelineStage] != a || h.pipelineRecordLocked(w, a, "skipped") != nil {
		return
	}
	switch policy {
	case PipelineWaitDeadline: // preserve the original finite work lifetime
	case PipelineCancelStage:
		h.pipelineSkipLocked(w, a, PipelineCancelled)
	default:
		h.assignedCancelLocked(w, err)
	}
}
func (h *Collaboration) pipelineDependencyLocked(w *collaborationWork, a *assignedAssignment) *PipelineDependencyInput {
	if r := h.pipelineRecordLocked(w, a, "seal"); r != nil {
		return r.row.Dependency
	}
	if r := h.pipelineRecordLocked(w, a, "skipped"); r != nil && r.row.Dependency.PhysicallySettled {
		return r.row.Dependency
	}
	return nil
}
func (h *Collaboration) pipelineStageIndex(id string) int {
	for i, s := range h.pipeline.Graph.graph.Stages {
		if s.ID == id {
			return i
		}
	}
	return -1
}
func (h *Collaboration) pipelineEdge(id string) PipelineEdge {
	for _, e := range h.pipeline.Graph.graph.Edges {
		if e.ID == id {
			return e
		}
	}
	return PipelineEdge{}
}
func pipelineEdgeMatches(e PipelineEdge, d PipelineDependencyInput) bool {
	var condition PipelineEdgeCondition
	switch d.State {
	case PipelineSucceeded:
		condition = PipelineEdgeSuccess
	case PipelineFailed:
		condition = PipelineEdgeFailure
	case PipelineCancelled:
		condition = PipelineEdgeCancellation
	}
	return d.HostAccepted && d.PhysicallySettled && condition&e.Condition != 0
}

// Ordered evidence is determined by Dependencies, never completion order.
func (h *Collaboration) pipelineJoinReadyLocked(w *collaborationWork, a *assignedAssignment) ([]PipelineDependencyInput, bool, bool) {
	g := h.pipeline.Graph
	s := g.graph.Stages[a.pipelineStage]
	j := s.Join
	if j == nil {
		return nil, true, false
	}
	var dependencies []PipelineDependencyInput
	waiting, possible, unsatisfied, success := 0, 0, false, 0
	partialBlocked := false
	requiredImpossible := false
	for _, id := range s.Dependencies {
		edge := h.pipelineEdge(id)
		source := w.assigned.assignments[h.pipelineStageIndex(edge.From)]
		branch := h.pipelineBranchRecordLocked(w, source)
		if branch == nil || (branch.row.State != "committed") {
			waiting++
			if edge.Condition&PipelineEdgeSuccess != 0 {
				possible++
			}
			continue
		}
		// Selection and every unselected disposition become usable only after
		// the exact source's physical seal, including selection itself.
		d := h.pipelineDependencyLocked(w, source)
		if d == nil {
			waiting++
			if edge.Condition&PipelineEdgeSuccess != 0 {
				possible++
			}
			continue
		}
		selected := branch.row.State == "committed" && slices.Contains(branch.row.Selected, id)
		// A settled required edge can no longer become a successful input. A
		// pending edge remains possible until its exact selection and seal exist.
		if slices.Contains(j.Required, id) && (!selected || d.State != PipelineSucceeded || !pipelineEdgeMatches(edge, *d)) {
			requiredImpossible = true
		}
		if !selected {
			switch j.Unselected {
			case PipelineUnselectedExclude:
				continue
			case PipelineUnselectedUnsatisfied:
				unsatisfied = true
				partialBlocked = true
				continue
			case PipelineUnselectedInclude:
				dependencies = append(dependencies, PipelineDependencyInput{WorkID: w.row.WorkID, StageID: edge.From, EdgeID: id, AssignmentID: source.row.AssignmentID, Epoch: source.row.Epoch, GraphRevision: 1, EvidenceID: branch.row.ID, EvidenceRevision: branch.row.Revision, State: PipelineSkipped, PhysicallySettled: true})
				continue
			}
		}
		value := copyPipelineDependency(*d)
		value.EdgeID = id
		if !pipelineEdgeMatches(edge, value) {
			unsatisfied = true
		}
		if value.State == PipelineSucceeded && pipelineEdgeMatches(edge, value) {
			success++
		}
		if value.State != PipelineSucceeded && j.PartialData == PipelinePartialDataOmit {
			value.Outcome = nil
		}
		dependencies = append(dependencies, value)
	}
	if j.Mode == PipelinePartial {
		ready := !partialBlocked && success >= j.MinimumSuccessful
		for _, required := range j.Required {
			found := false
			for _, d := range dependencies {
				if d.EdgeID == required && d.State == PipelineSucceeded && d.HostAccepted {
					found = true
				}
			}
			ready = ready && found
		}
		if ready && (len(dependencies) > 0 || j.Empty == PipelineEmptyAllow) {
			return dependencies, true, false
		}
		// A failure need not defeat a Partial join: count only success-capable
		// pending edges as possible successes. Cancel pending sources when the
		// required set/threshold (or unselected policy) is already impossible.
		impossible := partialBlocked || requiredImpossible || success+possible < j.MinimumSuccessful
		return nil, false, waiting == 0 || (impossible && j.Failure == PipelineFailureCancel)
	}
	if waiting != 0 {
		return nil, false, unsatisfied && j.Failure == PipelineFailureCancel
	}
	if len(dependencies) == 0 && j.Empty == PipelineEmptyReject {
		unsatisfied = true
	}
	if j.Mode == PipelineAllSuccessful {
		for _, d := range dependencies {
			if d.State != PipelineSucceeded || !d.HostAccepted {
				unsatisfied = true
			}
		}
	}
	return dependencies, !unsatisfied, unsatisfied
}
func (h *Collaboration) pipelineInputLocked(w *collaborationWork, a *assignedAssignment, dependencies []PipelineDependencyInput) PipelineTransformInput {
	s := h.pipeline.Graph.graph.Stages[a.pipelineStage]
	var input PipelineTransformInput
	if s.Input.IncludeRoot {
		v := copyPipelineValue(w.pipeline.input)
		input.Root = &v
	}
	for _, source := range s.Input.Sources {
		for _, d := range dependencies {
			if d.EdgeID == source.EdgeID {
				input.Dependencies = append(input.Dependencies, copyPipelineDependency(d))
				break
			}
		}
	}
	return input
}
func pipelineIdentityValue(input PipelineTransformInput) (PipelineValue, error) {
	if input.Root != nil && len(input.Dependencies) == 0 {
		return copyPipelineValue(*input.Root), nil
	}
	if input.Root != nil || len(input.Dependencies) != 1 || input.Dependencies[0].Outcome == nil {
		return PipelineValue{}, ErrPipeline
	}
	result := input.Dependencies[0].Outcome.Result
	if len(result.Structured) != 0 {
		return PipelineValue{Kind: PipelineStructured, Structured: append(json.RawMessage(nil), result.Structured...)}, nil
	}
	return PipelineValue{Kind: PipelineText, Text: result.Text}, nil
}
func (h *Collaboration) pipelineTransformLocked(w *collaborationWork, a *assignedAssignment, dependencies []PipelineDependencyInput) {
	if h.pipelineRecordLocked(w, a, "transform") != nil {
		return
	}
	s := h.pipeline.Graph.graph.Stages[a.pipelineStage]
	input := h.pipelineInputLocked(w, a, dependencies)
	if s.Input.Mode == PipelineIdentity {
		value, err := pipelineIdentityValue(input)
		if err == nil {
			value, err = pipelineStageInputValue(h.pipeline.Graph, a.pipelineStage, value)
		}
		r := h.pipelineAppendLocked(w, a, "transform", "committed")
		if r == nil {
			return
		}
		r.row.Value = value
		if authorityErr := h.pipelineCaptureScopeLocked(r, dependencies); err == nil {
			err = authorityErr
		}
		r.row.Err = err
		for _, d := range dependencies {
			r.row.Consumed = append(r.row.Consumed, d.EdgeID)
		}
		if err != nil {
			r.row.State = "rejected"
			policy := PipelineCancelWork
			if s.Join != nil {
				policy = s.Join.Unsatisfied
			}
			h.pipelineUnsatisfiedLocked(w, a, policy, err)
			return
		}
		if len(h.pipelinePromptLocked(w, a)) == 0 {
			r.row.State = "rejected"
			r.row.Err = ErrWorkLimit
			h.assignedCancelLocked(w, ErrWorkLimit)
			return
		}
		h.startAssignmentLocked(w, a)
		return
	}
	claim := h.pipelineClaimLocked(w, a, "transform", dependencies...)
	if claim == nil {
		return
	}
	for _, d := range dependencies {
		claim.row.Consumed = append(claim.row.Consumed, d.EdgeID)
	}
	if !h.checkpointPipelineStartLocked(claim) {
		return
	}
	go func() {
		var value PipelineValue
		var err error
		if s.Input.Mode == PipelineIdentity {
			value, err = pipelineIdentityValue(input)
		} else {
			value, err = s.Input.Apply(claim.deadlineContext, input)
		}
		if err == nil {
			value, err = pipelineStageInputValue(h.pipeline.Graph, a.pipelineStage, value)
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		defer h.checkpointPipelineObserveLocked()
		unlock, err := h.pipelineClaimResultLocked(claim, err)
		defer unlock()
		if err != nil {
			policy := PipelineCancelWork
			if s.Join != nil {
				policy = s.Join.Unsatisfied
			}
			h.pipelineUnsatisfiedLocked(w, a, policy, err)
			return
		}
		claim.row.Value = value
		if len(h.pipelinePromptLocked(w, a)) == 0 {
			claim.row.State = "rejected"
			claim.row.Err = ErrWorkLimit
			h.assignedCancelLocked(w, ErrWorkLimit)
			return
		}
		h.startAssignmentLocked(w, a)
	}()
}
func (h *Collaboration) pipelineJoinLocked(w *collaborationWork, a *assignedAssignment, dependencies []PipelineDependencyInput) {
	s := h.pipeline.Graph.graph.Stages[a.pipelineStage]
	if s.Join == nil || s.Join.Mode != PipelinePartial {
		h.pipelineTransformLocked(w, a, dependencies)
		return
	}
	old := h.pipelineRecordLocked(w, a, "join")
	if old != nil {
		if old.row.State == "committed" {
			var frozen []PipelineDependencyInput
			for _, d := range old.row.Inputs {
				frozen = append(frozen, copyPipelineDependency(d))
			}
			h.pipelineTransformLocked(w, a, frozen)
		}
		return
	}
	claim := h.pipelineClaimLocked(w, a, "join", dependencies...)
	if claim == nil {
		return
	}
	copied := make([]PipelineDependencyInput, len(dependencies))
	for i, d := range dependencies {
		copied[i] = copyPipelineDependency(d)
	}
	if !h.checkpointPipelineStartLocked(claim) {
		return
	}
	go func() {
		selected, err := s.Join.Select(claim.deadlineContext, PipelineJoinInput{Dependencies: copied})
		selected = append([]string(nil), selected...)
		if err == nil {
			err = pipelineValidateConsumed(s.Join, dependencies, selected)
			if err == nil {
				for _, id := range selected {
					for _, d := range dependencies {
						if d.EdgeID == id && !pipelineEdgeMatches(h.pipelineEdge(id), d) {
							err = ErrPipeline
						}
					}
				}
			}
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		defer h.checkpointPipelineObserveLocked()
		unlock, err := h.pipelineClaimResultLocked(claim, err)
		defer unlock()
		if err != nil {
			h.pipelineUnsatisfiedLocked(w, a, s.Join.Unsatisfied, err)
			return
		}
		// Canonicalize callback selection to declared dependency order and freeze it.
		for _, id := range s.Dependencies {
			if slices.Contains(selected, id) {
				claim.row.Consumed = append(claim.row.Consumed, id)
				for _, d := range dependencies {
					if d.EdgeID == id {
						claim.row.Inputs = append(claim.row.Inputs, copyPipelineDependency(d))
					}
				}
			}
		}
		if s.Join.Unused == PipelineUnusedCancel {
			for _, id := range s.Dependencies {
				if !slices.Contains(selected, id) {
					edge := h.pipelineEdge(id)
					h.pipelineSkipLocked(w, w.assigned.assignments[h.pipelineStageIndex(edge.From)], PipelineCancelled)
				}
			}
		}
		h.signal()
	}()
}
func pipelineValidateConsumed(j *PipelineJoinPolicy, dependencies []PipelineDependencyInput, selected []string) error {
	seen := map[string]bool{}
	success := 0
	for _, id := range selected {
		if seen[id] {
			return ErrPipeline
		}
		seen[id] = true
		found := false
		for _, d := range dependencies {
			if d.EdgeID == id {
				found = true
				if d.State == PipelineSucceeded && d.HostAccepted && d.PhysicallySettled {
					success++
				}
			}
		}
		if !found {
			return ErrPipeline
		}
	}
	if len(selected) == 0 && j.Empty == PipelineEmptyReject || success < j.MinimumSuccessful {
		return ErrPipeline
	}
	for _, id := range j.Required {
		if !seen[id] {
			return ErrPipeline
		}
		for _, d := range dependencies {
			if d.EdgeID == id && (d.State != PipelineSucceeded || !d.HostAccepted || !d.PhysicallySettled) {
				return ErrPipeline
			}
		}
	}
	return nil
}
func (h *Collaboration) pipelineBranchLocked(w *collaborationWork, a *assignedAssignment, d PipelineDependencyInput) {
	if h.pipelineBranchRecordLocked(w, a) != nil {
		return
	}
	g := h.pipeline.Graph
	s := g.graph.Stages[a.pipelineStage]
	var outgoing []PipelineEdge
	for _, i := range g.outgoing[a.pipelineStage] {
		outgoing = append(outgoing, g.graph.Edges[i])
	}
	if s.Branch.Mode != PipelineBranchSelect {
		r := h.pipelineAppendLocked(w, a, "branch", "committed")
		if r == nil {
			return
		}
		if s.Branch.Mode == PipelineBranchAll {
			for _, e := range outgoing {
				r.row.Selected = append(r.row.Selected, e.ID)
			}
		}
		return
	}
	claim := h.pipelineClaimLocked(w, a, "branch", d)
	if claim == nil {
		return
	}
	input := PipelineBranchInput{Source: copyPipelineDependency(d), Outgoing: append([]PipelineEdge(nil), outgoing...)}
	if !h.checkpointPipelineStartLocked(claim) {
		return
	}
	go func() {
		selected, err := s.Branch.Select(claim.deadlineContext, input)
		selected = append([]string(nil), selected...)
		if err == nil {
			if len(selected) > s.Branch.MaxSelected || len(selected) == 0 && s.Branch.Empty == PipelineEmptyReject {
				err = ErrPipeline
			}
			seen := map[string]bool{}
			for _, id := range selected {
				found := false
				for _, e := range outgoing {
					if e.ID == id {
						found = true
					}
				}
				if seen[id] || !found {
					err = ErrPipeline
				}
				seen[id] = true
			}
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		defer h.checkpointPipelineObserveLocked()
		unlock, err := h.pipelineClaimResultLocked(claim, err)
		defer unlock()
		if err != nil {
			h.pipelineUnsatisfiedLocked(w, a, s.Branch.OnError, err)
			return
		}
		for _, e := range outgoing {
			if slices.Contains(selected, e.ID) {
				claim.row.Selected = append(claim.row.Selected, e.ID)
			}
		}
	}()
}
func (h *Collaboration) pipelinePolicyLocked(w *collaborationWork, a *assignedAssignment, output *pipelineEvidence) {
	key := workReportKey(a.row.AssignmentID, a.row.Epoch, "pipeline-"+output.row.ID)
	if w.assigned.reports[key] != nil || w.assigned.workers != 0 || h.assigned.workers >= h.assigned.options.MaxPolicyWorkers {
		return
	}
	stage := &PipelineStageReport{StageID: output.row.StageID, AssignmentID: a.row.AssignmentID, OutputID: output.row.ID, Epoch: a.row.Epoch, Value: copyPipelineValue(output.row.Value), Outcome: *a.row.Outcome}
	stage.Outcome.Result = copyResult(stage.Outcome.Result)
	report := WorkReport{Correlation: Correlation{CollaborationID: h.id, WorkID: w.row.WorkID, Participant: a.row.Participant}, AssignmentID: a.row.AssignmentID, AgentID: a.row.AgentID, TaskID: a.row.TaskID, Epoch: a.row.Epoch, Proposal: WorkStatusProposal{WorkID: w.row.WorkID, Revision: w.assigned.row.Revision, Key: "pipeline-" + output.row.ID, Kind: "completion", Content: "Host stage-output acceptance requested"}}
	_, err := h.admitPipelineReportLocked(w, report, stage)
	if err != nil {
		h.assignedCancelLocked(w, err)
	}
}
func (h *Collaboration) pipelineStageDecisionLocked(w *collaborationWork, stage *PipelineStageReport, decision WorkStatusDecision, stageDecision *PipelineStageDecision) error {
	return h.pipelineStageDecisionPreparedLocked(w, stage, decision, stageDecision, true)
}
func (h *Collaboration) pipelineStageDecisionPreparedLocked(w *collaborationWork, stage *PipelineStageReport, decision WorkStatusDecision, stageDecision *PipelineStageDecision, apply bool) error {
	if stage == nil {
		if stageDecision != nil {
			return ErrPipeline
		}
		return nil
	}
	if w.pipeline == nil || decision.Status != "" || stageDecision == nil {
		return ErrPipeline
	}
	d := stageDecision
	s := stage
	if d.StageID != s.StageID || d.AssignmentID != s.AssignmentID || d.OutputID != s.OutputID || d.Epoch != s.Epoch {
		return ErrPipeline
	}
	a := w.assigned.assignments[h.pipelineStageIndex(s.StageID)]
	output := h.pipelineRecordLocked(w, a, "output")
	if a.retired || a.blocked || a.row.Epoch != s.Epoch || output == nil || output.row.ID != s.OutputID || h.pipelineRecordLocked(w, a, "acceptance") != nil {
		return ErrPipeline
	}
	switch d.State {
	case PipelineSucceeded:
		if !d.Accept || a.row.Outcome.Err != nil || output.row.Err != nil {
			return ErrPipeline
		}
	case PipelineFailed, PipelineCancelled:
		// The host may reject semantically valid native output. The genuine
		// native Outcome stays attached and never becomes a success by itself.
	default:
		return ErrPipeline
	}
	if !apply {
		capacity, _ := h.pipelineAppendCapacityLocked(w, a, "acceptance")
		if capacity == nil {
			return ErrWorkLimit
		}
		return nil
	}
	rec := h.pipelineAppendLocked(w, a, "acceptance", "committed")
	if rec == nil {
		return ErrWorkLimit
	}
	dep := PipelineDependencyInput{WorkID: w.row.WorkID, StageID: s.StageID, AssignmentID: a.row.AssignmentID, Epoch: a.row.Epoch, AgentID: a.row.AgentID, TaskID: a.row.TaskID, OutputID: output.row.ID, OutputRevision: output.row.Revision, EvidenceID: rec.row.ID, EvidenceRevision: rec.row.Revision, GraphRevision: 1, State: d.State, HostAccepted: d.Accept, Outcome: &Outcome{Result: copyResult(a.row.Outcome.Result), Err: a.row.Outcome.Err}}
	// Only the validated declared output is callback data. Raw native recovery
	// evidence remains in assignment outcomes and stage policy reports.
	dep.ValueError = output.row.Err
	if dep.ValueError != nil {
		dep.Outcome = nil
	} else if output.row.Value.Kind == PipelineText {
		dep.Outcome.Result.Text = output.row.Value.Text
		dep.Outcome.Result.Structured = nil
	} else {
		dep.Outcome.Result.Text = ""
		dep.Outcome.Result.Structured = append(json.RawMessage(nil), output.row.Value.Structured...)
	}
	rec.row.Dependency = &dep
	if h.liveness != nil {
		if r := h.liveness.byKey[workLivenessKey{w, a}]; r != nil {
			h.liveness.retireLocked(r, "stage_policy_decided")
		}
	}
	return nil
}
func (h *Collaboration) advancePipelineLocked() {
	defer h.checkpointPipelineObserveLocked()
	if h.pipeline == nil || h.coordinator == nil {
		return
	}
	g := h.pipeline.Graph
	for _, w := range h.work {
		if w.historical || w.pipeline == nil {
			continue
		}
		if w.context.Err() != nil || w.assigned.row.Status.terminal() {
			for _, a := range w.assigned.assignments {
				if a.initial == nil {
					h.pipelineSkipLocked(w, a, PipelineCancelled)
				} else if a.row.Outcome != nil {
					h.pipelineOutputLocked(w, a)
				}
			}
			continue
		}
		if w.delivery.Phase != "active" {
			continue
		}
		for _, index := range g.order {
			a := w.assigned.assignments[index]
			if a.retired || a.blocked {
				continue
			}
			if skipped := h.pipelineRecordLocked(w, a, "skipped"); skipped != nil {
				// The cancellation decision is immutable. Its later physical
				// settlement is a separate certificate, never a policy replay.
				h.pipelineSealSkippedLocked(w, a, skipped)
				continue
			}
			if a.row.Outcome != nil {
				output := h.pipelineOutputLocked(w, a)
				if output == nil {
					continue
				}
				h.pipelinePolicyLocked(w, a, output)
				if cert := h.pipelineRecordLocked(w, a, "acceptance"); cert != nil && h.pipelineSourceSettledLocked(w, a) {
					candidate := copyPipelineDependency(*cert.row.Dependency)
					candidate.PhysicallySettled = true
					h.pipelineBranchLocked(w, a, candidate)
					branch := h.pipelineBranchRecordLocked(w, a)
					if branch != nil && branch.row.State == "committed" && h.pipelineRecordLocked(w, a, "seal") == nil {
						seal := h.pipelineAppendLocked(w, a, "seal", "committed")
						if seal != nil {
							seal.row.Dependency = &candidate
						}
					}
				}
				continue
			}
			if a.initial != nil || h.pipelineRecordLocked(w, a, "skipped") != nil {
				continue
			}
			if joined := h.pipelineRecordLocked(w, a, "join"); joined != nil && joined.row.State == "committed" {
				h.pipelineTransformLocked(w, a, joined.row.Inputs)
				continue
			}
			deps, ready, unsatisfied := h.pipelineJoinReadyLocked(w, a)
			if unsatisfied {
				s := g.graph.Stages[index]
				if s.Join.Failure == PipelineFailureCancel {
					for _, id := range s.Dependencies {
						edge := h.pipelineEdge(id)
						source := w.assigned.assignments[h.pipelineStageIndex(edge.From)]
						if h.pipelineDependencyLocked(w, source) == nil {
							h.pipelineSkipLocked(w, source, PipelineCancelled)
						}
					}
				}
				h.pipelineUnsatisfiedLocked(w, a, s.Join.Unsatisfied, ErrPipeline)
				continue
			}
			if ready {
				h.pipelineJoinLocked(w, a, deps)
			}
		}
		// A final host proposal is admitted once after every branch has a finite
		// disposition. The host may refuse success; the original deadline remains.
		all := true
		for _, a := range w.assigned.assignments {
			if branch := h.pipelineBranchRecordLocked(w, a); branch == nil || branch.pending || branch.row.State != "committed" {
				all = false
			}
		}
		if all && w.callbacks == 0 && w.assigned.workers == 0 {
			key := "pipeline-final"
			if w.freshInstructions {
				key += "-" + strconv.FormatUint(w.assigned.assignments[0].row.Epoch, 10)
			}
			if w.assigned.reports[workReportKey("host", 0, key)] == nil {
				_, err := h.admitWorkReportLocked(w, WorkReport{Host: true, Proposal: WorkStatusProposal{WorkID: w.row.WorkID, Revision: w.assigned.row.Revision, Key: key, Kind: "completion", Content: "All pipeline stage dispositions are available for final host policy"}})
				if err != nil {
					h.assignedCancelLocked(w, err)
				}
			}
		}
	}
}

// A cancellation decision is immutable; its physical completion is separate,
// including callback-only slots which never acquired a native TaskID or Outcome.
func (h *Collaboration) pipelineSealSkippedLocked(w *collaborationWork, a *assignedAssignment, skipped *pipelineEvidence) {
	if skipped == nil {
		return
	}
	if !skipped.row.Dependency.PhysicallySettled && h.pipelineSourceSettledLocked(w, a) && h.pipelineRecordLocked(w, a, "seal") == nil {
		if a.row.Outcome != nil {
			h.pipelineOutputLocked(w, a)
		}
		if seal := h.pipelineAppendLocked(w, a, "seal", "committed"); seal != nil {
			d := copyPipelineDependency(*skipped.row.Dependency)
			d.PhysicallySettled = true
			if a.row.Outcome != nil {
				o := *a.row.Outcome
				o.Result = copyResult(o.Result)
				d.Outcome = &o
			}
			seal.row.Dependency = &d
		}
	}
}

// Terminal recovery consumes capacity reserved during the original W1 admission.
// An unstarted stage has a causal cancellation descriptor and no fabricated task
// or accounting. Accepted actual tasks remain physical obligations until return.
func (h *Collaboration) pipelineTerminalLocked(w *collaborationWork) {
	defer h.checkpointPipelineObserveLocked()
	if w.historical || w.pipeline == nil || !w.assigned.row.Status.terminal() {
		return
	}
	for _, a := range w.assigned.assignments {
		if a.initial == nil {
			h.pipelineSkipLocked(w, a, PipelineCancelled)
			h.pipelineSealSkippedLocked(w, a, h.pipelineRecordLocked(w, a, "skipped"))
			continue
		}
		if h.pipelineRecordLocked(w, a, "seal") != nil || h.pipelineRecordLocked(w, a, "terminal") != nil || !h.pipelineSourceSettledLocked(w, a) {
			continue
		}
		rec := h.pipelineAppendLocked(w, a, "terminal", "committed")
		if rec == nil {
			continue
		}
		d := PipelineDependencyInput{WorkID: w.row.WorkID, StageID: rec.row.StageID, AssignmentID: a.row.AssignmentID, AgentID: a.row.AgentID, TaskID: a.row.TaskID, Epoch: a.row.Epoch, EvidenceID: rec.row.ID, EvidenceRevision: rec.row.Revision, GraphRevision: 1, State: PipelineCancelled, PhysicallySettled: true}
		if a.row.Outcome != nil {
			o := *a.row.Outcome
			o.Result = copyResult(o.Result)
			d.Outcome = &o
		}
		rec.row.Dependency = &d
	}
}

func (h *Collaboration) pipelineBranchRecordLocked(w *collaborationWork, a *assignedAssignment) *pipelineEvidence {
	if r := h.pipelineRecordLocked(w, a, "skipped"); r != nil && (r.row.Dependency.PhysicallySettled || h.pipelineRecordLocked(w, a, "seal") != nil) {
		return r
	}
	return h.pipelineRecordLocked(w, a, "branch")
}
