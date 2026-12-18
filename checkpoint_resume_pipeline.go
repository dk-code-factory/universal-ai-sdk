package agents

import (
	"slices"
	"strings"
)

func checkpointRecoveryPipelineValue(v checkpointContentValue) PipelineValue {
	if v.State != "included" {
		return PipelineValue{}
	}
	if v.Text != nil {
		return PipelineValue{Kind: PipelineText, Text: *v.Text}
	}
	if len(v.Structured) != 0 {
		return PipelineValue{Kind: PipelineStructured, Structured: append([]byte(nil), v.Structured...)}
	}
	return PipelineValue{}
}

// Original W1/C3 pipeline owners remain inert. Their complete closed scope and
// protected journal credit stay attached; no old lease, callback or input root
// is promoted to current authority. Only the sealed host graph serves new work.
func (h *Collaboration) checkpointRecoveryPipeline(records []checkpointJournalRecord) error {
	if h.pipeline == nil {
		return nil
	}
	c := h.coordinator
	c.pipeline, c.pipelineCapacity = nil, nil
	capacities := map[*collaborationWork]*pipelineCapacity{}
	for _, w := range h.work {
		if w.pipeline == nil {
			continue
		}
		for _, a := range allWorkAssignments(w) {
			a.pipelineStage = h.pipelineStageIndex(a.row.PipelineStageID)
			if a.pipelineStage < 0 {
				return checkpointFailure(errCheckpointInvalid, "recovery_pipeline_stage", nil)
			}
		}
		slices.SortStableFunc(w.assigned.assignments, func(a, b *assignedAssignment) int { return a.pipelineStage - b.pipelineStage })
		if len(w.assigned.assignments) != len(h.pipeline.Graph.graph.Stages) {
			return checkpointFailure(errCheckpointInvalid, "recovery_pipeline_slots", nil)
		}
		capacity := &pipelineCapacity{work: w, remaining: h.pipeline.Graph.graph.Limits.MaxHistory, terminal: make([]bool, len(w.assigned.assignments))}
		capacities[w], c.pipelineCapacity = capacity, append(c.pipelineCapacity, capacity)
	}
	byID := map[string]*pipelineEvidence{}
	versions := map[checkpointReference]*pipelineEvidence{}
	workRows := map[string]*checkpointWorkRecord{}
	initial := map[checkpointAssignmentKey]bool{}
	money := checkpointRecoveryMoney(records)
	outcomes := map[string]*Outcome{}
	for _, observation := range records {
		if n := observation.Native; n != nil {
			if n.InitialAssignment {
				initial[checkpointAssignmentKey{n.Physical.WorkID, n.Physical.AssignmentID, n.Physical.Epoch}] = true
			}
			if n.Phase == "waited" && n.Physical.TaskID != "" {
				outcomes[n.Physical.TaskID] = checkpointRecoveryOutcome(n.Outcome, money[n.IntentID], Correlation{CollaborationID: h.id, WorkID: n.Physical.WorkID, Participant: n.Physical.Participant})
			}
		}
		for _, change := range observation.Changes {
			row := change.After
			if row.Work != nil {
				workRows[row.Work.WorkID] = row.Work
			}
			v := row.Profile
			if v == nil || !strings.HasPrefix(v.Kind, "pipeline_") {
				continue
			}
			w := h.byID[v.WorkID]
			a := checkpointRecoveryAssignment(w, v.AssignmentID, v.Epoch)
			if w == nil || w.pipeline == nil || a == nil || v.OriginalRevision == 0 {
				return checkpointFailure(errCheckpointUnsupported, "recovery_pipeline_owner", nil)
			}
			kind, state := strings.TrimPrefix(v.Kind, "pipeline_"), v.Phase
			if kind == "input" {
				kind = "transform"
			}
			if state == "pending" {
				state = "claimed"
			}
			if kind == "output" && state == "committed" {
				state = "captured"
			}
			r := &pipelineEvidence{historical: true, work: w, assignment: a, cancel: func(error) {}, deadlineContext: h.context, checkpoint: &checkpointStateOwner{observation.ReservationID, *row}, row: PipelineRecord{ID: row.ID, WorkID: v.WorkID, StageID: v.StageID, AssignmentID: v.AssignmentID, Epoch: v.Epoch, Revision: v.OriginalRevision, Kind: kind, State: state, Value: checkpointRecoveryPipelineValue(v.Value), Consumed: slices.Clone(v.Consumed), Selected: slices.Clone(v.Selected), Err: checkpointRecoveryError(v.Error)}}
			r.scope.graph, r.scope.root = h.pipeline.Graph, w.pipeline
			if old := byID[row.ID]; old != nil {
				r.scope.status, r.scope.deadline = old.scope.status, old.scope.deadline
				*old = *r
				r = old
			} else {
				if original := workRows[v.WorkID]; original != nil {
					r.scope.status, r.scope.deadline = WorkStatus(original.State), checkpointStampTime(original.Deadline)
				}
				byID[row.ID], c.pipeline = r, append(c.pipeline, r)
				capacity := capacities[w]
				capacity.remaining--
				terminal := kind == "seal" || kind == "terminal" || kind == "skipped" && !initial[checkpointAssignmentKey{v.WorkID, v.AssignmentID, v.Epoch}] && len(v.Dependencies) != 0 && v.Dependencies[0].PhysicallySettled
				capacity.terminal[a.pipelineStage] = capacity.terminal[a.pipelineStage] || terminal
				if capacity.remaining < 0 {
					return ErrWorkLimit
				}
			}
			w.recipeRevision = max(w.recipeRevision, v.OriginalRevision)
			frozen := *r
			versions[checkpointReference{row.Kind, row.ID, row.Version}] = &frozen
		}
	}
	populate := func(r *pipelineEvidence) error {
		v := r.checkpoint.row.Profile
		for _, slot := range v.Scope {
			a := checkpointRecoveryAssignment(r.work, slot.Recipient.AssignmentID, slot.Recipient.Epoch)
			if a == nil {
				return checkpointFailure(errCheckpointInvalid, "recovery_pipeline_scope", nil)
			}
			r.scope.slots = append(r.scope.slots, pipelineClaimSlot{assignment: a, epoch: slot.Recipient.Epoch, grant: slot.GrantRevision})
		}
		for _, ref := range v.SourceIDs {
			read := versions[ref]
			if read == nil {
				return checkpointFailure(errCheckpointInvalid, "recovery_pipeline_read", nil)
			}
			r.scope.reads = append(r.scope.reads, read)
		}
		for _, d := range v.Dependencies {
			dep := PipelineDependencyInput{WorkID: d.WorkID, StageID: d.StageID, EdgeID: d.EdgeID, AssignmentID: d.AssignmentID, AgentID: d.AgentID, TaskID: d.TaskID, OutputID: d.OutputID, EvidenceID: d.EvidenceID, Epoch: d.Epoch, GraphRevision: d.GraphRevision, OutputRevision: d.OutputRevision, EvidenceRevision: d.EvidenceRevision, State: PipelineDependencyState(d.State), HostAccepted: d.HostAccepted, PhysicallySettled: d.PhysicallySettled}
			if o := outcomes[d.TaskID]; o != nil {
				copy := *o
				copy.Result = copyResult(o.Result)
				dep.Outcome = &copy
			}
			if d.OutputID != "" {
				output := versions[checkpointReference{"profile", d.OutputID, d.OutputVersion}]
				if output == nil {
					return checkpointFailure(errCheckpointInvalid, "recovery_pipeline_output", nil)
				}
				dep.ValueError = output.row.Err
				if dep.ValueError != nil || output.row.Value.Kind == "" {
					dep.Outcome = nil
				} else if dep.Outcome != nil {
					dep.Outcome.Result.Text, dep.Outcome.Result.Structured = output.row.Value.Text, append([]byte(nil), output.row.Value.Structured...)
				}
			}
			if checkpointOneOf(r.row.Kind, "acceptance", "seal", "terminal", "skipped") {
				copy := dep
				r.row.Dependency = &copy
			} else {
				r.dependencies = append(r.dependencies, dep)
			}
			if r.row.Kind == "join" && slices.Contains(r.row.Consumed, d.EdgeID) {
				r.row.Inputs = append(r.row.Inputs, dep)
			}
		}
		return nil
	}
	for _, r := range versions {
		if err := populate(r); err != nil {
			return err
		}
	}
	for _, r := range c.pipeline {
		if err := populate(r); err != nil {
			return err
		}
	}
	return h.checkpointRecoveryPipelineReports(records, money)
}

func (h *Collaboration) checkpointRecoveryPipelineReports(records []checkpointJournalRecord, money map[string]*checkpointMoneyRecord) error {
	for _, observation := range records {
		v := observation.StatusPolicy
		if v == nil || v.Stage == nil {
			continue
		}
		w := h.byID[v.Report.WorkID]
		if w == nil || w.pipeline == nil {
			return checkpointFailure(errCheckpointInvalid, "recovery_pipeline_report", nil)
		}
		for _, report := range w.assigned.reports {
			if report.report.ID != v.ReportID {
				continue
			}
			s := v.Stage
			stage := &PipelineStageReport{StageID: s.StageID, AssignmentID: s.AssignmentID, OutputID: s.OutputID, Epoch: s.Epoch, Value: checkpointRecoveryPipelineValue(s.Value)}
			if outcome := checkpointRecoveryOutcome(&s.Outcome, money[s.NativeIntentID], report.report.Correlation); outcome != nil {
				stage.Outcome = *outcome
			}
			report.stage = stage
			if result := v.Result; result != nil && result.StageID != "" {
				report.result.Stage = &PipelineStageDecision{StageID: result.StageID, AssignmentID: result.AssignmentID, OutputID: result.OutputID, Epoch: result.Epoch, Accept: result.Accept, State: PipelineDependencyState(result.DependencyState)}
				for i := range w.assigned.row.Results {
					if w.assigned.row.Results[i].ReportID == report.report.ID {
						w.assigned.row.Results[i].Stage = copyPipelineStageDecision(report.result.Stage)
					}
				}
			}
		}
	}
	return nil
}
