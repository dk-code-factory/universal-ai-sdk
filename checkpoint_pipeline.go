package agents

import (
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// Dependencies retain W1 creation ordinals and independent journal versions.
func (h *Collaboration) checkpointPipelineRef(id string) checkpointReference {
	h.journal.mu.Lock()
	defer h.journal.mu.Unlock()
	for _, r := range h.journal.rows {
		if r.Kind == "profile" && r.ID == id {
			return checkpointReference{r.Kind, r.ID, r.Version}
		}
	}
	return checkpointReference{"profile", id, 1}
}
func (h *Collaboration) checkpointPipelineAssignment(w *collaborationWork, a *assignedAssignment, retired bool) (checkpointStateRecord, error) {
	row := a.row
	row.Retired, row.ContinuationBlocked, row.Unowned = retired, a.blocked, a.lease == nil
	if a.sourceAssignment != nil {
		v := *a.sourceAssignment
		v.Retired, v.ContinuationBlocked = retired, a.blocked
		return checkpointStateRecord{Kind: "assignment", ID: row.AssignmentID + "-" + strconv.FormatUint(row.Epoch, 10), Assignment: &v}, nil
	}
	v, err := checkpointProjectAssignment(h.journal.snapshot.Options.Content, w.row.WorkID, row, a.content)
	return checkpointStateRecord{Kind: "assignment", ID: row.AssignmentID + "-" + strconv.FormatUint(row.Epoch, 10), Assignment: &v}, err
}
func (h *Collaboration) checkpointPipelineEpochsLocked(plan *workEffectsPlan) error {
	seen := map[*collaborationWork]bool{}
	for _, change := range plan.changes {
		rows := []checkpointStateRecord{}
		if !seen[change.work] {
			owner := h.checkpointOwners.works[change.work]
			if owner.row.Work != nil {
				work := *owner.row.Work
				work.OwnerRevision = workOwnershipVersion(change.work) + 1
				owner.row.Work = &work
				rows = append(rows, owner.row)
				h.checkpointOwners.works[change.work] = owner
			}
			seen[change.work] = true
		}
		for _, a := range []*assignedAssignment{change.old, change.next} {
			if a == nil || a.row.AssignmentID == "" {
				continue
			}
			project := a
			if change.input.Kind == "continue" {
				copy := *a
				copy.content = change.input.Content
				copy.blocked = false
				project = &copy
			}
			row, err := h.checkpointPipelineAssignment(change.work, project, a == change.old && change.input.Kind != "continue")
			if err != nil {
				return err
			}
			rows = append(rows, row)
		}
		id, err := h.checkpointReserve("pipeline_epoch", 1, 1, uint64(len(rows)))
		if err != nil {
			return err
		}
		if err = h.checkpointCommitLocked(id, "pipeline_epoch", true, true, rows...); err != nil {
			return err
		}
	}
	for _, change := range plan.reconciliations {
		w := change.fence.work
		if seen[w] {
			continue
		}
		seen[w] = true
		owner := h.checkpointOwners.works[w]
		if owner.row.Work == nil {
			continue
		}
		work := *owner.row.Work
		work.OwnerRevision = workOwnershipVersion(w) + 1
		owner.row.Work = &work
		id, err := h.checkpointReserve("ownership_revision", 1, 1, 1)
		if err != nil {
			return err
		}
		if err = h.checkpointCommitLocked(id, "ownership_revision", true, true, owner.row); err != nil {
			return err
		}
		h.checkpointOwners.works[w] = owner
	}
	return nil
}

// Close uninvoked admission failures without spending held sibling budgets.
func (h *Collaboration) checkpointPipelineStartLocked(r *pipelineEvidence) bool {
	err := h.checkpointPipelineLocked()
	if h.journal != nil && h.checkpointOwners.failed {
		err = h.err
	}
	if err == nil {
		return true
	}
	unlock, _ := h.pipelineClaimResultLocked(r, err)
	unlock()
	h.checkpointFailLocked(err)
	return false
}
func (h *Collaboration) checkpointPipelineObserveLocked() {
	if err := h.checkpointPipelineLocked(); err != nil {
		h.checkpointFailLocked(err)
	}
}
func (h *Collaboration) checkpointPipelineLocked() error {
	if h.journal == nil || h.pipeline == nil || h.coordinator == nil {
		return nil
	}
	// Failed observations must not starve another admitted callback's return.
	for _, r := range h.coordinator.pipeline {
		if r.historical {
			continue
		}
		if h.checkpointOwners.failed && r.checkpoint == nil || r.checkpointDone {
			continue
		}
		if err := h.checkpointPipelineRowLocked(r); err != nil {
			h.checkpointFailLocked(err)
		}
	}
	if h.checkpointOwners.failed {
		return h.err
	}
	return nil
}
func (h *Collaboration) checkpointPipelineRowLocked(r *pipelineEvidence) error {
	v := checkpointProfileRecord{Kind: "pipeline_" + r.row.Kind, OriginalRevision: r.row.Revision, GraphRevision: 1, WorkID: r.row.WorkID, StageID: r.row.StageID, AssignmentID: r.row.AssignmentID, Epoch: r.row.Epoch, Phase: r.row.State, Consumed: r.row.Consumed, Selected: r.row.Selected, Error: checkpointClassifyError(r.row.Err)}
	if r.row.Kind == "transform" {
		v.Kind = "pipeline_input"
	}
	if v.Phase == "claimed" {
		v.Phase = "pending"
	}
	if v.Phase == "captured" {
		v.Phase = "committed"
	}
	for _, slot := range r.scope.slots {
		a := slot.assignment
		v.Scope = append(v.Scope, checkpointPipelineSlot{checkpointRecipient{a.row.Participant, a.row.AgentID, a.row.AssignmentID, slot.epoch}, slot.lease.revision, slot.grant})
	}
	for _, read := range r.scope.reads {
		v.SourceIDs = append(v.SourceIDs, h.checkpointPipelineRef(read.row.ID))
	}
	deps := r.dependencies
	if r.row.Dependency != nil {
		deps = append(append([]PipelineDependencyInput(nil), deps...), *r.row.Dependency)
	}
	for _, d := range deps {
		dep := checkpointPipelineDependency{WorkID: d.WorkID, StageID: d.StageID, EdgeID: d.EdgeID, AssignmentID: d.AssignmentID, AgentID: d.AgentID, TaskID: d.TaskID, OutputID: d.OutputID, EvidenceID: d.EvidenceID, Epoch: d.Epoch, GraphRevision: d.GraphRevision, OutputRevision: d.OutputRevision, EvidenceRevision: d.EvidenceRevision, State: string(d.State), HostAccepted: d.HostAccepted, PhysicallySettled: d.PhysicallySettled}
		dep.EvidenceVersion = h.checkpointPipelineRef(d.EvidenceID).Version
		if d.OutputID != "" {
			dep.OutputVersion = h.checkpointPipelineRef(d.OutputID).Version
		}
		v.Dependencies = append(v.Dependencies, dep)
	}
	var err error
	v.Value, err = checkpointProjectText(h.journal.snapshot.Options.Content, "reports", r.row.Value.Text, r.row.Value.Structured, r.row.Value.Kind != "", true)
	row := checkpointStateRecord{Kind: "profile", ID: r.row.ID, Profile: &v}
	if r.checkpoint != nil && reflect.DeepEqual(r.checkpoint.row, row) {
		return nil
	}
	id, claim := "", r.checkpoint == nil
	if claim {
		if err == nil && r.pending {
			err = h.checkpointLifetimeFits(row)
		}
		if err == nil {
			id, err = h.checkpointReserve("pipeline", 1, 1, 2)
		}
	} else {
		id = r.checkpoint.reservation
	}
	if err == nil {
		var assignment checkpointStateRecord
		assignment, err = h.checkpointPipelineAssignment(r.work, r.assignment, r.assignment.retired)
		if err == nil {
			err = h.checkpointCommitLocked(id, "pipeline", !r.pending, claim, assignment, row)
		}
	}
	if err != nil {
		if claim && id != "" {
			_ = h.journal.cancel(id)
		}
		// Admission proved this bounded before/after return fits. Retain its
		// exact identity, phase and causal prefix even when payload capture fails.
		if !claim && !r.pending && errors.Is(err, errCheckpointLimit) {
			v.Value, v.Error = checkpointOmission("reports", r.row.Value.Kind != "", true, false), checkpointClassifyError(err)
			if fallback := h.checkpointCommitLocked(id, "pipeline", true, false, row); fallback == nil {
				r.checkpoint, r.checkpointDone = &checkpointStateOwner{id, row}, true
			}
		}
		return err
	}
	r.checkpoint = &checkpointStateOwner{id, row}
	return nil
}

func checkpointPipelineSameClaim(a, b *checkpointReference) bool { return reflect.DeepEqual(a, b) }

// Native observations retain the original transform guard, including after retire.
func checkpointPipelineNative(v *checkpointNativeRecord, previous []checkpointJournalRecord) bool {
	if v.PipelineClaim == nil {
		return true
	}
	ref := *v.PipelineClaim
	if !checkpointRecordReferenceValid(ref) || ref.Kind != "profile" {
		return false
	}
	var claim *checkpointProfileRecord
	for _, r := range previous {
		for _, c := range r.Changes {
			if c.After != nil && c.After.Kind == ref.Kind && c.After.ID == ref.ID && c.After.Version == ref.Version {
				claim = c.After.Profile
			}
		}
	}
	if claim == nil || claim.Kind != "pipeline_input" || claim.Phase != "committed" || claim.Error != (checkpointSafeError{Category: "none"}) || claim.OriginalRevision == 0 || claim.WorkID != v.Physical.WorkID || claim.AssignmentID != v.Physical.AssignmentID || claim.Epoch != v.Physical.Epoch {
		return false
	}
	if v.Phase == "intent" {
		// New submissions require every frozen generation and grant to remain active.
		for _, slot := range claim.Scope {
			var assignment *checkpointAssignmentRecord
			var grant *checkpointGrantRecord
			for _, r := range previous {
				for _, c := range r.Changes {
					if c.After == nil {
						continue
					}
					if a := c.After.Assignment; a != nil && a.WorkID == claim.WorkID && a.AssignmentID == slot.Recipient.AssignmentID && a.Epoch == slot.Recipient.Epoch {
						assignment = a
					}
					if g := c.After.Grant; g != nil && g.Kind == "operation" && g.AgentID == slot.Recipient.AgentID {
						grant = g
					}
				}
			}
			if assignment == nil || assignment.Retired || assignment.ContinuationBlocked || slot.Recipient.AssignmentID == claim.AssignmentID && slot.Recipient.Epoch == claim.Epoch && (assignment.Unowned || assignment.Participant != v.Physical.Participant || assignment.AgentID != v.Physical.AgentID) || grant == nil || grant.State != "active" || !slices.Contains(grant.Operations, "work") || grant.LeaseRevision != slot.LeaseRevision || grant.GrantRevision != slot.GrantRevision {
				return false
			}
		}
	}
	for _, slot := range claim.Scope {
		if slot.Recipient.AssignmentID == claim.AssignmentID && slot.Recipient.Epoch == claim.Epoch {
			return slot.Recipient.AgentID == v.Physical.AgentID && slot.Recipient.Participant == v.Physical.Participant
		}
	}
	return false
}
func checkpointPipelineProfileValid(v *checkpointProfileRecord, max uint64) bool {
	if v.OriginalRevision == 0 {
		return v.GraphRevision == 0 && len(v.Scope) == 0
	}
	if !strings.HasPrefix(v.Kind, "pipeline_") || v.GraphRevision != 1 || v.WorkID == "" || v.StageID == "" || v.AssignmentID == "" || v.Epoch == 0 || uint64(len(v.Scope)) > max {
		return false
	}
	own := false
	seen := map[checkpointRecipient]bool{}
	for _, slot := range v.Scope {
		if !checkpointRecipientValid(slot.Recipient) || slot.Recipient.AssignmentID == "" || slot.LeaseRevision == 0 || slot.GrantRevision == 0 || seen[slot.Recipient] {
			return false
		}
		seen[slot.Recipient] = true
		own = own || slot.Recipient.AssignmentID == v.AssignmentID && slot.Recipient.Epoch == v.Epoch
	}
	return v.Kind != "pipeline_input" || v.Phase == "rejected" || own
}
func checkpointPipelineProfileGraph(v *checkpointProfileRecord, x *checkpointIdentityIndex) bool {
	inScope := func(assignment string, epoch uint64) bool {
		return slices.ContainsFunc(v.Scope, func(s checkpointPipelineSlot) bool {
			return s.Recipient.AssignmentID == assignment && s.Recipient.Epoch == epoch
		})
	}
	var recipe *checkpointPipelineRecipe
	if v.OriginalRevision != 0 {
		policy := x.records[[2]string{"policy", "owner-configuration"}]
		if policy.Policy == nil || policy.Policy.Configuration == nil || policy.Policy.Configuration.Recipes == nil {
			return false
		}
		recipe = policy.Policy.Configuration.Recipes.Pipeline
		if recipe == nil || !x.stage(v.WorkID, v.AssignmentID, v.Epoch, v.StageID) {
			return false
		}
		if !slices.ContainsFunc(recipe.Stages, func(s checkpointRecipeStage) bool { return s.ID == v.StageID }) {
			return false
		}
		for _, ref := range v.SourceIDs {
			read, ok := x.versioned(ref)
			if !ok || read.Profile == nil || read.Profile.WorkID != v.WorkID || read.Profile.OriginalRevision == 0 || read.Profile.OriginalRevision >= v.OriginalRevision || !inScope(read.Profile.AssignmentID, read.Profile.Epoch) {
				return false
			}
		}
		for _, slot := range v.Scope {
			p, ok := x.participants[[2]string{slot.Recipient.Participant, slot.Recipient.AgentID}]
			bound := false
			match := func(row checkpointStateRecord) {
				if g := row.Grant; g != nil && g.Kind == "operation" && g.AgentID == slot.Recipient.AgentID && g.Participant == slot.Recipient.Participant && g.LeaseRevision == slot.LeaseRevision && g.GrantRevision == slot.GrantRevision && g.State == "active" && slices.Contains(g.Operations, "work") {
					bound = true
				}
			}
			for _, row := range x.records {
				match(row)
			}
			for _, row := range x.history {
				match(row)
			}
			if !bound || !x.historical && (!ok || p.LeaseRevision != slot.LeaseRevision) || !x.recipient(v.WorkID, slot.Recipient) {
				return false
			}
		}
		for direction, edges := range [][]string{v.Consumed, v.Selected} {
			for _, edge := range edges {
				if !slices.ContainsFunc(recipe.Edges, func(e PipelineEdge) bool {
					return e.ID == edge && (direction == 0 && e.To == v.StageID || direction == 1 && e.From == v.StageID)
				}) {
					return false
				}
			}
		}
	}
	for _, dep := range v.Dependencies {
		a, ok := x.assignments[checkpointAssignmentKey{dep.WorkID, dep.AssignmentID, dep.Epoch}]
		ev, ov := dep.EvidenceRevision, dep.OutputRevision
		if v.OriginalRevision != 0 {
			ev, ov = dep.EvidenceVersion, dep.OutputVersion
		}
		e, found := x.versioned(checkpointReference{"profile", dep.EvidenceID, ev})
		if !ok || dep.WorkID != v.WorkID || !x.stage(dep.WorkID, dep.AssignmentID, dep.Epoch, dep.StageID) || dep.AgentID != "" && a.AgentID != dep.AgentID || dep.TaskID != "" && !x.task(dep.WorkID, checkpointRecipient{a.Participant, a.AgentID, a.AssignmentID, a.Epoch}, dep.TaskID) || !found || e.Profile == nil || e.Profile.WorkID != dep.WorkID || e.Profile.StageID != dep.StageID || e.Profile.AssignmentID != dep.AssignmentID || e.Profile.Epoch != dep.Epoch || e.Profile.Phase != "committed" || !checkpointOneOf(e.Profile.Kind, "pipeline_acceptance", "pipeline_branch", "pipeline_seal", "pipeline_skipped", "pipeline_terminal") {
			return false
		}
		if recipe != nil {
			if checkpointOneOf(v.Kind, "pipeline_input", "pipeline_join") && !inScope(dep.AssignmentID, dep.Epoch) {
				return false
			}
			if dep.GraphRevision != v.GraphRevision || e.Profile.OriginalRevision != dep.EvidenceRevision || dep.EvidenceRevision > v.OriginalRevision || dep.OutputRevision > v.OriginalRevision || dep.EvidenceRevision == v.OriginalRevision && !checkpointOneOf(v.Kind, "pipeline_acceptance", "pipeline_skipped", "pipeline_terminal") {
				return false
			}
			// Certificate decisions are immutable; physical settlement can advance.
			consistent := slices.ContainsFunc(e.Profile.Dependencies, func(d checkpointPipelineDependency) bool {
				return d.EvidenceID == dep.EvidenceID && d.State == dep.State && d.HostAccepted == dep.HostAccepted && d.AgentID == dep.AgentID && d.TaskID == dep.TaskID && d.OutputID == dep.OutputID && d.OutputRevision == dep.OutputRevision && d.OutputVersion == dep.OutputVersion
			})
			if checkpointOneOf(e.Profile.Kind, "pipeline_branch", "pipeline_skipped") && dep.EdgeID != "" {
				consistent = dep.EdgeID != "" && !slices.Contains(e.Profile.Selected, dep.EdgeID) && dep.State == "skipped" && !dep.HostAccepted && dep.PhysicallySettled && dep.AgentID == "" && dep.TaskID == "" && dep.OutputID == "" && dep.OutputRevision == 0 && dep.OutputVersion == 0
			}
			if !consistent {
				return false
			}
			if dep.EdgeID != "" {
				if !slices.ContainsFunc(recipe.Edges, func(d PipelineEdge) bool { return d.ID == dep.EdgeID && d.From == dep.StageID && d.To == v.StageID }) {
					return false
				}
			} else if dep.StageID != v.StageID {
				return false
			}
		}
		if dep.OutputID != "" {
			output, exists := x.versioned(checkpointReference{"profile", dep.OutputID, ov})
			if !exists || output.Profile == nil || output.Profile.Kind != "pipeline_output" || output.Profile.WorkID != dep.WorkID || output.Profile.StageID != dep.StageID || output.Profile.AssignmentID != dep.AssignmentID || output.Profile.Epoch != dep.Epoch || recipe != nil && output.Profile.OriginalRevision != dep.OutputRevision {
				return false
			}
		}
	}
	return true
}
