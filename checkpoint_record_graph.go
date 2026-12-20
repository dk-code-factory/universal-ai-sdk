package agents

import (
	"encoding/json"
	"reflect"
	"slices"
)

// Typed keys keep caller fields separate; a cut is simultaneous and historical callers retain its original index.
type checkpointAssignmentKey struct {
	Work, Assignment string
	Epoch            uint64
}
type checkpointTaskBinding struct {
	Work string
	checkpointRecipient
}
type checkpointRequestIdentity struct{ Work, Root, Parent string }

// Graph lookups retain only the scalar fields they use. Complete detached
// records stay in the records map without another large copy in each index.
type checkpointWorkIdentity struct {
	Mode              string
	OwnerRevision     uint64
	Deadline          checkpointTimestamp
	MaxNativeAttempts uint64
	MaxRepairsPerRoot uint64
}
type checkpointAssignmentIdentity struct {
	WorkID, AssignmentID, Participant, AgentID, PipelineStageID string
	Epoch                                                       uint64
	Supervisor, Unowned, Retired                                bool
}
type checkpointIdentityIndex struct {
	history         map[checkpointReference]checkpointStateRecord
	historical      bool
	validationBytes uint64
	records         map[[2]string]checkpointStateRecord
	participants    map[[2]string]checkpointParticipantRecord
	aliases         map[string]bool
	works           map[string]checkpointWorkIdentity
	assignments     map[checkpointAssignmentKey]checkpointAssignmentIdentity
	proposals       map[string]checkpointProposalRecord
	decisions       map[string]checkpointDecisionRecord
	requests        map[string]checkpointRequestIdentity
	replacements    map[string]checkpointReplacementRecord
	groups          map[string]checkpointGroupRecord
	groupMembers    map[[2]string]bool
	instances       map[string]checkpointParticipantRecord
	tasks           map[string]checkpointTaskBinding
}

// Cut/history validation foundation; no decoder, append engine or complete-owner capture certification.
type checkpointValidatedCut struct {
	rows  map[checkpointReference]checkpointStateRecord
	bytes map[checkpointReference]uint64
}

func checkpointSameRecord(a, b checkpointStateRecord) bool { return a == b || reflect.DeepEqual(a, b) }

func checkpointBuildIdentityIndex(rows []checkpointStateRecord, content checkpointContentConfiguration, limits checkpointReadLimits, trusted ...checkpointValidatedCut) (*checkpointIdentityIndex, error) {
	limits, err := limits.normalized()
	if err != nil {
		return nil, err
	}
	if uint64(len(rows)) > limits.MaxRecords {
		return nil, checkpointFailure(errCheckpointLimit, "graph_records", nil)
	}
	x := &checkpointIdentityIndex{records: map[[2]string]checkpointStateRecord{}, participants: map[[2]string]checkpointParticipantRecord{}, aliases: map[string]bool{}, works: map[string]checkpointWorkIdentity{}, assignments: map[checkpointAssignmentKey]checkpointAssignmentIdentity{}, proposals: map[string]checkpointProposalRecord{}, decisions: map[string]checkpointDecisionRecord{}, requests: map[string]checkpointRequestIdentity{}, replacements: map[string]checkpointReplacementRecord{}, groups: map[string]checkpointGroupRecord{}, tasks: map[string]checkpointTaskBinding{}, groupMembers: map[[2]string]bool{}, instances: map[string]checkpointParticipantRecord{}}
	type identity struct {
		kind, a, b, c string
		epoch         uint64
	}
	seen, agents, current := map[identity]bool{}, map[string]bool{}, map[string]bool{}
	supervisors := 0
	var bytes uint64
	for _, r := range rows {
		known := false
		if len(trusted) > 0 {
			old, ok := trusted[0].rows[checkpointReference{r.Kind, r.ID, r.Version}]
			known = ok && checkpointSameRecord(old, r)
		}
		if !known {
			if err := checkpointValidateStateRecord(r, content, limits); err != nil {
				return nil, err
			}
		}
		// Bound closed record storage, nested collections and identifiers before retaining the cut copy.
		var size uint64
		if known {
			size = trusted[0].bytes[checkpointReference{r.Kind, r.ID, r.Version}]
		}
		if size == 0 {
			size, err = checkpointGraphRecordBytes(r)
		}
		if err != nil || size > uint64(limits.MaxBytes)-bytes || size > limits.MaxValidationBytes-bytes {
			return nil, checkpointFailure(errCheckpointLimit, "graph_bytes", nil)
		}
		bytes += size
		if !known {
			copy, err := checkpointCopyData(r, uint64(limits.MaxBytes))
			if err != nil {
				return nil, err
			}
			r = copy
		}
		key := [2]string{r.Kind, r.ID}
		if _, exists := x.records[key]; exists {
			return nil, checkpointFailure(errCheckpointInvalid, "graph_identity", nil)
		}
		x.records[key] = r
		natural := identity{kind: r.Kind, a: r.ID}
		checkNatural := true
		switch r.Kind {
		case "participant":
			v := *r.Participant
			if v.Current && v.Role == "supervisor" {
				supervisors++
				if supervisors > 1 {
					return nil, checkpointFailure(errCheckpointInvalid, "graph_supervisor_roles", nil)
				}
			}
			natural.a, natural.b = v.Participant, v.AgentID
			if agents[v.AgentID] || v.Current && current[v.Participant] {
				return nil, checkpointFailure(errCheckpointInvalid, "graph_participant_identity", nil)
			}
			agents[v.AgentID], current[v.Participant] = true, current[v.Participant] || v.Current
			x.participants[[2]string{v.Participant, v.AgentID}], x.aliases[v.Participant] = v, true
			x.instances[v.AgentID] = v
		case "work":
			checkNatural = false
			v := r.Work
			if _, exists := x.works[v.WorkID]; exists {
				return nil, checkpointFailure(errCheckpointInvalid, "graph_owner_identity", nil)
			}
			x.works[v.WorkID] = checkpointWorkIdentity{
				Mode: v.Mode, OwnerRevision: v.OwnerRevision, Deadline: v.Deadline,
				MaxNativeAttempts: v.MaxNativeAttempts, MaxRepairsPerRoot: v.MaxRepairsPerRoot,
			}
		case "assignment":
			checkNatural = false
			v := r.Assignment
			key := checkpointAssignmentKey{v.WorkID, v.AssignmentID, v.Epoch}
			if _, exists := x.assignments[key]; exists {
				return nil, checkpointFailure(errCheckpointInvalid, "graph_owner_identity", nil)
			}
			x.assignments[key] = checkpointAssignmentIdentity{
				WorkID: v.WorkID, AssignmentID: v.AssignmentID, Participant: v.Participant, AgentID: v.AgentID,
				PipelineStageID: v.PipelineStageID, Epoch: v.Epoch, Supervisor: v.Supervisor, Unowned: v.Unowned, Retired: v.Retired,
			}
		case "proposal":
			natural.a = r.Proposal.ProposalID
			x.proposals[natural.a] = *r.Proposal
		case "decision":
			v := *r.Decision
			if v.DecisionID == "" {
				natural.a, natural.b = v.RequestID, v.Owner
			} else {
				natural.a = v.DecisionID
				x.decisions[v.DecisionID] = v
			}
			request := checkpointRequestIdentity{v.WorkID, v.RootID, v.ParentID}
			if prior, exists := x.requests[v.RequestID]; exists && prior != request {
				return nil, checkpointFailure(errCheckpointInvalid, "graph_request_identity", nil)
			}
			x.requests[v.RequestID] = request
		case "profile":
			if v := r.Profile; v.OriginalRevision != 0 {
				natural.a, natural.epoch = v.WorkID, v.OriginalRevision
			}
		case "metadata":
			natural.a = r.Metadata.Participant
		case "group":
			natural.a = r.Group.Name
			x.groups[natural.a] = *r.Group
			for _, alias := range r.Group.Participants {
				x.groupMembers[[2]string{r.Group.Name, alias}] = true
			}
		case "grant":
			natural.a, natural.b = r.Grant.Kind, r.Grant.RequestID
			if r.Grant.ID != "" {
				natural.b = r.Grant.ID
			}
		case "dependency":
			natural.a, natural.b = r.Dependency.Dependent, r.Dependency.Prerequisite
		case "timer":
			v := r.Timer
			natural.a, natural.b, natural.c, natural.epoch = v.WorkID, v.AgentID, v.AssignmentID, v.Epoch
		case "limit":
			v := r.Limit
			natural.a, natural.b, natural.c = v.WorkID, v.RootID, v.Scope+":"+v.Kind // closed enums
		case "money":
			natural.a = r.Money.TaskID
		case "allowance":
			natural.a, natural.b, natural.c = r.Allowance.RunID, r.Allowance.Agent, r.Allowance.Scope
		case "replacement":
			v := *r.Replacement
			natural.a = v.OriginalRequestID
			if _, exists := x.replacements[v.RequestID]; exists {
				return nil, checkpointFailure(errCheckpointInvalid, "graph_replacement_identity", nil)
			}
			x.replacements[v.RequestID] = v
		case "lifecycle", "genesis":
			natural.a = ""
		case "delivery", "report", "status", "physical", "fence", "effect", "policy":
			// Their natural keys are exactly the record keys checked above.
			checkNatural = false
		}
		if checkNatural {
			if seen[natural] {
				return nil, checkpointFailure(errCheckpointInvalid, "graph_owner_identity", nil)
			}
			seen[natural] = true
		}
		var task string
		var binding checkpointTaskBinding
		if v := r.Assignment; v != nil && v.TaskID != "" {
			task, binding = v.TaskID, checkpointTaskBinding{v.WorkID, checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}}
		}
		if v := r.Physical; v != nil && v.Kind == "native" && v.TaskID != "" {
			task, binding = v.TaskID, checkpointTaskBinding{v.WorkID, checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}}
		}
		if task != "" {
			if previous, exists := x.tasks[task]; exists && previous != binding {
				return nil, checkpointFailure(errCheckpointInvalid, "graph_task_identity", nil)
			}
			x.tasks[task] = binding
		}
	}
	x.validationBytes = bytes
	if err := checkpointLifetimeCut(x); err != nil {
		return nil, err
	}
	return x, nil
}
func (x *checkpointIdentityIndex) versioned(ref checkpointReference) (checkpointStateRecord, bool) {
	r, ok := x.records[[2]string{ref.Kind, ref.ID}]
	if !ok || r.Version != ref.Version {
		r, ok = x.history[ref]
		ok = ok && x.historical
	}
	return r, ok && checkpointRecordReferenceValid(ref)
}
func (x *checkpointIdentityIndex) reference(ref checkpointReference) bool {
	_, ok := x.versioned(ref)
	return ok
}

func (x *checkpointIdentityIndex) work(id string) bool { _, ok := x.works[id]; return ok }
func (x *checkpointIdentityIndex) recipient(work string, p checkpointRecipient) bool {
	// An exact unchanged row already proved this recipient at its original cut.
	// New or changed rows must still resolve against the current membership.
	if _, ok := x.participants[[2]string{p.Participant, p.AgentID}]; !ok && !x.historical {
		return false
	}
	if p.AssignmentID == "" {
		return p.Epoch == 0
	}
	a, ok := x.assignments[checkpointAssignmentKey{work, p.AssignmentID, p.Epoch}]
	return ok && !a.Unowned && a.Participant == p.Participant && a.AgentID == p.AgentID
}
func (x *checkpointIdentityIndex) task(work string, p checkpointRecipient, task string) bool {
	return task == "" || x.tasks[task] == (checkpointTaskBinding{work, p})
}
func (x *checkpointIdentityIndex) stage(work, assignment string, epoch uint64, stage string) bool {
	return stage != "" && x.assignments[checkpointAssignmentKey{work, assignment, epoch}].PipelineStageID == stage
}
func (x *checkpointIdentityIndex) requestRoot(work, root string) bool {
	return root != "" && x.requests[root] == (checkpointRequestIdentity{Work: work, Root: root})
}

// Use individually validated records and their original-cut index, never a replacement's current agent or epoch.
func checkpointValidateRecordGraph(r checkpointStateRecord, x *checkpointIdentityIndex) error {
	valid := true
	bound := func(work, alias, agent, assignment string, epoch uint64, task string) bool {
		p := checkpointRecipient{alias, agent, assignment, epoch}
		return x.work(work) && x.recipient(work, p) && x.task(work, p, task)
	}
	switch r.Kind {
	case "participant":
		v := r.Participant
		if v.Ancestry == "recorded" && v.Depth > 0 {
			source, found := x.instances[v.SourceAgentID]
			root, rootFound := x.instances[v.RootAgentID]
			valid = found && rootFound && source.Depth < ^uint64(0) && source.Depth+1 == v.Depth && root.Depth == 0 && (source.Depth == 0 && source.AgentID == v.RootAgentID || source.RootAgentID == v.RootAgentID)
		}
	case "assignment":
		v := r.Assignment
		valid = x.work(v.WorkID) && (v.Unowned || x.recipient(v.WorkID, checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}))
		for _, alias := range v.Candidates {
			valid = valid && (x.historical || x.aliases[alias])
		}
		if v.PipelineStageID != "" {
			valid = valid && x.works[v.WorkID].Mode == "pipeline"
		}
	case "proposal":
		v := r.Proposal
		valid = bound(v.WorkID, v.Participant, v.AgentID, v.AssignmentID, v.Epoch, v.TaskID)
		_, found := x.groups[v.Group]
		valid = valid && (v.Group == "" || found)
		seen := map[checkpointRecipient]bool{}
		for _, p := range v.Candidates {
			valid = valid && !seen[p] && x.recipient(v.WorkID, p)
			seen[p] = true
			// Unchanged proposals retain the membership validated at admission.
			if v.Group != "" && !x.historical {
				valid = valid && x.groupMembers[[2]string{v.Group, p.Participant}]
			}
			if v.PipelineTargetStageID != "" {
				valid = valid && x.works[v.WorkID].Mode == "pipeline" && x.stage(v.WorkID, p.AssignmentID, p.Epoch, v.PipelineTargetStageID)
			}
		}
		valid = valid && (v.PipelineTargetStageID == "" || len(v.Candidates) > 0)
	case "decision":
		v := r.Decision
		parent := x.requests[v.ParentID]
		valid = (v.WorkID == "" || x.work(v.WorkID)) && x.requestRoot(v.WorkID, v.RootID) && (v.ParentID == "" && v.RequestID == v.RootID || v.ParentID != "" && v.ParentID != v.RequestID && parent.Work == v.WorkID && parent.Root == v.RootID)
		replacement, replacing := x.replacements[v.RequestID]
		if v.Owner == "coordinator" && (v.Kind == "replace" || replacing && v.WorkID == "") {
			valid = valid && replacing && v.WorkID == "" && v.RootID == replacement.RequestID && v.ParentID == "" && v.ProposalID == replacement.OriginalRequestID && v.Expected == replacement.Revision && len(v.Recipients) == 0 && len(v.EffectIDs) == 0
		} else if v.ProposalID != "" || v.Applied && checkpointOneOf(v.Kind, "accept", "approve", "redirect", "revise", "request_repair") {
			p, ok := x.proposals[v.ProposalID]
			valid = valid && ok && p.WorkID == v.WorkID
			if v.Applied && checkpointOneOf(v.Kind, "accept", "approve") {
				valid = valid && slices.Equal(v.Recipients, p.Candidates)
			}
		}
		seen := map[checkpointRecipient]bool{}
		for _, p := range v.Recipients {
			valid = valid && !seen[p] && x.recipient(v.WorkID, p)
			seen[p] = true
			if proposal, ok := x.proposals[v.ProposalID]; ok && proposal.PipelineTargetStageID != "" && !(v.Owner == "coordinator" && v.Applied && checkpointOneOf(v.Kind, "revise", "request_repair") && p == (checkpointRecipient{proposal.Participant, proposal.AgentID, proposal.AssignmentID, proposal.Epoch})) {
				valid = valid && x.stage(v.WorkID, p.AssignmentID, p.Epoch, proposal.PipelineTargetStageID)
			}
		}
		for _, ref := range v.EffectIDs {
			valid = valid && x.reference(ref)
		}
	case "delivery":
		v := r.Delivery
		d, exists := x.decisions[v.DecisionID]
		authorized := d.Owner == "peer" && v.Purpose == "" && checkpointOneOf(d.Kind, "approve", "redirect") || d.Owner == "coordinator" && (v.Purpose == "" && checkpointOneOf(d.Kind, "accept", "redirect") || v.Purpose == "repair" && v.Recipient == v.Sender && checkpointOneOf(d.Kind, "revise", "request_repair"))
		valid = v.ProposalID != "" && x.work(v.WorkID) && x.recipient(v.WorkID, v.Sender) && x.recipient(v.WorkID, v.Recipient) && x.task(v.WorkID, v.Sender, v.SenderTaskID) && x.task(v.WorkID, v.Recipient, v.TaskID) && exists && authorized && d.Applied && checkpointOneOf(d.State, "applied", "approved", d.Kind) && d.WorkID == v.WorkID && d.ProposalID == v.ProposalID && (v.RequestID == "" || d.RequestID == v.RequestID) && slices.Contains(d.Recipients, v.Recipient)
		if v.ObligationID != "" {
			p, ok := x.records[[2]string{"physical", v.ObligationID}]
			valid = valid && ok && p.Physical.WorkID == v.WorkID && (checkpointRecipient{p.Physical.Participant, p.Physical.AgentID, p.Physical.AssignmentID, p.Physical.Epoch}) == v.Recipient && p.Physical.TaskID == v.TaskID
		}
		if v.ProposalID != "" {
			p, ok := x.proposals[v.ProposalID]
			valid = valid && ok && p.WorkID == v.WorkID && v.Sender == (checkpointRecipient{p.Participant, p.AgentID, p.AssignmentID, p.Epoch}) && v.SenderTaskID == p.TaskID
		}
	case "metadata":
		valid = x.aliases[r.Metadata.Participant]
	case "group":
		for _, alias := range r.Group.Participants {
			valid = valid && x.aliases[alias]
		}
	case "grant":
		v := r.Grant
		valid = x.work(v.WorkID) && x.recipient(v.WorkID, checkpointRecipient{Participant: v.Participant, AgentID: v.AgentID})
		if v.Kind == "operation" && v.ID != "" {
			_, valid = x.participants[[2]string{v.Participant, v.AgentID}]
			valid = valid && v.WorkID == "" && v.RequestID == ""
		}
	case "report":
		v := r.Report
		valid = x.work(v.WorkID)
		if v.AssignmentID != "" {
			a, ok := x.assignments[checkpointAssignmentKey{v.WorkID, v.AssignmentID, v.Epoch}]
			alias := v.Participant
			if v.Host {
				alias = a.Participant
			}
			valid = valid && ok && a.Supervisor == v.Supervisor && bound(v.WorkID, alias, v.AgentID, v.AssignmentID, v.Epoch, v.TaskID)
		} else if !v.Host {
			valid = valid && bound(v.WorkID, v.Participant, v.AgentID, "", 0, v.TaskID)
		}
	case "status":
		v := r.Status
		report, ok := x.records[[2]string{"report", v.ReportID}]
		valid = x.work(v.WorkID) && ok && report.Report.WorkID == v.WorkID
		if v.StageID != "" {
			valid = valid && report.Report.AssignmentID == v.AssignmentID && report.Report.Epoch == v.Epoch && x.stage(v.WorkID, v.AssignmentID, v.Epoch, v.StageID) && x.pipelineOutput(v.WorkID, v.OutputID, v.AssignmentID, v.Epoch)
		}
	case "physical":
		v := r.Physical
		valid = v.WorkID == "" || x.work(v.WorkID)
		if v.Participant != "" {
			valid = valid && x.recipient(v.WorkID, checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch})
		}
	case "effect":
		v := r.Effect
		valid = bound(v.WorkID, v.Participant, v.AgentID, v.AssignmentID, v.Epoch, v.TaskID)
	case "fence":
		v := r.Fence
		p := checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}
		valid = x.work(v.WorkID) && x.recipient(v.WorkID, p)
		for _, id := range v.TaskIDs {
			valid = valid && x.task(v.WorkID, p, id)
		}
		for _, id := range v.EffectIDs {
			e, ok := x.records[[2]string{"effect", id}]
			valid = valid && ok && e.Effect.WorkID == v.WorkID && (checkpointRecipient{e.Effect.Participant, e.Effect.AgentID, e.Effect.AssignmentID, e.Effect.Epoch}) == p
		}
		for _, id := range v.ObligationIDs {
			e, ok := x.records[[2]string{"physical", id}]
			valid = valid && ok && e.Physical.WorkID == v.WorkID && e.Physical.AssignmentID == v.AssignmentID && e.Physical.Epoch == v.Epoch
		}
	case "dependency":
		valid = x.work(r.Dependency.Dependent) && x.work(r.Dependency.Prerequisite)
	case "timer":
		v := r.Timer
		valid = bound(v.WorkID, v.Participant, v.AgentID, v.AssignmentID, v.Epoch, "")
		for i, ids := range [][]string{v.PingIDs, v.EscalationIDs} {
			for _, id := range ids {
				e, ok := x.records[[2]string{"physical", id}]
				valid = valid && ok && e.Physical.WorkID == v.WorkID && e.Physical.Participant == v.Participant && e.Physical.AgentID == v.AgentID && e.Physical.AssignmentID == v.AssignmentID && e.Physical.Epoch == v.Epoch && e.Physical.Owner == "liveness" && e.Physical.Kind == []string{"ping", "handler"}[i] && e.Physical.Generation > 0 && (e.Physical.Generation == v.Generation || e.Physical.Generation < v.Generation && !e.Physical.Returned && !e.Physical.Settled && (i == 0 && v.Physical && e.Physical.Accepted || i == 1))
			}
		}
	case "limit":
		v := r.Limit
		valid = (v.WorkID == "" || x.work(v.WorkID)) && (v.Scope != "work" || v.WorkID != "") && (v.Scope != "repair_root" || x.requestRoot(v.WorkID, v.RootID))
		if v.Lifetime != nil {
			for _, w := range v.Lifetime.Work {
				owner, ok := x.works[w.WorkID]
				valid = valid && ok && owner.Deadline == w.Deadline && owner.MaxNativeAttempts == w.Effective.MaxNativeAttempts && owner.MaxRepairsPerRoot == w.Effective.MaxRepairsPerRoot
			}
		}
		for _, id := range v.ClaimIDs {
			e, ok := x.records[[2]string{"physical", id}]
			valid = valid && ok && (v.WorkID == "" || e.Physical.WorkID == v.WorkID)
		}
	case "money":
		v := r.Money
		if v.WorkID != "" {
			valid = bound(v.WorkID, v.Participant, v.AgentID, v.AssignmentID, v.Epoch, v.TaskID)
		}
	case "policy":
		v := r.Policy
		valid = (v.WorkID == "" || x.work(v.WorkID)) && (v.Participant == "" || x.aliases[v.Participant])
		if v.AgentID != "" {
			valid = valid && x.recipient(v.WorkID, checkpointRecipient{Participant: v.Participant, AgentID: v.AgentID})
		}
		for _, alias := range v.Aliases {
			valid = valid && x.aliases[alias]
		}
		for _, group := range v.Groups {
			_, ok := x.groups[group]
			valid = valid && ok
		}
	case "profile":
		v := r.Profile
		valid = v.WorkID == "" || x.work(v.WorkID)
		if v.AssignmentID != "" {
			valid = valid && x.stage(v.WorkID, v.AssignmentID, v.Epoch, v.StageID)
		}
		for _, ref := range v.SourceIDs {
			valid = valid && x.reference(ref)
		}
		valid = valid && checkpointPipelineProfileGraph(v, x)

	case "genesis":
		for _, ref := range r.Genesis.RequiredPolicies {
			valid = valid && x.reference(ref)
		}
	case "replacement":
		v := r.Replacement
		_, source := x.participants[[2]string{v.Participant, v.SourceAgentID}]
		valid = source
		if v.Applied {
			_, candidate := x.participants[[2]string{v.Participant, v.CandidateAgentID}]
			d, decision := x.decisions[v.DecisionID]
			valid = valid && candidate && decision && d.Owner == "coordinator" && d.Kind == "replace" && d.Applied && d.WorkID == "" && d.RequestID == v.RequestID && d.ProposalID == v.OriginalRequestID && d.Expected == v.Revision
		}
		// A committed replacement retains the read set from before ownership advanced.
		for _, ref := range v.Assignments {
			a, ok := x.assignments[checkpointAssignmentKey{ref.WorkID, ref.AssignmentID, ref.Epoch}]
			valid = valid && ok && a.Participant == v.Participant && a.AgentID == v.SourceAgentID && ref.Revision <= x.works[ref.WorkID].OwnerRevision
		}
	}
	if !valid {
		return checkpointFailure(errCheckpointInvalid, "graph_reference", nil)
	}
	return nil
}
func (x *checkpointIdentityIndex) pipelineOutput(work, id, assignment string, epoch uint64) bool {
	r, ok := x.records[[2]string{"profile", id}]
	return ok && r.Profile.Kind == "pipeline_output" && r.Profile.WorkID == work && r.Profile.AssignmentID == assignment && r.Profile.Epoch == epoch
}
func checkpointValidateRecordCut(rows []checkpointStateRecord, content checkpointContentConfiguration, limits checkpointReadLimits) error {
	return checkpointValidateRecordCutHistory(rows, content, limits, nil)
}

// History contains only detached rows validated at their prior admission cuts.
func checkpointValidateRecordCutHistory(rows []checkpointStateRecord, content checkpointContentConfiguration, limits checkpointReadLimits, history map[checkpointReference]checkpointStateRecord, nativePrefix ...checkpointJournalRecord) error {
	return checkpointValidateRecordCutCached(rows, content, limits, checkpointValidatedCut{rows: history}, nativePrefix...)
}
func checkpointValidateRecordCutCached(rows []checkpointStateRecord, content checkpointContentConfiguration, limits checkpointReadLimits, trusted checkpointValidatedCut, nativePrefix ...checkpointJournalRecord) error {
	history := trusted.rows
	x, err := checkpointBuildIdentityIndex(rows, content, limits, trusted)
	if err != nil {
		return err
	}
	x.history = history
	// Original proposal and ownership evidence can cite a task whose ordinary
	// assignment row has already moved to another native attempt.
	// Charge each map entry before retaining it; baseline cuts keep their limits.
	if slices.ContainsFunc(rows, checkpointOwnsTaskHistory) {
		limits, _ = limits.normalized() // The same limits already passed index admission.
		addTask := func(task string, binding checkpointTaskBinding) error {
			old, known := x.tasks[task]
			if known && old != binding {
				return checkpointFailure(errCheckpointInvalid, "graph_task_identity", nil)
			}
			if !known {
				cost := uint64(256 + len(task) + len(binding.Work) + len(binding.Participant) + len(binding.AgentID) + len(binding.AssignmentID))
				if uint64(len(x.tasks)) >= limits.MaxRecords || cost > limits.MaxValidationBytes-x.validationBytes {
					return checkpointFailure(errCheckpointLimit, "graph_history_tasks", nil)
				}
				x.validationBytes += cost
				x.tasks[task] = binding
			}
			return nil
		}
		for _, prior := range history {
			if a := prior.Assignment; a != nil && a.TaskID != "" {
				if err := addTask(a.TaskID, checkpointTaskBinding{a.WorkID, checkpointRecipient{a.Participant, a.AgentID, a.AssignmentID, a.Epoch}}); err != nil {
					return err
				}
			}
		}
		// Only validated native acceptance, never a fence or dispatch permit,
		// certifies intermediate tasks that have no assignment-row projection.
		for _, record := range nativePrefix {
			if n := record.Native; n != nil && n.Phase == "accepted" && n.Physical.Accepted && n.Physical.TaskID != "" {
				if err := addTask(n.Physical.TaskID, checkpointNativeBinding(n.Physical)); err != nil {
					return err
				}
			}
		}
	}
	for _, r := range x.records {
		old, known := history[checkpointReference{r.Kind, r.ID, r.Version}]
		x.historical = known && checkpointSameRecord(old, r)
		if err := checkpointValidateRecordGraph(r, x); err != nil {
			return err
		}
	}
	// Traverse disjoint work and request DAGs iteratively; each vertex and edge is visited once.
	type vertex = [2]string
	indegree, edges := map[vertex]int{}, map[vertex][]vertex{}
	for id := range x.works {
		indegree[vertex{"work", id}] = 0
	}
	for id, request := range x.requests {
		child := vertex{"request", id}
		indegree[child] = 0
		if request.Parent != "" {
			indegree[child] = 1
			parent := vertex{"request", request.Parent}
			edges[parent] = append(edges[parent], child)
		}
	}
	for _, r := range x.records {
		if d := r.Dependency; d != nil {
			child, parent := vertex{"work", d.Dependent}, vertex{"work", d.Prerequisite}
			indegree[child]++
			edges[parent] = append(edges[parent], child)
		}
	}
	queue := []vertex{}
	for id, degree := range indegree {
		if degree == 0 {
			queue = append(queue, id)
		}
	}
	for i := 0; i < len(queue); i++ {
		for _, id := range edges[queue[i]] {
			indegree[id]--
			if indegree[id] == 0 {
				queue = append(queue, id)
			}
		}
	}
	if len(queue) != len(indegree) {
		return checkpointFailure(errCheckpointInvalid, "graph_cycle", nil)
	}
	return nil
}
func checkpointGraphRecordBytes(r checkpointStateRecord) (uint64, error) {
	b, err := json.Marshal(r)
	return uint64(len(b)), err
}

func checkpointOwnsTaskHistory(row checkpointStateRecord) bool {
	return row.Proposal != nil && row.Proposal.Route != nil || row.Effect != nil && row.Effect.OwnershipRevision != 0 || row.Fence != nil && row.Fence.OwnershipRevision != 0
}
func checkpointNeedsPrefix(r checkpointJournalRecord, rows []checkpointStateRecord) bool {
	return r.HistoricalDisposition != nil || r.Kind == "peer_proposal" || r.CoordinatorDecision != nil || r.ReplacementPreparation != nil || r.Native != nil || r.Callback != nil || r.Coordinator != nil || r.StatusPolicy != nil || r.PeerDecision != nil || r.DeliveryEvent != nil || r.Supervisor != nil || r.Kind == "liveness" || r.Kind == "liveness_handler" || r.Kind == "wrapped_effect" || r.Kind == "ownership_fence" || slices.ContainsFunc(rows, checkpointOwnsTaskHistory)
}
