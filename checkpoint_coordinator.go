package agents

import (
	"encoding/json"
	"reflect"
	"strings"
	"time"
)

// Original request facts are independent of decision application and of the
// physical lifetime of each host validator. They confer no recovered authority.
type checkpointCoordinatorRequest struct {
	ID                 string                     `json:"id"`
	RootID             string                     `json:"rootId"`
	ParentID           string                     `json:"parentId"`
	Kind               string                     `json:"kind"`
	WorkID             string                     `json:"workId"`
	ProposalID         string                     `json:"proposalId"`
	TaskID             string                     `json:"taskId"`
	Source             checkpointRecipient        `json:"source"`
	MembershipRevision uint64                     `json:"membershipRevision"`
	GrantRevision      uint64                     `json:"grantRevision"`
	Attempt            uint64                     `json:"attempt"`
	Revision           checkpointOwnerRevision    `json:"revision"`
	CreatedAt          checkpointTimestamp        `json:"createdAt"`
	Deadline           checkpointTimestamp        `json:"deadline"`
	RootDeadline       checkpointTimestamp        `json:"rootDeadline"`
	TargetStage        string                     `json:"targetStage"`
	Candidates         []checkpointRecipient      `json:"candidates"`
	Review             *checkpointReviewReference `json:"review,omitempty"`
}
type checkpointReviewReference struct {
	Kind           string `json:"kind"`
	RootID         string `json:"rootId"`
	ParentID       string `json:"parentId"`
	ArtifactID     string `json:"artifactId"`
	EvidenceID     string `json:"evidenceId"`
	DecisionID     string `json:"decisionId"`
	RepairID       string `json:"repairId"`
	ContinuationID string `json:"continuationId"`
	Revision       uint64 `json:"revision"`
}
type checkpointCoordinatorRecord struct {
	Request      checkpointCoordinatorRequest `json:"request"`
	Phase        string                       `json:"phase"`
	State        string                       `json:"state"`
	WaitDeadline checkpointTimestamp          `json:"waitDeadline"`
	ValidatorID  string                       `json:"validatorId"`
	DecisionID   string                       `json:"decisionId"`
	Expected     checkpointOwnerRevision      `json:"expected"`
	Physical     *checkpointPhysicalRecord    `json:"physical,omitempty"`
	Incomplete   bool                         `json:"incomplete,omitempty"`
}
type checkpointCoordinatorObserver struct {
	h           *Collaboration // h.mu owns every field, including late host return.
	reservation string
	row         checkpointCoordinatorRecord
	err         error
	terminal    bool
}

// An explicit stage is the only discriminator for repeated aliases. A missing
// or ambiguous assignment retains its original alias/instance, unresolved.
func checkpointCoordinatorTargets(candidates []CollaborationParticipant, assignments []WorkAssignmentSnapshot, stage string) []checkpointRecipient {
	out := make([]checkpointRecipient, 0, len(candidates))
	for _, candidate := range candidates {
		p := checkpointRecipient{Participant: candidate.Participant, AgentID: candidate.AgentID}
		matches := 0
		for _, a := range assignments {
			if !a.Retired && a.Participant == p.Participant && a.AgentID == p.AgentID && (stage == "" || a.PipelineStageID == stage) {
				matches++
				p.AssignmentID, p.Epoch = a.AssignmentID, a.Epoch
			}
		}
		if matches != 1 {
			p.AssignmentID, p.Epoch = "", 0
		}
		out = append(out, p)
	}
	return out
}
func checkpointCoordinatorProjection(r *coordinatorRecord) (checkpointCoordinatorRequest, error) {
	v, p := r.row.Request, r.row.Request.Proposal
	q := checkpointCoordinatorRequest{ID: v.ID, RootID: v.RootID, ParentID: v.ParentID, Kind: v.Kind, WorkID: p.WorkID, ProposalID: p.ProposalID, TaskID: p.TaskID, Source: checkpointRecipient{p.Participant, p.AgentID, p.AssignmentID, p.Epoch}, MembershipRevision: p.MembershipRevision, GrantRevision: p.GrantRevision, Revision: checkpointProjectRevision(v.Revision), TargetStage: r.route.pipelineTarget}
	if v.Attempt < 0 {
		return q, checkpointFailure(errCheckpointInvalid, "coordinator_attempt", nil)
	}
	q.Attempt = uint64(v.Attempt)
	var err error
	q.CreatedAt, err = checkpointTime(v.CreatedAt)
	if err == nil {
		q.Deadline, err = checkpointTime(v.Deadline)
	}
	if err == nil {
		q.RootDeadline, err = checkpointTime(v.RootDeadline)
	}
	q.Candidates = checkpointCoordinatorTargets(p.Candidates, v.Work.Assignments, q.TargetStage)
	if x := p.ReviewRevise; x != nil {
		q.Review = &checkpointReviewReference{x.Kind, x.RootID, x.ParentID, x.ArtifactID, x.EvidenceID, x.DecisionID, x.RepairID, x.ContinuationID, uint64(x.Revision)}
	}
	return q, err
}
func checkpointValidateCoordinator(r checkpointJournalRecord, previous []checkpointJournalRecord, l checkpointReadLimits, maxHistory uint64) error {
	v := r.Coordinator
	if v == nil {
		if checkpointOneOf(r.Kind, "coordinator_request", "coordinator_validator") {
			return checkpointFailure(errCheckpointInvalid, "coordinator_payload", nil)
		}
		return nil
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "coordinator_history", nil) }
	q := v.Request
	validator := v.ValidatorID != ""
	kind := "coordinator_request"
	if validator {
		kind = "coordinator_validator"
	}
	if r.Kind != kind || r.Owner != "coordinator" || r.Native != nil || r.Callback != nil || len(r.Changes) != 0 || len(r.References) != 0 || r.Disposition != "observed" || r.RequestID != q.ID || r.RootID != q.RootID || r.ParentID != q.ParentID || r.Attempt != q.Attempt || r.Terminal != (v.Phase == "closed" || v.Phase == "returned") || !checkpointRecordLabel(q.ID) || !checkpointRecordLabel(q.RootID) || !checkpointOptionalLabel(q.ParentID) || !checkpointRecordLabel(q.WorkID) || !checkpointRecordLabel(q.ProposalID) || !checkpointRecordLabel(q.TaskID) || !checkpointRecipientValid(q.Source) || q.MembershipRevision == 0 || q.GrantRevision == 0 || !checkpointOwnerCounts(q.Attempt) || !checkpointOneOf(q.Kind, "peer", "state", "review_repair") || q.Kind != "review_repair" && (q.Kind == "state") != (len(q.Candidates) == 0) || q.Kind == "review_repair" && q.Review == nil || !checkpointRevisionValid(q.Revision) || !q.CreatedAt.valid() || !q.CreatedAt.Present || !q.Deadline.valid() || !q.Deadline.Present || !q.RootDeadline.valid() || !q.RootDeadline.Present || !v.WaitDeadline.valid() || !checkpointOptionalLabel(q.TargetStage) || uint64(len(q.Candidates)) > l.MaxRecords || !checkpointRecordStrings(reflect.ValueOf(q)) {
		return fail()
	}
	for _, p := range q.Candidates {
		if !checkpointRecipientValid(p) {
			return fail()
		}
	}
	if x := q.Review; x != nil {
		if !checkpointOneOf(x.Kind, "artifact", "review", "guidance") || !checkpointOptionalLabel(x.RootID) || !checkpointOptionalLabel(x.ParentID) || !checkpointOptionalLabel(x.ArtifactID) || !checkpointOptionalLabel(x.EvidenceID) || !checkpointOptionalLabel(x.DecisionID) || !checkpointOptionalLabel(x.RepairID) || !checkpointOptionalLabel(x.ContinuationID) || !checkpointOwnerCounts(x.Revision) || (q.Kind == "review_repair") != (x.Kind == "guidance") {
			return fail()
		}
	}
	var prior, admitted, parent, root, artifact, evidence *checkpointCoordinatorRecord
	var count, repairs uint64
	for _, old := range previous {
		x := old.Coordinator
		if x != nil {
			if x.ValidatorID == "" && x.Phase == "admitted" && x.Request.RootID == q.RootID && x.Request.ParentID != "" && x.Request.Kind != "review_repair" {
				repairs++
			}
			if validator && x.ValidatorID == v.ValidatorID && x.Request.ID != q.ID {
				return fail()
			}
			if q.Review != nil && x.Request.ProposalID == q.Review.ArtifactID && x.Request.Review != nil && x.Request.Review.Kind == "artifact" && x.ValidatorID == "" {
				artifact = x
			}
			if q.Review != nil && x.Request.ProposalID == q.Review.EvidenceID && x.ValidatorID == "" {
				evidence = x
			}
			if x.Request.ID == q.ID && x.ValidatorID == "" {
				admitted = x
			}
			if x.Request.ID == q.ParentID && x.ValidatorID == "" {
				parent = x
			}
			if x.Request.ID == q.RootID && x.ValidatorID == "" {
				root = x
			}
			if x.Request.ID == q.ID && x.ValidatorID == v.ValidatorID {
				if old.ReservationID != r.ReservationID {
					return fail()
				}
				prior = x
				count++
			} else if old.ReservationID == r.ReservationID {
				return fail()
			}
		} else if old.ReservationID == r.ReservationID {
			return fail()
		}
	}
	if count+1 > maxHistory || !r.Terminal && count+1 >= maxHistory {
		return fail()
	}
	if prior != nil && (!reflect.DeepEqual(prior.Request, q) || prior.Phase == "closed" || prior.Phase == "returned") {
		return fail()
	}
	if v.Incomplete && !r.Terminal {
		return fail()
	}
	if !validator {
		if v.Phase == "closed" && checkpointOneOf(v.State, "pending", "repair") || r.Error != (checkpointSafeError{Category: "none"}) {
			return fail()
		}
		if a := q.Review; a != nil {
			want := checkpointReviewReference{Kind: a.Kind, RootID: q.RootID, ArtifactID: q.ProposalID, Revision: q.Attempt}
			switch a.Kind {
			case "review":
				if parent != nil || artifact == nil || artifact.Request.WorkID != q.WorkID {
					return fail()
				}
				want.RootID, want.ArtifactID, want.Revision = artifact.Request.RootID, artifact.Request.ProposalID, artifact.Request.Attempt
			case "guidance":
				if q.Kind != "review_repair" || q.TargetStage != "" || prior == nil && q.Attempt != repairs || parent == nil || parent.Request.Review == nil || parent.Request.Review.Kind != "artifact" || evidence == nil || evidence.Request.WorkID != q.WorkID || evidence.Request.Review == nil || evidence.Request.Review.Kind != "review" || evidence.Request.Review.ArtifactID != q.ProposalID || q.ProposalID != parent.Request.ProposalID || a.DecisionID == "" || q.TaskID != parent.Request.TaskID || q.Source != parent.Request.Source || q.MembershipRevision != parent.Request.MembershipRevision || q.GrantRevision != parent.Request.GrantRevision || q.Revision != parent.Request.Revision || !reflect.DeepEqual(q.Candidates, parent.Request.Candidates) {
					return fail()
				}
				want.ParentID, want.EvidenceID, want.DecisionID = q.ParentID, evidence.Request.ProposalID, a.DecisionID
			case "artifact":
				if parent != nil {
					if parent.Request.Review == nil {
						return fail()
					}
					if ref := parent.Request.Review; ref.Kind == "guidance" {
						if q.Source != parent.Request.Source || q.MembershipRevision != parent.Request.MembershipRevision {
							return fail()
						}
						want.ParentID, want.RepairID, want.EvidenceID, want.DecisionID = ref.ParentID, q.ParentID, ref.EvidenceID, ref.DecisionID
					} else if ref.Kind == "artifact" && q.Source.Participant == parent.Request.Source.Participant && q.Source.AssignmentID == parent.Request.Source.AssignmentID && q.Source.Epoch > parent.Request.Source.Epoch {
						want.ParentID, want.ContinuationID = q.ParentID, parent.Request.ProposalID
					} else {
						return fail()
					}
				}
			}
			if *a != want {
				return fail()
			}
		} else if parent != nil && (parent.Request.Review != nil || q.Source.Participant != parent.Request.Source.Participant || q.Source.AgentID != parent.Request.Source.AgentID || q.MembershipRevision != parent.Request.MembershipRevision) {
			return fail()
		}
		if r.Mutation != "audit" || v.Physical != nil || v.DecisionID != "" || v.Expected != (checkpointOwnerRevision{}) || !checkpointOneOf(v.State, "pending", "repair", "accept", "redirect", "update", "reject", "stop", "request_repair", "completed", "rejected", "expired", "revised", "repair_requested", "updated", "stopped", "failed", "cancelled", "exhausted", "invalidated") {
			return fail()
		}
		if prior == nil {
			if v.Phase != "admitted" || v.WaitDeadline != q.Deadline || !checkpointOneOf(v.State, "pending", "repair") || q.ParentID == "" && (q.RootID != q.ID || q.Attempt != 0) || q.ParentID != "" && (parent == nil || root == nil || parent.Request.WorkID != q.WorkID || parent.Request.RootID != q.RootID || parent.Request.RootDeadline != q.RootDeadline || root.Request.ParentID != "" || root.Request.ID != root.Request.RootID || q.Kind != "review_repair" && q.Attempt != parent.Request.Attempt+1) {
				return fail()
			}
		} else if v.Phase != "closed" && !(prior.Phase == "admitted" && v.Phase == "repair" && v.State == "repair") {
			return fail()
		}
		return nil
	}
	if !checkpointRecordLabel(v.ValidatorID) || !checkpointRecordLabel(v.DecisionID) || !checkpointRevisionValid(v.Expected) || admitted == nil || !reflect.DeepEqual(admitted.Request, q) || r.Mutation != "physical" || v.State != "" || v.Physical == nil {
		return fail()
	}
	p := *v.Physical
	before := checkpointPhysicalRecord{WorkID: q.WorkID, AssignmentID: q.Source.AssignmentID, Epoch: q.Source.Epoch, Participant: q.Source.Participant, AgentID: q.Source.AgentID, TaskID: q.TaskID, Owner: "coordinator", Kind: "validator", Phase: "claimed", Accepted: true, Acceptance: "accepted", InvocationKnown: true, Effects: "not_started", Accounting: "not_applicable", Error: checkpointSafeError{Category: "none"}}
	allowed := prior == nil && v.Phase == "claimed" && admitted.Phase != "closed"
	if prior != nil {
		if prior.DecisionID != v.DecisionID || prior.Expected != v.Expected || prior.WaitDeadline != v.WaitDeadline {
			return fail()
		}
		before = *prior.Physical
		allowed = prior.Phase == "claimed" && checkpointOneOf(v.Phase, "invoked", "returned") || prior.Phase == "invoked" && v.Phase == "returned"
	}
	if v.Phase == "invoked" {
		before.Phase, before.Invoked, before.Effects = "running", true, "unknown"
	}
	if v.Phase == "returned" {
		before.Phase, before.Returned, before.Settled, before.Error = "settled", true, true, p.Error
	}
	if !allowed || before != p || r.Error != p.Error {
		return fail()
	}
	return nil
}
func (o *checkpointCoordinatorObserver) appendLocked(v checkpointCoordinatorRecord, claim bool) error {
	j := o.h.journal
	j.producerMu.Lock()
	defer j.producerMu.Unlock()
	j.mu.Lock()
	position := j.snapshot.Position
	j.mu.Unlock()
	kind, mutation := "coordinator_request", "audit"
	if v.ValidatorID != "" {
		kind, mutation = "coordinator_validator", "physical"
	}
	id := newID()
	safe := checkpointSafeError{Category: "none"}
	if v.Physical != nil {
		safe = v.Physical.Error
	}
	r := checkpointJournalRecord{ID: id, TransactionID: id, Owner: "coordinator", Kind: kind, Mutation: mutation, Disposition: "observed", Terminal: v.Phase == "closed" || v.Phase == "returned", Before: position, RequestID: v.Request.ID, RootID: v.Request.RootID, ParentID: v.Request.ParentID, Attempt: v.Request.Attempt, Coordinator: &v, Error: safe}
	if claim {
		// Admit only when the complete terminal envelope fits at future counters.
		end := v
		end.Phase, end.State, end.Incomplete = "closed", "repair_requested", true
		end.WaitDeadline = checkpointTimestamp{true, -62135596800, 999999999}
		future := r
		if v.Physical != nil {
			p := *v.Physical
			p.Phase, p.Invoked, p.Returned, p.Settled = "settled", false, true, true
			p.Error = checkpointSafeError{Category: strings.Repeat("x", 256), Cancellation: "cancelled", Infrastructure: "collaboration_limit"}
			end.Phase, end.State, end.Physical, future.Error = "returned", "", &p, p.Error
		}
		future.Coordinator, future.Terminal, future.Sequence = &end, true, ^uint64(0)
		future.Before = checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
		future.After, future.ReservationID = future.Before, "reservation-18446744073709551615"
		raw, err := json.Marshal(future)
		if err != nil || uint64(len(raw)) > j.snapshot.Options.MaxRecordBytes {
			return checkpointFailure(errCheckpointLimit, "coordinator_terminal_bytes", nil)
		}
	}
	stage, err := j.stage(o.reservation, r)
	if err != nil {
		return err
	}
	tx, err := j.transactionClaim(stage, claim)
	if err != nil {
		return err
	}
	tx.commit()
	o.row = v
	o.terminal = r.Terminal
	return nil
}
func (h *Collaboration) checkpointCoordinatorAdmitLocked(r *coordinatorRecord) error {
	if h.journal == nil {
		return nil
	}
	q, err := checkpointCoordinatorProjection(r)
	if err != nil {
		return err
	}
	id, err := h.checkpointReserve("coordinator_request", 2, 1, 1)
	if err != nil {
		return err
	}
	o := &checkpointCoordinatorObserver{h: h, reservation: id}
	v := checkpointCoordinatorRecord{Request: q, Phase: "admitted", State: r.row.State, WaitDeadline: q.Deadline}
	if err = o.appendLocked(v, true); err != nil {
		_ = h.journal.cancel(id)
		return err
	}
	r.checkpoint = o
	return nil
}
func (o *checkpointCoordinatorObserver) stateRecord(state string, deadline time.Time) (checkpointCoordinatorRecord, bool) {
	if o == nil || o.terminal {
		return checkpointCoordinatorRecord{}, false
	}
	v := o.row
	v.Incomplete = o.err != nil
	v.State = state
	v.WaitDeadline, _ = checkpointTime(deadline)
	if !checkpointOneOf(v.State, "pending", "repair") {
		v.Phase = "closed"
	} else {
		v.Phase = "repair"
	}
	return v, v.State != o.row.State || v.WaitDeadline != o.row.WaitDeadline || v.Phase == "closed"
}
func (h *Collaboration) checkpointCoordinatorStateLocked(r *coordinatorRecord) {
	o := r.checkpoint
	v, changed := o.stateRecord(r.row.State, r.deadline)
	if !changed {
		return
	}
	if err := o.appendLocked(v, false); err != nil {
		o.err = err
		h.checkpointFailLocked(err)
	}
}
func (h *Collaboration) checkpointValidatorClaimLocked(r *coordinatorRecord, d CoordinatorDecision) (*checkpointCoordinatorObserver, error) {
	if h.journal == nil {
		return nil, nil
	}
	if r.checkpoint == nil || h.journal.snapshot.Options.MaxRecordHistory < 3 {
		return nil, checkpointFailure(errCheckpointLimit, "validator_history_capacity", nil)
	}
	j := h.journal
	b := j.snapshot.Options.MaxRecordBytes
	id, err := j.reserve("coordinator_validator", checkpointJournalBudget{Entries: 2, Bytes: 2 * b, History: 2, Physical: 2}, checkpointJournalBudget{Entries: 1, Bytes: b, History: 1, Physical: 1})
	if err != nil {
		return nil, err
	}
	q := r.checkpoint.row.Request
	p := checkpointPhysicalRecord{WorkID: q.WorkID, AssignmentID: q.Source.AssignmentID, Epoch: q.Source.Epoch, Participant: q.Source.Participant, AgentID: q.Source.AgentID, TaskID: q.TaskID, Owner: "coordinator", Kind: "validator", Phase: "claimed", Accepted: true, Acceptance: "accepted", InvocationKnown: true, Effects: "not_started", Accounting: "not_applicable", Error: checkpointSafeError{Category: "none"}}
	o := &checkpointCoordinatorObserver{h: h, reservation: id}
	v := checkpointCoordinatorRecord{Request: q, Phase: "claimed", ValidatorID: newID(), DecisionID: d.ID, Expected: checkpointProjectRevision(d.Revision), WaitDeadline: r.checkpoint.row.WaitDeadline, Physical: &p}
	if err = o.appendLocked(v, true); err != nil {
		_ = j.cancel(id)
		return nil, err
	}
	return o, nil
}
func (o *checkpointCoordinatorObserver) validatorLocked(phase string, safe checkpointSafeError) error {
	if o == nil || o.terminal {
		return nil
	}
	v, p := o.row, *o.row.Physical
	v.Phase, v.Incomplete = phase, o.err != nil
	if phase == "invoked" {
		p.Phase, p.Invoked, p.Effects = "running", true, "unknown"
	}
	if phase == "returned" {
		p.Phase, p.Returned, p.Settled, p.Error = "settled", true, true, safe
	}
	v.Physical = &p
	err := o.appendLocked(v, false)
	if err != nil {
		o.err = err
		o.h.checkpointFailLocked(err)
	}
	return err
}

func checkpointCoordinatorGraph(v *checkpointCoordinatorRecord, x *checkpointIdentityIndex, previous []checkpointJournalRecord) bool {
	if v == nil || v.Phase != "admitted" {
		return true
	}
	q := v.Request
	p, ok := x.participants[[2]string{q.Source.Participant, q.Source.AgentID}]
	if !ok || !p.Current || p.LeaseRevision != q.MembershipRevision || !x.work(q.WorkID) || !x.recipient(q.WorkID, q.Source) {
		return false
	}
	found := false
	for _, old := range previous {
		if q.Review == nil && x.works[q.WorkID].Mode == "pipeline" && old.Coordinator != nil && old.Coordinator.Request.ID == q.ParentID && old.Coordinator.Request.Source != q.Source {
			return false
		}
		if old.Native != nil && old.Native.Physical.TaskID == q.TaskID && checkpointNativeBinding(old.Native.Physical) == (checkpointTaskBinding{q.WorkID, q.Source}) {
			found = true
		}
	}
	if !found {
		return false
	}
	assignments := []WorkAssignmentSnapshot{}
	for _, a := range x.assignments {
		if a.WorkID == q.WorkID {
			assignments = append(assignments, WorkAssignmentSnapshot{WorkAssignment: WorkAssignment{Participant: a.Participant}, AssignmentID: a.AssignmentID, AgentID: a.AgentID, Epoch: a.Epoch, Retired: a.Retired, PipelineStageID: a.PipelineStageID})
		}
	}
	for _, candidate := range q.Candidates {
		if _, ok := x.participants[[2]string{candidate.Participant, candidate.AgentID}]; !ok {
			return false
		}
		resolved := checkpointCoordinatorTargets([]CollaborationParticipant{{Participant: candidate.Participant, AgentID: candidate.AgentID}}, assignments, q.TargetStage)
		if candidate != resolved[0] {
			return false
		}
	}
	return true
}
