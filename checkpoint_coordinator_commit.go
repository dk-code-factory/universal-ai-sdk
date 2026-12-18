package agents

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// Every member identifies the entire accepted cut. A truncated interval cannot
// certify a decision, even if each remaining owner row is independently valid.
type checkpointDecisionBatch struct {
	DecisionID string `json:"decisionId"`
	First      uint64 `json:"first"`
	End        string `json:"end"`
}
type checkpointCoordinatorDecision struct {
	DecisionID  string                  `json:"decisionId"`
	RequestID   string                  `json:"requestId"`
	Kind        string                  `json:"kind"`
	Disposition string                  `json:"disposition"`
	Applied     bool                    `json:"applied"`
	Expected    checkpointOwnerRevision `json:"expected"`
	Observed    checkpointOwnerRevision `json:"observed"`
	Resulting   checkpointOwnerRevision `json:"resulting"`
	Content     checkpointContentValue  `json:"content"`
	Reason      checkpointContentValue  `json:"reason"`
	Guidance    checkpointContentValue  `json:"guidance"`
	Recipients  []checkpointRecipient   `json:"recipients"`
	Effects     []checkpointReference   `json:"effects"`
	Error       checkpointSafeError     `json:"error"`
}

func checkpointDecisionLabel(s string) string {
	if checkpointRecordLabel(s) {
		return s
	}
	return ""
}
func (h *Collaboration) checkpointDecisionValue(d CoordinatorDecision, disposition string, cause error, observed CoordinatorRevision) (checkpointCoordinatorDecision, error) {
	v := checkpointCoordinatorDecision{DecisionID: checkpointDecisionLabel(d.ID), RequestID: checkpointDecisionLabel(d.RequestID), Kind: d.Kind, Disposition: disposition, Applied: disposition == "applied", Expected: checkpointProjectRevision(d.Revision), Observed: checkpointProjectRevision(observed), Resulting: checkpointProjectRevision(observed), Error: checkpointClassifyError(cause)}
	if !checkpointOneOf(v.Kind, "accept", "redirect", "reject", "update", "revise", "stop", "request_repair", "replace") {
		v.Kind = "invalid"
	}
	if !checkpointRevisionValid(v.Expected) {
		v.Expected = checkpointOwnerRevision{}
	}
	values := []*checkpointContentValue{&v.Content, &v.Reason, &v.Guidance}
	for i, text := range []string{d.Content, d.Reason, d.Guidance} {
		value, err := checkpointProjectText(h.journal.snapshot.Options.Content, "work_messages", text, nil, text != "", true)
		if err != nil {
			if v.Applied {
				return v, err
			}
			value = checkpointOmission("work_messages", text != "", false, true)
		}
		*values[i] = value
	}
	return v, nil
}
func (h *Collaboration) checkpointDecisionAppend(v checkpointCoordinatorDecision, reservation ...string) error {
	id := ""
	if len(reservation) > 0 {
		id = reservation[0]
	} else if h.coordinator != nil && v.Applied {
		id = h.coordinator.checkpointAudits[v.DecisionID]
	}
	claim := id == ""
	var err error
	if id == "" {
		id, err = h.checkpointReserve("coordinator_decision", 1, 1, 1)
	}
	if err != nil {
		return err
	}
	row := checkpointJournalRecord{Owner: "coordinator", Kind: "coordinator_decision", Mutation: "audit", Disposition: v.Disposition, Terminal: true, CoordinatorDecision: &v, Error: v.Error}
	err = h.checkpointRowsLocked(id, row, claim)
	if err != nil && !v.Applied {
		for _, value := range []*checkpointContentValue{&v.Content, &v.Reason, &v.Guidance} {
			*value = checkpointOmission("work_messages", value.State != "absent", false, true)
		}
		err = h.checkpointRowsLocked(id, row, claim)
	}
	if err != nil {
		_ = h.journal.cancel(id)
	}
	return err
}
func (h *Collaboration) checkpointDecisionAuditLocked(d CoordinatorDecision, disposition string, cause error) error {
	if h.journal == nil {
		return nil
	}
	// Replacement outcomes already retain their original protected audit.
	for _, replacement := range h.coordinator.replacementOrder {
		if o := replacement.checkpoint; (disposition == "rejected" || disposition == "stale") && o != nil && o.request.row.Phase == "outcome" && o.request.row.DecisionID == d.ID && replacement.row.Preparation.RequestID == d.RequestID {
			return nil
		}
	}
	v, err := h.checkpointDecisionValue(d, disposition, cause, h.coordinatorRevisionLocked())
	if err != nil {
		return err
	}
	if id := h.coordinator.checkpointAudits[d.ID]; id != "" && disposition != "observed" && h.coordinator.inFlight[d.ID].ID == "" {
		err = h.checkpointDecisionAppend(v, id)
		if err == nil {
			delete(h.coordinator.checkpointAudits, d.ID)
		}
		return err
	}
	return h.checkpointCapabilityBatchLocked(func(s *Collaboration) error { return s.checkpointDecisionAppend(v) })
}
func checkpointValidateCoordinatorDecision(r checkpointJournalRecord, previous []checkpointJournalRecord, content checkpointContentConfiguration) error {
	v := r.CoordinatorDecision
	if v == nil {
		if r.Kind == "coordinator_decision" {
			return checkpointFailure(errCheckpointInvalid, "decision_payload", nil)
		}
		return nil
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "coordinator_decision", nil) }
	for _, value := range []checkpointContentValue{v.Content, v.Reason, v.Guidance} {
		if err := checkpointValidateContent(content, value); err != nil {
			return err
		}
	}
	if r.Owner != "coordinator" || r.Kind != "coordinator_decision" || r.Mutation != "audit" || !r.Terminal || len(r.Changes) != 0 || r.Disposition != v.Disposition || r.Error != v.Error || !v.Error.valid() || !checkpointOptionalLabel(v.DecisionID) || !checkpointOptionalLabel(v.RequestID) || !checkpointOneOf(v.Kind, "accept", "redirect", "reject", "update", "revise", "stop", "request_repair", "replace", "invalid") || !checkpointOneOf(v.Disposition, "applied", "rejected", "stale", "conflict", "observed") || !checkpointRevisionValid(v.Expected) || !checkpointRevisionValid(v.Observed) || !checkpointRevisionValid(v.Resulting) || v.Content.Category != "work_messages" || v.Reason.Category != "work_messages" || v.Guidance.Category != "work_messages" || v.Applied != (v.Disposition == "applied") {
		return fail()
	}
	if !v.Applied {
		if r.DecisionBatch != nil || v.Resulting != v.Observed || len(v.Effects)+len(v.Recipients) != 0 {
			return fail()
		}
		return nil
	}
	if r.DecisionBatch == nil || v.DecisionID == "" || v.RequestID == "" || r.DecisionBatch.DecisionID != v.DecisionID || v.Expected != v.Observed || v.Resulting.State != v.Observed.State+1 || v.Resulting.Membership < v.Observed.Membership || v.Resulting.Groups < v.Observed.Groups || v.Observed.Work != "" && len(v.Resulting.Work) != 64 || v.Observed.Work == "" && v.Resulting.Work != "" || len(v.Resulting.Grants) != 64 || v.Error.Category != "none" {
		return fail()
	}
	found := false
	for _, old := range previous {
		if q := old.Coordinator; q != nil && q.Request.ID == v.RequestID && q.ValidatorID == "" {
			found = true
		}
	}
	if !found {
		return fail()
	}
	for _, recipient := range v.Recipients {
		if !checkpointRecipientValid(recipient) {
			return fail()
		}
	}
	for _, ref := range v.Effects {
		if !checkpointRecordReferenceValid(ref) {
			return fail()
		}
	}
	return nil
}
func checkpointDecisionHistory(records []checkpointJournalRecord) error {
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "decision_interval", nil) }
	for i := 0; i < len(records); i++ {
		g := records[i].DecisionBatch
		if g == nil {
			if v := records[i].CoordinatorDecision; v != nil && v.Applied {
				return fail()
			}
			continue
		}
		end, err := strconv.ParseUint(g.End, 10, 64)
		if err != nil || len(g.End) != 20 || !checkpointRecordLabel(g.DecisionID) || g.First != uint64(i)+1 || end < g.First || end > uint64(len(records)) {
			return fail()
		}
		var refs []checkpointReference
		var recipients []checkpointRecipient
		for k := i; k < int(end); k++ {
			r := records[k]
			if r.DecisionBatch == nil || *r.DecisionBatch != *g || r.Sequence != uint64(k)+1 {
				return fail()
			}
			if k == int(end)-1 {
				v := r.CoordinatorDecision
				if v == nil || !v.Applied || v.DecisionID != g.DecisionID || !reflect.DeepEqual(v.Effects, refs) || !reflect.DeepEqual(v.Recipients, recipients) {
					return fail()
				}
			} else if r.CoordinatorDecision != nil {
				return fail()
			}
			for _, c := range r.Changes {
				if c.After != nil {
					refs = append(refs, checkpointReference{c.After.Kind, c.After.ID, c.After.Version})
				}
			}
			if r.PeerDecision != nil {
				recipients = append(recipients, r.PeerDecision.Recipients...)
			}
		}
		i = int(end) - 1
	}
	return nil
}
func checkpointPrepareDecision(s *Collaboration, d CoordinatorDecision, before CoordinatorRevision) error {
	v, err := s.checkpointDecisionValue(d, "applied", nil, before)
	if err != nil {
		return err
	}
	v.Resulting.State++
	v.Resulting.Membership = s.membershipRevision + uint64(len(d.Effects.Membership))
	v.Resulting.Groups += uint64(min(1, len(d.Effects.Groups)))
	v.Resulting.Grants = strings.Repeat("0", 64)
	if before.Work != "" {
		v.Resulting.Work = strings.Repeat("0", 64)
	}
	g := s.journal.decisionBatch
	for _, r := range s.journal.snapshot.Records[g.First-1:] {
		for _, c := range r.Changes {
			if c.After != nil {
				v.Effects = append(v.Effects, checkpointReference{c.After.Kind, c.After.ID, c.After.Version})
			}
		}
		if r.PeerDecision != nil {
			v.Recipients = append(v.Recipients, r.PeerDecision.Recipients...)
		}
	}
	if err = s.checkpointDecisionAppend(v); err != nil {
		return err
	}
	for i := g.First - 1; i < uint64(len(s.journal.snapshot.Records)); i++ {
		s.journal.snapshot.Records[i].DecisionBatch.End = fmt.Sprintf("%020d", len(s.journal.snapshot.Records))
	}
	return checkpointDecisionHistory(s.journal.snapshot.Records)
}

// Only fixed-width fingerprints are bound after original mutation. Every row,
// envelope, reference, reservation and interval was admitted beforehand.
func (c *checkpointCapabilityCut) bindDecision(actual CoordinatorRevision) {
	rows := c.batch.draft.snapshot.Records
	v := rows[len(rows)-1].CoordinatorDecision
	v.Resulting.Grants, v.Resulting.Work = actual.Peer.Grants, actual.Work
	delete(c.h.coordinator.checkpointAudits, v.DecisionID)
	c.batch.commit()
}

func (h *Collaboration) checkpointPrepareDecisionNative(s *Collaboration, plan *workEffectsPlan, installs *[]func()) error {
	s.coordinator = h.coordinator
	var counts *collaborationLimitState
	if h.limits != nil {
		cost := h.limits.checkpointCost()
		if cost > s.journal.validationAvailable("") {
			return checkpointFailure(errCheckpointLimit, "decision_count_copy", nil)
		}
		s.journal.transientValidation += cost
		counts = h.limits.checkpointClone()
	}
	intents, bytes := h.intentCount, h.intentBytes
	for _, change := range plan.changes {
		a := change.next
		if change.input.Kind == "continue" {
			a = change.old
		}
		if a == nil || a.initial != nil || a.lease == nil || change.work.delivery.Phase != "active" || change.input.Kind != "continue" && a.blocked || !h.pipelineEligibleLocked(change.work, a) {
			continue
		}
		// Charge closed notice encoding and its string copy before allocating them.
		cost := uint64(16384) + 24*uint64(len(change.work.row.Goal)+len(change.input.Content))
		for _, slot := range change.work.assigned.assignments {
			cost += 2048 + 24*uint64(len(slot.row.Participant)+len(slot.row.Responsibility)+len(slot.content))
			for _, candidate := range slot.row.Candidates {
				cost += 64 + 24*uint64(len(candidate))
			}
		}
		if change.work.pipeline != nil {
			cost += 2 * uint64(h.options.Delivery.MaxIntentBytes)
		}
		if cost > s.journal.validationAvailable("") {
			return checkpointFailure(errCheckpointLimit, "decision_native_copy", nil)
		}
		s.journal.transientValidation += cost
		work, assignment := *change.work, *a
		assigned := *work.assigned
		assigned.assignments = slices.Clone(assigned.assignments)
		assigned.row.Revision++
		work.assigned = &assigned
		if change.input.Kind == "continue" {
			assignment.content = change.input.Content
		}
		for _, p := range plan.changes {
			if p.work == change.work && p.next != nil {
				assigned.assignments[p.index] = p.next
			}
		}
		prompt := h.assignmentIntent(&work, &assignment).prompt
		if h.deliveryConfigured && (intents >= h.options.Delivery.MaxIntents || len(prompt) > h.options.Delivery.MaxIntentBytes-bytes) {
			return ErrWorkLimit
		}
		intents++
		bytes += len(prompt)
		var claim *collaborationAttemptClaim
		if counts != nil {
			target := collaborationLimitTarget{lease: a.lease, participant: a.row.Participant, role: "participant", purpose: "assignment", assignmentID: a.row.AssignmentID, epoch: a.row.Epoch}
			var err error
			claim, err = counts.reserveNativeCoreLocked(change.work.row.WorkID, target, h.limitClock.Now())
			if err != nil {
				return err
			}
			rows, err := counts.checkpointRows(h.limits, s.journal.snapshot.Position.JournalSequence+1, change.work.row.WorkID)
			if err != nil {
				return err
			}
			if err = s.checkpointCountFits(rows...); err != nil {
				return err
			}
			id, err := s.checkpointReserve("limit_claim", 2, 1, uint64(len(rows)))
			if err != nil {
				return err
			}
			if err = s.checkpointCommitLocked(id, "limits", false, true, rows...); err != nil {
				return err
			}
			*installs = append(*installs, func() {
				owner := h.limits
				w := owner.works[change.work.row.WorkID]
				owner.nextClaim = claim.row.ClaimID
				owner.reserved++
				owner.inFlight++
				owner.records++
				w.row.Reserved++
				w.row.InFlight++
				claim.owner, claim.work = owner, w
				w.claims = append(w.claims, claim)
				owner.checkpoint.claims[claim.row.ClaimID] = id
				a.checkpointClaim = claim
			})
		}
		r := &collaborationIntentRequest{context: context.Background(), work: change.work, intent: collaborationNativeIntent{kind: "assignment", assignment: a, lease: a.lease, correlation: Correlation{CollaborationID: h.id, WorkID: change.work.row.WorkID, Participant: a.row.Participant}}}
		if err := s.checkpointNativeIntentLocked(r); err != nil {
			return err
		}
		observer := r.checkpoint
		*installs = append(*installs, func() {
			observer.journal = h.journal
			observer.collaboration = h
			a.checkpointNative = observer
			a.checkpointPrompt = prompt
		})
	}
	return nil
}
func (h *Collaboration) checkpointPrepareDecisionSupervisor(s *Collaboration, r *coordinatorRecord, d CoordinatorDecision, installs *[]func()) error {
	if h.supervisor == nil {
		return nil
	}
	original := h.supervisor.byRequest[d.RequestID]
	if original == nil || original.decisionID != d.ID || original.checkpoint == nil {
		return nil
	}
	clone := *original
	observer := *original.checkpoint
	observer.h = s
	clone.checkpoint = &observer
	clone.record.Decision = &CoordinatorResult{Decision: copyCoordinatorDecision(d), RequestID: d.RequestID, ProposalID: d.ProposalID, State: d.Kind, Applied: true}
	if err := s.checkpointSupervisorLocked(&clone, "decision", nil); err != nil {
		return err
	}
	*installs = append(*installs, func() { observer.h = h; *original.checkpoint = observer })
	return nil
}

func (h *Collaboration) checkpointReserveDecisionLocked(d CoordinatorDecision) error {
	if h.journal == nil {
		return nil
	}
	b := h.journal.snapshot.Options.MaxRecordBytes
	id, err := h.journal.reserve("coordinator_decision", checkpointJournalBudget{Entries: 1, Bytes: b}, checkpointJournalBudget{Entries: 1, Bytes: b})
	if err == nil {
		err = h.journal.accept(id)
	}
	if err != nil {
		return err
	}
	if h.coordinator.checkpointAudits == nil {
		h.coordinator.checkpointAudits = make(map[string]string)
	}
	h.coordinator.checkpointAudits[d.ID] = id
	return nil
}
