package agents

import (
	"encoding/json"
	"reflect"
)

// Routing evidence describes original C2/C3 owners. It grants no authority and
// never duplicates a native attempt, permit, task identity or accounting charge.
type checkpointPeerDecision struct {
	ID, ProposalID, WorkID, Kind     string
	Request                          *checkpointCoordinatorRequest
	RepairRequest                    *checkpointCoordinatorRequest
	Key                              string
	CreatedAt, Deadline              checkpointTimestamp
	Expected, Observed               checkpointOwnerRevision
	Original                         checkpointOwnerRevision
	Source                           checkpointRecipient
	SourceTaskID, Group, TargetStage string
	Membership, Grant                uint64
	Candidates, Recipients           []checkpointRecipient
	Requested                        []string
	DeliveryIDs                      []string
	Proposed, Content, Reason        checkpointContentValue
}
type checkpointDeliveryRepair struct {
	RequestID, RootID, ParentID string
	Attempt                     uint64
	Deadline, RootDeadline      checkpointTimestamp
}
type checkpointDeliveryEvent struct {
	ID, Phase, BoundaryTaskID string
	Delivery                  checkpointDeliveryRecord
	Repair                    *checkpointDeliveryRepair
	Error                     checkpointSafeError
}
type checkpointDeliveryObserver struct {
	reservation string
	row         checkpointDeliveryEvent
}

func (h *Collaboration) checkpointPeerProposalRow(route *peerRoute) (checkpointStateRecord, error) {
	p := route.row.Proposal
	content, err := checkpointProjectText(h.journal.snapshot.Options.Content, "work_messages", p.Content, nil, p.Content != "", true)
	if err != nil {
		return checkpointStateRecord{}, err
	}
	v := checkpointProposalRecord{PipelineTargetStageID: route.pipelineTarget, ProposalID: p.ProposalID, WorkID: p.WorkID, AssignmentID: p.AssignmentID, Epoch: p.Epoch, Participant: p.Participant, AgentID: p.AgentID, TaskID: p.TaskID, Group: p.Group, Revision: checkpointProjectRevision(CoordinatorRevision{Peer: p.Revision}), Content: content, RetryContent: "omitted_requires_reconciliation"}
	v.Route = &checkpointPeerRouteState{Key: p.Key, Membership: p.MembershipRevision, Grant: p.GrantRevision, Requested: append([]string(nil), p.Recipients...), State: "pending", Error: checkpointSafeError{Category: "none"}}
	if content.State == "included" {
		v.RetryContent = "retained_requires_rebind"
	}
	if route.terminal {
		v.Route.State, v.Route.Error = route.row.State, checkpointClassifyError(route.row.Err)
	}
	if v.CreatedAt, err = checkpointTime(p.CreatedAt); err != nil {
		return checkpointStateRecord{}, err
	}
	if v.Deadline, err = checkpointTime(p.Deadline); err != nil {
		return checkpointStateRecord{}, err
	}
	for _, candidate := range p.Candidates {
		// The immutable admission chooses the candidate instance once. Later
		// assignment replacement cannot retarget this historical proposal.
		target := checkpointRecipient{Participant: candidate.Participant, AgentID: candidate.AgentID}
		for _, a := range allWorkAssignments(route.work) {
			if !a.row.Retired && a.row.Participant == target.Participant && a.row.AgentID == target.AgentID {
				target.AssignmentID, target.Epoch = a.row.AssignmentID, a.row.Epoch
				break
			}
		}
		v.Candidates = append(v.Candidates, target)
	}
	if route.checkpoint != nil {
		v.Candidates = route.checkpoint.row.Proposal.Candidates
	}
	return checkpointStateRecord{Kind: "proposal", ID: p.ProposalID, Proposal: &v}, nil
}

func (h *Collaboration) checkpointPeerProposalLocked(route *peerRoute) error {
	if h.journal == nil {
		return nil
	}
	row, err := h.checkpointPeerProposalRow(route)
	if err != nil {
		return err
	}
	if err = h.checkpointLifetimeFits(row); err != nil {
		return err
	}
	id, err := h.checkpointReserve("peer_proposal", 1, 1, 1)
	if err != nil {
		return err
	}
	record := checkpointJournalRecord{Owner: "peer", Kind: "peer_proposal", Mutation: "logical", Disposition: "applied", Error: checkpointSafeError{Category: "none"}}
	if err = h.checkpointRowsLocked(id, record, true, row); err != nil {
		_ = h.journal.cancel(id)
		return err
	}
	route.checkpoint = &checkpointStateOwner{id, row}
	return nil
}

func (h *Collaboration) checkpointPeerClosedLocked(route *peerRoute) {
	if route.checkpoint == nil {
		return
	}
	row, err := h.checkpointPeerProposalRow(route)
	if err == nil {
		record := checkpointJournalRecord{Owner: "peer", Kind: "peer_proposal", Mutation: "logical", Disposition: "applied", Terminal: true, Error: checkpointSafeError{Category: "none"}}
		err = h.checkpointRowsLocked(route.checkpoint.reservation, record, false, row)
	}
	if err != nil {
		h.checkpointFailLocked(err)
		return
	}
	route.checkpoint.row = row
}

func checkpointValidatePeerProposal(r checkpointJournalRecord, previous []checkpointJournalRecord) bool {
	if r.Kind != "peer_proposal" {
		for _, c := range r.Changes {
			if c.After != nil && c.After.Proposal != nil && c.After.Proposal.Route != nil {
				return false
			}
		}
		return true
	}
	if r.Owner != "peer" || r.Mutation != "logical" || r.Disposition != "applied" || len(r.Changes) != 1 || len(r.References) != 0 || r.Native != nil || r.Coordinator != nil || r.PeerDecision != nil || r.DeliveryEvent != nil || r.Callback != nil || r.StatusPolicy != nil || r.Supervisor != nil || r.ReplacementPreparation != nil || r.CoordinatorDecision != nil || r.Recovery != nil || r.RequestID+r.RootID+r.ParentID != "" || r.Attempt != 0 || r.Error != (checkpointSafeError{Category: "none"}) {
		return false
	}
	c := r.Changes[0]
	if c.After == nil || c.After.Proposal == nil || c.After.Proposal.Route == nil || c.After.ID != c.After.Proposal.ProposalID || r.Terminal != (c.After.Proposal.Route.State != "pending") || r.Terminal != (c.Before != nil) {
		return false
	}
	for _, old := range previous {
		for _, change := range old.Changes {
			if change.After != nil && change.After.Kind == "proposal" && change.After.ID == c.After.ID && old.ReservationID != r.ReservationID {
				return false
			}
		}
	}
	return true
}

func checkpointDeliveryTerminal(phase string) bool {
	return checkpointOneOf(phase, "delivered", "completed", "failed", "cancelled", "invalidated")
}

func checkpointDeliveryTask(records []checkpointJournalRecord, task string, binding checkpointTaskBinding) bool {
	for _, r := range records {
		if n := r.Native; n != nil && n.Physical.TaskID == task && task != "" && checkpointNativeBinding(n.Physical) == binding {
			return true
		}
	}
	return false
}

func checkpointPeerGraph(r checkpointJournalRecord, x *checkpointIdentityIndex, previous []checkpointJournalRecord) bool {
	p := r.PeerDecision
	if p == nil {
		return true
	}
	if !x.work(p.WorkID) || !x.recipient(p.WorkID, p.Source) || !checkpointDeliveryTask(previous, p.SourceTaskID, checkpointTaskBinding{p.WorkID, p.Source}) {
		return false
	}
	for _, request := range []*checkpointCoordinatorRequest{p.Request, p.RepairRequest} {
		if request == nil {
			continue
		}
		found := false
		for _, old := range previous {
			if q := old.Coordinator; q != nil && q.Phase == "admitted" && reflect.DeepEqual(q.Request, *request) {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	for _, target := range append(append([]checkpointRecipient(nil), p.Candidates...), p.Recipients...) {
		if !x.recipient(p.WorkID, target) {
			return false
		}
	}
	return true
}

func (p *checkpointPeerDecision) approved(i int) (checkpointDeliveryRecord, bool) {
	q := p.Request
	if p.Kind == "request_repair" {
		q = p.RepairRequest
	}
	source, proposal, task, request, purpose := p.Source, p.ProposalID, p.SourceTaskID, "", ""
	if q != nil {
		source, proposal, task, request = q.Source, q.ProposalID, q.TaskID, q.ID
	}
	if checkpointOneOf(p.Kind, "revise", "request_repair") {
		purpose = "repair"
		if q == nil || p.Recipients[i] != q.Source {
			return checkpointDeliveryRecord{}, false
		}
	}
	content := p.Proposed
	if checkpointOneOf(p.Kind, "redirect", "revise", "request_repair") {
		content = p.Content
	}
	want := checkpointDeliveryRecord{WorkID: p.WorkID, ProposalID: proposal, DecisionID: p.ID, RequestID: request, Sender: source, Recipient: p.Recipients[i], SenderTaskID: task, Purpose: purpose, State: "approved", Content: content}
	return want, true
}

func checkpointDeliveryAuthorization(v checkpointDeliveryEvent, records []checkpointJournalRecord) bool {
	for _, r := range records {
		if p := r.PeerDecision; p != nil && p.ID == v.Delivery.DecisionID {
			want := v.Delivery
			want.State, want.Mode, want.TaskID, want.ObligationID, want.Claimed, want.Settled = "approved", "", "", "", false, false
			for i, id := range p.DeliveryIDs {
				output, valid := p.approved(i)
				if valid && id == v.ID && reflect.DeepEqual(output, want) {
					return true
				}
			}
		}
	}
	return false
}

func checkpointValidateDelivery(r checkpointJournalRecord, previous []checkpointJournalRecord, content checkpointContentConfiguration, l checkpointReadLimits, maxHistory uint64) error {
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "delivery_history", nil) }
	if !checkpointValidatePeerProposal(r, previous) {
		return fail()
	}
	if (r.PeerDecision != nil || r.DeliveryEvent != nil) && (r.Native != nil || r.Coordinator != nil || r.Callback != nil || r.StatusPolicy != nil || len(r.Changes)+len(r.References) != 0 || r.RequestID+r.RootID+r.ParentID != "" || r.Attempt != 0 || r.Disposition != "observed") {
		return fail()
	}
	if p := r.PeerDecision; p != nil {
		if !checkpointRecordLabel(p.Key) || !p.CreatedAt.valid() || !p.CreatedAt.Present || !p.Deadline.valid() || !p.Deadline.Present || !checkpointLabelsAnyOrder(p.DeliveryIDs, l.MaxRecords) || len(p.DeliveryIDs) != len(p.Recipients) || !checkpointRecordStrings(reflect.ValueOf(p)) {
			return fail()
		}
		if r.Kind != "peer_decision" || r.Owner != "peer" || !r.Terminal || r.Mutation != "audit" || !checkpointRecordLabel(p.ID) || !checkpointRecordLabel(p.ProposalID) || !checkpointRecordLabel(p.WorkID) || !checkpointOneOf(p.Kind, "approve", "redirect", "reject", "revise", "request_repair", "update", "stop") || !checkpointRevisionValid(p.Expected) || p.Expected != p.Observed || !checkpointRevisionValid(p.Original) || !checkpointRecipientValid(p.Source) || !checkpointRecordLabel(p.SourceTaskID) || !checkpointOptionalLabel(p.Group) || !checkpointOptionalLabel(p.TargetStage) || p.Membership == 0 || p.Grant == 0 || uint64(len(p.Candidates)+len(p.Recipients)+len(p.Requested)) > l.MaxRecords {
			return fail()
		}
		if q := p.Request; q != nil && (q.WorkID != p.WorkID || q.ProposalID != p.ProposalID || q.Source != p.Source || q.TaskID != p.SourceTaskID || q.MembershipRevision != p.Membership || q.GrantRevision != p.Grant || q.Revision != p.Original || q.TargetStage != p.TargetStage || !reflect.DeepEqual(q.Candidates, p.Candidates)) {
			return fail()
		}
		if q := p.RepairRequest; q != nil && (p.Kind != "request_repair" || p.Request == nil || q.Kind != "review_repair" || q.WorkID != p.WorkID || q.Review == nil || q.Review.DecisionID != p.ID || q.Review.EvidenceID != p.ProposalID) {
			return fail()
		}
		for _, old := range previous {
			if old.PeerDecision != nil && old.PeerDecision.ID == p.ID || old.ReservationID == r.ReservationID {
				return fail()
			}
		}
		for _, value := range []checkpointContentValue{p.Proposed, p.Content, p.Reason} {
			if value.Category != "work_messages" || checkpointValidateContent(content, value) != nil {
				return fail()
			}
		}
		if !checkpointLabelsAnyOrder(p.Requested, l.MaxRecords) || checkpointOneOf(p.Kind, "reject", "update", "stop") && len(p.Recipients) != 0 {
			return fail()
		}
		seen := map[checkpointRecipient]bool{}
		for _, target := range append(append([]checkpointRecipient(nil), p.Candidates...), p.Recipients...) {
			if !checkpointRecipientValid(target) {
				return fail()
			}
		}
		for i, target := range p.Recipients {
			_, valid := p.approved(i)
			if seen[target] || !valid {
				return fail()
			}
			seen[target] = true
		}

		if p.Kind == "approve" && !reflect.DeepEqual(p.Candidates, p.Recipients) {
			return fail()
		}
	} else if r.Kind == "peer_decision" {
		return fail()
	}
	v := r.DeliveryEvent
	if v == nil {
		if r.Kind == "peer_delivery" {
			return fail()
		}
		return nil
	}
	terminal := checkpointDeliveryTerminal(v.Phase)
	if v.Delivery.Claimed || v.Delivery.ObligationID != "" || r.Kind != "peer_delivery" || r.Owner != "peer" || r.Mutation != "physical" || r.Terminal != terminal || !checkpointRecordLabel(v.ID) || !checkpointOptionalLabel(v.BoundaryTaskID) || v.Delivery.State != v.Phase || !v.Error.valid() || r.Error != v.Error || r.PeerDecision != nil {
		return fail()
	}
	if err := checkpointValidateStateRecord(checkpointStateRecord{Kind: "delivery", ID: v.ID, Version: 1, Delivery: &v.Delivery}, content, l); err != nil {
		return err
	}
	if q := v.Repair; q != nil {
		if v.Delivery.Purpose != "repair" || v.Delivery.RequestID != q.RequestID || !checkpointRecordLabel(q.RequestID) || !checkpointRecordLabel(q.RootID) || !checkpointOptionalLabel(q.ParentID) || !checkpointOwnerCounts(q.Attempt) || !q.Deadline.valid() || !q.RootDeadline.valid() {
			return fail()
		}
	} else if v.Delivery.Purpose == "repair" {
		return fail()
	}
	var prior *checkpointDeliveryEvent
	count := uint64(0)
	for _, old := range previous {
		if x := old.DeliveryEvent; x != nil && x.ID == v.ID {
			if old.ReservationID != r.ReservationID || old.Terminal {
				return fail()
			}
			prior, count = x, count+1
		} else if old.ReservationID == r.ReservationID {
			return fail()
		}
	}
	if count+1 > maxHistory || !terminal && count+1 >= maxHistory {
		return fail()
	}
	if prior == nil {
		if v.Phase != "approved" || v.BoundaryTaskID != "" || v.Delivery.Mode != "" || v.Delivery.Claimed || v.Delivery.Settled || !checkpointDeliveryAuthorization(*v, previous) || v.Repair != nil && !checkpointDeliveryRepairSource(*v.Repair, previous) {
			return fail()
		}
		return nil
	}
	want := *prior
	want.Phase, want.Error, want.BoundaryTaskID = v.Phase, v.Error, v.BoundaryTaskID
	want.Delivery.State, want.Delivery.Mode, want.Delivery.TaskID, want.Delivery.ObligationID, want.Delivery.Claimed, want.Delivery.Settled = v.Delivery.State, v.Delivery.Mode, v.Delivery.TaskID, v.Delivery.ObligationID, v.Delivery.Claimed, v.Delivery.Settled
	if !reflect.DeepEqual(want, *v) || prior.BoundaryTaskID != "" && prior.BoundaryTaskID != v.BoundaryTaskID {
		return fail()
	}
	switch v.Phase {
	case "waiting":
		if prior.Phase != "approved" || v.Delivery.Mode != "" || !checkpointDeliveryTask(previous, v.BoundaryTaskID, checkpointTaskBinding{v.Delivery.WorkID, v.Delivery.Recipient}) {
			return fail()
		}
	case "dispatching":
		if !checkpointOneOf(prior.Phase, "approved", "waiting") || v.Delivery.Mode != "turn" || v.Delivery.TaskID != "" || v.Delivery.Settled {
			return fail()
		}
	case "delivered":
		if prior.Phase != "waiting" || v.Delivery.Mode != "tool" || v.Delivery.TaskID != v.BoundaryTaskID || !v.Delivery.Settled {
			return fail()
		}
	default:
		if !terminal || !v.Delivery.Settled || v.Phase == "completed" && v.Delivery.Mode != "turn" {
			return fail()
		}
		if v.Delivery.Mode == "turn" {
			found, entered := false, false
			for _, old := range previous {
				if n := old.Native; n != nil && n.DeliveryID == v.ID {
					entered = true
					found = found || n.Phase == "waited" && n.Physical.TaskID == v.Delivery.TaskID
				}
			}
			if !found && (entered || v.Delivery.TaskID != "" || v.Phase == "completed") {
				return fail()
			}
		}
	}
	return nil
}

func checkpointDeliveryNative(v *checkpointNativeRecord, previous []checkpointJournalRecord) bool {
	if v == nil || v.DeliveryID == "" {
		return true
	}
	if !checkpointRecordLabel(v.DeliveryID) {
		return false
	}
	found := false
	for _, r := range previous {
		if n := r.Native; n != nil && n.DeliveryID == v.DeliveryID && n.IntentID != v.IntentID {
			return false
		}
		if d := r.DeliveryEvent; d != nil && d.ID == v.DeliveryID && d.Phase == "dispatching" {
			found = checkpointNativeBinding(v.Physical) == (checkpointTaskBinding{d.Delivery.WorkID, d.Delivery.Recipient})
		}
	}
	return found
}

func checkpointDeliveryRepairSource(v checkpointDeliveryRepair, records []checkpointJournalRecord) bool {
	for _, old := range records {
		if q := old.Coordinator; q != nil && q.Request.ID == v.RequestID && q.Request.RootID == v.RootID && q.Request.ParentID == v.ParentID && q.Request.Attempt == v.Attempt && q.Request.RootDeadline == v.RootDeadline && (q.Request.Deadline == v.Deadline || q.WaitDeadline == v.Deadline) {
			return true
		}
	}
	return false
}

func checkpointAppendDelivery(j *checkpointJournal, reservation string, v checkpointDeliveryEvent) error {
	r := checkpointJournalRecord{Owner: "peer", Kind: "peer_delivery", Mutation: "physical", Disposition: "observed"}
	r.DeliveryEvent, r.Error = &v, v.Error
	r.Terminal = checkpointDeliveryTerminal(v.Phase)
	return (&Collaboration{journal: j}).checkpointRowsLocked(reservation, r, v.Phase == "approved")
}

func (h *Collaboration) checkpointObserveDeliveryLocked(d *peerDelivery, row PeerDelivery, boundary string, safe checkpointSafeError) error {
	o := d.checkpoint
	if o == nil || o.row.Phase == row.State {
		return nil
	}
	v := o.row
	v.Phase, v.BoundaryTaskID, v.Error = row.State, boundary, safe
	v.Delivery.State, v.Delivery.Mode, v.Delivery.TaskID = row.State, row.Mode, row.TaskID
	v.Delivery.Settled = checkpointDeliveryTerminal(row.State)
	if err := checkpointAppendDelivery(h.journal, o.reservation, v); err != nil {
		h.checkpointFailLocked(err)
		return err
	}
	o.row = v
	return nil
}

// Prepare routing evidence on the shared detached journal. Only original C2/C3
// owners install the prepared rows; this observation creates no recovered right.
func (h *Collaboration) checkpointRoutingLocked(j *checkpointJournal, route *peerRoute, d PeerDecision, expected, observed CoordinatorRevision, request, repairRequest *checkpointCoordinatorRequest, plan *peerCommitPlan, repair *CoordinatorRepair) error {
	p := route.row.Proposal
	var texts [3]checkpointContentValue
	for i, text := range []string{p.Content, d.Content, d.Reason} {
		value, err := checkpointProjectText(j.snapshot.Options.Content, "work_messages", text, nil, text != "", true)
		if err != nil {
			return err
		}
		texts[i] = value
	}
	var assignments []WorkAssignmentSnapshot
	for _, a := range allWorkAssignments(route.work) {
		assignments = append(assignments, a.row)
	}
	v := checkpointPeerDecision{ID: d.ID, ProposalID: p.ProposalID, WorkID: p.WorkID, Kind: d.Kind, Key: p.Key, Expected: checkpointProjectRevision(expected), Observed: checkpointProjectRevision(observed), Original: checkpointProjectRevision(CoordinatorRevision{Peer: p.Revision}), Source: checkpointRecipient{p.Participant, p.AgentID, p.AssignmentID, p.Epoch}, SourceTaskID: p.TaskID, Group: p.Group, TargetStage: route.pipelineTarget, Membership: p.MembershipRevision, Grant: p.GrantRevision, Candidates: checkpointCoordinatorTargets(p.Candidates, assignments, route.pipelineTarget), Requested: append([]string(nil), p.Recipients...), Proposed: texts[0], Content: texts[1], Reason: texts[2], Request: request, RepairRequest: repairRequest}
	if request != nil {
		v.Original = request.Revision
		v.Candidates = request.Candidates
	}
	var err error
	v.CreatedAt, err = checkpointTime(p.CreatedAt)
	if err != nil {
		return err
	}
	v.Deadline, err = checkpointTime(p.Deadline)
	if err != nil {
		return err
	}
	if len(plan.prepared) == 0 {
		for i := range plan.leases {
			plan.prepared = append(plan.prepared, h.peerPrepareDeliveryLocked(route, *plan, i, repair))
		}
	}
	for i, delivery := range plan.prepared {
		v.Recipients = append(v.Recipients, checkpointRecipient{delivery.row.Participant, delivery.row.AgentID, delivery.row.AssignmentID, delivery.row.Epoch})
		row, valid := v.approved(i)
		if !valid {
			return checkpointFailure(errCheckpointInvalid, "delivery_approval", nil)
		}
		event := checkpointDeliveryEvent{ID: delivery.row.ID, Phase: "approved", Delivery: row, Error: checkpointSafeError{Category: "none"}}
		if q := delivery.row.Repair; q != nil {
			deadline, e := checkpointTime(q.Deadline)
			if e != nil {
				return e
			}
			root, e := checkpointTime(q.RootDeadline)
			if e != nil || q.Attempt < 0 {
				return checkpointFailure(errCheckpointInvalid, "delivery_repair", e)
			}
			event.Repair = &checkpointDeliveryRepair{q.RequestID, q.RootID, q.ParentID, uint64(q.Attempt), deadline, root}
		}
		n := j.snapshot.Options.MaxRecordBytes
		raw, _ := json.Marshal(event)
		if uint64(len(raw)) > n || n-uint64(len(raw)) < 4096 || j.snapshot.Options.MaxRecordHistory < 4 {
			return checkpointFailure(errCheckpointLimit, "delivery_terminal_envelope", nil)
		}
		id, err := j.reserve("delivery", checkpointJournalBudget{Entries: 3, Bytes: 3 * n, Physical: 3, History: 3}, checkpointJournalBudget{Entries: 1, Bytes: n, Physical: 1, History: 1})
		if err != nil {
			return err
		}
		delivery.checkpoint = &checkpointDeliveryObserver{reservation: id, row: event}
		v.DeliveryIDs = append(v.DeliveryIDs, delivery.row.ID)
	}
	n := j.snapshot.Options.MaxRecordBytes
	id, err := j.reserve("peer_decision", checkpointJournalBudget{Entries: 1, Bytes: n}, checkpointJournalBudget{Entries: 1, Bytes: n, History: 1})
	if err != nil {
		return err
	}
	if err = (&Collaboration{journal: j}).checkpointRowsLocked(id, checkpointJournalRecord{Owner: "peer", Kind: "peer_decision", Mutation: "audit", Disposition: "observed", Terminal: true, PeerDecision: &v, Error: checkpointSafeError{Category: "none"}}, true); err != nil {
		return err
	}
	for _, delivery := range plan.prepared {
		if err = checkpointAppendDelivery(j, delivery.checkpoint.reservation, delivery.checkpoint.row); err != nil {
			return err
		}
	}
	return nil
}
func (h *Collaboration) checkpointPeerCommitLocked(route *peerRoute, d PeerDecision, plan peerCommitPlan) error {
	b, err := h.journal.beginBatch()
	if err != nil {
		return err
	}
	defer b.abort()
	if err = h.checkpointRoutingLocked(b.draft, route, d, CoordinatorRevision{Peer: d.Revision}, CoordinatorRevision{Peer: d.Revision}, nil, nil, &plan, nil); err != nil {
		return err
	}
	b.commit()
	h.peerApplyLocked(route, plan)
	return nil
}
