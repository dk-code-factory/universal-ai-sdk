package agents

import (
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// h.mu owns these original records and reservation identities. Journal producerMu
// serializes their cuts with native owners; no callback executes in either span.
type checkpointStateOwner struct {
	reservation string
	row         checkpointStateRecord
}
type checkpointRuntimeOwners struct {
	native          map[*collaborationIntentRequest]*checkpointNativeObserver
	callbacks       map[*checkpointCallbackObserver]*collaborationCallback
	limitWorks      map[string]string
	capabilities    map[string]checkpointStateOwner
	metadataUnknown map[string]bool
	decisionID      string
	failed          bool
	lifecycle       string
	members         map[*collaborationLease]checkpointStateOwner
	works           map[*collaborationWork]checkpointStateOwner
	pendingWorks    map[*collaborationWork]*checkpointWorkRecord
}

func (h *Collaboration) checkpointReserve(kind string, normal, terminal, history uint64) (string, error) {
	j := h.journal
	b := j.snapshot.Options.MaxRecordBytes
	return j.reserve(kind, checkpointJournalBudget{Entries: normal, Bytes: normal * b, History: normal * history}, checkpointJournalBudget{Entries: terminal, Bytes: terminal * b, History: terminal * history})
}

// checkpointCommitLocked preflights the entire original mutation before accepting
// its provisional reservation. A failure leaves it cancellable without history.
func (h *Collaboration) checkpointCommitLocked(id, kind string, terminal, claim bool, rows ...checkpointStateRecord) error {
	return h.checkpointRowsLocked(id, checkpointJournalRecord{CapabilityDecisionID: h.checkpointOwners.decisionID, Owner: "collaboration", Kind: kind, Mutation: "logical", Disposition: "applied", Terminal: terminal, Error: checkpointSafeError{Category: "none"}}, claim, rows...)
}
func (h *Collaboration) checkpointRowsLocked(id string, record checkpointJournalRecord, claim bool, rows ...checkpointStateRecord) error {
	j := h.journal
	j.producerMu.Lock()
	defer j.producerMu.Unlock()
	j.mu.Lock()
	position := j.snapshot.Position
	before := append([]checkpointStateRecord(nil), j.rows...)
	j.mu.Unlock()
	changes := []checkpointJournalChange{}
	for _, row := range rows {
		row.Version = 1
		var old *checkpointStateRecord
		if i := slices.IndexFunc(before, func(v checkpointStateRecord) bool { return v.Kind == row.Kind && v.ID == row.ID }); i >= 0 {
			old = &before[i]
			row.Version = old.Version
		}
		if old != nil && reflect.DeepEqual(*old, row) && !(row.Metadata != nil && (record.Terminal || claim)) {
			continue
		}
		if old != nil {
			row.Version++
		}
		copy := row
		changes = append(changes, checkpointJournalChange{Before: old, After: &copy})
	}
	if len(changes) == 0 && record.Kind != "limits_settled" && record.Kind != "assignment_return" && record.Kind != "liveness_settled" && record.StatusPolicy == nil && record.PeerDecision == nil && record.DeliveryEvent == nil && record.Supervisor == nil && record.ReplacementPreparation == nil && record.CoordinatorDecision == nil && record.HistoricalDisposition == nil {
		if claim {
			return j.cancel(id)
		}
		return nil
	}
	name := newID()
	record.ID, record.TransactionID, record.Before, record.Changes = name, name, position, changes
	stage, err := j.stage(id, record)
	if err != nil {
		return err
	}
	tx, err := j.transactionClaim(stage, claim)
	if err != nil {
		return err
	}
	tx.commit()
	return nil
}

// The controller lock is held by both original attachment paths.
func (h *Collaboration) checkpointAttachLocked(alias, role string, lease *collaborationLease, membership, grant uint64, configuration ...checkpointStateRecord) error {
	if h.journal == nil {
		return nil
	}
	c := lease.agent.c
	v := checkpointParticipantRecord{Role: role, Ancestry: "external", CatalogVersion: 1, Participant: alias, AgentID: c.id, SourceAgentID: c.lineage.SourceAgentID, RootAgentID: c.lineage.RootAgentID, Depth: uint64(c.lineage.Depth), MembershipRevision: membership, LeaseRevision: lease.revision, GrantRevision: grant, Current: true}
	if c.collaborationTools != nil && c.collaborationTools.catalog != nil {
		v.Operations = append([]string(nil), c.collaborationTools.catalog.order...)
	}
	row := checkpointStateRecord{Kind: "participant", ID: c.id, Participant: &v}
	rows := []checkpointStateRecord{row}
	if c.collaborationTools != nil {
		rows = append(rows, checkpointOperation(alias, lease, grant, c.collaborationTools.grants, "active"))
	}
	if err := h.checkpointLifetimeFits(row, rows[1:]...); err != nil {
		return err
	}
	rows = append(rows, configuration...)
	// Installed groups become graph-resolvable only after their real aliases
	// are indexed. Publish them with the binding, never in a later fallible cut.
	if h.peers != nil {
		h.journal.mu.Lock()
		names := make([]string, 0, len(h.peers.groups))
		for name := range h.peers.groups {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			aliases := h.peers.groups[name]
			known := !slices.ContainsFunc(aliases, func(member string) bool {
				return member != alias && !slices.ContainsFunc(h.journal.rows, func(r checkpointStateRecord) bool {
					return r.Participant != nil && r.Participant.Participant == member
				})
			})
			if known && !slices.ContainsFunc(h.journal.rows, func(r checkpointStateRecord) bool { return r.Kind == "group" && r.ID == name }) {
				rows = append(rows, checkpointStateRecord{Kind: "group", ID: name, Group: &checkpointGroupRecord{Name: name, Participants: slices.Clone(aliases), Revision: h.peers.groupRevision}})
			}
		}
		h.journal.mu.Unlock()
	}
	id, err := h.checkpointReserve("membership", 1, 1, uint64(len(rows)))
	if err != nil {
		return err
	}
	err = h.checkpointCommitLocked(id, "membership", false, true, rows...)
	if err != nil {
		_ = h.journal.cancel(id)
		return err
	}
	h.checkpointOwners.members[lease] = checkpointStateOwner{id, row}
	return nil
}
func (h *Collaboration) checkpointReleaseLocked(lease *collaborationLease, revision uint64) {
	if h.journal == nil {
		return
	}
	owner, ok := h.checkpointOwners.members[lease]
	if !ok {
		return
	}
	v := *owner.row.Participant
	v.Current, v.Retired, v.MembershipRevision = false, true, revision
	owner.row.Participant = &v
	rows := []checkpointStateRecord{owner.row}
	if state := lease.agent.c.collaborationTools; state != nil {
		rows = append(rows, checkpointOperation(v.Participant, lease, state.grantRevision, state.grants, "revoked"))
	}
	if err := h.checkpointCommitLocked(owner.reservation, "membership", true, false, rows...); err != nil {
		h.checkpointFailLocked(err)
	}
	delete(h.checkpointOwners.members, lease)
}

// The coordinator owns h.mu and its complete controller read set. Preflight
// every membership effect on detached journal containers before publishing any.
func (h *Collaboration) checkpointMembershipBatchLocked(effects []CoordinatorMembership, leases map[string]*collaborationLease) error {
	if h.journal == nil || len(effects) == 0 {
		return nil
	}
	b, err := h.journal.beginBatch()
	if err != nil {
		return err
	}
	defer b.abort()
	if err := b.charge(uint64(len(h.checkpointOwners.members)) * 1024); err != nil {
		return err
	}
	copy := b.draft
	shadow := &Collaboration{journal: copy, checkpointOwners: &checkpointRuntimeOwners{members: maps.Clone(h.checkpointOwners.members)}, peers: h.peers}
	for i, effect := range effects {
		if effect.Detach {
			shadow.checkpointReleaseLocked(h.leases[effect.Participant], h.membershipRevision+uint64(i)+1)
			if shadow.err != nil {
				return shadow.err
			}
		} else {
			lease := leases[effect.Participant]
			if err := shadow.checkpointAttachLocked(effect.Participant, "participant", lease, lease.revision, lease.agent.c.collaborationTools.grantRevision+1); err != nil {
				return err
			}
		}
	}
	b.commit()
	h.checkpointOwners.members = shadow.checkpointOwners.members
	return nil
}

// Admission must fit a complete later before/after update, including the
// longest bounded error fields and counter encodings, not just its first row.
func (h *Collaboration) checkpointLifetimeFits(row checkpointStateRecord, additional ...checkpointStateRecord) error {
	if row.Work != nil {
		v := *row.Work
		v.OwnerRevision, v.ActivationSequence, v.TerminalRevision = ^uint64(0), ^uint64(0), ^uint64(0)
		v.State, v.Publication, v.TerminalID = "completed", "not_ready", newID()
		v.Error = checkpointSafeError{Category: strings.Repeat("x", 256), Cancellation: "cancelled", Infrastructure: "collaboration_limit"}
		row.Work = &v
	} else if row.Profile != nil {
		v := *row.Profile
		v.Phase, v.Value = "committed", checkpointOmission("reports", true, true, false)
		v.Error = checkpointClassifyError(checkpointFailure(errCheckpointLimit, "pipeline_return", nil))
		v.Consumed, v.Selected = nil, nil
		for _, edge := range h.pipeline.Graph.graph.Edges {
			if edge.To == v.StageID {
				v.Consumed = append(v.Consumed, edge.ID)
			}
			if edge.From == v.StageID {
				v.Selected = append(v.Selected, edge.ID)
			}
		}
		row.Profile = &v
	} else if row.Proposal != nil {
		v, state := *row.Proposal, *row.Proposal.Route
		state.State = "cancelled"
		state.Error = checkpointSafeError{Category: strings.Repeat("x", 256), Cancellation: "cancelled", Infrastructure: "collaboration_limit"}
		v.Route, row.Proposal = &state, &v
	} else {
		v := *row.Participant
		v.MembershipRevision, v.GrantRevision, v.Current, v.Retired = ^uint64(0), ^uint64(0), false, false
		row.Participant = &v
	}
	row.Version = ^uint64(0)
	position := checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
	id := newID()
	r := checkpointJournalRecord{ID: id, TransactionID: id, ReservationID: "reservation-18446744073709551615", Owner: "collaboration", Kind: "membership", Mutation: "logical", Disposition: "applied", Before: position, After: position, Sequence: ^uint64(0), Changes: []checkpointJournalChange{{Before: &row, After: &row}}, Error: checkpointSafeError{Category: "none"}}
	if row.Profile != nil {
		r.Kind, r.CapabilityDecisionID = "pipeline", newID()
	}
	if row.Proposal != nil {
		r.Kind, r.Owner = "peer_proposal", "peer"
	}
	for _, other := range additional {
		other.Version = ^uint64(0)
		v := *other.Grant
		v.GrantRevision = ^uint64(0)
		v.State = "revoked"
		other.Grant = &v
		r.Changes = append(r.Changes, checkpointJournalChange{Before: &other, After: &other})
	}
	limit := h.journal.snapshot.Options.MaxRecordBytes
	if _, err := checkpointCopyData(r, limit); err != nil {
		return err
	}
	raw, err := json.Marshal(r)
	if err != nil || uint64(len(raw)) > limit {
		return checkpointFailure(errCheckpointLimit, "work_update_bytes", nil)
	}
	return nil
}

// Admission projects the already created original deadline, before work becomes
// visible or any native intent can be enqueued. No future membership is inferred.
func (h *Collaboration) checkpointAdmitLocked(w *collaborationWork, timeout int64, revision CoordinatorRevision) error {
	if h.journal == nil || h.liveness == nil && h.limits == nil {
		return h.checkpointAdmitStateLocked(w, timeout, revision)
	}
	var countCost uint64
	if h.limits != nil {
		countCost = h.limits.checkpointCost()
	}
	var installs []func()
	err := h.checkpointCapabilityBatchLocked(func(s *Collaboration) error {
		s.limits, s.deliverySequence = h.limits, h.deliverySequence
		if err := s.checkpointAdmitStateLocked(w, timeout, revision); err != nil {
			return err
		}
		if h.liveness == nil {
			return nil
		}
		return h.checkpointLivenessAdmit(s, w, &installs)
	}, countCost)
	if err == nil {
		for _, install := range installs {
			install()
		}
	}
	return err
}

func (h *Collaboration) checkpointAdmitStateLocked(w *collaborationWork, timeout int64, roomRevision CoordinatorRevision) error {
	if h.journal == nil {
		return nil
	}
	deadline, _ := w.context.Deadline()
	if !w.limitDeadline.IsZero() {
		deadline = w.limitDeadline
	}
	stamp, err := checkpointTime(deadline)
	if err != nil {
		return err
	}
	goal, err := checkpointProjectText(h.journal.snapshot.Options.Content, "work_messages", w.row.Goal, nil, true, true)
	if err != nil {
		return err
	}
	v := checkpointWorkRecord{OwnerRevision: 1, WorkID: w.row.WorkID, Mode: "legacy", State: "pending", AdmissionSequence: h.deliverySequence + 1, AdmissionRevision: 1, Deadline: stamp, TimeoutNanoseconds: timeout, Publication: "not_ready", Goal: goal, Error: checkpointSafeError{Category: "none"}}
	var assignments []*assignedAssignment
	if w.assigned != nil {
		v.Mode = "assigned"
		v.OwnerRevision = w.assigned.row.Revision
		v.RoomRevision = checkpointProjectRevision(roomRevision)
		assignments = w.assigned.assignments
	}
	if w.pipeline != nil {
		v.Mode = "pipeline"
	}
	if w.legacyOwner != nil {
		assignments = append(assignments, w.legacyOwner)
	}
	if h.limits != nil {
		r := h.limits.works[w.row.WorkID]
		if r != nil {
			v.MaxNativeAttempts = uint64(r.row.Effective.MaxNativeAttempts)
			v.MaxRepairsPerRoot = uint64(r.row.Effective.MaxRepairsPerRoot)
		}
	}
	row := checkpointStateRecord{Kind: "work", ID: w.row.WorkID, Work: &v}
	if err := h.checkpointLifetimeFits(row); err != nil {
		return err
	}
	rows := []checkpointStateRecord{row}
	if h.limits != nil {
		count, e := h.limits.checkpointRows(nil, h.journal.snapshot.Position.JournalSequence+1, w.row.WorkID)
		if e != nil {
			return e
		}
		if e = h.checkpointCountFits(count...); e != nil {
			return e
		}
		rows = append(rows, count...)
	}
	for _, a := range assignments {
		snapshot := a.row
		snapshot.Unowned = a.lease == nil
		projected, e := checkpointProjectAssignment(h.journal.snapshot.Options.Content, w.row.WorkID, snapshot, a.content)
		if e != nil {
			return e
		}
		rows = append(rows, checkpointStateRecord{Kind: "assignment", ID: a.row.AssignmentID + "-" + strconv.FormatUint(a.row.Epoch, 10), Assignment: &projected})
	}
	id, err := h.checkpointReserve("work", 5, 1, uint64(len(rows)))
	if err != nil {
		return err
	}
	err = h.checkpointCommitLocked(id, "work", false, true, rows...)
	if err != nil {
		_ = h.journal.cancel(id)
		return err
	}
	if h.limits != nil {
		terminal, e := h.checkpointReserve("limit_work", 1, 1, 1)
		if e != nil {
			return e
		}
		if e = h.journal.accept(terminal); e != nil {
			return e
		}
		if h.checkpointOwners.limitWorks == nil {
			h.checkpointOwners.limitWorks = map[string]string{}
		}
		h.checkpointOwners.limitWorks[w.row.WorkID] = terminal
	}
	h.checkpointOwners.works[w] = checkpointStateOwner{id, row}
	return nil
}

// Terminal semantic identity and its original safe error freeze at the first
// terminal owner transition. Only physical settlement/publication can follow.
func (h *Collaboration) checkpointWorkLocked(w *collaborationWork, state string, cancelled, settled bool, publication string, cause error) {
	if h.journal == nil {
		return
	}
	owner, ok := h.checkpointOwners.works[w]
	if !ok {
		return
	}
	v := *owner.row.Work
	if pending := h.checkpointOwners.pendingWorks[w]; pending != nil {
		v = *pending
	}
	terminal := checkpointOneOf(v.State, "completed", "failed", "cancelled")
	if !terminal {
		if state != "" {
			v.State = state
		}
		v.CancellationRequested = cancelled
		if w.assigned != nil {
			v.OwnerRevision = w.assigned.row.Revision
			if state != "" && state != string(w.assigned.row.Status) && v.OwnerRevision != ^uint64(0) {
				v.OwnerRevision++
			}
		}
		if checkpointOneOf(v.State, "completed", "failed", "cancelled") {
			v.TerminalID = newID()
			v.TerminalRevision = v.OwnerRevision
			v.Error = checkpointClassifyError(cause)
		}
	}
	if w.delivery.ActivationSequence != 0 && !terminal {
		v.ActivationSequence = w.delivery.ActivationSequence
	}
	// Preserve the original work owner settlement. Independent callback physical
	// receipts may still be pending after a fixed protocol releases its counters.
	v.Settled = v.Settled || settled
	if publication != "" {
		v.Publication = publication
	}
	owner.row.Work = &v
	if err := h.checkpointCommitLocked(owner.reservation, "work", settled, false, owner.row); err != nil {
		// Cleanup retries the original terminal intent without exposing it as
		// accepted state to independent status-policy transactions.
		if h.checkpointOwners.pendingWorks == nil {
			h.checkpointOwners.pendingWorks = make(map[*collaborationWork]*checkpointWorkRecord)
		}
		h.checkpointOwners.pendingWorks[w] = &v
		h.checkpointFailLocked(err)
		return
	}
	h.checkpointOwners.works[w] = owner
	delete(h.checkpointOwners.pendingWorks, w)
}

// Recipe evidence has its own finite journal admission. It cannot consume the
// original work's protected publication and terminal credit.
func (h *Collaboration) checkpointRecipeRevisionLocked(w *collaborationWork, revision uint64) error {
	if h.journal == nil {
		return nil
	}
	owner := h.checkpointOwners.works[w]
	v := *owner.row.Work
	v.OwnerRevision = revision
	owner.row.Work = &v
	id, err := h.checkpointReserve("recipe_work", 1, 1, 1)
	if err != nil {
		return err
	}
	if err = h.checkpointCommitLocked(id, "work", true, true, owner.row); err != nil {
		_ = h.journal.cancel(id)
		return err
	}
	h.checkpointOwners.works[w] = owner
	return nil
}
func (h *Collaboration) checkpointFailLocked(err error) {
	// Cleanup must continue even when journal bounds are exhausted. This is a
	// lifecycle failure, never evidence of complete or durably captured ownership.
	if h.err == nil {
		h.err = err
	}
	h.checkpointOwners.failed = true
	h.accepting = false
	h.signal()
}
func (h *Collaboration) checkpointLifecycleLocked(intake, reason string, stopping, done bool, cause error) {
	if h.journal == nil {
		return
	}
	if done && h.limits != nil && h.limits.checkpoint != nil {
		h.limits.checkpoint.finish()
	}
	incarnation := ""
	if h.recovery != nil {
		incarnation = h.recovery.Incarnation
	}
	v := checkpointLifecycleRecord{Incarnation: incarnation, Intake: intake, Reason: reason, Stopping: stopping, Done: done, Error: checkpointClassifyError(cause)}
	if err := h.checkpointCommitLocked(h.checkpointOwners.lifecycle, "lifecycle", done, false, checkpointStateRecord{Kind: "lifecycle", ID: "lifecycle", Lifecycle: &v}); err != nil {
		h.checkpointFailLocked(err)
	}
}
func checkpointStopReason(err error) string {
	switch err {
	case nil:
		return "host"
	case context.Canceled:
		return "cancelled"
	case context.DeadlineExceeded:
		return "deadline"
	case ErrCollaborationOverflow:
		return "overflow"
	case ErrClosed:
		return "closed"
	case ErrWorkLimit:
		return "limit"
	}
	return "failed"
}
