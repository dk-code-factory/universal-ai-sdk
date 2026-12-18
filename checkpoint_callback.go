package agents

import (
	"encoding/json"
	"reflect"
	"strings"
)

// These facts belong to the original operation ticket, independently of its
// protocol/scheduling occupancy. They contain no tool arguments or results.
type checkpointCallbackRecord struct {
	ID                 string                   `json:"id"`
	CollaborationID    string                   `json:"collaborationId"`
	Operation          string                   `json:"operation"`
	MembershipRevision uint64                   `json:"membershipRevision"`
	GrantRevision      uint64                   `json:"grantRevision"`
	Protocol           bool                     `json:"protocol"`
	Phase              string                   `json:"phase"`
	Incomplete         bool                     `json:"incomplete,omitempty"`
	Physical           checkpointPhysicalRecord `json:"physical"`
}

type checkpointCallbackObserver struct {
	h           *Collaboration // h.mu owns all observer fields, including late return.
	reservation string
	row         checkpointCallbackRecord
	err         error
	terminal    bool
}

func checkpointCallbackPhysical(p checkpointPhysicalRecord, phase string, safe checkpointSafeError) checkpointPhysicalRecord {
	switch phase {
	case "invoked":
		p.Phase, p.Invoked, p.Effects = "running", true, "unknown"
	case "released":
		p.ProtocolReleased = true
	case "returned":
		p.Phase, p.Returned, p.Settled, p.Error = "settled", true, true, safe
	}
	return p
}

func checkpointValidateCallback(r checkpointJournalRecord, previous []checkpointJournalRecord, content checkpointContentConfiguration, l checkpointReadLimits, maxHistory uint64) error {
	v := r.Callback
	if v == nil {
		if r.Kind == "callback" {
			return checkpointFailure(errCheckpointInvalid, "callback_payload", nil)
		}
		return nil
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "callback_history", nil) }
	p := v.Physical
	if !checkpointRecordLabel(v.ID) || !checkpointRecordLabel(v.CollaborationID) || !checkpointRecordLabel(v.Operation) || v.MembershipRevision == 0 || v.GrantRevision == 0 || !checkpointRecordLabel(p.WorkID) || !checkpointRecordLabel(p.Participant) || !checkpointRecordLabel(p.AgentID) || !checkpointRecordLabel(p.TaskID) || p.Owner != "work" || p.Kind != "callback" || r.Native != nil || r.Owner != "work" || r.Kind != "callback" || r.Mutation != "physical" || r.Disposition != "observed" || len(r.Changes) != 0 || len(r.References) != 0 || r.RequestID != "" || r.ParentID != "" || r.RootID != "" || r.Attempt != 0 || r.Terminal != (v.Phase == "returned") || r.Error != p.Error {
		return fail()
	}
	if err := checkpointValidateStateRecord(checkpointStateRecord{Kind: "physical", ID: v.ID, Version: 1, Physical: &p}, content, l); err != nil {
		return err
	}
	var prior *checkpointCallbackRecord
	var count uint64
	for _, old := range previous {
		c := old.Callback
		if c != nil && c.ID == v.ID {
			if old.ReservationID != r.ReservationID {
				return fail()
			}
			prior = c
			count++
		} else if old.ReservationID == r.ReservationID {
			return fail()
		}
	}
	if count+1 > maxHistory || !r.Terminal && count+1 >= maxHistory {
		return fail()
	}
	before := checkpointPhysicalRecord{WorkID: p.WorkID, AssignmentID: p.AssignmentID, Epoch: p.Epoch, Participant: p.Participant, AgentID: p.AgentID, TaskID: p.TaskID, Owner: "work", Kind: "callback", Phase: "accepted", Accepted: true, Acceptance: "accepted", InvocationKnown: true, Effects: "not_started", Accounting: "not_applicable", Error: checkpointSafeError{Category: "none"}}
	allowed := v.Phase == "admitted"
	if prior != nil {
		a, b := *prior, *v
		a.Physical, b.Physical = checkpointPhysicalRecord{}, checkpointPhysicalRecord{}
		a.Phase, b.Phase, a.Incomplete, b.Incomplete = "", "", false, false
		if !reflect.DeepEqual(a, b) || prior.Phase == "returned" {
			return fail()
		}
		before = prior.Physical
		allowed = prior.Phase == "admitted" && checkpointOneOf(v.Phase, "invoked", "returned") || prior.Phase == "invoked" && (v.Phase == "returned" || v.Protocol && v.Phase == "released") || prior.Phase == "released" && v.Phase == "returned"
	}
	if v.Incomplete {
		// Only actual deferred completion can close a poisoned observation. The
		// shadow may retain a real release whose normal journal append failed.
		allowed = prior != nil && v.Phase == "returned" && p.Invoked == before.Invoked && (!before.ProtocolReleased || p.ProtocolReleased) && (!p.ProtocolReleased || v.Protocol && p.Invoked)
		before.ProtocolReleased = p.ProtocolReleased
	}
	if !allowed || checkpointCallbackPhysical(before, v.Phase, p.Error) != p {
		return fail()
	}
	return nil
}

// The original admission must cite already accepted native work and the exact
// then-current lease. Later release/return retain that admission, even if its
// participant has since retired or acquired a fresh lease.
func checkpointCallbackGraph(v *checkpointCallbackRecord, x *checkpointIdentityIndex, tasks map[string]checkpointTaskBinding) bool {
	if v == nil {
		return true
	}
	p := v.Physical
	if tasks[p.TaskID] != checkpointNativeBinding(p) {
		return false
	}
	if v.Phase != "admitted" {
		return true
	}
	participant, ok := x.participants[[2]string{p.Participant, p.AgentID}]
	genesis, exists := x.records[[2]string{"genesis", "genesis"}]
	if !ok || !participant.Current || participant.LeaseRevision != v.MembershipRevision || !exists || genesis.Genesis.CollaborationID != v.CollaborationID || !x.work(p.WorkID) || !x.recipient(p.WorkID, checkpointRecipient{p.Participant, p.AgentID, p.AssignmentID, p.Epoch}) {
		return false
	}
	for _, operation := range participant.Operations {
		if operation == v.Operation {
			return true
		}
	}
	return false
}

func (callback *collaborationCallback) checkpointAdmitLocked(inv CollaborationInvocation, operation string) error {
	h := callback.h
	if h.journal == nil {
		return nil
	}
	j := h.journal
	if j.snapshot.Options.MaxRecordHistory < 4 {
		return checkpointFailure(errCheckpointLimit, "callback_history_capacity", nil)
	}
	b := j.snapshot.Options.MaxRecordBytes
	p := checkpointPhysicalRecord{WorkID: inv.WorkID, AssignmentID: inv.AssignmentID, Epoch: inv.Epoch, Participant: inv.Participant, AgentID: inv.AgentID, TaskID: inv.TaskID, Owner: "work", Kind: "callback", Phase: "accepted", Accepted: true, Acceptance: "accepted", InvocationKnown: true, Effects: "not_started", Accounting: "not_applicable", Error: checkpointSafeError{Category: "none"}}
	o := &checkpointCallbackObserver{h: h, row: checkpointCallbackRecord{ID: newID(), CollaborationID: inv.CollaborationID, Operation: operation, MembershipRevision: inv.MembershipRevision, GrantRevision: inv.GrantRevision, Protocol: callback.protocol, Physical: p}}
	// Preflight the complete lifetime, including the largest safe error and
	// future position/reservation encodings, before accepting a physical owner.
	v := o.row
	v.Phase, v.Incomplete = "returned", true
	v.Physical.Error = checkpointSafeError{Category: strings.Repeat("x", 256), Cancellation: "cancelled", Infrastructure: "collaboration_limit"}
	position := checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
	name := newID()
	r := checkpointJournalRecord{ID: name, TransactionID: name, ReservationID: "reservation-18446744073709551615", Owner: "work", Kind: "callback", Mutation: "physical", Disposition: "observed", Terminal: true, Before: position, After: position, Sequence: ^uint64(0), Callback: &v, Error: v.Physical.Error}
	raw, err := json.Marshal(r)
	if err != nil || uint64(len(raw)) > b {
		return checkpointFailure(errCheckpointLimit, "callback_return_bytes", nil)
	}
	id, err := j.reserve("callback", checkpointJournalBudget{Entries: 3, Bytes: 3 * b, History: 3, Physical: 3}, checkpointJournalBudget{Entries: 1, Bytes: b, History: 1, Physical: 1})
	if err != nil {
		return err
	}
	o.reservation = id
	if err = o.appendLocked("admitted", p, false); err != nil {
		_ = j.cancel(id)
		return err
	}
	callback.checkpoint = o
	if h.checkpointOwners != nil {
		if h.checkpointOwners.callbacks == nil {
			h.checkpointOwners.callbacks = map[*checkpointCallbackObserver]*collaborationCallback{}
		}
		h.checkpointOwners.callbacks[o] = callback
	}
	return nil
}

func (o *checkpointCallbackObserver) appendLocked(phase string, p checkpointPhysicalRecord, incomplete bool) error {
	j := o.h.journal
	j.producerMu.Lock()
	defer j.producerMu.Unlock()
	j.mu.Lock()
	position := j.snapshot.Position
	j.mu.Unlock()
	v := o.row
	v.Phase, v.Physical, v.Incomplete = phase, p, incomplete
	id := newID()
	r := checkpointJournalRecord{ID: id, TransactionID: id, Owner: "work", Kind: "callback", Mutation: "physical", Disposition: "observed", Terminal: phase == "returned", Before: position, Callback: &v, Error: p.Error}
	stage, err := j.stage(o.reservation, r)
	if err != nil {
		return err
	}
	tx, err := j.transactionClaim(stage, phase == "admitted")
	if err != nil {
		return err
	}
	tx.commit()
	o.row = v
	return nil
}

func (o *checkpointCallbackObserver) observeLocked(phase string, cause error) error {
	if o == nil || o.terminal {
		return nil
	}
	p := checkpointCallbackPhysical(o.row.Physical, phase, checkpointClassifyError(cause))
	if phase != "returned" && o.err != nil {
		if phase == "released" {
			o.row.Physical = p
		}
		return o.err
	}
	err := o.appendLocked(phase, p, o.err != nil)
	if phase == "returned" {
		o.terminal = true
		if o.h.checkpointOwners != nil {
			delete(o.h.checkpointOwners.callbacks, o)
		}
	}
	if err != nil {
		o.err = err
		if phase == "released" {
			o.row.Physical = p
		}
		o.h.checkpointFailLocked(err)
	}
	return err
}
