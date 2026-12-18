package agents

import (
	"encoding/json"
	"reflect"
	"strings"
)

// Handler identity belongs to the original escalation, independently of its
// logical disposition, timer retirement, or the work's terminal publication.
type checkpointHandlerLineage struct {
	Timer        checkpointReference `json:"timer"`
	Ordinal      uint64              `json:"ordinal"`
	Deadline     checkpointTimestamp `json:"deadline"`
	State        string              `json:"state"`
	TimedOut     bool                `json:"timedOut"`
	Late         bool                `json:"late"`
	Incomplete   bool                `json:"incomplete"`
	LogicalError checkpointSafeError `json:"logicalError"`
}
type checkpointHandlerObserver struct {
	owner      checkpointStateOwner
	incomplete bool
}

func checkpointHandlerValid(p *checkpointPhysicalRecord) bool {
	v := p.Handler
	if v == nil {
		return true
	}
	if p.Retired || p.Invalidated || p.Invoked && p.Effects != "unknown" || !p.Invoked && p.Effects != "not_started" || p.Returned && v.State == "running" {
		return false
	}
	return p.Owner == "liveness" && p.Kind == "handler" && p.TaskID == "" && !p.Accepted && p.Acceptance == "not_accepted" && p.InvocationKnown && p.Generation > 0 && p.Accounting == "not_applicable" && !p.ProtocolReleased && v.Timer.Kind == "timer" && checkpointRecordReferenceValid(v.Timer) && v.Ordinal > 0 && v.Deadline.Present && v.Deadline.valid() && checkpointOneOf(v.State, "running", "handled", "failed", "stale", "timeout", "worker_limit") && v.LogicalError.valid() && checkpointOneOf(p.Phase, "pending", "running", "settled") && p.Returned == p.Settled && (p.Phase == "settled") == p.Settled && (p.Phase != "pending" || !p.Invoked) && (p.Phase != "running" || p.Invoked) && (!v.Late || p.Returned) && v.TimedOut == (v.State == "timeout")
}
func checkpointHandlerHistory(r checkpointJournalRecord, c checkpointJournalChange, previous []checkpointJournalRecord) error {
	if c.Before != nil && c.Before.Physical != nil && c.Before.Physical.Handler != nil && (c.After == nil || c.After.Physical == nil || c.After.Physical.Handler == nil) {
		return checkpointFailure(errCheckpointInvalid, "handler_identity", nil)
	}
	if c.After == nil || c.After.Physical == nil || c.After.Physical.Handler == nil {
		return nil
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "handler_history", nil) }
	p := c.After.Physical
	v := p.Handler
	if !checkpointHandlerValid(p) || r.Owner != "collaboration" || r.Kind != "liveness_handler" || r.Mutation != "physical" || r.Terminal != p.Settled || len(r.Changes) != 1 || r.Error != p.Error {
		return fail()
	}
	for _, old := range previous {
		if old.ReservationID == r.ReservationID && (old.Kind != "liveness_handler" || len(old.Changes) != 1 || old.Changes[0].After == nil || old.Changes[0].After.Kind != "physical" || old.Changes[0].After.ID != c.After.ID) {
			return fail()
		}
		for _, change := range old.Changes {
			if change.After != nil && change.After.Kind == "physical" && change.After.ID == c.After.ID && old.ReservationID != r.ReservationID {
				return fail()
			}
		}
	}
	if c.Before == nil {
		if p.Phase != "pending" || v.State != "running" || v.TimedOut || v.Late || v.Incomplete {
			return fail()
		}
		for _, old := range previous {
			for _, change := range old.Changes {
				row := change.After
				if row == nil || row.Kind != "timer" || row.ID != v.Timer.ID || row.Version != v.Timer.Version {
					continue
				}
				t := row.Timer
				if t == nil || t.WorkID != p.WorkID || t.Participant != p.Participant || t.AgentID != p.AgentID || t.AssignmentID != p.AssignmentID || t.Epoch != p.Epoch || t.OriginalEpoch == 0 {
					return fail()
				}
				for _, h := range t.Handlers {
					if h.ID == c.After.ID && h.Generation == p.Generation && h.Ordinal == v.Ordinal && h.Deadline == v.Deadline {
						return nil
					}
				}
			}
		}
		return fail()
	}
	before := c.Before.Physical
	if before == nil || before.Handler == nil || before.Settled {
		return fail()
	}
	a, b := *before, *p
	av, bv := *a.Handler, *b.Handler
	if av.Timer != bv.Timer || av.Ordinal != bv.Ordinal || av.Deadline != bv.Deadline || before.Invoked && !p.Invoked || av.TimedOut && !bv.TimedOut {
		return fail()
	}
	a.Handler, b.Handler = nil, nil
	a.Phase, b.Phase, a.Effects, b.Effects = "", "", "", ""
	a.Invoked, b.Invoked, a.Returned, b.Returned, a.Settled, b.Settled = false, false, false, false, false, false
	a.Error, b.Error = checkpointSafeError{}, checkpointSafeError{}
	step := p.Returned || before.Phase == "pending" && p.Phase == "running" || before.Phase == p.Phase && !av.TimedOut && bv.TimedOut
	if !reflect.DeepEqual(a, b) || !step || before.Phase == "pending" && p.Returned && p.Invoked && !v.Incomplete {
		return fail()
	}
	return nil
}
func (l *collaborationLiveness) checkpointHandlerAdmitLocked(e *workLivenessEscalation) bool {
	h := l.owner
	if h.journal == nil {
		return true
	}
	if e.record.checkpoint == nil || h.journal.snapshot.Options.MaxRecordHistory < 4 {
		h.checkpointFailLocked(checkpointFailure(errCheckpointLimit, "handler_admission", nil))
		return false
	}
	stamp, err := checkpointTime(e.deadline)
	if err != nil {
		h.checkpointFailLocked(err)
		return false
	}
	ref := e.record.checkpoint.row
	h.journal.mu.Lock()
	for _, row := range h.journal.rows {
		if row.Kind == "timer" && row.ID == ref.ID {
			ref = row
			break
		}
	}
	h.journal.mu.Unlock()
	row := e.record.row
	p := checkpointPhysicalRecord{Handler: &checkpointHandlerLineage{Timer: checkpointReference{"timer", ref.ID, ref.Version}, Ordinal: row.Escalations[e.index].Ordinal, Deadline: stamp, State: "running", LogicalError: checkpointClassifyError(nil)}, WorkID: row.WorkID, AssignmentID: row.AssignmentID, Epoch: row.Epoch, Participant: row.Participant, AgentID: row.AgentID, Owner: "liveness", Kind: "handler", Generation: e.generation, Phase: "pending", InvocationKnown: true, Acceptance: "not_accepted", Effects: "not_started", Accounting: "not_applicable", Error: checkpointClassifyError(nil)}
	if p.AssignmentID == "" {
		p.Epoch = 0
	}
	probe := p
	detail := *p.Handler
	detail.State, detail.Late, detail.Incomplete = "stale", true, true
	detail.LogicalError = checkpointSafeError{Category: strings.Repeat("x", 256), Cancellation: "cancelled", Infrastructure: "collaboration_limit"}
	probe.Handler, probe.Error = &detail, detail.LogicalError
	probe.Phase, probe.Returned, probe.Settled, probe.Invoked = "settled", true, true, true
	pos := checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
	state := checkpointStateRecord{Kind: "physical", ID: row.Escalations[e.index].ID, Version: ^uint64(0), Physical: &probe}
	record := checkpointJournalRecord{ID: newID(), TransactionID: newID(), ReservationID: "reservation-18446744073709551615", Owner: "collaboration", Kind: "liveness_handler", Mutation: "physical", Disposition: "observed", Terminal: true, Sequence: ^uint64(0), Before: pos, After: pos, Changes: []checkpointJournalChange{{Before: &state, After: &state}}, Error: probe.Error}
	raw, err := json.Marshal(record)
	if err != nil || uint64(len(raw)) > h.journal.snapshot.Options.MaxRecordBytes {
		h.checkpointFailLocked(checkpointFailure(errCheckpointLimit, "handler_return_bytes", nil))
		return false
	}
	b := h.journal.snapshot.Options.MaxRecordBytes
	id, err := h.journal.reserve("liveness_handler", checkpointJournalBudget{Entries: 3, Bytes: 3 * b, History: 3, Physical: 3}, checkpointJournalBudget{Entries: 1, Bytes: b, History: 1, Physical: 1})
	if err != nil {
		h.checkpointFailLocked(err)
		return false
	}
	o := &checkpointHandlerObserver{owner: checkpointStateOwner{id, checkpointStateRecord{Kind: "physical", ID: state.ID, Physical: &p}}}
	if err := o.appendLocked(h, p, true); err != nil {
		_ = h.journal.cancel(id)
		h.checkpointFailLocked(err)
		return false
	}
	e.checkpointPhysical = o
	return true
}
func (o *checkpointHandlerObserver) appendLocked(h *Collaboration, p checkpointPhysicalRecord, claim bool) error {
	row := o.owner.row
	row.Physical = &p
	err := h.checkpointRowsLocked(o.owner.reservation, checkpointJournalRecord{Owner: "collaboration", Kind: "liveness_handler", Mutation: "physical", Disposition: "observed", Terminal: p.Settled, Error: p.Error}, claim, row)
	if err == nil {
		o.owner.row = row
	}
	return err
}
func (l *collaborationLiveness) checkpointHandlerObserveLocked(e *workLivenessEscalation, phase string, invoked bool, cause error) bool {
	o := e.checkpointPhysical
	if o == nil {
		return true
	}
	p := *o.owner.row.Physical
	if p.Settled {
		return true
	}
	detail := *p.Handler
	p.Handler = &detail
	row := e.record.row.Escalations[e.index]
	detail.State, detail.TimedOut, detail.LogicalError = row.State, row.State == "timeout", checkpointClassifyError(row.Err)
	switch phase {
	case "invoked":
		p.Phase, p.Invoked, p.Effects = "running", true, "unknown"
	case "returned":
		p.Phase, p.Returned, p.Settled, p.Invoked, p.Error = "settled", true, true, invoked, checkpointClassifyError(cause)
		detail.Late = detail.TimedOut || e.record.row.Retired || !l.escalationCurrentLocked(e)
	}
	detail.Incomplete = o.incomplete
	if o.incomplete && phase != "returned" {
		return false
	}
	if err := o.appendLocked(l.owner, p, false); err != nil {
		o.incomplete = true
		l.owner.checkpointFailLocked(err)
		return false
	}
	return true
}
