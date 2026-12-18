package agents

import (
	"encoding/json"
	"reflect"
	"slices"
	"time"
)

// Timer rows describe the original W4 owner. Native acceptance and accounting
// are separate facts, joined through the frozen timer version and ping ID.
type checkpointLivenessPing struct {
	ID               string              `json:"id"`
	NativeIntentID   string              `json:"nativeIntentId"`
	Generation       uint64              `json:"generation"`
	Ordinal          uint64              `json:"ordinal"`
	IssuedAt         checkpointTimestamp `json:"issuedAt"`
	ResponseDeadline checkpointTimestamp `json:"responseDeadline"`
	Logical          bool                `json:"logical"`
	Physical         bool                `json:"physical"`
}
type checkpointLivenessHandler struct {
	ID            string              `json:"id"`
	ReservationID string              `json:"reservationId"`
	Generation    uint64              `json:"generation"`
	Ordinal       uint64              `json:"ordinal"`
	Deadline      checkpointTimestamp `json:"deadline"`
}
type checkpointLivenessNative struct {
	Timer  checkpointReference `json:"timer"`
	PingID string              `json:"pingId"`
}

func checkpointLivenessRow(r *workLivenessRecord) (checkpointStateRecord, error) {
	v := checkpointTimerRecord{WorkID: r.row.WorkID, Participant: r.row.Participant, AgentID: r.row.AgentID, AssignmentID: r.row.AssignmentID, Epoch: r.row.Epoch, OriginalEpoch: r.row.Epoch, Generation: r.row.Generation, UpdateSequence: r.row.UpdateSequence, PingsIssued: uint64(r.row.PingsIssued), EscalationsIssued: uint64(r.row.EscalationsIssued), Armed: r.row.Armed, Retired: r.row.Retired, Logical: r.row.LogicalOutstanding, Physical: r.row.PhysicalOutstanding, LastReportID: r.row.LastReportID, AnnouncementTaskID: r.row.AnnouncementTaskID, Reason: r.row.Reason, Error: checkpointClassifyError(nil)}
	if v.AssignmentID == "" {
		v.Epoch = 0
	}
	var err error
	if v.LastUpdate, err = checkpointTime(r.row.LastUpdate); err != nil {
		return checkpointStateRecord{}, err
	}
	if v.NextDeadline, err = checkpointTime(r.row.NextDeadline); err != nil {
		return checkpointStateRecord{}, err
	}
	if v.Deadline, err = checkpointTime(r.row.Deadline); err != nil {
		return checkpointStateRecord{}, err
	}
	for _, p := range r.row.Pings {
		a, e := checkpointTime(p.IssuedAt)
		if e != nil {
			return checkpointStateRecord{}, e
		}
		b, e := checkpointTime(p.ResponseDeadline)
		if e != nil {
			return checkpointStateRecord{}, e
		}
		v.Pings = append(v.Pings, checkpointLivenessPing{p.ID, "ping-" + p.ID, p.Generation, p.Ordinal, a, b, p.Logical, p.Physical})
	}
	// The map, not the latest r.escalation, owns older physical callbacks.
	for _, e := range r.row.Escalations {
		for handler := range r.owner.handlers {
			if handler.record.checkpointID == r.checkpointID && !handler.returned && r.row.Escalations[handler.index].ID == e.ID {
				d, e2 := checkpointTime(handler.deadline)
				if e2 != nil {
					return checkpointStateRecord{}, e2
				}
				v.Handlers = append(v.Handlers, checkpointLivenessHandler{e.ID, handler.checkpoint, handler.generation, e.Ordinal, d})
			}
		}
	}
	if r.key.work != nil && r.key.work.historical && r.checkpoint != nil && r.checkpoint.row.Timer != nil {
		v.Handlers = slices.Clone(r.checkpoint.row.Timer.Handlers)
	}
	id := r.checkpointID
	if id == "" {
		return checkpointStateRecord{}, checkpointFailure(errCheckpointInvalid, "timer_identity", nil)
	}
	return checkpointStateRecord{Kind: "timer", ID: id, Timer: &v}, nil
}

// Every admitted update must fit a maximally widened eventual timer terminal.
// Normal transitions never consume the timer's original protected terminal slot.
func checkpointLivenessFits(h *Collaboration, row checkpointStateRecord) error {
	v := *row.Timer
	v.Generation, v.UpdateSequence, v.PingsIssued, v.EscalationsIssued = ^uint64(0), ^uint64(0), ^uint64(0), ^uint64(0)
	row.Timer = &v
	row.Version = ^uint64(0)
	pos := checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
	record := checkpointJournalRecord{ID: newID(), TransactionID: newID(), ReservationID: "reservation-18446744073709551615", Owner: "collaboration", Kind: "liveness", Mutation: "logical", Disposition: "applied", Terminal: true, Sequence: ^uint64(0), Before: pos, After: pos, Changes: []checkpointJournalChange{{Before: &row, After: &row}}, Error: checkpointClassifyError(nil)}
	raw, err := json.Marshal(record)
	if err != nil || uint64(len(raw))+1024 > h.journal.snapshot.Options.MaxRecordBytes {
		return checkpointFailure(errCheckpointLimit, "timer_terminal_bytes", nil)
	}
	return nil
}
func checkpointLivenessWrite(s *Collaboration, r *workLivenessRecord, original *checkpointStateOwner, reservation string) (*checkpointStateOwner, error) {
	cost := uint64(len(r.row.Pings)+len(r.row.Escalations)+1) * 2048
	protected := original != nil && (reservation != "" || r.row.Retired && !r.row.PhysicalOutstanding && original.reservation != "")
	if protected {
		// Protected terminals reserve their projection together with validation.
		if cost > checkpointLivenessCopyBudget(s.journal.snapshot.Options) {
			return nil, checkpointFailure(errCheckpointLimit, "timer_copy_bytes", nil)
		}
	} else {
		if err := s.journal.chargeLiveness(cost); err != nil {
			return nil, err
		}
		defer func() { s.journal.mu.Lock(); s.journal.transientValidation -= cost; s.journal.mu.Unlock() }()
	}
	row, err := checkpointLivenessRow(r)
	if err != nil {
		return nil, err
	}
	if original != nil && reservation != "" && reflect.DeepEqual(original.row, row) {
		err = s.checkpointRowsLocked(reservation, checkpointJournalRecord{Owner: "collaboration", Kind: "liveness_settled", Mutation: "logical", Disposition: "observed", Terminal: true, Error: checkpointClassifyError(nil)}, false)
		return original, err
	}
	if original != nil && (original.reservation == "" && reservation == "" || reflect.DeepEqual(original.row, row)) {
		return original, nil
	}
	if err = checkpointLivenessFits(s, row); err != nil {
		return nil, err
	}
	// The timer can finish while original handler references remain. Each
	// handler owns its independent protected removal after this slot closes.
	terminal := row.Timer.Retired && !row.Timer.Physical
	claim := original == nil
	id := reservation
	if id == "" && original != nil && terminal {
		id = original.reservation
	}
	if id == "" {
		id, err = s.checkpointReserve("liveness", 1, 1, 1)
		if err != nil {
			return nil, err
		}
	}
	oneShot := original != nil && id != original.reservation
	if err = s.checkpointCommitLocked(id, "liveness", terminal || oneShot || reservation != "", claim || oneShot, row); err != nil {
		if claim || oneShot {
			_ = s.journal.cancel(id)
		}
		return nil, err
	}
	if original != nil {
		id = original.reservation
	}
	if terminal {
		id = ""
	}
	return &checkpointStateOwner{id, row}, nil
}
func (l *collaborationLiveness) checkpointLocked(r *workLivenessRecord) {
	if l != nil && l.owner.replacementWrite != nil {
		r.checkpointPrepared = false
		return
	}
	if r.checkpointPrepared {
		r.checkpointPrepared = false
		return
	}
	if l == nil || l.owner.journal == nil || r.checkpoint == nil {
		return
	}
	next, err := checkpointLivenessWrite(l.owner, r, r.checkpoint, "")
	if err != nil {
		l.owner.checkpointFailLocked(err)
		return
	}
	r.checkpoint = next
}
func (h *Collaboration) checkpointLivenessAdmit(s *Collaboration, w *collaborationWork, installs *[]func()) error {
	if h.liveness == nil {
		return nil
	}
	for _, r := range h.liveness.rows {
		if r.key.work != w {
			continue
		}
		next, err := checkpointLivenessWrite(s, r, nil, "")
		if err != nil {
			return err
		}
		*installs = append(*installs, func() { r.checkpoint = next })
	}
	return nil
}

// Original runtime pointers survive replacement. Prepare their future rows in
// the existing detached cut; synchronous hooks must not re-enter journal locks.
func (h *Collaboration) checkpointLivenessTransfer(s *Collaboration, p *workEffectsPlan, installs *[]func()) error {
	if h.liveness == nil {
		return nil
	}
	for _, change := range p.changes {
		if change.input.Kind == "continue" || change.next == nil || change.next.row.Supervisor {
			continue
		}
		old := h.liveness.byKey[workLivenessKey{change.work, change.old}]
		deadline, _ := change.work.context.Deadline()
		if change.work.assigned != nil {
			deadline = change.work.assigned.row.Deadline
		}
		if old != nil {
			deadline = old.row.Deadline
			if err := s.journal.chargeLiveness(uint64(len(old.row.Pings)+len(old.row.Escalations)+1) * 1024); err != nil {
				return err
			}
			copy := *old
			copy.row.Retired, copy.row.Armed, copy.row.LogicalOutstanding = true, false, false
			if !old.row.Retired {
				copy.row.Reason = "reassigned"
			}
			copy.row.NextDeadline = time.Time{}
			copy.row.Pings = append([]WorkPingReceipt(nil), old.row.Pings...)
			for i := range copy.row.Pings {
				copy.row.Pings[i].Logical = false
			}
			owner, err := checkpointLivenessWrite(s, &copy, old.checkpoint, "")
			if err != nil {
				return err
			}
			*installs = append(*installs, func() { old.checkpoint = owner; old.checkpointPrepared = true })
		}
		next := &workLivenessRecord{owner: h.liveness, checkpointID: newID(), key: workLivenessKey{change.work, change.next}, lease: change.next.lease, row: WorkLivenessState{Correlation: Correlation{CollaborationID: h.id, WorkID: change.work.row.WorkID, Participant: change.next.row.Participant}, AgentID: change.next.row.AgentID, AssignmentID: change.next.row.AssignmentID, Epoch: change.next.row.Epoch, Generation: 1, Deadline: deadline}}
		var err error
		next.checkpoint, err = checkpointLivenessWrite(s, next, nil, "")
		if err != nil {
			return err
		}
		*installs = append(*installs, func() { change.next.checkpointLiveness = next })
	}
	return nil
}
func checkpointLivenessCopyBudget(o checkpointJournalOptions) uint64 {
	return 2048 * (o.MaxRecordHistory + 1)
}
func (j *checkpointJournal) chargeLiveness(n uint64) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if n > j.validationAvailable("") {
		return checkpointFailure(errCheckpointLimit, "timer_copy_bytes", nil)
	}
	j.transientValidation += n
	return nil
}

func checkpointLivenessValid(v *checkpointTimerRecord, max uint64) bool {
	if v.OriginalEpoch == 0 {
		return len(v.Pings)+len(v.Handlers) == 0 && v.LastReportID+v.AnnouncementTaskID+v.Reason == ""
	}
	if v.Generation != v.UpdateSequence+1 || v.Armed && v.AnnouncementTaskID == "" || v.UpdateSequence > 0 && v.LastReportID == "" || v.OriginalEpoch != v.Epoch && !(v.AssignmentID == "" && v.Epoch == 0 && v.OriginalEpoch == 1) || !checkpointOptionalLabel(v.LastReportID) || !checkpointOptionalLabel(v.AnnouncementTaskID) || !checkpointOneOf(v.Reason, "", "updated", "inactive", "deadline", "ping_limit", "escalation_limit", "worker_limit", "terminal", "cancelled", "detached", "closed", "failed", "limit", "reassigned", "pipeline_unselected", "stage_policy_decided") || uint64(len(v.Pings)+len(v.Handlers)) > max || uint64(len(v.Pings)) != v.PingsIssued {
		return false
	}
	seen := map[string]bool{}
	logical, physical := false, false
	for i, p := range v.Pings {
		if !checkpointRecordLabel(p.ID) || p.NativeIntentID != "ping-"+p.ID || seen[p.ID] || p.Generation == 0 || p.Generation > v.Generation || p.Ordinal != uint64(i+1) || !p.IssuedAt.Present || !p.IssuedAt.valid() || !p.ResponseDeadline.Present || !p.ResponseDeadline.valid() || !checkpointStampBefore(p.IssuedAt, p.ResponseDeadline) || checkpointStampBefore(v.Deadline, p.ResponseDeadline) || p.Logical && (p.Generation != v.Generation || v.Retired) {
			return false
		}
		seen[p.ID] = true
		logical = logical || p.Logical
		physical = physical || p.Physical
	}
	for _, e := range v.Handlers {
		if !checkpointRecordLabel(e.ID) || !checkpointRecordLabel(e.ReservationID) || seen[e.ID] || e.Generation == 0 || e.Generation > v.Generation || e.Ordinal == 0 || e.Ordinal > v.EscalationsIssued || !e.Deadline.Present || !e.Deadline.valid() {
			return false
		}
		seen[e.ID] = true
	}
	return logical == v.Logical && physical == v.Physical
}
func checkpointLivenessCompatible(a, b *checkpointTimerRecord) bool {
	if a == nil || a.OriginalEpoch == 0 {
		return true
	}
	if b == nil || a.WorkID != b.WorkID || a.Participant != b.Participant || a.AgentID != b.AgentID || a.AssignmentID != b.AssignmentID || a.Epoch != b.Epoch || a.OriginalEpoch != b.OriginalEpoch || a.Deadline != b.Deadline || b.UpdateSequence < a.UpdateSequence || b.Generation < a.Generation || b.Generation-a.Generation > 1 || b.UpdateSequence-a.UpdateSequence != b.Generation-a.Generation || a.Retired && (!b.Retired || b.Armed) || len(b.Pings) < len(a.Pings) || b.EscalationsIssued < a.EscalationsIssued {
		return false
	}
	for i, p := range a.Pings {
		q := b.Pings[i]
		p.Logical, q.Logical = false, false
		p.Physical, q.Physical = false, false
		if p != q || !a.Pings[i].Physical && b.Pings[i].Physical || !a.Pings[i].Logical && b.Pings[i].Logical {
			return false
		}
	}
	for _, e := range a.Handlers {
		for _, next := range b.Handlers {
			if e.ID == next.ID && e != next {
				return false
			}
		}
	}
	return true
}
func checkpointValidateLivenessNative(v *checkpointNativeRecord, previous []checkpointJournalRecord) bool {
	if v.Liveness == nil {
		return true
	}
	ref := v.Liveness.Timer
	if ref.Kind != "timer" || !checkpointRecordReferenceValid(ref) {
		return false
	}
	for _, r := range previous {
		for _, c := range r.Changes {
			if c.After == nil || c.After.Kind != ref.Kind || c.After.ID != ref.ID || c.After.Version != ref.Version || c.After.Timer == nil {
				continue
			}
			t := c.After.Timer
			p := v.Physical
			if t.OriginalEpoch == 0 || t.WorkID != p.WorkID || t.AssignmentID != p.AssignmentID || t.Epoch != p.Epoch || t.Participant != p.Participant || t.AgentID != p.AgentID {
				return false
			}
			for _, ping := range t.Pings {
				if ping.ID == v.Liveness.PingID {
					return v.IntentID == ping.NativeIntentID && ping.Physical && ping.Logical && ping.Generation == t.Generation
				}
			}
		}
	}
	return false
}
func (h *Collaboration) checkpointLivenessNativeRef(p *workLivenessPing) *checkpointLivenessNative {
	if p == nil || p.record.checkpoint == nil {
		return nil
	}
	row := p.record.checkpoint.row
	h.journal.mu.Lock()
	defer h.journal.mu.Unlock()
	for _, r := range h.journal.rows {
		if r.Kind == "timer" && r.ID == row.ID {
			return &checkpointLivenessNative{checkpointReference{"timer", r.ID, r.Version}, p.record.row.Pings[p.index].ID}
		}
	}
	return nil
}

// Handler membership owns a separate protected removal, available to #104's
// eventual physical observer without spending a retired timer's final slot.
func (l *collaborationLiveness) checkpointHandlerLocked(e *workLivenessEscalation, returned bool) bool {
	if l.owner.journal == nil || e.record.checkpoint == nil {
		return true
	}
	if !returned {
		id, err := l.owner.checkpointReserve("liveness_handler_ref", 1, 1, 1)
		if err == nil {
			e.checkpoint = id
			err = l.owner.journal.accept(id)
		}
		if err != nil {
			l.owner.checkpointFailLocked(err)
			return false
		}
	}
	if !returned {
		l.checkpointLocked(e.record)
		return !l.owner.checkpointOwners.failed
	}
	old := e.record.checkpoint.reservation
	next, err := checkpointLivenessWrite(l.owner, e.record, e.record.checkpoint, e.checkpoint)
	if err != nil {
		l.owner.checkpointFailLocked(err)
		return false
	}
	if next.reservation == "" && old != "" && old != e.checkpoint {
		err = l.owner.checkpointRowsLocked(old, checkpointJournalRecord{Owner: "collaboration", Kind: "liveness_settled", Mutation: "logical", Disposition: "observed", Terminal: true, Error: checkpointClassifyError(nil)}, false)
		if err != nil {
			l.owner.checkpointFailLocked(err)
			return false
		}
	}
	e.record.checkpoint = next
	return true
}

func checkpointStampBefore(a, b checkpointTimestamp) bool {
	return a.Seconds < b.Seconds || a.Seconds == b.Seconds && a.Nanoseconds < b.Nanoseconds
}
func checkpointLivenessHistory(r checkpointJournalRecord, previous []checkpointJournalRecord) error {
	if r.Kind == "liveness_handler" && (len(r.Changes) != 1 || r.Changes[0].After == nil || r.Changes[0].After.Physical == nil || r.Changes[0].After.Physical.Handler == nil) {
		return checkpointFailure(errCheckpointInvalid, "handler_payload", nil)
	}
	for _, c := range r.Changes {
		if c.After != nil && c.After.Limit != nil && c.After.Limit.Lifetime != nil && c.After.Limit.Lifetime.Sharded && c.After.Limit.Lifetime.Revision != r.Before.JournalSequence+1 {
			return checkpointFailure(errCheckpointInvalid, "lifetime_revision", nil)
		}
		if err := checkpointLifetimeHistory(c, r.Recovery != nil); err != nil {
			return err
		}
		if err := checkpointHandlerHistory(r, c, previous); err != nil {
			return err
		}
		if c.After == nil || c.After.Timer == nil || c.After.Timer.OriginalEpoch == 0 {
			continue
		}
		v := c.After.Timer
		if r.Kind != "liveness" || r.Owner != "collaboration" {
			return checkpointFailure(errCheckpointInvalid, "timer_owner", nil)
		}
		report, announcement := v.LastReportID == "", v.AnnouncementTaskID == ""
		for _, old := range previous {
			if n := old.Native; n != nil && n.Physical.Accepted && n.Physical.TaskID == v.AnnouncementTaskID {
				p := n.Physical
				announcement = p.WorkID == v.WorkID && p.Participant == v.Participant && p.AgentID == v.AgentID && p.AssignmentID == v.AssignmentID && p.Epoch == v.Epoch
			}
			if s := old.StatusPolicy; s != nil && s.ReportID == v.LastReportID {
				p := s.Report
				report = !p.Host && !p.Supervisor && p.WorkID == v.WorkID && p.Participant == v.Participant && p.AgentID == v.AgentID && p.AssignmentID == v.AssignmentID && p.Epoch == v.Epoch
			}
		}
		if !report || !announcement {
			return checkpointFailure(errCheckpointInvalid, "timer_source", nil)
		}
		if c.Before != nil && c.Before.Timer != nil {
			for _, e := range c.Before.Timer.Handlers {
				found := false
				for _, next := range v.Handlers {
					found = found || next.ID == e.ID
				}
				if !found && (r.ReservationID != e.ReservationID || !r.Terminal) {
					return checkpointFailure(errCheckpointInvalid, "timer_handler_return", nil)
				}
			}
		}
	}
	return nil
}
