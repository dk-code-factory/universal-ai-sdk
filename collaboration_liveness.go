package agents

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"
)

// WorkLivenessOptions enables explicit-update-driven reminders. Nil disables
// monitoring. Zero fields use finite defaults: one minute inactivity, thirty
// seconds per response/handler, three pings/escalations per assignment lifetime,
// 64 history entries per assignment, 32768 assignments, 128 output records and
// eight concurrent handlers. Updates never replenish these lifetime budgets.
// Clock shares the coordinator clock contract and must never move backwards.
// Nil inherits the coordinator clock when configured, otherwise Go time.
// Handler observes copied data outside SDK locks and must return on cancellation.
// It cannot commit work status; host proposals still use the normal status policy.
type WorkLivenessOptions struct {
	// Disabled ignores the remaining options and preserves ordinary delivery.
	Disabled                                            bool
	InactivityInterval, ResponseTimeout, HandlerTimeout time.Duration
	MaxPings, MaxEscalations, MaxHistory, MaxRecords    int
	ReceiptCapacity, EscalationCapacity, MaxWorkers     int
	Clock                                               CollaborationClock
	Handler                                             func(context.Context, WorkEscalation) error
}

// WorkPingReceipt describes SDK delivery evidence, never model attention.
// An obsolete accepted prompt cannot be unread. Physical remains true until
// actual delivery/task accounting settles, independently of logical response.
type WorkPingReceipt struct {
	Correlation
	AgentID, AssignmentID, AnnouncementTaskID string
	Epoch, Generation, Ordinal                uint64
	ID, TaskID, State                         string
	IssuedAt, ResponseDeadline                time.Time
	Accepted                                  bool
	Logical, Physical                         bool
	Err                                       error
}

// WorkEscalation is an observation of missing explicit updates. It does not
// imply abandonment or authorize a terminal status transition.
type WorkEscalation struct {
	Correlation
	AgentID, AssignmentID, AnnouncementTaskID  string
	Epoch, Generation, Ordinal, UpdateSequence uint64
	ID, State, Reason                          string
	LastUpdate, Deadline                       time.Time
	WorkRevision                               uint64
	RoomRevision                               CoordinatorRevision
	Pings                                      []WorkPingReceipt
	Err                                        error
}

// WorkLivenessState is independently copied for synchronized recovery.
type WorkLivenessState struct {
	LastReportID string
	Correlation
	AgentID, AssignmentID, AnnouncementTaskID string
	Epoch, Generation, UpdateSequence         uint64
	Armed, Retired                            bool
	Reason                                    string
	LastUpdate, NextDeadline, Deadline        time.Time
	PingsIssued, EscalationsIssued            int
	LogicalOutstanding, PhysicalOutstanding   bool
	Pings                                     []WorkPingReceipt
	Escalations                               []WorkEscalation
}

type workLivenessKey struct {
	work       *collaborationWork
	assignment *assignedAssignment // nil denotes the original legacy assignment
}
type workLivenessRecord struct {
	historical         bool
	checkpointPrepared bool
	owner              *collaborationLiveness
	checkpointID       string
	checkpoint         *checkpointStateOwner
	key                workLivenessKey
	lease              *collaborationLease
	row                WorkLivenessState
	logical, physical  *workLivenessPing
	escalation         *workLivenessEscalation
}
type workLivenessPing struct {
	record     *workLivenessRecord
	index      int
	generation uint64
	// The controller must CAS pending->claimed at its final dispatch boundary.
	// Reset/retirement CAS pending->invalid; claimed delivery obligations survive.
	acceptance atomic.Uint32 // 0 pending, 1 dispatch claimed, 2 invalid
}
type workLivenessEscalation struct {
	checkpointPhysical *checkpointHandlerObserver
	checkpoint         string
	record             *workLivenessRecord
	index              int
	generation         uint64
	deadline           time.Time
	context            context.Context
	cancel             context.CancelFunc
	returned, timedOut bool
}

// collaborationLiveness is owned exclusively by the existing Collaboration.mu.
// It has no event loop, native scheduler, report store or accounting authority.
// Its sole timer is selected by Collaboration.loop. Handler occupancy remains
// reserved until the actual callback returns, including after timeout.
type collaborationLiveness struct {
	owner                  *Collaboration
	options                WorkLivenessOptions
	rows                   []*workLivenessRecord
	handlers               map[*workLivenessEscalation]struct{}
	byKey                  map[workLivenessKey]*workLivenessRecord
	receipts               chan WorkPingReceipt
	escalations            chan WorkEscalation
	timer                  CollaborationTimer
	timerDeadline, lastNow time.Time
	workers                int
	err                    error
}

func newCollaborationLiveness(h *Collaboration, options *WorkLivenessOptions) (*collaborationLiveness, error) {
	if options == nil || options.Disabled {
		return nil, nil
	}
	o := *options
	durations := []*time.Duration{&o.InactivityInterval, &o.ResponseTimeout, &o.HandlerTimeout}
	defaults := []time.Duration{time.Minute, 30 * time.Second, 30 * time.Second}
	for i, d := range durations {
		if *d < 0 {
			return nil, errors.New("work liveness durations cannot be negative")
		}
		if *d == 0 {
			*d = defaults[i]
		}
	}
	limits := []*int{&o.MaxPings, &o.MaxEscalations, &o.MaxHistory, &o.MaxRecords, &o.ReceiptCapacity, &o.EscalationCapacity, &o.MaxWorkers}
	sizes := []int{3, 3, 64, 32768, 128, 128, 8}
	for i, p := range limits {
		if *p < 0 {
			return nil, errors.New("work liveness bounds cannot be negative")
		}
		if *p == 0 {
			*p = sizes[i]
		}
	}
	if o.Clock == nil && h != nil && h.coordinator != nil {
		o.Clock = h.coordinator.options.Clock
	}
	if o.Clock == nil {
		o.Clock = collaborationClock{}
	}
	return &collaborationLiveness{owner: h, options: o, byKey: make(map[workLivenessKey]*workLivenessRecord), handlers: make(map[*workLivenessEscalation]struct{}), receipts: make(chan WorkPingReceipt, o.ReceiptCapacity), escalations: make(chan WorkEscalation, o.EscalationCapacity)}, nil
}

func (l *collaborationLiveness) nowLocked() (time.Time, bool) {
	now := l.options.Clock.Now()
	if now.IsZero() || (!l.lastNow.IsZero() && now.Before(l.lastNow)) {
		l.failLocked(errors.New("work liveness clock moved backwards or returned zero"))
		return now, false
	}
	l.lastNow = now
	return now, true
}
func livenessDeadline(now time.Time, duration time.Duration, limit time.Time) (time.Time, error) {
	deadline := now.Add(duration)
	if !deadline.After(now) {
		return time.Time{}, ErrWorkLimit
	}
	if !limit.IsZero() && limit.Before(deadline) {
		deadline = limit
	}
	return deadline, nil
}
func (l *collaborationLiveness) failLocked(err error) {
	if l.err != nil {
		return
	}
	l.err = err
	l.stopLocked("failed")
	l.owner.stopLocked(err)
}

// reserveLocked is called at admission, before activation. No timer is armed.
// Its deadline is fixed from the admitted SDK lifetime, never from a reminder.
func (l *collaborationLiveness) reserveLocked(w *collaborationWork) error {
	if l == nil {
		return nil
	}
	count := 1
	if w.assigned != nil {
		count = 0
		for _, a := range w.assigned.assignments {
			if !a.row.Supervisor {
				count++
			}
		}
	}
	if count > l.options.MaxRecords-len(l.rows) {
		return ErrWorkLimit
	}
	now, ok := l.nowLocked()
	if !ok {
		return l.err
	}
	timeout := l.owner.options.WorkTimeout
	if w.assigned != nil {
		timeout = w.assigned.row.Limits.Timeout
	}
	// Legacy limits are already represented by the admitted context. Clamp the
	// clock-domain lifetime to its remaining real context duration at admission.
	if deadline, ok := w.context.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining < timeout {
			timeout = remaining
		}
	}
	deadline, err := livenessDeadline(now, timeout, time.Time{})
	if !w.limitDeadline.IsZero() {
		deadline = w.limitDeadline
		err = nil
	}
	if err != nil {
		return err
	}
	add := func(a *assignedAssignment, lease *collaborationLease, correlation Correlation, agentID, assignmentID string, epoch uint64) {
		key := workLivenessKey{w, a}
		r := &workLivenessRecord{owner: l, checkpointID: newID(), key: key, lease: lease, row: WorkLivenessState{Correlation: correlation, AgentID: agentID, AssignmentID: assignmentID, Epoch: epoch, Generation: 1, Deadline: deadline}}
		l.rows = append(l.rows, r)
		l.byKey[key] = r
	}
	if w.assigned == nil {
		if w.legacyOwner != nil {
			a := w.legacyOwner
			add(a, w.lease, w.row.Correlation, w.row.AgentID, a.row.AssignmentID, a.row.Epoch)
		} else {
			add(nil, w.lease, w.row.Correlation, w.row.AgentID, "", 1)
		}
	} else {
		for _, a := range w.assigned.assignments {
			if !a.row.Supervisor && a.lease != nil {
				add(a, a.lease, Correlation{CollaborationID: l.owner.id, WorkID: w.row.WorkID, Participant: a.row.Participant}, a.row.AgentID, a.row.AssignmentID, a.row.Epoch)
			}
		}
	}
	return nil
}
func (l *collaborationLiveness) currentLocked(r *workLivenessRecord) bool {
	h := l.owner
	w := r.key.work
	if h.stopping || h.finished || w.context.Err() != nil || r.lease.context.Err() != nil || h.leases[r.row.Participant] != r.lease {
		return false
	}
	if w.assigned != nil {
		a := r.key.assignment
		return !w.assigned.row.Status.terminal() && a != nil && (w.pipeline == nil || h.pipelineRecordLocked(w, a, "acceptance") == nil && h.pipelineRecordLocked(w, a, "skipped") == nil) && !a.retired && a.lease != nil && a.lease == r.lease && a.row.AssignmentID == r.row.AssignmentID && a.row.AgentID == r.row.AgentID && a.row.Epoch == r.row.Epoch
	}
	if w.legacyOwner != nil {
		a := w.legacyOwner
		return w.row.Outcome == nil && r.key.assignment == a && !a.retired && !a.blocked && a.lease == r.lease && a.row.AgentID == r.row.AgentID
	}
	return w.row.Outcome == nil && w.lease == r.lease && w.row.AgentID == r.row.AgentID
}
func (l *collaborationLiveness) announcedLocked(w *collaborationWork, a *assignedAssignment, taskID string) {
	if l == nil {
		return
	}
	r := l.byKey[workLivenessKey{w, a}]
	if r == nil || r.row.Armed || r.row.Retired || taskID == "" || !l.currentLocked(r) {
		return
	}
	now, ok := l.nowLocked()
	if !ok {
		return
	}
	due, err := livenessDeadline(now, l.options.InactivityInterval, r.row.Deadline)
	if err != nil {
		l.failLocked(err)
		return
	}
	r.row.AnnouncementTaskID = taskID
	r.row.Armed = true
	r.row.LastUpdate = now
	r.row.NextDeadline = due
	l.checkpointLocked(r)
	l.owner.signal()
}

// updatedLocked is called only once for a newly accepted explicit assignee
// report after validation/idempotency. Host and supervisor suggestions are not
// assignee updates. The caller supplies the exact admitted assignment pointer.
func (l *collaborationLiveness) updatedLocked(w *collaborationWork, a *assignedAssignment, report WorkReport) {
	if l == nil || a == nil || report.Host || report.Supervisor {
		return
	}
	r := l.byKey[workLivenessKey{w, a}]
	if r == nil || !r.row.Armed || r.row.Retired || !l.currentLocked(r) || (report.ID == "" || report.ID == r.row.LastReportID) || report.Correlation != r.row.Correlation || report.AgentID != r.row.AgentID || report.AssignmentID != r.row.AssignmentID || report.Epoch != r.row.Epoch {
		return
	}
	if r.row.Generation == ^uint64(0) || r.row.UpdateSequence == ^uint64(0) {
		l.failLocked(ErrWorkLimit)
		return
	}
	now, ok := l.nowLocked()
	if !ok {
		return
	}
	due, err := livenessDeadline(now, l.options.InactivityInterval, r.row.Deadline)
	if err != nil {
		l.failLocked(err)
		return
	}
	l.invalidateLocked(r, "updated")
	r.row.Generation++
	r.row.UpdateSequence++
	r.row.LastReportID = report.ID
	r.row.LastUpdate = now
	r.row.NextDeadline = due
	l.checkpointLocked(r)
	l.owner.signal()
}
func (l *collaborationLiveness) invalidateLocked(r *workLivenessRecord, reason string) {
	if r.logical != nil {
		p := r.logical
		row := &r.row.Pings[p.index]
		row.Logical = false
		if p.acceptance.CompareAndSwap(0, 2) {
			row.State = "suppressed"
		}
		r.logical = nil
		r.row.LogicalOutstanding = false
		l.publishPingLocked(*row)
	}
	if r.physical != nil {
		r.physical.acceptance.CompareAndSwap(0, 2)
	}
	if r.escalation != nil && !r.escalation.returned {
		r.escalation.cancel()
	}
	r.row.LogicalOutstanding = false
}
func (l *collaborationLiveness) retireLocked(r *workLivenessRecord, reason string) {
	if r.historical || r.key.work != nil && r.key.work.historical {
		return
	}
	l.invalidateLocked(r, reason)
	if r.row.Retired {
		l.checkpointLocked(r)
		return
	}
	r.row.Retired = true
	r.row.Armed = false
	r.row.Reason = reason
	r.row.NextDeadline = time.Time{}
	l.checkpointLocked(r)
}
func (l *collaborationLiveness) retireWorkLocked(w *collaborationWork, reason string) {
	if l == nil {
		return
	}
	for _, r := range l.rows {
		if r.key.work == w {
			l.retireLocked(r, reason)
		}
	}
	l.timerChannelLocked()
	l.owner.signal()
}
func (l *collaborationLiveness) retireLeaseLocked(lease *collaborationLease) {
	if l == nil {
		return
	}
	for _, r := range l.rows {
		if r.lease == lease {
			l.retireLocked(r, "detached")
		}
	}
	l.timerChannelLocked()
	l.owner.signal()
}
func (l *collaborationLiveness) stopTimerLocked() {
	if l.timer != nil {
		l.timer.Stop()
		l.timer = nil
	}
	l.timerDeadline = time.Time{}
}
func (l *collaborationLiveness) stopLocked(reason string) {
	if l == nil {
		return
	}
	for _, r := range l.rows {
		l.retireLocked(r, reason)
	}
	for e := range l.handlers {
		e.cancel()
	}
	l.stopTimerLocked()
}

// advanceLocked performs at most one reminder issuance or reminder-response timeout
// per assignment per wake. Handler timeouts are processed independently.
// It returns reserved claims for the existing W2 native-intent owner.
// Integration must enqueue each claim under this same lock, never Message it.
func (l *collaborationLiveness) advanceLocked() []*workLivenessPing {
	if l == nil {
		return nil
	}
	now, ok := l.nowLocked()
	if !ok {
		return nil
	}
	var claims []*workLivenessPing
	for e := range l.handlers {
		if !e.timedOut && e.context.Err() == nil && !now.Before(e.deadline) {
			e.timedOut = true
			e.cancel()
			l.finishEscalationLocked(e, context.DeadlineExceeded, "timeout")
		}
	}
	for _, r := range l.rows {
		if !r.row.Retired && !l.currentLocked(r) {
			l.retireLocked(r, "inactive")
		}
		if !r.row.Armed || r.row.Retired {
			continue
		}
		if !now.Before(r.row.Deadline) {
			l.retireLocked(r, "deadline")
			continue
		}
		if r.logical != nil {
			p := r.logical
			if !now.Before(r.row.Pings[p.index].ResponseDeadline) {
				p.acceptance.CompareAndSwap(0, 2)
				r.row.Pings[p.index].Logical = false
				r.row.Pings[p.index].State = "timeout"
				r.logical = nil
				r.row.LogicalOutstanding = false
				r.row.NextDeadline = now
				l.checkpointLocked(r)
				l.publishPingLocked(r.row.Pings[p.index])
				l.escalateLocked(r, now, "response_timeout")
			}
			continue
		}
		pings, _, history, physical := l.slotLifetimeLocked(r)
		if now.Before(r.row.NextDeadline) || physical {
			continue
		}
		if pings >= l.options.MaxPings {
			l.escalateLocked(r, now, "ping_limit")
			if !r.row.Retired {
				r.row.Armed = false
				r.row.Retired = true
				r.row.Reason = "ping_limit"
				r.row.NextDeadline = time.Time{}
				l.checkpointLocked(r)
			}
			continue
		}
		if history >= l.options.MaxHistory {
			l.failLocked(ErrWorkLimit)
			break
		}
		deadline, err := livenessDeadline(now, l.options.ResponseTimeout, r.row.Deadline)
		if err != nil {
			l.failLocked(err)
			break
		}
		r.row.PingsIssued++
		row := WorkPingReceipt{Correlation: r.row.Correlation, AgentID: r.row.AgentID, AssignmentID: r.row.AssignmentID, AnnouncementTaskID: r.row.AnnouncementTaskID, Epoch: r.row.Epoch, Generation: r.row.Generation, Ordinal: uint64(r.row.PingsIssued), ID: newID(), State: "reserved", IssuedAt: now, ResponseDeadline: deadline, Logical: true, Physical: true}
		r.row.Pings = append(r.row.Pings, row)
		p := &workLivenessPing{record: r, index: len(r.row.Pings) - 1, generation: r.row.Generation}
		r.logical = p
		r.physical = p
		r.row.LogicalOutstanding = true
		r.row.PhysicalOutstanding = true
		l.checkpointLocked(r)
		if l.owner.journal != nil && l.owner.checkpointOwners.failed {
			l.retireLocked(r, "failed")
			l.pingSettledLocked(p, Result{}, l.owner.err)
			break
		}
		l.publishPingLocked(row)
		claims = append(claims, p)
	}
	return claims
}
func (l *collaborationLiveness) validPingLocked(p *workLivenessPing) bool {
	r := p.record
	return p.acceptance.Load() != 2 && r.physical == p && r.logical == p && r.row.Generation == p.generation && r.row.Armed && !r.row.Retired && l.currentLocked(r)
}

// accept is the nonblocking controller-owned final acceptance guard. It invokes
// no SDK/user callback and takes no lock, preserving h.mu -> controller.mu order.
func (p *workLivenessPing) accept() bool { return p.acceptance.CompareAndSwap(0, 1) }
func (l *collaborationLiveness) pingQueuedLocked(p *workLivenessPing, taskID string) {
	row := &p.record.row.Pings[p.index]
	row.TaskID = taskID
	row.Accepted = true
	if p.acceptance.Load() == 1 {
		row.State = "accepted"
	}
	l.checkpointLocked(p.record)
	l.publishPingLocked(*row)
}
func (l *collaborationLiveness) pingSettledLocked(p *workLivenessPing, result Result, err error) {
	r := p.record
	if r.physical != p {
		return
	}
	row := &r.row.Pings[p.index]
	row.Physical = false
	row.Err = err
	if result.TaskID != "" {
		row.TaskID = result.TaskID
	}
	if p.acceptance.Load() == 2 {
		row.State = "suppressed"
	} else if err != nil {
		row.State = "failed"
	} else {
		row.State = "settled"
	}
	r.physical = nil
	r.row.PhysicalOutstanding = false
	l.checkpointLocked(r)
	l.publishPingLocked(*row)
	l.owner.signal()
}
func (l *collaborationLiveness) publishPingLocked(row WorkPingReceipt) {
	select {
	case l.receipts <- row:
	default:
		l.failLocked(ErrCollaborationOverflow)
	}
}
func (l *collaborationLiveness) pingPromptLocked(p *workLivenessPing) string {
	r := p.record
	notice := struct {
		WorkID, AssignmentID string
		Epoch                uint64
		Request              string
	}{r.row.WorkID, r.row.AssignmentID, r.row.Epoch, "Please submit an explicit progress, change or completion report for this assignment using the fixed work operation. Inspect its current revision first. This reminder does not change work status."}
	if r.key.work.assigned == nil {
		notice.Request = "The host has received no explicit work update for this work. This reminder does not change status. Legacy work ends at its original native outcome; ordinary output is not an explicit update."
	}
	encoded, _ := json.Marshal(notice)
	return string(encoded)
}

func copyWorkEscalation(row WorkEscalation) WorkEscalation {
	row.Pings = append([]WorkPingReceipt(nil), row.Pings...)
	return row
}
func (l *collaborationLiveness) escalateLocked(r *workLivenessRecord, now time.Time, reason string) {
	if r.row.Retired || !l.currentLocked(r) {
		return
	}
	if e := r.escalation; e != nil && e.generation == r.row.Generation {
		return
	}
	_, escalations, history, _ := l.slotLifetimeLocked(r)
	if escalations >= l.options.MaxEscalations {
		l.retireLocked(r, "escalation_limit")
		return
	}
	if history >= l.options.MaxHistory {
		l.failLocked(ErrWorkLimit)
		return
	}
	r.row.EscalationsIssued++
	row := WorkEscalation{Correlation: r.row.Correlation, AgentID: r.row.AgentID, AssignmentID: r.row.AssignmentID, AnnouncementTaskID: r.row.AnnouncementTaskID, Epoch: r.row.Epoch, Generation: r.row.Generation, Ordinal: uint64(r.row.EscalationsIssued), UpdateSequence: r.row.UpdateSequence, ID: newID(), State: "unhandled", Reason: reason, LastUpdate: r.row.LastUpdate, Deadline: r.row.Deadline, Pings: append([]WorkPingReceipt(nil), r.row.Pings...)}
	if r.key.work.assigned != nil {
		row.WorkRevision = r.key.work.assigned.row.Revision
		row.RoomRevision = l.owner.assignedRoomRevisionLocked()
	}
	r.row.Escalations = append(r.row.Escalations, row)
	e := &workLivenessEscalation{record: r, index: len(r.row.Escalations) - 1, generation: r.row.Generation, returned: true}
	r.escalation = e
	if l.options.Handler != nil {
		if l.workers >= l.options.MaxWorkers {
			l.finishEscalationLocked(e, ErrWorkLimit, "worker_limit")
			l.retireLocked(r, "worker_limit")
			return
		}
		deadline, err := livenessDeadline(now, l.options.HandlerTimeout, r.row.Deadline)
		if err != nil {
			l.failLocked(err)
			return
		}
		e.deadline = deadline
		e.context, e.cancel = context.WithCancel(r.key.work.context)
		e.returned = false
		r.row.Escalations[e.index].State = "running"
		l.workers++
		l.handlers[e] = struct{}{}
		if !l.checkpointHandlerLocked(e, false) || !l.checkpointHandlerAdmitLocked(e) {
			e.cancel()
			e.returned = true
			delete(l.handlers, e)
			l.workers--
			l.checkpointHandlerObserveLocked(e, "returned", false, ErrCheckpointLimit)
			l.checkpointHandlerLocked(e, true)
			return
		}
		go l.runHandler(e, copyWorkEscalation(row))
	}
	l.checkpointLocked(r)
	l.publishEscalationLocked(r.row.Escalations[e.index])
}
func (l *collaborationLiveness) publishEscalationLocked(row WorkEscalation) {
	select {
	case l.escalations <- copyWorkEscalation(row):
	default:
		l.failLocked(ErrCollaborationOverflow)
	}
}
func (l *collaborationLiveness) finishEscalationLocked(e *workLivenessEscalation, err error, state string) {
	row := &e.record.row.Escalations[e.index]
	row.Err = err
	row.State = state
	if !e.returned {
		l.checkpointHandlerObserveLocked(e, "disposition", false, err)
	}
	l.publishEscalationLocked(*row)
}
func (l *collaborationLiveness) runHandler(e *workLivenessEscalation, input WorkEscalation) {
	// Waiting for this lock ensures admission committed before host code runs.
	l.owner.mu.Lock()
	valid := l.escalationCurrentLocked(e)
	if valid {
		valid = l.checkpointHandlerObserveLocked(e, "invoked", true, nil)
	}
	l.owner.mu.Unlock()
	var err error
	if valid {
		err = l.options.Handler(e.context, copyWorkEscalation(input))
	} else {
		err = ErrWorkStatusStale
	}
	returnedErr := err
	e.cancel()
	l.owner.mu.Lock()
	defer l.owner.mu.Unlock()
	now, ok := l.nowLocked()
	e.returned = true
	delete(l.handlers, e)
	l.workers--
	if !e.timedOut {
		state := "handled"
		if !ok || !l.escalationCurrentLocked(e) {
			state = "stale"
			err = ErrWorkStatusStale
		} else if !now.Before(e.deadline) {
			state = "timeout"
			err = context.DeadlineExceeded
		} else if err != nil {
			state = "failed"
		}
		l.finishEscalationLocked(e, err, state)
	}
	l.checkpointHandlerObserveLocked(e, "returned", valid, returnedErr)
	l.checkpointHandlerLocked(e, true)
	l.owner.checkpointFencesObserveLocked()
	l.owner.signal()
}
func (l *collaborationLiveness) workWorkersLocked(w *collaborationWork) int {
	if l == nil {
		return 0
	}
	n := 0
	for e := range l.handlers {
		if e.record.key.work == w {
			n++
		}
	}
	return n
}

// A newer generation can replace r.escalation while an older handler drains.
// Physical settlement must include every handler retained by the liveness owner.
func (l *collaborationLiveness) assignmentOutstandingLocked(w *collaborationWork, a *assignedAssignment) bool {
	if l == nil {
		return false
	}
	key := workLivenessKey{w, a}
	if r := l.byKey[key]; r != nil && r.physical != nil {
		return true
	}
	for e := range l.handlers {
		if e.record.key == key {
			return true
		}
	}
	return false
}

// nextDeadlineLocked owns liveness eligibility for both the legacy timer and
// the combined Limits timer. An outstanding physical ping suppresses inactivity waits.
func (l *collaborationLiveness) nextDeadlineLocked() time.Time {
	if l == nil {
		return time.Time{}
	}
	var next time.Time
	include := func(deadline time.Time) {
		if !deadline.IsZero() && (next.IsZero() || deadline.Before(next)) {
			next = deadline
		}
	}
	for _, r := range l.rows {
		if r.row.Armed && !r.row.Retired {
			include(r.row.Deadline)
			if r.logical != nil {
				include(r.row.Pings[r.logical.index].ResponseDeadline)
			} else if r.physical == nil {
				include(r.row.NextDeadline)
			}
		}
	}
	for e := range l.handlers {
		if !e.timedOut && e.context.Err() == nil {
			include(e.deadline)
		}
	}
	return next
}
func (l *collaborationLiveness) timerChannelLocked() <-chan time.Time {
	if l != nil && l.owner.limits != nil {
		return l.owner.deadlineTimerChannelLocked()
	}
	if l != nil && l.owner.stopping {
		l.stopTimerLocked()
		return nil
	}
	if l == nil {
		return nil
	}
	now, ok := l.nowLocked()
	if !ok {
		return nil
	}
	next := l.nextDeadlineLocked()
	if next.IsZero() {
		l.stopTimerLocked()
		return nil
	}
	if l.timer == nil || !l.timerDeadline.Equal(next) {
		l.stopTimerLocked()
		duration := next.Sub(now)
		if duration < 0 {
			duration = 0
		}
		l.timer = l.options.Clock.NewTimer(duration)
		l.timerDeadline = next
	}
	return l.timer.C()
}
func (l *collaborationLiveness) timerFiredLocked() {
	if l != nil {
		l.stopTimerLocked()
	}
}
func (l *collaborationLiveness) snapshotLocked() []WorkLivenessState {
	if l == nil {
		return nil
	}
	rows := make([]WorkLivenessState, 0, len(l.rows))
	for _, r := range l.rows {
		row := r.row
		row.Pings = append([]WorkPingReceipt(nil), row.Pings...)
		row.Escalations = append([]WorkEscalation(nil), row.Escalations...)
		for i := range row.Escalations {
			row.Escalations[i] = copyWorkEscalation(row.Escalations[i])
		}
		rows = append(rows, row)
	}
	return rows
}
func (l *collaborationLiveness) escalationCurrentLocked(e *workLivenessEscalation) bool {
	r := e.record
	return l.currentLocked(r) && r.row.Generation == e.generation && (!r.row.Retired || r.row.Reason == "ping_limit")
}

func (h *Collaboration) WorkPingReceipts() <-chan WorkPingReceipt {
	if h.liveness == nil {
		return nil
	}
	return h.liveness.receipts
}
func (h *Collaboration) WorkEscalations() <-chan WorkEscalation {
	if h.liveness == nil {
		return nil
	}
	return h.liveness.escalations
}
func (h *Collaboration) advanceLivenessLocked() {
	for _, p := range h.liveness.advanceLocked() {
		r := p.record
		ctx := r.key.work.context
		if r.key.work.assigned != nil {
			ctx = r.key.work.assigned.execution
		}
		h.enqueueNativeIntentLocked(ctx, collaborationNativeIntent{kind: "liveness", ping: p, assignment: r.key.assignment, lease: r.lease, correlation: r.row.Correlation, prompt: h.liveness.pingPromptLocked(p), event: h.emit}, -1)
	}
}
