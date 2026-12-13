package agents

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Resolve RAW clocks before C3/W4 insert defaults. No arbitrary interface equality
// or injected clock callback is used to recognize an SDK-owned domain.
func normalizeCollaborationClockOptions(o *CollaborationOptions) (CollaborationClock, *manualCollaborationClockState, error) {
	if o.Limits == nil {
		return nil, nil, nil
	}
	values := []CollaborationClock{o.Limits.Clock}
	if o.Coordinator != nil {
		values = append(values, o.Coordinator.Clock)
	}
	if o.WorkLiveness != nil && !o.WorkLiveness.Disabled {
		values = append(values, o.WorkLiveness.Clock)
	}
	var selected CollaborationClock
	var manual *ManualCollaborationClock
	real := false
	for _, value := range values {
		if value == nil {
			continue
		}
		switch c := value.(type) {
		case *ManualCollaborationClock:
			if c == nil || c.state == nil {
				return nil, nil, fmt.Errorf("%w: uninitialized_clock", ErrCollaborationClock)
			}
			if real || (manual != nil && manual != c) {
				return nil, nil, fmt.Errorf("%w: conflicting_domains", ErrCollaborationClock)
			}
			manual = c
			selected = c
		case collaborationClock:
			if manual != nil {
				return nil, nil, fmt.Errorf("%w: conflicting_domains", ErrCollaborationClock)
			}
			real = true
			selected = c
		default:
			return nil, nil, fmt.Errorf("%w: unsupported_clock", ErrCollaborationClock)
		}
	}
	if selected == nil {
		selected = collaborationClock{}
	}
	if o.Coordinator != nil {
		copy := *o.Coordinator
		copy.Clock = selected
		o.Coordinator = &copy
	}
	if o.WorkLiveness != nil && !o.WorkLiveness.Disabled {
		copy := *o.WorkLiveness
		copy.Clock = selected
		o.WorkLiveness = &copy
	}
	copy := *o.Limits
	copy.Clock = selected
	o.Limits = &copy
	if manual != nil {
		return selected, manual.state, nil
	}
	return selected, nil, nil
}
func workLimitOverrides(l WorkLimits) WorkLimitOverrides {
	return WorkLimitOverrides{MaxNativeAttempts: l.MaxNativeAttempts, MaxRepairsPerRoot: l.MaxRepairsPerRoot, Timeout: l.Timeout}
}
func (h *Collaboration) validateWorkCountOptions(l WorkLimits) error {
	if h.limits == nil && (l.MaxNativeAttempts != 0 || l.MaxRepairsPerRoot != 0) {
		return fmt.Errorf("work count overrides require collaboration Limits")
	}
	return nil
}
func (h *Collaboration) reserveWorkLimitsLocked(w *collaborationWork, l WorkLimits, parent context.Context) error {
	if h.limits == nil {
		return nil
	}
	now := h.limitClock.Now()
	timeout := l.Timeout
	if timeout == 0 {
		timeout = h.options.WorkTimeout
	}
	// Translate the existing real parent/context bound once into the SDK domain.
	if realDeadline, ok := parent.Deadline(); ok {
		remaining := time.Until(realDeadline)
		if remaining <= 0 {
			// workContext created this concrete SDK-owned cancellation context.
			// Preserve an earlier explicit cancellation; real expiry can precede
			// propagation to the child and is not an invalid duration setting.
			if err := w.context.Err(); err != nil {
				return err
			}
			return context.DeadlineExceeded
		}
		if remaining < timeout {
			timeout = remaining
		}
	}
	if err := w.context.Err(); err != nil {
		return err
	}
	if h.room != nil && !h.room.deadline.IsZero() {
		remaining := h.room.deadline.Sub(now)
		if remaining <= 0 {
			return context.DeadlineExceeded
		}
		if remaining < timeout {
			timeout = remaining
		}
	}
	deadline, err := limitDeadline(now, timeout)
	if err != nil {
		return err
	}
	if err = h.limits.admitWorkLocked(w.row.WorkID, now, deadline, workLimitOverrides(l)); err != nil {
		return err
	}
	w.limitDeadline = h.limits.works[w.row.WorkID].row.Deadline
	if w.assigned != nil {
		w.assigned.row.Deadline = w.limitDeadline
		effective := h.limits.works[w.row.WorkID].row.Effective
		w.assigned.row.Limits = WorkLimits{Timeout: effective.WorkTimeout, MaxNativeAttempts: effective.MaxNativeAttempts, MaxRepairsPerRoot: effective.MaxRepairsPerRoot}
	}
	return nil
}

// Opted-in work durations belong to the canonical SDK domain. The supplied
// parent keeps its own cancellation/deadline behavior; its remaining real time
// is translated once at admission, never compared with a manual-clock epoch.
func (h *Collaboration) workContext(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if h.limits != nil {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, timeout)
}

// Only an unexposed provisional admission may roll back. Claims/tasks never do.
func (h *Collaboration) rollbackWorkLimitsLocked(w *collaborationWork) {
	if h.limits == nil {
		return
	}
	s := h.limits
	row := s.works[w.row.WorkID]
	if row == nil || len(row.claims) != 0 || len(row.roots) != 0 {
		return
	}
	delete(s.works, w.row.WorkID)
	for i, v := range s.order {
		if v == row {
			s.order = append(s.order[:i], s.order[i+1:]...)
			break
		}
	}
}
func (h *Collaboration) retireLimitWorkLocked(w *collaborationWork) {
	if h.limits != nil {
		h.limits.retireWorkLocked(w.row.WorkID)
	}
}
func (h *Collaboration) invalidateLimitLeaseLocked(l *collaborationLease) {
	if h.limits != nil {
		h.limits.invalidateLeaseLocked(l)
	}
}
func (h *Collaboration) retireAllLimitsLocked() {
	if h.limits != nil {
		for _, w := range h.work {
			h.retireLimitWorkLocked(w)
		}
	}
	h.stopLimitTimerLocked()
}
func (h *Collaboration) exhaustLimitWorkLocked(w *collaborationWork, err error) {
	if h.limits == nil || w == nil {
		return
	}
	if w.limitErr == nil {
		w.limitErr = err
	}
	h.retireLimitWorkLocked(w)
	if w.assigned != nil {
		h.assignedCancelLocked(w, err)
	} else {
		w.cancel()
		if w.routeCancel != nil {
			w.routeCancel()
		}
	}
	h.liveness.retireWorkLocked(w, "limit")
	var detail *CollaborationLimitError
	if errors.As(err, &detail) && detail.Scope == CollaborationLimitHandle {
		h.stopLocked(err)
	}
	h.signal()
}
func (h *Collaboration) prepareNativeLimitLocked(r *collaborationIntentRequest) error {
	if h.limits == nil {
		return nil
	}
	i := r.intent
	w := r.work
	if w == nil || h.stopping || i.lease == nil {
		return ErrWorkStatusStale
	}
	role := "participant"
	if h.leases[i.correlation.Participant] != i.lease {
		s := h.supervisor
		if s == nil || !s.attached || s.lease != i.lease || s.alias != i.correlation.Participant {
			return ErrWorkStatusStale
		}
		role = "supervisor"
	}
	target := collaborationLimitTarget{lease: i.lease, participant: i.correlation.Participant, role: role, purpose: i.kind, rootID: i.rootID, proposalID: i.proposalID}
	if i.assignment != nil {
		target.assignmentID = i.assignment.row.AssignmentID
		target.epoch = i.assignment.row.Epoch
	}
	c, err := h.limits.reserveNativeLocked(w.row.WorkID, target, h.limitClock.Now())
	if err != nil {
		if errors.Is(err, ErrCollaborationLimit) {
			h.exhaustLimitWorkLocked(w, err)
		}
		return err
	}
	r.limit = c
	deadline := c.row.Deadline
	expired := error(&CollaborationLimitError{Kind: CollaborationWorkLifetime, Scope: CollaborationLimitWork, CollaborationID: h.id, WorkID: w.row.WorkID, Participant: target.participant, AgentID: c.row.AgentID, Deadline: deadline})
	if !i.deadline.IsZero() && i.deadline.Before(deadline) {
		deadline = i.deadline
		expired = context.DeadlineExceeded
	}
	if i.ping != nil {
		d := i.ping.record.row.Pings[i.ping.index].ResponseDeadline
		if d.Before(deadline) {
			deadline = d
			expired = context.DeadlineExceeded
		}
	}
	c.row.Deadline = deadline
	c.guard = &nativeIntentGuard{liveness: i.ping, manual: h.limitManual, deadline: deadline, expired: expired, done: r.context.Done(), leaseDone: i.lease.context.Done()}
	r.context = context.WithValue(r.context, nativeIntentGuardKey{}, c.guard)
	return nil
}
func (h *Collaboration) finishNativeLimitLocked(r *collaborationIntentRequest) {
	if r.limit == nil {
		return
	}
	c := r.limit
	var err error
	if c.row.TaskID == "" {
		c.guard.invalidate()
		err = h.limits.rejectedLocked(c)
	} else {
		err = h.limits.settledLocked(c, c.row.TaskID)
	}
	if err != nil {
		h.stopLocked(err)
	}
}
func (h *Collaboration) nativeLimitReadyLocked(r *collaborationIntentRequest) error {
	if r.limit == nil {
		return nil
	}
	c := r.limit
	if c.guard.authorization().Load() == 2 {
		return ErrWorkStatusStale
	}
	return h.limits.authorizeNativeLocked(c, c.target, h.limitClock.Now())
}
func (h *Collaboration) advanceLimitsLocked() {
	if h.limits == nil || h.stopping {
		return
	}
	now := h.limitClock.Now()
	if h.ownership != nil {
		for _, p := range h.ownership.pending {
			if !now.Before(p.deadline) {
				p.cancel(context.DeadlineExceeded)
			}
		}
	}
	if h.peers != nil {
		for _, route := range h.peers.routes {
			if !route.terminal && route.context.Err() == nil && !now.Before(route.row.Proposal.Deadline) {
				if h.coordinator != nil {
					if rec := h.coordinator.byProposal[route.row.Proposal.ProposalID]; rec != nil {
						h.coordinatorTerminateLocked(rec, "expired", context.DeadlineExceeded)
						continue
					}
				}
				route.terminalState, route.terminalErr = "expired", context.DeadlineExceeded
				route.cancel()
				if route.remaining == 0 {
					h.peerFinishLocked(route, "expired", context.DeadlineExceeded)
				}
			}
		}
	}
	for _, w := range h.work {
		if w.assigned != nil {
			for _, rec := range w.assigned.reports {
				if rec.policyCancel != nil && !now.Before(rec.policyDeadline) {
					rec.policyCancel(context.DeadlineExceeded)
				}
			}
		}
	}
	if h.coordinator != nil {
		for _, r := range h.coordinator.pipeline {
			if r.pending && !now.Before(r.deadline) {
				r.cancel(context.DeadlineExceeded)
			}
		}
	}
	for _, w := range h.work {
		row := h.limits.works[w.row.WorkID]
		if row != nil && !row.row.Retired && !now.Before(row.row.Deadline) {
			err := h.limits.exhaustionLocked(row, CollaborationWorkLifetime, CollaborationLimitWork, 0, 0, 0, collaborationLimitTarget{})
			h.exhaustLimitWorkLocked(w, err)
		}
	}
}
func (h *Collaboration) stopLimitTimerLocked() {
	if h.limitTimer != nil {
		h.limitTimer.Stop()
		h.limitTimer = nil
	}
	h.limitTimerDeadline = time.Time{}
}

// One nearest core timer includes unannounced FIFO work and optional W4 waits.
// C3/C4 retain their existing bounded per-request/turn wait owners.
func (h *Collaboration) deadlineTimerChannelLocked() <-chan time.Time {
	if h.limits == nil {
		return h.liveness.timerChannelLocked()
	}
	if h.stopping {
		h.stopLimitTimerLocked()
		return nil
	}
	var next time.Time
	include := func(d time.Time) {
		if !d.IsZero() && (next.IsZero() || d.Before(next)) {
			next = d
		}
	}
	for _, w := range h.limits.order {
		if !w.row.Retired {
			include(w.row.Deadline)
		}
	}
	if h.peers != nil {
		for _, route := range h.peers.routes {
			if !route.terminal && route.context.Err() == nil {
				include(route.row.Proposal.Deadline)
			}
		}
	}
	for _, w := range h.work {
		if w.assigned != nil {
			for _, rec := range w.assigned.reports {
				if rec.policyCancel != nil && rec.policyContext.Err() == nil {
					include(rec.policyDeadline)
				}
			}
		}
	}
	if h.ownership != nil {
		for _, p := range h.ownership.pending {
			if p.context.Err() == nil {
				include(p.deadline)
			}
		}
	}
	if h.room != nil {
		include(h.room.deadline)
	}
	if h.coordinator != nil {
		for _, r := range h.coordinator.pipeline {
			if r.pending && r.deadlineContext.Err() == nil {
				include(r.deadline)
			}
		}
	}
	include(h.liveness.nextDeadlineLocked())
	if next.IsZero() {
		h.stopLimitTimerLocked()
		return nil
	}
	if h.limitTimer == nil || !h.limitTimerDeadline.Equal(next) {
		h.stopLimitTimerLocked()
		h.limitTimer = h.newDeadlineTimer(h.limitClock, next)
		h.limitTimerDeadline = next
	}
	return h.limitTimer.C()
}

// newDeadlineTimer keeps opted-in manual registration in the same clock mutex
// as Advance. Legacy injected clocks retain their existing relative-timer API.
func (h *Collaboration) newDeadlineTimer(clock CollaborationClock, deadline time.Time) CollaborationTimer {
	if h.limitManual != nil {
		return h.limitManual.newTimerAt(deadline)
	}
	return clock.NewTimer(deadline.Sub(clock.Now()))
}

// A new root is bounded once in the same SDK domain; repairs preserve it exactly.
func (h *Collaboration) rootLimitDeadlineLocked(w *collaborationWork, parent *coordinatorRecord, ordinary time.Time) (time.Time, time.Time, error) {
	if h.limits == nil {
		return time.Now().UTC(), ordinary, nil
	}
	now := h.limitClock.Now()
	if parent != nil {
		return now, parent.row.Request.RootDeadline, nil
	}
	duration := h.peers.options.Timeout
	if remaining := w.limitDeadline.Sub(now); duration > 0 && remaining < duration {
		duration = remaining
	}
	d, err := limitDeadline(now, duration)
	if err != nil {
		return now, time.Time{}, err
	}
	// Proposal deadlines cross a UTC/JSON boundary and lose monotonic metadata.
	// Clamp their wall instant as well: equal monotonic instants can have slightly
	// different wall readings after clock calibration.
	if w.limitDeadline.Round(0).Before(d.Round(0)) {
		d = w.limitDeadline
	}
	return now, d, nil
}

// Concrete SDK time only: this helper can run while the W1 controller read set
// is locked and never dispatches an injected clock callback.
func (h *Collaboration) policyNow() time.Time {
	if h.limitManual != nil {
		h.limitManual.mu.Lock()
		defer h.limitManual.mu.Unlock()
		return h.limitManual.now
	}
	return time.Now()
}

// limitOwnerBoundsLocked reads bounds from their actual owners, not a parallel
// admission policy. Every call allocates copied scalar maps for host recovery.
func (h *Collaboration) limitOwnerBoundsLocked() (map[string]int, map[string]time.Duration) {
	o := h.options
	c := map[string]int{"work.pending": o.MaxPending, "work.history": o.MaxWork, "participants": o.MaxParticipants, "output.admissions": o.AdmissionCapacity, "output.outcomes": o.OutcomeCapacity, "output.events": o.EventCapacity}
	d := map[string]time.Duration{"work": o.WorkTimeout}
	if h.deliveryConfigured {
		v := h.options.Delivery
		c["delivery.active"], c["delivery.intents"], c["delivery.bytes"] = v.MaxActive, v.MaxIntents, v.MaxIntentBytes
	}
	if h.assigned != nil {
		v := h.assigned.options
		c["assigned.assignments"], c["assigned.reports"], c["assigned.text_bytes"], c["assigned.results"], c["assigned.policy_workers"] = v.MaxAssignments, v.MaxReports, v.MaxTextBytes, v.ResultCapacity, v.MaxPolicyWorkers
		d["assigned.policy"] = v.PolicyTimeout
	}
	if h.peers != nil {
		v := h.peers.options
		c["peer.pending"], c["peer.proposals"], c["peer.deliveries"], c["peer.recipients"], c["peer.bytes"], c["peer.decisions"], c["peer.output.proposals"], c["peer.output.receipts"] = v.MaxPending, v.MaxProposals, v.MaxDeliveries, v.MaxRecipients, v.MaxContentBytes, v.MaxDecisions, v.ProposalCapacity, v.ReceiptCapacity
		d["peer"] = v.Timeout
	}
	if h.coordinator != nil {
		v := h.coordinator.options
		c["coordinator.requests"], c["coordinator.results"], c["coordinator.decisions"], c["coordinator.workers"], c["coordinator.effects"], c["coordinator.bytes"], c["coordinator.metadata_bytes"], c["coordinator.repairs"] = v.RequestCapacity, v.ResultCapacity, v.MaxDecisions, v.MaxWorkers, v.MaxEffects, v.MaxBytes, v.MaxMetadataBytes, v.MaxRepairs
		d["coordinator"] = v.Timeout
	}
	if h.supervisor != nil {
		v := h.supervisor.options
		c["supervisor.pending"], c["supervisor.requests"], c["supervisor.turns"], c["supervisor.root_turns"], c["supervisor.repairs"], c["supervisor.prompt_bytes"], c["supervisor.response_bytes"], c["supervisor.results"] = v.MaxPending, v.MaxRequests, v.MaxTurns, v.MaxTurnsPerRoot, v.MaxRepairs, v.MaxPromptBytes, v.MaxResponseBytes, v.ResultCapacity
		d["supervisor.turn"] = v.TurnTimeout
	}
	if h.liveness != nil {
		v := h.liveness.options
		c["liveness.pings"], c["liveness.escalations"], c["liveness.history"], c["liveness.records"], c["liveness.receipts"], c["liveness.escalation_output"], c["liveness.workers"] = v.MaxPings, v.MaxEscalations, v.MaxHistory, v.MaxRecords, v.ReceiptCapacity, v.EscalationCapacity, v.MaxWorkers
		d["liveness.inactivity"], d["liveness.response"], d["liveness.handler"] = v.InactivityInterval, v.ResponseTimeout, v.HandlerTimeout
	}
	if p := h.participantPolicyLocked(); p != nil {
		v := p.options
		c["participant.grants"], c["participant.history"], c["participant.view_bytes"] = v.MaxGrants, v.MaxHistory, v.MaxViewBytes
		d["participant.access"] = v.MaxAccessLifetime
	}
	return c, d
}
