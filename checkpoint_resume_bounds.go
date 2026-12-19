package agents

import (
	"reflect"
	"strings"
	"time"
)

// Allocate current output channels only after narrowing explicit capacities.
// Preparation has not exposed their identities yet. Default normalization and
// the complete owner-bound check still run through the existing allocator.
func checkpointRecoveryAllocationBounds(o *collaborationOptions, supervisor *SupervisorOptions, d checkpointStateDocument) error {
	targets := map[string]*int{
		"output.admissions": &o.AdmissionCapacity, "output.outcomes": &o.OutcomeCapacity, "output.events": &o.EventCapacity,
		"supervisor.pending": &supervisor.MaxPending, "supervisor.results": &supervisor.ResultCapacity,
	}
	if p := o.AssignedWork; p != nil {
		targets["assigned.results"] = &p.ResultCapacity
	}
	if p := o.Peers; p != nil {
		targets["peer.output.proposals"], targets["peer.output.receipts"] = &p.ProposalCapacity, &p.ReceiptCapacity
	}
	if p := o.Coordinator; p != nil {
		targets["coordinator.requests"], targets["coordinator.results"] = &p.RequestCapacity, &p.ResultCapacity
	}
	if p := o.WorkLiveness; p != nil {
		targets["liveness.receipts"], targets["liveness.escalation_output"] = &p.ReceiptCapacity, &p.EscalationCapacity
	}
	for _, row := range d.Records {
		if p := row.Policy; p != nil && p.Configuration != nil {
			for _, bound := range p.Configuration.Capacities {
				if target := targets[bound.Kind]; target != nil {
					if bound.Value > uint64(^uint(0)>>1) {
						return checkpointFailure(errCheckpointLimit, "recovery_allocation_bound", nil)
					}
					if bound.Value > 0 && *target > int(bound.Value) {
						*target = int(bound.Value)
					}
				}
			}
		}
	}
	// New optional owners may have no inherited entry. Bound those allocations
	// independently too; source-present owners have already been narrowed above.
	for _, target := range targets {
		if *target > 1<<20 {
			return checkpointFailure(errCheckpointLimit, "recovery_output_capacity", nil)
		}
	}
	return nil
}

// Install inherited ceilings before exposing any prepared outputs or tools.
// These keys are the common owner's versioned checkpoint configuration keys.
func checkpointRecoveryCeilings(h *Collaboration, d checkpointStateDocument) error {
	targets := map[string]reflect.Value{}
	add := func(owner any, fields string) {
		v := reflect.ValueOf(owner).Elem()
		for _, pair := range strings.Fields(fields) {
			p := strings.Split(pair, "=")
			targets[p[0]] = v.FieldByName(p[1])
		}
	}
	add(&h.options, "work.pending=MaxPending work.history=MaxWork participants=MaxParticipants work=WorkTimeout output.admissions=AdmissionCapacity output.outcomes=OutcomeCapacity output.events=EventCapacity")
	add(h.options.Delivery, "delivery.active=MaxActive delivery.intents=MaxIntents delivery.bytes=MaxIntentBytes")
	if h.assigned != nil {
		add(&h.assigned.options, "assigned.assignments=MaxAssignments assigned.reports=MaxReports assigned.text_bytes=MaxTextBytes assigned.results=ResultCapacity assigned.policy_workers=MaxPolicyWorkers assigned.policy=PolicyTimeout")
	}
	if h.peers != nil {
		add(&h.peers.options, "peer.pending=MaxPending peer.proposals=MaxProposals peer.deliveries=MaxDeliveries peer.recipients=MaxRecipients peer.bytes=MaxContentBytes peer.decisions=MaxDecisions peer.output.proposals=ProposalCapacity peer.output.receipts=ReceiptCapacity peer=Timeout")
	}
	if h.coordinator != nil {
		add(&h.coordinator.options, "coordinator.requests=RequestCapacity coordinator.results=ResultCapacity coordinator.decisions=MaxDecisions coordinator.workers=MaxWorkers coordinator.effects=MaxEffects coordinator.bytes=MaxBytes coordinator.metadata_bytes=MaxMetadataBytes coordinator.repairs=MaxRepairs coordinator=Timeout")
		if p := h.coordinator.participants; p != nil {
			add(&p.options, "participant.grants=MaxGrants participant.history=MaxHistory participant.view_bytes=MaxViewBytes participant.access=MaxAccessLifetime")
		}
		if o := h.coordinator.replacementOptions; o != nil {
			add(o, "replacement.requests=MaxRequests replacement.workers=MaxWorkers replacement.assignments=MaxAssignments replacement.bytes=MaxBytes replacement.artifacts=MaxArtifacts replacement=Timeout")
		}
	}
	if h.ownership != nil {
		add(&h.ownership.options, "ownership.nodes=MaxNodes ownership.edges=MaxEdges ownership.label_bytes=MaxLabelBytes ownership.history=MaxHistory ownership.workers=MaxWorkers ownership.effects=MaxEffects ownership.text_bytes=MaxTextBytes ownership.validation=ValidationTimeout")
	}
	if h.supervisor != nil {
		add(&h.supervisor.options, "supervisor.pending=MaxPending supervisor.requests=MaxRequests supervisor.turns=MaxTurns supervisor.root_turns=MaxTurnsPerRoot supervisor.repairs=MaxRepairs supervisor.prompt_bytes=MaxPromptBytes supervisor.response_bytes=MaxResponseBytes supervisor.results=ResultCapacity supervisor.turn=TurnTimeout")
	}
	if h.liveness != nil {
		add(&h.liveness.options, "liveness.pings=MaxPings liveness.escalations=MaxEscalations liveness.history=MaxHistory liveness.records=MaxRecords liveness.receipts=ReceiptCapacity liveness.escalation_output=EscalationCapacity liveness.workers=MaxWorkers liveness.inactivity=InactivityInterval liveness.response=ResponseTimeout liveness.handler=HandlerTimeout")
	}
	if h.room != nil {
		add(&h.room.options, "room.admitted_work=MaxAdmittedWork room.elapsed=MaxElapsed")
	}
	if h.limits != nil {
		add(&h.limits.effective, "limits.native_attempts=MaxNativeAttempts limits.total_native_attempts=MaxTotalNativeAttempts limits.claim_records=MaxClaimRecords limits.repairs_per_root=MaxRepairsPerRoot limits.work=WorkTimeout limits.coordination=CoordinationTimeout")
	}
	set := func(kind string, n uint64) error {
		v, ok := targets[kind]
		if !ok || !v.IsValid() || !v.CanSet() || v.Kind() != reflect.Int && v.Kind() != reflect.Int64 {
			return checkpointFailure(errCheckpointUnsupported, "recovery_owner_missing", nil)
		}
		if n > uint64(^uint64(0)>>1) || v.OverflowInt(int64(n)) {
			return checkpointFailure(errCheckpointLimit, "recovery_owner_bound", nil)
		}
		if n > 0 && (v.Int() == 0 || uint64(v.Int()) > n) {
			v.SetInt(int64(n))
		}
		return nil
	}
	found := false
	for _, row := range d.Records {
		if p := row.Policy; p != nil && p.Configuration != nil {
			found = true
			peer, coordinator := false, false
			for _, v := range p.Configuration.Capacities {
				peer = peer || v.Kind == "peer.pending"
				coordinator = coordinator || v.Kind == "coordinator.requests"
			}
			if peer && !coordinator && !p.Configuration.PeerProposalHistory {
				return checkpointFailure(errCheckpointUnsupported, "recovery_peer_history_unknown", nil)
			}
			for _, v := range p.Configuration.Capacities {
				if err := set(v.Kind, v.Value); err != nil {
					return err
				}
			}
			for _, v := range p.Configuration.Timeouts {
				if err := set(v.Kind, uint64(v.Nanoseconds)); err != nil {
					return err
				}
			}
		}
	}
	if !found {
		return checkpointFailure(errCheckpointUnsupported, "recovery_configuration_missing", nil)
	}
	// No consumer can hold these channels yet. Once PrepareRecovery returns their
	// identity is fixed for the entire normal and recovered lifecycle.
	resize := func(channel any, n int) {
		v := reflect.ValueOf(channel).Elem()
		if v.Cap() != n {
			v.Set(reflect.MakeChan(v.Type(), n))
		}
	}
	resize(&h.admissions, h.options.AdmissionCapacity)
	resize(&h.outcomes, h.options.OutcomeCapacity)
	resize(&h.events, h.options.EventCapacity)
	if h.assigned != nil {
		resize(&h.assigned.admissions, h.options.AdmissionCapacity)
		resize(&h.assigned.outcomes, h.options.OutcomeCapacity)
		resize(&h.assigned.results, h.assigned.options.ResultCapacity)
	}
	if h.peers != nil {
		resize(&h.peers.proposals, h.peers.options.ProposalCapacity)
		resize(&h.peers.receipts, h.peers.options.ReceiptCapacity)
	}
	if h.coordinator != nil {
		resize(&h.coordinator.requests, h.coordinator.options.RequestCapacity)
		resize(&h.coordinator.results, h.coordinator.options.ResultCapacity)
	}
	if h.liveness != nil {
		resize(&h.liveness.receipts, h.liveness.options.ReceiptCapacity)
		resize(&h.liveness.escalations, h.liveness.options.EscalationCapacity)
	}
	if s := h.supervisor; s != nil {
		if h.limits != nil {
			s.options.TurnTimeout = min(s.options.TurnTimeout, h.limits.effective.CoordinationTimeout)
			s.options.MaxRepairs = min(s.options.MaxRepairs, h.limits.effective.MaxRepairsPerRoot)
		}
		resize(&s.queue, s.options.MaxPending)
		resize(&s.results, s.options.ResultCapacity)
	}
	return nil
}

func checkpointRecoveryCounts(h *Collaboration, v *checkpointLifetime) (*collaborationLimitState, error) {
	if v == nil {
		if h.limits == nil {
			return nil, nil
		}
		return newCollaborationLimitState(h.id, h.limits.effective, h.limits.maxWork, h.limits.maxRoots)
	}
	narrowed, err := checkpointRecoveryLifetimeValue(v, v.Effective)
	if err != nil {
		return nil, err
	}
	v = narrowed
	effective := func(b checkpointLifetimeBounds) EffectiveCollaborationLimits {
		return EffectiveCollaborationLimits{int(b.MaxNativeAttempts), int(b.MaxTotalNativeAttempts), int(b.MaxClaimRecords), int(b.MaxRepairsPerRoot), time.Duration(b.WorkTimeout), time.Duration(b.CoordinationTimeout)}
	}
	if h.limits == nil {
		return nil, checkpointFailure(errCheckpointUnsupported, "recovery_count_owner", nil)
	}
	s, err := newCollaborationLimitState(h.id, effective(v.Effective), h.options.MaxWork, h.limits.maxRoots)
	if err != nil {
		return nil, err
	}
	s.accepted, s.reserved, s.inFlight, s.records = v.Accepted, v.Reserved, v.InFlight, int(v.Claims)
	exhaustion := func(e *checkpointLimitExhaustion) *CollaborationLimitError {
		if e == nil {
			return nil
		}
		v := &CollaborationLimitError{Kind: e.Kind, Scope: e.Scope, CollaborationID: e.CollaborationID, WorkID: e.WorkID, RootID: e.RootID, Participant: e.Participant, AgentID: e.AgentID, TaskID: e.TaskID, Limit: e.Limit, Used: e.Used, Reserved: e.Reserved}
		if e.Deadline.Present {
			v.Deadline = checkpointStampTime(e.Deadline)
		}
		return v
	}
	s.exhaustion = exhaustion(v.Exhaustion)
	for _, x := range v.Work {
		w := &collaborationWorkLimitState{roots: map[string]*RepairRootLimitState{}, row: WorkExecutionLimitState{CollaborationID: h.id, WorkID: x.WorkID, Effective: effective(x.Effective), AdmittedAt: checkpointStampTime(x.AdmittedAt), Deadline: checkpointStampTime(x.Deadline), Accepted: x.Accepted, Reserved: x.Reserved, InFlight: x.InFlight, Retired: x.Retired}}
		w.row.Exhaustion = exhaustion(x.Exhaustion)
		for _, a := range x.Attempts {
			c := &collaborationAttemptClaim{owner: s, work: w, index: len(w.claims), row: NativeAttemptState{Correlation: Correlation{CollaborationID: h.id, WorkID: x.WorkID, Participant: a.Participant}, ClaimID: a.ClaimID, AgentID: a.AgentID, AssignmentID: a.AssignmentID, Epoch: a.Epoch, Role: a.Role, Purpose: a.Purpose, RootID: a.RootID, ProposalID: a.ProposalID, TaskID: a.TaskID, State: a.State, Deadline: checkpointStampTime(a.Deadline), Invalidated: a.Invalidated}}
			w.claims = append(w.claims, c)
			s.nextClaim = max(s.nextClaim, a.ClaimID)
			if a.TaskID != "" {
				s.tasks[a.TaskID] = c
			}
		}
		for _, r := range x.Roots {
			w.roots[r.RootID] = &RepairRootLimitState{RootID: r.RootID, Deadline: checkpointStampTime(r.Deadline), Repairs: append([]RepairLimitState(nil), r.Repairs...)}
			s.rootRecords++
		}
		s.works[x.WorkID] = w
		s.order = append(s.order, w)
	}
	if len(s.order) > s.maxWork || s.rootRecords > s.maxRoots {
		return nil, ErrWorkLimit
	}
	return s, nil
}

func checkpointRecoveryInstalledOptions(h *Collaboration) collaborationOptions {
	o := collaborationOptions{CollaborationOptions: h.options, Pipeline: h.pipeline}
	if h.assigned != nil {
		o.AssignedWork = &h.assigned.options
	}
	if h.peers != nil {
		o.Peers = &h.peers.options
	}
	if h.coordinator != nil {
		o.Coordinator = &h.coordinator.options
		o.Replacements = h.coordinator.replacementOptions
	}
	if p := h.participantPolicyLocked(); p != nil {
		o.Participants = &p.options
	}
	if h.ownership != nil {
		o.WorkOwnership = &h.ownership.options
	}
	if h.liveness != nil {
		o.WorkLiveness = &h.liveness.options
	}
	if h.room != nil {
		o.Room = &h.room.options
	}
	// These profiles derive their room requirements during allocation. Feed
	// current implementations back through that same path without derived inputs.
	if h.pipeline != nil {
		pipeline := *h.pipeline
		pipeline.MaxAdmittedWork, pipeline.MaxElapsed = h.room.options.MaxAdmittedWork, h.room.options.MaxElapsed
		o.Pipeline, o.Room = &pipeline, nil
	} else if o.Connection != nil && o.Room != nil {
		room := *o.Room
		room.Required, room.Groups = nil, nil
		o.Room = &room
	}
	if h.limits != nil {
		v := h.limits.effective
		o.Limits = &CollaborationLimits{Clock: h.limitClock, MaxNativeAttempts: v.MaxNativeAttempts, MaxTotalNativeAttempts: v.MaxTotalNativeAttempts, MaxClaimRecords: v.MaxClaimRecords, MaxRepairsPerRoot: v.MaxRepairsPerRoot, WorkTimeout: v.WorkTimeout, CoordinationTimeout: v.CoordinationTimeout}
	}
	return checkpointCopyConfiguration(reflect.ValueOf(o)).Interface().(collaborationOptions)
}

// Final time shares the ordinary h.mu -> controllers -> SDK clock lock order.
// Hold manual time through publication so Advance cannot cross the commit cut.
// Past historical deadlines remain past; they never receive a new duration.
func (h *Collaboration) checkpointRecoveryTimeCut(v checkpointLifetimeEvidence) (func(), error) {
	unlock := func() {}
	now := time.Now()
	if h.limitManual != nil {
		h.limitManual.mu.Lock()
		unlock = h.limitManual.mu.Unlock
		now = h.limitManual.now
	}
	fail := func(kind error, operation string) (func(), error) {
		unlock()
		return nil, checkpointFailure(kind, operation, nil)
	}
	at, err := checkpointTime(now)
	if err != nil || !at.Present || !at.valid() {
		return fail(errCheckpointInvalid, "resume_clock")
	}
	if checkpointStampBefore(at, v.At) {
		return fail(errCheckpointConflict, "resume_clock")
	}
	saved := checkpointStampTime(v.Source.Time.Captured)
	if !saved.Add(now.Sub(saved)).Equal(now) {
		return fail(errCheckpointInvalid, "resume_time_overflow")
	}
	for _, deadline := range v.Deadlines {
		end := checkpointStampTime(deadline.Effective)
		if now.Before(end) && !now.Add(end.Sub(now)).Equal(end) {
			return fail(errCheckpointInvalid, "resume_deadline_overflow")
		}
	}
	return unlock, nil
}

// Produce the unique narrowed view of an original W5 observation. Identity,
// usage, task acceptance, exhaustion and repair evidence never change here.
func checkpointRecoveryLifetimeValue(original *checkpointLifetime, bounds checkpointLifetimeBounds) (*checkpointLifetime, error) {
	if !checkpointEffectiveLimits(bounds) || checkpointTightenCounts(original.Effective, bounds) != bounds {
		return nil, checkpointFailure(errCheckpointInvalid, "recovery_count_bounds", nil)
	}
	v := *original
	v.Effective, v.Work = bounds, nil
	for _, old := range original.Work {
		w := old
		w.Effective = checkpointTightenCounts(old.Effective, bounds)
		deadline, err := limitDeadline(checkpointStampTime(old.AdmittedAt), time.Duration(w.Effective.WorkTimeout))
		if err != nil {
			return nil, checkpointFailure(errCheckpointInvalid, "recovery_work_deadline", err)
		}
		cut, _ := checkpointTime(deadline)
		if checkpointStampBefore(cut, w.Deadline) {
			w.Deadline = cut
		}
		w.Attempts = append([]checkpointLifetimeClaim(nil), old.Attempts...)
		for i := range w.Attempts {
			if checkpointStampBefore(w.Deadline, w.Attempts[i].Deadline) {
				w.Attempts[i].Deadline = w.Deadline
			}
		}
		w.Roots = append([]checkpointLifetimeRoot(nil), old.Roots...)
		for i := range w.Roots {
			r := &w.Roots[i]
			if delta := old.Effective.CoordinationTimeout - w.Effective.CoordinationTimeout; delta > 0 {
				r.Deadline, err = checkpointTime(checkpointStampTime(r.Deadline).Add(-time.Duration(delta)))
				if err != nil {
					return nil, err
				}
			}
			if checkpointStampBefore(w.Deadline, r.Deadline) {
				r.Deadline = w.Deadline
			}
		}
		v.Work = append(v.Work, w)
	}
	return &v, nil
}

func checkpointRecoveryWorkBounds(a, b checkpointWorkRecord) bool {
	if !a.Deadline.Present || !b.Deadline.Present || checkpointStampBefore(a.Deadline, b.Deadline) || b.TimeoutNanoseconds <= 0 || b.TimeoutNanoseconds > a.TimeoutNanoseconds || b.MaxNativeAttempts > a.MaxNativeAttempts || b.MaxRepairsPerRoot > a.MaxRepairsPerRoot || a.MaxNativeAttempts > 0 && b.MaxNativeAttempts == 0 || a.MaxRepairsPerRoot > 0 && b.MaxRepairsPerRoot == 0 {
		return false
	}
	a.Deadline, a.TimeoutNanoseconds, a.MaxNativeAttempts, a.MaxRepairsPerRoot = b.Deadline, b.TimeoutNanoseconds, b.MaxNativeAttempts, b.MaxRepairsPerRoot
	return reflect.DeepEqual(a, b)
}

// All narrowed work and count rows share the one recovery-origin cut. No
// intermediate shard can claim new totals or a different effective ceiling.
func (h *Collaboration) checkpointRecoveryBoundRows() ([]checkpointStateRecord, error) {
	var rows []checkpointStateRecord
	for _, w := range h.work {
		owner := h.checkpointOwners.works[w]
		v := *owner.row.Work
		v.Deadline, _ = checkpointTime(w.limitDeadline)
		v.TimeoutNanoseconds = min(v.TimeoutNanoseconds, int64(h.options.WorkTimeout))
		if h.limits != nil && h.limits.works[w.row.WorkID] != nil {
			effective := h.limits.works[w.row.WorkID].row.Effective
			v.TimeoutNanoseconds = min(v.TimeoutNanoseconds, int64(effective.WorkTimeout))
			v.MaxNativeAttempts, v.MaxRepairsPerRoot = uint64(effective.MaxNativeAttempts), uint64(effective.MaxRepairsPerRoot)
		}
		if !reflect.DeepEqual(v, *owner.row.Work) {
			owner.row.Work = &v
			rows = append(rows, owner.row)
		}
	}
	if h.limits == nil {
		return rows, nil
	}
	// Preserve each shard's historical totals; only narrowed bounds change rows.
	for _, row := range h.journal.rows {
		if row.Limit == nil || row.Limit.Lifetime == nil {
			continue
		}
		narrowed, err := checkpointRecoveryLifetimeValue(row.Limit.Lifetime, checkpointLifetimeEffective(h.limits.effective))
		if err != nil {
			return nil, err
		}
		if reflect.DeepEqual(narrowed, row.Limit.Lifetime) {
			continue
		}
		narrowed.Revision = h.journal.snapshot.Position.JournalSequence + 1
		limit := *row.Limit
		limit.Lifetime = narrowed
		row.Limit = &limit
		rows = append(rows, row)
	}
	return rows, nil
}
