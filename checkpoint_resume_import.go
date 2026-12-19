package agents

import (
	"context"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// Recovery is an explicit lifecycle boundary in the original journal. The source
// prefix stays unchanged, including its old terminal lifecycle and reservations.
type checkpointRecoveryOrigin struct {
	SourceCheckpointID                                       string `json:"sourceCheckpointId,omitempty"`
	SourceDigest, SourcePayloadDigest, OriginID, Incarnation string
	SourcePosition                                           checkpointPosition
}

func checkpointRecoveryFeatures() []string {
	return []string{"explicit_recovery_v1", "owner_records_v1", "participant_roles_v1", "recovery_time_v1", "whole_history_v1"}
}
func checkpointValidateRecovery(r checkpointJournalRecord, previous []checkpointJournalRecord) error {
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "recovery_origin", nil) }
	changed := false
	for _, c := range r.Changes {
		if c.After == nil || c.After.Lifecycle == nil {
			continue
		}
		if c.Before == nil || c.Before.Lifecycle == nil {
			if c.After.Lifecycle.Incarnation != "" {
				return fail()
			}
			continue
		}
		if c.Before.Lifecycle.Incarnation != c.After.Lifecycle.Incarnation {
			changed = true
			if r.Recovery == nil || c.After.Lifecycle.Incarnation != r.Recovery.Incarnation {
				return fail()
			}
		}
	}
	v := r.Recovery
	if v == nil {
		if r.Kind == "recovery_origin" {
			return fail()
		}
		return nil
	}
	if r.Owner != "collaboration" || r.Mutation != "logical" || r.Disposition != "applied" || len(r.References) != 0 || r.Native != nil || r.Callback != nil || r.Coordinator != nil || r.CoordinatorDecision != nil || r.PeerDecision != nil || r.DeliveryEvent != nil || r.Supervisor != nil || r.StatusPolicy != nil || r.ReplacementPreparation != nil {
		return fail()
	}
	for _, change := range r.Changes {
		before, after := change.Before, change.After
		if before == nil || after == nil {
			return fail()
		}
		switch {
		case after.Lifecycle != nil:
		case after.Policy != nil && after.ID == "owner-configuration" && after.Policy.Kind == "owner_configuration":
		case after.Work != nil:
			if before.Work == nil || !checkpointRecoveryWorkBounds(*before.Work, *after.Work) {
				return fail()
			}
		case after.Limit != nil && after.Limit.Lifetime != nil:
			if before.Limit == nil || before.Limit.Lifetime == nil {
				return fail()
			}
		default:
			return fail()
		}
	}
	n := v.SourcePosition.JournalSequence
	if r.Kind != "recovery_origin" || !r.Terminal || !changed || !checkpointOptionalLabel(v.SourceCheckpointID) || !checkpointDigestValid(v.SourceDigest) || !checkpointDigestValid(v.SourcePayloadDigest) || !checkpointRecordLabel(v.Incarnation) || !checkpointRecordLabel(v.OriginID) || n == 0 || n > uint64(len(previous)) || previous[n-1].After != v.SourcePosition || !v.SourcePosition.precedes(r.Before) {
		return fail()
	}
	found := false
	for _, p := range previous {
		if p.Recovery != nil && (p.Recovery.Incarnation == v.Incarnation || p.Sequence > n) {
			return fail()
		}
		for _, c := range p.Changes {
			if c.After != nil && c.After.Genesis != nil {
				found = c.After.Genesis.OriginID == v.OriginID
			}
		}
	}
	if !found {
		return fail()
	}
	return nil
}

// CheckpointRecoveryState identifies imported evidence separately from live
// outcomes. Source preserves explicit omissions and original financial domains;
// its data is privileged host evidence. BlockedWork requires host reconciliation.
type CheckpointRecoveryState struct {
	Incarnation string
	Source      *Checkpoint
	BlockedWork []string
}

func (h *Collaboration) recoverySnapshotLocked() *CheckpointRecoveryState {
	if h.recovery == nil {
		return nil
	}
	v := *h.recovery
	v.BlockedWork = slices.Clone(v.BlockedWork)
	return &v
}

// Imported physical owners have no running observer. Certify their exact source
// prefix and canonical W3 facts; newly submitted work still needs live coverage.
func (h *Collaboration) checkpointRecoveryCoverageLocked(snapshot checkpointJournalSnapshot, limits checkpointReadLimits) (uint64, bool) {
	if h.recovery == nil {
		return 0, true
	}
	source := h.recovery.Source
	if source == nil || source.candidate == nil || h.ownership == nil {
		return 0, false
	}
	d, err := checkpointDecodeDocument(source.Payload(), limits)
	if err != nil || len(snapshot.Records) < len(d.Journal.Records) || !reflect.DeepEqual(snapshot.Records[:len(d.Journal.Records)], d.Journal.Records) {
		return 0, false
	}
	original, err := checkpointPhysicalOwners(d, limits, checkpointDigest(source.Payload()))
	if err != nil {
		return 0, false
	}
	checkpointRestoreDispositions(original, snapshot.Records[len(d.Journal.Records):])
	fences := map[string]*ownershipFence{}
	effects := map[string]*ownershipEffect{}
	for _, f := range original.fences {
		fences[f.row.ID] = f
	}
	for _, e := range original.effects {
		effects[e.row.ID] = e
	}
	for _, f := range h.ownership.fences {
		if f.historical == nil {
			continue
		}
		old := fences[f.row.ID]
		if old == nil || !reflect.DeepEqual(f.row, old.row) || !reflect.DeepEqual(f.historical, old.historical) || !reflect.DeepEqual(f.disposition, old.disposition) || f.work != h.byID[f.row.WorkID] || f.assignment != checkpointRecoveryAssignment(f.work, f.row.AssignmentID, f.row.Epoch) {
			return 0, false
		}
		delete(fences, f.row.ID)
	}
	for _, e := range h.ownership.effects {
		if e.historical == nil {
			continue
		}
		old := effects[e.row.ID]
		if old == nil || !reflect.DeepEqual(e.row, old.row) || !reflect.DeepEqual(e.historical, old.historical) || e.work != h.byID[e.row.WorkID] || e.assignment != checkpointRecoveryAssignment(e.work, e.row.AssignmentID, e.row.Epoch) {
			return 0, false
		}
		delete(effects, e.row.ID)
	}
	return d.Position.JournalSequence, len(fences) == 0 && len(effects) == 0
}

type checkpointRecoveryImport struct {
	shadow   *Collaboration
	history  checkpointHistoryEvidence
	lifetime checkpointLifetimeEvidence
}

func checkpointRecoveryDraft(h *Collaboration, av checkpointAuthorityEvidence, history checkpointHistoryEvidence, lifetime checkpointLifetimeEvidence, ownership *collaborationOwnership) (*checkpointRecoveryImport, error) {
	j, err := newCheckpointJournal(av.Source.OriginID, lifetime.EffectiveJournal)
	if err != nil {
		return nil, err
	}
	j.snapshot = av.Source.Journal
	j.snapshot.Options = lifetime.EffectiveJournal
	j.rows = av.Source.Records
	for _, r := range j.snapshot.Reservations {
		j.reservations[r.ID] = r
		j.terminalHistory += r.Terminal.Entries
		if r.AcceptanceValidation > 0 {
			j.terminalHistory++
		}
		n, e := strconv.ParseUint(strings.TrimPrefix(r.ID, "reservation-"), 10, 64)
		if e != nil {
			return nil, checkpointFailure(errCheckpointInvalid, "recovery_reservation", e)
		}
		j.next = max(j.next, n)
	}
	for _, r := range j.snapshot.Records {
		j.ids[[2]string{"record", r.ID}], j.ids[[2]string{"transaction", r.TransactionID}] = true, true
		for _, c := range r.Changes {
			v := *c.After
			j.history[checkpointReference{v.Kind, v.ID, v.Version}] = v
		}
	}
	for _, r := range j.rows {
		n, e := checkpointGraphRecordBytes(r)
		if e != nil {
			return nil, e
		}
		j.rowBytes[checkpointReference{r.Kind, r.ID, r.Version}] = n
	}
	s := &Collaboration{id: h.id, context: h.context, options: h.options, pipeline: h.pipeline, peers: h.peers, assigned: h.assigned, coordinator: h.coordinator, liveness: h.liveness, room: h.room, limitClock: h.limitClock, journal: j, ownership: ownership, byID: map[string]*collaborationWork{}, leases: map[string]*collaborationLease{}, checkpointOwners: &checkpointRuntimeOwners{members: map[*collaborationLease]checkpointStateOwner{}, works: map[*collaborationWork]checkpointStateOwner{}, capabilities: map[string]checkpointStateOwner{}}}
	// Canonical W3 owners hold the historical uncertainty. No worker or old lease
	// is attached, and no physical return is fabricated by importing these owners.
	temp := &Collaboration{context: h.context}
	options := WorkOwnershipOptions{}
	if h.ownership != nil {
		options = h.ownership.options
	}
	if err := temp.initWorkOwnership(&options); err != nil {
		return nil, err
	}
	ownership.context, ownership.cancel, ownership.options = temp.ownership.context, temp.ownership.cancel, temp.ownership.options
	ownership.byID, ownership.inFlight, ownership.pending = map[string]WorkTransactionResult{}, map[string]WorkTransaction{}, map[string]*workOwnershipPending{}
	draft := &checkpointRecoveryImport{s, history, lifetime}
	complete := false
	defer func() {
		if !complete {
			draft.close()
		}
	}()
	for _, r := range av.Source.Records {
		if r.Work == nil {
			continue
		}
		v := r.Work
		life, cancel := context.WithCancel(h.context)
		w := &collaborationWork{historical: true, context: life, cancel: cancel, routeContext: life, routeCancel: cancel, ready: make(chan struct{}), row: CollaborationWork{Correlation: Correlation{CollaborationID: h.id, WorkID: v.WorkID}, Goal: checkpointRecoveryText(v.Goal), State: v.State}, limitDeadline: checkpointStampTime(v.Deadline)}
		close(w.ready)
		w.delivery = WorkDeliveryRecord{CollaborationID: h.id, WorkID: v.WorkID, AdmissionSequence: v.AdmissionSequence, ActivationSequence: v.ActivationSequence, Phase: "blocked", Settled: v.Settled}
		if v.Settled {
			w.delivery.Phase = "settled"
		}
		if v.Mode != "legacy" {
			w.assigned = &assignedWorkRecord{context: life, execution: life, cancelExecution: cancel, reports: map[string]*workReportRecord{}, row: AssignedWorkSnapshot{CollaborationID: h.id, WorkID: v.WorkID, Goal: w.row.Goal, Status: WorkStatus(v.State), Revision: v.OwnerRevision, Deadline: w.limitDeadline, CancellationRequested: v.CancellationRequested, Settled: v.Settled, Err: checkpointRecoveryError(v.Error)}}
		}
		if v.Mode == "pipeline" {
			w.pipeline = &pipelineRoot{}
		}
		s.work = append(s.work, w)
		s.byID[v.WorkID] = w
		owner := checkpointStateOwner{row: r}
		for _, record := range av.Source.Journal.Records {
			if record.Kind != "work" {
				continue
			}
			for _, change := range record.Changes {
				if change.After.Work != nil && change.After.Work.WorkID == v.WorkID {
					owner.reservation = record.ReservationID
				}
			}
		}
		s.checkpointOwners.works[w] = owner
	}
	for _, r := range av.Source.Records {
		if v := r.Assignment; v != nil {
			w := s.byID[v.WorkID]
			if w == nil {
				return nil, checkpointFailure(errCheckpointInvalid, "recovery_work", nil)
			}
			a := &assignedAssignment{historical: true, sourceAssignment: v, workID: v.WorkID, retired: v.Retired, blocked: true, ready: make(chan struct{}), row: WorkAssignmentSnapshot{WorkAssignment: WorkAssignment{Participant: v.Participant, Responsibility: checkpointRecoveryText(v.Responsibility), Candidates: slices.Clone(v.Candidates), Supervisor: v.Supervisor}, AssignmentID: v.AssignmentID, AgentID: v.AgentID, TaskID: v.TaskID, Epoch: v.Epoch, PipelineStageID: v.PipelineStageID, Unowned: v.Unowned, ContinuationBlocked: true, Retired: v.Retired}, content: checkpointRecoveryText(v.Content)}
			close(a.ready)
			if w.assigned != nil {
				if v.Retired {
					w.assigned.retired = append(w.assigned.retired, a)
				} else {
					w.assigned.assignments = append(w.assigned.assignments, a)
				}
			} else if v.Retired {
				w.legacyRetired = append(w.legacyRetired, a)
			} else {
				w.legacyOwner = a
				w.row.Participant, w.row.AgentID = v.Participant, v.AgentID
			}
		}
	}
	s.checkpointRecoveryAssignmentOrder(av.Source.Journal.Records)
	for _, f := range ownership.fences {
		f.work = s.byID[f.row.WorkID]
		f.assignment = checkpointRecoveryAssignment(f.work, f.row.AssignmentID, f.row.Epoch)
		ownership.revision = max(ownership.revision, f.historical.OwnershipRevision)
	}
	for _, e := range ownership.effects {
		e.work = s.byID[e.row.WorkID]
		e.assignment = checkpointRecoveryAssignment(e.work, e.row.AssignmentID, e.row.Epoch)
	}
	s.checkpointRecoveryHistory(history)
	if err := s.checkpointRecoveryOwners(h, av, lifetime); err != nil {
		return nil, err
	}
	for _, r := range av.Source.Records {
		if v := r.Dependency; v != nil {
			next, e := ownership.graph.stage([]collaborationDependencyEdge{{dependent: v.Dependent, prerequisite: v.Prerequisite, condition: collaborationDependencyCondition(v.Condition)}}, s.graphLimitsLocked())
			if e != nil {
				return nil, e
			}
			ownership.graph = *next
		}
	}
	s.limits, err = checkpointRecoveryCounts(h, lifetime.Counts)
	if err != nil {
		return nil, err
	}
	if s.limits != nil {
		slices.SortFunc(s.limits.order, func(a, b *collaborationWorkLimitState) int {
			return intCompare(s.byID[a.row.WorkID].delivery.AdmissionSequence, s.byID[b.row.WorkID].delivery.AdmissionSequence)
		})
	}
	for _, deadline := range lifetime.Deadlines {
		if deadline.Kind == "work" {
			w := s.byID[deadline.ID]
			w.limitDeadline = checkpointStampTime(deadline.Effective)
			if w.assigned != nil {
				w.assigned.row.Deadline = w.limitDeadline
			}
		}
	}
	slices.SortFunc(s.work, func(a, b *collaborationWork) int {
		return intCompare(a.delivery.AdmissionSequence, b.delivery.AdmissionSequence)
	})
	if len(s.work) > h.options.MaxWork || len(ownership.fences) > ownership.options.MaxHistory || len(ownership.effects) > ownership.options.MaxHistory {
		return nil, ErrWorkLimit
	}
	for _, w := range s.work {
		if w.assigned != nil && (len(w.assigned.assignments) > s.assigned.options.MaxAssignments || len(w.assigned.reports) > s.assigned.options.MaxReports) {
			return nil, ErrWorkLimit
		}
	}
	complete = true
	return draft, nil
}
func intCompare(a, b uint64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
func checkpointRecoveryText(v checkpointContentValue) string {
	if v.State == "included" && v.Text != nil {
		return *v.Text
	}
	return ""
}
func checkpointRecoveryAssignment(w *collaborationWork, id string, epoch uint64) *assignedAssignment {
	if w != nil {
		for _, a := range allWorkAssignments(w) {
			if a.row.AssignmentID == id && a.row.Epoch == epoch {
				return a
			}
		}
	}
	return nil
}

func (d *checkpointRecoveryImport) commitLocked(ctx, exclusion context.Context, r *CheckpointReservation, receipt CheckpointResumeReceipt, av checkpointAuthorityEvidence, lv checkpointLifetimeEvidence) error {
	h, s := r.owner.core, d.shadow
	var high uint64
	for _, record := range av.Source.Journal.Records {
		for _, change := range record.Changes {
			v := change.After
			if v.Participant != nil {
				p := v.Participant
				high = max(high, p.MembershipRevision, p.LeaseRevision, p.GrantRevision)
			}
			if v.Assignment != nil {
				high = max(high, v.Assignment.Epoch)
			}
			if v.Work != nil {
				high = max(high, v.Work.OwnerRevision, v.Work.AdmissionRevision, v.Work.TerminalRevision)
			}
			if v.Fence != nil {
				high = max(high, v.Fence.OwnerRevision, v.Fence.OwnershipRevision)
			}
			if v.Effect != nil {
				high = max(high, v.Effect.OwnershipRevision)
			}
			if v.Metadata != nil {
				high = max(high, v.Metadata.Revision)
			}
			if v.Group != nil {
				high = max(high, v.Group.Revision)
			}
			if v.Grant != nil {
				high = max(high, v.Grant.PolicyRevision, v.Grant.LeaseRevision, v.Grant.GrantRevision)
			}
			if v.Policy != nil && v.Policy.Configuration != nil {
				c := v.Policy.Configuration
				high = max(high, c.OwnershipRevision, c.ParticipantPolicyRevision)
			}
		}
	}
	high = max(high, av.Source.Position.Revision)
	if high > ^uint64(0)-uint64(len(r.bindings))-1 {
		return ErrWorkLimit
	}
	s.membershipRevision = high
	s.ownership.revision = high
	if s.coordinator != nil {
		s.coordinator.revision = high + 1
		if s.coordinator.participants != nil {
			s.coordinator.participants.revision = high + 1
		}
	}
	if s.peers != nil {
		s.peers.groupRevision = high + 1
	}
	// Preflight every journal write on detached containers. Public Attach is never
	// called; the live controllers and core remain unchanged until the final cut.
	for _, row := range av.Source.Records {
		if row.Participant != nil {
			v := *row.Participant
			v.Current, v.Retired = false, true
			row.Participant = &v
		} else if row.Grant != nil && checkpointOneOf(row.Grant.State, "active", "approved", "requested") {
			v := *row.Grant
			v.State = "revoked"
			row.Grant = &v
		} else if row.Assignment != nil {
			v := *row.Assignment
			v.ContinuationBlocked = true
			row.Assignment = &v
		} else if row.Group != nil && s.peers != nil {
			v := *row.Group
			v.Participants, v.Revision = slices.Clone(s.peers.groups[v.Name]), s.peers.groupRevision
			row.Group = &v
		} else {
			continue
		}
		id, err := s.checkpointReserve("recovery_retire", 1, 1, 1)
		if err != nil {
			return err
		}
		if err = s.checkpointCommitLocked(id, "recovery_retire", true, true, row); err != nil {
			return err
		}
	}
	for _, row := range lv.Timers {
		id, err := s.checkpointReserve("liveness", 1, 1, 1)
		if err != nil {
			return err
		}
		if err = s.checkpointCommitLocked(id, "liveness", true, true, row); err != nil {
			return err
		}
	}
	for i, b := range r.bindings {
		c := b.Agent.c
		epoch := high + uint64(i) + 1
		life, cancel := context.WithCancel(c.ctx)
		lease := &collaborationLease{agent: b.Agent, handle: h, context: life, cancel: cancel, stop: make(chan struct{}), revision: epoch}
		role := r.view.Candidates[i].Role
		grant := uint64(0)
		if c.collaborationTools != nil {
			if c.collaborationTools.grantRevision == ^uint64(0) {
				cancel()
				return ErrWorkLimit
			}
			grant = max(c.collaborationTools.grantRevision, high) + 1
		}
		if err := s.checkpointAttachLocked(b.Participant, role, lease, epoch, grant); err != nil {
			cancel()
			return err
		}
		s.leases[b.Participant] = lease
		s.membershipRevision = epoch
		if role == "supervisor" {
			s.supervisor.alias, s.supervisor.lease = b.Participant, lease
			s.supervisor.attached, s.supervisor.roleID = true, receipt.incarnation
		}
	}
	if s.limits != nil {
		failure, e := s.checkpointReserve("limit_observation", 1, 1, 1)
		if e != nil {
			return e
		}
		if e = s.journal.accept(failure); e != nil {
			return e
		}
		s.limits.checkpoint = &checkpointCountOwner{h: h, failure: failure, claims: map[uint64]string{}}
	}
	s.admissions, s.outcomes, s.events = h.admissions, h.outcomes, h.events
	configuration, err := s.checkpointConfiguration(s.journal.snapshot.Options.PolicyRequirements)
	if err != nil {
		return err
	}
	configuration.Recipes = av.Recipes
	configuration.OwnershipRevision = s.ownership.revision + 1
	life, err := s.checkpointReserve("lifecycle", 2, 1, 1)
	if err != nil {
		return err
	}
	if err = s.journal.accept(life); err != nil {
		return err
	}
	s.checkpointOwners.lifecycle = life
	v := checkpointLifecycleRecord{Intake: "open", Incarnation: receipt.incarnation, Error: checkpointSafeError{Category: "none"}}
	origin := checkpointRecoveryOrigin{SourceCheckpointID: receipt.source.Header().CheckpointID, SourceDigest: receipt.source.ArtifactDigest(), SourcePayloadDigest: checkpointDigest(receipt.source.Payload()), OriginID: av.Source.OriginID, Incarnation: receipt.incarnation, SourcePosition: av.Source.Position}
	boundRows, err := s.checkpointRecoveryBoundRows()
	if err != nil {
		return err
	}
	boundRows = append(boundRows, checkpointStateRecord{Kind: "lifecycle", ID: "lifecycle", Lifecycle: &v}, checkpointStateRecord{Kind: "policy", ID: "owner-configuration", Policy: &checkpointPolicyRecord{Kind: "owner_configuration", State: "required", NeedsRebind: true, Configuration: &configuration}})
	id, err := s.checkpointReserve("recovery_origin", 1, 1, uint64(len(boundRows)))
	if err != nil {
		return err
	}
	if err = s.checkpointRowsLocked(id, checkpointJournalRecord{Kind: "recovery_origin", Owner: "collaboration", Mutation: "logical", Disposition: "applied", Terminal: true, Recovery: &origin, Error: checkpointSafeError{Category: "none"}}, true, boundRows...); err != nil {
		return err
	}
	for _, row := range s.journal.rows {
		if row.Work != nil {
			w := s.byID[row.Work.WorkID]
			owner := s.checkpointOwners.works[w]
			owner.row = row
			s.checkpointOwners.works[w] = owner
		}
	}
	for _, life := range []context.Context{ctx, exclusion, h.context, r.context} {
		if err := life.Err(); err != nil {
			return err
		}
	}
	if err := r.currentLocked(); err != nil {
		return err
	}
	unlockTime, err := h.checkpointRecoveryTimeCut(lv)
	if err != nil {
		return err
	}
	defer unlockTime()
	for _, life := range []context.Context{ctx, exclusion, h.context, r.context} {
		if err := life.Err(); err != nil {
			return err
		}
	}
	// The complete ordinary lease set, canonical owners and journal publish under
	// the common C3 locks. No failure, callback or output send follows these writes.
	previousOwnership := h.ownership
	h.journal, h.checkpointOwners, h.work, h.byID, h.ownership = s.journal, s.checkpointOwners, s.work, s.byID, s.ownership
	if previousOwnership != nil {
		previousOwnership.cancel()
	}
	h.membershipRevision = s.membershipRevision
	h.ownership.revision++
	h.deliverySequence, h.activationSequence = lv.AdmissionSequence, lv.ActivationSequence
	h.limits = s.limits
	h.coordinator, h.peers, h.room, h.liveness, h.supervisor = s.coordinator, s.peers, s.room, s.liveness, s.supervisor
	h.recovery = &CheckpointRecoveryState{Incarnation: receipt.incarnation, Source: receipt.source}
	for _, w := range h.work {
		if !w.delivery.Settled {
			h.recovery.BlockedWork = append(h.recovery.BlockedWork, w.row.WorkID)
		}
		if w.delivery.ActivationSequence != 0 && !w.delivery.Settled {
			h.deliveryActive++
		}
	}
	for i, b := range r.bindings {
		c, lease := b.Agent.c, s.leases[b.Participant]
		c.forkReserved = false
		c.lease = h
		if r.view.Candidates[i].Role == "supervisor" {
			go h.supervisorLoop(s.supervisor)
			go func() {
				select {
				case <-c.ctx.Done():
					_ = h.Close()
				case <-lease.stop:
				}
			}()
			continue
		}
		c.membership = lease
		state := c.collaborationTools
		state.grantRevision = max(state.grantRevision, high) + 1
		state.grantContext, state.grantCancel = context.WithCancel(lease.context)
		h.leases[b.Participant] = lease
		go h.watchCollaborationLease(b.Participant, lease)
	}
	r.held = false
	h.cancelPreparation = nil
	for _, stop := range r.stop {
		stop()
	}
	r.cancel()
	h.startCommittedLocked()
	d.shadow = nil
	return nil
}
func (d *checkpointRecoveryImport) close() {
	if d.shadow == nil {
		return
	}
	s := d.shadow
	for _, w := range s.work {
		w.cancel()
	}
	for _, l := range s.leases {
		l.cancel()
	}
	if s.supervisor != nil {
		s.supervisor.cancel()
	}
	s.ownership.cancel()
}
