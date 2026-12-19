package agents

import (
	"context"
	"reflect"
	"strconv"
	"strings"
	"sync"
)

// Native observations are append-only facts from the original execution owners.
// They deliberately do not manufacture the work/membership state owned by the
// other producers. Complete capture must bind these identities to that graph.
type checkpointNativeRecord struct {
	Domain              *checkpointFinancialDomain `json:"domain,omitempty"`
	Allowances          []checkpointAllowanceState `json:"allowances,omitempty"`
	Liveness            *checkpointLivenessNative  `json:"liveness,omitempty"`
	PipelineClaim       *checkpointReference       `json:"pipelineClaim,omitempty"`
	SupervisorRequestID string                     `json:"supervisorRequestId,omitempty"`
	SupervisorAttempt   uint64                     `json:"supervisorAttempt,omitempty"`
	DeliveryID          string                     `json:"deliveryId,omitempty"`
	Supervisor          *checkpointRecipient       `json:"supervisor,omitempty"`
	InitialAssignment   bool                       `json:"initialAssignment,omitempty"`
	Outcome             *checkpointOutcomeRecord   `json:"outcome,omitempty"`
	Incomplete          bool                       `json:"incomplete,omitempty"`
	LedgerRecorded      bool                       `json:"ledgerRecorded,omitempty"`
	IntentID            string                     `json:"intentId"`
	Phase               string                     `json:"phase"`
	Physical            checkpointPhysicalRecord   `json:"physical"`
	Money               *checkpointMoneyRecord     `json:"money,omitempty"`
}

type checkpointNativeKey struct{}
type checkpointNativeObserver struct {
	domain              *checkpointFinancialDomain
	liveness            *checkpointLivenessNative
	pipelineClaim       *checkpointReference
	supervisorRequestID string
	supervisorAttempt   uint64
	deliveryID          string
	content             checkpointContentConfiguration
	supervisor          *checkpointRecipient
	initialAssignment   bool
	assignmentReturn    string // Protected logical return of the original assignment owner.
	outcomeRecord       *checkpointOutcomeRecord
	mu                  sync.Mutex
	journal             *checkpointJournal
	collaboration       *Collaboration
	correlation         Correlation
	agentID             string
	reservation, id     string
	sequence            uint64
	money               *checkpointMoneyRecord
	ledgerRecorded      bool
	physical            checkpointPhysicalRecord
	err                 error
}

// The same closed phase machine validates append and whole-history replay.
func checkpointNativePhysical(before checkpointPhysicalRecord, phase, task string, invoked bool, safe checkpointSafeError) checkpointPhysicalRecord {
	p := before
	if task != "" {
		p.TaskID, p.Accepted, p.Acceptance = task, true, "accepted"
	}
	switch phase {
	case "submitting":
		p.Phase, p.Acceptance = "submitting", "unknown"
	case "accepted", "queued":
		p.Phase, p.Effects, p.Accounting = "accepted", "unknown", "pending"
	case "running":
		p.Phase = "running"
	case "invoked":
		p.Phase, p.InvocationKnown, p.Invoked = "running", true, true
	case "returned":
		p.Phase, p.Returned, p.Error = "returned", true, safe
	case "finalizing":
		p.Phase, p.Returned, p.InvocationKnown, p.Invoked = "finalizing", true, true, invoked
		if !invoked {
			p.Error = safe
			p.Effects = "not_started"
		}
	case "accounted":
		p.Accounting = "observed"
	case "waited":
		p.Returned, p.Settled = true, true
		if p.Accepted {
			p.Phase = "settled"
		} else {
			p.Phase, p.Acceptance, p.Accounting, p.InvocationKnown = "rejected", "not_accepted", "not_applicable", true
			p.Error = safe
		}
	}
	return p
}

func checkpointValidateNative(r checkpointJournalRecord, previous []checkpointJournalRecord, content checkpointContentConfiguration, l checkpointReadLimits, maxHistory uint64) error {
	v := r.Native
	if v == nil {
		if r.Kind == "native" {
			return checkpointFailure(errCheckpointInvalid, "native_payload", nil)
		}
		return nil
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "native_history", nil) }
	if !checkpointNativeAllowance(v, previous) {
		return fail()
	}
	if strings.HasPrefix(v.IntentID, "ping-") != (v.Liveness != nil) || !checkpointValidateLivenessNative(v, previous) || !checkpointPipelineNative(v, previous) || !checkpointDeliveryNative(v, previous) || !checkpointSupervisorNative(v, previous) {
		return fail()
	}
	if !checkpointRecordLabel(v.IntentID) || r.Owner != "controller" || r.Kind != "native" || r.Mutation != "physical" || r.Disposition != "observed" || r.Terminal != (v.Phase == "waited") || len(r.Changes) != 0 || len(r.References) != 0 || r.RequestID != "" || r.RootID != "" || r.ParentID != "" || r.Attempt != 0 || v.Phase != "waited" && r.Error != (checkpointSafeError{Category: "none"}) {
		return fail()
	}
	p := v.Physical
	if s := v.Supervisor; s != nil && (!checkpointRecipientValid(*s) || s.AssignmentID == "" || s.Epoch == 0 || s.Participant != p.Participant || s.AgentID != p.AgentID || p.AssignmentID != "" || p.Epoch != 0) {
		return fail()
	}
	if !checkpointRecordLabel(p.WorkID) || !checkpointRecordLabel(p.Participant) || !checkpointRecordLabel(p.AgentID) || p.Owner != "controller" || p.Kind != "native" {
		return fail()
	}
	if err := checkpointValidateStateRecord(checkpointStateRecord{Kind: "physical", ID: v.IntentID, Version: 1, Physical: &p}, content, l); err != nil {
		return err
	}
	var prior *checkpointNativeRecord
	var count uint64
	for _, old := range previous {
		n := old.Native
		if n == nil {
			if old.ReservationID == r.ReservationID {
				return fail()
			}
			continue
		}
		if n.IntentID == v.IntentID {
			count++
			if old.ReservationID != r.ReservationID {
				return fail()
			}
			prior = n
		} else if old.ReservationID == r.ReservationID || p.TaskID != "" && n.Physical.TaskID == p.TaskID {
			return fail()
		}
	}
	if count+1 > maxHistory || !r.Terminal && count+1 >= maxHistory {
		return fail()
	}
	before := checkpointPhysicalRecord{WorkID: p.WorkID, AssignmentID: p.AssignmentID, Epoch: p.Epoch, Participant: p.Participant, AgentID: p.AgentID, Owner: "controller", Kind: "native", Phase: "reserved", Acceptance: "not_accepted", Effects: "not_started", Accounting: "not_applicable", Error: checkpointSafeError{Category: "none"}}
	allowed := v.Phase == "intent"
	if prior != nil {
		if !reflect.DeepEqual(prior.Domain, v.Domain) || !reflect.DeepEqual(prior.Liveness, v.Liveness) || !checkpointPipelineSameClaim(prior.PipelineClaim, v.PipelineClaim) || prior.InitialAssignment != v.InitialAssignment || !reflect.DeepEqual(prior.Supervisor, v.Supervisor) || prior.SupervisorRequestID != v.SupervisorRequestID || prior.SupervisorAttempt != v.SupervisorAttempt {
			return fail()
		}
		before = prior.Physical
		next := map[string]string{"intent": "submitting waited", "submitting": "accepted waited", "accepted": "queued", "queued": "running finalizing", "running": "invoked finalizing", "invoked": "returned", "returned": "finalizing", "finalizing": "accounted", "accounted": "waited"}
		allowed = checkpointOneOf(v.Phase, strings.Fields(next[prior.Phase])...)
	}
	if prior != nil && prior.DeliveryID != v.DeliveryID {
		return fail()
	}
	if !v.Incomplete && (!allowed || prior == nil && v.Phase != "intent" || before.TaskID != "" && before.TaskID != p.TaskID || v.Phase == "accepted" && p.TaskID == "" || v.Phase == "finalizing" && checkpointOneOf(prior.Phase, "queued", "running") && p.Invoked) {
		return fail()
	}
	task := ""
	if v.Phase == "accepted" {
		task = p.TaskID
	}
	want := checkpointNativePhysical(before, v.Phase, task, p.Invoked, p.Error)
	if v.Incomplete {
		if v.Phase != "waited" || prior != nil && prior.Phase == "waited" || !p.Accepted && v.LedgerRecorded || before.Invoked != p.Invoked || before.Returned && before.Error != p.Error {
			return fail()
		}
		// A missed return still carries the original physical owner's safe error.
		before.Error = p.Error
		if before.Accepted {
			before = checkpointNativePhysical(before, "finalizing", "", before.Invoked, p.Error)
			before = checkpointNativePhysical(before, "accounted", "", before.Invoked, p.Error)
		}
		want = checkpointNativePhysical(before, "waited", "", before.Invoked, p.Error)
	}
	if want != p {
		return fail()
	}
	if v.Outcome != nil {
		if !v.Incomplete && v.Outcome.Error != r.Error || !p.Accepted && (v.Outcome.Content.State != "absent" || v.Outcome.Error != p.Error) {
			return fail()
		}
		for _, old := range previous {
			if n := old.Native; n != nil && n.IntentID == v.IntentID && n.Money != nil && (v.Outcome.AccountingTaskID != n.Money.TaskID || v.Outcome.AccountingRunID != n.Money.RunID) {
				return fail()
			}
		}
		if v.Phase != "waited" || v.Outcome.TaskID != p.TaskID || (v.Outcome.AgentID != p.AgentID && (p.Accepted || v.Outcome.AgentID != "")) {
			return fail()
		}
		if err := checkpointValidateOutcome(*v.Outcome, content); err != nil {
			return err
		}
	}
	if v.LedgerRecorded && v.Phase != "accounted" && !v.Incomplete {
		return fail()
	}
	// Incomplete terminals may omit unusable money but retain actual physical and ledger facts.
	if !v.Incomplete && (v.Money != nil) != (v.Phase == "accounted") || v.Incomplete && v.Money != nil && !p.Accepted {
		return fail()
	}
	if m := v.Money; m != nil {
		if !checkpointValidateMoney(*m, l.MaxRecords) || m.Phase != "observed" || m.WorkID != p.WorkID || m.TaskID != p.TaskID || m.AgentID != p.AgentID || m.Participant != p.Participant || m.AssignmentID != p.AssignmentID || m.Epoch != p.Epoch || m.Coverage == "no_model" && p.Invoked || !v.LedgerRecorded && m.LedgerPersistence != "failed" {
			return fail()
		}
	}
	return nil
}

// Complete documents bind every native fact to the original prefix graph. The
// append owner may retain observations while other producers remain incomplete;
// those observations cannot form a decodable complete artifact without this cut.
func checkpointNativeBinding(p checkpointPhysicalRecord) checkpointTaskBinding {
	return checkpointTaskBinding{p.WorkID, checkpointRecipient{p.Participant, p.AgentID, p.AssignmentID, p.Epoch}}
}

func checkpointNativeGraph(v *checkpointNativeRecord, x *checkpointIdentityIndex) bool {
	if v == nil {
		return true
	}
	p := v.Physical
	recipient := checkpointRecipient{p.Participant, p.AgentID, p.AssignmentID, p.Epoch}
	if !x.work(p.WorkID) || !x.recipient(p.WorkID, recipient) {
		return false
	}
	if v.PipelineClaim == nil && p.AssignmentID != "" && x.works[p.WorkID].Mode == "pipeline" {
		for _, r := range x.records {
			if r.Profile != nil && r.Profile.WorkID == p.WorkID && r.Profile.Kind == "pipeline_input" && r.Profile.OriginalRevision != 0 {
				return false
			}
		}
	}
	binding, bound := x.tasks[p.TaskID]
	return p.TaskID == "" || !bound || binding == checkpointNativeBinding(p)
}

// Called under h.mu before the intent can reach an outside-lock submission.
func (h *Collaboration) checkpointNativeIntentLocked(r *collaborationIntentRequest) error {
	if r.checkpoint != nil {
		return nil
	}
	if h.journal == nil {
		return nil
	}
	if err := h.checkpointPipelineLocked(); err != nil {
		return err
	}
	var pipelineClaim *checkpointReference
	if r.work != nil && r.work.pipeline != nil && r.intent.assignment != nil {
		transform := h.pipelineRecordLocked(r.work, r.intent.assignment, "transform")
		if transform == nil || transform.checkpoint == nil {
			return checkpointFailure(errCheckpointInvalid, "pipeline_native_claim", nil)
		}
		ref := h.checkpointPipelineRef(transform.row.ID)
		pipelineClaim = &ref
	}
	liveness := h.checkpointLivenessNativeRef(r.intent.ping)
	if r.intent.ping != nil && liveness == nil {
		return checkpointFailure(errCheckpointInvalid, "liveness_native_claim", nil)
	}
	j := h.journal
	var b *checkpointJournalBatch
	if r.intent.kind == "assignment" {
		var err error
		b, err = j.beginBatch()
		if err != nil {
			return err
		}
		defer b.abort()
		j = b.draft
	}
	if j.snapshot.Options.MaxRecordHistory < 10 {
		return checkpointFailure(errCheckpointLimit, "native_history_capacity", nil)
	}
	bytes := j.snapshot.Options.MaxRecordBytes
	reservation, err := j.reserve("native", checkpointJournalBudget{Entries: 9, Bytes: 9 * bytes, Physical: 9, History: 9}, checkpointJournalBudget{Entries: 1, Bytes: bytes, Physical: 1, History: 1})
	if err != nil {
		return err
	}
	if err = j.accept(reservation); err != nil {
		return err
	}
	p := checkpointPhysicalRecord{WorkID: r.intent.correlation.WorkID, Participant: r.intent.correlation.Participant, AgentID: r.intent.lease.agent.c.id, Owner: "controller", Kind: "native", Phase: "reserved", Acceptance: "not_accepted", Effects: "not_started", Accounting: "not_applicable", Error: checkpointSafeError{Category: "none"}}
	if a := r.intent.assignment; a != nil {
		p.AssignmentID, p.Epoch = a.row.AssignmentID, a.row.Epoch
	}
	var supervisor *checkpointRecipient
	if s := h.supervisor; s != nil && s.lease == r.intent.lease && checkpointOneOf(r.intent.kind, "supervisor", "schema_repair") {
		supervisor = &checkpointRecipient{s.alias, s.lease.agent.c.id, s.roleID, s.lease.revision}
	}
	observer := &checkpointNativeObserver{domain: &checkpointFinancialDomain{r.intent.lease.agent.c.team.runID, r.intent.lease.agent.c.name}, liveness: liveness, pipelineClaim: pipelineClaim, deliveryID: r.intent.deliveryID, content: j.snapshot.Options.Content, supervisor: supervisor, initialAssignment: r.intent.kind == "assignment", journal: j, reservation: reservation, id: newID(), physical: p, collaboration: h, correlation: r.intent.correlation, agentID: r.intent.lease.agent.c.id}
	if observer.initialAssignment {
		observer.assignmentReturn, err = (&Collaboration{journal: j}).checkpointReserve("assignment_return", 1, 1, 1)
		if err != nil {
			return err
		}
		if err = j.accept(observer.assignmentReturn); err != nil {
			return err
		}
	}
	if s := r.intent.supervisor; s != nil && s.checkpoint != nil {
		observer.supervisorRequestID, observer.supervisorAttempt = s.record.RequestID, uint64(s.request.Repair)
	}

	if r.intent.ping != nil {
		observer.id = "ping-" + observer.liveness.PingID
	}
	if a := r.intent.assignment; a != nil && a.freshIntentID != "" && checkpointOneOf(r.intent.kind, "work", "assignment") {
		observer.id = a.freshIntentID
	}
	if b != nil {
		if err = observer.observe("intent", "", false, nil, nil); err != nil {
			return err
		}
		b.commit()
		observer.journal = h.journal
	}
	r.checkpoint = observer
	r.context = context.WithValue(r.context, checkpointNativeKey{}, observer)
	if s := r.intent.supervisor; s != nil && s.checkpoint != nil {
		s.checkpoint.nativeID = observer.id
	}
	if b == nil {
		return observer.observe("intent", "", false, nil, nil)
	}
	return nil
}

type checkpointNativeFinalization struct {
	observer *checkpointNativeObserver
	safe     checkpointSafeError
}

type checkpointNativeUpdate struct {
	observer    *checkpointNativeObserver
	physical    checkpointPhysicalRecord
	transaction *checkpointJournalTransaction
}

func (u *checkpointNativeUpdate) commit() {
	if u == nil {
		return
	}
	o := u.observer
	o.physical = u.physical
	o.sequence++
	if u.transaction != nil {
		u.transaction.commit()
		o.journal.producerMu.Unlock()
	}
	o.mu.Unlock()
}

// Preflight under the original owner lock, before changing that owner. The
// returned transaction must commit synchronously, without user code or waits.
func (o *checkpointNativeObserver) prepare(phase, task string, invoked bool, money *checkpointMoneyRecord, safe checkpointSafeError, allowances ...[]checkpointAllowanceState) (*checkpointNativeUpdate, error) {
	if o == nil {
		return nil, nil
	}
	o.mu.Lock()
	poisoned := o.err != nil
	p := checkpointNativePhysical(o.physical, phase, task, invoked, safe)
	// These owners must finish physical cleanup even after observation fails.
	retain := phase == "returned" || phase == "finalizing" || phase == "accounted"
	if money != nil {
		o.money = money
	}
	if poisoned && phase != "waited" {
		if retain {
			return &checkpointNativeUpdate{observer: o, physical: p}, o.err
		}
		o.mu.Unlock()
		return nil, o.err
	}
	if poisoned && p.Accepted {
		money = o.money
	}
	countIncomplete := phase == "waited" && o.collaboration != nil && o.collaboration.limits != nil && o.collaboration.limits.checkpoint != nil && o.collaboration.limits.checkpoint.failed.Load()
	if countIncomplete && p.Accepted {
		money = o.money
	}
	j := o.journal
	j.producerMu.Lock()
	j.mu.Lock()
	position := j.snapshot.Position
	j.mu.Unlock()
	id := o.id + "-" + strconv.FormatUint(o.sequence+1, 10)
	record := checkpointJournalRecord{ID: id, TransactionID: id, Owner: "controller", Kind: "native", Mutation: "physical", Disposition: "observed", Terminal: phase == "waited", Before: position, Native: &checkpointNativeRecord{Domain: o.domain, Liveness: o.liveness, PipelineClaim: o.pipelineClaim, SupervisorRequestID: o.supervisorRequestID, SupervisorAttempt: o.supervisorAttempt, DeliveryID: o.deliveryID, Supervisor: o.supervisor, InitialAssignment: o.initialAssignment, Incomplete: poisoned || countIncomplete, IntentID: o.id, Phase: phase, Physical: p, Money: money, LedgerRecorded: (phase == "accounted" || (poisoned || countIncomplete) && phase == "waited") && o.ledgerRecorded}, Error: checkpointSafeError{Category: "none"}}
	if len(allowances) > 0 {
		record.Native.Allowances = allowances[0]
	}
	if phase == "waited" {
		record.Native.Outcome = o.outcomeRecord
		record.Error = safe
	}
	stage, err := j.stage(o.reservation, record)
	if err != nil && poisoned && phase == "waited" && money != nil {
		record.Native.Money = nil // Unrepresentable money cannot prevent physical settlement.
		stage, err = j.stage(o.reservation, record)
	}
	if err != nil && phase == "waited" && record.Native.Outcome != nil {
		o.err = err
		record.Native.Incomplete = true
		record.Native.Outcome = nil
		stage, err = j.stage(o.reservation, record)
	}
	var tx *checkpointJournalTransaction
	if err == nil {
		tx, err = j.transaction(stage)
	}
	if err != nil {
		o.err = err
		j.producerMu.Unlock()
		if retain {
			return &checkpointNativeUpdate{observer: o, physical: p}, err
		}
		o.mu.Unlock()
		return nil, err
	}
	return &checkpointNativeUpdate{o, p, tx}, nil
}
func (o *checkpointNativeObserver) observe(phase, task string, invoked bool, money *checkpointMoneyRecord, cause error) error {
	u, err := o.prepare(phase, task, invoked, money, checkpointClassifyError(cause))
	u.commit()
	return err
}
func (o *checkpointNativeObserver) matches(owner *Collaboration, c *controller, correlation Correlation) bool {
	return o == nil || o.collaboration == owner && o.correlation == correlation && o.agentID == c.id
}

func (o *checkpointNativeObserver) accounting(cost Spending, invoked bool, ledger *Ledger, recorded bool, ledgerErr error) error {
	if o == nil {
		return nil
	}
	coverage := "unknown"
	// Only the original accounting owner can attest the limited no-model zero.
	if !invoked && cost.EstimatedUSD != nil && *cost.EstimatedUSD == 0 && len(cost.Models) == 0 {
		coverage = "no_model"
	} else if cost.EstimatedUSD != nil {
		coverage = "complete"
	} else if cost.KnownEstimatedUSD > 0 {
		coverage = "partial"
	}
	persistence := "memory_only"
	if ledgerErr != nil {
		persistence = "failed"
	} else if ledger.file != nil {
		persistence = "confirmed"
	}
	money, err := checkpointProjectSpending(cost, "observed", coverage, persistence)
	o.mu.Lock()
	money.AssignmentID, money.Epoch = o.physical.AssignmentID, o.physical.Epoch
	o.ledgerRecorded = recorded
	if err != nil {
		o.err = err
	}
	o.mu.Unlock()
	if err != nil {
		return o.observe("accounted", cost.TaskID, invoked, nil, nil)
	}
	return o.observe("accounted", cost.TaskID, invoked, &money, nil)
}

func checkpointTerminalValidation(kind string, options checkpointJournalOptions) uint64 {
	if kind == "limit_claim" || kind == "limit_work" {
		// Each original count container requires prior journal history. Bound its
		// copies and the batch maps before accepting the claim, independently of
		// how many other works arrive before this claim physically settles.
		return 3*options.MaxBytes + options.MaxRecordBytes + checkpointBatchCost(options.MaxHistory, options.MaxEntries, options.MaxHistory, options.MaxReservations, 2*options.MaxEntries) + 4*options.MaxHistory*4096 + options.MaxBytes
	}
	if kind == "liveness" || kind == "liveness_handler_ref" {
		return 3*options.MaxBytes + options.MaxRecordBytes + checkpointLivenessCopyBudget(options)
	}
	return 3*options.MaxBytes + options.MaxRecordBytes
}
func checkpointLegacyTerminalValidation(kind string, options checkpointJournalOptions) uint64 {
	if checkpointOneOf(kind, "replacement_request", "replacement_factory", "replacement_validator", "liveness", "liveness_handler_ref") || kind == "delivery" || kind == "supervisor" || kind == "status_policy" || kind == "native" || kind == "callback" || kind == "coordinator_request" || kind == "coordinator_validator" || kind == "wrapped_effect" || kind == "ownership_fence" {
		return 3*options.MaxBytes + options.MaxRecordBytes
	}
	return 2*options.MaxBytes + options.MaxRecordBytes
}

func (h *Collaboration) checkpointTrackIntentLocked(r *collaborationIntentRequest) {
	if r.checkpoint != nil && h.checkpointOwners != nil {
		if h.checkpointOwners.native == nil {
			h.checkpointOwners.native = map[*collaborationIntentRequest]*checkpointNativeObserver{}
		}
		h.checkpointOwners.native[r] = r.checkpoint
	}
}
