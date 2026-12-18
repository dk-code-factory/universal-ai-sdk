package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func physicalStage(t *testing.T, d checkpointStateDocument) (checkpointPhysicalPlan, *collaborationOwnership) {
	t.Helper()
	p, err := checkpointStagePhysical(documentJSON(t, d), checkpointReadLimits{})
	journalError(t, err, nil)
	o, err := p.canonical()
	journalError(t, err, nil)
	return p, o
}

func physicalFence(t *testing.T, o *collaborationOwnership, kind, id string) *ownershipFence {
	t.Helper()
	for _, f := range o.fences {
		if f.historical.Source.Kind == kind && f.historical.Source.ID == id {
			return f
		}
	}
	t.Fatal("missing historical owner", kind, id)
	return nil
}

func physicalInertClose(t *testing.T, p checkpointPhysicalPlan) {
	t.Helper()
	var calls atomic.Int32
	trap := func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error {
		calls.Add(1)
		return errors.New("replayed")
	}
	core := preparedCoreTest(t, context.Background(), CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{Validate: trap}})
	o, err := p.canonical()
	journalError(t, err, nil)
	core.mu.Lock()
	core.ownership.cancel()
	core.ownership = o // test-only installation into the existing inert allocation
	core.reconcileRejectedOwnershipLocked()
	before := core.ownershipSnapshotLocked()
	core.mu.Unlock()
	for _, f := range o.fences {
		if f.work != nil || f.assignment != nil || f.checkpoint != nil {
			t.Fatal("historical owner acquired live execution state")
		}
	}
	if o.workers != 0 || o.generations != 0 || len(o.pending) != 0 || calls.Load() != 0 {
		t.Fatal("historical obligations became workers")
	}
	journalError(t, collabClose(t, core), nil)
	core.mu.Lock()
	after := core.ownershipSnapshotLocked()
	core.mu.Unlock()
	if !reflect.DeepEqual(before, after) || calls.Load() != 0 {
		t.Fatal("shutdown settled, reconciled or executed historical work")
	}
	preparedOutputClosed(t, core.Outcomes())
}

func TestCheckpointPhysicalPhasesAndIndependentDomains(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"reserved", "pending", "claimed", "submitting", "accepted", "running", "returned", "finalizing", "settled", "rejected", "invalidated"} {
		for _, retired := range []bool{false, true} {
			t.Run(phase+map[bool]string{false: "/current", true: "/retired"}[retired], func(t *testing.T) {
				d := historyFixture(t, true)
				w, a := *d.Records[3].Work, *d.Records[4].Assignment
				w.State, w.TerminalID, w.TerminalRevision, w.Settled, w.Publication = "completed", "semantic-terminal", 7, true, "published"
				w.OwnerRevision, a.Retired = 7, retired
				p := checkpointFixture("physical")
				p.ID = "physical-original"
				v := p.Physical
				v.WorkID, v.AssignmentID, v.Epoch, v.Participant, v.AgentID = a.WorkID, a.AssignmentID, a.Epoch, a.Participant, a.AgentID
				v.Phase, v.Returned = phase, checkpointOneOf(phase, "returned", "finalizing", "settled", "rejected", "invalidated")
				v.Settled = checkpointOneOf(phase, "settled", "rejected", "invalidated")
				v.Accounting = "not_applicable"
				if checkpointOneOf(phase, "accepted", "running", "returned", "finalizing", "settled") {
					v.Accepted, v.Acceptance, v.TaskID = true, "accepted", a.TaskID
				}
				historyAppend(t, &d, checkpointStateRecord{Kind: "work", ID: "work-a", Work: &w}, checkpointStateRecord{Kind: "assignment", ID: "slot-a-1", Assignment: &a}, p)
				plan, o := physicalStage(t, d)
				f := physicalFence(t, o, "assignment", "slot-a-1")
				if f.historical.WorkRevision != 7 || f.historical.Source.Version != 2 || f.historical.Assignment.Epoch != 1 || f.historical.Assignment.Retired != retired || f.historical.OwnershipRevision != 0 || f.historicalSettled() != v.Settled {
					t.Fatal("physical return conflated with semantic terminal or DTO revision", f.historical)
				}
				if len(f.historical.Facts) != 1 || !reflect.DeepEqual(f.historical.Facts[0].Row.Physical, v) || f.historical.Facts[0].EffectDisposition != "unknown" {
					t.Fatal("unwrapped effect or attribution changed")
				}
				physicalInertClose(t, plan)
			})
		}
	}
}

// Unit-test the closed projection's independent producers. Public producer cuts
// below separately prove that complete D1 validation admits real observations.
func TestCheckpointPhysicalIndependentObservationStreams(t *testing.T) {
	t.Parallel()
	base := historyFixture(t, true)
	base.Records[3].Work.State, base.Records[3].Work.Settled = "completed", true
	p := checkpointPhysicalRecord{WorkID: "work-a", AssignmentID: "slot-a", Participant: "alice", AgentID: "agent-a", TaskID: "task-a", Epoch: 1}
	for _, kind := range []string{"native", "callback", "coordinator", "status", "supervisor", "factory", "validator"} {
		for _, returned := range []bool{false, true} {
			for _, incomplete := range []bool{false, true} {
				t.Run(kind+map[bool]string{false: "/held", true: "/returned"}[returned]+map[bool]string{false: "", true: "/incomplete"}[incomplete], func(t *testing.T) {
					d := base
					v := p
					v.Settled, v.Returned, v.Effects = returned, returned, "unknown"
					r := checkpointJournalRecord{Kind: kind, ID: "original-observation", Sequence: 100}
					switch kind {
					case "native":
						r.Native = &checkpointNativeRecord{IntentID: "original-intent", Physical: v, Incomplete: incomplete}
					case "callback":
						r.Callback = &checkpointCallbackRecord{ID: "original-callback", Physical: v, Incomplete: incomplete}
					case "coordinator":
						r.Coordinator = &checkpointCoordinatorRecord{Request: checkpointCoordinatorRequest{ID: "request", WorkID: p.WorkID, Source: checkpointRecipient{p.Participant, p.AgentID, p.AssignmentID, p.Epoch}}, ValidatorID: "validator", Physical: &v, Incomplete: incomplete}
					case "status":
						r.StatusPolicy = &checkpointStatusPolicyRecord{ReportID: "report", Invoked: true, Report: checkpointReportRecord{WorkID: p.WorkID, AssignmentID: p.AssignmentID, Participant: p.Participant, AgentID: p.AgentID, Epoch: 1}, Incomplete: incomplete}
						if returned {
							r.StatusPolicy.Returned = &checkpointStatusReturn{}
						}
					case "supervisor":
						r.Supervisor = &checkpointSupervisorRecord{RequestID: "request", WorkID: p.WorkID, Participant: p.Participant, AgentID: p.AgentID, SchedulingDone: returned, Incomplete: incomplete}
					default:
						phase := kind
						if returned {
							phase += "_returned"
						}
						r.ReplacementPreparation = &checkpointReplacementObservation{Request: checkpointReplacementRecord{RequestID: "request", Participant: p.Participant, SourceAgentID: p.AgentID}, Phase: phase, Invoked: true}
					}
					d.Journal.Records = []checkpointJournalRecord{r}
					limits, _ := (checkpointReadLimits{}).normalized()
					o, err := checkpointPhysicalOwners(d, limits, "unit-projection")
					journalError(t, err, nil)
					f := physicalFence(t, o, "participant", "agent-a")
					want := returned && (!incomplete || kind == "factory" || kind == "validator")
					if len(f.historical.Facts) != 1 || f.historical.Facts[0].PhysicalSettled != want {
						t.Fatal("physical stream erased or prematurely settled", f.historical.Facts)
					}
				})
			}
		}
	}
	// A terminal replacement request does not supersede an independent held
	// factory, and a later native phase preserves original accounting evidence.
	base.Journal.Records = []checkpointJournalRecord{
		{Kind: "replacement_factory", Sequence: 1, ReplacementPreparation: &checkpointReplacementObservation{Request: checkpointReplacementRecord{RequestID: "r", Participant: "alice", SourceAgentID: "agent-a"}, Invoked: true, Phase: "factory"}},
		{Kind: "replacement_request", Sequence: 2, ReplacementPreparation: &checkpointReplacementObservation{Request: checkpointReplacementRecord{RequestID: "r", Participant: "alice", SourceAgentID: "agent-a"}, Phase: "outcome"}},
		{Kind: "native", Sequence: 3, Native: &checkpointNativeRecord{IntentID: "n", Physical: p, LedgerRecorded: true, Money: &checkpointMoneyRecord{Coverage: "unknown"}}},
		{Kind: "native", Sequence: 4, Native: &checkpointNativeRecord{IntentID: "n", Physical: checkpointPhysicalRecord{WorkID: p.WorkID, Participant: p.Participant, AgentID: p.AgentID, Settled: true}}},
	}
	limits, _ := (checkpointReadLimits{}).normalized()
	o, err := checkpointPhysicalOwners(base, limits, "unit-streams")
	journalError(t, err, nil)
	f := physicalFence(t, o, "participant", "agent-a")
	if f.historical.Facts[0].Superseded || f.historical.Facts[0].PhysicalSettled || !f.historical.Facts[2].Superseded || f.historical.Facts[2].Observation.Native.Money.Coverage != "unknown" || !f.historical.Facts[2].Observation.Native.LedgerRecorded {
		t.Fatal("request return hid held factory or native erased independent ledger/money", f.historical.Facts)
	}
}

func TestCheckpointPhysicalBoundsAndDetachedCopies(t *testing.T) {
	t.Parallel()
	d := historyFixture(t, true)
	raw := documentJSON(t, d)
	p, err := checkpointStagePhysical(raw, checkpointReadLimits{})
	journalError(t, err, nil)
	o, err := p.canonical()
	journalError(t, err, nil)
	want, err := json.Marshal(o.fences[0].historical)
	journalError(t, err, nil)
	for i := range raw {
		raw[i] = ' '
	}
	o.fences[0].historical.Member.AgentID = "changed"
	again, err := p.canonical()
	journalError(t, err, nil)
	got, err := json.Marshal(again.fences[0].historical)
	journalError(t, err, nil)
	if !bytes.Equal(want, got) {
		t.Fatal("mutable canonical graph leaked into plan")
	}
	if _, err := (checkpointPhysicalPlan{}).canonical(); err == nil {
		t.Fatal("zero plan accepted")
	}
	raw = documentJSON(t, d)
	for _, bad := range [][]byte{bytes.Replace(raw, []byte(`"schema":1`), []byte(`"schema":1,"schema":1`), 1), bytes.Replace(raw, []byte(`"schema":1`), []byte(`"extra":1,"schema":1`), 1)} {
		if plan, err := checkpointStagePhysical(bad, checkpointReadLimits{}); err == nil || plan.data != "" {
			t.Fatal("non-D1 input accepted")
		}
	}
	limits := checkpointReadLimits{MaxBytes: int64(len(raw)), MaxStringBytes: len(raw)}
	if _, err := checkpointStagePhysical(raw, limits); err != nil {
		t.Fatal("exact source byte boundary rejected", err)
	}
	limits.MaxBytes--
	limits.MaxStringBytes--
	plan, err := checkpointStagePhysical(raw, limits)
	var bound *checkpointError
	if !errors.Is(err, ErrCheckpointLimit) || !errors.As(err, &bound) || bound.Operation() != "physical_bytes" || plan.data != "" {
		t.Fatal("source byte guard not reached", err)
	}
	var rows []checkpointStateRecord
	for _, id := range []string{"first", "second", "third", "fourth"} {
		physical := checkpointFixture("physical")
		physical.ID, physical.Physical.WorkID, physical.Physical.Participant, physical.Physical.AgentID = id, "work-a", "alice", "agent-a"
		physical.Physical.AssignmentID, physical.Physical.Epoch = "slot-a", 1
		rows = append(rows, physical)
	}
	historyAppend(t, &d, rows...)
	raw = documentJSON(t, d)
	// Nine source rows plus four journal observations fit the reader's ceiling.
	// Three canonical owners plus twelve retained links exceed the same ceiling.
	if _, err := checkpointDecodeDocument(raw, checkpointReadLimits{MaxRecords: 13}); err != nil {
		t.Fatal("fixture exceeds reader bound", err)
	}
	if plan, err := checkpointStagePhysical(raw, checkpointReadLimits{MaxRecords: 13}); err == nil || plan.data != "" {
		t.Fatal("retained link bound ignored")
	}

}

func TestCheckpointPhysicalExactEpochAndPostCutUnknown(t *testing.T) {
	t.Parallel()
	d := historyFixture(t, false)
	plan, o := physicalStage(t, d)
	for _, f := range o.fences {
		if !f.historical.PostCutUnknown || f.historicalSettled() {
			t.Fatal("absence of a recorded task became proof of no post-cut effects", f.historical)
		}
	}
	physicalInertClose(t, plan)
	// Unit-test attribution independently of stream validation: a new epoch's
	// held native work must not contaminate an already settled retired fence.
	a := *d.Records[4].Assignment
	a.Retired = true
	d.Records[4].Assignment = &a
	fence := checkpointFixture("fence")
	fence.ID, fence.Fence.PhysicalSettled, fence.Fence.OwnerRevision, fence.Fence.OwnershipRevision = "old-fence", true, 9, 14
	d.Records = append(d.Records, fence)
	next := a
	next.Epoch, next.Retired, next.TaskID = 2, false, "new-task"
	d.Records = append(d.Records, checkpointStateRecord{Kind: "assignment", ID: "new-slot", Version: 1, Assignment: &next})
	p := checkpointPhysicalRecord{WorkID: "work-a", AssignmentID: "slot-a", Participant: "alice", AgentID: "agent-a", Epoch: 2, TaskID: "new-task"}
	d.Journal.Records = []checkpointJournalRecord{{Kind: "native", ID: "new-native", Sequence: 100, Native: &checkpointNativeRecord{IntentID: "new-native", Physical: p}}}
	limits, _ := (checkpointReadLimits{}).normalized()
	o, err := checkpointPhysicalOwners(d, limits, "exact-epochs")
	journalError(t, err, nil)
	old := physicalFence(t, o, "fence", "old-fence")
	if !old.historicalSettled() || len(old.historical.Facts) != 0 || old.row.Revision != 9 || old.historical.OwnershipRevision != 14 {
		t.Fatal("new work was attached to an original epoch", old.historical)
	}
	if physicalFence(t, o, "assignment", "new-slot").historicalSettled() {
		t.Fatal("new epoch's held native operation lost")
	}
}

func TestCheckpointPhysicalUnattributedObligation(t *testing.T) {
	t.Parallel()
	for _, settled := range []bool{false, true} {
		t.Run(map[bool]string{false: "unsettled", true: "settled"}[settled], func(t *testing.T) {
			d := documentFixture(t, 2)
			row := checkpointFixture("physical")
			row.ID = "unattributed-original"
			if settled {
				row.Physical.Phase, row.Physical.Settled, row.Physical.Accounting = "settled", true, "observed"
			}
			historyAppend(t, &d, row)
			plan, o := physicalStage(t, d)
			if len(o.fences) != 1 {
				t.Fatal("reader-valid physical obligation disappeared", len(o.fences))
			}
			f := physicalFence(t, o, "physical", row.ID)
			if f.historical.Source.Version != 1 || f.historical.Work != nil || f.row.WorkID != "" || f.row.AgentID != "" || f.historicalSettled() != settled || len(f.historical.Facts) != 1 {
				t.Fatal("unattributed physical owner changed", f.historical)
			}
			fact := f.historical.Facts[0]
			if fact.Row == nil || !reflect.DeepEqual(fact.Row.Physical, row.Physical) || fact.EffectDisposition != "unknown" || f.row.Reconciled {
				t.Fatal("unattributed evidence or uncertainty changed", fact)
			}
			physicalInertClose(t, plan)
		})
	}
}

func TestCheckpointPhysicalActualRetiredEffect(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var calls atomic.Int32
	f := checkpointEffectFixture(t, func(context.Context) (string, error) {
		calls.Add(1)
		close(entered)
		<-release
		return "unresolved", errors.New("uncertain external write")
	}, CheckpointJournalOptions{})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	admitOwnershipWork(t, f, ownershipWork("original-work", "a"))
	old := collabReceive(t, f.sessions)
	coordinatorFinishOnCleanup(t, old)
	checkpointEffectGrant(t, f, old)
	returned := make(chan error, 1)
	go func() { _, err := checkpointEffectCall(old); returned <- err }()
	collabDone(t, entered)
	applyOwnership(t, f.h, "retire", ownershipChange(findOwnershipWork(t, f.h, "original-work"), "reassign", "b"))
	c := capturedCheckpoint(t, f.h)
	d := checkpointPublicDocument(t, c)
	plan, o := physicalStage(t, d)
	var original checkpointStateRecord
	for _, row := range d.Records {
		if row.Fence != nil {
			original = row
		}
	}
	g := physicalFence(t, o, "fence", original.ID)
	if g.row.AgentID != old.request.AgentID || g.row.Epoch != 1 || g.row.Revision != original.Fence.OwnerRevision || g.historical.Source.Version != original.Version || g.historical.OwnershipRevision != original.Fence.OwnershipRevision || g.historical.WorkRevision != findOwnershipWork(t, f.h, "original-work").Revision || g.historicalSettled() || g.row.Reconciled {
		t.Fatal("original owner/revision/uncertainty lost", g.row, g.historical)
	}
	if len(o.effects) != 1 || o.effects[0].row.TaskID != old.request.TaskID || o.effects[0].row.AgentID != old.request.AgentID || o.effects[0].historical.OwnershipRevision != o.effects[0].historical.Effect.OwnershipRevision || o.effects[0].row.Settled {
		t.Fatal("original effect retargeted or settled")
	}
	for range 3 {
		physicalInertClose(t, plan)
	}
	if calls.Load() != 1 || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("staging replayed effect or financial settlement")
	}
	once.Do(func() { close(release) })
	if err := collabReceive(t, returned); err == nil {
		t.Fatal("effect should retain its uncertain result")
	}
	close(old.finish)
	collabEventually(t, func() bool { _, fence, _ := checkpointEffectRows(t, f.h); return fence.PhysicalSettled })
	_, settled := physicalStage(t, checkpointPublicDocument(t, capturedCheckpoint(t, f.h)))
	g = physicalFence(t, settled, "fence", original.ID)
	if !g.historicalSettled() || g.row.Reconciled || g.row.Revision != original.Fence.OwnerRevision || g.historical.Source.Version <= original.Version || settled.effects[0].row.State != "unresolved" || !settled.effects[0].row.Settled {
		t.Fatal("physical return became semantic/effect disposition", g.row)
	}
	accounted := false
	for _, fact := range g.historical.Facts {
		if fact.Observation != nil && fact.Observation.Native != nil && fact.Observation.Native.Money != nil {
			n := fact.Observation.Native
			accounted = n.Phase == "accounted" && n.LedgerRecorded && fact.Superseded && n.Money.TaskID == old.request.TaskID && n.Money.AgentID == old.request.AgentID
		}
	}
	if !accounted {
		t.Fatal("later physical return erased original accounting/ledger evidence")
	}
	f.control <- CollaborationControl{CancelWorkID: "original-work"}
	collabReceive(t, f.h.AssignedOutcomes())
}

func physicalReplacementFact(t *testing.T, o *collaborationOwnership, agent, request, kind, phase string, settled bool) {
	t.Helper()
	member := physicalFence(t, o, "participant", agent)
	found := 0
	for _, fact := range member.historical.Facts {
		if fact.Observation == nil || fact.Superseded || fact.Observation.Kind != kind {
			continue
		}
		v := fact.Observation.ReplacementPreparation
		if v == nil || v.Request.RequestID != request {
			continue
		}
		found++
		if v.Phase != phase || !v.Invoked || v.Request.SourceAgentID != agent || v.Request.Participant != "a" || fact.PhysicalSettled != settled {
			t.Fatal("actual replacement fact changed", kind, v, fact.PhysicalSettled)
		}
	}
	if found != 1 {
		t.Fatal("missing or duplicated actual replacement fact", kind, found)
	}
}

func TestCheckpointPhysicalActualH1Lineage(t *testing.T) {
	t.Parallel()
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "assigned", true: "legacy"}[legacy], func(t *testing.T) {
			legacyInput := make(chan Work, 1)
			f := checkpointEffectFixture(t, func(context.Context) (string, error) { t.Error("stored callback replayed"); return "", nil }, CheckpointJournalOptions{}, func(o *collaborationOptions) {
				if legacy {
					o.Work = legacyInput
				}
			})
			candidate := replacementCandidate(t, f, "a", true)
			factory, validator, releaseFactory, releaseValidator := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			var factoryOnce, validatorOnce sync.Once
			t.Cleanup(func() {
				factoryOnce.Do(func() { close(releaseFactory) })
				validatorOnce.Do(func() { close(releaseValidator) })
			})
			var factories, validators atomic.Int32
			journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
				factories.Add(1)
				close(factory)
				<-releaseFactory
				return candidate, nil
			}, Validate: func(context.Context, ReplacementCandidate) error {
				validators.Add(1)
				close(validator)
				<-releaseValidator
				return nil
			}}), nil)
			if legacy {
				legacyInput <- Work{ID: "replaced-work", Assignee: "a", Goal: "original"}
				if !collabReceive(t, f.h.Admissions()).Admitted {
					t.Fatal("legacy rejected")
				}
			} else {
				admitOwnershipWork(t, f, ownershipWork("replaced-work", "a"))
			}
			old := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, old)
			request := replacementRequest(t, f.h, "historical-replacement")
			record, err := f.h.RequestReplacement(context.Background(), request)
			journalError(t, err, nil)
			replacementApprove(t, f.h, record)
			collabDone(t, factory)
			plan, o := physicalStage(t, checkpointPublicDocument(t, capturedCheckpoint(t, f.h)))
			physicalReplacementFact(t, o, old.request.AgentID, record.Preparation.RequestID, "replacement_factory", "factory", false)
			member := physicalFence(t, o, "participant", old.request.AgentID)
			if member.historicalSettled() {
				t.Fatal("held factory settled")
			}
			physicalInertClose(t, plan)
			factoryOnce.Do(func() { close(releaseFactory) })
			collabDone(t, validator)
			plan, o = physicalStage(t, checkpointPublicDocument(t, capturedCheckpoint(t, f.h)))
			physicalReplacementFact(t, o, old.request.AgentID, record.Preparation.RequestID, "replacement_factory", "factory_returned", true)
			physicalReplacementFact(t, o, old.request.AgentID, record.Preparation.RequestID, "replacement_validator", "validator", false)
			physicalInertClose(t, plan)
			validatorOnce.Do(func() { close(releaseValidator) })
			result := replacementAwait(t, f.h, request.ID, func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !result.Applied {
				t.Fatal(result)
			}
			plan, o = physicalStage(t, checkpointPublicDocument(t, capturedCheckpoint(t, f.h)))
			physicalReplacementFact(t, o, old.request.AgentID, record.Preparation.RequestID, "replacement_factory", "factory_returned", true)
			physicalReplacementFact(t, o, old.request.AgentID, record.Preparation.RequestID, "replacement_validator", "validator_returned", true)
			oldMember := physicalFence(t, o, "participant", old.request.AgentID)
			newMember := physicalFence(t, o, "participant", candidate.c.id)
			if oldMember.historical.Lineage != "atomic_h1_retired" || newMember.historical.Lineage != "atomic_h1_current" || !newMember.historical.PostCutUnknown || oldMember.historicalSettled() {
				t.Fatal("H1 lineage or draining old native lost")
			}
			commitSeen := false
			for _, fact := range newMember.historical.Facts {
				if fact.Observation != nil && fact.Observation.ReplacementPreparation != nil && fact.Observation.ReplacementPreparation.Commit != nil {
					commitSeen = true
				}
			}
			if !commitSeen {
				t.Fatal("new instance lacks exact original H1 commit")
			}
			newAssignments := 0
			for _, fence := range o.fences {
				if fence.historical.Source.Kind == "assignment" && fence.row.AgentID == candidate.c.id {
					newAssignments++
					if fence.row.Epoch != 2 || !fence.historical.PostCutUnknown || len(fence.historical.Facts) != 1 || fence.historical.Lineage != "atomic_h1_current" {
						t.Fatal("new assignment inherited old native facts", fence.historical)
					}
				}
			}
			if newAssignments != 1 {
				t.Fatal("new assignment missing", newAssignments)
			}
			physicalInertClose(t, plan)
			if factories.Load() != 1 || validators.Load() != 1 || len(f.team.Ledger().Entries()) != 0 {
				t.Fatal("historical H1 replayed")
			}
			select {
			case s := <-f.sessions:
				t.Fatal("staging submitted native work", s.request)
			default:
			}
			close(old.finish)
			collabEventually(t, func() bool { return len(f.team.Ledger().Entries()) == 1 })
			f.control <- CollaborationControl{CancelWorkID: "replaced-work"}
			if legacy {
				collabReceive(t, f.h.Outcomes())
			} else {
				collabReceive(t, f.h.AssignedOutcomes())
			}
		})
	}
}

func TestCheckpointPhysicalActualCancelledLegacyDraining(t *testing.T) {
	t.Parallel()
	input, control := make(chan Work, 1), make(chan CollaborationControl, 1)
	clock := newCoordinatorClock()
	entered, finish, backend := ownerBlockedBackend(nil)
	handlerEntered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	options := livenessOptions(clock)
	options.Handler = func(context.Context, WorkEscalation) error { close(handlerEntered); <-release; return nil }
	h, team, _ := ownerJournalFixture(t, CollaborationOptions{Work: input, Control: control, WorkLiveness: options}, &CheckpointJournalOptions{}, backend)
	t.Cleanup(finish)
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	input <- Work{ID: "legacy-draining", Assignee: "p", Goal: "original"}
	if !collabReceive(t, h.Admissions()).Admitted {
		t.Fatal("legacy rejected")
	}
	collabReceive(t, entered)
	livenessTick(h, clock, 100*time.Millisecond)
	livenessTick(h, clock, 50*time.Millisecond)
	collabDone(t, handlerEntered)
	control <- CollaborationControl{CancelWorkID: "legacy-draining"}
	collabEventually(t, func() bool { return ownerWorkRow(t, h, "legacy-draining").CancellationRequested })
	plan, o := physicalStage(t, checkpointPublicDocument(t, capturedCheckpoint(t, h)))
	f := physicalFence(t, o, "work", "legacy-draining")
	if f.historical.Lineage != "legacy_cancelled_draining" || f.historical.Work.Settled || f.historicalSettled() {
		t.Fatal("cancellation fabricated settlement or H1 commit", f.historical)
	}
	handlerSeen, timerSeen := false, false
	for _, fact := range f.historical.Facts {
		if fact.Row != nil && fact.Row.Physical != nil && fact.Row.Physical.Kind == "handler" {
			handlerSeen = !fact.PhysicalSettled && fact.Row.Physical.AssignmentID == "" && fact.Row.Physical.Epoch == 0
		}
		if fact.Row != nil && fact.Row.Timer != nil {
			timerSeen = fact.Row.Timer.OriginalEpoch == 1 && fact.Row.Timer.Epoch == 0 && len(fact.Row.Timer.Pings) > 0
		}
	}
	if !handlerSeen || !timerSeen {
		t.Fatal("legacy handler/ping lineage missing", handlerSeen, timerSeen)
	}
	for range 2 {
		physicalInertClose(t, plan)
	}
	if len(team.Ledger().Entries()) != 0 {
		t.Fatal("staging settled source accounting")
	}
	finish()
	once.Do(func() { close(release) })
	collabReceive(t, h.Outcomes())
	if !slices.ContainsFunc(f.historical.Facts, func(f checkpointHistoricalFact) bool {
		return f.Observation != nil && f.Observation.Native != nil && f.Observation.Native.Physical.Effects == "unknown"
	}) {
		t.Fatal("unwrapped post-cut uncertainty erased")
	}
}
