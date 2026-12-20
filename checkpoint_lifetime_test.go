package agents

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func checkpointLifetimeExact(t *testing.T, h *Collaboration) *checkpointLifetime {
	t.Helper()
	h.mu.Lock()
	expected, err := h.limits.checkpointRow()
	h.journal.mu.Lock()
	var actual checkpointStateRecord
	shards := map[string]checkpointLifetimeWork{}
	for _, r := range h.journal.rows {
		if r.Limit != nil && r.Limit.Lifetime != nil {
			v := r.Limit.Lifetime
			if !v.Sharded {
				actual = r
				break
			}
			shards[v.Work[0].WorkID] = v.Work[0]
			if actual.Limit == nil || v.Revision > actual.Limit.Lifetime.Revision {
				actual = r
			}
		}
	}
	h.journal.mu.Unlock()
	h.mu.Unlock()
	journalError(t, err, nil)
	if actual.Limit != nil && actual.Limit.Lifetime.Sharded {
		v := *actual.Limit.Lifetime
		v.Sharded, v.Revision, v.Work = false, 0, nil
		for _, w := range expected.Limit.Lifetime.Work {
			v.Work = append(v.Work, shards[w.WorkID])
		}
		actual = checkpointStateRecord{Kind: "limit", ID: "lifetime", Version: 1, Limit: &checkpointLimitRecord{Scope: "collaboration", Kind: "lifetime", Lifetime: &v}}
	}
	journalFailIf(t, !reflect.DeepEqual(actual.Limit, expected.Limit), "projection diverged from original owner", actual.Limit, expected.Limit)
	journalError(t, checkpointValidateStateRecord(actual, checkpointContentConfiguration{}, checkpointReadLimits{}), nil)
	return actual.Limit.Lifetime
}
func TestCheckpointLifetimeClaimsRootsAndRejection(t *testing.T) {
	t.Parallel()
	for _, prebound := range []bool{false, true} {
		t.Run(map[bool]string{false: "generic", true: "prebound"}[prebound], func(t *testing.T) {
			entered, finish, backend := ownerBlockedBackend(nil)
			defer finish()
			f := newExecutionLimitFixture(t, backend, func(o *CollaborationOptions, _ *Options) {
				o.Limits.MaxNativeAttempts = 2
				o.Limits.MaxRepairsPerRoot = 2
			}, prebound, &CheckpointJournalOptions{})
			journalFailIf(t, !f.admit(t, "claims").Admitted, "not admitted")
			collabReceive(t, entered)
			before := checkpointLifetimeExact(t, f.h)
			journalFailIf(t, before.Accepted != 1 || before.InFlight != 1 || before.Reserved != 0, before)
			f.h.mu.Lock()
			w := f.h.byID["claims"]
			request := &collaborationIntentRequest{context: w.context, work: w, intent: collaborationNativeIntent{kind: "repair", lease: w.lease, correlation: w.row.Correlation, deadline: w.limitDeadline.Add(-time.Second)}}
			err := f.h.prepareNativeLimitLocked(request)
			f.h.mu.Unlock()
			journalError(t, err, nil)
			pending := checkpointLifetimeExact(t, f.h)
			journalFailIf(t, pending.Reserved != 1 || pending.InFlight != 2 || pending.Claims != 2 || pending.Work[0].Attempts[1].TaskID != "" || pending.Work[0].Attempts[1].Deadline == pending.Work[0].Deadline, pending)
			f.h.mu.Lock()
			f.h.finishNativeLimitLocked(request)
			now := f.h.limitClock.Now()
			rootDeadline := w.limitDeadline.Add(-2 * time.Second)
			err = f.h.limits.recordRepairLocked("claims", "root", "r1", "participant", rootDeadline, now)
			if err == nil {
				err = f.h.limits.recordRepairLocked("claims", "root", "r1", "participant", rootDeadline, now)
			}
			if err == nil {
				err = f.h.limits.recordRepairLocked("claims", "root", "r2", "schema", rootDeadline, now)
			}
			f.h.mu.Unlock()
			journalError(t, err, nil)
			repaired := checkpointLifetimeExact(t, f.h)
			journalFailIf(t, repaired.Reserved != 0 || repaired.Accepted != 1 || repaired.InFlight != 1 || repaired.Work[0].Attempts[1].State != "rejected" || len(repaired.Work[0].Roots) != 1 || len(repaired.Work[0].Roots[0].Repairs) != 2, repaired)
			f.h.mu.Lock()
			err = f.h.limits.recordRepairLocked("claims", "root", "r3", "schema", rootDeadline, now)
			f.h.mu.Unlock()
			journalError(t, err, ErrCollaborationLimit)
			finish()
			collabReceive(t, f.h.Outcomes())
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
			final := checkpointLifetimeExact(t, f.h)
			journalFailIf(t, final.Accepted != 1 || final.Claims != 2 || final.Work[0].Exhaustion == nil || final.Work[0].Roots[0].Deadline != repaired.Work[0].Roots[0].Deadline, final)
			checkpointPipelineDocument(t, f.h)
			capturedCheckpoint(t, f.h)
		})
	}
}
func TestCheckpointLifetimeAbsoluteDeadlineAndPhysicalRetirement(t *testing.T) {
	t.Parallel()
	clock := manualClockForTest(t, manualClockTestTime)
	entered, finish, backend := ownerBlockedBackend(nil)
	defer finish()
	f := newExecutionLimitFixture(t, backend, func(o *CollaborationOptions, _ *Options) {
		o.Limits.Clock = clock
		o.Limits.WorkTimeout = 2 * time.Second
	}, false, &CheckpointJournalOptions{})
	journalFailIf(t, !f.admit(t, "deadline").Admitted, "not admitted")
	collabReceive(t, entered)
	original := checkpointLifetimeExact(t, f.h)
	deadline, _ := checkpointTime(manualClockTestTime.Add(2 * time.Second))
	journalFailIf(t, original.Work[0].Deadline != deadline, original)
	journalError(t, clock.Advance(2*time.Second), nil)
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Work[0].Retired })
	held := checkpointLifetimeExact(t, f.h)
	journalFailIf(t, held.Accepted != 1 || held.InFlight != 1 || !held.Work[0].Attempts[0].Invalidated || held.Work[0].Deadline != deadline || held.Work[0].Exhaustion == nil || held.Work[0].Exhaustion.Deadline != deadline, held)
	finish()
	collabReceive(t, f.h.Outcomes())
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
	final := checkpointLifetimeExact(t, f.h)
	journalFailIf(t, final.Accepted != 1 || final.Work[0].Deadline != deadline || final.Work[0].Attempts[0].State != "settled", final)
	checkpointPipelineDocument(t, f.h)
}
func TestCheckpointLifetimeAdmissionFailureKeepsOriginalCounts(t *testing.T) {
	t.Parallel()
	entered, finish, backend := ownerBlockedBackend(nil)
	defer finish()
	f := newExecutionLimitFixture(t, backend, nil, false, &CheckpointJournalOptions{})
	journalFailIf(t, !f.admit(t, "bounded").Admitted, "not admitted")
	collabReceive(t, entered)
	f.h.mu.Lock()
	w := f.h.byID["bounded"]
	before := f.h.limits.snapshotLocked()
	f.h.journal.mu.Lock()
	f.h.journal.snapshot.ValidationUsed = f.h.journal.snapshot.Options.MaxValidationBytes - f.h.journal.snapshot.ValidationReserved
	f.h.journal.mu.Unlock()
	request := &collaborationIntentRequest{context: w.context, work: w, intent: collaborationNativeIntent{kind: "repair", lease: w.lease, correlation: w.row.Correlation}}
	err := f.h.prepareNativeLimitLocked(request)
	after := f.h.limits.snapshotLocked()
	f.h.mu.Unlock()
	journalError(t, err, ErrCheckpointLimit)
	journalFailIf(t, !reflect.DeepEqual(before, after), "failed preflight changed count owner", before, after)
	finish()
	collabReceive(t, f.h.Outcomes())
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
	last := nativeLast(t, f.h)
	journalFailIf(t, !last.Incomplete || !last.Physical.Settled || !last.Physical.Returned, "observation failure hid physical completion", last)
	journalError(t, f.h.Err(), ErrCheckpointLimit)
}
func TestCheckpointLifetimeFailureAfterNativeTerminalIsInert(t *testing.T) {
	t.Parallel()
	entered, finish, backend := ownerBlockedBackend(nil)
	defer finish()
	f := newExecutionLimitFixture(t, backend, nil, false, &CheckpointJournalOptions{})
	journalFailIf(t, !f.admit(t, "last-cut").Admitted, "not admitted")
	collabReceive(t, entered)
	f.h.mu.Lock()
	f.h.journal.mu.Lock()
	f.h.journal.snapshot.Options.MaxReservations = uint64(len(f.h.journal.reservations))
	f.h.journal.mu.Unlock()
	f.h.mu.Unlock()
	finish()
	collabReceive(t, f.h.Outcomes())
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 && s.Limits.Work[0].Retired })
	// Settlement and retirement both consume their original protected slots.
	// A later independent owner observation can still exhaust normal capacity.
	last := nativeLast(t, f.h)
	journalFailIf(t, !last.Physical.Settled || last.Incomplete, last)
	f.h.mu.Lock()
	w := f.h.limits.works["last-cut"]
	_ = f.h.limits.exhaustionLocked(w, CollaborationNativeAttempts, CollaborationLimitWork, 64, 1, 0, collaborationLimitTarget{})
	f.h.mu.Unlock()
	collabDone(t, f.h.Done())
	s, rows, _ := runtimeJournalState(t, f.h)
	marker := false
	for _, r := range rows {
		marker = marker || r.Limit != nil && r.Limit.Kind == "observation_failure"
	}
	journalFailIf(t, !marker || !f.h.limits.checkpoint.failed.Load(), "late owner failure lost protected marker")
	journalError(t, checkpointValidateDocument(nativeDocument(t, f.h), checkpointReadLimits{MaxBytes: 64 << 20}), ErrCheckpointInvalid)
	_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{MaxBytes: 64 << 20})
	journalError(t, err, ErrCheckpointInvalid)
	journalFailIf(t, s.Reserved != (checkpointJournalBudget{}) || s.ValidationReserved != 0, "terminal reservations stranded", s.Reserved, s.ValidationReserved)
}
func TestCheckpointLifetimeHistoryRejectsReplenishment(t *testing.T) {
	t.Parallel()
	s, target := limitTestState(t, CollaborationLimits{})
	before, err := s.checkpointRow()
	journalError(t, err, nil)
	c, err := s.reserveNativeLocked("work", target, limitTestNow)
	journalError(t, err, nil)
	reserved, e := s.checkpointRow()
	journalError(t, e, nil)
	journalError(t, checkpointLifetimeHistory(checkpointJournalChange{Before: &before, After: &reserved}), nil)
	journalError(t, s.queuedLocked(c, "task"), nil)
	after, err := s.checkpointRow()
	journalError(t, err, nil)
	journalError(t, checkpointLifetimeHistory(checkpointJournalChange{Before: &reserved, After: &after}), nil)
	for _, mutate := range []func(*checkpointLifetime){
		func(v *checkpointLifetime) { v.Work[0].Deadline.Seconds++ },
		func(v *checkpointLifetime) { v.Work[0].Effective.MaxNativeAttempts++ },
		func(v *checkpointLifetime) { v.Work = nil },
		func(v *checkpointLifetime) { v.Work[0].Attempts[0].AgentID = "replacement" },
		func(v *checkpointLifetime) {
			v.Work[0].Attempts[0].State = "reserved"
			v.Work[0].Attempts[0].TaskID = ""
		},
	} {
		copy, err := checkpointCopyData(after, 1<<20)
		journalError(t, err, nil)
		mutate(copy.Limit.Lifetime)
		journalError(t, checkpointLifetimeHistory(checkpointJournalChange{Before: &after, After: &copy}), ErrCheckpointInvalid)
	}
}

func TestCheckpointLifetimeShardRevisionBindsJournalOrder(t *testing.T) {
	t.Parallel()
	s, _ := limitTestState(t, CollaborationLimits{})
	rows, err := s.checkpointRows(nil, 1, "work")
	journalError(t, err, nil)
	r := checkpointJournalRecord{Before: checkpointPosition{JournalSequence: 9}, Changes: []checkpointJournalChange{{After: &rows[0]}}}
	journalError(t, checkpointLivenessHistory(r, nil), ErrCheckpointInvalid)
	rows[0].Limit.Lifetime.Revision = 10
	journalError(t, checkpointLivenessHistory(r, nil), nil)
}

func TestCheckpointLifetimeSameRevisionRequiresMatchingTotals(t *testing.T) {
	t.Parallel()
	s, _ := limitTestState(t, CollaborationLimits{})
	rows, err := s.checkpointRows(nil, 1, "work")
	journalError(t, err, nil)
	other, err := checkpointCopyData(rows[0], 1<<20)
	journalError(t, err, nil)
	other.ID, other.Limit.WorkID, other.Limit.Lifetime.Work[0].WorkID = checkpointLifetimeID("other"), "other", "other"
	x := &checkpointIdentityIndex{works: map[string]checkpointWorkIdentity{"work": {}, "other": {}}, records: map[[2]string]checkpointStateRecord{{"limit", rows[0].ID}: rows[0], {"limit", other.ID}: other}}
	journalError(t, checkpointLifetimeCut(x), nil)
	v := other.Limit.Lifetime
	for _, field := range []*uint64{&v.Accepted, &v.Reserved, &v.InFlight, &v.Claims} {
		*field = 1
		journalFailIf(t, !checkpointLifetimeValid(v, 65536), "fixture failed individual partial validation")
		// Neither possible map visitation order may hide a conflicting peer.
		for range 64 {
			journalError(t, checkpointLifetimeCut(x), ErrCheckpointInvalid)
		}
		*field = 0
	}
	v.Exhaustion = &checkpointLimitExhaustion{Kind: CollaborationNativeAttempts, Scope: CollaborationLimitHandle, CollaborationID: v.CollaborationID, WorkID: "other", Limit: v.Effective.MaxTotalNativeAttempts}
	journalFailIf(t, !checkpointLifetimeValid(v, 65536), "fixture exhaustion invalid")
	for range 64 {
		journalError(t, checkpointLifetimeCut(x), ErrCheckpointInvalid)
	}
}
func TestCheckpointOriginalAllowancePartialAndReplacement(t *testing.T) {
	t.Parallel()
	for _, policy := range []UnknownCostPolicy{DenyUnknownCost, ReserveUnknownCost} {
		t.Run(string(policy), func(t *testing.T) {
			f := newExecutionLimitFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				return Response{Accounting: partialLimitAccounting()}, errors.New("private failure")
			}), func(_ *CollaborationOptions, o *Options) {
				o.Prices = PriceBook{Codex: {"test": {Input: .25, Output: 1}}}
				limit := partialLimitPolicy(policy)
				o.SpendingLimits = &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"worker": limit}}
			}, false, &CheckpointJournalOptions{})
			journalFailIf(t, !f.admit(t, "partial").Admitted, "not admitted")
			collabReceive(t, f.h.Outcomes())
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
			s, _, _ := runtimeJournalState(t, f.h)
			var final *checkpointNativeRecord
			for i, r := range s.Records {
				journalError(t, checkpointValidateNative(r, s.Records[:i], s.Options.Content, checkpointReadLimits{MaxBytes: 64 << 20, MaxRecords: 65536}, s.Options.MaxRecordHistory), nil)
				if n := r.Native; n != nil {
					journalFailIf(t, n.Domain == nil || n.Domain.RunID != f.team.RunID() || n.Domain.Agent != "worker", n)
					if n.Phase == "running" {
						for _, a := range n.Allowances {
							journalFailIf(t, a.Reserved != "1" || a.Known != "0", a)
						}
					}
					if n.Phase == "finalizing" {
						final = n
					}
				}
			}
			journalFailIf(t, final == nil || len(final.Allowances) != 2, "missing final financial owner", final)
			for _, a := range final.Allowances {
				retained := "0"
				if policy == ReserveUnknownCost {
					retained = "3/4"
				}
				journalFailIf(t, a.Known != "1/4" || a.Reserved != "0" || a.Retained != retained || a.Value.UnknownTasks != 1 || a.Value.SpentUSD != nil, a)
			}
			journalError(t, f.h.Detach("worker"), nil)
			candidate, err := f.team.Start(context.Background(), "worker")
			journalError(t, err, nil)
			journalError(t, f.bridge.Bind(f.h, "worker", candidate), nil)
			journalError(t, f.h.Attach("worker", candidate), nil)
			eligibility, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"})
			journalError(t, err, nil)
			assertPartialLimitAllowance(t, eligibility.Spending, policy == ReserveUnknownCost)
			journalFailIf(t, len(f.team.Ledger().Entries()) != 1, "replacement duplicated accounting")
			checkpointPipelineDocument(t, f.h)
		})
	}
}

// Count projection takes detached copies without touching live guard state.
func TestCheckpointLifetimeCloneDoesNotInvalidateAuthorization(t *testing.T) {
	t.Parallel()
	s, target := limitTestState(t, CollaborationLimits{})
	c, err := s.reserveNativeLocked("work", target, limitTestNow)
	journalError(t, err, nil)
	c.guard = &nativeIntentGuard{}
	s.checkpointClone().invalidateLeaseCoreLocked(target.lease)
	journalFailIf(t, c.row.Invalidated || c.guard.authorization().Load() == 2, "speculation changed live authorization")
}
func TestCheckpointAllowanceRequiresCanonicalExactAmounts(t *testing.T) {
	t.Parallel()
	s, err := newSpendingScope(partialLimitPolicy(ReserveUnknownCost))
	journalError(t, err, nil)
	value, err := checkpointProjectAllowance("run", "", "run", *s.snapshot())
	journalError(t, err, nil)
	state := checkpointAllowanceState{Value: value, Known: "0", Reserved: "0", Retained: "0"}
	journalFailIf(t, checkpointAllowanceExact(state) == nil, "valid zero rejected")
	for _, text := range []string{"1e3", "1.0", "+1", "-1", "01", "1/0", "1//2", "2/2", "NaN"} {
		copy := state
		copy.Known = text
		journalFailIf(t, checkpointAllowanceExact(copy) != nil, "noncanonical exact amount accepted", text)
	}
}
