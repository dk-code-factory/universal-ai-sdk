package agents

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func lifetimeCaptured(t *testing.T, h *Collaboration) checkpointStateDocument {
	t.Helper()
	c := capturedCheckpoint(t, h)
	d, err := checkpointDecodeDocument(c.candidate.envelope.Payload, checkpointReadLimits{})
	journalError(t, err, nil)
	return d
}
func lifetimeStaged(t *testing.T, d checkpointStateDocument, at time.Time, b checkpointRecoveryBounds) (checkpointLifetimePlan, checkpointLifetimeEvidence) {
	t.Helper()
	stamp, err := checkpointTime(at)
	journalError(t, err, nil)
	p, err := checkpointStageLifetime(documentJSON(t, d), checkpointReadLimits{}, stamp, b)
	journalError(t, err, nil)
	v, err := p.snapshot()
	journalError(t, err, nil)
	return p, v
}
func lifetimeDeadline(t *testing.T, v checkpointLifetimeEvidence, kind, id string) checkpointRecoveryDeadline {
	t.Helper()
	for _, d := range v.Deadlines {
		if d.Kind == kind && d.ID == id {
			return d
		}
	}
	t.Fatal("missing deadline", kind, id)
	return checkpointRecoveryDeadline{}
}
func TestCheckpointLifetimeStageCountsAndAbsoluteBoundaries(t *testing.T) {
	t.Parallel()
	clock := manualClockForTest(t, manualClockTestTime)
	entered, finish, backend := ownerBlockedBackend(nil)
	defer finish()
	f := newExecutionLimitFixture(t, backend, func(o *CollaborationOptions, _ *Options) {
		o.Limits.Clock = clock
		o.Limits.WorkTimeout = 4 * time.Second
		o.Limits.CoordinationTimeout = time.Second
		o.Limits.MaxNativeAttempts = 3
	}, false, &CheckpointJournalOptions{})
	journalFailIf(t, !f.admit(t, "original").Admitted, "not admitted")
	collabReceive(t, entered)
	f.h.mu.Lock()
	w := f.h.byID["original"]
	request := &collaborationIntentRequest{context: w.context, work: w, intent: collaborationNativeIntent{kind: "repair", lease: w.lease, correlation: w.row.Correlation}}
	err := f.h.prepareNativeLimitLocked(request)
	if err == nil {
		err = f.h.limits.recordRepairLocked("original", "root", "repair", "participant", w.limitDeadline.Add(-time.Second), clock.Now())
	}
	f.h.mu.Unlock()
	journalError(t, err, nil)
	original := checkpointLifetimeExact(t, f.h)
	d := lifetimeCaptured(t, f.h)
	before := documentJSON(t, d)
	journalFailIf(t, original.Reserved != 1 || original.InFlight != 2 || original.Work[0].Attempts[1].TaskID != "", "fixture did not reserve unknown task", original)
	for _, offset := range []time.Duration{0, 4*time.Second - time.Nanosecond, 4 * time.Second, 4*time.Second + time.Nanosecond} {
		p, v := lifetimeStaged(t, d, manualClockTestTime.Add(offset), checkpointRecoveryBounds{})
		work := lifetimeDeadline(t, v, "work", "original")
		journalFailIf(t, v.Counts.Accepted != 1 || v.Counts.Reserved != 1 || v.Counts.InFlight != 2 || v.Counts.Claims != 2 || !reflect.DeepEqual(v.Counts.Work, original.Work), v.Counts)
		journalFailIf(t, work.Original != original.Work[0].Deadline || work.Effective != work.Original || work.Expired != (offset >= 4*time.Second) || work.RemainingNanoseconds != max(int64(0), int64(4*time.Second-offset)), work)
		root := lifetimeDeadline(t, v, "root", "root")
		journalFailIf(t, root.Original != original.Work[0].Roots[0].Deadline || root.Expired != (offset >= 3*time.Second), root)
		journalFailIf(t, len(v.Work) != 1 || v.Work[0].AdmissionSequence != 1 || v.Work[0].ActivationSequence != 1 || !v.Work[0].TokenHeld || v.ElapsedNanoseconds != int64(offset), v.Work)
		journalFailIf(t, !reflect.DeepEqual(v.Source.Journal, d.Journal), "journal usage/reserved/terminal obligations changed")
		v.Source.Journal.ValidationUsed = 0
		v.Counts.Work[0].Attempts[1].State = "rejected"
		again, e := p.snapshot()
		journalError(t, e, nil)
		journalFailIf(t, again.Counts.Reserved != 1 || again.Counts.Work[0].Attempts[1].State != "reserved" || again.Source.Journal.ValidationUsed == 0, "mutable plan")
	}
	strict := original.Effective
	strict.WorkTimeout = int64(2 * time.Second)
	_, v := lifetimeStaged(t, d, manualClockTestTime.Add(time.Second), checkpointRecoveryBounds{Counts: &strict})
	journalFailIf(t, lifetimeDeadline(t, v, "work", "original").RemainingNanoseconds != int64(time.Second) || v.Work[0].Effective.WorkTimeout != strict.WorkTimeout, "stricter timeout restarted")
	wider := original.Effective
	wider.WorkTimeout = int64(time.Hour)
	wider.MaxNativeAttempts = 500
	wider.MaxTotalNativeAttempts = 10000
	wider.CoordinationTimeout = int64(time.Minute)
	_, v = lifetimeStaged(t, d, manualClockTestTime, checkpointRecoveryBounds{Counts: &wider})
	journalFailIf(t, v.Counts.Effective != original.Effective || v.Work[0].Effective.MaxNativeAttempts != 3, "host widened original limits", v.Counts)
	for _, b := range []checkpointRecoveryBounds{{Counts: &checkpointLifetimeBounds{}}, {Capacities: []checkpointOwnerCapacity{{"limits.native_attempts", 1}}}, {Timeouts: []checkpointOwnerTimeout{{"work", -1}}}, {Capacities: []checkpointOwnerCapacity{{"invented", 1}}}} {
		stamp, _ := checkpointTime(clock.Now())
		p, e := checkpointStageLifetime(before, checkpointReadLimits{}, stamp, b)
		journalFailIf(t, e == nil || p.data != "", "invalid/overused bounds accepted", b)
	}
	journalFailIf(t, !bytes.Equal(documentJSON(t, d), before), "staging mutated source")
	f.h.mu.Lock()
	f.h.finishNativeLimitLocked(request)
	f.h.mu.Unlock()
	finish()
	collabReceive(t, f.h.Outcomes())
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
	after := lifetimeCaptured(t, f.h)
	_, settled := lifetimeStaged(t, after, clock.Now(), checkpointRecoveryBounds{})
	journalFailIf(t, settled.Counts.Accepted != 1 || settled.Counts.Reserved != 0 || settled.Counts.Claims != 2 || settled.Counts.Work[0].Attempts[1].State != "rejected", "later exact evidence lost", settled.Counts)
}
func TestCheckpointLifetimeStageClockAndJournalFailures(t *testing.T) {
	t.Parallel()
	clock := manualClockForTest(t, manualClockTestTime)
	entered, finish, backend := ownerBlockedBackend(nil)
	defer finish()
	f := newExecutionLimitFixture(t, backend, func(o *CollaborationOptions, _ *Options) { o.Limits.Clock = clock }, false, &CheckpointJournalOptions{})
	f.admit(t, "clock")
	collabReceive(t, entered)
	d := lifetimeCaptured(t, f.h)
	for _, at := range []time.Time{manualClockTestTime.Add(-time.Nanosecond), time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)} {
		stamp, _ := checkpointTime(at)
		p, e := checkpointStageLifetime(documentJSON(t, d), checkpointReadLimits{}, stamp, checkpointRecoveryBounds{})
		journalFailIf(t, e == nil || p.data != "", "backward or overflowing elapsed accepted")
	}
	for _, mutate := range []func(*checkpointStateDocument){func(x *checkpointStateDocument) { x.Journal.ValidationUsed++ }, func(x *checkpointStateDocument) { x.Journal.ValidationReserved++ }, func(x *checkpointStateDocument) { x.Journal.Reserved.Entries++ }, func(x *checkpointStateDocument) { x.Time.Captured.Nanoseconds = 1000000000 }} {
		copy, e := checkpointCopyData(d, 4<<20)
		journalError(t, e, nil)
		mutate(&copy)
		p, e := checkpointStageLifetime(documentJSON(t, copy), checkpointReadLimits{}, d.Time.Captured, checkpointRecoveryBounds{})
		journalFailIf(t, e == nil || p.data != "", "inconsistent receipt accepted")
	}
	for _, mutate := range []func(*checkpointJournalOptions){func(x *checkpointJournalOptions) {
		x.MaxValidationBytes = d.Journal.ValidationUsed + d.Journal.ValidationReserved - 1
	}, func(x *checkpointJournalOptions) { x.MaxEntries = 1 }, func(x *checkpointJournalOptions) { x.MaxRecordBytes = 1024 }, func(x *checkpointJournalOptions) { x.MaxPhysical = 0 }} {
		b := d.Journal.Options
		mutate(&b)
		p, e := checkpointStageLifetime(documentJSON(t, d), checkpointReadLimits{}, d.Time.Captured, checkpointRecoveryBounds{Journal: &b})
		journalFailIf(t, e == nil || p.data != "", "inadequate journal capacity accepted")
	}
	_, v := lifetimeStaged(t, d, clock.Now(), checkpointRecoveryBounds{Journal: &d.Journal.Options})
	journalFailIf(t, !reflect.DeepEqual(v.Source.Journal, d.Journal) || !reflect.DeepEqual(v.EffectiveJournal, d.Journal.Options), "journal receipt changed")
	raw := documentJSON(t, d)
	l := checkpointReadLimits{MaxBytes: int64(len(raw) - 1), MaxStringBytes: 128}
	_, e := checkpointStageLifetime(raw, l, d.Time.Captured, checkpointRecoveryBounds{})
	journalError(t, e, ErrCheckpointLimit)
	d.Time = nil
	d.Features = checkpointRoleFeatures()
	_, e = checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{})
	journalError(t, e, nil)
	_, e = checkpointStageLifetime(documentJSON(t, d), checkpointReadLimits{}, v.At, checkpointRecoveryBounds{})
	journalError(t, e, ErrCheckpointUnsupported)
	if _, e = (checkpointLifetimePlan{}).snapshot(); e == nil {
		t.Fatal("zero plan accepted")
	}
	finish()
	collabReceive(t, f.h.Outcomes())
}
func TestCheckpointLifetimeStageLogicalRetirementKeepsPhysicalPing(t *testing.T) {
	t.Parallel()
	f, clock := checkpointTimerFixture(t, false, nil)
	initial := checkpointTimerStart(t, f, "retired-clock")
	checkpointTimerInitialDone(t, f, initial)
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	collabEventually(t, func() bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		return f.h.byID["retired-clock"].assigned.assignments[0].initial.finished
	})
	d := lifetimeCaptured(t, f.h)
	_, v := lifetimeStaged(t, d, checkpointStampTime(d.Time.Captured), checkpointRecoveryBounds{})
	journalFailIf(t, len(v.Timers) != 1 || !v.Timers[0].Timer.Physical, "physical ping missing", v.Timers)
	original := checkpointTimerRows(t, f.h)[0]
	retired := v.Timers[0].Timer
	journalFailIf(t, retired.Armed || retired.Logical || !retired.Retired || retired.NextDeadline.Present || retired.Generation != original.Generation || retired.OriginalEpoch != original.OriginalEpoch || retired.PingsIssued != original.PingsIssued || len(retired.Pings) != 1 || !retired.Pings[0].Physical || retired.Pings[0].Logical || retired.Pings[0].NativeIntentID != original.Pings[0].NativeIntentID, "logical retirement erased original ping", retired)
	// No runtime timers are created by a plan: advancing an independent acknowledged
	// recovery clock changes neither its bytes nor the original timer's counters.
	recoveryClock := manualClockForTest(t, checkpointStampTime(d.Time.Captured))
	p, _ := lifetimeStaged(t, d, recoveryClock.Now(), checkpointRecoveryBounds{})
	journalError(t, recoveryClock.Advance(time.Hour), nil)
	again, e := p.snapshot()
	journalError(t, e, nil)
	journalFailIf(t, again.Timers[0].Timer.PingsIssued != retired.PingsIssued || !again.Timers[0].Timer.Physical, "old timer fired")
	close(ping.finish)
	f.control <- CollaborationControl{CancelWorkID: "retired-clock"}
	collabReceive(t, f.h.AssignedOutcomes())
}

func TestCheckpointLifetimeStageSelectedMoneyIsReadOnly(t *testing.T) {
	t.Parallel()
	for _, policy := range []UnknownCostPolicy{DenyUnknownCost, ReserveUnknownCost} {
		for _, valuation := range []SpendingValuation{EstimatedValuation, ReportedValuation} {
			for _, kind := range []string{"known", "partial", "unknown"} {
				t.Run(string(policy)+"/"+string(valuation)+"/"+kind, func(t *testing.T) {
					f := newExecutionLimitFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
						switch kind {
						case "known":
							return reportedLimitResponse(.5), nil
						case "partial":
							return Response{Accounting: partialLimitAccounting()}, errors.New("partial")
						default:
							return Response{}, errors.New("unknown")
						}
					}), func(_ *CollaborationOptions, o *Options) {
						o.Prices = PriceBook{Codex: {"test": {Input: .25, Output: 1}}}
						limit := SpendingLimit{LimitUSD: 10, ReservationUSD: 1, Valuation: valuation, UnknownCost: policy}
						o.SpendingLimits = &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"worker": limit}}
					}, false, &CheckpointJournalOptions{})
					journalFailIf(t, !f.admit(t, "money").Admitted, "not admitted")
					collabReceive(t, f.h.Outcomes())
					limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
					d := lifetimeCaptured(t, f.h)
					ledger := f.team.Ledger().Entries()
					before, e := f.team.SpendingEligibility("worker")
					journalError(t, e, nil)
					var expected []checkpointAllowanceState
					for _, r := range d.Journal.Records {
						if r.Native != nil && len(r.Native.Allowances) > 0 {
							expected = r.Native.Allowances
						}
					}
					p, v := lifetimeStaged(t, d, checkpointStampTime(d.Time.Captured), checkpointRecoveryBounds{})
					journalFailIf(t, len(v.Allowances) != 2, "lost scopes")
					for i, a := range v.Allowances {
						journalFailIf(t, !reflect.DeepEqual(a.State, expected[i]) || a.State.Value.RunID != f.team.RunID(), "revalued selected money", a, expected)
					}
					for i := 0; i < 4; i++ {
						_, e = p.snapshot()
						journalError(t, e, nil)
					}
					after, e := f.team.SpendingEligibility("worker")
					journalError(t, e, nil)
					journalFailIf(t, !reflect.DeepEqual(ledger, f.team.Ledger().Entries()) || !reflect.DeepEqual(before, after), "read-side ledger/reservation changed")
					if kind == "partial" {
						journalFailIf(t, v.Allowances[0].State.Value.SpentUSD != nil || v.Allowances[0].State.Value.UnknownTasks != 1, "unknown selected value invented", v.Allowances)
					}
				})
			}
		}
	}
}
func TestCheckpointLifetimeStageOriginalAndSeparateFinancialDomains(t *testing.T) {
	t.Parallel()
	limit := func(v float64) SpendingLimit {
		return SpendingLimit{LimitUSD: v, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: DenyUnknownCost}
	}
	run, parent, child := limit(10), limit(7), limit(3)
	f := newExecutionLimitFixture(t, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		if r.WorkID == "parent" {
			return reportedLimitResponse(7), nil
		}
		return reportedLimitResponse(3), nil
	}), func(_ *CollaborationOptions, o *Options) {
		cfg := o.Agents["worker"]
		o.Agents["child"] = cfg
		o.SpendingLimits = &SpendingLimits{Run: &run, Agents: map[string]SpendingLimit{"worker": parent, "child": child}}
	}, false, &CheckpointJournalOptions{})
	f.admit(t, "parent")
	collabReceive(t, f.h.Outcomes())
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
	journalError(t, f.h.Detach("worker"), nil)
	// Reuse the same reviewed generic catalog for the second configured name.
	tools := f.team.configs["worker"].Tools
	f.team.mu.Lock()
	cfg := f.team.configs["child"]
	cfg.Tools = tools
	f.team.configs["child"] = cfg
	f.team.mu.Unlock()
	second, e := f.team.Start(context.Background(), "child")
	journalError(t, e, nil)
	journalError(t, f.bridge.Bind(f.h, "worker", second), nil)
	journalError(t, f.h.Attach("worker", second), nil)
	f.admit(t, "child")
	collabReceive(t, f.h.Outcomes())
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
	d := lifetimeCaptured(t, f.h)
	_, v := lifetimeStaged(t, d, checkpointStampTime(d.Time.Captured), checkpointRecoveryBounds{})
	journalFailIf(t, len(v.Allowances) != 3, "run/name domains lost", v.Allowances)
	for _, a := range v.Allowances {
		want := float64(10)
		if a.State.Value.Scope == "configured_name" {
			want = 7
			if a.State.Value.Agent == "child" {
				want = 3
			}
		}
		journalFailIf(t, a.State.Value.LimitUSD != want || a.State.Value.KnownSpentUSD != want || a.State.Value.AvailableUSD != 0, "parent7/child3 replenished", a)
	}
	journalError(t, f.h.Detach("worker"), nil)
	// Same configured names and wider new-handle defaults do not replace evidence.
	wider := limit(500)
	freshParent := limit(10)
	other, e := New(Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return reportedLimitResponse(1), nil }), Agents: map[string]AgentConfig{"worker": {Provider: Codex, Tools: tools}, "child": {Provider: Codex}}, SpendingLimits: &SpendingLimits{Run: &run, Agents: map[string]SpendingLimit{"worker": freshParent, "child": wider}}})
	journalError(t, e, nil)
	defer other.Close()
	candidate, e := other.Start(context.Background(), "worker")
	journalError(t, e, nil)
	journalError(t, f.bridge.Bind(f.h, "worker", candidate), nil)
	journalError(t, f.h.Attach("worker", candidate), nil)
	f.admit(t, "separate")
	collabReceive(t, f.h.Outcomes())
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
	both := lifetimeCaptured(t, f.h)
	before1, before2 := f.team.Ledger().Entries(), other.Ledger().Entries()
	_, combined := lifetimeStaged(t, both, checkpointStampTime(both.Time.Captured), checkpointRecoveryBounds{})
	journalFailIf(t, len(combined.Allowances) != 5 || other.RunID() == f.team.RunID(), "same-name runs merged", combined.Allowances)
	for _, a := range combined.Allowances {
		if a.State.Value.RunID == f.team.RunID() {
			journalFailIf(t, a.State.Value.AvailableUSD != 0, "old exhausted run reset", a)
		}
	}
	journalFailIf(t, !reflect.DeepEqual(before1, f.team.Ledger().Entries()) || !reflect.DeepEqual(before2, other.Ledger().Entries()), "replayed accounting")
}

func TestCheckpointLifetimeStageOverflowAndFeatureContract(t *testing.T) {
	t.Parallel()
	base := historyFixture(t, false)
	base.Features = checkpointTimeFeatures()
	stamp, _ := checkpointTime(manualClockTestTime)
	base.Time = &checkpointRecoveryTime{Captured: stamp}
	for _, r := range base.Journal.Records {
		for _, c := range r.Changes {
			if c.After.Participant != nil {
				c.After.Participant.Role = "participant"
			}
		}
	}
	historyAppend(t, &base, checkpointStateRecord{Kind: "policy", ID: "owner-configuration", Version: 1, Policy: &checkpointPolicyRecord{Kind: "owner_configuration", State: "required", NeedsRebind: true, Configuration: &checkpointOwnerConfiguration{Version: 1}}})
	for _, kind := range []string{"sequence", "epoch", "generation", "update"} {
		t.Run(kind, func(t *testing.T) {
			d, e := checkpointCopyData(base, 4<<20)
			journalError(t, e, nil)
			switch kind {
			case "sequence", "epoch":
				for _, r := range d.Journal.Records {
					for _, c := range r.Changes {
						if kind == "sequence" && c.After.Work != nil {
							c.After.Work.AdmissionSequence = ^uint64(0)
						}
						if kind == "epoch" && c.After.Assignment != nil {
							c.After.Assignment.Epoch = ^uint64(0)
						}
					}
				}
				documentRecount(t, &d)
			default:
				r := checkpointFixture("timer")
				r.ID = "timer-a"
				if kind == "generation" {
					r.Timer.Generation = ^uint64(0)
				} else {
					r.Timer.UpdateSequence = ^uint64(0)
				}
				historyAppend(t, &d, r)
			}
			// Maximal nonzero original counters are legal evidence, but cannot be advanced.
			_, e = checkpointDecodeDocument(documentJSON(t, d), checkpointReadLimits{})
			journalError(t, e, nil)
			p, e := checkpointStageLifetime(documentJSON(t, d), checkpointReadLimits{}, stamp, checkpointRecoveryBounds{})
			journalError(t, e, ErrCheckpointLimit)
			journalFailIf(t, p.data != "", "overflow retained plan")
		})
	}
	codec := documentCodec(t, checkpointReadLimits{})
	c, e := codec.encode(documentHeader(base), documentJSON(t, base))
	journalError(t, e, nil)
	old := documentCodec(t, checkpointReadLimits{})
	old.schema.features = checkpointRoleFeatures()
	_, e = old.decode(bytes.NewReader(c.bytes))
	journalError(t, e, ErrCheckpointUnsupported)
	// Unsupported/missing timing never grants a fresh elapsed lifetime.
	bad := base
	bad.Time = nil
	_, e = checkpointDecodeDocument(documentJSON(t, bad), checkpointReadLimits{})
	journalError(t, e, ErrCheckpointInvalid)
}

func TestCheckpointLifetimeStageRoomElapsedAndOrder(t *testing.T) {
	t.Parallel()
	for _, persistent := range []bool{false, true} {
		t.Run(map[bool]string{false: "bounded", true: "persistent"}[persistent], func(t *testing.T) {
			clock := manualClockForTest(t, manualClockTestTime)
			input := make(chan AssignedWork, 2)
			room := &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}, {Participant: "b"}}, MaxAdmittedWork: 2, MaxElapsed: 4 * time.Second}
			if persistent {
				room.MaxAdmittedWork = 0
				room.MaxElapsed = 0
			}
			opts := collaborationOptions{Journal: &CheckpointJournalOptions{}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, Peers: &PeerOptions{}, Participants: &ParticipantOptions{}, Limits: &CollaborationLimits{Clock: clock}, Room: room}}
			f := newPipelineAssignedFixture(t, false, 2, opts, nil)
			input <- roomOne("one")
			admission := collabReceive(t, f.h.AssignedAdmissions())
			journalFailIf(t, !admission.Admitted, admission)
			one := collabReceive(t, f.sessions)
			secondWork := roomOne("two")
			secondWork.Assignments[0].Participant = "b"
			input <- secondWork
			admission = collabReceive(t, f.h.AssignedAdmissions())
			journalFailIf(t, !admission.Admitted, admission)
			two := collabReceive(t, f.sessions)
			d := lifetimeCaptured(t, f.h)
			t.Run("elapsed", func(t *testing.T) {
				_, v := lifetimeStaged(t, d, clock.Now().Add(3*time.Second), checkpointRecoveryBounds{Timeouts: []checkpointOwnerTimeout{{"room.elapsed", int64(2 * time.Second)}}})
				cutoff := lifetimeDeadline(t, v, "room", d.CollaborationID)
				journalFailIf(t, d.Time.RoomDeadline.Present == persistent || cutoff.Original != d.Time.RoomDeadline || !cutoff.Effective.Present || !cutoff.Expired || cutoff.RemainingNanoseconds != 0, "room elapsed reset", cutoff, d.Time)
				journalFailIf(t, d.Time.RoomAccepted != 2 || len(v.Work) != 2 || v.Work[0].WorkID != "one" || v.Work[1].WorkID != "two" || v.AdmissionSequence != 2 || v.ActivationSequence != 2 || !v.Work[0].TokenHeld || !v.Work[1].TokenHeld, "room lifetime/order restarted", v.Work)
			})
			for _, kind := range []string{"room.admitted_work", "delivery.active"} {
				t.Run(kind, func(t *testing.T) {
					_, e := checkpointStageLifetime(documentJSON(t, d), checkpointReadLimits{}, d.Time.Captured, checkpointRecoveryBounds{Capacities: []checkpointOwnerCapacity{{kind, 1}}})
					journalError(t, e, ErrCheckpointLimit)
				})
			}
			copy, e := checkpointCopyData(d, 4<<20)
			journalError(t, e, nil)
			copy.Time.RoomAccepted = 1
			_, e = checkpointStageLifetime(documentJSON(t, copy), checkpointReadLimits{}, d.Time.Captured, checkpointRecoveryBounds{})
			journalError(t, e, ErrCheckpointInvalid)
			close(one.finish)
			close(two.finish)
			f.control <- CollaborationControl{CancelWorkID: "one"}
			f.control <- CollaborationControl{CancelWorkID: "two"}
			collabReceive(t, f.h.AssignedOutcomes())
			collabReceive(t, f.h.AssignedOutcomes())
		})
	}
}
