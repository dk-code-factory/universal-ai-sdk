package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCheckpointCapacityDefaultActual500(t *testing.T) {
	t.Parallel()
	checkpointCapacityActualHistory(t, 500)
}

func TestCheckpointCapacitySmallActualHistory(t *testing.T) {
	t.Parallel()
	checkpointCapacityActualHistory(t, 3)
}

func checkpointCapacityActualHistory(t *testing.T, turns int) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	t.Cleanup(finish)
	backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		if r.WorkID == fmt.Sprintf("actual-%03d", turns-1) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		}
		return Response{Text: "done", Accounting: testAccounting()}, nil
	})
	f := newExecutionLimitFixtureTimeout(t, 8*time.Minute, backend, func(o *CollaborationOptions, _ *Options) {
		o.EventCapacity, o.AdmissionCapacity, o.OutcomeCapacity = 0, 0, 0
		o.Delivery, o.WorkOwnership = &WorkDeliveryOptions{}, &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}
		o.Limits.MaxTotalNativeAttempts, o.Limits.WorkTimeout = turns, 8*time.Minute
	}, false, &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}})
	team, h, input := f.team, f.h, f.work
	started := time.Now()
	eventsDone := make(chan struct{})
	go func() {
		defer close(eventsDone)
		for range h.Events() {
		}
	}()
	var source *Checkpoint
	for i := 0; i < turns; i++ {
		input <- Work{ID: fmt.Sprintf("actual-%03d", i), Assignee: "worker", Goal: "work"}
		admission := collabReceive(t, h.Admissions())
		journalFailIf(t, !admission.Admitted, "admission", i, admission.Err, h.Err())
		if i == turns-1 {
			collabDone(t, entered)
			source = capturedCheckpoint(t, h)
			finish()
		}
		outcome := collabReceive(t, h.Outcomes())
		journalFailIf(t, outcome.Outcome.Err != nil, "native outcome", i, outcome.Outcome.Err, h.Err())
	}
	close(input)
	collabDone(t, h.Done())
	collabDone(t, eventsDone)
	journalError(t, h.Err(), nil)
	t.Log("runtime", time.Since(started))
	accepted, settled := 0, 0
	for _, n := range nativeObservations(t, h) {
		if n.Phase == "accepted" {
			accepted++
		}
		if n.Phase == "waited" && n.Physical.Invoked && n.Physical.Settled && !n.Incomplete {
			settled++
		}
	}
	journalFailIf(t, accepted != turns || settled != turns || len(team.Ledger().Entries()) != turns, "actual execution not retained", accepted, settled)
	checkpointLifetimeExact(t, h)
	d := nativeDocument(t, h)
	raw, err := json.Marshal(d)
	journalError(t, err, nil)
	_, err = checkpointDecodeDocument(raw, checkpointReadLimits{})
	journalError(t, err, nil)
	t.Log("including history validation", time.Since(started), "bytes", d.Journal.Used.Bytes, "validation work", d.Journal.ValidationUsed)
	current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Limits: &CollaborationLimits{MaxTotalNativeAttempts: turns, WorkTimeout: 8 * time.Minute}, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}}}
	r, req, calls := resumeCandidates(t, source, current, false)
	req.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
		return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
	})
	_, err = r.Resume(context.Background(), req)
	journalError(t, err, nil)
	restored := r.owner.core
	snap := restored.Snapshot()
	tx := WorkTransaction{ID: "resolved500", Revision: snap.WorkOwnership.Revision}
	for _, f := range snap.WorkOwnership.Fences {
		if f.WorkID == fmt.Sprintf("actual-%03d", turns-1) && f.Recovery != nil {
			tx.Dispositions = append(tx.Dispositions, CheckpointDisposition{Target: *f.Recovery, Outcome: "settled"})
		}
	}
	_, err = restored.ApplyWorkTransaction(context.Background(), tx)
	journalError(t, err, nil)
	snap = restored.Snapshot()
	for _, a := range snap.WorkOwnership.Owners {
		if a.WorkID == fmt.Sprintf("actual-%03d", turns-1) && !a.Retired {
			tx = WorkTransaction{ID: "fresh501", Revision: snap.WorkOwnership.Revision, Continuation: &CheckpointContinuation{Incarnation: snap.Recovery.Incarnation, WorkID: a.WorkID, AssignmentID: a.AssignmentID, Epoch: a.Epoch, Revision: a.Revision, Participant: a.Participant, Content: "explicit new instruction after original real acceptances"}}
		}
	}
	_, err = restored.ApplyWorkTransaction(context.Background(), tx)
	journalError(t, err, nil)
	out := collabReceive(t, restored.Outcomes())
	journalError(t, out.Outcome.Err, ErrCollaborationLimit)
	journalFailIf(t, restored.Snapshot().Limits.Accepted != uint64(turns) || len(team.Ledger().Entries()) != turns || len(req.Bindings[0].Agent.c.team.Ledger().Entries()) != 0 || calls.Load() != 3, "fresh continuation reset original count/accounting")
	capturedCheckpoint(t, restored)
}

func TestCheckpointCapacityPhysicalBoundPrecedesNativeAcceptance(t *testing.T) {
	t.Parallel()
	entered, finish, backend := ownerBlockedBackend(nil)
	defer finish()
	f := newExecutionLimitFixture(t, backend, nil, false, &CheckpointJournalOptions{})
	journalFailIf(t, !f.admit(t, "earlier").Admitted, "earlier work rejected")
	collabReceive(t, entered)
	j := f.h.journal
	f.h.mu.Lock()
	j.mu.Lock()
	delta := j.snapshot.Options.MaxPhysical - j.snapshot.Reserved.Physical - j.snapshot.Used.Physical
	j.snapshot.Used.Physical += delta
	j.mu.Unlock()
	f.h.mu.Unlock()
	journalFailIf(t, !f.admit(t, "logical-only").Admitted, "logical admission failed before physical boundary")
	rejected := collabReceive(t, f.h.Outcomes())
	journalError(t, rejected.Outcome.Err, ErrCheckpointLimit)
	journalFailIf(t, rejected.WorkID != "logical-only", rejected)
	finish()
	collabReceive(t, f.h.Outcomes())
	close(f.work)
	collabDone(t, f.h.Done())
	state := checkpointLifetimeExact(t, f.h)
	journalFailIf(t, state.Accepted != 1 || state.Claims != 2 || state.InFlight != 0 || len(f.team.Ledger().Entries()) != 1, "physical overflow accepted native work or lost original completion", state)
	j.mu.Lock()
	j.snapshot.Used.Physical -= delta
	j.mu.Unlock()
	checkpointPipelineDocument(t, f.h)
}

func TestCheckpointCapacityCountAcceptanceUsesOriginalCredit(t *testing.T) {
	t.Parallel()
	entered, finish, backend := ownerBlockedBackend(nil)
	defer finish()
	f := newExecutionLimitFixture(t, backend, nil, false, &CheckpointJournalOptions{})
	journalFailIf(t, !f.admit(t, "work").Admitted, "work rejected")
	collabReceive(t, entered)
	h, j := f.h, f.h.journal
	h.mu.Lock()
	w := h.byID["work"]
	c, err := h.limits.reserveNativeLocked("work", collaborationLimitTarget{lease: w.lease, participant: "worker", role: "participant", purpose: "repair"}, h.limitClock.Now())
	h.mu.Unlock()
	journalError(t, err, nil)
	var queuedErr error
	task, err := f.agent.c.submitOwned(context.Background(), "follow-up", nil, MessageOptions{Correlation: w.row.Correlation}, h, func(e Event) {
		if e.Type != "task.queued" {
			return
		}
		h.mu.Lock()
		j.mu.Lock()
		delta := j.snapshot.Options.MaxValidationBytes - j.snapshot.ValidationReserved - j.snapshot.ValidationUsed
		j.snapshot.ValidationUsed += delta
		j.mu.Unlock()
		// The controller has irreversibly accepted this real task. Only this
		// claim's previously reserved acceptance allowance remains available.
		queuedErr = h.limits.queuedLocked(c, e.TaskID)
		j.mu.Lock()
		j.snapshot.ValidationUsed -= delta
		j.mu.Unlock()
		h.mu.Unlock()
	})
	journalError(t, err, nil)
	journalError(t, queuedErr, nil)
	state := checkpointLifetimeExact(t, h)
	journalFailIf(t, state.Accepted != 2 || state.Reserved != 0 || state.Work[0].Attempts[1].TaskID == "", "accepted count missing", state)
	finish()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result, err := task.Wait(ctx)
	journalError(t, err, nil)
	h.mu.Lock()
	err = h.limits.settledLocked(c, result.TaskID)
	h.mu.Unlock()
	journalError(t, err, nil)
	collabReceive(t, h.Outcomes())
	close(f.work)
	collabDone(t, h.Done())
	journalFailIf(t, h.limits.checkpoint.failed.Load(), "acceptance exhausted protected observation")
	checkpointPipelineDocument(t, h)
}

func TestCheckpointCapacityLaterAdmissionsKeepEarlierReceipt(t *testing.T) {
	t.Parallel()
	otherBridge := mustBridge(t, CollaborationPeerOperation(), CollaborationCoordinatorOperation(), CollaborationWorkOperation())
	entered, returned := make(chan struct{}, 1), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(returned) }) }
	defer finish()
	f := newExecutionLimitFixtureTimeout(t, time.Minute, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		if r.Prompt == "held" {
			entered <- struct{}{}
			<-returned
		}
		return Response{Accounting: testAccounting()}, nil
	}), func(_ *CollaborationOptions, o *Options) {
		o.Concurrency = 2
		cfg := o.Agents["worker"]
		cfg.Tools = []Tool{otherBridge.Tool()}
		o.Agents["other"] = cfg
	}, false, &CheckpointJournalOptions{})
	a, err := f.team.Start(context.Background(), "other")
	journalError(t, err, nil)
	journalError(t, otherBridge.Bind(f.h, "other", a), nil)
	journalError(t, f.h.Attach("other", a), nil)
	f.work <- Work{ID: "earlier", Assignee: "worker", Goal: "held"}
	journalFailIf(t, !collabReceive(t, f.h.Admissions()).Admitted, "held work rejected")
	collabReceive(t, entered)
	for i := 0; i < 48; i++ {
		f.work <- Work{ID: fmt.Sprintf("later-%02d", i), Assignee: "other", Goal: "done"}
		journalFailIf(t, !collabReceive(t, f.h.Admissions()).Admitted, "later work rejected", i)
		outcome := collabReceive(t, f.h.Outcomes())
		journalError(t, outcome.Outcome.Err, nil)
	}
	finish()
	journalError(t, collabReceive(t, f.h.Outcomes()).Outcome.Err, nil)
	close(f.work)
	collabDone(t, f.h.Done())
	journalError(t, f.h.Err(), nil)
	state := checkpointLifetimeExact(t, f.h)
	last := nativeLast(t, f.h)
	journalFailIf(t, state.Accepted != 49 || state.InFlight != 0 || last.Incomplete || last.Physical.WorkID != "earlier" || !last.Physical.Settled || len(f.team.Ledger().Entries()) != 49, "later admissions consumed earlier receipt", last)
	checkpointPipelineDocument(t, f.h)
}

func TestCheckpointCapacityEveryBoundPreservesAcceptedCompletion(t *testing.T) {
	t.Parallel()
	for _, bound := range []string{"entries", "bytes", "history", "reservations", "record_history", "validation"} {
		t.Run(bound, func(t *testing.T) {
			entered, finish, backend := ownerBlockedBackend(nil)
			defer finish()
			f := newExecutionLimitFixture(t, backend, nil, false, &CheckpointJournalOptions{})
			journalFailIf(t, !f.admit(t, "earlier").Admitted, "earlier work rejected")
			collabReceive(t, entered)
			h, j := f.h, f.h.journal
			h.mu.Lock()
			original := h.limits.snapshotLocked()
			j.mu.Lock()
			options, used, validation := j.snapshot.Options, j.snapshot.Used, j.snapshot.ValidationUsed
			// Inject other owners' normal usage without touching this task's
			// already held slots. Restore that synthetic usage before replay.
			switch bound {
			case "entries":
				j.snapshot.Used.Entries = options.MaxEntries - j.snapshot.Reserved.Entries
			case "bytes":
				j.snapshot.Used.Bytes = options.MaxBytes - j.snapshot.Reserved.Bytes
			case "history":
				j.snapshot.Used.History = options.MaxHistory - j.snapshot.Reserved.History
			case "reservations":
				j.snapshot.Options.MaxReservations = uint64(len(j.reservations))
			case "record_history":
				var version uint64
				for _, r := range j.rows {
					version = max(version, r.Version)
				}
				j.snapshot.Options.MaxRecordHistory = version + j.terminalHistory
			case "validation":
				j.snapshot.ValidationUsed = options.MaxValidationBytes - j.snapshot.ValidationReserved
			}
			injected := checkpointBudgetSubtract(j.snapshot.Used, used)
			validationDelta := j.snapshot.ValidationUsed - validation
			before := j.snapshot
			next := j.next
			j.mu.Unlock()
			h.mu.Unlock()
			for range 3 {
				receipt := f.admit(t, "rejected")
				journalFailIf(t, receipt.Admitted, "overflow admitted", bound)
				journalError(t, receipt.Err, ErrCheckpointLimit)
			}
			h.mu.Lock()
			countAfter := h.limits.snapshotLocked()
			j.mu.Lock()
			after, nextAfter := j.snapshot, j.next
			j.mu.Unlock()
			h.mu.Unlock()
			journalFailIf(t, !reflect.DeepEqual(original, countAfter), "provisional count owner leaked")
			journalFailIf(t, before.Position != after.Position || before.Used != after.Used || before.Reserved != after.Reserved || before.ValidationUsed != after.ValidationUsed || before.ValidationReserved != after.ValidationReserved || next != nextAfter, "rejected admission leaked capacity")
			finish()
			outcome := collabReceive(t, h.Outcomes())
			close(f.work)
			collabDone(t, h.Done())
			last := nativeLast(t, h)
			journalFailIf(t, last.Phase != "waited" || !last.Physical.Returned || !last.Physical.Settled || !last.Physical.Invoked, "lost older physical completion", last)
			journalFailIf(t, last.Outcome == nil || last.Outcome.TaskID != outcome.Outcome.Result.TaskID || last.Outcome.AgentID != outcome.Outcome.Result.AgentID, "lost terminal outcome", last.Outcome, outcome)
			state := checkpointLifetimeExact(t, h)
			journalFailIf(t, state.InFlight != 0 || state.Reserved != 0 || state.Work[0].Attempts[0].State != "settled" || !state.Work[0].Retired || h.limits.checkpoint.failed.Load(), "lost protected count completion", state)
			j.mu.Lock()
			j.snapshot.Used = checkpointBudgetSubtract(j.snapshot.Used, injected)
			j.snapshot.ValidationUsed -= validationDelta
			j.snapshot.Options = options
			reserved, held := j.snapshot.Reserved, j.snapshot.ValidationReserved
			j.mu.Unlock()
			journalFailIf(t, reserved != (checkpointJournalBudget{}) || held != 0, "accepted terminal slots leaked", reserved, held)
			if !last.Incomplete && bound != "bytes" {
				checkpointPipelineDocument(t, h)
			}
		})
	}
}

func TestCheckpointCapacityRecordBytesRejectsThenRecovers(t *testing.T) {
	t.Parallel()
	input := make(chan Work, 1)
	h, _, _ := ownerJournalFixture(t, CollaborationOptions{Work: input}, &CheckpointJournalOptions{MaxRecordBytes: 8192, Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"work_messages"}}}}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		return Response{Accounting: testAccounting()}, nil
	}))
	before, _, _ := runtimeJournalState(t, h)
	input <- Work{ID: "too-large", Assignee: "p", Goal: strings.Repeat("x", 6000)}
	receipt := collabReceive(t, h.Admissions())
	journalFailIf(t, receipt.Admitted, "oversized eventual receipt accepted")
	journalError(t, receipt.Err, ErrCheckpointLimit)
	after, _, _ := runtimeJournalState(t, h)
	journalFailIf(t, !reflect.DeepEqual(before, after), "oversized admission consumed capacity")
	input <- Work{ID: "recovered", Assignee: "p", Goal: "small"}
	journalFailIf(t, !collabReceive(t, h.Admissions()).Admitted, "rejected admission prevented recovery")
	collabReceive(t, h.Outcomes())
	close(input)
	collabDone(t, h.Done())
	checkpointPipelineDocument(t, h)
}
