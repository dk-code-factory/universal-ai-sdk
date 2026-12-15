package agents

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestReplacementRetainsPhysicalLivenessAndOriginalSlotQuota(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, time.Now())
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{Clock: clock}
		o.WorkLiveness = livenessOptions(clock)
		o.WorkLiveness.MaxPings = 1
		o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 4, MaxTotalNativeAttempts: 4}
	})
	candidate := replacementCandidate(t, f, "a", false)
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	_ = admitOwnershipWork(t, f, ownershipWork("ping", "a"))
	initial := collabReceive(t, f.sessions)
	close(initial.finish)
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.AssignedWork[0].Assignments[0].Outcome != nil })
	if err := clock.Advance(100 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	f.h.mu.Lock()
	f.h.advanceLivenessLocked()
	f.h.advanceDeliveryLocked()
	f.h.mu.Unlock()
	ping := collabReceive(t, f.sessions)
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
		return s.WorkLiveness[0].PhysicalOutstanding && s.WorkLiveness[0].Pings[0].Accepted
	})
	request := replacementRequest(t, f.h, "ping-replacement")
	record, err := f.h.RequestReplacement(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, record)
	done := replacementAwait(t, f.h, "ping-replacement", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied {
		t.Fatal(done)
	}
	s := f.h.Snapshot()
	if len(s.WorkLiveness) != 2 || !s.WorkLiveness[0].Retired || !s.WorkLiveness[0].PhysicalOutstanding || s.WorkLiveness[1].Armed || s.WorkLiveness[1].Epoch != 2 || s.WorkLiveness[0].Deadline != s.WorkLiveness[1].Deadline || s.Limits.Accepted != 2 {
		t.Fatal(s)
	}
	if err := clock.Advance(500 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	f.h.mu.Lock()
	f.h.advanceLivenessLocked()
	f.h.advanceDeliveryLocked()
	f.h.mu.Unlock()
	assertNoOwnershipSession(t, f)
	if f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
		t.Fatal("physical ping forgotten at transfer")
	}
	close(ping.finish)
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.WorkOwnership.Fences[0].PhysicalSettled })
	f.h.mu.Lock()
	newRecord := f.h.liveness.rows[1]
	pings, _, _, physical := f.h.liveness.slotLifetimeLocked(newRecord)
	f.h.mu.Unlock()
	if pings != 1 || physical {
		t.Fatal("slot quota reset or physical occupancy retained after return", pings, physical)
	}
}
func TestReplacementDecisionCloseWaitsActualCallbackAndClosesOnlyOutputs(t *testing.T) {
	t.Parallel()

	decisions := make(chan CoordinatorDecision, 2)
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{Decisions: decisions}
	})
	candidate := replacementCandidate(t, f, "a", false)
	entered, release := make(chan struct{}), make(chan struct{})
	closed, joined := make(chan error, 1), make(chan struct{})
	var releaseOnce sync.Once
	releaseFactory := func() { releaseOnce.Do(func() { close(release) }) }
	closeStarted := false
	t.Cleanup(func() {
		f.cancel()
		releaseFactory()
		closeJoined := !closeStarted
		if closeStarted {
			select {
			case <-joined:
				closeJoined = true
			case <-time.After(3 * time.Second):
				t.Error("Close caller did not join during cleanup")
			}
		}
		select {
		case <-f.h.Done():
		case <-time.After(3 * time.Second):
			t.Error("actual replacement writer did not join during cleanup")
			return
		}
		if !closeJoined {
			return
		}
		select {
		case <-entered:
			rows := f.h.ReplacementSnapshot()
			if len(rows) != 1 || !rows[0].FactoryReturned {
				t.Error("cleanup did not observe actual factory return", rows)
			} else {
				t.Log("cleanup joined actual factory writer and Close caller")
			}
		default:
		}
	})
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(ctx context.Context, _ ReplacementPreparation) (*Agent, error) {
		close(entered)
		<-ctx.Done()
		<-release
		return candidate, nil
	}, Validate: func(context.Context, ReplacementCandidate) error {
		t.Error("closed approval input validated candidate")
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	req := replacementRequest(t, f.h, "close-input")
	_, err := f.h.RequestReplacement(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	q := collabReceive(t, f.h.CoordinatorRequests())
	decisions <- coordinatorDecisionFor(q, "start", "replace")
	waitOwnershipSignal(t, entered)
	close(decisions)
	cancelled := replacementAwait(t, f.h, "close-input", func(r ReplacementRecord) bool { return r.State == "cancelled" })
	if cancelled.FactoryReturned || f.h.Snapshot().Closed {
		t.Fatal("factory or collaboration stopped before Close stimulus", cancelled)
	}
	closeStarted = true
	go replacementLifecycleClose(f.h, closed, joined)
	// A started goroutine is insufficient: observe this exact Close call blocked
	// at its Done receive after it has changed the public shutdown state.
	replacementAwaitCloseWait(t, f.h, closed)
	held := f.h.Snapshot()
	if !held.Closed || held.Done || len(held.Replacements) != 1 || held.Replacements[0].FactoryReturned {
		t.Fatal("shutdown did not retain the actual held factory", held)
	}
	select {
	case <-f.h.Done():
		t.Fatal("Done closed while actual factory remained held")
	case err := <-closed:
		t.Fatal("Close returned while actual factory remained held", err)
	default:
	}
	// These outputs are empty until the held worker returns, so the probes do
	// not consume output. Keep the final publications abandoned until Close joins.
	select {
	case _, ok := <-f.h.CoordinatorRequests():
		t.Fatal("request output was ready before factory return", ok)
	default:
	}
	select {
	case _, ok := <-f.h.CoordinatorResults():
		t.Fatal("result output was ready before factory return", ok)
	default:
	}
	t.Log("actual Close blocked; shutdown=true factory_returned=false Done/open outputs/open")
	releaseFactory()
	// This SDK field is written by prepareReplacement only after Factory returns.
	returned := replacementAwait(t, f.h, "close-input", func(r ReplacementRecord) bool { return r.FactoryReturned })
	if returned.Applied || returned.State != "cancelled" {
		t.Fatal(returned)
	}
	waitOwnershipSignal(t, f.h.Done())
	if err := collabReceive(t, closed); err != nil {
		t.Fatal(err)
	}
	waitOwnershipSignal(t, joined)
	t.Log("actual factory_returned=true; Done/Close joined before output drains")
	if candidate.c.closed || f.agents[0].c.closed {
		t.Fatal("borrowed agent closed")
	}
	recovered, _ := f.h.ReplacementAgent("close-input")
	if recovered != candidate {
		t.Fatal("late candidate lost")
	}
	// Outputs can be abandoned throughout shutdown and still close after writers.
	replacementDrainOutput(t, f.h.CoordinatorRequests())
	replacementDrainOutput(t, f.h.CoordinatorResults())
	// Caller-owned work/control inputs remain writable, independently of SDK Done.
	select {
	case f.input <- ownershipWork("unused", "a"):
	default:
		t.Fatal("caller work channel changed")
	}
	select {
	case f.control <- CollaborationControl{CancelWorkID: "unused"}:
	default:
		t.Fatal("caller control channel changed")
	}
}

// Keep a unique frame for observing this caller, without goroutine-ID matching.
//
//go:noinline
func replacementLifecycleClose(h *Collaboration, result chan<- error, joined chan<- struct{}) {
	defer close(joined)
	result <- h.Close()
}

func replacementAwaitCloseWait(t *testing.T, h *Collaboration, result <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	buffer := make([]byte, 64<<10)
	for {
		select {
		case err := <-result:
			t.Fatal("Close returned while actual factory remained held", err)
		case <-h.Done():
			t.Fatal("Done closed while actual factory remained held")
		case <-ctx.Done():
			t.Fatal("Close did not enter its actual Done wait", ctx.Err())
		default:
		}
		n := runtime.Stack(buffer, true)
		if n == len(buffer) {
			if len(buffer) >= 8<<20 {
				t.Fatal("goroutine observation exceeded local bound")
			}
			buffer = make([]byte, 2*len(buffer))
			continue
		}
		for _, stack := range strings.Split(string(buffer[:n]), "\n\n") {
			if strings.Contains(stack, "[chan receive") && strings.Contains(stack, ".(*Collaboration).Close(") && strings.Contains(stack, ".replacementLifecycleClose(") && h.Snapshot().Closed {
				t.Logf("observed actual Close wait while factory held:\n%s", stack)
				return
			}
		}
		runtime.Gosched()
	}
}
func TestReplacementTimeoutBeforeApprovalCreatesNoCandidate(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{Clock: clock}
	})
	calls := 0
	if err := f.h.EnableReplacements(ReplacementOptions{Timeout: time.Second, Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { calls++; return nil, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	request := replacementRequest(t, f.h, "expired")
	record, err := f.h.RequestReplacement(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	replacementAwait(t, f.h, "expired", func(r ReplacementRecord) bool { return r.State == "expired" })
	replacementApprove(t, f.h, record)
	r := collabReceive(t, f.h.CoordinatorResults())
	if r.Applied || calls != 0 {
		t.Fatal(r, calls)
	}
}
func TestReplacementCancellationAfterCommitTargetsOriginalAndSuccessorWork(t *testing.T) {
	t.Parallel()

	f := replacementFixture(t, false)
	a := replacementCandidate(t, f, "a", false)
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return a, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	_ = admitOwnershipWork(t, f, ownershipWork("stable", "a"))
	old := collabReceive(t, f.sessions)
	request := replacementRequest(t, f.h, "cancel-work")
	record, err := f.h.RequestReplacement(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, record)
	r := replacementAwait(t, f.h, "cancel-work", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !r.Applied {
		t.Fatal(r)
	}
	f.control <- CollaborationControl{CancelWorkID: "stable"}
	select {
	case <-old.ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("retired exact task was not cancelled")
	}
	outcome := collabReceive(t, f.h.AssignedOutcomes())
	if outcome.Work.Status != WorkCancelled {
		t.Fatal(outcome)
	}
	snap := f.h.Snapshot()
	if snap.AssignedWork[0].Status != WorkCancelled || snap.AssignedWork[0].Assignments[0].AgentID != a.c.id || !snap.WorkOwnership.Fences[0].PhysicalSettled {
		t.Fatal(snap)
	}
	if _, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "reopen", Revision: snap.WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(snap.AssignedWork[0], "continue", "a")}}); !errors.Is(err, ErrWorkOwnership) {
		t.Fatal(err)
	}
}

func TestReplacementMalformedAndStaleApprovalNeverInvokesFactory(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"missing_id", "stale", "wrong_proposal", "wrong_work", "effects"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := replacementFixture(t, false)
			calls := 0
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { calls++; return nil, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			request := replacementRequest(t, f.h, "approval")
			_, err := f.h.RequestReplacement(context.Background(), request)
			if err != nil {
				t.Fatal(err)
			}
			q := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(q, "decision", "replace")
			switch mode {
			case "missing_id":
				d.ID = ""
			case "stale":
				if err = f.h.InvalidateCoordinatorPolicy(); err != nil {
					t.Fatal(err)
				}
			case "wrong_proposal":
				d.ProposalID = "different"
			case "wrong_work":
				d.WorkID = "forged"
			case "effects":
				d.Effects.Metadata = []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"hidden": "effect"}}}
			}
			f.h.coordinatorDecision(d)
			result := collabReceive(t, f.h.CoordinatorResults())
			if result.Applied || result.Err == nil || calls != 0 {
				t.Fatal(result, calls)
			}
		})
	}
}
func TestReplacementExpiryRetainsActualFactoryOccupancy(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, time.Now())
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{Clock: clock}
		o.Limits = &CollaborationLimits{Clock: clock}
	})
	candidate := replacementCandidate(t, f, "a", false)
	entered, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	if err := f.h.EnableReplacements(ReplacementOptions{Timeout: time.Second, MaxWorkers: 1, Factory: func(ctx context.Context, _ ReplacementPreparation) (*Agent, error) {
		close(entered)
		<-ctx.Done()
		<-release
		return candidate, nil
	}, Validate: func(context.Context, ReplacementCandidate) error { t.Error("expired candidate validated"); return nil }}); err != nil {
		t.Fatal(err)
	}
	request := replacementRequest(t, f.h, "expiry")
	record, err := f.h.RequestReplacement(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, record)
	waitOwnershipSignal(t, entered)
	if err = clock.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	replacementAwait(t, f.h, "expiry", func(r ReplacementRecord) bool { return r.State == "expired" })
	f.h.mu.Lock()
	workers := f.h.coordinator.workers
	f.h.mu.Unlock()
	if workers != 1 {
		t.Fatal("expiry released real callback occupancy", workers)
	}
	other, e := f.h.ReplacementView("b")
	if e != nil {
		t.Fatal(e)
	}
	other.ID = "blocked-worker"
	other.Profile = "chosen"
	other.Reason = "global worker bound"
	record, e = f.h.RequestReplacement(context.Background(), other)
	if e != nil {
		t.Fatal(e)
	}
	replacementApprove(t, f.h, record)
	result := collabReceive(t, f.h.CoordinatorResults())
	if result.Applied || !errors.Is(result.Err, ErrWorkLimit) {
		t.Fatal(result)
	}
	close(release)
	replacementAwait(t, f.h, "expiry", func(r ReplacementRecord) bool { return r.FactoryReturned })
	recovered, _ := f.h.ReplacementAgent("expiry")
	if recovered != candidate || candidate.c.closed {
		t.Fatal("late expired candidate lost")
	}
}
func TestReplacementOutputOverflowRetainsTerminalRecovery(t *testing.T) {
	t.Parallel()

	input := make(chan AssignedWork, 1)
	control := make(chan CollaborationControl, 1)
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.AssignedWork.Work = input
		o.Control = control
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{RequestCapacity: 1, ResultCapacity: 1}
	})
	calls := 0
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { calls++; return nil, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	first := replacementRequest(t, f.h, "overflow-one")
	if _, err := f.h.RequestReplacement(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	second, err := f.h.ReplacementView("b")
	if err != nil {
		t.Fatal(err)
	}
	second.ID = "overflow-two"
	second.Profile = "candidate"
	second.Reason = "bounded output"
	if _, err = f.h.RequestReplacement(context.Background(), second); !errors.Is(err, ErrCollaborationOverflow) {
		t.Fatal(err)
	}
	waitOwnershipSignal(t, f.h.Done())
	s := f.h.Snapshot()
	if !errors.Is(s.Err, ErrCollaborationOverflow) || len(s.Replacements) != 2 || calls != 0 || s.Replacements[0].State != "cancelled" || s.Replacements[1].State != "rejected" {
		t.Fatal(s.Replacements, s.Err, calls)
	}
	replacementDrainOutput(t, f.h.CoordinatorRequests())
	replacementDrainOutput(t, f.h.CoordinatorResults())
	input <- ownershipWork("still-owned", "a")
	control <- CollaborationControl{CancelWorkID: "still-owned"}
}

// Check output closure with a local bound even if Done/Close falsely advertises
// completion. A leaked channel must fail this test and still run cleanup.
func replacementDrainOutput[T any](t *testing.T, output <-chan T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for {
		select {
		case _, ok := <-output:
			if !ok {
				return
			}
		case <-ctx.Done():
			t.Fatal("replacement output did not close", ctx.Err())
		}
	}
}
