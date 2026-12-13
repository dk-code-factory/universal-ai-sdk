package agents

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestReplacementRetainsPhysicalLivenessAndOriginalSlotQuota(t *testing.T) {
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
	decisions := make(chan CoordinatorDecision, 2)
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{Decisions: decisions}
	})
	candidate := replacementCandidate(t, f, "a", false)
	entered, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var order atomic.Int32
	var factoryReturnedOrder, closeReturnedOrder atomic.Int32
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(ctx context.Context, _ ReplacementPreparation) (*Agent, error) {
		close(entered)
		<-ctx.Done()
		<-release
		factoryReturnedOrder.Store(order.Add(1))
		close(returned)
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
	replacementAwait(t, f.h, "close-input", func(r ReplacementRecord) bool { return r.State == "cancelled" })
	closing, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		close(closing)
		_ = f.h.Close()
		closeReturnedOrder.Store(order.Add(1))
		close(stopped)
	}()
	waitOwnershipSignal(t, closing)
	close(release)
	waitOwnershipSignal(t, returned)
	waitOwnershipSignal(t, stopped)
	if factoryReturnedOrder.Load() == 0 || closeReturnedOrder.Load() <= factoryReturnedOrder.Load() {
		t.Fatal("Close returned before actual factory callback", factoryReturnedOrder.Load(), closeReturnedOrder.Load())
	}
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
func TestReplacementTimeoutBeforeApprovalCreatesNoCandidate(t *testing.T) {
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
	for _, mode := range []string{"missing_id", "stale", "wrong_proposal", "wrong_work", "effects"} {
		t.Run(mode, func(t *testing.T) {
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
