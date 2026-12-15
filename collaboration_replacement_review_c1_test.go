package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// This fixture deliberately leaves Delivery/Limits/WorkOwnership unset unless
// the individual regression requests one. EnableReplacements must preserve that
// original immediate-submission contract while tracking real accepted owners.
func replacementReviewLegacy(t *testing.T, o CollaborationOptions, backend Backend, prebound bool, extra ...CollaborationOperation) (*replacementLiveMoneyFixture, chan collaborationToolSession) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	f := &replacementLiveMoneyFixture{ctx: ctx, cancel: cancel, input: make(chan Work, 8), control: make(chan CollaborationControl, 8)}
	o.Work = f.input
	o.Control = f.control
	o.EventCapacity = 2048
	var err error
	f.h, err = NewCollaboration(ctx, o)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = f.h.Close()
		if f.team != nil {
			_ = f.team.Close()
		}
	})
	sessions := make(chan collaborationToolSession, 8)
	if backend == nil {
		backend = toolSessionBackend(sessions)
	}
	operations := append(RoomOperations(), extra...)
	bridge := mustBridge(t, operations...)
	tools := []Tool{bridge.Tool()}
	if prebound {
		tools, err = f.h.Tools("a", operations...)
		if err != nil {
			t.Fatal(err)
		}
	}
	f.team, err = New(Options{Backend: backend, Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: tools}}})
	if err != nil {
		t.Fatal(err)
	}
	f.old, err = f.team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	f.candidate, err = f.team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	if !prebound {
		if err = bridge.Bind(f.h, "a", f.old); err != nil {
			t.Fatal(err)
		}
		if err = bridge.Bind(f.h, "a", f.candidate); err != nil {
			t.Fatal(err)
		}
	}
	if err = f.h.Attach("a", f.old); err != nil {
		t.Fatal(err)
	}
	return f, sessions
}
func replacementReviewEnable(t *testing.T, f *replacementLiveMoneyFixture) {
	t.Helper()
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return f.candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
}

func TestReplacementReviewNoCoordinatorGenuineTool(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f, sessions := replacementReviewLegacy(t, CollaborationOptions{}, nil, prebound)
			f.admit(t, "no-coordinator")
			native := collabReceive(t, sessions)
			if _, err := assignedTool(t, native, "replace", map[string]any{"key": "unsupported", "profile": "chosen", "reason": "request"}); !errors.Is(err, ErrUnsupportedFeature) {
				t.Fatal(err)
			}
			// The failing protocol call must release both callback ownership and h.mu.
			if len(f.h.Snapshot().Replacements) != 0 || f.h.Err() != nil {
				t.Fatal(f.h.Snapshot())
			}
			finishPeerSession(native)
			if out := collabReceive(t, f.h.Outcomes()); out.Outcome.Err != nil {
				t.Fatal(out)
			}
		})
	}
}

func TestReplacementReviewDefaultAcceptedLegacyIdentity(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			queued := make(chan Event, 2)
			entered := make(chan Request, 1)
			release := make(chan struct{})
			var once sync.Once
			var calls atomic.Int32
			f, _ := replacementReviewLegacy(t, CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}}, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
				calls.Add(1)
				entered <- r
				<-release
				return budgetReported(1), nil
			}), prebound)
			f.team.onEvent = func(e Event) {
				if e.Type == "task.queued" {
					queued <- e
				}
			}
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			replacementReviewEnable(t, f)
			if f.h.deliveryConfigured || f.h.limits != nil || f.h.liveness != nil {
				t.Fatal("replacement opted into an unrelated scheduling feature")
			}
			f.admit(t, "running")
			first := collabReceive(t, queued)
			original := collabReceive(t, entered)
			f.admit(t, "queued")
			second := collabReceive(t, queued) // Immediate path accepts FIFO queued work while first native is held.
			if first.TaskID != original.TaskID || second.TaskID == first.TaskID || f.old.Status().Queued != 1 {
				t.Fatal(first, second, f.old.Status())
			}
			f.h.mu.Lock()
			for _, id := range []string{"running", "queued"} {
				w := f.h.byID[id]
				a := w.legacyOwner
				if len(a.intents) != 1 || a.intents[0].guard == nil || a.intents[0].guard.authorization().Load() != 1 || a.row.TaskID == "" {
					f.h.mu.Unlock()
					t.Fatal("accepted owner/guard missing", id)
				}
			}
			f.h.mu.Unlock()
			f.replace(t)
			snap := f.h.Snapshot()
			if snap.Delivery.Configured || len(snap.WorkOwnership.Fences) != 2 {
				t.Fatal(snap)
			}
			for _, fence := range snap.WorkOwnership.Fences {
				expected := first.TaskID
				if fence.WorkID == "queued" {
					expected = second.TaskID
				}
				if fence.Reconciled || fence.Outcome == "not_started" || (fence.WorkID == "running" && fence.PhysicalSettled) || !reflect.DeepEqual(fence.TaskIDs, []string{expected}) || fence.AgentID != f.old.c.id {
					t.Fatal(fence)
				}
			}
			if len(f.candidate.Results()) != 0 || calls.Load() != 1 {
				t.Fatal("transfer replayed accepted queued work")
			}
			once.Do(func() { close(release) })
			rows := map[string]WorkOutcome{}
			for i := 0; i < 2; i++ {
				out := collabReceive(t, f.h.Outcomes())
				rows[out.WorkID] = out
			}
			f.assertOriginal(t, rows["running"], original, 1)
			if rows["queued"].Outcome.Result.TaskID != second.TaskID || rows["queued"].AgentID != f.old.c.id {
				t.Fatal(rows)
			}
			collabEventually(t, func() bool {
				for _, v := range f.h.Snapshot().WorkOwnership.Fences {
					if !v.PhysicalSettled {
						return false
					}
				}
				return true
			})
			if len(f.team.Ledger().Entries()) != 2 || len(f.candidate.Results()) != 0 {
				t.Fatal("old accepted accounting was reset")
			}
		})
	}
}

func TestReplacementReviewLegacyReconciliationDeadlineAndPhysicalOwner(t *testing.T) {
	t.Parallel()

	for _, expire := range []bool{false, true} {
		t.Run(fmt.Sprint(expire), func(t *testing.T) {
			t.Parallel()

			release := make(chan struct{})
			var once sync.Once
			entered := make(chan Request, 1)
			var f *replacementLiveMoneyFixture
			timeout := 5 * time.Second
			if expire {
				timeout = 250 * time.Millisecond
			}
			o := CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}, WorkTimeout: timeout, WorkOwnership: &WorkOwnershipOptions{ValidationTimeout: time.Second}}
			var validated atomic.Bool
			o.WorkOwnership.Validate = func(ctx context.Context, tx WorkTransaction, _ WorkOwnershipSnapshot) error {
				validated.Store(true)
				f.h.mu.Lock()
				deadline := f.h.ownership.pending[tx.ID].deadline
				workDeadline, _ := f.h.byID["legacy"].context.Deadline()
				f.h.mu.Unlock()
				if expire && !deadline.Equal(workDeadline) {
					return errors.New("validator lost original legacy deadline")
				}
				if expire {
					<-ctx.Done()
					return context.Cause(ctx)
				}
				return nil
			}
			f, _ = replacementReviewLegacy(t, o, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
				entered <- r
				<-release
				return budgetReported(1), nil
			}), true)
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			replacementReviewEnable(t, f)
			f.admit(t, "legacy")
			original := collabReceive(t, entered)
			f.replace(t)
			snap := f.h.Snapshot()
			fence := snap.WorkOwnership.Fences[0]
			f.h.mu.Lock()
			revision := workOwnershipVersion(f.h.byID["legacy"])
			f.h.mu.Unlock()
			tx := WorkTransaction{ID: "legacy-disposition", Revision: snap.WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: "legacy", FenceID: fence.ID, Revision: revision, FenceRevision: fence.Revision, Outcome: "abandoned", Reason: "host explicitly abandons semantic continuation; native remains held"}}}
			result, err := f.h.ApplyWorkTransaction(f.ctx, tx)
			if !validated.Load() {
				t.Fatal("host validator bypassed")
			}
			if expire {
				if !errors.Is(err, context.DeadlineExceeded) || result.Applied {
					t.Fatal(result, err)
				}
			} else if err != nil || !result.Applied {
				t.Fatal(result, err)
			}
			current := f.h.Snapshot().WorkOwnership.Fences[0]
			if current.PhysicalSettled || current.Reconciled == expire || !reflect.DeepEqual(current.TaskIDs, []string{original.TaskID}) {
				t.Fatal(current)
			}
			once.Do(func() { close(release) })
			out := collabReceive(t, f.h.Outcomes())
			f.assertOriginal(t, out, original, 1)
			collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
		})
	}
}

func TestReplacementReviewCoordinatorEnvelopeBound(t *testing.T) {
	t.Parallel()

	for _, limit := range []int{1024, 8192} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			t.Parallel()

			f, _ := replacementReviewLegacy(t, CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{MaxBytes: limit}}, nil, true)
			var calls atomic.Int32
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { calls.Add(1); return f.candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			req := replacementRequest(t, f.h, "envelope")
			req.Material.Summary = strings.Repeat("x", 2048)
			rec, err := f.h.RequestReplacement(f.ctx, req)
			if limit == 1024 {
				if !errors.Is(err, ErrCollaborationOverflow) || !errors.Is(f.h.Err(), ErrCollaborationOverflow) || calls.Load() != 0 || len(f.h.ReplacementSnapshot()) != 0 {
					t.Fatal(rec, err, f.h.Err())
				}
				select {
				case out := <-f.h.CoordinatorRequests():
					if out.ID != "" {
						t.Fatal("oversized output escaped", out)
					}
				default:
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				out := collabReceive(t, f.h.CoordinatorRequests())
				data, _ := json.Marshal(out)
				if len(data) > limit || out.Replacement == nil || out.Replacement.Request.Material.Summary != req.Material.Summary || out.ID != rec.Preparation.RequestID || calls.Load() != 0 {
					t.Fatal(len(data), out)
				}
			}
		})
	}
}

func TestReplacementReviewLegacyReminderUsesOutcomeContract(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, time.Now())
	f, sessions := replacementReviewLegacy(t, CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: clock}, WorkLiveness: livenessOptions(clock)}, nil, true)
	replacementReviewEnable(t, f)
	f.admit(t, "legacy-reminder")
	initial := collabReceive(t, sessions)
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool { return len(s.WorkLiveness) > 0 && s.WorkLiveness[0].Armed })
	if err := clock.Advance(100 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	f.h.mu.Lock()
	f.h.advanceLivenessLocked()
	f.h.advanceDeliveryLocked()
	f.h.mu.Unlock()
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool { return len(s.WorkLiveness[0].Pings) > 0 })
	f.h.mu.Lock()
	var prompt string
	if p := f.h.liveness.rows[0].logical; p != nil {
		prompt = f.h.liveness.pingPromptLocked(p)
	}
	f.h.mu.Unlock()
	if !strings.Contains(prompt, "Legacy work ends at its original native outcome") || strings.Contains(prompt, "fixed work operation") {
		t.Fatal(prompt)
	}
	if _, err := assignedTool(t, initial, "work", map[string]any{"action": "inspect", "assignmentId": "legacy-has-no-fixed-assignment", "epoch": 1}); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal("legacy work acquired fixed-work authority", err)
	}
	finishPeerSession(initial)
	collabReceive(t, f.h.Outcomes())
}

func TestReplacementReviewGlobalPendingDecisionIdentity(t *testing.T) {
	t.Parallel()

	for _, variant := range []string{"replacement-replace", "replacement-reject", "replacement-state", "state-replacement"} {
		t.Run(variant, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}, 2), make(chan struct{})
			var once sync.Once
			f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Peers = &PeerOptions{}
				o.Coordinator = &CoordinatorOptions{MaxDecisions: 1, ValidateGrants: func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
					entered <- struct{}{}
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}}
			})
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			candidate := replacementCandidate(t, f, "a", false)
			var factories atomic.Int32
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(ctx context.Context, _ ReplacementPreparation) (*Agent, error) {
				factories.Add(1)
				entered <- struct{}{}
				select {
				case <-release:
					return candidate, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			var state CoordinatorRequest
			if strings.Contains(variant, "state") {
				sessions := f.start(t, "decision-owner", false)
				effects := CoordinatorEffects{Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}}
				if _, err := coordinateCall(t, sessions["a"], map[string]any{"action": "state", "key": "pending-state", "effects": effects}); err != nil {
					t.Fatal(err)
				}
				state = collabReceive(t, f.h.CoordinatorRequests())
			}
			request := replacementRequest(t, f.h, "first-replacement")
			if _, err := f.h.RequestReplacement(context.Background(), request); err != nil {
				t.Fatal(err)
			}
			first := collabReceive(t, f.h.CoordinatorRequests())
			var second CoordinatorRequest
			if strings.HasPrefix(variant, "replacement-") && !strings.HasSuffix(variant, "state") {
				other, err := f.h.ReplacementView("b")
				if err != nil {
					t.Fatal(err)
				}
				other.ID, other.Profile, other.Reason = "second-replacement", "host-profile", "another source"
				if _, err := f.h.RequestReplacement(context.Background(), other); err != nil {
					t.Fatal(err)
				}
				second = collabReceive(t, f.h.CoordinatorRequests())
			} else {
				second = state
			}
			pending := coordinatorDecisionFor(first, "globally-owned", "replace")
			conflictKind := "replace"
			if variant == "replacement-reject" {
				conflictKind = "reject"
			}
			if variant == "replacement-state" {
				conflictKind = "update"
			}
			if variant == "state-replacement" {
				pending = coordinatorDecisionFor(state, "globally-owned", "update")
				second = first
			}
			effects := CoordinatorEffects{Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}}
			if pending.Kind == "update" {
				pending.Effects = effects
			}
			f.h.coordinatorDecision(pending)
			waitOwnershipSignal(t, entered)
			f.h.coordinatorDecision(pending)
			if f.h.Err() != nil {
				t.Fatal("exact retry stopped coordinator", f.h.Err())
			}
			conflict := coordinatorDecisionFor(second, pending.ID, conflictKind)
			if conflictKind == "update" {
				conflict.Effects = effects
			}
			f.h.coordinatorDecision(conflict)
			if !errors.Is(f.h.Err(), ErrPeerConflict) {
				t.Fatal("global pending identity lost", f.h.Err())
			}
			f.h.mu.Lock()
			workers := f.h.coordinator.workers
			inFlight := len(f.h.coordinator.inFlight)
			f.h.mu.Unlock()
			if workers > 1 || inFlight > 1 || factories.Load() > 1 {
				t.Fatal("conflict admitted another callback", workers, inFlight, factories.Load())
			}
			once.Do(func() { close(release) })
			collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.coordinator.workers == 0 })
			if len(f.h.Snapshot().Coordinator.Decisions) != 1 {
				t.Fatal("conflicting decision consumed history", f.h.Snapshot().Coordinator)
			}
		})
	}
}

func TestReplacementReviewLegacyReconciliationRetainsActualCallback(t *testing.T) {
	t.Parallel()

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var validations atomic.Int32
	op := CollaborationOperation{Name: "held_host_callback", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
		close(entered)
		<-release
		return "actual callback returned", nil
	}}
	f, sessions := replacementReviewLegacy(t, CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { validations.Add(1); return nil }}}, nil, true, op)
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	replacementReviewEnable(t, f)
	f.admit(t, "held-callback")
	native := collabReceive(t, sessions)
	returned := make(chan error, 1)
	go func() { _, err := assignedTool(t, native, op.Name, map[string]any{}); returned <- err }()
	waitOwnershipSignal(t, entered)
	f.replace(t)
	finishPeerSession(native)
	collabReceive(t, f.h.Outcomes())
	snapshot := f.h.Snapshot().WorkOwnership
	fence := snapshot.Fences[0]
	f.h.mu.Lock()
	revision := workOwnershipVersion(f.h.byID["held-callback"])
	f.h.mu.Unlock()
	result, err := f.h.ApplyWorkTransaction(f.ctx, WorkTransaction{ID: "held-callback-disposition", Revision: snapshot.Revision, Reconciliations: []WorkReconciliation{{WorkID: "held-callback", FenceID: fence.ID, Revision: revision, FenceRevision: fence.Revision, Outcome: "abandoned", Reason: "host abandons semantic continuation while actual old callback is still held"}}})
	if err != nil || !result.Applied || validations.Load() != 1 {
		t.Fatal(result, err, validations.Load())
	}
	fence = f.h.Snapshot().WorkOwnership.Fences[0]
	if !fence.Reconciled || fence.PhysicalSettled || !reflect.DeepEqual(fence.TaskIDs, []string{native.request.TaskID}) {
		t.Fatal("host disposition settled physical callback", fence)
	}
	once.Do(func() { close(release) })
	if err := collabReceive(t, returned); err != nil {
		t.Fatal(err)
	}
	collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
}
