package agents

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReplacementOriginAdmissionRejectsTransferredAndABAOldLease(t *testing.T) {
	t.Parallel()

	for _, aba := range []bool{false, true} {
		t.Run(map[bool]string{false: "transferred", true: "ABA"}[aba], func(t *testing.T) {
			t.Parallel()

			f := replacementFixture(t, false)
			candidate := replacementCandidate(t, f, "a", false)
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			admitOwnershipWork(t, f, ownershipWork("origin-work", "a"))
			old := collabReceive(t, f.sessions)
			// Capture the exact capability at the fixed handler's first validation seam.
			f.h.mu.Lock()
			source := f.h.leases["a"]
			assignment := f.h.byID["origin-work"].assigned.assignments[0]
			f.h.mu.Unlock()
			rec, err := f.h.RequestReplacement(context.Background(), replacementRequest(t, f.h, "first"))
			if err != nil {
				t.Fatal(err)
			}
			replacementApprove(t, f.h, rec)
			done := replacementAwait(t, f.h, "first", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !done.Applied {
				t.Fatal(done)
			}
			if aba {
				finishPeerSession(old)
				collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "origin-work").History[0].Outcome != nil })
				f.control <- CollaborationControl{CancelWorkID: "origin-work"}
				collabReceive(t, f.h.AssignedOutcomes())
				if err = f.h.Detach("a"); err != nil {
					t.Fatal(err)
				}
				if err = f.h.Attach("a", source.agent); err != nil {
					t.Fatal(err)
				}
			}
			// Even a mistakenly recaptured *current* alias view cannot turn an old opaque
			// callback into successor authority. The private admission owner checks again.
			view := replacementRequest(t, f.h, "old-callback")
			if aba && view.AgentID != source.agent.c.id {
				t.Fatal("ABA did not restore actual instance identity")
			}
			if _, err = f.h.requestReplacement(context.Background(), view, source, nil, "origin-work"); !errors.Is(err, ErrReplacement) {
				t.Fatal("opaque lease alone must reject", err)
			}
			if _, err = f.h.requestReplacement(context.Background(), view, source, assignment, "origin-work"); !errors.Is(err, ErrReplacement) {
				t.Fatal(err)
			}
			if len(f.h.ReplacementSnapshot()) != 1 {
				t.Fatal("old callback admitted a successor request")
			}
			if _, err = assignedTool(t, old, "replace", map[string]any{"key": "stale", "profile": "chosen", "reason": "old"}); err == nil {
				t.Fatal("stale native callback accepted")
			}
		})
	}
}

func TestReplacementExactLivenessCapacityAndOneOver(t *testing.T) {
	t.Parallel()

	for _, capacity := range []int{1, 2} {
		t.Run(string(rune('0'+capacity)), func(t *testing.T) {
			t.Parallel()

			clock := manualClockForTest(t, time.Now())
			f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Peers = &PeerOptions{}
				o.Coordinator = &CoordinatorOptions{Clock: clock}
				o.WorkLiveness = livenessOptions(clock)
				o.WorkLiveness.MaxRecords = capacity
			})
			candidate := replacementCandidate(t, f, "a", false)
			var calls atomic.Int32
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { calls.Add(1); return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			admitOwnershipWork(t, f, ownershipWork("capacity", "a"))
			collabReceive(t, f.sessions)
			rec, err := f.h.RequestReplacement(context.Background(), replacementRequest(t, f.h, "capacity"))
			if capacity == 1 {
				if !errors.Is(err, ErrWorkLimit) || calls.Load() != 0 || len(f.h.Snapshot().WorkLiveness) != 1 {
					t.Fatal(err, calls.Load())
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			replacementApprove(t, f.h, rec)
			done := replacementAwait(t, f.h, "capacity", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !done.Applied || len(f.h.Snapshot().WorkLiveness) != 2 || calls.Load() != 1 {
				t.Fatal(done, f.h.Snapshot().WorkLiveness)
			}
		})
	}
}

func TestReplacementDecisionRetryAtExactHistoryCapacity(t *testing.T) {
	t.Parallel()

	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{false: "identical", true: "conflict"}[conflict], func(t *testing.T) {
			t.Parallel()

			f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Peers = &PeerOptions{}
				o.Coordinator = &CoordinatorOptions{MaxDecisions: 1}
			})
			candidate := replacementCandidate(t, f, "a", false)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			var calls atomic.Int32
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
				calls.Add(1)
				close(entered)
				<-release
				return candidate, nil
			}, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			rec, err := f.h.RequestReplacement(context.Background(), replacementRequest(t, f.h, "retry"))
			if err != nil {
				t.Fatal(err)
			}
			d := replacementApprove(t, f.h, rec)
			waitOwnershipSignal(t, entered)
			f.h.coordinatorDecision(d)
			if f.h.Err() != nil || calls.Load() != 1 {
				t.Fatal("identical pending retry consumed reserved history", f.h.Err())
			}
			once.Do(func() { close(release) })
			replacementAwait(t, f.h, "retry", func(r ReplacementRecord) bool { return r.FactoryReturned && r.State != "preparing" })
			first := collabReceive(t, f.h.CoordinatorResults())
			if !first.Applied {
				t.Fatal(first)
			}
			if conflict {
				d.Reason = "different payload"
				f.h.coordinatorDecision(d)
				if !errors.Is(f.h.Err(), ErrPeerConflict) {
					t.Fatal(f.h.Err())
				}
				return
			}
			f.h.coordinatorDecision(d)
			retry := collabReceive(t, f.h.CoordinatorResults())
			if !retry.Applied || retry.RequestID != first.RequestID || calls.Load() != 1 || f.h.Err() != nil || len(f.h.Snapshot().Coordinator.Decisions) != 1 {
				t.Fatal(retry, f.h.Err())
			}
		})
	}
}

func TestReplacementLegacyFenceWaitsActualHostCallbackAfterNativeTerminal(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	input := make(chan Work, 1)
	sessions := make(chan collaborationToolSession, 2)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	h, err := NewCollaboration(ctx, CollaborationOptions{Work: input, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	var team *Orchestrator
	t.Cleanup(func() {
		cancel()
		once.Do(func() { close(release) })
		_ = h.Close()
		if team != nil {
			_ = team.Close()
		}
	})
	op := CollaborationOperation{Name: "host_wait", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
		close(entered)
		<-release
		return "actual return", nil
	}}
	tools, err := h.Tools("a", op)
	if err != nil {
		t.Fatal(err)
	}
	team, err = New(Options{Backend: toolSessionBackend(sessions), Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: tools}}})
	if err != nil {
		t.Fatal(err)
	}
	old, err := team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	if err = h.Attach("a", old); err != nil {
		t.Fatal(err)
	}
	if err = h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	input <- Work{ID: "legacy-callback", Assignee: "a", Goal: "old actual work"}
	if a := collabReceive(t, h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	native := collabReceive(t, sessions)
	callback := make(chan error, 1)
	go func() { _, e := assignedTool(t, native, "host_wait", map[string]any{}); callback <- e }()
	waitOwnershipSignal(t, entered)
	rec, err := h.RequestReplacement(context.Background(), replacementRequest(t, h, "callback"))
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, h, rec)
	done := replacementAwait(t, h, "callback", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied {
		t.Fatal(done)
	}
	finishPeerSession(native)
	collabReceive(t, h.Outcomes())
	if h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
		t.Fatal("native terminal falsely settled retained host callback")
	}
	once.Do(func() { close(release) })
	collabReceive(t, callback)
	collabEventually(t, func() bool { return h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
}

type replacementAdmissionContext struct {
	context.Context
	entered, release chan struct{}
	first            atomic.Bool
}

func (c *replacementAdmissionContext) Deadline() (time.Time, bool) {
	if c.first.CompareAndSwap(false, true) {
		close(c.entered)
		<-c.release
	}
	return c.Context.Deadline()
}
func TestReplacementValidatedNativeCallbackCannotRecaptureSuccessor(t *testing.T) {
	t.Parallel()

	f := replacementFixture(t, false)
	candidate := replacementCandidate(t, f, "a", false)
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	admitOwnershipWork(t, f, ownershipWork("paused-origin", "a"))
	old := collabReceive(t, f.sessions)
	// Pause exactly between fixed-handler validation/capture and final admission.
	// The wrapper preserves the SDK context's cancellation and values. Its first
	// Deadline call is outside locks; later host reads remain nonblocking.
	f.h.mu.Lock()
	w := f.h.byID["paused-origin"]
	barrier := &replacementAdmissionContext{Context: w.context, entered: make(chan struct{}), release: make(chan struct{})}
	w.context = barrier
	f.h.mu.Unlock()
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(barrier.release) }) })
	reply := make(chan error, 1)
	go func() {
		_, err := assignedTool(t, old, "replace", map[string]any{"key": "old-paused", "profile": "chosen", "reason": "old validated callback"})
		reply <- err
	}()
	waitOwnershipSignal(t, barrier.entered)
	rec, err := f.h.RequestReplacement(context.Background(), replacementRequest(t, f.h, "host-first"))
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, rec)
	done := replacementAwait(t, f.h, "host-first", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied {
		t.Fatal(done)
	}
	once.Do(func() { close(barrier.release) })
	if err = collabReceive(t, reply); !errors.Is(err, ErrReplacement) {
		t.Fatal(err)
	}
	if len(f.h.ReplacementSnapshot()) != 1 {
		t.Fatal("old validated callback recaptured successor alias")
	}
}
