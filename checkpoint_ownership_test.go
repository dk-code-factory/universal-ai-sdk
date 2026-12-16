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

func checkpointEffectFixture(t *testing.T, callback func(context.Context) (string, error)) *assignedFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	f := &assignedFixture{input: make(chan AssignedWork, 8), control: make(chan CollaborationControl, 8), sessions: make(chan collaborationToolSession, 16), cancel: cancel}
	opts := collaborationOptions{Journal: &CheckpointJournalOptions{}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: f.input, StatusPolicy: rejectWorkPolicy}, Control: f.control, EventCapacity: 1024, WorkTimeout: 12 * time.Second, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: newCoordinatorClock(), ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }}, Participants: &ParticipantOptions{}}}
	ownershipOptions(&opts.CollaborationOptions)
	var err error
	f.h, err = newCollaboration(ctx, opts)
	journalError(t, err, nil)
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			_ = f.h.Close()
			if f.team != nil {
				_ = f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("effect cleanup timed out")
		}
	})
	op := scopedTestOperation(t, func(ctx context.Context, _ CollaborationInvocation, _ json.RawMessage) (any, error) {
		return RunCollaborationEffect(ctx, "private-idempotency-sentinel", callback)
	})
	operations := []CollaborationOperation{CollaborationWorkOperation(), CollaborationPeerOperation(), CollaborationCoordinatorOperation(), op}
	configs := map[string]AgentConfig{}
	for _, alias := range []string{"a", "b"} {
		tools, e := f.h.Tools(alias, operations...)
		journalError(t, e, nil)
		configs[alias] = AgentConfig{Provider: Codex, Tools: tools}
	}
	backend := backendFunc(func(nativeContext context.Context, r Request, _ func(Event)) (Response, error) {
		s := collaborationToolSession{nativeContext, r, make(chan struct{})}
		f.sessions <- s
		select {
		case <-s.finish:
		case <-ctx.Done():
		}
		return Response{Text: "private native output", Accounting: testAccounting()}, nil
	})
	f.team, err = New(Options{Backend: backend, Agents: configs, Concurrency: 2, Prices: testPrices()})
	journalError(t, err, nil)
	for _, alias := range []string{"a", "b"} {
		a, e := f.team.Start(ctx, alias)
		journalError(t, e, nil)
		f.agents = append(f.agents, a)
		journalError(t, f.h.Attach(alias, a), nil)
	}
	return f
}
func checkpointEffectCall(s collaborationToolSession) (any, error) {
	for _, tool := range s.request.Agent.Tools {
		if tool.Name == "collaboration_read" {
			return tool.Execute(s.ctx, json.RawMessage(`{}`))
		}
	}
	return nil, errors.New("missing scoped tool")
}
func checkpointEffectDecision(t *testing.T, f *assignedFixture, s collaborationToolSession, key string, effects CoordinatorEffects) {
	t.Helper()
	_, err := assignedTool(t, s, "coordinate", map[string]any{"action": "state", "key": key, "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: s.request.Participant, Values: map[string]string{"status": "request"}}}}})
	journalError(t, err, nil)
	req := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(req, key, "update")
	d.Effects = effects
	f.h.coordinatorDecision(d)
	result := coordinatorResultFor(t, f.h, key)
	if !result.Applied {
		t.Fatal(result)
	}
}
func checkpointEffectGrant(t *testing.T, f *assignedFixture, s collaborationToolSession) {
	t.Helper()
	checkpointEffectDecision(t, f, s, "grant", CoordinatorEffects{Access: []HostAccessRequest{{Participant: s.request.Participant, Operation: "read", Resource: "document:one", Actions: []string{"read"}, ExpiresAt: f.h.coordinator.options.Clock.Now().Add(time.Second)}}})
}
func checkpointEffectRows(t *testing.T, h *Collaboration) ([]checkpointStateRecord, checkpointFenceRecord, checkpointEffectRecord) {
	t.Helper()
	_, rows, _ := runtimeJournalState(t, h)
	var fence checkpointFenceRecord
	var effect checkpointEffectRecord
	for _, row := range rows {
		if row.Fence != nil {
			fence = *row.Fence
		}
		if row.Effect != nil {
			effect = *row.Effect
		}
	}
	return rows, fence, effect
}
func TestCheckpointOwnershipHeldEffectAndHostDisposition(t *testing.T) {
	for _, coordinator := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "coordinator"}[coordinator], func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			var calls atomic.Int32
			f := checkpointEffectFixture(t, func(context.Context) (string, error) {
				calls.Add(1)
				close(entered)
				<-release
				return "unresolved", errors.New("private external sentinel")
			})
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			admitOwnershipWork(t, f, ownershipWork("effect", "a"))
			old := collabReceive(t, f.sessions)
			admitOwnershipWork(t, f, ownershipWork("control", "b"))
			control := collabReceive(t, f.sessions)
			checkpointEffectGrant(t, f, old)
			returned := make(chan error, 1)
			go func() { _, err := checkpointEffectCall(old); returned <- err }()
			select {
			case <-entered:
			case err := <-returned:
				t.Fatal("effect admission", err, f.h.Err())
			case <-time.After(3 * time.Second):
				t.Fatal("effect entry timeout")
			}
			_, _, effect := checkpointEffectRows(t, f.h)
			if effect.Settled || effect.State != "started" || effect.TaskID != old.request.TaskID || effect.OwnershipRevision == 0 {
				t.Fatal(effect)
			}
			before := findOwnershipWork(t, f.h, "effect")
			change := ownershipChange(before, "reassign", "b")
			if coordinator {
				checkpointEffectDecision(t, f, control, "reassign", CoordinatorEffects{Ownership: []WorkOwnershipChange{change}})
			} else {
				applyOwnership(t, f.h, "reassign", change)
			}
			rows, fence, effect := checkpointEffectRows(t, f.h)
			original := f.h.Snapshot().WorkOwnership.Fences[0]
			if fence.PhysicalSettled || fence.Reconciled || fence.OwnerRevision != original.Revision || !slices.Contains(fence.EffectIDs, f.h.Snapshot().WorkOwnership.Effects[0].ID) || fence.Epoch != effect.Epoch || fence.AgentID != old.request.AgentID {
				t.Fatal(fence, effect)
			}
			// Both current and retired assignments are descriptive and have exact IDs.
			epochs := map[uint64]bool{}
			for _, row := range rows {
				if row.Assignment != nil && row.Assignment.WorkID == "effect" {
					epochs[row.Assignment.Epoch] = row.Assignment.Retired
				}
			}
			if !epochs[1] || epochs[2] {
				t.Fatal(epochs)
			}
			w := findOwnershipWork(t, f.h, "effect")
			rec := WorkReconciliation{WorkID: w.WorkID, FenceID: original.ID, Revision: w.Revision, FenceRevision: original.Revision, Outcome: "completed", Reason: "private host reason"}
			if coordinator {
				checkpointEffectDecision(t, f, control, "disposition", CoordinatorEffects{Reconciliations: []WorkReconciliation{rec}})
			} else {
				_, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "disposition", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{rec}})
				journalError(t, err, nil)
			}
			_, fence, effect = checkpointEffectRows(t, f.h)
			if !fence.Reconciled || fence.PhysicalSettled || effect.Settled || fence.OwnerRevision != original.Revision+1 || fence.OwnershipRevision <= effect.OwnershipRevision {
				t.Fatal(fence, effect)
			}
			reconciled := fence
			// Logical work terminal does not fabricate old physical return.
			f.control <- CollaborationControl{CancelWorkID: "effect"}
			collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "effect").Status == WorkCancelled })
			_, semanticFence, semanticEffect := checkpointEffectRows(t, f.h)
			if semanticFence.PhysicalSettled || semanticEffect.Settled {
				t.Fatal("semantic terminal invented physical return")
			}
			once.Do(func() { close(release) })
			if err := collabReceive(t, returned); err == nil {
				t.Fatal("lost external uncertainty")
			}
			_, fence, effect = checkpointEffectRows(t, f.h)
			if !effect.Settled || effect.State != "unresolved" || fence.PhysicalSettled {
				t.Fatal(fence, effect)
			}
			// Even after cancellation the actual old native request is still held.
			close(old.finish)
			collabEventually(t, func() bool { _, v, _ := checkpointEffectRows(t, f.h); return v.PhysicalSettled })
			collabReceive(t, f.h.AssignedOutcomes())
			_, fence, effect = checkpointEffectRows(t, f.h)
			if fence.OwnerRevision != reconciled.OwnerRevision || fence.OwnershipRevision != reconciled.OwnershipRevision || fence.Outcome != "completed" || calls.Load() != 1 {
				t.Fatal(fence, calls.Load())
			}
			raw, _ := json.Marshal(nativeDocument(t, f.h))
			for _, secret := range []string{"private-idempotency-sentinel", "private external sentinel", "private native output", "private host reason"} {
				if bytes.Contains(raw, []byte(secret)) {
					t.Fatal("content-off leak", secret)
				}
			}
			if _, err := f.h.CaptureCheckpoint(context.Background()); !errors.Is(err, ErrCheckpointUnsupported) {
				t.Fatal(err)
			}
			checkpointPipelineDocument(t, f.h)
			f.control <- CollaborationControl{CancelWorkID: "control"}
			close(control.finish)
			collabReceive(t, f.h.AssignedOutcomes())
			close(f.input)
			collabDone(t, f.h.Done())
			if f.h.Err() != nil {
				t.Fatal(f.h.Err())
			}
		})
	}
}
func TestCheckpointOwnershipProtectedEffectReturn(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f := checkpointEffectFixture(t, func(context.Context) (string, error) { close(entered); <-release; return "completed", nil })
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	admitOwnershipWork(t, f, ownershipWork("protected", "a"))
	s := collabReceive(t, f.sessions)
	checkpointEffectGrant(t, f, s)
	done := make(chan error, 1)
	go func() { _, err := checkpointEffectCall(s); done <- err }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("effect admission", err, f.h.Err())
	case <-time.After(3 * time.Second):
		t.Fatal("effect entry timeout")
	}
	// Reserve the remaining normal headroom after the physical owner is admitted.
	f.h.mu.Lock()
	j := f.h.journal
	j.mu.Lock()
	limit := j.snapshot.Options.MaxEntries
	j.snapshot.Options.MaxEntries = j.snapshot.Used.Entries + j.snapshot.Reserved.Entries
	j.mu.Unlock()
	f.h.mu.Unlock()
	once.Do(func() { close(release) })
	journalError(t, collabReceive(t, done), nil)
	_, _, effect := checkpointEffectRows(t, f.h)
	if !effect.Settled || effect.State != "completed" {
		t.Fatal(effect)
	}
	f.h.mu.Lock()
	j.mu.Lock()
	j.snapshot.Options.MaxEntries = limit
	j.mu.Unlock()
	f.h.mu.Unlock()
	close(s.finish)
	f.control <- CollaborationControl{CancelWorkID: "protected"}
	collabReceive(t, f.h.AssignedOutcomes())
	close(f.input)
	collabDone(t, f.h.Done())
	checkpointPipelineDocument(t, f.h)
}
func TestCheckpointOwnershipRejectsBeforeEffectCallback(t *testing.T) {
	var calls atomic.Int32
	f := checkpointEffectFixture(t, func(context.Context) (string, error) { calls.Add(1); return "completed", nil })
	admitOwnershipWork(t, f, ownershipWork("capacity", "a"))
	s := collabReceive(t, f.sessions)
	checkpointEffectGrant(t, f, s)
	// Let the real tool/access admission succeed, then exhaust journal headroom
	// immediately before RunCollaborationEffect's own physical admission.
	f.h.mu.Lock()
	j := f.h.journal
	j.mu.Lock()
	limit := j.snapshot.Options.MaxPhysical
	j.snapshot.Options.MaxPhysical = j.snapshot.Used.Physical + j.snapshot.Reserved.Physical + 4
	j.mu.Unlock()
	f.h.mu.Unlock()
	_, err := checkpointEffectCall(s)
	if err == nil || calls.Load() != 0 || len(f.h.Snapshot().WorkOwnership.Effects) != 0 {
		t.Fatal(err, calls.Load())
	}
	f.h.mu.Lock()
	j.mu.Lock()
	j.snapshot.Options.MaxPhysical = limit
	j.mu.Unlock()
	f.h.mu.Unlock()
	close(s.finish)
}
func TestCheckpointOwnershipHistoryGuards(t *testing.T) {
	reason := checkpointContentValue{Category: "work_messages", State: "omitted"}
	a := checkpointStateRecord{Kind: "fence", ID: "f", Fence: &checkpointFenceRecord{OwnerRevision: 1, OwnershipRevision: 2, WorkID: "w", AssignmentID: "a", Participant: "p", AgentID: "g", Epoch: 1, Reason: reason}}
	b, _ := checkpointCopyData(a, 1<<20)
	b.Fence.Reconciled = true
	b.Fence.Outcome = "abandoned"
	b.Fence.OwnerRevision = 2
	b.Fence.OwnershipRevision = 3
	if !checkpointTerminalCompatible(a, b) {
		t.Fatal("reconciliation denied")
	}
	for _, mutate := range []func(*checkpointFenceRecord){func(v *checkpointFenceRecord) { v.OwnerRevision = 3 }, func(v *checkpointFenceRecord) { v.OwnershipRevision = 2 }, func(v *checkpointFenceRecord) { v.AgentID = "other" }, func(v *checkpointFenceRecord) { v.Epoch++ }} {
		c, _ := checkpointCopyData(b, 1<<20)
		mutate(c.Fence)
		if checkpointTerminalCompatible(a, c) {
			t.Fatal("changed original fence", c)
		}
	}
	c, _ := checkpointCopyData(b, 1<<20)
	c.Fence.TaskIDs = []string{"late-task"}
	c.Fence.PhysicalSettled = true
	if !checkpointTerminalCompatible(b, c) {
		t.Fatal("late exact task/return denied")
	}
	effect := checkpointStateRecord{Kind: "effect", ID: "e", Effect: &checkpointEffectRecord{OwnershipRevision: 2, WorkID: "w", AssignmentID: "a", Epoch: 1, State: "started"}}
	next, _ := checkpointCopyData(effect, 1<<20)
	next.Effect.TaskID = "other"
	if checkpointTerminalCompatible(effect, next) {
		t.Fatal("effect identity rewritten")
	}
	next, _ = checkpointCopyData(effect, 1<<20)
	next.Effect.State = "unresolved"
	next.Effect.Settled = true
	if !checkpointTerminalCompatible(effect, next) {
		t.Fatal("actual unresolved return denied")
	}
	bad, _ := checkpointCopyData(next, 1<<20)
	bad.Effect.State = "completed"
	if checkpointTerminalCompatible(next, bad) || reflect.DeepEqual(next, bad) {
		t.Fatal("settled unresolved evidence changed")
	}
}
