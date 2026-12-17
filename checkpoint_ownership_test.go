package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func checkpointEffectFixture(t *testing.T, callback func(context.Context) (string, error), content ...CheckpointContentPolicy) *assignedFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	f := &assignedFixture{input: make(chan AssignedWork, 8), control: make(chan CollaborationControl, 8), sessions: make(chan collaborationToolSession, 16), cancel: cancel}
	opts := collaborationOptions{Journal: &CheckpointJournalOptions{}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: f.input, StatusPolicy: rejectWorkPolicy}, Control: f.control, EventCapacity: 1024, WorkTimeout: 12 * time.Second, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: newCoordinatorClock(), ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }}, Participants: &ParticipantOptions{}}}
	if len(content) > 0 {
		opts.Journal.Content.Policy = content[0]
	}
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
			var policy []CheckpointContentPolicy
			if coordinator {
				policy = append(policy, CheckpointContentPolicy{Categories: []string{"work_messages"}})
			}
			f := checkpointEffectFixture(t, func(context.Context) (string, error) {
				calls.Add(1)
				close(entered)
				<-release
				return "unresolved", errors.New("private external sentinel")
			}, policy...)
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
			if current, ok := epochs[2]; !epochs[1] || !ok || current {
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
			var restore func()
			if !coordinator {
				restore = checkpointOwnershipFreezeEntries(f.h)
				t.Cleanup(restore)
			}
			close(old.finish)
			collabEventually(t, func() bool { _, v, _ := checkpointEffectRows(t, f.h); return v.PhysicalSettled })
			collabReceive(t, f.h.AssignedOutcomes())
			if restore != nil {
				restore()
			}
			_, fence, effect = checkpointEffectRows(t, f.h)
			if fence.OwnerRevision != reconciled.OwnerRevision || fence.OwnershipRevision != reconciled.OwnershipRevision || fence.Outcome != "completed" || calls.Load() != 1 {
				t.Fatal(fence, calls.Load())
			}
			raw, _ := json.Marshal(nativeDocument(t, f.h))
			for _, secret := range []string{"private-idempotency-sentinel", "private external sentinel", "private native output", "private host reason"} {
				if coordinator && secret == "private host reason" {
					if fence.Reason.Text == nil || *fence.Reason.Text != secret {
						t.Fatal("explicit reason policy lost")
					}
					continue
				}
				if bytes.Contains(raw, []byte(secret)) {
					t.Fatal("content-off leak", secret)
				}
			}
			if _, err := f.h.CaptureCheckpoint(context.Background()); !errors.Is(err, ErrCheckpointUnsupported) {
				t.Fatal(err)
			}
			state, _, _ := runtimeJournalState(t, f.h)
			for i, r := range state.Records {
				if r.Kind == "wrapped_effect" && !r.Terminal {
					altered, _ := checkpointCopyData(r, 1<<20)
					for _, c := range altered.Changes {
						if c.After.Effect != nil {
							c.After.Effect.TaskID = "unknown-task"
						}
						if c.After.Assignment != nil {
							c.After.Assignment.TaskID = "unknown-task"
						}
					}
					if checkpointOwnershipGraph(altered, state.Records[:i]) {
						t.Fatal("self-certified unknown effect task")
					}
					altered, _ = checkpointCopyData(r, 1<<20)
					for _, c := range altered.Changes {
						if c.After.Effect != nil {
							c.After.Effect.OwnershipRevision = 0
						}
					}
					if checkpointOwnershipGraph(altered, state.Records[:i]) {
						t.Fatal("lost original ownership revision")
					}
				}
			}
			checkpointPipelineDocument(t, f.h)
			f.control <- CollaborationControl{CancelWorkID: "control"}
			close(control.finish)
			collabReceive(t, f.h.AssignedOutcomes())
			close(f.input)
			collabDone(t, f.h.Done())
			journalError(t, f.h.Err(), nil)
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

func checkpointOwnershipFreezeEntries(h *Collaboration) func() {
	h.mu.Lock()
	j := h.journal
	j.mu.Lock()
	limit := j.snapshot.Options.MaxEntries
	j.snapshot.Options.MaxEntries = j.snapshot.Used.Entries + j.snapshot.Reserved.Entries
	j.mu.Unlock()
	h.mu.Unlock()
	return func() { h.mu.Lock(); j.mu.Lock(); j.snapshot.Options.MaxEntries = limit; j.mu.Unlock(); h.mu.Unlock() }
}
func TestCheckpointOwnershipLateQueuedTaskAndRejectedCut(t *testing.T) {
	f := checkpointEffectFixture(t, func(context.Context) (string, error) { return "completed", nil })
	admitOwnershipWork(t, f, ownershipWork("occupier", "a"))
	first := collabReceive(t, f.sessions)
	admitOwnershipWork(t, f, ownershipWork("late-task", "a"))
	var request *collaborationIntentRequest
	collabEventually(t, func() bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		w := f.h.byID["late-task"]
		request = w.assigned.assignments[0].initial
		return request != nil && w.delivery.Announcements[0].State == "ready"
	})
	queued, release := make(chan Event, 1), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	f.h.mu.Lock()
	publish := request.event
	request.event = func(e Event) {
		if e.Type == "task.queued" {
			queued <- e
			<-release
		}
		publish(e)
	}
	f.h.mu.Unlock()
	close(first.finish)
	actual := collabReceive(t, queued)
	if actual.TaskID == "" {
		t.Fatal("real native acceptance missing")
	}
	w := findOwnershipWork(t, f.h, "late-task")
	change := ownershipChange(w, "reassign", "b")
	// A late fence reservation failure must abort the detached work/epoch cut too.
	func() {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		plan, err := f.h.prepareWorkEffectsLocked(CoordinatorEffects{Ownership: []WorkOwnershipChange{change}})
		journalError(t, err, nil)
		j := f.h.journal
		before, rows, err := j.read()
		journalError(t, err, nil)
		limit := j.snapshot.Options.MaxEntries
		j.snapshot.Options.MaxEntries = j.snapshot.Used.Entries + j.snapshot.Reserved.Entries + 2
		defer func() { j.snapshot.Options.MaxEntries = limit }()
		err = f.h.checkpointOwnershipCutLocked(plan)
		if err == nil {
			t.Fatal("partially admitted ownership cut")
		}
		next, nextRows, readErr := j.read()
		journalError(t, readErr, nil)
		next.Options.MaxEntries = before.Options.MaxEntries
		if !reflect.DeepEqual(before, next) || !reflect.DeepEqual(rows, nextRows) || plan.changes[0].fence.checkpoint != nil || plan.changes[0].old.retired {
			t.Fatal("failed cut changed original owner")
		}
	}()
	applyOwnership(t, f.h, "retire-before-task-publication", change)
	_, fence, _ := checkpointEffectRows(t, f.h)
	if len(fence.TaskIDs) != 0 || fence.PhysicalSettled || fence.OwnerRevision != 1 {
		t.Fatal(fence)
	}
	original := f.h.Snapshot().WorkOwnership.Fences[0]
	w = findOwnershipWork(t, f.h, w.WorkID)
	_, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "host-before-queued", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: original.ID, Revision: w.Revision, FenceRevision: original.Revision, Outcome: "abandoned", Reason: "host retired exact conversation"}}})
	journalError(t, err, nil)
	_, fence, _ = checkpointEffectRows(t, f.h)
	revision := fence.OwnerRevision
	unblock()
	old := collabReceive(t, f.sessions)
	if old.request.TaskID != actual.TaskID || old.request.Participant != "a" {
		t.Fatal("old native retargeted", old.request)
	}
	collabEventually(t, func() bool { _, v, _ := checkpointEffectRows(t, f.h); return len(v.TaskIDs) == 1 })
	_, fence, _ = checkpointEffectRows(t, f.h)
	if fence.TaskIDs[0] != actual.TaskID || fence.OwnerRevision != revision || fence.PhysicalSettled || fence.Epoch != 1 {
		t.Fatal(fence)
	}
	close(old.finish)
	collabEventually(t, func() bool { _, v, _ := checkpointEffectRows(t, f.h); return v.PhysicalSettled })
	checkpointPipelineDocument(t, f.h)
	for _, id := range []string{"occupier", "late-task"} {
		f.control <- CollaborationControl{CancelWorkID: id}
		collabReceive(t, f.h.AssignedOutcomes())
	}
	close(f.input)
	collabDone(t, f.h.Done())
	journalError(t, f.h.Err(), nil)
}
func TestCheckpointOwnershipRejectsOversizedFenceBeforeProjection(t *testing.T) {
	h := &Collaboration{journal: &checkpointJournal{snapshot: checkpointJournalSnapshot{Options: checkpointJournalOptions{MaxRecordBytes: 1024}}}}
	f := &ownershipFence{assignment: &assignedAssignment{intents: make([]*collaborationIntentRequest, 5)}}
	// No work exists to project: the identifier storage bound must reject first.
	var installs []func()
	if err := h.checkpointFenceWriteLocked(f, WorkExecutionFence{}, 1, &installs); err == nil || len(installs) != 0 {
		t.Fatal("oversized fence allocation admitted")
	}
}

func TestCheckpointOwnershipBoundsHistoricalTaskIndex(t *testing.T) {
	rows := checkpointGraphFixture()
	checkpointGraphRow(rows, "effect").Effect.OwnershipRevision = 2
	history := map[checkpointReference]checkpointStateRecord{}
	for i := 0; i < len(rows)+2; i++ {
		row := checkpointGraphFixtureRecord("assignment", "old-"+strconv.Itoa(i))
		row.Assignment.TaskID = "historical-" + strconv.Itoa(i)
		history[checkpointReference{"assignment", row.ID, row.Version}] = row
	}
	err := checkpointValidateRecordCutHistory(rows, checkpointContentConfiguration{}, checkpointReadLimits{MaxRecords: uint64(len(rows))}, history)
	journalError(t, err, ErrCheckpointLimit, "historical task map escaped record bound")
	// A malformed deletion still reaches the ordinary journal deletion guard.
	checkpointOwnershipGraph(checkpointJournalRecord{Changes: []checkpointJournalChange{{}}}, nil)
}

func TestCheckpointOwnershipIntermediateAcceptedReplacement(t *testing.T) {
	clock := newCoordinatorClock()
	input, sessions := make(chan AssignedWork, 8), make(chan collaborationToolSession, 8)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	// Ignore native cancellation; the fixture context still bounds actual return.
	backend := backendFunc(func(_ context.Context, r Request, emit func(Event)) (Response, error) {
		return toolSessionBackend(sessions).Run(ctx, r, emit)
	})
	opts := collaborationOptions{Journal: &CheckpointJournalOptions{}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: clock}, Participants: &ParticipantOptions{}, WorkLiveness: livenessOptions(clock)}}
	ownershipOptions(&opts.CollaborationOptions)
	f := newPipelineAssignedFixture(t, true, 2, opts, nil, backend)
	t.Cleanup(cancel)
	f.input, f.sessions = input, sessions
	candidate := replacementCandidate(t, f, "a", true)
	journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}), nil)
	admitOwnershipWork(t, f, ownershipWork("intermediate", "a"))
	initial := collabReceive(t, sessions)
	close(initial.finish)
	collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "intermediate").Assignments[0].Outcome != nil })
	livenessTick(f.h, clock, 100*time.Millisecond)
	first := collabReceive(t, sessions)
	close(first.finish)
	collabEventually(t, func() bool { return !livenessRow(t, f.h, "intermediate", "a").PhysicalOutstanding })
	livenessTick(f.h, clock, 50*time.Millisecond)
	livenessTick(f.h, clock, 0)
	second := collabReceive(t, sessions)
	coordinatorFinishOnCleanup(t, second)
	request := replacementRequest(t, f.h, "intermediate-replace")
	record, err := f.h.RequestReplacement(context.Background(), request)
	journalError(t, err, nil)
	replacementApprove(t, f.h, record)
	result := replacementAwait(t, f.h, request.ID, func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !result.Applied {
		t.Fatal(result)
	}
	_, fence, _ := checkpointEffectRows(t, f.h)
	if fence.WorkID != initial.request.WorkID || fence.Participant != initial.request.Participant || fence.AgentID != initial.request.AgentID || fence.Epoch != 1 || len(f.team.Ledger().Entries()) != 2 || len(fence.TaskIDs) != 3 || !slices.Contains(fence.TaskIDs, initial.request.TaskID) || !slices.Contains(fence.TaskIDs, first.request.TaskID) || !slices.Contains(fence.TaskIDs, second.request.TaskID) || fence.PhysicalSettled {
		t.Fatal("original accepted tasks lost or retargeted", fence)
	}
	checkpointPipelineDocument(t, f.h)
	for _, proof := range []checkpointPhysicalRecord{{AgentID: candidate.c.id, Accepted: true}, {AgentID: initial.request.AgentID}} {
		forged, err := checkpointCopyData(nativeDocument(t, f.h), 64<<20)
		journalError(t, err, nil)
		for _, r := range forged.Journal.Records {
			if n := r.Native; n != nil && n.Phase == "accepted" && n.Physical.TaskID == first.request.TaskID {
				n.Physical.AgentID, n.Physical.Accepted = proof.AgentID, proof.Accepted
			}
		}
		_, err = checkpointDecodeDocument(documentJSON(t, forged), checkpointReadLimits{})
		journalError(t, err, ErrCheckpointInvalid)
	}
	close(second.finish)
	collabEventually(t, func() bool { _, row, _ := checkpointEffectRows(t, f.h); return row.PhysicalSettled })
	checkpointPipelineDocument(t, f.h)
	journalFailIf(t, len(f.team.Ledger().Entries()) != 3, "late native return changed accounting cardinality")
}
