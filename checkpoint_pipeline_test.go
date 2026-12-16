package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
)

func checkpointPipelineOptions(o *collaborationOptions) {
	o.Coordinator.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
	o.Journal = &CheckpointJournalOptions{}
	pipelineOwnershipOptions(o)
}
func checkpointPipelineRows(t *testing.T, h *Collaboration) (checkpointJournalSnapshot, []checkpointStateRecord) {
	t.Helper()
	s, rows, _ := runtimeJournalState(t, h)
	for i, r := range s.Records {
		if err := checkpointValidateNative(r, s.Records[:i], s.Options.Content, func() checkpointReadLimits { l, _ := (checkpointReadLimits{MaxBytes: 64 << 20}).normalized(); return l }(), s.Options.MaxRecordHistory); err != nil {
			t.Fatalf("record %d native=%+v pipe=%v err=%v", i, r.Native, func() bool {
				if r.Native == nil {
					return true
				}
				return checkpointPipelineNative(r.Native, s.Records[:i])
			}(), err)
		}
	}
	return s, rows
}
func TestCheckpointPipelineDependenciesAndRevisionDomains(t *testing.T) {
	f, input := pipelineFixture(t, pipelineLinearFixture(false), true, pipelinePolicy, checkpointPipelineOptions)
	pipelineSubmit(t, f, input, "lineage")
	close(input)
	first := collabReceive(t, f.sessions)
	close(first.finish)
	second := collabReceive(t, f.sessions)
	close(second.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || f.h.Err() != nil {
		t.Fatal(out, f.h.Err())
	}
	s, rows := checkpointPipelineRows(t, f.h)
	raw, _ := json.Marshal(s)
	if bytes.Contains(raw, []byte("root value")) || bytes.Contains(raw, []byte("completed"+`","text`)) {
		t.Fatal("content-off pipeline leaked values")
	}
	profiles := map[string]checkpointStateRecord{}
	for _, r := range rows {
		if r.Profile != nil {
			profiles[r.ID] = r
		}
	}
	different := false
	for _, original := range f.h.PipelineSnapshot()[0].Pipeline {
		row, ok := profiles[original.ID]
		if !ok || row.Profile.OriginalRevision != original.Revision || row.Profile.WorkID != original.WorkID || row.Profile.StageID != original.StageID || row.Profile.AssignmentID != original.AssignmentID || row.Profile.Epoch != original.Epoch {
			t.Fatal("lost exact owner", original, row)
		}
		different = different || row.Version != original.Revision
	}
	if !different {
		t.Fatal("fixture did not distinguish revision domains")
	}
	depCount, native := 0, 0
	for _, row := range profiles {
		for _, d := range row.Profile.Dependencies {
			depCount++
			e := profiles[d.EvidenceID]
			if e.Profile.OriginalRevision != d.EvidenceRevision || e.Version != d.EvidenceVersion {
				t.Fatal(d, e)
			}
			if d.OutputID != "" {
				output := profiles[d.OutputID]
				if output.Profile.OriginalRevision != d.OutputRevision || output.Version != d.OutputVersion {
					t.Fatal(d, output)
				}
			}
		}
	}
	for _, r := range s.Records {
		if r.Native != nil && r.Native.Phase == "intent" {
			native++
			if r.Native.PipelineClaim == nil {
				t.Fatal("missing guard certificate")
			}
		}
	}
	for i, r := range s.Records {
		if r.Native != nil && r.Native.Phase == "intent" {
			copy, err := checkpointCopyData(r, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			copy.Native.PipelineClaim.Version++
			if checkpointPipelineNative(copy.Native, s.Records[:i]) {
				t.Fatal("accepted stale native claim version")
			}
			copy, _ = checkpointCopyData(r, 1<<20)
			copy.Native.Physical.Epoch++
			if checkpointPipelineNative(copy.Native, s.Records[:i]) {
				t.Fatal("accepted native successor epoch")
			}
			break
		}
	}
	for _, row := range profiles {
		if len(row.Profile.Scope) > 0 {
			copy, _ := checkpointCopyData(row, 1<<20)
			copy.ID += "-duplicate"
			if _, err := checkpointBuildIdentityIndex(append(rows, copy), s.Options.Content, checkpointReadLimits{MaxBytes: 64 << 20}); err == nil {
				t.Fatal("accepted duplicate original creation revision")
			}
			break
		}
	}
	if depCount < 3 || native != 2 {
		t.Fatal(depCount, native)
	}
	checkpointPipelineDocument(t, f.h)
	// Corruption must fail semantic/history validation rather than create authority.
	for _, mutate := range []func(*checkpointProfileRecord){
		func(v *checkpointProfileRecord) {
			for id, row := range profiles {
				if row.Profile.OriginalRevision == v.OriginalRevision {
					v.SourceIDs = append(v.SourceIDs, checkpointReference{"profile", id, row.Version})
				}
			}
		},
		func(v *checkpointProfileRecord) { v.Scope = v.Scope[:1] },
		func(v *checkpointProfileRecord) { v.GraphRevision++ },
		func(v *checkpointProfileRecord) { v.StageID = "impossible" },
		func(v *checkpointProfileRecord) { v.Dependencies[0].EvidenceRevision++ },
		func(v *checkpointProfileRecord) { v.Dependencies[0].EvidenceVersion++ },
		func(v *checkpointProfileRecord) { v.Dependencies[0].Epoch++ },
		func(v *checkpointProfileRecord) { v.Dependencies[0].EdgeID = "impossible" },
		func(v *checkpointProfileRecord) { v.Scope[0].GrantRevision++ },
		func(v *checkpointProfileRecord) { v.Kind = "room" },
		func(v *checkpointProfileRecord) { v.Selected = []string{"data"} },
	} {
		for _, row := range profiles {
			if len(row.Profile.Dependencies) == 0 || row.Profile.Dependencies[0].EdgeID == "" {
				continue
			}
			copy, err := checkpointCopyData(row, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			mutate(copy.Profile)
			f.h.journal.mu.Lock()
			x, err := checkpointBuildIdentityIndex(rows, s.Options.Content, checkpointReadLimits{MaxBytes: 64 << 20})
			if x != nil {
				x.history = f.h.journal.history
				x.historical = true
			}
			f.h.journal.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if checkpointValidateStateRecord(copy, s.Options.Content, checkpointReadLimits{MaxRecords: 10000}) == nil && checkpointValidateRecordGraph(copy, x) == nil {
				t.Fatal("accepted corrupt graph", copy.Profile)
			}
			break
		}
	}
}
func TestCheckpointPipelinePendingRetiredClaim(t *testing.T) {
	g := pipelineLinearFixture(false)
	g.Edges = nil
	g.Stages = g.Stages[:1]
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	g.Stages[0].Input.Mode = PipelineTransform
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	calls := 0
	g.Stages[0].Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
		calls++
		if calls == 1 {
			close(entered)
			<-release
			return PipelineValue{}, context.Canceled
		}
		return *in.Root, nil
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions)
	pipelineSubmit(t, f, input, "retired-claim")
	close(input)
	collabDone(t, entered)
	s, rows := checkpointPipelineRows(t, f.h)
	var pending checkpointStateRecord
	for _, r := range rows {
		if r.Profile != nil && r.Profile.Phase == "pending" {
			pending = r
		}
	}
	if pending.Profile == nil || pending.Version != 1 || len(pending.Profile.Scope) != 1 {
		t.Fatal("pending claim absent", pending)
	}
	changed, _ := checkpointCopyData(pending, 1<<20)
	changed.Version++
	changed.Profile.OriginalRevision++
	if checkpointTerminalCompatible(pending, changed) {
		t.Fatal("original ordinal changed across journal versions")
	}
	w := findOwnershipWork(t, f.h, "retired-claim")
	applyOwnership(t, f.h, "retire", ownershipChange(w, "reassign", "b"))
	fresh := collabReceive(t, f.sessions)
	_, rows = checkpointPipelineRows(t, f.h)
	retired, current := false, false
	for _, r := range rows {
		if r.Assignment != nil && r.Assignment.WorkID == w.WorkID {
			if r.Assignment.Epoch == pending.Profile.Epoch {
				retired = r.Assignment.Retired
			} else {
				current = !r.Assignment.Retired
			}
		}
	}
	if !retired || !current {
		t.Fatal("epoch ownership conflated", retired, current)
	}
	once.Do(func() { close(release) })
	collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.callbackActive == 0 })
	_, rows = checkpointPipelineRows(t, f.h)
	for _, r := range rows {
		if r.ID == pending.ID {
			if r.Version != 2 || r.Profile.OriginalRevision != pending.Profile.OriginalRevision || r.Profile.Phase != "rejected" {
				t.Fatal(r)
			}
		}
	}
	if len(s.Records) == 0 {
		t.Fatal("missing original journal")
	}
	close(fresh.finish)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if f.h.Err() != nil {
		t.Fatal(f.h.Err())
	}
	checkpointPipelineDocument(t, f.h)
}
func TestCheckpointPipelineHeldRetiredNative(t *testing.T) {
	g := pipelineLinearFixture(false)
	g.Edges = nil
	g.Stages = g.Stages[:1]
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	heldSessions := make(chan collaborationToolSession, 4)
	backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		s := collaborationToolSession{ctx, r, make(chan struct{})}
		heldSessions <- s
		<-s.finish
		return Response{Text: "completed", Accounting: testAccounting()}, ctx.Err()
	})
	f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions, backend)
	pipelineSubmit(t, f, input, "held-native")
	close(input)
	old := collabReceive(t, heldSessions)
	coordinatorFinishOnCleanup(t, old)
	w := findOwnershipWork(t, f.h, "held-native")
	applyOwnership(t, f.h, "reassign-native", ownershipChange(w, "reassign", "b"))
	s, rows := checkpointPipelineRows(t, f.h)
	for _, r := range s.Records {
		if r.Native != nil && r.Native.Phase == "intent" && r.Native.Physical.AssignmentID == w.Assignments[0].AssignmentID {
			copy, _ := checkpointCopyData(r, 1<<20)
			if checkpointPipelineNative(copy.Native, s.Records) {
				t.Fatal("new intent accepted retired ownership")
			}
			break
		}
	}
	for _, r := range s.Records {
		if r.Native != nil && r.Native.Physical.TaskID == old.request.TaskID && r.Native.Phase == "waited" {
			t.Fatal("retired native fabricated return")
		}
	}
	for _, r := range rows {
		if r.Assignment != nil && r.Assignment.TaskID == old.request.TaskID && !r.Assignment.Retired {
			t.Fatal("old task acquired successor ownership")
		}
	}
	close(old.finish)
	collabEventually(t, func() bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		return f.h.byID[w.WorkID].assigned.retired[0].row.Outcome != nil
	})
	snapshot := f.h.Snapshot()
	fence := snapshot.WorkOwnership.Fences[0]
	w = findOwnershipWork(t, f.h, w.WorkID)
	_, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "reconcile", Revision: snapshot.WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host observed physical return"}}})
	if err != nil {
		t.Fatal(err)
	}
	w = findOwnershipWork(t, f.h, w.WorkID)
	applyOwnership(t, f.h, "continue", ownershipChange(w, "continue", "b"))
	fresh := collabReceive(t, heldSessions)
	coordinatorFinishOnCleanup(t, fresh)
	close(fresh.finish)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	s, _ = checkpointPipelineRows(t, f.h)
	waited := map[string]bool{}
	for _, r := range s.Records {
		if r.Native != nil && r.Native.Phase == "waited" {
			waited[r.Native.Physical.TaskID] = true
		}
	}
	if !waited[old.request.TaskID] || !waited[fresh.request.TaskID] {
		t.Fatal("lost physical obligation", waited)
	}
	if f.h.Err() != nil {
		t.Fatal(f.h.Err())
	}
	checkpointPipelineDocument(t, f.h)
	if artifact, err := f.h.CaptureCheckpoint(context.Background()); artifact != nil || !errors.Is(err, ErrCheckpointUnsupported) {
		t.Fatal("capture guard", err)
	}
}

func checkpointPipelineDocument(t *testing.T, h *Collaboration) {
	t.Helper()
	s, rows := checkpointPipelineRows(t, h)
	var life checkpointLifecycleRecord
	for _, r := range rows {
		if r.Lifecycle != nil {
			life = *r.Lifecycle
		}
	}
	d := checkpointStateDocument{Schema: 1, Identity: checkpointDocumentIdentity{CheckpointID: "checkpoint", StoreID: "store", Generation: 1, JournalFirst: 1}, OriginID: s.OriginID, CollaborationID: h.ID(), Features: checkpointRoleFeatures(), Position: s.Position, Content: s.Options.Content, Lifecycle: life, Records: rows, Journal: s}
	if err := checkpointValidateDocument(d, checkpointReadLimits{MaxBytes: 64 << 20}); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = checkpointDecodeDocument(raw, checkpointReadLimits{MaxBytes: 64 << 20}); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointPipelineCoordinatorEpochCut(t *testing.T) {
	g := pipelineLinearFixture(false)
	g.Edges = nil
	g.Stages[1].Dependencies = nil
	g.Stages[1].Join = nil
	g.Stages[1].Input = g.Stages[0].Input
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions)
	pipelineSubmit(t, f, input, "c3-epochs")
	first, second := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
	a, b := first, second
	if a.request.Participant != "a" {
		a, b = b, a
	}
	coordinatorFinishOnCleanup(t, a)
	coordinatorFinishOnCleanup(t, b)
	_, err := assignedTool(t, b, "coordinate", map[string]any{"action": "state", "key": "epochs", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"status": "request"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	req := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(req, "epochs", "update")
	w := findOwnershipWork(t, f.h, "c3-epochs")
	d.Effects = CoordinatorEffects{Ownership: []WorkOwnershipChange{ownershipChange(w, "reassign", "b")}}
	f.h.coordinatorDecision(d)
	result := coordinatorResultFor(t, f.h, "epochs")
	if !result.Applied {
		t.Fatal(result)
	}
	s, rows := checkpointPipelineRows(t, f.h)
	retired, current := false, false
	for _, r := range rows {
		if v := r.Assignment; v != nil && v.AssignmentID == w.Assignments[0].AssignmentID {
			retired = retired || v.Epoch == 1 && v.Retired
			current = current || v.Epoch == 2 && !v.Retired
		}
	}
	cut := false
	for _, r := range s.Records {
		if r.Kind == "pipeline_epoch" {
			cut = r.CapabilityDecisionID == d.ID && len(r.Changes) == 3
		}
	}
	if !retired || !current || !cut {
		t.Fatal(retired, current, cut)
	}
}

func TestCheckpointPipelineBoundedClaimReturn(t *testing.T) {
	t.Run("capacity", func(t *testing.T) { checkpointPipelineBoundedClaimReturn(t, false) })
	t.Run("failed-owner", func(t *testing.T) { checkpointPipelineBoundedClaimReturn(t, true) })
}
func checkpointPipelineBoundedClaimReturn(t *testing.T, fail bool) {
	g := pipelineLinearFixture(false)
	g.Edges = nil
	g.Stages = g.Stages[:1]
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	g.Stages[0].Input.Mode = PipelineTransform
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	g.Stages[0].Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
		close(entered)
		<-release
		return *in.Root, nil
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions)
	pipelineSubmit(t, f, input, "bounded")
	close(input)
	collabDone(t, entered)
	f.h.journal.mu.Lock()
	before := f.h.journal.snapshot
	f.h.journal.snapshot.Options.MaxEntries = before.Used.Entries + before.Reserved.Entries
	f.h.journal.mu.Unlock()
	// Existing terminal capacity remains usable; another action cannot borrow it.
	_, reserveErr := f.h.journal.reserve("extra", checkpointJournalBudget{Entries: 1, Bytes: 1}, checkpointJournalBudget{Entries: 1, Bytes: 1})
	if !errors.Is(reserveErr, errCheckpointLimit) {
		t.Fatal(reserveErr)
	}
	if fail {
		f.h.mu.Lock()
		f.h.checkpointFailLocked(reserveErr)
		f.h.mu.Unlock()
		collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.stopping })
	}
	once.Do(func() { close(release) })
	collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.callbackActive == 0 })
	_, rows := checkpointPipelineRows(t, f.h)
	found := false
	for _, r := range rows {
		if r.Profile != nil && r.Profile.Kind == "pipeline_input" {
			found = r.Version == 2 && r.Profile.Phase == map[bool]string{false: "committed", true: "rejected"}[fail]
		}
	}
	if !found {
		t.Fatal("protected claim return lost")
	}
	select {
	case <-f.sessions:
		t.Fatal("unreserved native intent ran")
	default:
	}
}

func TestCheckpointPipelineCallbackDependencies(t *testing.T) {
	g := pipelineLinearFixture(false)
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyReject, OnError: PipelineCancelWork, Select: func(context.Context, PipelineBranchInput) ([]string, error) { return []string{"data"}, nil }}
	g.Stages[1].Join.Mode = PipelinePartial
	g.Stages[1].Join.MinimumSuccessful = 1
	g.Stages[1].Join.Unused = PipelineUnusedSettle
	g.Stages[1].Join.Select = func(context.Context, PipelineJoinInput) ([]string, error) { return []string{"data"}, nil }
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	g.Stages[1].Input.Mode = PipelineTransform
	g.Stages[1].Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
		close(entered)
		<-release
		return pipelineIdentityValue(in)
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions)
	pipelineSubmit(t, f, input, "callbacks")
	close(input)
	first := collabReceive(t, f.sessions)
	close(first.finish)
	collabDone(t, entered)
	// Exercise a repeated owner cut while the dependent callback still holds its
	// exact frozen input. Its admitted payload must not consume a second normal slot.
	f.h.mu.Lock()
	f.h.advancePipelineLocked()
	f.h.mu.Unlock()
	if f.h.Err() != nil {
		t.Fatal(f.h.Err())
	}
	once.Do(func() { close(release) })
	second := collabReceive(t, f.sessions)
	close(second.finish)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	_, rows := checkpointPipelineRows(t, f.h)
	seen := map[string]bool{}
	for _, r := range rows {
		if r.Profile != nil && r.Version == 2 {
			seen[r.Profile.Kind] = true
		}
	}
	if !seen["pipeline_branch"] || !seen["pipeline_join"] || !seen["pipeline_input"] {
		t.Fatal(seen)
	}
	if f.h.Err() != nil {
		t.Fatal(f.h.Err())
	}
	checkpointPipelineDocument(t, f.h)
}

func TestCheckpointPipelineCapacityRejectsBeforeCallback(t *testing.T) {
	g := pipelineLinearFixture(false)
	g.Edges = nil
	g.Stages = g.Stages[:1]
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	g.Stages[0].Input.Mode = PipelineTransform
	invoked := make(chan struct{}, 1)
	g.Stages[0].Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
		invoked <- struct{}{}
		return *in.Root, nil
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions)
	f.h.journal.mu.Lock()
	f.h.journal.snapshot.Options.MaxReservations = uint64(len(f.h.journal.reservations) + 1)
	f.h.journal.mu.Unlock()
	pipelineSubmit(t, f, input, "no-budget")
	close(input)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if !errors.Is(f.h.Err(), errCheckpointLimit) {
		t.Fatal(f.h.Err())
	}
	select {
	case <-invoked:
		t.Fatal("callback invoked without protected journal allowance")
	default:
	}
	if len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("capacity failure manufactured native work")
	}
	f.h.mu.Lock()
	active := f.h.callbackActive
	pending := f.h.coordinator.pipeline[0].pending
	f.h.mu.Unlock()
	if active != 0 || pending {
		t.Fatal("uninvoked callback retained physical occupancy", active, pending)
	}
}
