package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	l, _ := (checkpointReadLimits{MaxBytes: 64 << 20}).normalized()
	for i, r := range s.Records {
		journalError(t, checkpointValidateNative(r, s.Records[:i], s.Options.Content, l, s.Options.MaxRecordHistory), nil)
	}
	return s, rows
}
func checkpointPipelinePending(t *testing.T, h *Collaboration) (checkpointJournalSnapshot, checkpointStateRecord) {
	s, rows := checkpointPipelineRows(t, h)
	i := slices.IndexFunc(rows, func(r checkpointStateRecord) bool {
		return r.Profile != nil && r.Profile.Kind == "pipeline_input" && r.Profile.Phase == "pending"
	})
	journalFailIf(t, i < 0, "missing admitted callback")
	return s, rows[i]
}
func checkpointPipelineSingleStage() PipelineGraph {
	g := pipelineLinearFixture(false)
	g.Edges, g.Stages = nil, g.Stages[:1]
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	return g
}
func checkpointPipelineHold(input *PipelineInputTransform, all bool, apply func(PipelineTransformInput) (PipelineValue, error)) (chan struct{}, func()) {
	entered, wait := make(chan struct{}, 2), make(chan struct{})
	var first atomic.Bool
	var once sync.Once
	input.Mode = PipelineTransform
	input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
		if all || first.CompareAndSwap(false, true) {
			entered <- struct{}{}
			<-wait
			return apply(in)
		}
		return pipelineIdentityValue(in)
	}
	return entered, func() { once.Do(func() { close(wait) }) }
}
func checkpointPipelineReject(t *testing.T, h *Collaboration, row checkpointStateRecord, mutate func(*checkpointProfileRecord)) {
	t.Helper()
	s, rows, _ := runtimeJournalState(t, h)
	x, err := checkpointBuildIdentityIndex(rows, s.Options.Content, checkpointReadLimits{MaxBytes: 64 << 20})
	journalError(t, err, nil)
	h.journal.mu.Lock()
	x.history, x.historical = h.journal.history, true
	h.journal.mu.Unlock()
	copy, err := checkpointCopyData(row, 1<<20)
	journalError(t, err, nil)
	mutate(copy.Profile)
	journalFailIf(t, checkpointValidateStateRecord(copy, s.Options.Content, checkpointReadLimits{MaxRecords: 10000}) == nil && checkpointValidateRecordGraph(copy, x) == nil, "accepted corrupt graph", copy.Profile)
}
func TestCheckpointPipelineDependenciesAndRevisionDomains(t *testing.T) {
	t.Parallel()
	f, input := pipelineFixture(t, pipelineLinearFixture(false), true, pipelinePolicy, checkpointPipelineOptions)
	pipelineSubmit(t, f, input, "lineage")
	first := collabReceive(t, f.sessions)
	capturedCheckpoint(t, f.h)
	close(first.finish)
	second := collabReceive(t, f.sessions)
	capturedCheckpoint(t, f.h)
	close(second.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.workSettledLocked(f.h.byID["lineage"]) })
	journalError(t, f.h.Detach("b"), nil)
	journalError(t, f.h.Attach("b", f.agents[1]), nil)
	close(input)
	collabDone(t, f.h.Done())
	journalFailIf(t, out.Work.Status != WorkCompleted || f.h.Err() != nil, out, f.h.Err())
	s, rows := checkpointPipelineRows(t, f.h)
	raw, _ := json.Marshal(s)
	journalFailIf(t, bytes.Contains(raw, []byte("root value")) || bytes.Contains(raw, []byte("completed"+`","text`)), "content-off pipeline leaked values")
	profiles := map[string]checkpointStateRecord{}
	for _, r := range rows {
		if r.Profile != nil {
			profiles[r.ID] = r
		}
	}
	different := false
	for _, original := range f.h.PipelineSnapshot()[0].Pipeline {
		row, ok := profiles[original.ID]
		journalFailIf(t, !ok || row.Profile.OriginalRevision != original.Revision || row.Profile.WorkID != original.WorkID || row.Profile.StageID != original.StageID || row.Profile.AssignmentID != original.AssignmentID || row.Profile.Epoch != original.Epoch, "lost exact owner", original, row)
		different = different || row.Version != original.Revision
	}
	journalFailIf(t, !different, "fixture did not distinguish revision domains")
	depCount, native, advanced := 0, 0, false
	for _, row := range profiles {
		for _, d := range row.Profile.Dependencies {
			depCount++
			e := profiles[d.EvidenceID]
			for _, decision := range e.Profile.Dependencies {
				advanced = advanced || d.PhysicallySettled && !decision.PhysicallySettled && d.EvidenceID == decision.EvidenceID
			}
			journalFailIf(t, e.Profile.OriginalRevision != d.EvidenceRevision || e.Version != d.EvidenceVersion, d, e)
			if d.OutputID != "" {
				output := profiles[d.OutputID]
				journalFailIf(t, output.Profile.OriginalRevision != d.OutputRevision || output.Version != d.OutputVersion, d, output)
			}
		}
	}
	for _, r := range s.Records {
		if r.Native != nil && r.Native.Phase == "intent" {
			native++
			journalFailIf(t, r.Native.PipelineClaim == nil, "missing guard certificate")
		}
	}
	for i, r := range s.Records {
		if r.Native != nil && r.Native.Phase == "intent" {
			copy, err := checkpointCopyData(r, 1<<20)
			journalError(t, err, nil)
			copy.Native.PipelineClaim.Version++
			journalFailIf(t, checkpointPipelineNative(copy.Native, s.Records[:i]), "accepted stale native claim version")
			copy, _ = checkpointCopyData(r, 1<<20)
			copy.Native.Physical.Epoch++
			journalFailIf(t, checkpointPipelineNative(copy.Native, s.Records[:i]), "accepted native successor epoch")
			break
		}
	}
	for _, row := range profiles {
		if len(row.Profile.Scope) > 0 {
			copy, _ := checkpointCopyData(row, 1<<20)
			copy.ID += "-duplicate"
			_, err := checkpointBuildIdentityIndex(append(rows, copy), s.Options.Content, checkpointReadLimits{MaxBytes: 64 << 20})
			journalFailIf(t, err == nil, "accepted duplicate original creation revision")
			break
		}
	}
	journalFailIf(t, depCount < 3 || native != 2 || !advanced, depCount, native, advanced)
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
		func(v *checkpointProfileRecord) { v.Dependencies[0].State = "failed" },
		func(v *checkpointProfileRecord) { v.Dependencies[0].HostAccepted = !v.Dependencies[0].HostAccepted },
		func(v *checkpointProfileRecord) { v.Dependencies[0].EvidenceRevision++ },
		func(v *checkpointProfileRecord) {
			d := &v.Dependencies[0]
			d.AgentID, d.TaskID, d.OutputID, d.OutputRevision, d.OutputVersion = "", "", "", 0, 0
		},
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
			checkpointPipelineReject(t, f.h, row, mutate)
			break
		}
	}
	branches, foreign := 0, 0
	for _, row := range profiles {
		if row.Profile.Kind != "pipeline_branch" {
			continue
		}
		branches++
		checkpointPipelineReject(t, f.h, row, func(v *checkpointProfileRecord) {
			v.Dependencies = []checkpointPipelineDependency{{WorkID: v.WorkID, StageID: v.StageID, AssignmentID: v.AssignmentID, Epoch: v.Epoch, GraphRevision: 1, EvidenceID: row.ID, EvidenceRevision: v.OriginalRevision, EvidenceVersion: row.Version, State: "failed"}}
		})
		if row.Profile.StageID == "target" {
			for _, source := range profiles {
				if source.Profile.StageID == "source" && source.Profile.Kind == "pipeline_output" {
					foreign++
					checkpointPipelineReject(t, f.h, row, func(v *checkpointProfileRecord) {
						v.SourceIDs = []checkpointReference{{"profile", source.ID, source.Version}}
					})
				}
			}
		}
	}
	journalFailIf(t, branches != 2 || foreign != 1, "missing self/foreign-assignment cases", branches, foreign)
}
func TestCheckpointPipelinePendingRetiredClaim(t *testing.T) {
	t.Parallel()
	g := checkpointPipelineSingleStage()
	entered, release := checkpointPipelineHold(&g.Stages[0].Input, false, func(PipelineTransformInput) (PipelineValue, error) { return PipelineValue{}, context.Canceled })
	defer release()
	f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions)
	pipelineSubmit(t, f, input, "retired-claim")
	close(input)
	collabDone(t, entered)
	s, pending := checkpointPipelinePending(t, f.h)
	capturedCheckpoint(t, f.h)
	journalFailIf(t, pending.Profile == nil || pending.Version != 1 || len(pending.Profile.Scope) != 1, "pending claim absent", pending)
	changed, _ := checkpointCopyData(pending, 1<<20)
	changed.Version++
	changed.Profile.OriginalRevision++
	journalFailIf(t, checkpointTerminalCompatible(pending, changed), "original ordinal changed across journal versions")
	w := findOwnershipWork(t, f.h, "retired-claim")
	applyOwnership(t, f.h, "retire", ownershipChange(w, "reassign", "b"))
	fresh := collabReceive(t, f.sessions)
	_, rows := checkpointPipelineRows(t, f.h)
	retired, current := false, false
	for _, r := range rows {
		if r.Assignment != nil && r.Assignment.WorkID == w.WorkID {
			retired = retired || r.Assignment.Epoch == pending.Profile.Epoch && r.Assignment.Retired
			current = current || r.Assignment.Epoch != pending.Profile.Epoch && !r.Assignment.Retired
		}
	}
	journalFailIf(t, !retired || !current, "epoch ownership conflated", retired, current)
	release()
	collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.callbackActive == 0 })
	_, rows = checkpointPipelineRows(t, f.h)
	for _, r := range rows {
		if r.ID == pending.ID {
			journalFailIf(t, r.Version != 2 || r.Profile.OriginalRevision != pending.Profile.OriginalRevision || r.Profile.Phase != "rejected", r)
		}
	}
	journalFailIf(t, len(s.Records) == 0, "missing original journal")
	close(fresh.finish)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	journalError(t, f.h.Err(), nil)
	_, rows = checkpointPipelineRows(t, f.h)
	epochReads := 0
	for _, row := range rows {
		if row.Profile != nil && row.Profile.Kind == "pipeline_input" && row.Profile.Epoch != pending.Profile.Epoch {
			epochReads++
			checkpointPipelineReject(t, f.h, row, func(v *checkpointProfileRecord) { v.SourceIDs = []checkpointReference{{"profile", pending.ID, 2}} })
		}
	}
	journalFailIf(t, epochReads != 1, "missing retired-epoch read case", epochReads)
	checkpointPipelineDocument(t, f.h)
}
func TestCheckpointPipelineHeldRetiredNative(t *testing.T) {
	t.Parallel()
	g := checkpointPipelineSingleStage()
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
			journalFailIf(t, checkpointPipelineNative(copy.Native, s.Records), "new intent accepted retired ownership")
			break
		}
	}
	for _, r := range s.Records {
		journalFailIf(t, r.Native != nil && r.Native.Physical.TaskID == old.request.TaskID && r.Native.Phase == "waited", "retired native fabricated return")
	}
	for _, r := range rows {
		journalFailIf(t, r.Assignment != nil && r.Assignment.TaskID == old.request.TaskID && !r.Assignment.Retired, "old task acquired successor ownership")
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
	journalError(t, err, nil)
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
	journalFailIf(t, !waited[old.request.TaskID] || !waited[fresh.request.TaskID], "lost physical obligation", waited)
	journalError(t, f.h.Err(), nil)
	checkpointPipelineDocument(t, f.h)
	capturedCheckpoint(t, f.h)
}

func checkpointPipelineDocument(t *testing.T, h *Collaboration) {
	t.Helper()
	checkpointPipelineRows(t, h)
	d := nativeDocument(t, h)
	journalError(t, checkpointValidateDocument(d, checkpointReadLimits{MaxBytes: 64 << 20}), nil)
	raw, err := json.Marshal(d)
	journalError(t, err, nil)
	_, err = checkpointDecodeDocument(raw, checkpointReadLimits{MaxBytes: 64 << 20})
	journalError(t, err, nil)
}

func TestCheckpointPipelineCoordinatorEpochCut(t *testing.T) {
	t.Parallel()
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
	journalError(t, err, nil)
	req := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(req, "epochs", "update")
	w := findOwnershipWork(t, f.h, "c3-epochs")
	d.Effects = CoordinatorEffects{Ownership: []WorkOwnershipChange{ownershipChange(w, "reassign", "b")}}
	f.h.coordinatorDecision(d)
	result := coordinatorResultFor(t, f.h, "epochs")
	journalFailIf(t, !result.Applied, result)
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
	journalFailIf(t, !retired || !current || !cut, retired, current, cut)
}

func TestCheckpointPipelineBoundedClaimReturn(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"capacity", "failed-owner", "category", "record"} {
		t.Run(mode, func(t *testing.T) { checkpointPipelineBoundedClaimReturn(t, mode) })
	}
}
func checkpointPipelineBoundedClaimReturn(t *testing.T, mode string) {
	g := checkpointPipelineSingleStage()
	g.Stages[0].Input.Output.MaxBytes = 128 << 10
	entered, release := checkpointPipelineHold(&g.Stages[0].Input, true, func(PipelineTransformInput) (PipelineValue, error) {
		return PipelineValue{Kind: PipelineText, Text: strings.Repeat("x", 128<<10)}, nil
	})
	defer release()
	f, input := pipelineFixture(t, g, true, pipelinePolicy, func(o *collaborationOptions) {
		checkpointPipelineOptions(o)
		o.Journal.Content.Policy.Categories = []string{"reports"}
		o.Journal.Content.Reports.MaxBytes = 256 << 10
		if mode == "category" {
			o.Journal.Content.Reports.MaxBytes = 1
		}
		if mode == "capacity" || mode == "failed-owner" {
			o.Journal.Content.Policy.Categories = nil
		}
	})
	pipelineSubmit(t, f, input, "bounded")
	collabReceive(t, entered)
	pipelineSubmit(t, f, input, "sibling")
	collabReceive(t, entered)
	close(input)
	_, admitted := checkpointPipelineRows(t, f.h)
	f.h.journal.mu.Lock()
	before := f.h.journal.snapshot
	f.h.journal.snapshot.Options.MaxEntries = before.Used.Entries + before.Reserved.Entries
	f.h.journal.mu.Unlock()
	_, reserveErr := f.h.journal.reserve("extra", checkpointJournalBudget{Entries: 1, Bytes: 1}, checkpointJournalBudget{Entries: 1, Bytes: 1})
	journalFailIf(t, !errors.Is(reserveErr, errCheckpointLimit), reserveErr)
	if mode == "failed-owner" {
		f.h.mu.Lock()
		f.h.checkpointFailLocked(reserveErr)
		f.h.mu.Unlock()
		collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.stopping })
	}
	release()
	collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.callbackActive == 0 })
	collabDone(t, f.h.Done())
	_, rows := checkpointPipelineRows(t, f.h)
	found, poisoned, committed := 0, 0, false
	for _, r := range rows {
		if r.Profile != nil && r.Profile.Kind == "pipeline_input" {
			found++
			for _, pending := range admitted {
				journalFailIf(t, pending.ID == r.ID && !checkpointTerminalCompatible(pending, r), "return changed original prefix", r)
			}
			committed = committed || r.Profile.Phase == "committed"
			journalFailIf(t, r.Version != 2 || r.Profile.Phase == "pending" || len(r.Profile.Scope) != 1 || r.Profile.WorkID != "bounded" && r.Profile.WorkID != "sibling", "protected return lost", r)
			if mode == "failed-owner" {
				journalFailIf(t, r.Profile.Phase != "rejected", r)
			}
			if r.Profile.Error.Infrastructure == "bounds" {
				poisoned++
				journalFailIf(t, r.Profile.Value.State != "omitted" || r.Profile.Phase != "committed", r)
			}
		}
	}
	journalFailIf(t, found != 2 || mode != "failed-owner" && !committed || (mode == "category" || mode == "record") && poisoned == 0, found, poisoned)
	journalFailIf(t, len(f.team.Ledger().Entries()) != 0, "unreserved native accounting")
	select {
	case <-f.sessions:
		t.Fatal("unreserved native intent ran after settlement")
	default:
	}
}

func TestCheckpointPipelineCallbackDependencies(t *testing.T) {
	t.Parallel()
	g := pipelineLinearFixture(false)
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyReject, OnError: PipelineCancelWork, Select: func(context.Context, PipelineBranchInput) ([]string, error) { return []string{"data"}, nil }}
	g.Stages[1].Join.Mode = PipelinePartial
	g.Stages[1].Join.MinimumSuccessful = 1
	g.Stages[1].Join.Unused = PipelineUnusedSettle
	g.Stages[1].Join.Select = func(context.Context, PipelineJoinInput) ([]string, error) { return []string{"data"}, nil }
	entered, release := checkpointPipelineHold(&g.Stages[1].Input, false, pipelineIdentityValue)
	defer release()
	f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions)
	pipelineSubmit(t, f, input, "callbacks")
	close(input)
	first := collabReceive(t, f.sessions)
	close(first.finish)
	collabDone(t, entered)
	// Repeated cuts preserve the held callback without spending another normal slot.
	f.h.mu.Lock()
	f.h.advancePipelineLocked()
	f.h.mu.Unlock()
	journalError(t, f.h.Err(), nil)
	_, pending := checkpointPipelinePending(t, f.h)
	journalFailIf(t, pending.Profile == nil || len(pending.Profile.Dependencies) == 0, "missing frozen callback dependencies")
	for _, mutate := range []func(*checkpointProfileRecord){
		func(v *checkpointProfileRecord) { v.Dependencies = nil },
		func(v *checkpointProfileRecord) { v.Dependencies[0].State = "failed" },
		func(v *checkpointProfileRecord) { v.Dependencies[0].HostAccepted = !v.Dependencies[0].HostAccepted },
	} {
		changed, _ := checkpointCopyData(pending, 1<<20)
		changed.Version++
		changed.Profile.Phase = "committed"
		mutate(changed.Profile)
		journalFailIf(t, checkpointTerminalCompatible(pending, changed), "callback dependencies changed across return")
	}
	release()
	second := collabReceive(t, f.sessions)
	close(second.finish)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	_, rows := checkpointPipelineRows(t, f.h)
	seen := map[string]bool{}
	for _, r := range rows {
		journalFailIf(t, r.ID == pending.ID && !checkpointTerminalCompatible(pending, r), "unchanged callback return rejected")
		if r.Profile != nil && r.Version == 2 {
			seen[r.Profile.Kind] = true
		}
	}
	journalFailIf(t, !seen["pipeline_branch"] || !seen["pipeline_join"] || !seen["pipeline_input"], seen)
	journalError(t, f.h.Err(), nil)
	checkpointPipelineDocument(t, f.h)
}

func TestCheckpointPipelineCapacityRejectsBeforeCallback(t *testing.T) {
	t.Parallel()
	g := checkpointPipelineSingleStage()
	g.Stages[0].Input.Mode = PipelineTransform
	invoked := make(chan struct{}, 1)
	g.Stages[0].Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
		invoked <- struct{}{}
		return *in.Root, nil
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions)
	f.h.journal.mu.Lock()
	// Work admission holds both its work terminal and original count retirement.
	f.h.journal.snapshot.Options.MaxReservations = uint64(len(f.h.journal.reservations) + 2)
	f.h.journal.mu.Unlock()
	pipelineSubmit(t, f, input, "no-budget")
	close(input)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	journalFailIf(t, !errors.Is(f.h.Err(), errCheckpointLimit), f.h.Err())
	select {
	case <-invoked:
		t.Fatal("callback invoked without protected journal allowance")
	default:
	}
	journalFailIf(t, len(f.team.Ledger().Entries()) != 0, "capacity failure manufactured native work")
	f.h.mu.Lock()
	active := f.h.callbackActive
	pending := f.h.coordinator.pipeline[0].pending
	f.h.mu.Unlock()
	journalFailIf(t, active != 0 || pending, "uninvoked callback retained physical occupancy", active, pending)
}

func TestCheckpointPipelineCancellationCertificates(t *testing.T) {
	t.Parallel()
	f, input := pipelineFixture(t, pipelineLinearFixture(false), true, pipelinePolicy, checkpointPipelineOptions)
	pipelineSubmit(t, f, input, "cancel-certificates")
	close(input)
	active := collabReceive(t, f.sessions)
	coordinatorFinishOnCleanup(t, active)
	f.cancel()
	collabDone(t, f.h.Done())
	_, rows := checkpointPipelineRows(t, f.h)
	seen := map[string]bool{}
	for _, row := range rows {
		if row.Profile == nil {
			continue
		}
		for _, d := range row.Profile.Dependencies {
			if d.EvidenceID == row.ID && d.EvidenceRevision == row.Profile.OriginalRevision && d.EvidenceVersion == row.Version {
				seen[row.Profile.Kind] = true
			}
		}
	}
	journalFailIf(t, !seen["pipeline_skipped"] || !seen["pipeline_terminal"], "legitimate self descriptors absent", seen)
	checkpointPipelineDocument(t, f.h)
}
