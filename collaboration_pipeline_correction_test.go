package agents

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestPipelineRuntimeTransitiveSkippedInput(t *testing.T) {
	t.Parallel()

	for _, revoke := range []bool{false, true} {
		t.Run(map[bool]string{false: "accepted", true: "source-grant-revoked"}[revoke], func(t *testing.T) {
			t.Parallel()

			g := pipelineLinearFixture(false)
			g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyAllow, OnError: PipelineCancelWork, Select: func(context.Context, PipelineBranchInput) ([]string, error) { return nil, nil }}
			g.Stages[1].Join.Unsatisfied = PipelineCancelStage
			g.Stages[1].Branch = PipelineBranchPolicy{Mode: PipelineBranchAll}
			last := g.Stages[1]
			last.ID, last.Participant = "last", "supervisor"
			last.Dependencies = []string{"skipped-last"}
			last.Input.Sources = []PipelineTransformSource{{EdgeID: "skipped-last", Kind: PipelineText}}
			last.Join = &PipelineJoinPolicy{Mode: PipelineAllSettled, Unselected: PipelineUnselectedInclude, Failure: PipelineFailureWait, PartialData: PipelinePartialDataInclude, Empty: PipelineEmptyReject, Unsatisfied: PipelineCancelWork}
			last.Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
			observed := make(chan PipelineTransformInput, 1)
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			last.Input.Mode = PipelineTransform
			last.Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
				observed <- in
				<-release
				return PipelineValue{Kind: PipelineText, Text: "explicit skipped input"}, nil
			}
			g.Stages = append(g.Stages, last)
			g.Edges = append(g.Edges, PipelineEdge{ID: "skipped-last", From: "target", To: "last", Kind: PipelineText, Condition: PipelineEdgeSettled})
			f, input := pipelineFixture(t, g, true, pipelinePolicy, checkpointPipelineOptions)
			pipelineSubmit(t, f, input, "transitive-skip")
			close(input)
			source := collabReceive(t, f.sessions)
			close(source.finish)
			var in PipelineTransformInput
			select {
			case in = <-observed:
			case out := <-f.h.AssignedOutcomes():
				t.Fatal("skipped source rejected", out)
			case <-time.After(3 * time.Second):
				t.Fatal("skipped transform did not run")
			}
			if len(in.Dependencies) != 1 || in.Dependencies[0].StageID != "target" || in.Dependencies[0].State != PipelineSkipped || !in.Dependencies[0].PhysicallySettled || in.Dependencies[0].Outcome != nil {
				t.Fatal(in)
			}
			if revoke {
				if err := f.h.SetToolGrants("b", "peer"); err != nil {
					t.Fatal(err)
				}
				once.Do(func() { close(release) })
				out := collabReceive(t, f.h.AssignedOutcomes())
				collabDone(t, f.h.Done())
				if out.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 1 {
					t.Fatal("skipped source bypassed current grants", out)
				}
				select {
				case <-f.sessions:
					t.Fatal("revoked skipped source started target")
				default:
				}
				return
			}
			once.Do(func() { close(release) })
			target := collabReceive(t, f.sessions)
			close(target.finish)
			out := collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 2 {
				t.Fatal(out)
			}
			checkpointPipelineDocument(t, f.h)
			for _, a := range out.Work.Assignments {
				if a.PipelineStageID == "target" && (a.TaskID != "" || a.Outcome != nil) {
					t.Fatal("skipped stage invented native work", a)
				}
			}
		})
	}
}

func TestPipelineRuntimeUnusedTransformReturnHasNoObsoletePolicyEffect(t *testing.T) {
	t.Parallel()

	g := pipelineFanInFixture(PipelinePartial)
	g.Stages[0].Join.Unused = PipelineUnusedCancel
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	for i := range g.Stages {
		if g.Stages[i].ID == "right" {
			g.Stages[i].Input.Mode = PipelineTransform
			g.Stages[i].Input.Apply = func(ctx context.Context, _ PipelineTransformInput) (PipelineValue, error) {
				close(entered)
				<-ctx.Done()
				<-release
				return PipelineValue{}, ctx.Err()
			}
		}
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "unused-transform")
	close(input)
	collabDone(t, entered)
	left := collabReceive(t, f.sessions)
	close(left.finish)
	target := collabReceive(t, f.sessions)
	f.h.mu.Lock()
	active := f.h.callbackActive
	f.h.mu.Unlock()
	if active != 1 {
		t.Fatal("cancelled callback occupancy released early", active)
	}
	for _, record := range pipelineWorkSnapshot(t, f).Pipeline {
		if record.StageID == "right" && record.Kind == "skipped" && record.Dependency.PhysicallySettled {
			t.Fatal("held callback-only source was physically settled", record)
		}
	}
	once.Do(func() { close(release) })
	collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.callbackActive == 0 })
	if s := pipelineWorkSnapshot(t, f); s.Status.terminal() {
		t.Fatal("obsolete callback cancelled root", s)
	}
	close(target.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(out)
	}
	found := false
	for _, r := range pipelineRecords(t, f, out.Work.WorkID) {
		if r.StageID == "right" && r.Kind == "transform" {
			found = r.State == "rejected" && errors.Is(r.Err, context.Canceled)
		}
	}
	if !found {
		t.Fatal("obsolete callback evidence lost", pipelineRecords(t, f, out.Work.WorkID))
	}
	var skip, seal *PipelineRecord
	for _, record := range pipelineRecords(t, f, out.Work.WorkID) {
		record := record
		if record.StageID == "right" && record.Kind == "skipped" {
			skip = &record
		}
		if record.StageID == "right" && record.Kind == "seal" {
			seal = &record
		}
	}
	if skip == nil || skip.Dependency.PhysicallySettled || seal == nil || !seal.Dependency.PhysicallySettled || seal.Dependency.Outcome != nil || seal.Dependency.TaskID != "" {
		t.Fatal("callback-only physical history rewritten or fabricated", skip, seal)
	}
}

func TestPipelineRuntimeRetiredTransformReturnCannotCancelSuccessor(t *testing.T) {
	t.Parallel()

	g := pipelineLinearFixture(false)
	g.Edges = nil
	g.Stages = g.Stages[:1]
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	g.Stages[0].Input.Mode = PipelineTransform
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	var calls int
	g.Stages[0].Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
		calls++
		if calls == 1 {
			close(entered)
			<-release
			return PipelineValue{}, context.Canceled
		}
		return *in.Root, nil
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, pipelineOwnershipOptions)
	pipelineSubmit(t, f, input, "retired-transform")
	close(input)
	collabDone(t, entered)
	f.h.mu.Lock()
	root := f.h.byID["retired-transform"]
	old := root.assigned.assignments[0]
	f.h.mu.Unlock()
	w := findOwnershipWork(t, f.h, "retired-transform")
	applyOwnership(t, f.h, "retire-transform", ownershipChange(w, "reassign", "b"))
	fresh := collabReceive(t, f.sessions)
	f.h.mu.Lock()
	settled := f.h.pipelineSourceSettledLocked(root, old)
	f.h.mu.Unlock()
	if settled {
		t.Fatal("retired source callback reported physical settlement before return")
	}
	once.Do(func() { close(release) })
	collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.callbackActive == 0 })
	f.h.mu.Lock()
	settled = f.h.pipelineSourceSettledLocked(root, old)
	f.h.mu.Unlock()
	if !settled {
		t.Fatal("retired source callback did not physically settle after return")
	}
	if s := pipelineWorkSnapshot(t, f); s.Status.terminal() {
		t.Fatal("retired callback cancelled successor", s)
	}
	close(fresh.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || calls != 2 || len(out.Work.History) != 1 || len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(out, calls)
	}
}

func TestPipelineRuntimeTerminalCallbackOnlyPhysicalSeal(t *testing.T) {
	t.Parallel()

	g := pipelineLinearFixture(false)
	g.Edges = nil
	g.Stages = g.Stages[:1]
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	g.Stages[0].Input.Mode = PipelineTransform
	entered, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	g.Stages[0].Input.Apply = func(ctx context.Context, _ PipelineTransformInput) (PipelineValue, error) {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		<-release
		return PipelineValue{}, ctx.Err()
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "terminal-callback")
	close(input)
	collabDone(t, entered)
	f.control <- CollaborationControl{CancelWorkID: "terminal-callback"}
	collabDone(t, cancelled)
	collabEventually(t, func() bool {
		for _, record := range pipelineWorkSnapshot(t, f).Pipeline {
			if record.Kind == "skipped" {
				return !record.Dependency.PhysicallySettled
			}
		}
		return false
	})
	select {
	case <-f.h.Done():
		t.Fatal("callback not drained")
	default:
	}
	once.Do(func() { close(release) })
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	var sealed bool
	for _, record := range pipelineRecords(t, f, out.Work.WorkID) {
		if record.Kind == "seal" {
			sealed = record.Dependency.PhysicallySettled && record.Dependency.Outcome == nil && record.Dependency.TaskID == ""
		}
	}
	if !sealed || !out.Work.Settled || out.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal(out)
	}
}
