package agents

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestPipelineRuntimeExhaustedCallbackRevisionFailsBeforeInvocation(t *testing.T) {
	t.Parallel()

	g := pipelineLinearFixture(false)
	called := make(chan struct{}, 1)
	g.Stages[0].Input.Mode = PipelineTransform
	g.Stages[0].Input.Apply = func(context.Context, PipelineTransformInput) (PipelineValue, error) {
		called <- struct{}{}
		return PipelineValue{Kind: PipelineText, Text: "unexpected"}, nil
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	f.h.mu.Lock()
	f.h.callbackRevision = ^uint64(0)
	f.h.mu.Unlock()
	pipelineSubmit(t, f, input, "exhausted-callback")
	close(input)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCancelled || !errors.Is(out.Work.Err, ErrWorkLimit) || !out.Work.Settled || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal(out, f.team.Ledger().Entries())
	}
	f.h.mu.Lock()
	active, revision := f.h.callbackActive, f.h.callbackRevision
	f.h.mu.Unlock()
	if active != 0 || revision != ^uint64(0) {
		t.Fatal(active, revision)
	}
	for _, record := range pipelineRecords(t, f, out.Work.WorkID) {
		if record.Kind == "transform" {
			t.Fatal("exhausted claim consumed callback evidence", record)
		}
	}
	select {
	case <-called:
		t.Fatal("exhausted callback invoked")
	case <-f.sessions:
		t.Fatal("exhausted callback started native work")
	default:
	}
}

func TestPipelineRuntimeIndependentHeldCallbackClaims(t *testing.T) {
	t.Parallel()

	g := pipelineLinearFixture(false)
	g.Edges = nil
	g.Stages = g.Stages[:1]
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	entered := make(chan string, 2)
	releases := []chan struct{}{make(chan struct{}), make(chan struct{})}
	var once [2]sync.Once
	defer func() {
		for i := range once {
			once[i].Do(func() { close(releases[i]) })
		}
	}()
	g.Stages[0].Input.Mode = PipelineTransform
	g.Stages[0].Input.Apply = func(ctx context.Context, in PipelineTransformInput) (PipelineValue, error) {
		entered <- "first"
		select {
		case <-releases[0]:
			return *in.Root, nil
		case <-ctx.Done():
			return PipelineValue{}, ctx.Err()
		}
	}
	second := g.Stages[0]
	second.ID = "independent"
	second.Participant = "b"
	second.Input.Apply = func(ctx context.Context, in PipelineTransformInput) (PipelineValue, error) {
		entered <- "second"
		select {
		case <-releases[1]:
			return *in.Root, nil
		case <-ctx.Done():
			return PipelineValue{}, ctx.Err()
		}
	}
	g.Stages = append(g.Stages, second)
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "parallel-callbacks")
	close(input)
	a, b := collabReceive(t, entered), collabReceive(t, entered)
	if a == b {
		t.Fatal(a, b)
	}
	once[1].Do(func() { close(releases[1]) })
	active := collabReceive(t, f.sessions)
	if active.request.Participant != "b" {
		t.Fatal(active.request)
	}
	close(active.finish)
	pipelineWaitAccepted(t, f, "independent")
	once[0].Do(func() { close(releases[0]) })
	active = collabReceive(t, f.sessions)
	close(active.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(out)
	}
}

func TestPipelineRuntimeUnusedReturnDoesNotInvalidateFrozenTransform(t *testing.T) {
	t.Parallel()

	for _, unused := range []PipelineUnusedBranchPolicy{PipelineUnusedSettle, PipelineUnusedCancel} {
		t.Run(string(unused), func(t *testing.T) {
			t.Parallel()

			g := pipelineFanInFixture(PipelinePartial)
			g.Stages[0].Join.Unused = unused
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			g.Stages[0].Input.Apply = func(ctx context.Context, in PipelineTransformInput) (PipelineValue, error) {
				close(entered)
				select {
				case <-release:
					return PipelineValue{Kind: PipelineText, Text: in.Dependencies[0].StageID}, nil
				case <-ctx.Done():
					return PipelineValue{}, ctx.Err()
				}
			}
			f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
			pipelineSubmit(t, f, input, "unused-return")
			close(input)
			a, b := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
			if a.request.Participant != "a" {
				a, b = b, a
			}
			close(a.finish)
			collabDone(t, entered)
			if unused == PipelineUnusedSettle {
				close(b.finish)
				pipelineWaitAccepted(t, f, "right")
			} else {
				collabDone(t, b.ctx.Done())
				collabEventually(t, func() bool {
					for _, r := range pipelineWorkSnapshot(t, f).Pipeline {
						if r.StageID == "right" && r.Kind == "seal" {
							return true
						}
					}
					return false
				})
			}
			once.Do(func() { close(release) })
			target := collabReceive(t, f.sessions)
			close(target.finish)
			out := collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 3 {
				t.Fatal(out)
			}
			for _, r := range pipelineRecords(t, f, out.Work.WorkID) {
				if r.Kind == "join" && (len(r.Consumed) != 1 || r.Consumed[0] != "left-join") {
					t.Fatal("late output rewrote consumption", r)
				}
			}
		})
	}
}

func TestPipelineRuntimeInitiallyClosedAuthorityDoesNotInvokeCallback(t *testing.T) {
	t.Parallel()

	g := pipelineLinearFixture(false)
	called := make(chan struct{}, 1)
	g.Stages[1].Input.Mode = PipelineTransform
	g.Stages[1].Input.Apply = func(context.Context, PipelineTransformInput) (PipelineValue, error) {
		called <- struct{}{}
		return PipelineValue{Kind: PipelineText, Text: "forbidden"}, nil
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "initial-authority")
	collabReceive(t, f.sessions)
	// External shutdown updates the real controller before its membership watcher
	// can acquire h.mu. This models the precise startup-authority race.
	f.h.mu.Lock()
	w := f.h.byID["initial-authority"]
	a := w.assigned.assignments[1]
	a.lease.agent.c.shutdown()
	f.h.pipelineTransformLocked(w, a, nil)
	row := f.h.pipelineRecordLocked(w, a, "transform")
	rejected := row != nil && row.row.State == "rejected" && !row.pending
	occupancy := f.h.callbackActive
	f.h.mu.Unlock()
	if !rejected || occupancy != 0 {
		t.Fatal("invalid claim reserved or executed", rejected, occupancy)
	}
	close(input)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	select {
	case <-called:
		t.Fatal("callback invoked with already invalid authority")
	default:
	}
	if len(f.team.Ledger().Entries()) != 1 {
		t.Fatal("invalid target charged")
	}
}

func TestPipelineRuntimeFrozenDependencyRequiresExactCurrentCertificate(t *testing.T) {
	t.Parallel()

	g := pipelineLinearFixture(false)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	g.Stages[1].Input.Mode = PipelineTransform
	g.Stages[1].Input.Apply = func(ctx context.Context, in PipelineTransformInput) (PipelineValue, error) {
		close(entered)
		select {
		case <-release:
			return PipelineValue{Kind: PipelineText, Text: in.Dependencies[0].Outcome.Result.Text}, nil
		case <-ctx.Done():
			return PipelineValue{}, ctx.Err()
		}
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "exact-certificate")
	close(input)
	source := collabReceive(t, f.sessions)
	close(source.finish)
	collabDone(t, entered)
	f.h.mu.Lock()
	w := f.h.byID["exact-certificate"]
	sourceSlot, target := w.assigned.assignments[0], w.assigned.assignments[1]
	d := copyPipelineDependency(*f.h.pipelineDependencyLocked(w, sourceSlot))
	d.EdgeID = "data"
	capture := func(value PipelineDependencyInput) error {
		return f.h.pipelineCaptureScopeLocked(&pipelineEvidence{work: w, assignment: target}, []PipelineDependencyInput{value})
	}
	validErr := capture(d)
	var accepted []string
	for name, change := range map[string]func(*PipelineDependencyInput){
		"root":            func(v *PipelineDependencyInput) { v.WorkID = "other-root" },
		"graph":           func(v *PipelineDependencyInput) { v.GraphRevision++ },
		"assignment":      func(v *PipelineDependencyInput) { v.AssignmentID = "old-slot" },
		"epoch":           func(v *PipelineDependencyInput) { v.Epoch++ },
		"instance":        func(v *PipelineDependencyInput) { v.AgentID = "old-instance" },
		"certificate":     func(v *PipelineDependencyInput) { v.EvidenceID = "old-certificate" },
		"revision":        func(v *PipelineDependencyInput) { v.EvidenceRevision++ },
		"output":          func(v *PipelineDependencyInput) { v.OutputID = "old-output" },
		"output-revision": func(v *PipelineDependencyInput) { v.OutputRevision++ },
	} {
		value := copyPipelineDependency(d)
		change(&value)
		if capture(value) == nil {
			accepted = append(accepted, name)
		}
	}
	f.h.mu.Unlock()
	if validErr != nil || len(accepted) != 0 {
		t.Fatal("frozen dependency authority mismatch", validErr, accepted)
	}
	once.Do(func() { close(release) })
	targetTurn := collabReceive(t, f.sessions)
	close(targetTurn.finish)
	if out := collabReceive(t, f.h.AssignedOutcomes()); out.Work.Status != WorkCompleted {
		t.Fatal(out)
	}
	collabDone(t, f.h.Done())
}

func TestPipelineRuntimeCallbackRevisionAdmissionOnlyNearMaximum(t *testing.T) {
	t.Parallel()

	g := pipelineLinearFixture(false)
	g.Edges = nil
	g.Stages = g.Stages[:1]
	g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	entered, release := make(chan struct{}, 2), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	g.Stages[0].Input.Mode = PipelineTransform
	g.Stages[0].Input.Apply = func(ctx context.Context, in PipelineTransformInput) (PipelineValue, error) {
		entered <- struct{}{}
		select {
		case <-release:
			return *in.Root, nil
		case <-ctx.Done():
			return PipelineValue{}, ctx.Err()
		}
	}
	second := g.Stages[0]
	second.ID = "other"
	second.Participant = "b"
	g.Stages = append(g.Stages, second)
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	f.h.mu.Lock()
	f.h.callbackRevision = ^uint64(0) - 2
	f.h.mu.Unlock()
	pipelineSubmit(t, f, input, "revision-bound")
	close(input)
	collabReceive(t, entered)
	collabReceive(t, entered)
	once.Do(func() { close(release) })
	a, b := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
	close(a.finish)
	pipelineWaitAccepted(t, f, func() string {
		if a.request.Participant == "a" {
			return "source"
		}
		return "other"
	}())
	close(b.finish)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	f.h.mu.Lock()
	revision, active := f.h.callbackRevision, f.h.callbackActive
	f.h.mu.Unlock()
	if revision != ^uint64(0) || active != 0 {
		t.Fatal("callback return wrapped or leaked", revision, active)
	}
}
