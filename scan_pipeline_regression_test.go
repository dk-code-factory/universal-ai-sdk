package agents

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPipelineReminderRetainsStageCancellation(t *testing.T) {
	t.Parallel()

	clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
	f, input := pipelineFixture(t, pipelineLinearFixture(true), true, rejectPipelinePolicy, func(o *collaborationOptions) {
		o.WorkLiveness = livenessOptions(clock)
	})
	pipelineSubmit(t, f, input, "cancel-reminder")
	close(input)
	source := collabReceive(t, f.sessions)
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
		return len(s.WorkLiveness) > 0 && s.WorkLiveness[0].Armed
	})
	if err := clock.Advance(100 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	f.h.mu.Lock()
	f.h.advanceLivenessLocked()
	f.h.advanceDeliveryLocked()
	f.h.mu.Unlock()
	close(source.finish)
	ping := collabReceive(t, f.sessions)
	f.h.mu.Lock()
	w := f.h.byID["cancel-reminder"]
	a := w.assigned.assignments[f.h.pipelineStageIndex("source")]
	a.pipelineCancel()
	f.h.mu.Unlock()
	select {
	case <-ping.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("accepted reminder lost stage cancellation")
	}
	f.control <- CollaborationControl{CancelWorkID: "cancel-reminder"}
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
}

func TestPipelineRejectedBranchCannotRequestFinalCompletion(t *testing.T) {
	t.Parallel()

	g := pipelineFanInFixture(PipelinePartial)
	for i := range g.Stages {
		if g.Stages[i].ID == "left" {
			g.Stages[i].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyReject, OnError: PipelineWaitDeadline, Select: func(context.Context, PipelineBranchInput) ([]string, error) {
				return nil, errors.New("selector refused")
			}}
		}
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "rejected-branch")
	close(input)
	one, two := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
	left, right := one, two
	if left.request.Participant != "a" {
		left, right = right, left
	}
	close(right.finish)
	joined := collabReceive(t, f.sessions)
	close(joined.finish)
	pipelineWaitAccepted(t, f, "join")
	close(left.finish)
	collabEventually(t, func() bool {
		for _, r := range pipelineRecords(t, f, "rejected-branch") {
			if r.StageID == "left" && r.Kind == "branch" && r.State == "rejected" {
				return true
			}
		}
		return false
	})
	f.h.mu.Lock()
	f.h.advancePipelineLocked()
	w := f.h.byID["rejected-branch"]
	final := w.assigned.reports[workReportKey("host", 0, "pipeline-final")]
	f.h.mu.Unlock()
	if final != nil {
		t.Fatal("rejected branch authorized a final completion proposal")
	}
	f.control <- CollaborationControl{CancelWorkID: "rejected-branch"}
	out := collabReceive(t, f.h.AssignedOutcomes())
	if out.Work.Status != WorkCancelled {
		t.Fatal(out)
	}
	collabDone(t, f.h.Done())
}

func TestPipelineFinalAdmissionRejectsRetiredSkippedSource(t *testing.T) {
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
	entered := make(chan struct{})
	last.Input.Mode = PipelineTransform
	last.Input.Apply = func(ctx context.Context, _ PipelineTransformInput) (PipelineValue, error) {
		close(entered)
		<-ctx.Done()
		return PipelineValue{}, ctx.Err()
	}
	g.Stages = append(g.Stages, last)
	g.Edges = append(g.Edges, PipelineEdge{ID: "skipped-last", From: "target", To: "last", Kind: PipelineText, Condition: PipelineEdgeSettled})
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "retired-source")
	close(input)
	source := collabReceive(t, f.sessions)
	close(source.finish)
	collabDone(t, entered)

	// Use the real frozen transform scope, then exercise the same guard sampled
	// under the controller lock immediately before task acceptance.
	f.h.mu.Lock()
	w := f.h.byID["retired-source"]
	target := w.assigned.assignments[f.h.pipelineStageIndex("last")]
	skipped := w.assigned.assignments[f.h.pipelineStageIndex("target")]
	makeGuard := func() *nativeIntentGuard {
		r := &collaborationIntentRequest{work: w, context: context.Background(), intent: collaborationNativeIntent{assignment: target, lease: target.lease}}
		f.h.composeOwnershipGuardLocked(r)
		return r.guard
	}
	valid := makeGuard().claim()
	guard := makeGuard()
	skipped.retireGenerationLocked()
	stale := guard.claim()
	f.h.mu.Unlock()
	if valid != nil || !errors.Is(stale, ErrPipeline) {
		t.Fatal("retired skipped dependency retained final admission authority", valid, stale)
	}
	f.control <- CollaborationControl{CancelWorkID: "retired-source"}
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
}
