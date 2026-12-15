package agents

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPipelineRuntimeUnselectedPoliciesAndEmptyInputs(t *testing.T) {
	t.Parallel()

	for _, unselected := range []PipelineUnselectedPolicy{PipelineUnselectedExclude, PipelineUnselectedInclude, PipelineUnselectedUnsatisfied} {
		t.Run(string(unselected), func(t *testing.T) {
			t.Parallel()

			g := pipelineLinearFixture(false)
			g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyAllow, OnError: PipelineCancelWork, Select: func(context.Context, PipelineBranchInput) ([]string, error) { return nil, nil }}
			g.Stages[1].Join.Mode = PipelineAllSettled
			g.Edges[0].Condition = PipelineEdgeSettled
			g.Stages[1].Join.Unselected = unselected
			g.Stages[1].Join.Empty = PipelineEmptyAllow
			g.Stages[1].Join.Unsatisfied = PipelineCancelStage
			g.Stages[1].Input.Mode = PipelineTransform
			g.Stages[1].Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
				if unselected == PipelineUnselectedInclude {
					if len(in.Dependencies) != 1 || in.Dependencies[0].State != PipelineSkipped || in.Dependencies[0].Outcome != nil || !in.Dependencies[0].PhysicallySettled {
						return PipelineValue{}, ErrPipeline
					}
				} else if len(in.Dependencies) != 0 {
					return PipelineValue{}, ErrPipeline
				}
				return PipelineValue{Kind: PipelineText, Text: "explicit empty join"}, nil
			}
			f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
			pipelineSubmit(t, f, input, "unselected")
			close(input)
			source := collabReceive(t, f.sessions)
			close(source.finish)
			if unselected != PipelineUnselectedUnsatisfied {
				target := collabReceive(t, f.sessions)
				close(target.finish)
			}
			out := collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			want := 2
			if unselected == PipelineUnselectedUnsatisfied {
				want = 1
			}
			if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != want {
				t.Fatal(out)
			}
		})
	}
}

func TestPipelineRuntimeUnsatisfiedFailurePolicyAndOriginalClock(t *testing.T) {
	t.Parallel()

	for _, policy := range []PipelineUnsatisfiedPolicy{PipelineWaitDeadline, PipelineCancelStage, PipelineCancelWork} {
		t.Run(string(policy), func(t *testing.T) {
			t.Parallel()

			g := pipelineLinearFixture(false)
			g.Stages[1].Join.Unsatisfied = policy
			host := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
				d, e := pipelinePolicy(ctx, r, s)
				if r.Stage != nil && r.Stage.Outcome.Err != nil {
					d.Stage.State = PipelineFailed
				}
				return d, e
			}
			clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
			f, input := pipelineFixture(t, g, true, host, func(o *collaborationOptions) {
				o.Limits = &CollaborationLimits{Clock: clock}
				o.Pipeline.MaxAdmittedWork = 1
				o.Pipeline.MaxElapsed = time.Second
			}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				return Response{Text: "partial"}, errors.New("native failed")
			}))
			pipelineSubmit(t, f, input, "unsatisfied")
			close(input)
			if policy == PipelineWaitDeadline {
				pipelineWaitAccepted(t, f, "source")
				select {
				case <-f.h.Done():
					t.Fatal("wait policy changed deadline")
				default:
				}
				if err := clock.Advance(time.Second); err != nil {
					t.Fatal(err)
				}
			}
			out := collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			want := WorkCancelled
			if policy == PipelineCancelStage {
				want = WorkCompleted
			}
			if out.Work.Status != want || len(f.team.Ledger().Entries()) != 1 {
				t.Fatal(out)
			}
		})
	}
}

func TestPipelineRuntimePartialRequiredSet(t *testing.T) {
	t.Parallel()

	g := pipelineFanInFixture(PipelinePartial)
	g.Stages[0].Join.MinimumSuccessful = 0
	g.Stages[0].Join.Required = []string{"left-join", "right-join"}
	g.Stages[0].Join.Select = func(_ context.Context, in PipelineJoinInput) ([]string, error) {
		out := []string{}
		for _, d := range in.Dependencies {
			out = append(out, d.EdgeID)
		}
		return out, nil
	}
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "required")
	close(input)
	a, b := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
	close(a.finish)
	pipelineWaitAccepted(t, f, func() string {
		if a.request.Participant == "a" {
			return "left"
		}
		return "right"
	}())
	select {
	case <-f.sessions:
		t.Fatal("required set released early")
	default:
	}
	close(b.finish)
	target := collabReceive(t, f.sessions)
	close(target.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	for _, r := range pipelineRecords(t, f, out.Work.WorkID) {
		if r.Kind == "join" && (len(r.Consumed) != 2 || r.Consumed[0] != "right-join" || r.Consumed[1] != "left-join") {
			t.Fatal(r)
		}
	}
	if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 3 {
		t.Fatal(out)
	}
}
