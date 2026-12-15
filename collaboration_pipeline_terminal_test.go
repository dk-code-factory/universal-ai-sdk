package agents

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestPipelineRuntimeTerminalRaceRetainsActualPolicyAndReservedHistory(t *testing.T) {
	t.Parallel()

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	policy := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
		if r.Stage != nil {
			close(entered)
			<-ctx.Done()
			<-release
			return PipelineStatusDecision{}, ctx.Err()
		}
		return pipelinePolicy(ctx, r, s)
	}
	g := pipelineLinearFixture(false)
	g.Limits.MaxStages = 2
	g.Limits.MaxEdges = 1
	g.Limits.MaxAttempts = 1
	g.Limits.MaxWorkers = 1
	g.Limits.MaxHistory = 13
	f, input := pipelineFixture(t, g, true, policy, nil)
	pipelineSubmit(t, f, input, "terminal-race")
	close(input)
	source := collabReceive(t, f.sessions)
	close(source.finish)
	collabDone(t, entered)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); f.cancel() }()
	go func() { defer wg.Done(); f.h.Stop() }()
	joined := make(chan struct{})
	go func() { wg.Wait(); close(joined) }()
	select {
	case <-joined:
	case <-time.After(time.Second):
		once.Do(func() { close(release) })
		collabDone(t, joined)
		t.Fatal("Stop waited for a policy callback before its explicit release")
	}
	select {
	case <-f.h.Done():
		t.Fatal("actual policy callback was not drained")
	default:
	}
	once.Do(func() { close(release) })
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if !out.Work.Settled || out.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 1 || len(pipelineRecords(t, f, out.Work.WorkID)) > 13 {
		t.Fatal(out)
	}
	terminal := map[string]bool{}
	for _, r := range pipelineRecords(t, f, out.Work.WorkID) {
		if r.Kind == "terminal" || r.Kind == "seal" || r.Kind == "skipped" {
			terminal[r.StageID] = true
		}
	}
	if len(terminal) != 2 {
		t.Fatal("reserved terminal history absent", pipelineRecords(t, f, out.Work.WorkID))
	}
	if _, ok := <-f.h.AssignedOutcomes(); ok {
		t.Fatal("duplicate outcome")
	}
	select {
	case <-f.sessions:
		t.Fatal("new task after terminal")
	default:
	}
}

func TestPipelineRuntimeReadinessRevokedGrantZeroTask(t *testing.T) {
	t.Parallel()

	f, input := pipelineFixture(t, pipelineLinearFixture(false), true, pipelinePolicy, nil)
	if err := f.h.SetToolGrants("b", "peer"); err != nil {
		t.Fatal(err)
	}
	input <- PipelineWork{ID: "unready", Goal: "typed", Input: PipelineValue{Kind: PipelineText, Text: "root"}}
	r := collabReceive(t, f.h.AssignedAdmissions())
	if r.Admitted || !errors.Is(r.Err, ErrCollaborationTools) {
		t.Fatal(r)
	}
	if f.h.Snapshot().Room.AcceptedWork != 0 || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("unready graph charged")
	}
	close(input)
	collabDone(t, f.h.Done())
}

func TestPipelineRuntimeMalformedBranchAndJoinSelectorOnce(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"branch-unknown", "branch-duplicate", "join-unknown", "join-duplicate"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			var calls int
			g := pipelineFanInFixture(PipelinePartial)
			if kind == "branch-unknown" || kind == "branch-duplicate" {
				g = pipelineLinearFixture(false)
				g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyReject, OnError: PipelineCancelWork, Select: func(context.Context, PipelineBranchInput) ([]string, error) {
					calls++
					if kind == "branch-unknown" {
						return []string{"unknown"}, nil
					}
					return []string{"data", "data"}, nil
				}}
				if kind == "branch-duplicate" {
					g.Stages[0].Branch.MaxSelected = 2
					other := g.Stages[1]
					other.ID = "other"
					other.Dependencies = []string{"other-data"}
					other.Input.Sources = []PipelineTransformSource{{EdgeID: "other-data", Kind: PipelineText}}
					g.Stages = append(g.Stages, other)
					g.Edges = append(g.Edges, PipelineEdge{ID: "other-data", From: "source", To: "other", Kind: PipelineText, Condition: PipelineEdgeSuccess})
				}
			} else {
				g.Stages[0].Join.Select = func(context.Context, PipelineJoinInput) ([]string, error) {
					calls++
					if kind == "join-unknown" {
						return []string{"unknown"}, nil
					}
					return []string{"left-join", "left-join"}, nil
				}
			}
			f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
			pipelineSubmit(t, f, input, "invalid-selector")
			close(input)
			one := collabReceive(t, f.sessions)
			if kind == "join-unknown" || kind == "join-duplicate" {
				two := collabReceive(t, f.sessions)
				close(one.finish)
				pipelineWaitAccepted(t, f, func() string {
					if one.request.Participant == "a" {
						return "left"
					}
					return "right"
				}())
				_ = two
			} else {
				close(one.finish)
			}
			out := collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			if out.Work.Status != WorkCancelled || calls != 1 {
				t.Fatal(out, calls)
			}
			want := 1
			if kind == "join-unknown" || kind == "join-duplicate" {
				want = 2
			} else {
				var rejected bool
				for _, record := range pipelineRecords(t, f, out.Work.WorkID) {
					if record.Kind == "branch" {
						rejected = record.State == "rejected" && errors.Is(record.Err, ErrPipeline) && len(record.Selected) == 0
					}
				}
				if !rejected {
					t.Fatal("invalid branch selection was not rejected", pipelineRecords(t, f, out.Work.WorkID))
				}
			}
			if len(f.team.Ledger().Entries()) != want {
				t.Fatal("selector created target task")
			}
		})
	}
}

func TestPipelineRuntimeScopedCallbackRelevantMembershipCancellation(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"source-close", "target-close", "root-cancel"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			g := pipelineLinearFixture(false)
			g.Stages[1].Input.Mode = PipelineTransform
			g.Stages[1].Input.Apply = func(ctx context.Context, in PipelineTransformInput) (PipelineValue, error) {
				close(entered)
				select {
				case <-release:
					return PipelineValue{Kind: PipelineText, Text: "candidate"}, nil
				case <-ctx.Done():
					return PipelineValue{}, ctx.Err()
				}
			}
			f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
			pipelineSubmit(t, f, input, "membership")
			close(input)
			first := collabReceive(t, f.sessions)
			close(first.finish)
			collabDone(t, entered)
			switch mode {
			case "source-close":
				if err := f.agents[0].Close(); err != nil {
					t.Fatal(err)
				}
			case "target-close":
				if err := f.agents[1].Close(); err != nil {
					t.Fatal(err)
				}
			default:
				f.control <- CollaborationControl{CancelWorkID: "membership"}
				collabEventually(t, func() bool { return pipelineWorkSnapshot(t, f).Status == WorkCancelled })
			}
			once.Do(func() { close(release) })
			out := collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			if out.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 1 {
				t.Fatal(out)
			}
		})
	}
}
