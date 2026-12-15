package collab_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/collab"
)

func publicPipelineGraph(t *testing.T) *agents.CompiledPipelineGraph {
	t.Helper()
	text := agents.PipelineValueContract{Kind: agents.PipelineText, MaxBytes: 256}
	g, err := agents.CompilePipelineGraph(agents.PipelineGraph{Input: text, Stages: []agents.PipelineStage{
		{ID: "draft", Participant: "a", Responsibility: "write", Input: agents.PipelineInputTransform{Mode: agents.PipelineIdentity, IncludeRoot: true, Output: text}, Output: text, Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchAll}},
		{ID: "check", Participant: "b", Responsibility: "check", Dependencies: []string{"draft-check"}, Input: agents.PipelineInputTransform{Mode: agents.PipelineIdentity, Sources: []agents.PipelineTransformSource{{EdgeID: "draft-check", Kind: agents.PipelineText}}, Output: text}, Output: text, Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchTerminal}, Join: &agents.PipelineJoinPolicy{Mode: agents.PipelineAllSuccessful, Unselected: agents.PipelineUnselectedExclude, Failure: agents.PipelineFailureWait, PartialData: agents.PipelinePartialDataOmit, Empty: agents.PipelineEmptyReject, Unsatisfied: agents.PipelineCancelWork}},
	}, Edges: []agents.PipelineEdge{{ID: "draft-check", From: "draft", To: "check", Kind: agents.PipelineText, Condition: agents.PipelineEdgeSuccess}}})
	if err != nil {
		t.Fatal(err)
	}
	return g
}
func publicPipelinePolicy(_ context.Context, r agents.PipelineWorkReport, s agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error) {
	d := agents.PipelineStatusDecision{Revision: s.Revision}
	if r.Stage != nil {
		d.Stage = &agents.PipelineStageDecision{StageID: r.Stage.StageID, AssignmentID: r.Stage.AssignmentID, OutputID: r.Stage.OutputID, Epoch: r.Stage.Epoch, Accept: true, State: agents.PipelineSucceeded}
	} else if r.Host {
		d.Status = agents.WorkCompleted
	}
	return d, nil
}
func TestPipelinePublicPersistentRunAndBothOrders(t *testing.T) {
	t.Parallel()

	for _, bounded := range []bool{false, true} {
		for _, prebound := range []bool{false, true} {
			t.Run(fmt.Sprint(bounded, "/", prebound), func(t *testing.T) {
				t.Parallel()

				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				var p *collab.Pipeline
				var team *agents.Orchestrator
				var borrowed []*agents.Agent
				t.Cleanup(func() {
					cancel()
					joined := make(chan struct{})
					go func() {
						if p != nil {
							_ = p.Close()
						}
						if team != nil {
							_ = team.Close()
						}
						close(joined)
					}()
					select {
					case <-joined:
					case <-time.After(3 * time.Second):
						t.Error("public pipeline cleanup deadline")
					}
					runtime.KeepAlive(borrowed)
				})
				input := make(chan agents.PipelineWork, 3)
				b := &backend{sessions: make(chan session, 16), running: map[string]int{}}
				options := collab.PipelineOptions{StatusPolicy: publicPipelinePolicy, Graph: publicPipelineGraph(t), Work: input, Collaboration: agents.CollaborationOptions{Coordinator: &agents.CoordinatorOptions{Decisions: make(chan agents.CoordinatorDecision)}, EventCapacity: 128}}
				var err error
				if bounded {
					p, err = collab.RunPipeline(ctx, collab.RunPipelineOptions{PipelineOptions: options, MaxAdmittedWork: 2, MaxElapsed: 6 * time.Second})
				} else {
					p, err = collab.NewPipeline(ctx, options)
				}
				if err != nil {
					t.Fatal(err)
				}
				if p.Admissions() != p.Core().AssignedAdmissions() || p.Outcomes() != p.Core().AssignedOutcomes() || p.Events() != p.Core().Events() || p.WorkStatusResults() != p.Core().WorkStatusResults() || p.Done() != p.Core().Done() {
					t.Fatal("hidden output relay")
				}
				bridge, err := agents.NewCollaborationBridge(agents.RoomOperations()...)
				if err != nil {
					t.Fatal(err)
				}
				configs := map[string]agents.AgentConfig{"same": {Provider: agents.Codex, Tools: []agents.Tool{bridge.Tool()}}}
				if prebound {
					configs = map[string]agents.AgentConfig{}
					for _, alias := range []string{"a", "b"} {
						tools, err := p.Tools(alias)
						if err != nil {
							t.Fatal(err)
						}
						configs[alias] = agents.AgentConfig{Provider: agents.Codex, Tools: tools}
					}
				}
				team, err = agents.New(agents.Options{Backend: b, Agents: configs, Concurrency: 1, ProviderConcurrency: map[agents.Provider]int{agents.Codex: 1}})
				if err != nil {
					t.Fatal(err)
				}
				for _, alias := range []string{"a", "b"} {
					name := "same"
					if prebound {
						name = alias
					}
					a, err := team.Start(ctx, name)
					if err != nil {
						t.Fatal(err)
					}
					borrowed = append(borrowed, a)
					if !prebound {
						if err = p.Bind(bridge, alias, a); err != nil {
							t.Fatal(err)
						}
					}
					if err = p.Attach(alias, a); err != nil {
						t.Fatal(err)
					}
				}
				for _, id := range []string{"one", "two"} {
					input <- agents.PipelineWork{ID: id, Goal: "public item", Input: agents.PipelineValue{Kind: agents.PipelineText, Text: "root"}}
					if r := receive(t, p.Admissions()); !r.Admitted {
						t.Fatal(r)
					}
					first := receive(t, b.sessions)
					if first.request.Participant != "a" {
						t.Fatal(first)
					}
					close(first.finish)
					second := receive(t, b.sessions)
					if second.request.Participant != "b" {
						t.Fatal(second)
					}
					close(second.finish)
					if o := receive(t, p.Outcomes()); o.Work.Status != agents.WorkCompleted || !o.Work.Settled {
						t.Fatal(o)
					}
				}
				if bounded {
					input <- agents.PipelineWork{ID: "caller-owned"}
				} else {
					close(input)
				}
				done(t, p.Done())
				if bounded && len(input) != 1 {
					t.Fatal("read beyond committed cap")
				}
				for _, a := range borrowed {
					task, err := a.Message(ctx, "reuse")
					if err != nil {
						t.Fatal(err)
					}
					s := receive(t, b.sessions)
					close(s.finish)
					if _, err = task.Wait(ctx); err != nil {
						t.Fatal(err)
					}
				}
				b.mu.Lock()
				simultaneous, closed := b.simultaneous, b.closes
				b.mu.Unlock()
				if simultaneous || closed != 0 {
					t.Fatal("native concurrency/borrowed lifetime changed")
				}
			})
		}
	}
}

// checkPipelineConstructor owns unexpected successful results before checking
// assertions, so a regressed guard cannot strand a live common engine.
func checkPipelineConstructor(t *testing.T, build func(context.Context) (*collab.Pipeline, error), want error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	var p *collab.Pipeline
	t.Cleanup(func() {
		cancel()
		if p == nil {
			return
		}
		joined := make(chan error, 1)
		go func() { joined <- p.Close() }()
		select {
		case err := <-joined:
			// Our own cancellation may win the main-loop race before Close.
			// It is expected cleanup, while other failures remain errors.
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error("constructor cleanup", err)
			}
		case <-time.After(time.Second):
			t.Error("constructor cleanup deadline")
		}
	})
	var err error
	p, err = build(ctx)
	if want == nil {
		if err != nil || p == nil {
			t.Fatalf("otherwise-valid constructor: pipeline=%v error=%v", p, err)
		}
	} else if p != nil || !errors.Is(err, want) {
		t.Fatalf("constructor: pipeline=%v error=%v; want nil pipeline and %v", p, err, want)
	}
}

func TestPipelinePublicConstructionGuards(t *testing.T) {
	t.Parallel()

	g := publicPipelineGraph(t)
	valid := func() collab.PipelineOptions {
		return collab.PipelineOptions{
			Graph: g, StatusPolicy: publicPipelinePolicy,
			Collaboration: agents.CollaborationOptions{Coordinator: &agents.CoordinatorOptions{Decisions: make(chan agents.CoordinatorDecision)}},
		}
	}
	// Positive controls establish that neither graph, policy nor other options
	// independently reject the inputs used to isolate each guard below.
	t.Run("valid-persistent", func(t *testing.T) {
		t.Parallel()

		checkPipelineConstructor(t, func(ctx context.Context) (*collab.Pipeline, error) { return collab.NewPipeline(ctx, valid()) }, nil)
	})
	t.Run("valid-run", func(t *testing.T) {
		t.Parallel()

		checkPipelineConstructor(t, func(ctx context.Context) (*collab.Pipeline, error) {
			return collab.RunPipeline(ctx, collab.RunPipelineOptions{PipelineOptions: valid(), MaxAdmittedWork: 1, MaxElapsed: time.Second})
		}, nil)
	})
	for _, tc := range []struct {
		name     string
		conflict func(*agents.CollaborationOptions)
	}{
		{"room", func(o *agents.CollaborationOptions) { o.Room = &agents.CollaborationRoomOptions{} }},
		{"connection", func(o *agents.CollaborationOptions) { o.Connection = &agents.CollaborationConnectionOptions{} }},
		{"work", func(o *agents.CollaborationOptions) { o.Work = make(chan agents.Work) }},
		{"control", func(o *agents.CollaborationOptions) { o.Control = make(chan agents.CollaborationControl) }},
		{"assigned-work", func(o *agents.CollaborationOptions) {
			o.AssignedWork = &agents.AssignedWorkOptions{Work: make(chan agents.AssignedWork)}
		}},
	} {
		t.Run("conflict/"+tc.name, func(t *testing.T) {
			t.Parallel()

			o := valid()
			tc.conflict(&o.Collaboration)
			checkPipelineConstructor(t, func(ctx context.Context) (*collab.Pipeline, error) { return collab.NewPipeline(ctx, o) }, agents.ErrPipeline)
		})
	}
	for _, tc := range []struct {
		name    string
		count   int
		elapsed time.Duration
	}{
		{"negative-count", -1, time.Second}, {"zero-count", 0, time.Second},
		{"negative-elapsed", 1, -time.Nanosecond}, {"zero-elapsed", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			checkPipelineConstructor(t, func(ctx context.Context) (*collab.Pipeline, error) {
				return collab.RunPipeline(ctx, collab.RunPipelineOptions{PipelineOptions: valid(), MaxAdmittedWork: tc.count, MaxElapsed: tc.elapsed})
			}, agents.ErrPipeline)
		})
	}
}

func TestPipelinePublicMandatoryCompanionPolicy(t *testing.T) {
	t.Parallel()

	g := publicPipelineGraph(t)
	for _, bounded := range []bool{false, true} {
		t.Run(fmt.Sprint("bounded=", bounded), func(t *testing.T) {
			t.Parallel()

			checkPipelineConstructor(t, func(ctx context.Context) (*collab.Pipeline, error) {
				o := collab.PipelineOptions{Graph: g, Collaboration: agents.CollaborationOptions{Coordinator: &agents.CoordinatorOptions{Decisions: make(chan agents.CoordinatorDecision)}}}
				if bounded {
					return collab.RunPipeline(ctx, collab.RunPipelineOptions{PipelineOptions: o, MaxAdmittedWork: 1, MaxElapsed: time.Second})
				}
				return collab.NewPipeline(ctx, o)
			}, agents.ErrWorkStatusPolicy)
		})
	}
}
