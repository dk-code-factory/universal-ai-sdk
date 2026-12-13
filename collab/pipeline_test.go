package collab_test

import (
	"context"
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
func publicPipelinePolicy(_ context.Context, r agents.WorkReport, s agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
	d := agents.WorkStatusDecision{Revision: s.Revision}
	if r.Stage != nil {
		d.Stage = &agents.PipelineStageDecision{StageID: r.Stage.StageID, AssignmentID: r.Stage.AssignmentID, OutputID: r.Stage.OutputID, Epoch: r.Stage.Epoch, Accept: true, State: agents.PipelineSucceeded}
	} else if r.Host {
		d.Status = agents.WorkCompleted
	}
	return d, nil
}
func TestPipelinePublicPersistentRunAndBothOrders(t *testing.T) {
	for _, bounded := range []bool{false, true} {
		for _, prebound := range []bool{false, true} {
			t.Run(fmt.Sprint(bounded, "/", prebound), func(t *testing.T) {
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
				options := collab.PipelineOptions{Graph: publicPipelineGraph(t), Work: input, Collaboration: agents.CollaborationOptions{Coordinator: &agents.CoordinatorOptions{Decisions: make(chan agents.CoordinatorDecision)}, AssignedWork: &agents.AssignedWorkOptions{StatusPolicy: publicPipelinePolicy}, EventCapacity: 128}}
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
func TestPipelinePublicConstructionGuards(t *testing.T) {
	g := publicPipelineGraph(t)
	for _, o := range []collab.PipelineOptions{{Graph: g, Collaboration: agents.CollaborationOptions{Room: &agents.CollaborationRoomOptions{}}}, {Graph: g, Collaboration: agents.CollaborationOptions{Connection: &agents.CollaborationConnectionOptions{}}}, {Graph: g, Collaboration: agents.CollaborationOptions{Work: make(chan agents.Work)}}} {
		if p, err := collab.NewPipeline(context.Background(), o); err == nil {
			if p != nil {
				_ = p.Close()
			}
			t.Fatal("conflicting profile/input accepted")
		}
	}
	for _, count := range []int{-1, 0} {
		if p, err := collab.RunPipeline(context.Background(), collab.RunPipelineOptions{PipelineOptions: collab.PipelineOptions{Graph: g}, MaxAdmittedWork: count, MaxElapsed: time.Second}); err == nil {
			if p != nil {
				_ = p.Close()
			}
			t.Fatal("invalid run bound accepted")
		}
	}
}
