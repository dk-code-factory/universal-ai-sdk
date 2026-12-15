package collab_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

func conformancePipelineFanIn(mode agents.PipelineJoinMode, transform func(context.Context, agents.PipelineTransformInput) (agents.PipelineValue, error)) agents.PipelineGraph {
	g := conformancePipelineRoots(nil)
	g.Stages[0].ID = "left"
	g.Stages[1].ID = "right"
	for i := range g.Stages {
		g.Stages[i].Branch.Mode = agents.PipelineBranchAll
	}
	j := conformancePipelineJoin(mode)
	if mode == agents.PipelinePartial {
		j.MinimumSuccessful = 1
		j.Unused = agents.PipelineUnusedSettle
		j.Select = func(_ context.Context, in agents.PipelineJoinInput) ([]string, error) {
			for _, d := range in.Dependencies {
				if d.EdgeID == "left-join" && d.State == agents.PipelineSucceeded {
					return []string{d.EdgeID}, nil
				}
			}
			return nil, agents.ErrPipeline
		}
	}
	g.Stages = append(g.Stages, agents.PipelineStage{ID: "join", Participant: "a", Responsibility: "join exact evidence", Dependencies: []string{"right-join", "left-join"}, Input: agents.PipelineInputTransform{Mode: agents.PipelineTransform, Sources: []agents.PipelineTransformSource{{EdgeID: "right-join", Kind: agents.PipelineText}, {EdgeID: "left-join", Kind: agents.PipelineText}}, Output: g.Input, Apply: transform}, Output: g.Input, Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchTerminal}, Join: j})
	condition := agents.PipelineEdgeSettled
	if mode == agents.PipelineAllSuccessful {
		condition = agents.PipelineEdgeSuccess
	}
	g.Edges = []agents.PipelineEdge{{ID: "left-join", From: "left", To: "join", Kind: agents.PipelineText, Condition: condition}, {ID: "right-join", From: "right", To: "join", Kind: agents.PipelineText, Condition: condition}}
	return g
}
func conformancePipelineGraphFixture(t *testing.T, factory conformanceFactory, g agents.PipelineGraph, policy func(context.Context, agents.PipelineWorkReport, agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error)) *conformanceFixture {
	return conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.PipelineGraph = &g
		s.PipelineStagePolicy = true
		s.PipelinePolicy = policy
	})
}
func conformancePipelinePrompt(t *testing.T, turn conformanceTurn, stage string) {
	t.Helper()
	if turn.pipeline.StageID != stage || turn.pipeline.AssignmentID == "" || turn.pipeline.Epoch != 1 || turn.pipeline.Goal != "typed graph evidence" {
		t.Fatal("exact typed stage prompt", turn.pipeline, turn.call)
	}
}
func TestPatternConformancePipelineGraph(t *testing.T) {
	t.Parallel()

	for _, bounded := range []bool{false, true} {
		for _, prebound := range []bool{false, true} {
			factory := conformancePipelineFactory(bounded, prebound)
			t.Run(factory.Name, func(t *testing.T) {
				t.Parallel()

				for _, mode := range []agents.PipelineJoinMode{agents.PipelineAllSuccessful, agents.PipelineAllSettled, agents.PipelinePartial} {
					t.Run("S15_join_"+string(mode), func(t *testing.T) {
						t.Parallel()
						conformancePipelineGraphJoin(t, factory, mode)
					})
				}
				t.Run("S15_exact_stage_inbox", func(t *testing.T) {
					t.Parallel()
					conformancePipelineExactStage(t, factory)
				})
				t.Run("S15_branch_future_target", func(t *testing.T) {
					t.Parallel()
					conformancePipelineBranch(t, factory)
				})
				t.Run("S15_same_alias_structured", func(t *testing.T) {
					t.Parallel()
					conformancePipelineStructured(t, factory)
				})
				t.Run("S07_callback_authority", func(t *testing.T) {
					t.Parallel()
					conformancePipelineCallbackAuthority(t, factory)
				})
				t.Run("S04_stage_host_refusal", func(t *testing.T) {
					t.Parallel()
					conformancePipelineStageRefusal(t, factory)
				})
			})
		}
	}
}
func conformancePipelineGraphJoin(t *testing.T, factory conformanceFactory, mode agents.PipelineJoinMode) {
	observed := make(chan agents.PipelineTransformInput, 1)
	var calls atomic.Int32
	graph := conformancePipelineFanIn(mode, func(_ context.Context, in agents.PipelineTransformInput) (agents.PipelineValue, error) {
		calls.Add(1)
		observed <- in
		return agents.PipelineValue{Kind: agents.PipelineText, Text: "joined validated evidence"}, nil
	})
	f := conformancePipelineGraphFixture(t, factory, graph, conformancePipelineAcceptStage)
	conformancePipelineAdmit(t, f, "fan-in")
	initial := conformanceTurns(t, f, "fan-in", "a", "b")
	conformancePipelinePrompt(t, initial["a"], "left")
	conformancePipelinePrompt(t, initial["b"], "right")
	if f.teams[0].Status().Running != 2 {
		t.Fatal("independent branches did not overlap")
	}
	original := conformancePipelineState(f, "fan-in").Deadline
	conformanceFinish(t, f, initial["a"], agents.Response{Text: "left result"}, nil)
	left := conformancePipelineSealed(t, f, "fan-in", "left")
	if left.Dependency == nil || left.Dependency.TaskID != initial["a"].call.TaskID || !left.Dependency.HostAccepted || !left.Dependency.PhysicallySettled {
		t.Fatal(left)
	}
	if mode != agents.PipelinePartial {
		conformanceNoTurn(t, f)
		if calls.Load() != 0 {
			t.Fatal("join released without declared right branch")
		}
		response := agents.Response{Text: "right result"}
		var nativeErr error
		if mode == agents.PipelineAllSettled {
			response.Text = "right partial"
			response.Accounting = &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.25)}
			nativeErr = errors.New("deliberate branch failure")
		}
		conformanceFinish(t, f, initial["b"], response, nativeErr)
	}
	in := conformanceReceive(t, f.ctx, observed)
	want := []string{"right-join", "left-join"}
	if mode == agents.PipelinePartial {
		want = []string{"left-join"}
	}
	got := []string{}
	for _, d := range in.Dependencies {
		got = append(got, d.EdgeID)
		if d.WorkID != "fan-in" || d.AssignmentID == "" || d.AgentID == "" || d.TaskID == "" || d.OutputID == "" || d.EvidenceID == "" || d.Epoch != 1 || d.GraphRevision != 1 || !d.HostAccepted || !d.PhysicallySettled || d.Outcome == nil {
			t.Fatal("incomplete causal transform input", d)
		}
		expected := initial["a"]
		if d.StageID == "right" {
			expected = initial["b"]
		}
		if d.TaskID != expected.call.TaskID || d.AgentID != expected.call.AgentID {
			t.Fatal("source crossed actual task", d)
		}
		if mode == agents.PipelineAllSettled && d.StageID == "right" {
			if d.State != agents.PipelineFailed || d.ValueError != nil || d.Outcome == nil || d.Outcome.Err == nil || d.Outcome.Result.Text != "right partial" {
				t.Fatal("failed partial promoted or lost", d)
			}
		} else if d.State != agents.PipelineSucceeded {
			t.Fatal(d)
		}
	}
	if !reflect.DeepEqual(want, got) || in.Root != nil {
		t.Fatal("declared dependency order/subset", got, want, in.Root)
	}
	target := conformanceReceive(t, f.ctx, f.turns)
	conformancePipelinePrompt(t, target, "join")
	if target.call.Participant != "a" || target.call.AgentID != initial["a"].call.AgentID || target.call.TaskID == initial["a"].call.TaskID || target.pipeline.AssignmentID == initial["a"].pipeline.AssignmentID || target.pipeline.Input.Text != "joined validated evidence" {
		t.Fatal("same alias distinct stage authority", target.call, target.pipeline)
	}
	if mode == agents.PipelinePartial {
		frozen := conformancePipelineRecord(conformancePipelineState(f, "fan-in"), "join", "join")
		if !reflect.DeepEqual(frozen.Consumed, []string{"left-join"}) || len(frozen.Inputs) != 1 {
			t.Fatal("partial consume set not frozen", frozen)
		}
		conformanceFinish(t, f, target, agents.Response{Text: "join result"}, nil)
		conformancePipelineSealed(t, f, "fan-in", "join")
		if conformancePipelineState(f, "fan-in").Settled {
			t.Fatal("partial join erased held accepted sibling")
		}
		conformanceFinish(t, f, initial["b"], agents.Response{Text: "late right result"}, nil)
		conformancePipelineSealed(t, f, "fan-in", "right")
		after := conformancePipelineRecord(conformancePipelineState(f, "fan-in"), "join", "join")
		if !reflect.DeepEqual(frozen, after) || calls.Load() != 1 {
			t.Fatal("late history rewrote/replayed consumed join", frozen, after, calls.Load())
		}
	} else {
		conformanceFinish(t, f, target, agents.Response{Text: "join result"}, nil)
		conformancePipelineSealed(t, f, "fan-in", "join")
	}
	w := conformancePipelineState(f, "fan-in")
	if w.Status != agents.WorkPending || !w.Deadline.Equal(original) {
		t.Fatal("graph/native answer acquired root authority or reset deadline", w)
	}
	if calls.Load() != 1 {
		t.Fatal("transform replay", calls.Load())
	}
	conformanceAccept(t, f, "fan-in")
	conformanceTerminal(t, f, "fan-in", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 3)
	if mode == agents.PipelineAllSettled {
		summary := f.teams[0].Ledger().SummaryFor(agents.SpendingFilter{Correlation: agents.Correlation{CollaborationID: f.pattern.ID(), WorkID: "fan-in"}})
		if summary.ReportedUSD != nil || summary.KnownReportedUSD != .25 || summary.UnknownReportedTasks != 2 {
			t.Fatal("partial totals lost unknownness", summary)
		}
	}
}
func conformancePipelineLinear(structured bool) agents.PipelineGraph {
	g := conformancePipelineRoots(nil)
	source := g.Stages[0]
	source.ID = "source"
	source.Branch.Mode = agents.PipelineBranchAll
	target := g.Stages[0]
	target.ID = "target"
	target.Dependencies = []string{"data"}
	target.Join = conformancePipelineJoin(agents.PipelineAllSuccessful)
	target.Input = agents.PipelineInputTransform{Mode: agents.PipelineIdentity, Sources: []agents.PipelineTransformSource{{EdgeID: "data", Kind: agents.PipelineText}}, Output: g.Input}
	if structured {
		schema := map[string]any{"type": "object", "properties": map[string]any{"count": map[string]any{"type": "integer"}}, "required": []string{"count"}, "additionalProperties": false}
		contract := agents.PipelineValueContract{Kind: agents.PipelineStructured, MaxBytes: 4096, Schema: schema}
		source.Output = contract
		target.Output = contract
		target.Input = agents.PipelineInputTransform{Mode: agents.PipelineTransform, Sources: []agents.PipelineTransformSource{{EdgeID: "data", Kind: agents.PipelineStructured}}, Output: g.Input, Apply: func(_ context.Context, in agents.PipelineTransformInput) (agents.PipelineValue, error) {
			if len(in.Dependencies) != 1 || in.Dependencies[0].Outcome == nil || string(in.Dependencies[0].Outcome.Result.Structured) != `{"count":2}` {
				return agents.PipelineValue{}, agents.ErrPipeline
			}
			return agents.PipelineValue{Kind: agents.PipelineText, Text: "validated count=2"}, nil
		}}
	}
	g.Stages = []agents.PipelineStage{source, target}
	kind := agents.PipelineText
	if structured {
		kind = agents.PipelineStructured
	}
	g.Edges = []agents.PipelineEdge{{ID: "data", From: "source", To: "target", Kind: kind, Condition: agents.PipelineEdgeSuccess}}
	return g
}
func conformancePipelineStructured(t *testing.T, factory conformanceFactory) {
	for _, valid := range []bool{true, false} {
		t.Run(fmt.Sprint("native_structured_", valid), func(t *testing.T) {
			t.Parallel()

			g := conformancePipelineLinear(true)
			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				s.PipelineGraph = &g
				s.PipelineStagePolicy = true
				s.PipelinePolicy = conformancePipelineAcceptStage
				s.ParticipantSchema = g.Stages[0].Output.Schema
			})
			conformancePipelineAdmit(t, f, "structured")
			source := conformanceReceive(t, f.ctx, f.turns)
			conformancePipelinePrompt(t, source, "source")
			conformanceNoTurn(t, f)
			response := agents.Response{Text: `{"count":2}`}
			if valid {
				response.Structured = json.RawMessage(`{"count":2}`)
			}
			conformanceFinish(t, f, source, response, nil)
			if !valid {
				conformanceTerminal(t, f, "structured", agents.WorkCancelled)
				f.input.Seal()
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceLedger(t, f, 1)
				conformanceNoTurn(t, f)
				w := conformancePipelineState(f, "structured")
				if w.Assignments[1].TaskID != "" || w.Assignments[0].Outcome == nil || w.Assignments[0].Outcome.Err == nil || w.Assignments[0].Outcome.Result.Text != response.Text || len(w.Assignments[0].Outcome.Result.Structured) != 0 {
					t.Fatal("text JSON substituted genuine Structured", w)
				}
				acceptance := conformancePipelineRecord(w, "source", "acceptance")
				if acceptance.Dependency == nil || acceptance.Dependency.ValueError == nil || acceptance.Dependency.Outcome != nil || acceptance.Dependency.TaskID != source.call.TaskID || acceptance.Dependency.AssignmentID != source.pipeline.AssignmentID || acceptance.Dependency.Epoch != source.pipeline.Epoch {
					t.Fatal("invalid declared dependency payload or exact source lost", acceptance)
				}
				found := false
				for _, r := range w.StageReports {
					if r.Stage != nil && r.Stage.AssignmentID == source.pipeline.AssignmentID && r.Stage.Epoch == source.pipeline.Epoch && r.Stage.Outcome.Result.TaskID == source.call.TaskID && r.Stage.Outcome.Result.Text == response.Text && r.Stage.Outcome.Err != nil {
						found = true
					}
				}
				if !found {
					t.Fatal("raw stage report recovery outcome lost", w.StageReports)
				}
				return
			}
			target := conformanceReceive(t, f.ctx, f.turns)
			conformancePipelinePrompt(t, target, "target")
			if target.call.AgentID != source.call.AgentID || target.pipeline.AssignmentID == source.pipeline.AssignmentID || target.pipeline.Input.Text != "validated count=2" {
				t.Fatal(target.pipeline, target.call)
			}
			conformanceFinish(t, f, target, agents.Response{Text: "authoritative native", Structured: json.RawMessage(`{"count":3}`)}, nil)
			conformancePipelineSealed(t, f, "structured", "target")
			conformanceAccept(t, f, "structured")
			conformanceTerminal(t, f, "structured", agents.WorkCompleted)
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, 2)
		})
	}
}
func conformancePipelineCallbackAuthority(t *testing.T, factory conformanceFactory) {
	for _, change := range []string{"grant", "cancel", "timeout"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()

			var f *conformanceFixture
			var calls atomic.Int32
			g := conformancePipelineLinear(false)
			g.Stages[1].Participant = "b"
			entered := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			g.Limits.CallbackTimeout = time.Second
			g.Stages[1].Input.Mode = agents.PipelineTransform
			g.Stages[1].Input.Apply = func(ctx context.Context, in agents.PipelineTransformInput) (agents.PipelineValue, error) {
				calls.Add(1)
				entered <- struct{}{}
				select {
				case <-release:
				case <-f.ctx.Done():
				}
				return agents.PipelineValue{Kind: agents.PipelineText, Text: "late callback value"}, nil
			}
			f = conformancePipelineGraphFixture(t, factory, g, conformancePipelineAcceptStage)
			t.Cleanup(func() { f.cancel(); once.Do(func() { close(release) }) })
			conformancePipelineAdmit(t, f, "stale-transform")
			source := conformanceReceive(t, f.ctx, f.turns)
			conformanceNative(t, f, source)
			conformanceReceive(t, f.ctx, entered)
			before := conformancePipelineState(f, "stale-transform")
			if len(f.backend.Calls()) != 1 || f.pattern.Snapshot().Limits.Accepted != 1 {
				t.Fatal("Go transform consumed native attempt")
			}
			switch change {
			case "grant":
				if e := f.pattern.Core().SetToolGrants("b", "work"); e != nil {
					t.Fatal(e)
				}
			case "cancel":
				f.input.Control <- agents.CollaborationControl{CancelWorkID: "stale-transform"}
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					return conformanceFind(s, "stale-transform").Status == agents.WorkCancelled
				})
			case "timeout":
				if e := f.clock.Advance(time.Second); e != nil {
					t.Fatal(e)
				}
			}
			if change == "cancel" {
				current := conformancePipelineState(f, "stale-transform")
				if current.Settled {
					t.Fatal("held callback erased physical obligation")
				}
				select {
				case <-f.pattern.Outcomes():
					t.Fatal("outcome while callback held")
				default:
				}
			}
			once.Do(func() { close(release) })
			conformanceTerminal(t, f, "stale-transform", agents.WorkCancelled)
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, 1)
			conformanceNoTurn(t, f)
			after := conformancePipelineState(f, "stale-transform")
			if after.Assignments[1].TaskID != "" || calls.Load() != 1 || !after.Deadline.Equal(before.Deadline) {
				t.Fatal("stale transform dispatched/replayed/reset clock", after, calls.Load())
			}
			record := conformancePipelineRecord(after, "target", "transform")
			if record.State != "rejected" || record.Err == nil {
				t.Fatal("missing rejected claim evidence", record)
			}
		})
	}
}
func conformancePipelineStageRefusal(t *testing.T, factory conformanceFactory) {
	var accept atomic.Bool
	g := conformancePipelineLinear(false)
	g.Stages[1].Participant = "b"
	policy := func(ctx context.Context, r agents.PipelineWorkReport, w agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error) {
		if r.Stage != nil && !accept.Load() {
			return agents.PipelineStatusDecision{Revision: w.Revision}, errConformanceStageRefused
		}
		return conformancePipelineAcceptStage(ctx, r, w)
	}
	f := conformancePipelineGraphFixture(t, factory, g, policy)
	conformancePipelineAdmit(t, f, "refusal")
	source := conformanceReceive(t, f.ctx, f.turns)
	conformanceNative(t, f, source)
	var output agents.PipelineRecord
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		w := conformancePipelineState(f, "refusal")
		output = conformancePipelineRecord(w, "source", "output")
		for _, r := range w.Results {
			if errors.Is(r.Err, errConformanceStageRefused) {
				return true
			}
		}
		return false
	})
	conformanceNoTurn(t, f)
	if conformancePipelineState(f, "refusal").Status != agents.WorkPending {
		t.Fatal("refusal finalized root")
	}
	accept.Store(true)
	w := conformancePipelineState(f, "refusal")
	proposal := agents.PipelineStageProposal{WorkID: "refusal", OutputID: output.ID, Key: "explicit-stage", Revision: w.Revision}
	first, e := f.pattern.Core().ProposePipelineStage(proposal)
	if e != nil || first.ReportID == "" {
		t.Fatal(first, e)
	}
	target := conformanceReceive(t, f.ctx, f.turns)
	if target.call.Participant != "b" {
		t.Fatal(target.call)
	}
	retry, e := f.pattern.Core().ProposePipelineStage(proposal)
	if e != nil || retry.ReportID != first.ReportID {
		t.Fatal("stage retry did not retain receipt", first, retry, e)
	}
	proposal.OutputID = "wrong"
	_, e = f.pattern.Core().ProposePipelineStage(proposal)
	conformanceError(t, e, agents.ErrWorkReportConflict)
	conformanceNative(t, f, target)
	conformancePipelineSealed(t, f, "refusal", "target")
	conformanceAccept(t, f, "refusal")
	conformanceTerminal(t, f, "refusal", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2)
}

func conformancePipelineBranch(t *testing.T, factory conformanceFactory) {
	var selections atomic.Int32
	g := conformancePipelineLinear(false)
	g.Stages[1].ID = "selected"
	g.Stages[1].Participant = "b"
	g.Stages[0].Branch = agents.PipelineBranchPolicy{Mode: agents.PipelineBranchSelect, MaxSelected: 1, Empty: agents.PipelineEmptyReject, OnError: agents.PipelineCancelWork, Select: func(_ context.Context, in agents.PipelineBranchInput) ([]string, error) {
		selections.Add(1)
		if in.Source.StageID != "source" || in.Source.TaskID == "" || !in.Source.HostAccepted || !in.Source.PhysicallySettled {
			return nil, agents.ErrPipeline
		}
		return []string{"data"}, nil
	}}
	unused := g.Stages[1]
	unused.ID = "unused"
	unused.Dependencies = []string{"unused-data"}
	unused.Input.Sources = []agents.PipelineTransformSource{{EdgeID: "unused-data", Kind: agents.PipelineText}}
	unused.Join = conformancePipelineJoin(agents.PipelineAllSuccessful)
	unused.Join.Unsatisfied = agents.PipelineCancelStage
	g.Stages = append(g.Stages, unused)
	g.Edges[0].To = "selected"
	g.Edges = append(g.Edges, agents.PipelineEdge{ID: "unused-data", From: "source", To: "unused", Kind: agents.PipelineText, Condition: agents.PipelineEdgeSuccess})
	f := conformancePipelineGraphFixture(t, factory, g, conformancePipelineAcceptStage)
	conformancePipelineAdmit(t, f, "branch")
	source := conformanceReceive(t, f.ctx, f.turns)
	v, e := conformanceInvoke(t, f, source, "peer", map[string]any{"action": "propose", "key": "future", "content": "cannot release a future stage", "recipients": []string{"b"}, "targetStage": "selected"})
	if e != nil || v.(agents.PeerToolResult).Receipt == nil {
		t.Fatal("immediate future-target proposal receipt", v, e)
	}
	request := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
	f.decisions <- conformanceDecision(request, "cannot-bypass-graph", "accept")
	result := conformanceDecisionResult(t, f, "cannot-bypass-graph")
	if result.Applied || !errors.Is(result.Err, agents.ErrParticipantPolicy) {
		t.Fatal("coordinator projection did not reject future stage", result)
	}
	host := f.pattern.Snapshot().Coordinator.Decisions
	if len(host) != 1 || host[0].Applied || !errors.Is(host[0].Err, agents.ErrPipeline) {
		t.Fatal("privileged future-target error lost", host)
	}
	conformanceNoTurn(t, f)
	reject := conformanceDecision(request, "close-future-proposal", "reject")
	reject.Revision = f.pattern.Snapshot().Coordinator.Revision
	f.decisions <- reject
	if result := conformanceDecisionResult(t, f, reject.ID); !result.Applied || result.Err != nil {
		t.Fatal("host explicit rejection", result)
	}
	conformanceNative(t, f, source)
	selected := conformanceReceive(t, f.ctx, f.turns)
	if selected.pipeline.StageID != "selected" || selected.call.Participant != "b" {
		t.Fatal(selected.pipeline, selected.call)
	}
	conformanceNative(t, f, selected)
	conformancePipelineSealed(t, f, "branch", "selected")
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		return conformancePipelineRecord(conformancePipelineState(f, "branch"), "unused", "skipped").ID != ""
	})
	state := conformancePipelineState(f, "branch")
	skip := conformancePipelineRecord(state, "unused", "skipped")
	branch := conformancePipelineRecord(state, "source", "branch")
	if skip.Dependency == nil || skip.Dependency.TaskID != "" || skip.Dependency.Outcome != nil || !skip.Dependency.PhysicallySettled || !reflect.DeepEqual(branch.Selected, []string{"data"}) || selections.Load() != 1 {
		t.Fatal("unused branch fabricated native evidence/replayed selector", skip, branch, selections.Load())
	}
	conformanceNoTurn(t, f)
	conformanceAccept(t, f, "branch")
	conformanceTerminal(t, f, "branch", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2)
}

// Two independent slots share b. An alias alone is ambiguous; explicit stage
// selection cannot let the other slot consume its inbox. Its actual native
// fallback is a separate accepted task, retained alongside both initial slots.
func conformancePipelineExactStage(t *testing.T, factory conformanceFactory) {
	g := conformancePipelineRoots(nil)
	g.Stages[0].ID = "source"
	g.Stages[1].ID = "b-one"
	third := g.Stages[1]
	third.ID = "b-two"
	g.Stages = append(g.Stages, third)
	f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.PipelineGraph = &g })
	conformancePipelineAdmit(t, f, "stage-inbox")
	initial := conformanceTurns(t, f, "stage-inbox", "a", "b")
	source, first := initial["a"], initial["b"]
	if first.pipeline.StageID != "b-one" {
		t.Fatal("canonical first b slot", first.pipeline)
	}
	proposal := func(key, target string) agents.CoordinatorRequest {
		t.Helper()
		input := map[string]any{"action": "propose", "key": key, "content": "exact stage evidence", "recipients": []string{"b"}}
		if target != "" {
			input["targetStage"] = target
		}
		_, e := conformanceInvoke(t, f, source, "peer", input)
		if e != nil {
			t.Fatal(e)
		}
		return conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
	}
	ambiguous := proposal("ambiguous", "")
	f.decisions <- conformanceDecision(ambiguous, "deny-ambiguous", "accept")
	result := conformanceDecisionResult(t, f, "deny-ambiguous")
	if result.Applied || result.Err == nil {
		t.Fatal("ambiguous alias delivered", result)
	}
	host := f.pattern.Snapshot().Coordinator.Decisions
	if len(host) != 1 || !errors.Is(host[0].Err, agents.ErrPipeline) {
		t.Fatal("missing privileged ambiguity reason", host)
	}
	reject := conformanceDecision(ambiguous, "close-ambiguous", "reject")
	reject.Revision = f.pattern.Snapshot().Coordinator.Revision
	f.decisions <- reject
	if r := conformanceDecisionResult(t, f, reject.ID); !r.Applied || r.Err != nil {
		t.Fatal(r)
	}
	exact := proposal("exact", "b-two")
	d := conformanceDecision(exact, "approve-exact", "accept")
	d.Revision = f.pattern.Snapshot().Coordinator.Revision
	f.decisions <- d
	if r := conformanceDecisionResult(t, f, d.ID); !r.Applied || r.Err != nil {
		t.Fatal(r)
	}
	state := conformancePipelineState(f, "stage-inbox")
	if len(state.RouteTargets) != 2 {
		t.Fatal("exact route target history missing", state.RouteTargets)
	}
	matchedAmbiguous, matchedExact := false, false
	for _, r := range state.RouteTargets {
		if r.ProposalID == ambiguous.Proposal.ProposalID && r.StageID == "" {
			matchedAmbiguous = true
		}
		if r.ProposalID == exact.Proposal.ProposalID && r.StageID == "b-two" {
			matchedExact = true
		}
	}
	if !matchedAmbiguous || !matchedExact {
		t.Fatal("target stage projected by alias instead of exact proposal", state.RouteTargets)
	}
	var target agents.WorkAssignmentSnapshot
	for _, a := range state.Assignments {
		if a.PipelineStageID == "b-two" {
			target = a
		}
	}
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		for _, r := range s.Peers.Routes {
			if r.Proposal.ProposalID == exact.Proposal.ProposalID {
				return len(r.Deliveries) == 1 && r.Deliveries[0].AssignmentID == target.AssignmentID && r.Deliveries[0].Epoch == target.Epoch
			}
		}
		return false
	})
	value, e := conformanceInvoke(t, f, first, "peer", map[string]any{"action": "receive"})
	if e != nil || len(value.(agents.PeerToolResult).Deliveries) != 0 {
		t.Fatal("first same-alias slot stole second inbox", value, e)
	}
	conformanceNative(t, f, first)
	seenInitial, seenFallback := false, false
	var fallbackTask string
	for i := 0; i < 2; i++ {
		second := conformanceReceive(t, f.ctx, f.turns)
		if second.call.Participant != "b" || second.call.AgentID != first.call.AgentID || second.call.TaskID == first.call.TaskID {
			t.Fatal("same-alias task identity", second.call)
		}
		if second.pipeline.StageID == "b-two" {
			if seenInitial || second.pipeline.AssignmentID != target.AssignmentID || second.pipeline.Epoch != target.Epoch {
				t.Fatal("second original slot", second.pipeline)
			}
			seenInitial = true
		} else {
			delivery := second.delivery
			if seenFallback || delivery.ProposalID != exact.Proposal.ProposalID || delivery.AssignmentID != target.AssignmentID || delivery.Epoch != target.Epoch || delivery.SenderAssignmentID != source.pipeline.AssignmentID || delivery.SenderTaskID != source.call.TaskID || delivery.SenderAgentID != source.call.AgentID {
				t.Fatal("actual fallback crossed slot", delivery, second.call)
			}
			seenFallback = true
			fallbackTask = second.call.TaskID
		}
		conformanceNative(t, f, second)
	}
	if !seenInitial || !seenFallback {
		t.Fatal("missing original stage or separately accounted fallback")
	}
	conformanceNative(t, f, source)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		w := conformanceFind(s, "stage-inbox")
		for _, a := range w.Assignments {
			if a.Outcome == nil {
				return false
			}
		}
		for _, r := range s.Peers.Routes {
			if r.Proposal.ProposalID == exact.Proposal.ProposalID {
				return r.State == "completed" && len(r.Deliveries) == 1 && r.Deliveries[0].Mode == "turn" && r.Deliveries[0].TaskID == fallbackTask
			}
		}
		return false
	})
	conformanceAccept(t, f, "stage-inbox")
	conformanceTerminal(t, f, "stage-inbox", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 4)
}
