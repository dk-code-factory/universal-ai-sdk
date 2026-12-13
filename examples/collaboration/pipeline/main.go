// Offline typed DAG recipe. Every stage is a real public Pipeline native task.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/collab"
	"github.com/dkropachev/universal-ai-sdk/examples/internal/collabdemo"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

func main() { collabdemo.Main(run) }
func run(ctx context.Context, own *collabdemo.Owners) error {
	for _, mode := range []agents.PipelineJoinMode{agents.PipelineAllSuccessful, agents.PipelineAllSettled, agents.PipelinePartial} {
		if err := pipeline(ctx, own, mode); err != nil {
			return err
		}
	}
	return nil
}

type turn struct {
	agents.Correlation
	agentID, taskID, stage string
	input                  agents.PipelineValue
	finish                 chan answer
}
type answer struct {
	response agents.Response
	err      error
}

func pipeline(ctx context.Context, own *collabdemo.Owners, mode agents.PipelineJoinMode) error {
	text := agents.PipelineValueContract{Kind: agents.PipelineText, MaxBytes: 4096}
	schema := map[string]any{"type": "object", "properties": map[string]any{"count": map[string]any{"type": "integer"}}, "required": []string{"count"}, "additionalProperties": false}
	structured := agents.PipelineValueContract{Kind: agents.PipelineStructured, MaxBytes: 4096, Schema: schema}
	transformed := make(chan agents.PipelineTransformInput, 1)
	join := &agents.PipelineJoinPolicy{Mode: mode, Unselected: agents.PipelineUnselectedExclude, Failure: agents.PipelineFailureWait, PartialData: agents.PipelinePartialDataInclude, Empty: agents.PipelineEmptyReject, Unsatisfied: agents.PipelineCancelWork}
	condition := agents.PipelineEdgeSettled
	if mode == agents.PipelineAllSuccessful {
		condition = agents.PipelineEdgeSuccess
		join.PartialData = agents.PipelinePartialDataOmit
	}
	if mode == agents.PipelinePartial {
		join.MinimumSuccessful = 1
		join.Unused = agents.PipelineUnusedSettle
		join.Select = func(_ context.Context, in agents.PipelineJoinInput) ([]string, error) {
			for _, d := range in.Dependencies {
				if d.EdgeID == "draft-join" && d.State == agents.PipelineSucceeded {
					return []string{d.EdgeID}, nil
				}
			}
			return nil, agents.ErrPipeline
		}
	}
	graph := must(agents.CompilePipelineGraph(agents.PipelineGraph{Input: text, Stages: []agents.PipelineStage{
		{ID: "draft", Participant: "author", Responsibility: "produce a genuine structured count", Input: agents.PipelineInputTransform{Mode: agents.PipelineIdentity, IncludeRoot: true, Output: text}, Output: structured, Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchAll}},
		{ID: "review", Participant: "reviewer", Responsibility: "produce independent text evidence", Input: agents.PipelineInputTransform{Mode: agents.PipelineIdentity, IncludeRoot: true, Output: text}, Output: text, Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchAll}},
		{ID: "join", Participant: "joiner", Responsibility: "combine typed evidence in declared order", Dependencies: []string{"review-join", "draft-join"}, Input: agents.PipelineInputTransform{Mode: agents.PipelineTransform, Sources: []agents.PipelineTransformSource{{EdgeID: "review-join", Kind: agents.PipelineText}, {EdgeID: "draft-join", Kind: agents.PipelineStructured}}, Output: text, Apply: func(ctx context.Context, in agents.PipelineTransformInput) (agents.PipelineValue, error) {
			// Pure callback input is copied genuine validated Structured/text, never
			// parsed from a text-only answer or treated as host work acceptance.
			value := ""
			for _, d := range in.Dependencies {
				if d.Outcome == nil {
					return agents.PipelineValue{}, agents.ErrPipeline
				}
				if d.StageID == "draft" {
					var v struct{ Count int }
					if e := json.Unmarshal(d.Outcome.Result.Structured, &v); e != nil {
						return agents.PipelineValue{}, e
					}
					value += fmt.Sprintf("draft.count=%d;", v.Count)
				} else {
					value += "review=" + d.Outcome.Result.Text + ";"
				}
			}
			select {
			case transformed <- in:
			case <-ctx.Done():
				return agents.PipelineValue{}, ctx.Err()
			}
			return agents.PipelineValue{Kind: agents.PipelineText, Text: value}, nil
		}}, Output: text, Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchTerminal}, Join: join},
	}, Edges: []agents.PipelineEdge{{ID: "draft-join", From: "draft", To: "join", Kind: agents.PipelineStructured, Condition: condition}, {ID: "review-join", From: "review", To: "join", Kind: agents.PipelineText, Condition: condition}}}))
	turns := make(chan turn, 4)
	backend := must(collabfixture.NewBackend(3, func(ctx context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
		var notice struct {
			StageID string
			Input   agents.PipelineValue
		}
		if e := json.Unmarshal([]byte(r.Prompt), &notice); e != nil {
			return agents.Response{}, e
		}
		call := turn{Correlation: r.Correlation, agentID: r.AgentID, taskID: r.TaskID, stage: notice.StageID, input: notice.Input, finish: make(chan answer, 1)}
		select {
		case turns <- call:
		case <-ctx.Done():
			return agents.Response{}, ctx.Err()
		}
		select {
		case a := <-call.finish:
			return a.response, a.err
		case <-ctx.Done():
			return agents.Response{Text: "available partial evidence"}, ctx.Err()
		}
	}))
	input := make(chan agents.PipelineWork, 1)
	proposals := make(chan agents.WorkStatusProposal, 1)
	p := must(collab.RunPipeline(ctx, collab.RunPipelineOptions{MaxAdmittedWork: 1, MaxElapsed: 12 * time.Second, PipelineOptions: collab.PipelineOptions{Graph: graph, Work: input, Collaboration: agents.CollaborationOptions{Coordinator: &agents.CoordinatorOptions{Decisions: make(chan agents.CoordinatorDecision)}, AssignedWork: &agents.AssignedWorkOptions{Proposals: proposals}}, StatusPolicy: func(_ context.Context, r agents.PipelineWorkReport, w agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error) {
		d := agents.PipelineStatusDecision{Revision: w.Revision}
		if r.Stage != nil {
			state := agents.PipelineSucceeded
			if r.Stage.Outcome.Err != nil {
				state = agents.PipelineFailed
			}
			d.Stage = &agents.PipelineStageDecision{StageID: r.Stage.StageID, AssignmentID: r.Stage.AssignmentID, OutputID: r.Stage.OutputID, Epoch: r.Stage.Epoch, Accept: true, State: state}
		} else if r.Host && r.Proposal.Key == "verified" {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}))
	own.Pattern(p)
	configs := map[string]agents.AgentConfig{}
	for _, alias := range []string{"author", "reviewer", "joiner"} {
		c := agents.AgentConfig{Provider: agents.Codex, Tools: must(p.Tools(alias, agents.RoomOperations()...))}
		if alias == "author" {
			c.OutputSchema = schema
		}
		configs[alias] = c
	}
	team := must(agents.New(agents.Options{Backend: backend, Concurrency: 3, Agents: configs}))
	own.Team(team)
	var owners []*agents.Agent
	for _, alias := range []string{"author", "reviewer", "joiner"} {
		a := must(team.Start(ctx, alias))
		own.Agent(a)
		owners = append(owners, a)
		require(p.Attach(alias, a) == nil, "attach actual prepared agent")
	}
	input <- agents.PipelineWork{ID: "typed", Goal: "join independent typed evidence", Input: agents.PipelineValue{Kind: agents.PipelineText, Text: "root text"}}
	require(next(ctx, p.Admissions()).Admitted, "typed root admission")
	initial := map[string]turn{}
	for range 2 {
		call := next(ctx, turns)
		require(call.WorkID == "typed" && call.agentID != "" && call.taskID != "", "initial task correlation")
		initial[call.stage] = call
	}
	require(len(initial) == 2 && team.Status().Running == 2, "independent branches overlap")
	initial["draft"].finish <- answer{response: agents.Response{Text: "native structured answer", Structured: json.RawMessage(`{"count":2}`)}}
	sealed(ctx, p, "draft")
	if mode != agents.PipelinePartial {
		select {
		case <-turns:
			panic("join ran before required review")
		default:
		}
		a := answer{response: agents.Response{Text: "review evidence"}}
		if mode == agents.PipelineAllSettled {
			a.response.Text = "retained review partial"
			a.response.Accounting = &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.25)}
			a.err = errors.New("offline branch failure")
		}
		initial["review"].finish <- a
	}
	actual := next(ctx, transformed)
	want := []string{"review-join", "draft-join"}
	if mode == agents.PipelinePartial {
		want = []string{"draft-join"}
	}
	var ids []string
	for _, d := range actual.Dependencies {
		ids = append(ids, d.EdgeID)
		require(d.HostAccepted && d.PhysicallySettled && d.WorkID == "typed" && d.TaskID == initial[d.StageID].taskID && d.AgentID == initial[d.StageID].agentID && d.OutputID != "" && d.EvidenceID != "", "exact accepted sealed input")
		if mode == agents.PipelineAllSettled && d.StageID == "review" {
			require(d.State == agents.PipelineFailed && d.ValueError == nil && d.Outcome != nil && d.Outcome.Err != nil && d.Outcome.Result.Text == "retained review partial", "retained labeled failure")
		}
	}
	require(reflect.DeepEqual(ids, want), "declared typed input order/subset")
	joined := next(ctx, turns)
	require(joined.stage == "join" && joined.Participant == "joiner" && joined.input.Kind == agents.PipelineText, "real dependent native stage")
	joined.finish <- answer{response: agents.Response{Text: "authoritative joined result"}}
	sealed(ctx, p, "join")
	if mode == agents.PipelinePartial {
		before := record(state(p), "join", "join")
		require(reflect.DeepEqual(before.Consumed, []string{"draft-join"}) && len(before.Inputs) == 1 && !state(p).Settled, "frozen partial input and held sibling")
		initial["review"].finish <- answer{response: agents.Response{Text: "late independent review"}}
		sealed(ctx, p, "review")
		require(reflect.DeepEqual(before, record(state(p), "join", "join")), "late output cannot rewrite consumed set")
	}
	// Wait for the SDK's explicit automatic final policy refusal, then submit a
	// distinct caller proposal at its exact current revision. No silent success.
	await(ctx, func() bool {
		w := state(p)
		for _, r := range w.Reports {
			if r.Host && r.Proposal.Key == "pipeline-final" {
				for _, v := range w.Results {
					if v.ReportID == r.ID && v.State == "unchanged" && v.Err == nil {
						return true
					}
				}
			}
		}
		return false
	})
	w := state(p)
	require(w.Status == agents.WorkPending, "native stages did not accept root")
	proposals <- agents.WorkStatusProposal{WorkID: "typed", Key: "verified", Kind: "completion", Content: "Go verified typed sealed inputs", Revision: w.Revision}
	out := next(ctx, p.Outcomes())
	require(out.Work.Status == agents.WorkCompleted && out.Work.Settled, "host final acceptance and physical settlement")
	done(ctx, p.Done())
	rows := team.Ledger().Entries()
	require(len(rows) == 3, "exact actual native tasks, no graph/transform aggregate charge")
	seen := map[string]bool{}
	for _, row := range rows {
		require(row.CollaborationID == p.ID() && row.WorkID == "typed" && row.AgentID != "" && !seen[row.TaskID], "ledger exact identity")
		seen[row.TaskID] = true
	}
	summary := team.Ledger().SummaryFor(agents.SpendingFilter{Correlation: agents.Correlation{CollaborationID: p.ID()}})
	require(summary.ReportedUSD == nil, "unknown total preserved")
	fmt.Printf("pipeline join=%s branches=2 typed=structured+text inputs=%d tasks=3 host=completed settled=true\n", mode, len(actual.Dependencies))
	if mode == agents.PipelineAllSettled {
		require(summary.KnownReportedUSD == .25, "synthetic known partial cost")
		fmt.Println("pipeline failed_branch=retained partial_reported_usd=0.250 total_reported_usd=unknown (offline synthetic)")
	}
	if mode == agents.PipelinePartial {
		fmt.Println("pipeline consumed=draft-join frozen=true late_branch=history no_replay=true")
	}
	collabdemo.Ledger(team, p.ID())
	runtime.KeepAlive(owners)
	return nil
}
func must[T any](v T, e error) T {
	if e != nil {
		panic(e)
	}
	return v
}
func require(ok bool, reason string) {
	if !ok {
		panic(reason)
	}
}
func next[T any](ctx context.Context, ch <-chan T) T {
	select {
	case v, ok := <-ch:
		if !ok {
			panic("early channel closure")
		}
		return v
	case <-ctx.Done():
		panic(ctx.Err())
	}
}
func done(ctx context.Context, ch <-chan struct{}) {
	select {
	case <-ch:
	case <-ctx.Done():
		panic(ctx.Err())
	}
}
func await(ctx context.Context, p func() bool) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !p() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			panic(ctx.Err())
		}
	}
}
func state(p *collab.Pipeline) agents.PipelineWorkSnapshot {
	s := p.PipelineSnapshot()
	require(len(s) == 1 && s[0].WorkID == "typed", "one exact graph/root")
	return s[0]
}
func record(w agents.PipelineWorkSnapshot, stage, kind string) agents.PipelineRecord {
	for _, r := range w.Pipeline {
		if r.StageID == stage && r.Kind == kind {
			return r
		}
	}
	return agents.PipelineRecord{}
}
func sealed(ctx context.Context, p *collab.Pipeline, stage string) {
	await(ctx, func() bool { return record(state(p), stage, "seal").ID != "" })
}
