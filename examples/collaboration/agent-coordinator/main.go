// Offline public collaboration recipe; no runtime installation or model calls.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/collab"
	"github.com/dkropachev/universal-ai-sdk/examples/internal/collabdemo"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
	"runtime"
	"time"
)

func main() { collabdemo.Main(run) }

func run(ctx context.Context, own *collabdemo.Owners) error {
	for _, allow := range []bool{false, true} {
		if err := suggestion(ctx, own, allow); err != nil {
			return err
		}
	}
	return nil
}
func suggestion(ctx context.Context, own *collabdemo.Owners, allow bool) error {
	turns := make(chan turn, 8)
	backend := must(collabfixture.NewBackend(4, script(turns)))
	work := make(chan collab.Work, 1)
	proposals := make(chan agents.WorkStatusProposal, 2)
	room := must(collab.NewRoom(ctx, collab.RoomOptions{Work: work, Required: []collab.ParticipantRequirement{{Participant: "writer"}, {Participant: "reviewer"}}, Collaboration: agents.CollaborationOptions{WorkTimeout: 10 * time.Second, Coordinator: &agents.CoordinatorOptions{}, AssignedWork: &agents.AssignedWorkOptions{Proposals: proposals, StatusPolicy: func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: w.Revision}
		if r.Host || (allow && r.Supervisor) {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}}))
	own.Pattern(room)
	configs := map[string]agents.AgentConfig{"supervisor": {Provider: agents.Codex, OutputSchema: agents.CoordinatorOutputSchema()}}
	for _, alias := range []string{"writer", "reviewer"} {
		configs[alias] = agents.AgentConfig{Provider: agents.Codex, Tools: must(room.Tools(alias))}
	}
	team := must(agents.New(agents.Options{Backend: backend, Concurrency: 2, Agents: configs}))
	own.Team(team)
	owners := []*agents.Agent{}
	for _, alias := range []string{"writer", "reviewer"} {
		a := must(team.Start(ctx, alias))
		own.Agent(a)
		owners = append(owners, a)
		require(room.Attach(alias, a) == nil, "attach")
	}
	// The caller starts a separate instance with its fixed structured schema.
	supervisor := must(team.Start(ctx, "supervisor"))
	own.Agent(supervisor)
	owners = append(owners, supervisor)
	require(room.Core().AttachSupervisor("coordinator", supervisor, agents.SupervisorOptions{MaxTurns: 2, MaxTurnsPerRoot: 1, AllowStatusSuggestions: true}) == nil, "dedicated supervisor attach")
	work <- collab.Work{ID: "suggestion", Goal: "Request a supervisor suggestion", Assignments: []collab.Assignment{{Participant: "writer", Responsibility: "offer evidence"}}}
	require(next(ctx, room.Admissions()).Admitted, "admission")
	source := next(ctx, turns)
	receipt := must(call(ctx, source, "peer", map[string]any{"action": "propose", "key": "review", "content": "please review", "recipients": []string{"reviewer"}})).(agents.PeerToolResult)
	require(receipt.Receipt != nil, "immediate native receipt")
	model := next(ctx, turns)
	require(model.Participant == "coordinator" && model.agentID == supervisor.Status().AgentID && model.agentID != source.agentID, "separate real supervisor instance")
	var prepared agents.SupervisorRequest
	require(json.Unmarshal([]byte(model.prompt), &prepared) == nil && prepared.Status != nil, "actual schema-prepared prompt")
	request := prepared.Request
	response := agents.SupervisorResponse{Version: 1, RequestID: request.ID, RootID: request.RootID, ParentID: request.ParentID, ProposalID: request.Proposal.ProposalID, WorkID: request.Proposal.WorkID, Attempt: request.Attempt, Deadline: request.Deadline, RootDeadline: request.RootDeadline, Revision: request.Revision, Decision: agents.SupervisorDecision{ID: "suggest-stop", Kind: "stop"}, Status: &agents.SupervisorStatusSuggestion{Key: "model-complete", Kind: "completion", Content: "done", Revision: prepared.Status.Revision}}
	finish(ctx, model, agents.Response{Structured: must(json.Marshal(response)), Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.5)}})
	result := next(ctx, room.SupervisorResults())
	require(result.Err == nil && result.Decision != nil && result.Decision.Applied && result.Decision.Err == nil && len(result.Turns) == 1 && result.Turns[0].Outcome.Result.TaskID == model.taskID, "real C4 invokes C3, not model-only authority")
	policy := next(ctx, room.WorkStatusResults())
	require(policy.Err == nil, "host status policy")
	current := state(room.Snapshot(), "suggestion")
	if allow {
		require(policy.State == "committed" && current.Status == agents.WorkCompleted && !current.Settled, "Go policy may accept while native physically held")
	} else {
		require(policy.State == "unchanged" && current.Status == agents.WorkPending && len(current.Reports) == 1 && current.Reports[0].Supervisor, "Go policy refuses supervisor suggestion")
		fmt.Println("agent-coordinator policy=refuse suggestion=unchanged discussion=stopped aggregate=pending")
		finish(ctx, source, agents.Response{Text: "writer evidence", Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.125)}})
		await(ctx, func() bool { return nativeDone(state(room.Snapshot(), "suggestion")) })
		current = state(room.Snapshot(), "suggestion")
		proposals <- agents.WorkStatusProposal{WorkID: "suggestion", Key: "host-verified", Kind: "completion", Content: "separately accepted by Go", Revision: current.Revision}
	}
	outcome := next(ctx, room.Outcomes())
	require(outcome.Work.Status == agents.WorkCompleted && outcome.Work.Settled, "host-authoritative supervisor outcome")
	close(work)
	done(ctx, room.Done())
	checkLedger(team, room.ID(), owners, 2)
	summary := team.Ledger().SummaryFor(agents.SpendingFilter{RunID: team.RunID(), Agent: "supervisor"})
	require(summary.Tasks == 1 && summary.ReportedUSD != nil && *summary.ReportedUSD == .5, "supervisor cost stays in own configured-name domain")
	mode := "refuse"
	if allow {
		mode = "accept"
	}
	fmt.Printf("agent-coordinator policy=%s supervisor=distinct supervisor_tasks=%d supervisor_usd=%.3f aggregate=completed\n", mode, summary.Tasks, *summary.ReportedUSD)
	return nil
}

// This bounded command port belongs only to the offline native script. Tools
// execute on the Script stack with the original Backend.Run context; the host
// receives copied identities and never retains an invocation context or handler.
type command struct {
	operation string
	input     any
	response  *agents.Response
	event     *agents.Event
	reply     chan reply
}
type reply struct {
	value any
	err   error
}
type turn struct {
	agents.Correlation
	agentID, taskID, prompt string
	commands                chan command
}

func script(turns chan<- turn) collabfixture.Script {
	return func(ctx context.Context, r agents.Request, emit func(agents.Event)) (agents.Response, error) {
		t := turn{Correlation: r.Correlation, agentID: r.AgentID, taskID: r.TaskID, prompt: r.Prompt, commands: make(chan command, 2)}
		select {
		case turns <- t:
		case <-ctx.Done():
			return agents.Response{Text: "interrupted partial"}, ctx.Err()
		}
		for {
			select {
			case <-ctx.Done():
				return agents.Response{Text: "interrupted partial"}, ctx.Err()
			case c := <-t.commands:
				if c.response != nil {
					return *c.response, nil
				}
				if c.event != nil {
					emit(*c.event)
					c.reply <- reply{}
					continue
				}
				name := "collaboration_" + c.operation
				input := c.input
				for _, tool := range r.Agent.Tools {
					if tool.Name == "collaboration" {
						name = "collaboration"
						input = map[string]any{"operation": c.operation, "input": c.input}
						break
					}
				}
				data, err := json.Marshal(input)
				if err != nil {
					c.reply <- reply{err: err}
					continue
				}
				value, err := collabfixture.ExecuteTool(ctx, r, name, data)
				c.reply <- reply{value: value, err: err}
			}
		}
	}
}
func call(ctx context.Context, t turn, operation string, input any) (any, error) {
	response := make(chan reply, 1)
	select {
	case t.commands <- command{operation: operation, input: input, reply: response}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	r := next(ctx, response)
	return r.value, r.err
}
func finish(ctx context.Context, t turn, r agents.Response) {
	select {
	case t.commands <- command{response: &r}:
	case <-ctx.Done():
		panic(ctx.Err())
	}
}
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
func require(ok bool, message string) {
	if !ok {
		panic(message)
	}
}
func next[T any](ctx context.Context, ch <-chan T) T {
	select {
	case v, ok := <-ch:
		if !ok {
			panic("unexpected output closure")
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

// Await checks actual copied public state; it neither changes the clock nor
// infers completion from a delay. Every loop is bounded by the recipe context.
func await(ctx context.Context, condition func() bool) {
	for !condition() {
		select {
		case <-ctx.Done():
			panic(ctx.Err())
		default:
			runtime.Gosched()
		}
	}
}
func state(s agents.CollaborationSnapshot, id string) agents.AssignedWorkSnapshot {
	for _, work := range s.AssignedWork {
		if work.WorkID == id {
			return work
		}
	}
	panic("missing work " + id)
}
func nativeDone(w agents.AssignedWorkSnapshot) bool {
	for _, a := range w.Assignments {
		if a.Outcome == nil {
			return false
		}
	}
	return true
}
func closedCount[T any](ctx context.Context, ch <-chan T) int {
	n := 0
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return n
			}
			n++
		case <-ctx.Done():
			panic(ctx.Err())
		}
	}
}
func decisionResult(ctx context.Context, ch <-chan agents.CoordinatorResult, id string) agents.CoordinatorResult {
	for {
		r := next(ctx, ch)
		if r.Decision.ID == id {
			return r
		}
	}
}
func checkLedger(team *agents.Orchestrator, id string, owners []*agents.Agent, want int) {
	results := map[string]agents.Result{}
	for _, a := range owners {
		for _, o := range a.Results() {
			if o.Result.CollaborationID == id {
				_, duplicate := results[o.Result.TaskID]
				require(!duplicate, "duplicate task result")
				results[o.Result.TaskID] = o.Result
			}
		}
	}
	require(len(results) == want, "accepted task count")
	seen := map[string]bool{}
	for _, row := range team.Ledger().Entries() {
		if row.CollaborationID != id {
			continue
		}
		r, ok := results[row.TaskID]
		require(ok && !seen[row.TaskID] && r.AgentID == row.AgentID && r.Correlation == row.Correlation && row.RunID == team.RunID(), "ledger task correlation")
		seen[row.TaskID] = true
	}
	require(len(seen) == want, "accepted ledger row count")
	collabdemo.Ledger(team, id)
}
