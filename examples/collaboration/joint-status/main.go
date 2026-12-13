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
	turns := make(chan turn, 8)
	backend := must(collabfixture.NewBackend(4, script(turns)))
	work := make(chan collab.Work, 1)
	decisions := make(chan agents.CoordinatorDecision, 2)
	proposals := make(chan agents.WorkStatusProposal, 2)
	room := must(collab.NewRoom(ctx, collab.RoomOptions{Work: work, Required: []collab.ParticipantRequirement{{Participant: "author"}, {Participant: "reviewer"}}, Collaboration: agents.CollaborationOptions{WorkTimeout: 10 * time.Second, Coordinator: &agents.CoordinatorOptions{Decisions: decisions}, AssignedWork: &agents.AssignedWorkOptions{Proposals: proposals, StatusPolicy: func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: w.Revision}
		if r.Host && r.Proposal.Key == "verified" {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}}))
	own.Pattern(room)
	configs := map[string]agents.AgentConfig{}
	for _, alias := range []string{"author", "reviewer"} {
		configs[alias] = agents.AgentConfig{Provider: agents.Codex, Tools: must(room.Tools(alias))}
	}
	team := must(agents.New(agents.Options{Backend: backend, Concurrency: 2, Agents: configs}))
	own.Team(team)
	owners := []*agents.Agent{}
	for _, alias := range []string{"author", "reviewer"} {
		a := must(team.Start(ctx, alias))
		own.Agent(a)
		owners = append(owners, a)
		require(room.Attach(alias, a) == nil, "attach")
	}
	work <- collab.Work{ID: "joint", Goal: "Obtain two independent reports", Assignments: []collab.Assignment{{Participant: "author", Responsibility: "draft"}, {Participant: "reviewer", Responsibility: "review"}}}
	require(next(ctx, room.Admissions()).Admitted, "admission")
	native := map[string]turn{}
	for i := 0; i < 2; i++ {
		t := next(ctx, turns)
		native[t.Participant] = t
	}
	for _, alias := range []string{"author", "reviewer"} {
		t := native[alias]
		w := state(room.Snapshot(), "joint")
		var a agents.WorkAssignmentSnapshot
		for _, candidate := range w.Assignments {
			if candidate.AgentID == t.agentID {
				a = candidate
			}
		}
		view := must(call(ctx, t, "work", map[string]any{"action": "inspect", "assignmentId": a.AssignmentID, "epoch": a.Epoch})).(agents.WorkAssignmentView)
		must(call(ctx, t, "work", map[string]any{"action": "completion", "assignmentId": view.AssignmentID, "epoch": view.Epoch, "revision": view.Revision, "key": "claim-" + alias, "content": "done"}))
		refused := next(ctx, room.WorkStatusResults())
		require(refused.State == "unchanged" && refused.Err == nil, "Go policy refuses both completion claims")
	}
	current := state(room.Snapshot(), "joint")
	require(current.Status == agents.WorkPending && len(current.Reports) == 2 && current.Reports[0].TaskID != current.Reports[1].TaskID && current.Reports[0].Proposal.Content == current.Reports[1].Proposal.Content, "identical words do not merge reports or status")
	// A code C3 stop ends the discussion; it has no aggregate W1 authority.
	must(call(ctx, native["author"], "coordinate", map[string]any{"action": "state", "key": "discussion", "effects": agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "author", Values: map[string]string{"next": "host"}}}}}))
	request := next(ctx, room.CoordinatorRequests())
	decisions <- agents.CoordinatorDecision{ID: "stop-discussion", RequestID: request.ID, ProposalID: request.Proposal.ProposalID, WorkID: "joint", Kind: "stop", Revision: request.Revision}
	stopped := decisionResult(ctx, room.CoordinatorResults(), "stop-discussion")
	require(stopped.Applied && stopped.Err == nil && state(room.Snapshot(), "joint").Status == agents.WorkPending, "discussion stop is not host completion")
	fmt.Println("joint-status reports=2 text=identical discussion=stopped aggregate=pending")
	for _, alias := range []string{"author", "reviewer"} {
		finish(ctx, native[alias], agents.Response{Text: "done"})
	}
	await(ctx, func() bool { return nativeDone(state(room.Snapshot(), "joint")) })
	require(state(room.Snapshot(), "joint").Status == agents.WorkPending, "native completion cannot accept work")
	fmt.Println("joint-status native=finished aggregate=pending agents=open")
	current = state(room.Snapshot(), "joint")
	proposals <- agents.WorkStatusProposal{WorkID: "joint", Key: "verified", Kind: "completion", Content: "host independently verified", Revision: current.Revision}
	outcome := next(ctx, room.Outcomes())
	require(outcome.Work.Status == agents.WorkCompleted && outcome.Work.Settled, "explicit host completion")
	close(work)
	done(ctx, room.Done())
	checkLedger(team, room.ID(), owners, 2)
	for _, a := range owners {
		require(!a.Status().Closed, "borrowed Agent prematurely closed")
		require(a.Close() == nil, "caller Agent.Close")
	}
	fmt.Println("joint-status host=completed settled=true caller_agents=closed")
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
