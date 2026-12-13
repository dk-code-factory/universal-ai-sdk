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
	turns := make(chan turn, 32)
	backend := must(collabfixture.NewBackend(32, script(turns)))
	work := make(chan collab.Work, 4)
	proposals := make(chan agents.WorkStatusProposal, 8)
	decisions := make(chan agents.CoordinatorDecision, 8)
	options := collab.RoomOptions{Work: work, Required: []collab.ParticipantRequirement{{Participant: "writer"}}, Collaboration: agents.CollaborationOptions{MaxWork: 4, WorkTimeout: 10 * time.Second, EventCapacity: 256, Coordinator: &agents.CoordinatorOptions{Decisions: decisions}, AssignedWork: &agents.AssignedWorkOptions{Proposals: proposals, StatusPolicy: func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: w.Revision}
		if r.Host && r.Proposal.Key == "verified" {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}}

	// Install the fixed generic catalog before Start, without a Room yet.
	bridge := must(agents.NewCollaborationBridge(agents.RoomOperations()...))
	team := must(agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{"writer": {Provider: agents.Codex, Tools: []agents.Tool{bridge.Tool()}}}}))
	own.Team(team)
	writer := must(team.Start(ctx, "writer"))
	own.Agent(writer)
	room := must(collab.NewRoom(ctx, options))
	own.Pattern(room)
	require(room.Bind(bridge, "writer", writer) == nil, "bind exact preprepared instance")
	require(room.Attach("writer", writer) == nil, "Attach remains separate from Bind")

	work <- collab.Work{ID: "draft", Goal: "Draft a checked answer", Assignments: []collab.Assignment{{Participant: "writer", Responsibility: "supply evidence"}}}
	admission := next(ctx, room.Admissions())
	require(admission.Admitted && admission.WorkID == "draft" && admission.CollaborationID == room.ID(), "separate admission receipt")
	native := next(ctx, turns)
	require(native.agentID == writer.Status().AgentID && native.WorkID == "draft", "native assignment identity")
	assignment := state(room.Snapshot(), "draft").Assignments[0]
	view := must(call(ctx, native, "work", map[string]any{"action": "inspect", "assignmentId": assignment.AssignmentID, "epoch": assignment.Epoch})).(agents.WorkAssignmentView)
	receipt := must(call(ctx, native, "work", map[string]any{"action": "completion", "assignmentId": view.AssignmentID, "epoch": view.Epoch, "revision": view.Revision, "key": "claim", "content": "done"})).(agents.WorkStatusResult)
	require(receipt.Decision.Status == "", "participant cannot accept aggregate")
	refusal := next(ctx, room.WorkStatusResults())
	require(refusal.State == "unchanged" && refusal.Err == nil, "Go policy refuses model claim")
	finish(ctx, native, agents.Response{Text: "checked native answer"})
	await(ctx, func() bool { return nativeDone(state(room.Snapshot(), "draft")) })
	pending := state(room.Snapshot(), "draft")
	require(pending.Status == agents.WorkPending, "native answer is evidence only")
	proposals <- agents.WorkStatusProposal{WorkID: "draft", Key: "verified", Kind: "completion", Content: "host inspected evidence", Revision: pending.Revision}
	outcome := next(ctx, room.Outcomes())
	require(outcome.Work.Status == agents.WorkCompleted && outcome.Work.Settled && outcome.Work.Assignments[0].Outcome.Result.TaskID == native.taskID, "host accepted physical outcome")
	close(work)
	done(ctx, room.Done())
	require(room.Err() == nil, "room failure")
	eventCount := closedCount(ctx, room.Events())
	require(eventCount > 0, "distinct SDK event stream")
	require(closedCount(ctx, room.Admissions()) == 0 && closedCount(ctx, room.Outcomes()) == 0, "one admission and one outcome")
	checkLedger(team, room.ID(), []*agents.Agent{writer}, 1)
	fmt.Printf("late-binding admission=accepted model_claim=refused native=evidence host=completed settled=true events=%d\n", eventCount)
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
