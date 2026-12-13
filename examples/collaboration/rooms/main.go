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
	backend := must(collabfixture.NewBackend(16, script(turns)))
	bridge := must(agents.NewCollaborationBridge(agents.RoomOperations()...))
	team := must(agents.New(agents.Options{Backend: backend, Concurrency: 2, Agents: map[string]agents.AgentConfig{"same": {Provider: agents.Codex, Tools: []agents.Tool{bridge.Tool()}}}}))
	own.Team(team)
	// Same display name, distinct caller-owned SDK instances.
	writer := must(team.Start(ctx, "same"))
	own.Agent(writer)
	reviewer := must(team.Start(ctx, "same"))
	own.Agent(reviewer)
	require(writer.Status().AgentID != reviewer.Status().AgentID, "same name is not identity")
	work := make(chan collab.Work, 2)
	proposals := make(chan agents.WorkStatusProposal, 4)
	decisions := make(chan agents.CoordinatorDecision, 8)
	room := must(collab.RunRoom(ctx, collab.RunRoomOptions{MaxAdmittedWork: 2, MaxElapsed: 12 * time.Second, RoomOptions: collab.RoomOptions{Work: work, Required: []collab.ParticipantRequirement{{Participant: "writer"}, {Participant: "reviewer"}}, Groups: []agents.PeerGroup{{Name: "reviewers", Participants: []string{"reviewer"}}}, Collaboration: agents.CollaborationOptions{MaxWork: 2, EventCapacity: 512, Participants: &agents.ParticipantOptions{GroupVisibility: map[string]agents.ParticipantVisibility{"reviewers": {Coordinator: true, Participants: true}}}, Delivery: &agents.WorkDeliveryOptions{Mode: agents.WorkDeliveryOverlap, MaxActive: 2}, Coordinator: &agents.CoordinatorOptions{Decisions: decisions}, AssignedWork: &agents.AssignedWorkOptions{Proposals: proposals, StatusPolicy: func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: w.Revision}
		if r.Host {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}}}))
	own.Pattern(room)
	require(room.Bind(bridge, "writer", writer) == nil && room.Attach("writer", writer) == nil, "writer bind/attach")
	require(room.Bind(bridge, "reviewer", reviewer) == nil && room.Attach("reviewer", reviewer) == nil, "reviewer bind/attach")
	for _, id := range []string{"first", "second"} {
		work <- collab.Work{ID: id, Goal: "Exchange attributed evidence", Assignments: []collab.Assignment{{Participant: "writer", Responsibility: "author"}, {Participant: "reviewer", Responsibility: "review"}}}
		require(next(ctx, room.Admissions()).Admitted, "pair admission")
	}
	for _, id := range []string{"first", "second"} {
		native := map[string]turn{}
		for i := 0; i < 2; i++ {
			t := next(ctx, turns)
			require(t.WorkID == id, "same-instance serialization preserves work")
			native[t.Participant] = t
		}
		// Both requests are pending before either host decision. Neither proposal
		// selects the next native speaker or grants itself routing authority.
		group := must(call(ctx, native["writer"], "peer", map[string]any{"action": "propose", "key": "group", "content": "draft for " + id, "group": "reviewers"})).(agents.PeerToolResult)
		directed := must(call(ctx, native["reviewer"], "peer", map[string]any{"action": "propose", "key": "directed", "content": "review for " + id, "recipients": []string{"writer"}})).(agents.PeerToolResult)
		require(group.Receipt != nil && directed.Receipt != nil && group.Receipt.ProposalID != directed.Receipt.ProposalID, "independent immediate receipts")
		for i := 0; i < 2; i++ {
			request := next(ctx, room.CoordinatorRequests())
			require(request.Proposal.WorkID == id && request.Proposal.TaskID == native[request.Proposal.Participant].taskID, "source attribution")
			recipients := []string{}
			for _, c := range request.Proposal.Candidates {
				recipients = append(recipients, c.Participant)
			}
			decisions <- agents.CoordinatorDecision{ID: "approve-" + request.ID, RequestID: request.ID, ProposalID: request.Proposal.ProposalID, WorkID: id, Kind: "accept", Recipients: recipients, Revision: room.Snapshot().Coordinator.Revision}
			result := decisionResult(ctx, room.CoordinatorResults(), "approve-"+request.ID)
			require(result.Applied && result.Err == nil, fmt.Sprintf("host routing approval: %+v", result))
		}
		for _, alias := range []string{"writer", "reviewer"} {
			await(ctx, func() bool {
				for _, r := range room.Snapshot().Peers.Routes {
					for _, d := range r.Deliveries {
						if d.WorkID == id && d.Participant == alias && d.State == "waiting" {
							return true
						}
					}
				}
				return false
			})
			inbox := must(call(ctx, native[alias], "peer", map[string]any{"action": "receive"})).(agents.PeerToolResult).Deliveries
			require(len(inbox) == 1 && inbox[0].WorkID == id && inbox[0].AgentID == native[alias].agentID && inbox[0].Sender != alias, "exact opposite recipient inbox")
			finish(ctx, native[alias], agents.Response{Text: "native evidence for " + id})
		}
		await(ctx, func() bool { return nativeDone(state(room.Snapshot(), id)) })
		current := state(room.Snapshot(), id)
		require(current.Status == agents.WorkPending, "native does not complete work")
		proposals <- agents.WorkStatusProposal{WorkID: id, Key: "verified-" + id, Kind: "completion", Content: "host accepted both", Revision: current.Revision}
		outcome := next(ctx, room.Outcomes())
		require(outcome.Work.WorkID == id && outcome.Work.Settled && outcome.Work.Status == agents.WorkCompleted, "host pair outcome")
	}
	done(ctx, room.Done())
	require(room.Err() == nil && len(room.Snapshot().Peers.Routes) == 4, "four actual host routes")
	checkLedger(team, room.ID(), []*agents.Agent{writer, reviewer}, 4)
	fmt.Println("rooms works=2 proposals=4 routes=4 same_name_instances=distinct host=completed")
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
