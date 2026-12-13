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
	turns := make(chan turn, 16)
	backend := must(collabfixture.NewBackend(8, script(turns)))
	work := make(chan collab.Work, 1)
	decisions := make(chan agents.CoordinatorDecision, 4)
	proposals := make(chan agents.WorkStatusProposal, 2)
	room := must(collab.NewRoom(ctx, collab.RoomOptions{Work: work, Required: []collab.ParticipantRequirement{{Participant: "writer"}, {Participant: "reviewer"}}, Groups: []agents.PeerGroup{{Name: "reviewers", Participants: []string{"reviewer"}}}, Collaboration: agents.CollaborationOptions{WorkTimeout: 10 * time.Second, Coordinator: &agents.CoordinatorOptions{Decisions: decisions}, AssignedWork: &agents.AssignedWorkOptions{Proposals: proposals, StatusPolicy: func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: w.Revision}
		if r.Host {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}}))
	own.Pattern(room)
	configs := map[string]agents.AgentConfig{}
	for _, alias := range []string{"writer", "reviewer"} {
		configs[alias] = agents.AgentConfig{Provider: agents.Codex, Tools: must(room.Tools(alias))}
	}
	team := must(agents.New(agents.Options{Backend: backend, Concurrency: 1, ProviderConcurrency: map[agents.Provider]int{agents.Codex: 1}, Agents: configs}))
	own.Team(team)
	owners := []*agents.Agent{}
	for _, alias := range []string{"writer", "reviewer"} {
		a := must(team.Start(ctx, alias))
		own.Agent(a)
		owners = append(owners, a)
		require(room.Attach(alias, a) == nil, "attach")
	}
	work <- collab.Work{ID: "routing", Goal: "Ask for a review", Assignments: []collab.Assignment{{Participant: "writer", Responsibility: "propose review"}}}
	require(next(ctx, room.Admissions()).Admitted, "admission")
	source := next(ctx, turns)
	originalDeadline := state(room.Snapshot(), "routing").Deadline
	must(call(ctx, source, "peer", map[string]any{"action": "propose", "key": "old", "content": "old review request", "group": "reviewers"}))
	old := next(ctx, room.CoordinatorRequests())
	require(room.Core().SetPeerGroup("reviewers", "writer") == nil, "host changed relevant group")
	// Deliberately send the original exact view after a relevant host change.
	decisions <- agents.CoordinatorDecision{ID: "stale", RequestID: old.ID, ProposalID: old.Proposal.ProposalID, WorkID: "routing", Kind: "accept", Recipients: []string{"reviewer"}, Revision: old.Revision}
	stale := decisionResult(ctx, room.CoordinatorResults(), "stale")
	require(!stale.Applied && stale.Err != nil && len(backend.Calls()) == 1, "stale routing creates no recipient task")
	require(room.Core().SetPeerGroup("reviewers", "reviewer") == nil, "restore explicit group")
	must(call(ctx, source, "peer", map[string]any{"action": "propose", "key": "fresh", "content": "current review request", "group": "reviewers"}))
	request := next(ctx, room.CoordinatorRequests())
	require(request.Proposal.AgentID == source.agentID && request.Proposal.TaskID == source.taskID && request.Proposal.WorkID == "routing", "SDK source is authoritative")
	decisions <- agents.CoordinatorDecision{ID: "fresh", RequestID: request.ID, ProposalID: request.Proposal.ProposalID, WorkID: "routing", Kind: "accept", Recipients: []string{"reviewer"}, Revision: request.Revision}
	result := decisionResult(ctx, room.CoordinatorResults(), "fresh")
	require(result.Applied && result.Err == nil, "fresh exact code decision")
	finish(ctx, source, agents.Response{Text: "writer evidence"})
	recipient := next(ctx, turns)
	require(recipient.Participant == "reviewer" && recipient.agentID != source.agentID, "approved counterpart native turn")
	var delivery agents.PeerDelivery
	require(json.Unmarshal([]byte(recipient.prompt), &delivery) == nil && delivery.SenderTaskID == source.taskID && delivery.ProposalID == request.Proposal.ProposalID, "actual fallback delivery lineage")
	finish(ctx, recipient, agents.Response{Text: "review evidence"})
	await(ctx, func() bool {
		return room.Snapshot().Peers.Routes[1].State == "completed" && nativeDone(state(room.Snapshot(), "routing"))
	})
	current := state(room.Snapshot(), "routing")
	require(current.Deadline.Equal(originalDeadline) && !request.RootDeadline.After(originalDeadline), "routing cannot extend original deadline")
	proposals <- agents.WorkStatusProposal{WorkID: "routing", Key: "verified", Kind: "completion", Content: "host accepted review", Revision: current.Revision}
	require(next(ctx, room.Outcomes()).Work.Status == agents.WorkCompleted, "host acceptance")
	close(work)
	done(ctx, room.Done())
	checkLedger(team, room.ID(), owners, 2)
	fmt.Println("code-coordinator stale=rejected stale_recipient_tasks=0 fresh=approved deadline=original native_slots=1 host=completed")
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
