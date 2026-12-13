// Offline public collaboration recipe; no runtime installation or model calls.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/collab"
	"github.com/dkropachev/universal-ai-sdk/examples/internal/collabdemo"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
	"reflect"
	"runtime"
	"time"
)

func main() { collabdemo.Main(run) }

func run(ctx context.Context, own *collabdemo.Owners) error {
	for _, cap := range []int{1, 0} {
		if err := revision(ctx, own, cap); err != nil {
			return err
		}
	}
	return nil
}
func revision(ctx context.Context, own *collabdemo.Owners, cap int) error {
	turns := make(chan turn, 8)
	backend := must(collabfixture.NewBackend(4, script(turns)))
	work := make(chan collab.Work, 1)
	control := make(chan collab.Control, 1)
	decisions := make(chan agents.CoordinatorDecision, 8)
	proposals := make(chan agents.WorkStatusProposal, 2)
	// Both initial responsibilities are real assignments; author and reviewer are
	// fixed by this actual Connection recipe, not inferred from model messages.
	connection := must(collab.RunConnection(ctx, collab.RunConnectionOptions{MaxAdmittedWork: 1, MaxElapsed: 12 * time.Second, ConnectionOptions: collab.ConnectionOptions{Participants: [2]string{"author", "reviewer"}, Work: work, Control: control, ReviewRevise: &agents.ReviewReviseOptions{Author: "author", Reviewer: "reviewer", MaxRevisions: &cap, Exhaustion: "await_policy"}, Collaboration: agents.CollaborationOptions{WorkTimeout: 10 * time.Second, Coordinator: &agents.CoordinatorOptions{Decisions: decisions}, AssignedWork: &agents.AssignedWorkOptions{Proposals: proposals, StatusPolicy: func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: w.Revision}
		if r.Host && r.Proposal.Key == "verified" {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}}}))
	own.Pattern(connection)
	configs := map[string]agents.AgentConfig{}
	for _, alias := range []string{"author", "reviewer"} {
		configs[alias] = agents.AgentConfig{Provider: agents.Codex, Tools: must(connection.Tools(alias, agents.ConnectionOperations()...))}
	}
	team := must(agents.New(agents.Options{Backend: backend, Concurrency: 2, Agents: configs}))
	own.Team(team)
	owners := []*agents.Agent{}
	for _, alias := range []string{"author", "reviewer"} {
		a := must(team.Start(ctx, alias))
		own.Agent(a)
		owners = append(owners, a)
		require(connection.Attach(alias, a) == nil, "attach")
	}
	work <- collab.Work{ID: "revision", Goal: "Review an immutable author artifact", Assignments: []collab.Assignment{{Participant: "author", Responsibility: "draft"}, {Participant: "reviewer", Responsibility: "review"}}}
	require(next(ctx, connection.Admissions()).Admitted, "valid pair admission")
	native := map[string]turn{}
	for i := 0; i < 2; i++ {
		t := next(ctx, turns)
		native[t.Participant] = t
	}
	originalDeadline := state(connection.Snapshot(), "revision").Deadline
	_, rejected := call(ctx, native["author"], "peer", map[string]any{"action": "propose", "key": "bypass", "content": "untyped artifact", "recipients": []string{"reviewer"}})
	require(errors.Is(rejected, agents.ErrReviewRevise), "ordinary peer cannot bypass recipe")
	must(call(ctx, native["author"], "review_revise", map[string]any{"action": "artifact", "key": "original", "content": "first artifact"}))
	artifact := next(ctx, connection.CoordinatorRequests())
	require(artifact.Proposal.TaskID == native["author"].taskID && artifact.Proposal.AgentID == native["author"].agentID && artifact.Proposal.ReviewRevise.Kind == "artifact", "actual author artifact identity")
	decisions <- agents.CoordinatorDecision{ID: "deliver-artifact", RequestID: artifact.ID, ProposalID: artifact.Proposal.ProposalID, WorkID: "revision", Kind: "accept", Recipients: []string{"reviewer"}, Revision: artifact.Revision}
	require(decisionResult(ctx, connection.CoordinatorResults(), "deliver-artifact").Applied, "host approves original delivery")
	await(ctx, func() bool { return waiting(connection.Snapshot(), "reviewer") })
	delivered := must(call(ctx, native["reviewer"], "peer", map[string]any{"action": "receive"})).(agents.PeerToolResult).Deliveries
	require(len(delivered) == 1 && delivered[0].ProposalID == artifact.Proposal.ProposalID && delivered[0].SenderTaskID == native["author"].taskID, "review only actual delivered artifact")
	must(call(ctx, native["reviewer"], "review_revise", map[string]any{"action": "review", "key": "evidence", "content": "needs an exact correction", "artifact": artifact.Proposal.ProposalID}))
	review := next(ctx, connection.CoordinatorRequests())
	require(review.Proposal.ReviewRevise.ArtifactID == artifact.Proposal.ProposalID && review.Proposal.ReviewRevise.RootID == artifact.RootID, "review evidence references artifact")
	decisions <- agents.CoordinatorDecision{ID: "repair", RequestID: review.ID, ProposalID: review.Proposal.ProposalID, WorkID: "revision", Kind: "request_repair", RepairTarget: &agents.ReviewRepairTarget{ArtifactID: artifact.Proposal.ProposalID, EvidenceID: review.Proposal.ProposalID}, Guidance: "host approved exact correction", Revision: connection.Snapshot().Coordinator.Revision}
	result := decisionResult(ctx, connection.CoordinatorResults(), "repair")
	if cap == 0 {
		require(!result.Applied && errors.Is(result.Err, agents.ErrReviewReviseExhausted), "zero cap explicitly exhausts without success")
		w := state(connection.Snapshot(), "revision")
		require(w.ReviewRevise.Phase == "exhausted" && w.ReviewRevise.Revisions == 0 && w.Status == agents.WorkPending && w.Deadline.Equal(originalDeadline), "exhaustion preserves original lifetime and host authority")
		for _, alias := range []string{"author", "reviewer"} {
			finish(ctx, native[alias], agents.Response{Text: "available partial evidence"})
		}
		await(ctx, func() bool { return nativeDone(state(connection.Snapshot(), "revision")) })
		control <- collab.Control{CancelWorkID: "revision"}
		outcome := next(ctx, connection.Outcomes())
		require(outcome.Work.Status == agents.WorkCancelled && outcome.Work.Settled, "explicit host cancellation after exhaustion")
		fmt.Println("review-revise cap=0 further_repair=exhausted deadline=original host=cancelled")
	} else {
		require(result.Applied && result.Err == nil, "host-authorized bounded repair")
		await(ctx, func() bool { return waiting(connection.Snapshot(), "author") })
		guidance := must(call(ctx, native["author"], "peer", map[string]any{"action": "receive"})).(agents.PeerToolResult).Deliveries
		require(len(guidance) == 1 && guidance[0].Repair != nil && guidance[0].Repair.RootID == artifact.RootID && guidance[0].Repair.ParentID == artifact.ID && guidance[0].Repair.RootDeadline.Equal(artifact.RootDeadline), "causal original-author guidance")
		historical := connection.Snapshot().Coordinator.Records[0]
		repairID := guidance[0].Repair.RequestID
		must(call(ctx, native["author"], "review_revise", map[string]any{"action": "repair", "key": "child", "content": "corrected immutable child", "request": repairID}))
		child := next(ctx, connection.CoordinatorRequests())
		ref := child.Proposal.ReviewRevise
		require(child.RootID == artifact.RootID && child.ParentID == repairID && child.Attempt == 1 && child.RootDeadline.Equal(artifact.RootDeadline) && child.Proposal.TaskID == native["author"].taskID && ref.Revision == 1 && ref.RepairID == repairID && ref.EvidenceID == review.Proposal.ProposalID && ref.DecisionID == "repair" && ref.Guidance == "host approved exact correction", "child causal lineage")
		decisions <- agents.CoordinatorDecision{ID: "deliver-child", RequestID: child.ID, ProposalID: child.Proposal.ProposalID, WorkID: "revision", Kind: "accept", Recipients: []string{"reviewer"}, Revision: connection.Snapshot().Coordinator.Revision}
		require(decisionResult(ctx, connection.CoordinatorResults(), "deliver-child").Applied, "host child approval")
		await(ctx, func() bool { return waiting(connection.Snapshot(), "reviewer") })
		finalDelivery := must(call(ctx, native["reviewer"], "peer", map[string]any{"action": "receive"})).(agents.PeerToolResult).Deliveries
		require(len(finalDelivery) == 1 && finalDelivery[0].ProposalID == child.Proposal.ProposalID, "actual repaired child delivery")
		must(call(ctx, native["reviewer"], "review_revise", map[string]any{"action": "review", "key": "final", "content": "exact child is acceptable", "artifact": child.Proposal.ProposalID}))
		final := next(ctx, connection.CoordinatorRequests())
		decisions <- agents.CoordinatorDecision{ID: "no-more-routing", RequestID: final.ID, ProposalID: final.Proposal.ProposalID, WorkID: "revision", Kind: "reject", Revision: connection.Snapshot().Coordinator.Revision}
		require(decisionResult(ctx, connection.CoordinatorResults(), "no-more-routing").Applied, "host rejects further routing")
		for _, alias := range []string{"author", "reviewer"} {
			finish(ctx, native[alias], agents.Response{Text: "native done"})
		}
		await(ctx, func() bool { return nativeDone(state(connection.Snapshot(), "revision")) })
		w := state(connection.Snapshot(), "revision")
		require(w.Status == agents.WorkPending && w.ReviewRevise.Revisions == 1 && w.Deadline.Equal(originalDeadline) && reflect.DeepEqual(historical, connection.Snapshot().Coordinator.Records[0]), "repair history and host authority")
		proposals <- agents.WorkStatusProposal{WorkID: "revision", Key: "verified", Kind: "completion", Content: "host independently accepts corrected evidence", Revision: w.Revision}
		outcome := next(ctx, connection.Outcomes())
		require(outcome.Work.Status == agents.WorkCompleted && outcome.Work.Settled, "Go accepts semantic result")
		fmt.Println("review-revise cap=1 child=causal history=immutable revisions=1 host=completed")
	}
	done(ctx, connection.Done())
	checkLedger(team, connection.ID(), owners, 2)
	fmt.Println("review-revise untyped_peer=rejected native_answers=evidence")
	return nil
}
func waiting(s agents.CollaborationSnapshot, alias string) bool {
	for _, r := range s.Peers.Routes {
		for _, d := range r.Deliveries {
			if d.Participant == alias && d.State == "waiting" {
				return true
			}
		}
	}
	return false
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
