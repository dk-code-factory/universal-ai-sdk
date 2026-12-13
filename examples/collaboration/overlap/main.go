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
	"sync"
	"time"
)

func main() { collabdemo.Main(run) }

func run(ctx context.Context, own *collabdemo.Owners) error {
	for _, mode := range []agents.WorkDeliveryMode{agents.WorkDeliveryFIFO, agents.WorkDeliveryOverlap} {
		if err := delivery(ctx, own, mode); err != nil {
			return err
		}
	}
	return nil
}
func delivery(ctx context.Context, own *collabdemo.Owners, mode agents.WorkDeliveryMode) error {
	turns := make(chan turn, 8)
	var mu sync.Mutex
	running := map[string]int{}
	maxRunning := map[string]int{}
	nativeScript := script(turns)
	backend := must(collabfixture.NewBackend(8, func(ctx context.Context, r agents.Request, emit func(agents.Event)) (agents.Response, error) {
		mu.Lock()
		running[r.AgentID]++
		if running[r.AgentID] > maxRunning[r.AgentID] {
			maxRunning[r.AgentID] = running[r.AgentID]
		}
		mu.Unlock()
		defer func() { mu.Lock(); running[r.AgentID]--; mu.Unlock() }()
		return nativeScript(ctx, r, emit)
	}))
	work := make(chan collab.Work, 2)
	proposals := make(chan agents.WorkStatusProposal, 4)
	decisions := make(chan agents.CoordinatorDecision, 2)
	active := 2
	if mode == agents.WorkDeliveryFIFO {
		active = 1
	}
	room := must(collab.NewRoom(ctx, collab.RoomOptions{Work: work, Required: []collab.ParticipantRequirement{{Participant: "a"}, {Participant: "b"}}, Collaboration: agents.CollaborationOptions{WorkTimeout: 10 * time.Second, Delivery: &agents.WorkDeliveryOptions{Mode: mode, MaxActive: active}, Coordinator: &agents.CoordinatorOptions{Decisions: decisions}, AssignedWork: &agents.AssignedWorkOptions{Proposals: proposals, StatusPolicy: func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: w.Revision}
		if r.Host {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}}))
	own.Pattern(room)
	configs := map[string]agents.AgentConfig{}
	for _, alias := range []string{"a", "b"} {
		configs[alias] = agents.AgentConfig{Provider: agents.Codex, Tools: must(room.Tools(alias))}
	}
	team := must(agents.New(agents.Options{Backend: backend, Concurrency: 2, Agents: configs}))
	own.Team(team)
	owners := []*agents.Agent{}
	for _, alias := range []string{"a", "b"} {
		a := must(team.Start(ctx, alias))
		own.Agent(a)
		owners = append(owners, a)
		require(room.Attach(alias, a) == nil, "attach")
	}
	work <- collab.Work{ID: "first", Goal: "Hold original a turn", Assignments: []collab.Assignment{{Participant: "a", Responsibility: "first"}}}
	require(next(ctx, room.Admissions()).Admitted, "first admission")
	first := next(ctx, turns)
	require(first.Participant == "a" && first.WorkID == "first", "first actual execution")
	work <- collab.Work{ID: "second", Goal: "Share a, allow independent b", Assignments: []collab.Assignment{{Participant: "a", Responsibility: "second a"}, {Participant: "b", Responsibility: "second b"}}}
	require(next(ctx, room.Admissions()).Admitted, "second admission")
	second := map[string]turn{}
	if mode == agents.WorkDeliveryOverlap {
		b := next(ctx, turns)
		require(b.Participant == "b" && b.WorkID == "second" && team.Status().Running == 2, "distinct instances really overlap")
		second["b"] = b
	} else {
		s := room.Snapshot().Delivery
		require(s.Pending == 1 && s.Work[1].ActivationSequence == 0, "FIFO accepted second but did not activate")
		select {
		case <-turns:
			panic("FIFO executed before first token settlement")
		default:
		}
	}
	before := room.Snapshot().Delivery
	require(before.Work[0].AdmissionSequence < before.Work[1].AdmissionSequence, "actual admission sequence")
	finish(ctx, first, agents.Response{Text: "first native answer"})
	await(ctx, func() bool { return nativeDone(state(room.Snapshot(), "first")) })
	require(state(room.Snapshot(), "first").Status == agents.WorkPending, "first native answer retains host token")
	if mode == agents.WorkDeliveryOverlap {
		a := next(ctx, turns)
		require(a.Participant == "a" && a.WorkID == "second" && a.agentID == first.agentID && a.taskID != first.taskID, "shared instance serializes distinct work")
		second["a"] = a
	} else {
		require(room.Snapshot().Delivery.Work[1].ActivationSequence == 0, "native finish cannot release FIFO host token")
	}
	phase := room.Snapshot().Delivery.Work[1].Phase
	fmt.Printf("overlap mode=%s first_native=finished first_host=pending second_before_host=%s\n", mode, phase)
	w := state(room.Snapshot(), "first")
	proposals <- agents.WorkStatusProposal{WorkID: "first", Key: "accept-first", Kind: "completion", Content: "Go accepted first", Revision: w.Revision}
	require(next(ctx, room.Outcomes()).Work.WorkID == "first", "first semantic and physical settlement")
	if mode == agents.WorkDeliveryFIFO {
		for i := 0; i < 2; i++ {
			t := next(ctx, turns)
			require(t.WorkID == "second", "no cross-work native turn")
			second[t.Participant] = t
		}
	}
	require(len(second) == 2, "both actual second assignments")
	for _, alias := range []string{"a", "b"} {
		finish(ctx, second[alias], agents.Response{Text: "second " + alias})
	}
	await(ctx, func() bool { return nativeDone(state(room.Snapshot(), "second")) })
	w = state(room.Snapshot(), "second")
	proposals <- agents.WorkStatusProposal{WorkID: "second", Key: "accept-second", Kind: "completion", Content: "Go accepted second", Revision: w.Revision}
	require(next(ctx, room.Outcomes()).Work.WorkID == "second", "second settlement")
	close(work)
	done(ctx, room.Done())
	mu.Lock()
	for _, n := range maxRunning {
		require(n == 1, "per-instance native overlap")
	}
	mu.Unlock()
	checkLedger(team, room.ID(), owners, 3)
	fmt.Printf("overlap mode=%s works=2 native_tasks=3 shared_instance_max=1 host=completed\n", mode)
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
