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
	observed := make(chan agents.Event, 16)
	work := make(chan collab.Work, 2)
	proposals := make(chan agents.WorkStatusProposal, 4)
	decisions := make(chan agents.CoordinatorDecision, 2)
	room := must(collab.NewRoom(ctx, collab.RoomOptions{Work: work, Required: []collab.ParticipantRequirement{{Participant: "a"}, {Participant: "b"}}, Collaboration: agents.CollaborationOptions{WorkTimeout: 10 * time.Second, Delivery: &agents.WorkDeliveryOptions{Mode: agents.WorkDeliveryOverlap, MaxActive: 2}, Coordinator: &agents.CoordinatorOptions{Decisions: decisions}, AssignedWork: &agents.AssignedWorkOptions{Proposals: proposals, StatusPolicy: func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: w.Revision}
		if r.Host {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}}))
	own.Pattern(room)
	schema := map[string]any{"type": "object", "properties": map[string]any{"count": map[string]any{"type": "integer"}}, "required": []string{"count"}, "additionalProperties": false}
	configs := map[string]agents.AgentConfig{}
	for _, alias := range []string{"a", "b"} {
		configs[alias] = agents.AgentConfig{Provider: agents.Codex, Tools: must(room.Tools(alias)), StreamOutput: true, OutputSchema: schema}
	}
	team := must(agents.New(agents.Options{Backend: backend, Concurrency: 2, Agents: configs, OnEvent: func(e agents.Event) {
		if e.Type == agents.EventOutputDelta || e.Type == agents.EventOutputMessage {
			select {
			case observed <- e:
			case <-ctx.Done():
			}
		}
	}}))
	own.Team(team)
	owners := []*agents.Agent{}
	for _, alias := range []string{"a", "b"} {
		a := must(team.Start(ctx, alias))
		own.Agent(a)
		owners = append(owners, a)
		require(room.Attach(alias, a) == nil, "attach")
	}
	for i, id := range []string{"first", "second"} {
		alias := []string{"a", "b"}[i]
		work <- collab.Work{ID: id, Goal: "Stream visible draft", Assignments: []collab.Assignment{{Participant: alias, Responsibility: "write"}}}
		require(next(ctx, room.Admissions()).Admitted, "admission")
	}
	native := map[string]turn{}
	for i := 0; i < 2; i++ {
		t := next(ctx, turns)
		native[t.WorkID] = t
	}
	type key struct {
		collaboration, work, agent, task, message string
		block                                     int
	}
	blocks := map[key]string{}
	for step, text := range []string{"hel", "lo", "replacement"} {
		for _, id := range []string{"first", "second"} {
			t := native[id]
			kind := agents.EventOutputDelta
			label := "delta"
			if step == 2 {
				kind = agents.EventOutputMessage
				label = "message"
			}
			data := must(json.Marshal(agents.OutputEvent{MessageID: "shared", BlockIndex: 0, Text: text, Phase: "unknown"}))
			event := agents.Event{Type: kind, Data: data}
			ack := make(chan reply, 1)
			select {
			case t.commands <- command{event: &event, reply: ack}:
			case <-ctx.Done():
				return ctx.Err()
			}
			require(next(ctx, ack).err == nil, "emit acknowledgement")
			actual := next(ctx, observed)
			var block agents.OutputEvent
			require(json.Unmarshal(actual.Data, &block) == nil && actual.Type == kind && block.Text == text, "actual event payload")
			require(actual.CollaborationID == room.ID() && actual.WorkID == id && actual.AgentID == t.agentID && actual.TaskID == t.taskID && block.MessageID == "shared" && block.BlockIndex == 0, "full stream correlation")
			k := key{actual.CollaborationID, actual.WorkID, actual.AgentID, actual.TaskID, block.MessageID, block.BlockIndex}
			if actual.Type == agents.EventOutputDelta {
				blocks[k] += block.Text
			} else {
				blocks[k] = block.Text
			}
			require(blocks[k] == []string{"hel", "hello", "replacement"}[step], "delta append / message replacement")
			fmt.Printf("streaming work=%s event=%s text=%s state=%s correlation=matched\n", id, label, text, blocks[k])
		}
	}
	for _, id := range []string{"first", "second"} {
		require(state(room.Snapshot(), id).Status == agents.WorkPending && len(state(room.Snapshot(), id).Reports) == 0, "streaming is not a report")
		finish(ctx, native[id], agents.Response{Text: "authoritative final", Structured: json.RawMessage(`{"count":2}`)})
		await(ctx, func() bool { return nativeDone(state(room.Snapshot(), id)) })
		w := state(room.Snapshot(), id)
		r := w.Assignments[0].Outcome.Result
		var structured struct {
			Count int `json:"count"`
		}
		require(r.Text == "authoritative final" && json.Unmarshal(r.Structured, &structured) == nil && structured.Count == 2 && w.Status == agents.WorkPending, "authoritative final result and validated Structured")
		fmt.Printf("streaming work=%s final=authoritative_final structured.count=%d aggregate=pending\n", id, structured.Count)
		proposals <- agents.WorkStatusProposal{WorkID: id, Key: "verified-" + id, Kind: "completion", Content: "host checked final", Revision: w.Revision}
		require(next(ctx, room.Outcomes()).Work.Status == agents.WorkCompleted, "host final authority")
	}
	close(work)
	done(ctx, room.Done())
	checkLedger(team, room.ID(), owners, 2)
	fmt.Println("streaming works=2 final_results=2 reports_from_output=0 host=completed")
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
