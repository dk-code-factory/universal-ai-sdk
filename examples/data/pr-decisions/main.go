// This example runs an ordinary SDK agent with role-bound data tools offline.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/data"
	"strings"
	"time"
)

type PRKey struct {
	Repository string `json:"repository"`
	Number     int    `json:"number"`
}
type PRDecision struct {
	Decision  string `json:"decision"`
	Rationale string `json:"rationale"`
}
type offlineBackend struct {
	tool     string
	receipts chan data.Submission
}

func (b offlineBackend) Run(ctx context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
	for _, tool := range r.Agent.Tools {
		if tool.Name == b.tool {
			value, e := tool.Execute(ctx, json.RawMessage(`{"request_key":"review-1","changes":[{"kind":"put","record":{"key":"tests","title":"Test policy","context":"Tests run before publishing.","value":{"decision":"Run tests","rationale":"Verify the changed behavior."}}}]}`))
			if e != nil {
				return agents.Response{}, e
			}
			b.receipts <- value.(data.Submission)
			return agents.Response{Text: "Proposal submitted for guard review."}, nil
		}
	}
	return agents.Response{}, fmt.Errorf("missing proposal tool")
}
func main() {
	if e := run(); e != nil {
		panic(e)
	}
}
func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store, e := data.NewMemoryStore(data.StoreOptions{})
	if e != nil {
		return e
	}
	defer store.Close()
	catalog, e := data.New(data.Options{Store: store, Namespace: "engineering"})
	if e != nil {
		return e
	}
	defer catalog.Close()
	contract, e := data.JSONContract[PRDecision]("pr-decision/v1", map[string]any{"type": "object", "properties": map[string]any{"decision": map[string]any{"type": "string", "minLength": 1}, "rationale": map[string]any{"type": "string", "minLength": 1}}, "required": []string{"decision", "rationale"}, "additionalProperties": false}, nil)
	if e != nil {
		return e
	}
	pipeline, e := data.Define(catalog, data.PipelineSpec[PRKey, PRDecision]{ID: "pr-decisions", Name: "PR decisions", Description: "Accepted decisions and their rationale.", Revision: "1", Key: data.JSONKey("repo-pr/v1", func(key PRKey) error {
		if key.Repository == "" || key.Number <= 0 {
			return data.ErrInvalidKey
		}
		return nil
	}), Contract: contract, Guard: data.GuardFunc[PRKey, PRDecision](func(context.Context, data.ReviewRequest[PRKey, PRDecision]) (data.ReviewDecision, error) {
		return data.ReviewDecision{Kind: data.Accept, Reason: "Schema-valid example decision."}, nil
	}), Roles: map[string]data.AccessPolicy{"reader": data.ReaderPolicy(), "contributor": data.ContributorPolicy(), "editor": data.EditorPolicy()}})
	if e != nil {
		return e
	}
	if e = catalog.Start(ctx); e != nil {
		return e
	}
	instance, e := pipeline.For(PRKey{"github.com/scylladb/python-driver", 123})
	if e != nil {
		return e
	}
	access, e := instance.OpenAccess(ctx, data.AccessOptions{Role: "editor", Principal: "review-workflow", ToolPrefix: "pr_decisions", Consistency: data.ReadYourWrites})
	if e != nil {
		return e
	}
	defer access.Close()
	propose, e := access.Tool(data.OpPropose)
	if e != nil {
		return e
	}
	receipts := make(chan data.Submission, 1)
	config := agents.AgentConfig{Provider: agents.Codex, Tools: access.Tools()}
	team, e := agents.New(agents.Options{Backend: offlineBackend{propose.Name, receipts}, Agents: map[string]agents.AgentConfig{"reviewer": config}})
	if e != nil {
		return e
	}
	defer team.Close()
	agent, e := team.Start(ctx, "reviewer")
	if e != nil {
		return e
	}
	defer agent.Close()
	prompt := fmt.Sprintf("Review PR. Use these decision tools where relevant: %s.\n\n%s\nTo submit a decision, call %s.", strings.Join(access.ToolNames(), ", "), access.Instructions(), propose.Name)
	task, e := agent.Message(ctx, prompt)
	if e != nil {
		return e
	}
	if _, e = task.Wait(ctx); e != nil {
		return e
	}
	state, e := instance.WaitProposal(ctx, (<-receipts).ID)
	if e != nil {
		return e
	}
	if state.Status != data.Published {
		return fmt.Errorf("publication: %s", state.Status)
	}
	view, e := access.Acquire(ctx)
	if e != nil {
		return e
	}
	defer view.Close()
	record, e := view.Get(ctx, "tests")
	if e != nil {
		return e
	}
	fmt.Printf("pr-decisions tools=%d status=%s decision=%q ledger=%d\n", len(access.Tools()), state.Status, record.Value.Decision, len(team.Ledger().Entries()))
	return nil
}
