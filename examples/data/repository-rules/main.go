// Git branches feed schema-constrained managed workers using a scripted backend.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/data"
	"github.com/dkropachev/universal-ai-sdk/examples/data/internal/demo"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

type backend struct{}

func (backend) Run(_ context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
	properties, _ := r.Agent.OutputSchema["properties"].(map[string]any)
	if properties["kind"] != nil {
		return agents.Response{Structured: json.RawMessage(`{"kind":"accept"}`)}, nil
	}
	var input struct {
		Sources []data.SourceRevision `json:"sources"`
	}
	if e := json.Unmarshal([]byte(r.Prompt), &input); e != nil {
		return agents.Response{}, e
	}
	proposal := data.Proposal[demo.Value]{RequestKey: "captured", Changes: []data.Change[demo.Value]{}}
	for _, source := range input.Sources {
		if !source.Absent {
			proposal.Changes = append(proposal.Changes, demo.Put("test-rule", strings.TrimSpace(string(source.Content)), 0))
		}
	}
	b, e := json.Marshal(proposal)
	return agents.Response{Structured: b}, e
}
func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir, e := os.MkdirTemp("", "data-rules-")
	demo.Check(e)
	defer os.RemoveAll(dir)
	git := func(args ...string) {
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
		if b, e := cmd.CombinedOutput(); e != nil {
			panic(fmt.Sprintf("git: %v %s", e, b))
		}
	}
	git("init", "-qb", "main")
	git("config", "user.name", "Example")
	git("config", "user.email", "example@example.invalid")
	demo.Check(os.WriteFile(filepath.Join(dir, "rules.txt"), []byte("go test ./..."), 0600))
	git("add", "rules.txt")
	git("commit", "-qm", "main rule")
	git("checkout", "-qb", "other")
	demo.Check(os.WriteFile(filepath.Join(dir, "rules.txt"), []byte("go test -race ./..."), 0600))
	git("commit", "-qam", "other rule")
	store, e := data.NewMemoryStore(data.StoreOptions{})
	demo.Check(e)
	defer store.Close()
	catalog, e := data.New(data.Options{Store: store, Namespace: "rules", Agents: agents.Options{Backend: backend{}}})
	demo.Check(e)
	defer catalog.Close()
	spec, e := demo.Spec()
	demo.Check(e)
	spec.Guard = data.AgentGuard[string, demo.Value](data.AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex, Instructions: "Assess evidence and rule scope."}})
	spec.Inputs = []data.Input[string, demo.Value]{{ID: "git", Revision: "1", Sources: func(context.Context, string, data.SourceSelection) ([]data.SourceBinding, error) {
		return []data.SourceBinding{{ID: "rules", Source: data.GitFileSource(data.GitFileSourceOptions{Directory: dir, Path: "rules.txt", Ref: "main"})}}, nil
	}, Ingest: data.AgentIngestor[string, demo.Value](data.AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex, Instructions: "Extract each repository test rule; emit a complete replacement."}}), Triggers: data.TriggerPolicy[string]{OnAccess: true, WatchFiles: true, PollEvery: 100 * time.Millisecond}}}
	pipeline, e := data.Define(catalog, spec)
	demo.Check(e)
	demo.Check(catalog.Start(ctx))
	instance, e := pipeline.For("repository")
	demo.Check(e)
	mainSelection := data.SourceSelection{"rules": {Ref: "main"}}
	first, e := instance.Refresh(ctx, data.RefreshOptions{Sources: mainSelection})
	demo.Check(e)
	out, e := first.Wait(ctx)
	demo.Check(e)
	if out.Status != data.RunSucceeded {
		panic(out)
	}
	duplicate, e := instance.Refresh(ctx, data.RefreshOptions{Sources: mainSelection})
	demo.Check(e)
	if duplicate.ID() != first.ID() {
		panic("identical build not shared")
	}
	other, e := instance.Acquire(ctx, data.AcquireOptions{Sources: data.SourceSelection{"rules": {Ref: "other"}}})
	demo.Check(e)
	record, e := other.Get(ctx, "test-rule")
	demo.Check(e)
	demo.Check(other.Close())
	interest, e := instance.Maintain(ctx, mainSelection)
	demo.Check(e)
	defer interest.Close()
	git("checkout", "-q", "main")
	git("rm", "-q", "rules.txt")
	git("commit", "-qm", "remove rule")
	view, e := instance.Acquire(ctx, data.AcquireOptions{Sources: mainSelection})
	demo.Check(e)
	defer view.Close()
	page, e := view.List(ctx, data.Query{})
	demo.Check(e)
	if len(page.Items) != 0 {
		panic("removed rule survived")
	}
	fmt.Printf("repository-rules branches=2 shared=true other=%q removed=%d\n", record.Value.Text, len(page.Items))
}
