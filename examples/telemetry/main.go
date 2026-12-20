// An offline telemetry recipe: no native runtime or model service is contacted.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/examples/internal/demo"
	"github.com/dkropachev/universal-ai-sdk/telemetry"
)

func main() {
	if err := run(); err != nil {
		panic(err)
	}
}
func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	adapter, err := telemetry.New(telemetry.Options{Capacity: 32, ShutdownTimeout: time.Second, Export: func(_ context.Context, r telemetry.Record) error {
		// Replace with an application-owned logger or optional OpenTelemetry bridge.
		fmt.Printf("diagnostic type=%s task=%s\n", r.Type, r.TaskID)
		return nil
	}})
	if err != nil {
		return err
	}
	defer adapter.Shutdown(context.Background())
	bridge, err := agents.NewCollaborationBridge(agents.CollaborationOperation{Name: "report", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) { return "ok", nil }})
	if err != nil {
		return err
	}
	team, err := agents.New(agents.Options{Backend: demo.Backend{}, Prices: demo.Prices(), Agents: map[string]agents.AgentConfig{"worker": {Provider: agents.Codex, Tools: []agents.Tool{bridge.Tool()}}}, OnEvent: adapter.OnEvent})
	if err != nil {
		return err
	}
	defer team.Close()
	agent, err := team.Start(ctx, "worker")
	if err != nil {
		return err
	}
	defer agent.Close()
	work := make(chan agents.Work, 1)
	collaboration, err := agents.NewCollaboration(ctx, agents.CollaborationOptions{Work: work})
	if err != nil {
		return err
	}
	defer collaboration.Close()
	if err := bridge.Bind(collaboration, "worker", agent); err != nil {
		return err
	}
	if err := collaboration.Attach("worker", agent); err != nil {
		return err
	}
	// The host explicitly drains all core outputs. The adapter never reads these
	// channels. Keep admission/outcome handling authoritative in your application.
	var drains sync.WaitGroup
	drains.Add(3)
	go func() {
		defer drains.Done()
		for admission := range collaboration.Admissions() {
			fmt.Printf("admitted=%t\n", admission.Admitted)
		}
	}()
	go func() {
		defer drains.Done()
		for outcome := range collaboration.Outcomes() {
			fmt.Printf("outcome=%s\n", outcome.State)
		}
	}()
	go func() {
		defer drains.Done()
		for range collaboration.Events() { /* host event handling */
		}
	}()
	work <- agents.Work{ID: "offline", Assignee: "worker", Goal: "demonstrate diagnostic export"}
	close(work)
	<-collaboration.Done()
	drains.Wait()
	if err := collaboration.Err(); err != nil {
		return err
	}
	if len(team.Ledger().Entries()) != 1 {
		return fmt.Errorf("expected one authoritative accounting row")
	}
	// Stop producers before the adapter. Deferred owners also cover error paths.
	if err := team.Close(); err != nil {
		return err
	}
	if err := adapter.Shutdown(ctx); err != nil {
		return err
	}
	fmt.Printf("telemetry %+v\n", adapter.Stats())
	return nil
}
