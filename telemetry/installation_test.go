package telemetry_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/telemetry"
)

type backend struct{}

func (backend) Run(_ context.Context, _ agents.Request, emit func(agents.Event)) (agents.Response, error) {
	for i := 0; i < 10; i++ {
		emit(agents.Event{Type: "diagnostic"})
	}
	return agents.Response{Text: "authoritative result", Accounting: &agents.NativeAccounting{Provider: agents.Codex, Model: "test", Usage: json.RawMessage(`{"input_tokens":1,"output_tokens":2}`)}}, nil
}

func TestExplicitInstallationPreservesCoreDelivery(t *testing.T) {
	t.Parallel()
	for _, drainEvents := range []bool{true, false} {
		t.Run(map[bool]string{true: "host-drained", false: "core-overflow"}[drainEvents], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			started, release := make(chan struct{}), make(chan struct{})
			var entered sync.Once
			adapter, err := telemetry.New(telemetry.Options{Capacity: 1, ShutdownTimeout: time.Millisecond, Export: func(context.Context, telemetry.Record) error {
				entered.Do(func() { close(started) })
				<-release
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			var owners []func() error
			defer func() {
				// Release callbacks before waiting for SDK owners to close.
				close(release)
				for i := len(owners) - 1; i >= 0; i-- {
					_ = owners[i]()
				}
				finished := make(chan struct{})
				go func() { _ = adapter.Shutdown(context.Background()); close(finished) }()
				select {
				case <-finished:
				case <-time.After(3 * time.Second):
					t.Error("adapter shutdown did not return")
				}
			}()
			admissionReturned := make(chan struct{})
			go func() { adapter.OnEvent(agents.Event{Type: "fixture.start"}); close(admissionReturned) }()
			select {
			case <-admissionReturned:
			case <-ctx.Done():
				t.Fatal("diagnostic admission waited for exporter")
			}
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("exporter did not enter")
			}
			bridge, err := agents.NewCollaborationBridge(agents.CollaborationOperation{Name: "report", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }})
			if err != nil {
				t.Fatal(err)
			}
			team, err := agents.New(agents.Options{Backend: backend{}, Agents: map[string]agents.AgentConfig{"a": {Provider: agents.Codex, Tools: []agents.Tool{bridge.Tool()}}}, OnEvent: adapter.OnEvent})
			if err != nil {
				t.Fatal(err)
			}
			owners = append(owners, team.Close)
			agent, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			owners = append(owners, agent.Close)
			work := make(chan agents.Work, 1)
			eventCapacity := 1
			if drainEvents {
				eventCapacity = 32
			}
			h, err := agents.NewCollaboration(ctx, agents.CollaborationOptions{Work: work, EventCapacity: eventCapacity})
			if err != nil {
				t.Fatal(err)
			}
			owners = append(owners, h.Close)
			if err := bridge.Bind(h, "a", agent); err != nil {
				t.Fatal(err)
			}
			if err := h.Attach("a", agent); err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			var admitted, outcomes, events int
			wg.Add(2)
			go func() {
				defer wg.Done()
				for a := range h.Admissions() {
					if a.Admitted {
						admitted++
					}
				}
			}()
			go func() {
				defer wg.Done()
				for range h.Outcomes() {
					outcomes++
				}
			}()
			if drainEvents {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range h.Events() {
						events++
					}
				}()
			}
			work <- agents.Work{ID: "work", Goal: "run", Assignee: "a"}
			close(work)
			select {
			case <-h.Done():
			case <-ctx.Done():
				t.Fatal("exporter delayed execution")
			}
			wg.Wait()
			if drainEvents {
				if h.Err() != nil || admitted != 1 || outcomes != 1 || events == 0 {
					t.Fatalf("err=%v admissions=%d outcomes=%d events=%d", h.Err(), admitted, outcomes, events)
				}
				rows := team.Ledger().Entries()
				if len(rows) != 1 || rows[0].TaskID == "" || len(agent.Results()) != 1 || agent.Results()[0].Result.Text != "authoritative result" {
					t.Fatalf("accounting/results changed: %+v", rows)
				}
				if adapter.Stats().DroppedOverflow == 0 {
					t.Fatal("expected independent diagnostic overflow")
				}
			} else if !errors.Is(h.Err(), agents.ErrCollaborationOverflow) {
				t.Fatalf("core overflow policy changed: %v", h.Err())
			}
		})
	}
}
