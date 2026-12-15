package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"
)

// Only the installed deterministic offline fixture is used. Actual SDKRuntime
// transport, task cancellation, conversation identity and accounting stay intact.
type pipelineNativeFixtureBackend struct{ *SDKRuntime }

func (b pipelineNativeFixtureBackend) Run(ctx context.Context, r Request, emit func(Event)) (Response, error) {
	var notice struct {
		StageID string
		Input   PipelineValue
	}
	if json.Unmarshal([]byte(r.Prompt), &notice) == nil && notice.StageID != "" {
		r.Prompt = notice.Input.Text
		if notice.StageID != "source" {
			r.Prompt = "identity"
		}
	}
	return b.SDKRuntime.Run(ctx, r, emit)
}
func TestPipelineOfflineProviderReuseAndLoss(t *testing.T) {
	t.Parallel()

	for _, provider := range []Provider{Codex, Claude, Antigravity} {
		for _, prebound := range []bool{false, true} {
			for _, mode := range []string{"idle", "settled", "input", "count", "cancel", "overflow"} {
				t.Run(fmt.Sprint(provider, "/", prebound, "/", mode), func(t *testing.T) {
					t.Parallel()

					native := fixtureRuntime(t, provider, "GEMINI_API_KEY=fixture-api-key")
					ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
					var h *Collaboration
					var team *Orchestrator
					var a *Agent
					t.Cleanup(func() {
						cancel()
						joined := make(chan struct{})
						go func() {
							if h != nil {
								_ = h.Close()
							}
							if team != nil {
								_ = team.Close()
							}
							close(joined)
						}()
						select {
						case <-joined:
						case <-time.After(3 * time.Second):
							t.Error("pipeline offline cleanup timed out")
						}
						runtime.KeepAlive(a)
					})
					graph := pipelineLinearFixture(true)
					graph.Stages[0].Output.MaxBytes = 256
					compiled, err := CompilePipelineGraph(graph)
					if err != nil {
						t.Fatal(err)
					}
					input := make(chan PipelineWork, 2)
					options := collaborationOptions{Pipeline: &CollaborationPipelineOptions{Graph: compiled, Work: input, StatusPolicy: pipelinePolicy}, CollaborationOptions: CollaborationOptions{Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, EventCapacity: 128}}
					if mode == "count" {
						options.Pipeline.MaxAdmittedWork = 1
						options.Pipeline.MaxElapsed = 5 * time.Second
					}
					h, err = newCollaboration(ctx, options)
					if err != nil {
						t.Fatal(err)
					}
					bridge := mustBridge(t, RoomOperations()...)
					tools := []Tool{bridge.Tool()}
					if prebound {
						tools, err = h.Tools("a", RoomOperations()...)
						if err != nil {
							t.Fatal(err)
						}
					}
					entered := make(chan struct{})
					tools = append(tools, Tool{Name: "add", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "number"}, "b": map[string]any{"type": "number"}}, "required": []string{"a", "b"}}, Execute: func(c context.Context, _ json.RawMessage) (any, error) {
						close(entered)
						<-c.Done()
						return nil, c.Err()
					}})
					config := AgentConfig{Provider: provider, Model: "test", Tools: tools}
					if provider == Antigravity {
						config.Billing = API
					}
					team, err = New(Options{Backend: pipelineNativeFixtureBackend{native}, Agents: map[string]AgentConfig{"same": config}, Prices: PriceBook{provider: testPrices()[Codex]}})
					if err != nil {
						t.Fatal(err)
					}
					a, err = team.Start(ctx, "same")
					if err != nil {
						t.Fatal(err)
					}
					seed, err := a.Message(ctx, "identity")
					if err != nil {
						t.Fatal(err)
					}
					identity, err := seed.Wait(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if !prebound {
						if err = bridge.Bind(h, "a", a); err != nil {
							t.Fatal(err)
						}
					}
					if err = h.Attach("a", a); err != nil {
						t.Fatal(err)
					}
					if mode == "idle" {
						if err = h.Detach("a"); err != nil {
							t.Fatal(err)
						}
					} else {
						value := "identity"
						if mode == "cancel" || mode == "overflow" {
							value = "tool"
						}
						input <- PipelineWork{ID: "native-pipeline", Goal: "offline causal graph", Input: PipelineValue{Kind: PipelineText, Text: value}}
						if r := collabReceive(t, h.AssignedAdmissions()); !r.Admitted {
							t.Fatal(r)
						}
						if mode == "cancel" || mode == "overflow" {
							collabDone(t, entered)
							if mode == "cancel" {
								h.mu.Lock()
								h.assignedCancelLocked(h.byID["native-pipeline"], context.Canceled)
								h.mu.Unlock()
							} else {
								for range 140 {
									h.emit(Event{Type: "test.native.progress"})
								}
							}
							o := collabReceive(t, h.AssignedOutcomes())
							if o.Work.Status != WorkCancelled || !o.Work.Settled {
								t.Fatal(o)
							}
							if mode == "overflow" && !errors.Is(h.Err(), ErrCollaborationOverflow) {
								t.Fatal(h.Err())
							}
							_ = h.Stop()
							collabDone(t, h.Done())
							next, err := a.Message(ctx, "identity")
							if err != nil {
								t.Fatal(err)
							}
							_, err = next.Wait(ctx)
							if !errors.Is(err, ErrConversationLost) {
								t.Fatal("hard cancel hid native loss", err)
							}
							if len(team.Ledger().Entries()) != 3 {
								t.Fatal("cancel created fictional stage accounting", team.Ledger().Entries())
							}
							return
						}
						o := collabReceive(t, h.AssignedOutcomes())
						if !o.Work.Settled || o.Work.Status != WorkCompleted {
							t.Fatal(o)
						}
						if mode == "input" {
							close(input)
						}
						if mode == "count" || mode == "input" {
							collabDone(t, h.Done())
						} else {
							if err = h.Detach("a"); err != nil {
								t.Fatal(err)
							}
						}
					}
					next, err := a.Message(ctx, "identity")
					if err != nil {
						t.Fatal(err)
					}
					result, err := next.Wait(ctx)
					if err != nil || result.Text != identity.Text || a.Status().Closed {
						t.Fatal("clean pipeline drain lost borrowed native conversation", result, err)
					}
				})
			}
		}
	}
}
