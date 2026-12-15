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

// Preserve the real installed offline SDKRuntime transport/cancellation owner.
// Unwrap the common work announcement's goal for the pinned fixture model,
// and replace every participant q prompt with "identity".
type roomNativeFixtureBackend struct{ *SDKRuntime }

func (b roomNativeFixtureBackend) Run(ctx context.Context, r Request, emit func(Event)) (Response, error) {
	var notice struct{ Goal string }
	if json.Unmarshal([]byte(r.Prompt), &notice) == nil && notice.Goal != "" {
		r.Prompt = notice.Goal
	}
	if r.Participant == "q" {
		r.Prompt = "identity"
	}
	return b.SDKRuntime.Run(ctx, r, emit)
}
func TestRoomOfflineProviderReuseAndLoss(t *testing.T) {
	t.Parallel()

	runPatternOfflineProviderReuseAndLoss(t, false)
}
func TestConnectionOfflineProviderReuseAndLoss(t *testing.T) {
	t.Parallel()

	runPatternOfflineProviderReuseAndLoss(t, true)
}
func runPatternOfflineProviderReuseAndLoss(t *testing.T, connection bool) {
	for _, provider := range []Provider{Codex, Claude, Antigravity} {
		for _, prebound := range []bool{false, true} {
			for _, mode := range []string{"idle", "settled", "input", "count", "cancel", "overflow"} {
				t.Run(fmt.Sprint(provider, "/", prebound, "/", mode), func(t *testing.T) {
					t.Parallel()

					native := fixtureRuntime(t, provider, "GEMINI_API_KEY=fixture-api-key")
					ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
					var team *Orchestrator
					var agent, partner *Agent
					var h *Collaboration
					t.Cleanup(func() {
						cancel()
						finished := make(chan struct{})
						go func() {
							if h != nil {
								_ = h.Close()
							}
							if team != nil {
								_ = team.Close()
							}
							close(finished)
						}()
						select {
						case <-finished:
						case <-time.After(3 * time.Second):
							t.Error("offline cleanup deadline")
						}
						runtime.KeepAlive(agent)
						runtime.KeepAlive(partner)
					})
					input := make(chan AssignedWork, 2)
					proposals := make(chan WorkStatusProposal, 2)
					control := make(chan CollaborationControl, 1)
					profile := &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "p"}}}
					if mode == "count" {
						profile.MaxAdmittedWork = 1
						profile.MaxElapsed = 5 * time.Second
					}
					var err error
					options := CollaborationOptions{Room: profile, AssignedWork: &AssignedWorkOptions{Work: input, Proposals: proposals, StatusPolicy: acceptWorkPolicy}, Control: control, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, EventCapacity: 128}
					if connection {
						options.Room.Required = nil
						options.Connection = &CollaborationConnectionOptions{Participants: [2]string{"p", "q"}}
					}
					h, err = NewCollaboration(ctx, options)
					if err != nil {
						t.Fatal(err)
					}
					bridge := mustBridge(t, RoomOperations()...)
					tools := []Tool{bridge.Tool()}
					if prebound {
						tools, err = h.Tools("p", RoomOperations()...)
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
					configs := map[string]AgentConfig{"same": config}
					var partnerBridge *CollaborationBridge
					if connection {
						partnerConfig := config
						partnerBridge = mustBridge(t, ConnectionOperations()...)
						partnerConfig.Tools = []Tool{partnerBridge.Tool()}
						if prebound {
							partnerConfig.Tools, err = h.Tools("q", ConnectionOperations()...)
							if err != nil {
								t.Fatal(err)
							}
						}
						configs["partner"] = partnerConfig
					}
					team, err = New(Options{Backend: roomNativeFixtureBackend{native}, Agents: configs, Prices: PriceBook{provider: testPrices()[Codex]}})
					if err != nil {
						t.Fatal(err)
					}
					agent, err = team.Start(ctx, "same")
					if err != nil {
						t.Fatal(err)
					}
					defer runtime.KeepAlive(agent)
					seed, err := agent.Message(ctx, "identity")
					if err != nil {
						t.Fatal(err)
					}
					identity, err := seed.Wait(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if !prebound {
						if err = bridge.Bind(h, "p", agent); err != nil {
							t.Fatal(err)
						}
					}
					if err = h.Attach("p", agent); err != nil {
						t.Fatal(err)
					}
					if connection {
						partner, err = team.Start(ctx, "partner")
						if err != nil {
							t.Fatal(err)
						}
						if !prebound {
							if err = partnerBridge.Bind(h, "q", partner); err != nil {
								t.Fatal(err)
							}
						}
						if err = h.Attach("q", partner); err != nil {
							t.Fatal(err)
						}
					}
					if mode == "idle" {
						if partner != nil {
							if err = h.Detach("q"); err != nil {
								t.Fatal(err)
							}
						}
						if err = h.Detach("p"); err != nil {
							t.Fatal(err)
						}
					} else {
						goal := "identity"
						if mode == "cancel" || mode == "overflow" {
							goal = "tool"
						}
						work := AssignedWork{ID: "native-room", Goal: goal, Assignments: []WorkAssignment{{Participant: "p", Responsibility: "verify"}}}
						if connection {
							work.Assignments = append(work.Assignments, WorkAssignment{Participant: "q", Responsibility: "independent review"})
						}
						input <- work
						if a := collabReceive(t, h.AssignedAdmissions()); !a.Admitted {
							t.Fatal(a)
						}
						if mode == "cancel" || mode == "overflow" {
							collabDone(t, entered)
							if connection {
								// Both native assignments must be accepted before cancellation.
								collabEventually(t, func() bool {
									for _, work := range h.Snapshot().AssignedWork {
										if work.WorkID == "native-room" {
											for _, assignment := range work.Assignments {
												if assignment.Participant == "q" && assignment.TaskID != "" {
													return true
												}
											}
										}
									}
									return false
								})
							}
							if mode == "cancel" {
								control <- CollaborationControl{CancelWorkID: "native-room"}
							} else {
								for i := 0; i < 140; i++ {
									h.emit(Event{Type: "test.native.progress"})
								}
							}
							outcome := collabReceive(t, h.AssignedOutcomes())
							if outcome.Work.Status != WorkCancelled || !outcome.Work.Settled {
								t.Fatal(outcome)
							}
							if mode == "overflow" && !errors.Is(h.Err(), ErrCollaborationOverflow) {
								t.Fatal(h.Err())
							}
							_ = h.Stop()
							collabDone(t, h.Done())
							next, err := agent.Message(ctx, "identity")
							if err != nil {
								t.Fatal(err)
							}
							_, err = next.Wait(ctx)
							if !errors.Is(err, ErrConversationLost) {
								t.Fatal("active hard cancel falsely reused native conversation", err)
							}
							expected := 3
							if connection {
								expected++
							}
							if len(team.Ledger().Entries()) != expected {
								t.Fatal("native cancellation accounting", team.Ledger().Entries())
							}
							return
						}
						collabEventually(t, func() bool {
							s := h.Snapshot().AssignedWork
							if len(s) != 1 {
								return false
							}
							for _, a := range s[0].Assignments {
								if a.Outcome == nil {
									return false
								}
							}
							return true
						})
						if mode == "input" {
							close(input)
						}
						select {
						case <-h.Done():
							t.Fatal("native answer finalized room")
						default:
						}
						row := h.Snapshot().AssignedWork[0]
						proposals <- WorkStatusProposal{WorkID: row.WorkID, Revision: row.Revision, Key: "host", Kind: "completion", Content: "verified"}
						outcome := collabReceive(t, h.AssignedOutcomes())
						if !outcome.Work.Settled || outcome.Work.Status != WorkCompleted {
							t.Fatal(outcome)
						}
						if mode == "count" || mode == "input" {
							collabDone(t, h.Done())
						} else {
							if err = h.Detach("p"); err != nil {
								t.Fatal(err)
							}
							if partner != nil {
								if err = h.Detach("q"); err != nil {
									t.Fatal(err)
								}
							}
						}
					}
					if partner != nil {
						handle, e := partner.Message(ctx, "identity")
						if e != nil {
							t.Fatal(e)
						}
						if _, e = handle.Wait(ctx); e != nil {
							t.Fatal("clean borrowed partner", e)
						}
					}
					followup, err := agent.Message(ctx, "identity")
					if err != nil {
						t.Fatal(err)
					}
					result, err := followup.Wait(ctx)
					if err != nil || result.Text != identity.Text {
						t.Fatal("clean drain/detach lost native conversation", result, err)
					}
					if agent.Status().Closed {
						t.Fatal("room closed borrowed Agent")
					}
					native.mu.Lock()
					state := native.agents[agent.Status().AgentID]
					native.mu.Unlock()
					state.gate.Lock()
					failed := state.failed
					state.gate.Unlock()
					if failed {
						t.Fatal("clean room poisoned native runtime")
					}
				})
			}
		}
	}
}
