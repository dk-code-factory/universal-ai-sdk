package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParticipantMixedEffectIdentitiesAndRealDuplicates(t *testing.T) {
	policy := ParticipantOptions{SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"a": {Keys: []string{"status"}, MaxUses: 2, MaxValueBytes: 32, MaxLifetime: time.Second}}}
	op := scopedTestOperation(t, func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })
	op.Name = "a" // Access (self,a) used to collide with a delegation to alias a.
	f := newParticipantFixture(t, false, policy, func(o *CoordinatorOptions) {
		o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
	}, op)
	self, err := f.team.Start(context.Background(), "b")
	if err != nil {
		t.Fatal(err)
	}
	f.agents = append(f.agents, self)
	if err = f.bridge.Bind(f.h, "self", self); err != nil {
		t.Fatal(err)
	}
	if err = f.h.Attach("self", self); err != nil {
		t.Fatal(err)
	}
	source := f.start(t, "mixed-identities", "a")
	effects := accessEffect(f, "self", "a", "document:one")
	effects.SelfUpdates = []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"status"}, MaxUses: 1, ExpiresAt: f.clock.Now().Add(time.Second)}}
	request := participantPropose(t, f, source, "mixed", effects)
	if result := participantApply(t, f, request, "mixed"); !result.Applied {
		t.Fatal("distinct effect identities rejected", result.Err)
	}
	snapshot := f.h.Snapshot()
	if len(snapshot.ParticipantPolicy.Grants) != 1 || snapshot.ParticipantPolicy.Grants[0].Participant != "self" || len(snapshot.ParticipantPolicy.SelfUpdates) != 1 || snapshot.ParticipantPolicy.SelfUpdates[0].Participant != "a" {
		t.Fatal(snapshot.ParticipantPolicy)
	}
	// Retained capability count remains a separate bound, independent of history.
	reduced := policy
	reduced.MaxGrants = 1
	if err = f.h.SetParticipantPolicy(reduced); !errors.Is(err, ErrWorkLimit) {
		t.Fatal("retained capabilities were discarded", err)
	}
	for _, kind := range []string{"access", "delegation"} {
		duplicated := copyCoordinatorEffects(effects)
		if kind == "access" {
			duplicated.Access = append(duplicated.Access, duplicated.Access[0])
		} else {
			duplicated.SelfUpdates = append(duplicated.SelfUpdates, duplicated.SelfUpdates[0])
		}
		before := f.h.Snapshot()
		req := participantPropose(t, f, source, kind, duplicated)
		result := participantApply(t, f, req, kind)
		if result.Applied {
			t.Fatal("same-kind duplicate applied", kind)
		}
		after := f.h.Snapshot()
		if !reflect.DeepEqual(before.Coordinator.Metadata, after.Coordinator.Metadata) || !reflect.DeepEqual(before.ParticipantPolicy, after.ParticipantPolicy) {
			t.Fatal("duplicate partially changed state", kind)
		}
	}
}

func TestParticipantPolicyReplacementReservesOnlyActiveTerminals(t *testing.T) {
	for _, kind := range []string{"grant", "permit"} {
		t.Run(kind, func(t *testing.T) {
			policy := ParticipantOptions{MaxHistory: 2, SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"a": {Keys: []string{"status"}, MaxUses: 1, MaxValueBytes: 32, MaxLifetime: time.Second}}}
			op := scopedTestOperation(t, func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })
			f := newParticipantFixture(t, false, policy, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
			}, op)
			a := f.start(t, "terminal-"+kind, "a")
			effects := accessEffect(f, "a", "read", "document:one")
			if kind == "permit" {
				effects = CoordinatorEffects{SelfUpdates: []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"status"}, MaxUses: 1, ExpiresAt: f.clock.Now().Add(time.Second)}}}
			}
			req := participantPropose(t, f, a, "capability", effects)
			if result := participantApply(t, f, req, "capability"); !result.Applied {
				t.Fatal(result.Err)
			}
			before := f.h.Snapshot().ParticipantPolicy
			tooSmall := policy
			tooSmall.MaxHistory = 1
			if err := f.h.SetParticipantPolicy(tooSmall); !errors.Is(err, ErrWorkLimit) {
				t.Fatal("active terminal reserve was lost", err)
			}
			if !reflect.DeepEqual(before, f.h.Snapshot().ParticipantPolicy) {
				t.Fatal("insufficient limit changed active state")
			}
			// Invalidation appends the one reserved terminal event synchronously. Already
			// terminal grants and permits cannot append another event on replacement.
			if err := f.h.InvalidateCoordinatorPolicy(); err != nil {
				t.Fatal(err)
			}
			terminal := f.h.Snapshot().ParticipantPolicy
			if len(terminal.History) != 2 {
				t.Fatal("terminal history missing", terminal)
			}
			changed := policy
			changed.MetadataVisibility = map[string]ParticipantVisibility{"status": {Coordinator: true}}
			if err := f.h.SetParticipantPolicy(changed); err != nil {
				t.Fatal("same-limit replacement rejected terminal capability", err)
			}
			after := f.h.Snapshot().ParticipantPolicy
			if !reflect.DeepEqual(terminal.History, after.History) || !reflect.DeepEqual(terminal.Grants, after.Grants) || !reflect.DeepEqual(terminal.SelfUpdates, after.SelfUpdates) {
				t.Fatal("terminal history changed during replacement")
			}
			if err := f.h.SetParticipantPolicy(tooSmall); !errors.Is(err, ErrWorkLimit) {
				t.Fatal("retained history bound was lost", err)
			}
		})
	}
}

type participantReentrantWrappedError struct {
	h        *Collaboration
	cause    error
	observed chan<- string
}

func (e participantReentrantWrappedError) note(method string) {
	_ = e.h.Snapshot()
	select {
	case e.observed <- method:
	default:
	}
}
func (e participantReentrantWrappedError) Error() string {
	e.note("Error")
	return "private validator payload"
}
func (e participantReentrantWrappedError) Is(error) bool { e.note("Is"); return false }
func (e participantReentrantWrappedError) Unwrap() error { e.note("Unwrap"); return e.cause }
func (e participantReentrantWrappedError) MarshalJSON() ([]byte, error) {
	e.note("MarshalJSON")
	return []byte(`"private validator payload"`), nil
}

func TestParticipantWrappedValidatorContextsReachProjectedHistory(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline", "both", "reentrant"} {
		t.Run(mode, func(t *testing.T) {
			observed := make(chan string, 32)
			var f *participantFixture
			op := scopedTestOperation(t, func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })
			f = newParticipantFixture(t, false, ParticipantOptions{}, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
					switch mode {
					case "cancel":
						return fmt.Errorf("private validator payload: %w", context.Canceled)
					case "deadline":
						return fmt.Errorf("private validator payload: %w", context.DeadlineExceeded)
					case "both":
						return fmt.Errorf("private validator payload: %w", errors.Join(context.Canceled, context.DeadlineExceeded))
					default:
						return participantReentrantWrappedError{h: f.h, cause: context.Canceled, observed: observed}
					}
				}
			}, op)
			source := f.start(t, "wrapped-"+mode, "a")
			req := participantPropose(t, f, source, "access", accessEffect(f, "a", "read", "document:one"))
			result := participantApply(t, f, req, "denied")
			check := func(err error) {
				t.Helper()
				cancelled := mode != "deadline"
				expired := mode == "deadline" || mode == "both"
				if errors.Is(err, context.Canceled) != cancelled || errors.Is(err, context.DeadlineExceeded) != expired {
					t.Fatal("projected wrapped context lost", mode, err)
				}
				if strings.Contains(err.Error(), "private") {
					t.Fatal("private payload leaked", err)
				}
			}
			if result.Applied {
				t.Fatal("failed validator applied effects")
			}
			check(result.Err)
			host := f.h.Snapshot()
			if !strings.Contains(host.Coordinator.Decisions[0].Err.Error(), "private validator payload") {
				t.Fatal("privileged original error lost")
			}
			coord, err := f.h.CoordinatorView()
			if err != nil {
				t.Fatal(err)
			}
			for _, view := range []ParticipantView{coord, participantDiscover(t, source)} {
				count := 0
				for _, record := range view.Records {
					for _, decision := range record.Decisions {
						if decision.Decision.ID == "denied" {
							check(decision.Err)
							count++
						}
					}
				}
				if count != 1 {
					t.Fatal("projected decision history missing", count)
				}
				assertNoParticipantText(t, view, "private validator payload")
			}
			if mode == "reentrant" {
				select {
				case <-observed:
				case <-time.After(time.Second):
					t.Fatal("reentrant error hooks not exercised")
				}
			}
			// An identical decision retry also reuses its safe context classification.
			d := coordinatorDecisionFor(req, "denied", "update")
			d.Effects = req.Effects
			f.decisions <- d
			check(coordinatorResultFor(t, f.h, "denied").Err)
		})
	}
}

func TestParticipantProposalRetryKeepsOriginalReceipt(t *testing.T) {
	for _, terminal := range []string{"updated", "rejected", "expired"} {
		t.Run(terminal, func(t *testing.T) {
			f := newParticipantFixture(t, false, ParticipantOptions{}, nil)
			source := f.start(t, "retry-"+terminal, "a")
			input := map[string]any{"action": "propose", "key": "once", "revision": f.h.Snapshot().Coordinator.Revision, "effects": CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "value"}}}}}
			first, err := participantExecute(source, input)
			if err != nil {
				t.Fatal(err)
			}
			original := *first.(PeerToolResult).Receipt
			if original.State != "proposed" {
				t.Fatal("unexpected original receipt", original)
			}
			first.(PeerToolResult).Receipt.State = "caller-mutated" // Stored receipt must be owned.
			assertRetry := func() {
				t.Helper()
				out, err := participantExecute(source, input)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(original, *out.(PeerToolResult).Receipt) {
					t.Fatal("retry changed original receipt", original, out)
				}
			}
			assertRetry() // Pending state is not the original proposed receipt.
			view := collabReceive(t, f.h.CoordinatorRequests())
			var req CoordinatorRequest
			for _, r := range f.h.Snapshot().Coordinator.Records {
				if r.Request.ID == view.ID {
					req = r.Request
				}
			}
			switch terminal {
			case "updated":
				if result := participantApply(t, f, req, "finish"); !result.Applied {
					t.Fatal(result.Err)
				}
			case "rejected":
				f.decisions <- coordinatorDecisionFor(req, "finish", "reject")
				if result := coordinatorResultFor(t, f.h, "finish"); !result.Applied {
					t.Fatal(result.Err)
				}
			case "expired":
				f.clock.Advance(6 * time.Second)
				if result := collabReceive(t, f.h.CoordinatorResults()); result.State != "expired" {
					t.Fatal(result)
				}
			}
			assertRetry()
			snapshot := f.h.Snapshot()
			wantState := map[string]string{"updated": "update", "rejected": "reject", "expired": "expired"}[terminal]
			if len(snapshot.Coordinator.Records) != 1 || snapshot.Coordinator.Records[0].State != wantState || snapshot.Peers.Routes[0].State != terminal {
				t.Fatal("retry added a request or rewrote status", wantState)
			}
		})
	}
}

func TestParticipantCompletedWorkContextsReachProjectedRequests(t *testing.T) {
	for _, prebound := range []bool{false, true} {
		for _, mode := range []string{"cancel", "deadline", "both", "reentrant"} {
			t.Run(fmt.Sprintf("%v/%s", prebound, mode), func(t *testing.T) {
				observed := make(chan string, 64)
				var f *participantFixture
				f = newParticipantFixtureBackend(t, prebound, ParticipantOptions{}, nil, func(sessions chan<- collaborationToolSession) Backend {
					inner := toolSessionBackend(sessions)
					return backendFunc(func(ctx context.Context, request Request, emit func(Event)) (Response, error) {
						response, err := inner.Run(ctx, request, emit)
						if err != nil || request.Prompt != "source" {
							return response, err
						}
						var cause error = context.Canceled
						if mode == "deadline" {
							cause = context.DeadlineExceeded
						} else if mode == "both" {
							cause = errors.Join(context.Canceled, context.DeadlineExceeded)
						} else if mode == "reentrant" {
							return response, participantReentrantWrappedError{h: f.h, cause: cause, observed: observed}
						}
						return response, fmt.Errorf("private completed-work payload: %w", cause)
					})
				})
				source := f.start(t, "completed-source", "a")
				peerPropose(t, source, "active-peer", "b")
				root := collabReceive(t, f.h.CoordinatorRequests())
				f.decisions <- coordinatorDecisionFor(root, "route-to-b", "accept")
				if result := coordinatorResultFor(t, f.h, "route-to-b"); !result.Applied {
					t.Fatal("peer route rejected", result.Err)
				}
				target := collabReceive(t, f.sessions) // B's backend barrier is now active.
				if target.request.AgentID != f.agents[1].Status().AgentID || target.request.WorkID != source.request.WorkID || target.request.TaskID == "" {
					t.Fatal("wrong live peer task", target.request)
				}
				finishPeerSession(source)
				original := collabReceive(t, f.h.Outcomes()) // Observe A settlement before B proposes.
				check := func(err error) {
					t.Helper()
					if errors.Is(err, context.Canceled) != (mode != "deadline") || errors.Is(err, context.DeadlineExceeded) != (mode == "deadline" || mode == "both") {
						t.Fatal("completed work context classification lost", mode, err)
					}
				}
				check(original.Outcome.Err)
				if !strings.Contains(original.Outcome.Err.Error(), "private") || !strings.Contains(f.h.Snapshot().Work[0].Outcome.Outcome.Err.Error(), "private") {
					t.Fatal("privileged completed work error payload lost")
				}
				if original.State != "cancelled" || original.Outcome.Result.TaskID != source.request.TaskID || target.ctx.Err() != nil {
					t.Fatal("source completion did not retain live peer task")
				}
				// B uses its actual still-running task context and retained source work authority.
				_, err := participantExecute(target, map[string]any{"action": "propose", "key": "after-source", "revision": f.h.Snapshot().Coordinator.Revision, "effects": CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "b", Set: map[string]string{"status": "survived"}}}}})
				if err != nil {
					t.Fatal("live peer proposal rejected", err)
				}
				request := collabReceive(t, f.h.CoordinatorRequests())
				checkRequest := func(request CoordinatorRequest) {
					t.Helper()
					if request.Work.Outcome == nil || request.Proposal.Participant != "b" || request.Work.Outcome.Outcome.Result.TaskID != source.request.TaskID {
						t.Fatal("completed source outcome missing from B request")
					}
					check(request.Work.Outcome.Outcome.Err)
					if strings.Contains(request.Work.Outcome.Outcome.Err.Error(), "private") {
						t.Fatal("completed source payload leaked")
					}
					assertNoParticipantText(t, request, "private completed-work payload", "private validator payload")
				}
				checkRequest(request)
				decision := coordinatorDecisionFor(request, "record-peer-state", "update")
				decision.Effects = request.Effects
				f.decisions <- decision
				if result := coordinatorResultFor(t, f.h, decision.ID); !result.Applied {
					t.Fatal("live peer state update rejected", result.Err)
				}
				coordinator, err := f.h.CoordinatorView()
				if err != nil {
					t.Fatal(err)
				}
				for _, view := range []ParticipantView{coordinator, participantDiscover(t, target)} {
					found := false
					for _, row := range view.Records {
						if row.Request.ID == request.ID {
							checkRequest(row.Request)
							if row.State != "update" || len(row.Decisions) != 1 {
								t.Fatal("terminal completed-work history missing")
							}
							found = true
						}
					}
					if !found {
						t.Fatal("completed work request absent from projected history")
					}
				}
				host := f.h.Snapshot()
				for _, row := range host.Coordinator.Records {
					if row.Request.ID == request.ID {
						check(row.Request.Work.Outcome.Outcome.Err)
						if !strings.Contains(row.Request.Work.Outcome.Outcome.Err.Error(), "private") {
							t.Fatal("privileged source error payload lost")
						}
					}
				}
				if mode == "reentrant" {
					select {
					case <-observed:
					case <-time.After(time.Second):
						t.Fatal("reentrant source error hooks not exercised")
					}
				}
				finishPeerSession(target)
				peerRouteSnapshot(t, f.h, root.Proposal.ProposalID, true)
			})
		}
	}
}
