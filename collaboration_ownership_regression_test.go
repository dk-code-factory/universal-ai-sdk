package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A real public C1/Work/AssignedWork fixture, with both tool installation paths.
// Keeping the Agents here also retains their physical controller ownership.
func newOwnershipRegressionFixture(t *testing.T, prebound bool, aliases []string, operation CollaborationOperation, adjust func(*CollaborationOptions)) (*assignedFixture, chan Work) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	f := &assignedFixture{input: make(chan AssignedWork, 8), control: make(chan CollaborationControl, 8), sessions: make(chan collaborationToolSession, 16), cancel: cancel}
	legacy := make(chan Work, 8)
	o := CollaborationOptions{Work: legacy, AssignedWork: &AssignedWorkOptions{Work: f.input, StatusPolicy: acceptWorkPolicy}, Control: f.control, WorkTimeout: 8 * time.Second, EventCapacity: 1024, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }}}
	ownershipOptions(&o)
	if adjust != nil {
		adjust(&o)
	}
	var err error
	f.h, err = NewCollaboration(ctx, o)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	catalog := []CollaborationOperation{CollaborationWorkOperation(), CollaborationPeerOperation(), CollaborationCoordinatorOperation()}
	if operation.Execute != nil {
		catalog = append(catalog, operation)
	}
	bridge := mustBridge(t, catalog...)
	configs := make(map[string]AgentConfig)
	for _, alias := range aliases {
		name := "same"
		tools := []Tool{bridge.Tool()}
		if prebound {
			name = alias
			tools, err = f.h.Tools(alias, catalog...)
			if err != nil {
				t.Fatal(err)
			}
		}
		configs[name] = AgentConfig{Provider: Codex, Tools: tools}
	}
	f.team, err = New(Options{Backend: toolSessionBackend(f.sessions), Agents: configs, Concurrency: len(aliases), Prices: testPrices()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { _ = f.h.Close(); _ = f.team.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("ownership regression cleanup timed out")
		}
		runtime.KeepAlive(f.agents)
	})
	for _, alias := range aliases {
		name := "same"
		if prebound {
			name = alias
		}
		a, err := f.team.Start(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		f.agents = append(f.agents, a)
		if !prebound {
			if err := bridge.Bind(f.h, alias, a); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.h.Attach(alias, a); err != nil {
			t.Fatal(err)
		}
	}
	return f, legacy
}

func TestWorkOwnershipFirstReceiptSlicesAreCallerOwned(t *testing.T) {
	for _, rejected := range []bool{false, true} {
		t.Run(fmt.Sprint(rejected), func(t *testing.T) {
			f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.WorkOwnership.Validate = func(_ context.Context, tx WorkTransaction, _ WorkOwnershipSnapshot) error {
					if rejected && tx.ID == "copied-receipt" {
						return ErrUnavailable
					}
					return nil
				}
			})
			w := admitOwnershipWork(t, f, ownershipWork("old", "a"))
			old := collabReceive(t, f.sessions)
			applyOwnership(t, f.h, "retire", ownershipChange(w, "reassign", "b"))
			finishPeerSession(old)
			collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
			claimable := ownershipWork("claimable", "")
			claimable.Assignments[0].Claimable = true
			claimable.Assignments[0].Candidates = []string{"a"}
			claim := admitOwnershipWork(t, f, claimable)
			w = findOwnershipWork(t, f.h, "old")
			fence := f.h.Snapshot().WorkOwnership.Fences[0]
			tx := WorkTransaction{ID: "copied-receipt", Revision: f.h.Snapshot().WorkOwnership.Revision, Dependencies: []WorkDependency{{Dependent: "future", Prerequisite: "unknown"}}, Ownership: []WorkOwnershipChange{ownershipChange(claim, "claim", "a")}, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Outcome: "completed", Reason: "host observed the original operation", Revision: w.Revision, FenceRevision: fence.Revision}}}
			original := copyWorkTransaction(tx)
			first, err := f.h.ApplyWorkTransaction(context.Background(), tx)
			if rejected {
				if !errors.Is(err, ErrUnavailable) || first.Applied {
					t.Fatal(first, err)
				}
			} else if err != nil || !first.Applied {
				t.Fatal(first, err)
			}
			// Mutate every slice on the very first result, without cloning it first.
			first.Transaction.Dependencies[0].Prerequisite = "changed-dependency"
			first.Transaction.Ownership[0].Content = "changed-ownership"
			first.Transaction.Reconciliations[0].Reason = "changed-reconciliation"
			for _, stored := range f.h.Snapshot().WorkOwnership.Transactions {
				if stored.ID == first.ID && !reflect.DeepEqual(stored.Transaction, original) {
					t.Fatal("caller mutated retained history", stored)
				}
			}
			retry, retryErr := f.h.ApplyWorkTransaction(context.Background(), original)
			if retry.ID != first.ID || retry.Applied == rejected || !reflect.DeepEqual(retry.Transaction, original) || !errors.Is(retryErr, err) {
				t.Fatal(retry, retryErr)
			}
			if _, err := f.h.ApplyWorkTransaction(context.Background(), first.Transaction); !errors.Is(err, ErrWorkOwnership) {
				t.Fatal("mutated retry matched retained command", err)
			}
		})
	}
}

func TestWorkOwnershipColonLabelsInAtomicBatches(t *testing.T) {
	for _, prebound := range []bool{false, true} {
		for _, coordinator := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, coordinator), func(t *testing.T) {
				f, _ := newOwnershipRegressionFixture(t, prebound, []string{"c", "b:c", "source"}, CollaborationOperation{}, nil)
				admitOwnershipWork(t, f, ownershipWork("source-work", "source"))
				source := collabReceive(t, f.sessions)
				var changes []WorkOwnershipChange
				for _, pair := range [][2]string{{"a:b", "c"}, {"a", "b:c"}} {
					w := ownershipWork(pair[0], "")
					w.Assignments[0].Claimable = true
					w.Assignments[0].Candidates = []string{pair[1]}
					snapshot := admitOwnershipWork(t, f, w)
					changes = append(changes, ownershipChange(snapshot, "claim", pair[1]))
				}
				if coordinator {
					effects := CoordinatorEffects{Ownership: changes}
					if _, err := assignedTool(t, source, "coordinate", map[string]any{"action": "state", "key": "independent-pairs", "effects": effects}); err != nil {
						t.Fatal(err)
					}
					req := collabReceive(t, f.h.CoordinatorRequests())
					d := coordinatorDecisionFor(req, "independent-pairs", "update")
					d.Effects = effects
					f.h.coordinatorDecision(d)
					if r := collabReceive(t, f.h.CoordinatorResults()); !r.Applied {
						t.Fatal(r)
					}
				} else {
					applyOwnership(t, f.h, "independent-pairs", changes...)
				}
				seen := make(map[string]string)
				for i := 0; i < 2; i++ {
					s := collabReceive(t, f.sessions)
					seen[s.request.WorkID] = s.request.Participant
				}
				if !reflect.DeepEqual(seen, map[string]string{"a:b": "c", "a": "b:c"}) {
					t.Fatal(seen)
				}
				// A canonical SDK work callback hands its real policy to W1 and
				// must still commit after the C1 protocol helper has returned.
				if _, err := assignedReport(t, source, "completion", "protocol-handoff"); err != nil {
					t.Fatal(err)
				}
				if r := collabReceive(t, f.h.WorkStatusResults()); r.State != "committed" {
					t.Fatal(r)
				}
			})
		}
	}
}

func TestWorkOwnershipUnwrappedCallbackReturnInvalidatesValidator(t *testing.T) {
	for _, prebound := range []bool{false, true} {
		for _, coordinator := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, coordinator), func(t *testing.T) {
				entered, release := make(chan struct{}), make(chan struct{})
				validating, releaseValidation := make(chan struct{}), make(chan struct{})
				var releaseOnce, validationOnce sync.Once
				// Copy a fixed SDK definition but replace its implementation. Its
				// name and copied private metadata cannot exempt this host callback.
				op := CollaborationParticipantOperation()
				op.Execute = func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
					close(entered)
					<-release
					return nil, nil
				}
				f, _ := newOwnershipRegressionFixture(t, prebound, []string{"a", "b", "c"}, op, func(o *CollaborationOptions) {
					o.WorkOwnership.Validate = func(_ context.Context, tx WorkTransaction, s WorkOwnershipSnapshot) error {
						if tx.ID == "unrelated" {
							if len(s.Fences) != 1 || s.Fences[0].PhysicalSettled {
								return ErrUnavailable
							}
							close(validating)
							<-releaseValidation
						}
						return nil
					}
					if coordinator {
						o.Coordinator.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
							close(validating)
							<-releaseValidation
							return nil
						}
					}
				})
				t.Cleanup(func() {
					releaseOnce.Do(func() { close(release) })
					validationOnce.Do(func() { close(releaseValidation) })
				})
				w := admitOwnershipWork(t, f, ownershipWork("old", "a"))
				old := collabReceive(t, f.sessions)
				callback := make(chan error, 1)
				go func() {
					_, err := assignedTool(t, old, "participant", map[string]any{"action": "discover"})
					callback <- err
				}()
				waitOwnershipSignal(t, entered)
				applyOwnership(t, f.h, "retire-old", ownershipChange(w, "reassign", "b"))
				finishPeerSession(old)
				collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "old").History[0].Outcome != nil })
				if f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
					t.Fatal("old callback was not physically retained")
				}
				result := make(chan error, 1)
				var decision CoordinatorDecision
				if coordinator {
					admitOwnershipWork(t, f, ownershipWork("source", "c"))
					source := collabReceive(t, f.sessions)
					if _, err := assignedTool(t, source, "coordinate", map[string]any{"action": "state", "key": "unrelated", "effects": CoordinatorEffects{Dependencies: []WorkDependency{{Dependent: "future", Prerequisite: "missing"}}}}); err != nil {
						t.Fatal(err)
					}
					req := collabReceive(t, f.h.CoordinatorRequests())
					decision = coordinatorDecisionFor(req, "unrelated", "update")
					decision.Effects = req.Effects
					go f.h.coordinatorDecision(decision)
				} else {
					tx := WorkTransaction{ID: "unrelated", Revision: f.h.Snapshot().WorkOwnership.Revision, Dependencies: []WorkDependency{{Dependent: "future", Prerequisite: "missing"}}}
					go func() { _, err := f.h.ApplyWorkTransaction(context.Background(), tx); result <- err }()
				}
				waitOwnershipSignal(t, validating)
				before := f.h.Snapshot().WorkOwnership.Revision
				releaseOnce.Do(func() { close(release) })
				if err := collabReceive(t, callback); err != nil {
					t.Fatal(err)
				}
				if !f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled || before == f.h.Snapshot().WorkOwnership.Revision {
					t.Fatal("physical callback return did not change exact read set")
				}
				validationOnce.Do(func() { close(releaseValidation) })
				if coordinator {
					if r := collabReceive(t, f.h.CoordinatorResults()); r.Applied || !errors.Is(r.Err, ErrCoordinatorDecision) {
						t.Fatal(r)
					}
				} else if err := collabReceive(t, result); !errors.Is(err, ErrWorkOwnership) {
					t.Fatal(err)
				}
				if len(f.h.Snapshot().WorkOwnership.Dependencies) != 0 {
					t.Fatal("stale validation published graph")
				}
			})
		}
	}
}

func TestWorkDependenciesLegacyCallbackRetainsSettlementAndClose(t *testing.T) {
	for _, prebound := range []bool{false, true} {
		for _, closing := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, closing), func(t *testing.T) {
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				op := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
					close(entered)
					<-release
					return nil, nil
				})
				f, legacy := newOwnershipRegressionFixture(t, prebound, []string{"a", "b"}, op, nil)
				t.Cleanup(func() { once.Do(func() { close(release) }) })
				legacy <- Work{ID: "legacy", Goal: "original legacy work", Assignee: "a"}
				if r := collabReceive(t, f.h.Admissions()); !r.Admitted {
					t.Fatal(r)
				}
				old := collabReceive(t, f.sessions)
				callback := make(chan error, 1)
				go func() {
					_, err := assignedTool(t, old, "report", map[string]any{"text": "host callback"})
					callback <- err
				}()
				waitOwnershipSignal(t, entered)
				dependent := ownershipWork("dependent", "b")
				dependent.Dependencies = []WorkDependency{{Prerequisite: "legacy"}}
				admitOwnershipWork(t, f, dependent)
				finishPeerSession(old)
				actual := collabReceive(t, f.h.Outcomes())
				if actual.Outcome.Result.TaskID != old.request.TaskID || len(f.team.Ledger().Entries()) != 1 {
					t.Fatal(actual, f.team.Ledger().Entries())
				}
				// The real initial task has finished/charged, but the host callback
				// remains physically live. No dependent permit may be claimed.
				f.h.mu.Lock()
				settled := f.h.workSettledLocked(f.h.byID["legacy"])
				f.h.mu.Unlock()
				if settled || f.h.Snapshot().Delivery.OutstandingIntents != 0 {
					t.Fatal("legacy task outcome discharged its callback")
				}
				assertNoOwnershipSession(t, f)
				var closeResult chan error
				if closing {
					closeResult = make(chan error, 1)
					go func() { closeResult <- f.h.Close() }()
					collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return !f.h.accepting })
					select {
					case err := <-closeResult:
						t.Fatal("Close passed a physical callback", err)
					default:
					}
				}
				once.Do(func() { close(release) })
				if err := collabReceive(t, callback); err != nil {
					t.Fatal(err)
				}
				if closing {
					if err := collabReceive(t, closeResult); err != nil {
						t.Fatal(err)
					}
					assertNoOwnershipSession(t, f)
				} else {
					next := collabReceive(t, f.sessions)
					if next.request.WorkID != "dependent" {
						t.Fatal(next.request)
					}
					finishPeerSession(next)
					collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "dependent").Assignments[0].Outcome != nil })
					if len(f.team.Ledger().Entries()) != 2 {
						t.Fatal(f.team.Ledger().Entries())
					}
				}
			})
		}
	}
}

func TestWorkDependenciesKnownFailureBeyondUnresolvedEdge(t *testing.T) {
	for _, status := range []WorkStatus{WorkFailed, WorkCancelled} {
		for _, unresolvedFirst := range []bool{false, true} {
			t.Run(fmt.Sprint(status, unresolvedFirst), func(t *testing.T) {
				f := newAssignedFixture(t, false, 1, func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					return WorkStatusDecision{Revision: s.Revision, Status: status}, nil
				}, ownershipOptions)
				admitOwnershipWork(t, f, ownershipWork("terminal", "a"))
				terminal := collabReceive(t, f.sessions)
				if _, err := assignedReport(t, terminal, "completion", "terminal-host-policy"); err != nil {
					t.Fatal(err)
				}
				collabReceive(t, f.h.WorkStatusResults())
				collabReceive(t, f.h.AssignedOutcomes())
				d := ownershipWork("dependent", "b")
				d.Dependencies = []WorkDependency{{Prerequisite: "unknown"}, {Prerequisite: "terminal"}}
				if !unresolvedFirst {
					d.Dependencies[0], d.Dependencies[1] = d.Dependencies[1], d.Dependencies[0]
				}
				admitOwnershipWork(t, f, d)
				out := collabReceive(t, f.h.AssignedOutcomes())
				if out.Work.WorkID != "dependent" || out.Work.Status != WorkCancelled || !errors.Is(out.Work.Err, ErrWorkDependency) || !out.Work.Settled {
					t.Fatal(out)
				}
				assertNoOwnershipSession(t, f)
				if len(f.team.Ledger().Entries()) != 1 {
					t.Fatal(f.team.Ledger().Entries())
				}
			})
		}
	}
}

type ownershipProtocolContext struct {
	context.Context
	calls            atomic.Int32
	entered, release chan struct{}
}

func (ctx *ownershipProtocolContext) Value(key any) any {
	if _, ok := key.(collaborationExecutionKey); ok && ctx.calls.Add(1) == 2 {
		close(ctx.entered)
		<-ctx.release
	}
	return ctx.Context.Value(key)
}

func TestWorkOwnershipProtocolHandoffRetainsAdmission(t *testing.T) {
	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			f, legacy := newOwnershipRegressionFixture(t, prebound, []string{"a"}, CollaborationOperation{}, nil)
			legacy <- Work{ID: "legacy", Goal: "protocol source", Assignee: "a"}
			collabReceive(t, f.h.Admissions())
			source := collabReceive(t, f.sessions)
			ctx := &ownershipProtocolContext{Context: source.ctx, entered: make(chan struct{}), release: make(chan struct{})}
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(ctx.release) }) })
			call := source
			call.ctx = ctx
			callback := make(chan error, 1)
			go func() {
				_, err := assignedTool(t, call, "coordinate", map[string]any{"action": "state", "key": "handoff", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"test": "handoff"}}}}})
				callback <- err
			}()
			waitOwnershipSignal(t, ctx.entered)
			finishPeerSession(source)
			collabReceive(t, f.h.Outcomes())
			closed := make(chan error, 1)
			go func() { closed <- f.h.Close() }()
			collabEventually(t, func() bool { return f.h.Snapshot().Closed })
			if f.h.Snapshot().Done {
				t.Fatal("protocol callback was discharged before synchronized handoff")
			}
			once.Do(func() { close(ctx.release) })
			if err := collabReceive(t, callback); err == nil {
				t.Fatal("closed source published a protocol request")
			}
			if err := collabReceive(t, closed); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type ownershipChangedStampContext struct {
	context.Context
	other context.Context
	calls atomic.Int32
}

func (ctx *ownershipChangedStampContext) Value(key any) any {
	if _, ok := key.(collaborationExecutionKey); ok && ctx.calls.Add(1) > 1 {
		return ctx.other.Value(key)
	}
	return ctx.Context.Value(key)
}

func TestWorkOwnershipChangedStampCannotRelinquishForeignTicket(t *testing.T) {
	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			original, firstInput := newOwnershipRegressionFixture(t, prebound, []string{"a"}, CollaborationOperation{}, nil)
			foreign, secondInput := newOwnershipRegressionFixture(t, prebound, []string{"a"}, CollaborationOperation{}, nil)
			firstInput <- Work{ID: "source", Goal: "first actual source", Assignee: "a"}
			secondInput <- Work{ID: "source", Goal: "second actual source", Assignee: "a"}
			collabReceive(t, original.h.Admissions())
			collabReceive(t, foreign.h.Admissions())
			first, second := collabReceive(t, original.sessions), collabReceive(t, foreign.sessions)
			observed, stop, joined := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var stopOnce sync.Once
			go func() {
				defer close(joined)
				_ = original.h.Snapshot()
				close(observed)
				for {
					select {
					case <-stop:
						return
					default:
						// Snapshot reads callback occupancy under its actual registry
						// mutex while the other registry rejects the changed source.
						_ = original.h.Snapshot()
					}
				}
			}()
			t.Cleanup(func() { stopOnce.Do(func() { close(stop) }); waitOwnershipSignal(t, joined) })
			waitOwnershipSignal(t, observed)
			for i := 0; i < 100; i++ {
				call := first
				// Both stamps are genuine SDK Run values. The caller changes
				// which parent supplies Value only after C1 admitted the first.
				call.ctx = &ownershipChangedStampContext{Context: first.ctx, other: second.ctx}
				if _, err := assignedTool(t, call, "coordinate", map[string]any{"action": "state", "key": fmt.Sprint(i), "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"test": "changed source"}}}}}); !errors.Is(err, ErrCollaborationTools) {
					t.Fatal("changed source gained protocol authority", err)
				}
			}
			stopOnce.Do(func() { close(stop) })
			waitOwnershipSignal(t, joined)
			for _, f := range []*assignedFixture{original, foreign} {
				f.h.mu.Lock()
				active := f.h.callbackActive
				workActive := f.h.byID["source"].callbacks
				f.h.mu.Unlock()
				if active != 0 || workActive != 0 || len(f.h.Snapshot().Coordinator.Records) != 0 {
					t.Fatal("changed source leaked callback or proposal ownership", active, workActive)
				}
			}
		})
	}
}
