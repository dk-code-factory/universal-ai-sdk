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
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			if f.h != nil {
				_ = f.h.Close()
			}
			if f.team != nil {
				_ = f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("ownership regression cleanup timed out")
		}
		runtime.KeepAlive(f.agents)
	})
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
	t.Parallel()

	for _, rejected := range []bool{false, true} {
		t.Run(fmt.Sprint(rejected), func(t *testing.T) {
			t.Parallel()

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
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, coordinator := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, coordinator), func(t *testing.T) {
				t.Parallel()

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
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, coordinator := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, coordinator), func(t *testing.T) {
				t.Parallel()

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
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, closing := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, closing), func(t *testing.T) {
				t.Parallel()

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
	t.Parallel()

	for _, status := range []WorkStatus{WorkFailed, WorkCancelled} {
		for _, unresolvedFirst := range []bool{false, true} {
			t.Run(fmt.Sprint(status, unresolvedFirst), func(t *testing.T) {
				t.Parallel()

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
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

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
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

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

func ownershipSubmittingFixture(t *testing.T, prebound, features bool) (*assignedFixture, *collaborationIntentRequest, collaborationToolSession) {
	t.Helper()
	clock := manualClockForTest(t, manualClockTestTime)
	f, _ := newOwnershipRegressionFixture(t, prebound, []string{"a", "b"}, CollaborationOperation{}, func(o *CollaborationOptions) {
		if features {
			o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 4}
			o.WorkLiveness = &WorkLivenessOptions{Clock: clock, InactivityInterval: time.Hour}
		}
	})
	admitOwnershipWork(t, f, ownershipWork("occupier", "a"))
	first := collabReceive(t, f.sessions)
	admitOwnershipWork(t, f, ownershipWork("submitting", "a"))
	var request *collaborationIntentRequest
	collabEventually(t, func() bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		w := f.h.byID["submitting"]
		request = w.assigned.assignments[0].initial
		return request != nil && w.delivery.Announcements[0].State == "ready"
	})
	return f, request, first
}

func TestWorkOwnershipClaimedSubmissionBeforeQueuedIdentity(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, features := range []bool{false, true} {
			t.Run(fmt.Sprintf("prebound=%t/features=%t", prebound, features), func(t *testing.T) {
				t.Parallel()

				f, request, first := ownershipSubmittingFixture(t, prebound, features)
				queued, release := make(chan Event, 1), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				t.Cleanup(unblock)
				// The original a request still occupies its real per-lease queue.
				// Wrap this ready request's actual callback before dispatch can read it.
				f.h.mu.Lock()
				publish := request.event
				request.event = func(e Event) {
					if e.Type == "task.queued" {
						queued <- e
						<-release
					}
					publish(e)
				}
				f.h.mu.Unlock()
				finishPeerSession(first)
				actual := collabReceive(t, queued)
				collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "occupier").Assignments[0].Outcome != nil })
				// work.accept has really accepted this original task. The controller
				// mutex is now free, but its internal task.queued binding is held.
				if actual.TaskID == "" || actual.WorkID != "submitting" || actual.AgentID != f.agents[0].Status().AgentID {
					t.Fatal(actual)
				}
				details := f.agents[0].DetailedStatus()
				if len(details.Tasks) != 1 || details.Tasks[0].TaskID != actual.TaskID || details.Queued != 1 {
					t.Fatal("real workload acceptance missing", details)
				}
				f.h.mu.Lock()
				claimed := request.guard.authorization().Load() == 1 && !request.finished && request.taskID == "" && request.intent.assignment.row.TaskID == ""
				f.h.mu.Unlock()
				if !claimed {
					t.Fatal("not an unfinished claimed submission before internal identity")
				}
				if features {
					row := limitStateFor(t, f.h, "submitting")
					if row.Accepted != 0 || row.Reserved != 1 || row.InFlight != 1 || len(row.Attempts) != 1 || row.Attempts[0].TaskID != "" {
						t.Fatal("internal queued identity or reservation changed early", row)
					}
				}
				w := findOwnershipWork(t, f.h, "submitting")
				applyOwnership(t, f.h, "claimed-before-internal-queued", ownershipChange(w, "reassign", "b"))
				snapshot := f.h.Snapshot()
				w = findOwnershipWork(t, f.h, w.WorkID)
				if len(snapshot.WorkOwnership.Fences) != 1 || !w.Assignments[0].ContinuationBlocked || len(w.History) != 1 || w.History[0].TaskID != "" {
					t.Fatal("claimed submission lost its uncertainty fence", snapshot.WorkOwnership, w)
				}
				fence := snapshot.WorkOwnership.Fences[0]
				if fence.PhysicalSettled || fence.Reconciled || len(fence.TaskIDs) != 0 || fence.Epoch != 1 || fence.AgentID != actual.AgentID {
					t.Fatal(fence)
				}
				if features {
					row := limitStateFor(t, f.h, w.WorkID)
					if row.Accepted != 0 || row.Reserved != 1 || row.InFlight != 1 || len(row.Attempts) != 1 || row.Attempts[0].TaskID != "" || row.Attempts[0].Epoch != 1 {
						t.Fatal("ownership commit released the submitting reservation", row)
					}
				}
				assertNoOwnershipSession(t, f)
				if len(f.team.Ledger().Entries()) != 1 {
					t.Fatal("unpublished accepted task invented settlement", f.team.Ledger().Entries())
				}
				// Exact host disposition does not release the actual submitting owner.
				tx := WorkTransaction{ID: "host-disposition-before-publication", Revision: snapshot.WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "abandoned", Reason: "host retired the old native conversation"}}}
				if _, err := f.h.ApplyWorkTransaction(context.Background(), tx); err != nil {
					t.Fatal(err)
				}
				w = findOwnershipWork(t, f.h, w.WorkID)
				tx = WorkTransaction{ID: "continue-before-real-publication", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(w, "continue", "b")}}
				if _, err := f.h.ApplyWorkTransaction(context.Background(), tx); !errors.Is(err, ErrWorkUnresolved) {
					t.Fatal("host disposition invented physical settlement", err)
				}
				unblock() // Forward the one real event, unchanged, to its original owner.
				old := collabReceive(t, f.sessions)
				if old.request.TaskID != actual.TaskID || old.request.Participant != "a" || old.request.WorkID != w.WorkID {
					t.Fatal(old.request)
				}
				snapshot = f.h.Snapshot()
				fence = snapshot.WorkOwnership.Fences[0]
				if fence.PhysicalSettled || len(fence.TaskIDs) != 1 || fence.TaskIDs[0] != actual.TaskID {
					t.Fatal("real identity was not added to original fence", fence)
				}
				if features {
					row := limitStateFor(t, f.h, w.WorkID)
					if row.Accepted != 1 || row.Reserved != 0 || row.InFlight != 1 || row.Attempts[0].TaskID != actual.TaskID || row.Attempts[0].Epoch != 1 {
						t.Fatal(row)
					}
				}
				finishPeerSession(old)
				collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
				w = findOwnershipWork(t, f.h, w.WorkID)
				if w.History[0].TaskID != actual.TaskID || w.History[0].Outcome == nil || w.History[0].Outcome.Result.TaskID != actual.TaskID {
					t.Fatal(w)
				}
				entries := f.team.Ledger().Entries()
				if len(entries) != 2 || entries[1].TaskID != actual.TaskID || !reflect.DeepEqual(entries[1], w.History[0].Outcome.Result.Cost) {
					t.Fatal("old actual Wait/accounting owner changed", entries, w.History)
				}
				assertNoOwnershipSession(t, f)
				applyOwnership(t, f.h, "fresh-explicit-after-real-settlement", ownershipChange(w, "continue", "b"))
				next := collabReceive(t, f.sessions)
				if next.request.Participant != "b" || next.request.TaskID == actual.TaskID || next.request.WorkID != w.WorkID {
					t.Fatal(next.request)
				}
				finishPeerSession(next)
				collabEventually(t, func() bool { return findOwnershipWork(t, f.h, w.WorkID).Assignments[0].Outcome != nil })
				for _, id := range []string{w.WorkID, "occupier"} {
					f.control <- CollaborationControl{CancelWorkID: id}
				}
				for i := 0; i < 2; i++ {
					if out := collabReceive(t, f.h.AssignedOutcomes()); !out.Work.Settled {
						t.Fatal(out)
					}
				}
				if entries = f.team.Ledger().Entries(); len(entries) != 3 || entries[2].TaskID != next.request.TaskID {
					t.Fatal("continuation replayed or lost actual accounting", entries)
				}
				if features {
					row := limitStateFor(t, f.h, w.WorkID)
					if row.Accepted != 2 || row.Reserved != 0 || row.InFlight != 0 || row.Attempts[0].TaskID != actual.TaskID || row.Attempts[1].TaskID != next.request.TaskID || row.Attempts[1].Epoch != 2 {
						t.Fatal(row)
					}
				}
			})
		}
	}
}

func TestWorkOwnershipClaimedSubmissionDefinitiveQueueRejection(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, features := range []bool{false, true} {
			t.Run(fmt.Sprintf("prebound=%t/features=%t", prebound, features), func(t *testing.T) {
				t.Parallel()

				f, request, first := ownershipSubmittingFixture(t, prebound, features)
				// Hold one real controller-accepted filler before its publication ends.
				// Even if dequeued, it cannot acquire execution/clear Queued until then.
				f.team.work.mu.Lock()
				f.team.work.queueCapacity = 1
				f.team.work.mu.Unlock()
				queued, release := make(chan Event, 1), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				ctx, cancel := context.WithCancel(f.h.context)
				t.Cleanup(func() { cancel(); unblock() })
				type submission struct {
					task *TaskHandle
					err  error
				}
				submitted := make(chan submission, 1)
				go func() {
					task, err := f.agents[0].c.submitOwned(ctx, "real queued capacity filler", nil, MessageOptions{Correlation: Correlation{CollaborationID: f.h.id, WorkID: "capacity-filler", Participant: "a"}}, f.h, func(e Event) {
						if e.Type == "task.queued" {
							queued <- e
							<-release
						}
					})
					submitted <- submission{task, err}
				}()
				fillerEvent := collabReceive(t, queued)
				if fillerEvent.TaskID == "" {
					t.Fatal(fillerEvent)
				}
				finishPeerSession(first)
				collabEventually(t, func() bool {
					f.h.mu.Lock()
					defer f.h.mu.Unlock()
					return request.finished && request.intent.assignment.row.Outcome != nil
				})
				f.h.mu.Lock()
				rejected := request.guard.authorization().Load() == 1 && request.taskID == "" && errors.Is(request.err, ErrQueueFull)
				f.h.mu.Unlock()
				w := findOwnershipWork(t, f.h, "submitting")
				if !rejected || w.Assignments[0].TaskID != "" || w.Assignments[0].Outcome.Result.TaskID != "" || !errors.Is(w.Assignments[0].Outcome.Err, ErrQueueFull) {
					t.Fatal("permit became invented acceptance", w)
				}
				if features {
					row := limitStateFor(t, f.h, w.WorkID)
					if row.Accepted != 0 || row.Reserved != 0 || row.InFlight != 0 || len(row.Attempts) != 1 || row.Attempts[0].State != "rejected" || row.Attempts[0].TaskID != "" {
						t.Fatal("definitive rejection did not refund only unaccepted attempt", row)
					}
				}
				if len(f.team.Ledger().Entries()) != 1 || f.team.Ledger().Entries()[0].TaskID != first.request.TaskID {
					t.Fatal("rejection or held filler invented accounting", f.team.Ledger().Entries())
				}
				assertNoOwnershipSession(t, f)
				unblock()
				filler := collabReceive(t, submitted)
				if filler.err != nil || filler.task == nil {
					t.Fatal(filler)
				}
				actualFiller := collabReceive(t, f.sessions)
				if actualFiller.request.TaskID != fillerEvent.TaskID || actualFiller.request.WorkID != "capacity-filler" {
					t.Fatal(actualFiller.request)
				}
				finishPeerSession(actualFiller)
				wait, stop := context.WithTimeout(context.Background(), 3*time.Second)
				defer stop()
				result, err := filler.task.Wait(wait)
				if err != nil || result.TaskID != fillerEvent.TaskID || len(f.team.Ledger().Entries()) != 2 {
					t.Fatal(result, err, f.team.Ledger().Entries())
				}
				// This real rejection has already returned: claimed is not accepted,
				// and a finished no-task owner needs no uncertain-execution fence.
				applyOwnership(t, f.h, "reassign-after-definitive-rejection", ownershipChange(w, "reassign", "b"))
				w = findOwnershipWork(t, f.h, w.WorkID)
				if len(f.h.Snapshot().WorkOwnership.Fences) != 0 || w.Assignments[0].ContinuationBlocked || w.History[0].TaskID != "" || !errors.Is(w.History[0].Outcome.Err, ErrQueueFull) {
					t.Fatal(w)
				}
				next := collabReceive(t, f.sessions)
				if next.request.Participant != "b" || next.request.WorkID != w.WorkID || next.request.TaskID == fillerEvent.TaskID || next.request.TaskID == first.request.TaskID {
					t.Fatal(next.request)
				}
				finishPeerSession(next)
				collabEventually(t, func() bool { return findOwnershipWork(t, f.h, w.WorkID).Assignments[0].Outcome != nil })
				for _, id := range []string{w.WorkID, "occupier"} {
					f.control <- CollaborationControl{CancelWorkID: id}
				}
				for i := 0; i < 2; i++ {
					if out := collabReceive(t, f.h.AssignedOutcomes()); !out.Work.Settled {
						t.Fatal(out)
					}
				}
				entries := f.team.Ledger().Entries()
				if len(entries) != 3 || entries[2].TaskID != next.request.TaskID || entries[2].Participant != "b" || entries[2].WorkID != w.WorkID {
					t.Fatal(entries)
				}
				if features {
					row := limitStateFor(t, f.h, w.WorkID)
					if row.Accepted != 1 || row.Reserved != 0 || row.InFlight != 0 || len(row.Attempts) != 2 || row.Attempts[1].TaskID != next.request.TaskID || row.Attempts[1].Epoch != 2 {
						t.Fatal(row)
					}
				}
			})
		}
	}
}

func TestWorkOwnershipRetainedCallbackReturnInvalidatesUnrelatedValidator(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, owner := range []string{"c3", "w4"} {
			for _, authority := range []string{"direct", "c3"} {
				t.Run(fmt.Sprintf("prebound=%t/owner=%s/authority=%s", prebound, owner, authority), func(t *testing.T) {
					t.Parallel()

					oldEntered, oldRelease := make(chan struct{}), make(chan struct{})
					probeEntered, probeRelease := make(chan struct{}), make(chan struct{})
					var oldOnce, probeOnce sync.Once
					clock := newCoordinatorClock()
					var f *assignedFixture
					f, _ = newOwnershipRegressionFixture(t, prebound, []string{"a", "b", "c"}, CollaborationOperation{}, func(o *CollaborationOptions) {
						o.AssignedWork.StatusPolicy = rejectWorkPolicy
						o.WorkOwnership.Validate = func(_ context.Context, tx WorkTransaction, s WorkOwnershipSnapshot) error {
							if tx.ID == "probe" {
								if len(s.Fences) != 1 || s.Fences[0].PhysicalSettled {
									return ErrUnavailable
								}
								close(probeEntered)
								<-probeRelease
							}
							return nil
						}
						o.Coordinator.Clock = clock
						o.Coordinator.ValidateGrants = func(_ context.Context, _ CoordinatorRequest, d CoordinatorDecision) error {
							if d.ID == "old-slow" {
								close(oldEntered)
								<-oldRelease
							}
							if d.ID == "probe" {
								s := f.h.Snapshot().WorkOwnership
								if len(s.Fences) != 1 || s.Fences[0].PhysicalSettled {
									return ErrUnavailable
								}
								close(probeEntered)
								<-probeRelease
							}
							return nil
						}
						if owner == "w4" {
							o.WorkLiveness = livenessOptions(clock)
							o.WorkLiveness.Handler = func(context.Context, WorkEscalation) error {
								close(oldEntered)
								<-oldRelease
								return nil
							}
						}
					})
					t.Cleanup(func() {
						oldOnce.Do(func() { close(oldRelease) })
						probeOnce.Do(func() { close(probeRelease) })
					})
					admitOwnershipWork(t, f, ownershipWork("retired", "a"))
					old := collabReceive(t, f.sessions)
					if _, err := assignedReport(t, old, "progress", "actual-old-report"); err != nil {
						t.Fatal(err)
					}
					collabReceive(t, f.h.WorkStatusResults())
					var oldDecision CoordinatorDecision
					var ping collaborationToolSession
					if owner == "c3" {
						effects := CoordinatorEffects{Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"work"}}}}
						if _, err := assignedTool(t, old, "coordinate", map[string]any{"action": "state", "key": "old-route", "effects": effects}); err != nil {
							t.Fatal(err)
						}
						req := collabReceive(t, f.h.CoordinatorRequests())
						oldDecision = coordinatorDecisionFor(req, "old-slow", "update")
						oldDecision.Effects = effects
						f.h.coordinatorDecision(oldDecision)
						waitOwnershipSignal(t, oldEntered)
						finishPeerSession(old)
						// Observe actual Wait and assignment outcome before capturing
						// the retirement revision; the C3 callback remains held.
						collabEventually(t, func() bool {
							f.h.mu.Lock()
							defer f.h.mu.Unlock()
							work := f.h.byID["retired"]
							a := work.assigned.assignments[0]
							return work.nativeActive == 0 && a.initial.finished && a.row.Outcome != nil && work.callbacks == 0 && work.assigned.workers == 0
						})
					} else {
						finishPeerSession(old)
						collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "retired").Assignments[0].Outcome != nil })
						livenessTick(f.h, clock, 100*time.Millisecond)
						ping = collabReceive(t, f.sessions)
						livenessTick(f.h, clock, 50*time.Millisecond)
						waitOwnershipSignal(t, oldEntered)
					}
					w := findOwnershipWork(t, f.h, "retired")
					applyOwnership(t, f.h, "retire-callback-source", ownershipChange(w, "reassign", "b"))
					if owner == "w4" {
						finishPeerSession(ping)
					}
					collabEventually(t, func() bool {
						f.h.mu.Lock()
						defer f.h.mu.Unlock()
						work := f.h.byID["retired"]
						return work.nativeActive == 0 && work.peerActive == 0 && work.supervisorActive == 0 && work.callbacks == 0 && work.assigned.workers == 0 && work.assigned.retired[0].row.Outcome != nil
					})
					w = findOwnershipWork(t, f.h, w.WorkID)
					if w.Status != WorkPending || w.Settled || len(w.Reports) != 1 || w.History[0].TaskID != old.request.TaskID || f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
						t.Fatal("actual retired callback was not the retained physical owner", w)
					}
					// All old native/route/report owners have actually returned. Only
					// the held C3 validation or W4 handler can release this fence.
					entries := f.team.Ledger().Entries()
					wantRows := 1
					if owner == "w4" {
						wantRows++
					}
					if len(entries) != wantRows || entries[0].TaskID != old.request.TaskID || !reflect.DeepEqual(entries[0], w.History[0].Outcome.Result.Cost) {
						t.Fatal(entries, w.History)
					}
					effects := CoordinatorEffects{Dependencies: []WorkDependency{{Dependent: "future", Prerequisite: "missing"}}}
					result := make(chan error, 1)
					var request CoordinatorRequest
					var source collaborationToolSession
					if authority == "c3" {
						admitOwnershipWork(t, f, ownershipWork("other-source", "c"))
						source = collabReceive(t, f.sessions)
						if _, err := assignedTool(t, source, "coordinate", map[string]any{"action": "state", "key": "other-route", "effects": effects}); err != nil {
							t.Fatal(err)
						}
						request = collabReceive(t, f.h.CoordinatorRequests())
						d := coordinatorDecisionFor(request, "probe", "update")
						d.Effects = effects
						f.h.coordinatorDecision(d)
					} else {
						tx := WorkTransaction{ID: "probe", Revision: f.h.Snapshot().WorkOwnership.Revision, Dependencies: effects.Dependencies}
						go func() { _, err := f.h.ApplyWorkTransaction(context.Background(), tx); result <- err }()
					}
					waitOwnershipSignal(t, probeEntered)
					before := f.h.Snapshot().WorkOwnership.Revision
					oldOnce.Do(func() { close(oldRelease) })
					if owner == "c3" {
						if r := coordinatorResultFor(t, f.h, oldDecision.ID); r.Applied || r.Err == nil {
							t.Fatal("retired source callback committed", r)
						}
					}
					collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
					after := f.h.Snapshot().WorkOwnership.Revision
					if before.Peer != after.Peer || before.State != after.State || findOwnershipWork(t, f.h, w.WorkID).Revision != w.Revision || len(f.team.Ledger().Entries()) != wantRows {
						t.Fatal("callback-return isolation changed another authority", before, after)
					}
					probeOnce.Do(func() { close(probeRelease) })
					if authority == "c3" {
						r := coordinatorResultFor(t, f.h, "probe")
						if r.Applied || r.Err == nil {
							t.Fatal("stale callback validation committed graph", r)
						}
					} else if err := collabReceive(t, result); !errors.Is(err, ErrWorkOwnership) {
						t.Fatal("stale callback validation committed graph", err)
					}
					if before.Work == after.Work || len(f.h.Snapshot().WorkOwnership.Dependencies) != 0 {
						t.Fatal("callback return did not invalidate the exact physical read set", before, after)
					}
					// Fresh unchanged validation must succeed, including C3's own
					// active-route reservation. No lifecycle change may self-revoke it.
					if authority == "c3" {
						d := coordinatorDecisionFor(request, "fresh-probe", "update")
						d.Revision = f.h.Snapshot().Coordinator.Revision
						d.Effects = effects
						f.h.coordinatorDecision(d)
						if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied || r.Err != nil {
							t.Fatal("own validation reservation invalidated fresh decision", r)
						}
						finishPeerSession(source)
					} else {
						tx := WorkTransaction{ID: "fresh-probe", Revision: f.h.Snapshot().WorkOwnership.Revision, Dependencies: effects.Dependencies}
						if r, err := f.h.ApplyWorkTransaction(context.Background(), tx); err != nil || !r.Applied {
							t.Fatal(r, err)
						}
					}
					if len(f.h.Snapshot().WorkOwnership.Dependencies) != 1 {
						t.Fatal("fresh graph was not committed")
					}
					assertNoOwnershipSession(t, f)
				})
			}
		}
	}
}
