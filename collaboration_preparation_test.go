package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func preparedCoreTest(t *testing.T, ctx context.Context, options CollaborationOptions) *Collaboration {
	t.Helper()
	h, err := newPreparedCollaboration(ctx, collaborationOptions{CollaborationOptions: options})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = collabClose(t, h) })
	return h
}

func preparedOutputClosed[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("prepared core published output")
		}
	default:
		t.Fatal("SDK output remains open after Done")
	}
}

func assertPreparedCore(t *testing.T, h *Collaboration) {
	t.Helper()
	s := h.Snapshot()
	if !s.Closed || s.Done || len(s.Participants) != 0 || len(s.Work) != 0 || len(s.AssignedWork) != 0 {
		t.Fatal("preparation acquired runtime state", s)
	}
	h.mu.Lock()
	prepared, accepting := h.prepared, h.accepting
	h.mu.Unlock()
	if !prepared || accepting {
		t.Fatal("preparation started intake")
	}
	select {
	case <-h.Done():
		t.Fatal("prepared core ended before shutdown")
	default:
	}
}

func TestCollaborationPreparationToolConstructionOrders(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint("generic=", generic), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			var h *Collaboration
			var team *Orchestrator
			var a *Agent
			t.Cleanup(func() {
				defer runtime.KeepAlive(a)
				if team != nil {
					closed := make(chan struct{})
					go func() { _ = team.Close(); close(closed) }()
					collabDone(t, closed)
				}
			})
			t.Cleanup(func() {
				if h != nil {
					_ = collabClose(t, h)
				}
			})
			t.Cleanup(cancel)
			var runs, calls atomic.Int32
			operation := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
				calls.Add(1)
				return "accepted", nil
			})
			work := make(chan Work, 1)
			var bridge *CollaborationBridge
			var tools []Tool
			var err error
			if generic {
				bridge = mustBridge(t, operation)
				tools = []Tool{bridge.Tool()}
			} else {
				h, err = newPreparedCollaboration(ctx, collaborationOptions{CollaborationOptions: CollaborationOptions{Work: work}})
				if err != nil {
					t.Fatal(err)
				}
				tools, err = h.Tools("p", operation)
				if err != nil {
					t.Fatal(err)
				}
			}
			backend := backendFunc(func(ctx context.Context, req Request, _ func(Event)) (Response, error) {
				runs.Add(1)
				if stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution); ok && stamp.membership != nil {
					input := json.RawMessage(`{"text":"fresh"}`)
					if generic {
						input = json.RawMessage(`{"operation":"report","input":{"text":"fresh"}}`)
					}
					if _, err := req.Agent.Tools[0].Execute(ctx, input); err != nil {
						return Response{}, err
					}
				}
				return Response{Text: "done", Accounting: testAccounting()}, nil
			})
			team, err = New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex, Tools: tools}}, Prices: testPrices()})
			if err != nil {
				t.Fatal(err)
			}
			a, err = team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			if generic {
				// The agent genuinely starts before the prepared handle exists.
				h, err = newPreparedCollaboration(ctx, collaborationOptions{CollaborationOptions: CollaborationOptions{Work: work}})
				if err != nil {
					t.Fatal(err)
				}
				if err := bridge.Bind(h, "p", a); err != nil {
					t.Fatal(err)
				}
			}
			assertPreparedCore(t, h)
			if err := h.Attach("p", a); !errors.Is(err, ErrClosed) {
				t.Fatal("preparation allowed attachment", err)
			}
			if err := h.AttachSupervisor("supervisor", a, SupervisorOptions{}); !errors.Is(err, ErrClosed) {
				t.Fatal("preparation allowed supervisor attachment", err)
			}
			if runs.Load() != 0 || calls.Load() != 0 || len(team.Ledger().Entries()) != 0 {
				t.Fatal("tool preparation executed work")
			}
			h.mu.Lock()
			err = h.startLocked()
			again := h.startLocked()
			h.mu.Unlock()
			if err != nil || !errors.Is(again, ErrClosed) {
				t.Fatal("intake transition was not unique", err, again)
			}
			if err := h.Attach("p", a); err != nil {
				t.Fatal(err)
			}
			work <- Work{ID: "fresh", Assignee: "p", Goal: "explicit new work"}
			if admission := collabReceive(t, h.Admissions()); !admission.Admitted {
				t.Fatal(admission)
			}
			if result := collabReceive(t, h.Outcomes()); result.Outcome.Err != nil {
				t.Fatal(result)
			}
			if runs.Load() != 1 || calls.Load() != 1 {
				t.Fatal("prepared tools did not become usable through ordinary intake", runs.Load(), calls.Load())
			}
			close(work)
			collabDone(t, h.Done())
			task, err := a.Message(context.Background(), "caller still owns agent")
			if err != nil {
				t.Fatal("collaboration closed borrowed agent", err)
			}
			waitCtx, waitCancel := context.WithTimeout(ctx, 3*time.Second)
			result, err := task.Wait(waitCtx)
			waitCancel()
			if err != nil || result.Text != "done" {
				t.Fatal(result, err)
			}
		})
	}
}

func TestCollaborationPreparationDoesNotConsumeInputs(t *testing.T) {
	t.Parallel()
	for _, coordinator := range []bool{false, true} {
		t.Run(fmt.Sprint("coordinator=", coordinator), func(t *testing.T) {
			work := make(chan Work, 1)
			control := make(chan CollaborationControl, 1)
			assigned := make(chan AssignedWork, 1)
			status := make(chan WorkStatusProposal, 1)
			decisions := make(chan CoordinatorDecision, 1)
			peers := make(chan PeerDecision, 1)
			work <- Work{ID: "legacy", Assignee: "p", Goal: "not admitted"}
			control <- CollaborationControl{CancelWorkID: "legacy"}
			assigned <- AssignedWork{ID: "assigned", Goal: "not admitted"}
			status <- WorkStatusProposal{WorkID: "assigned", Key: "host", Kind: "completion"}
			decisions <- CoordinatorDecision{ID: "not-consumed"}
			peers <- PeerDecision{ID: "not-consumed"}
			var callbacks atomic.Int32
			clock := newCoordinatorClock()
			o := CollaborationOptions{
				Work: work, Control: control, Peers: &PeerOptions{},
				AssignedWork: &AssignedWorkOptions{Work: assigned, Proposals: status,
					StatusPolicy: func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
						callbacks.Add(1)
						return WorkStatusDecision{}, nil
					}},
				WorkLiveness: &WorkLivenessOptions{Clock: clock, Handler: func(context.Context, WorkEscalation) error {
					callbacks.Add(1)
					return nil
				}},
			}
			if coordinator {
				o.Coordinator = &CoordinatorOptions{Clock: clock, Decisions: decisions,
					ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
						callbacks.Add(1)
						return nil
					}}
			} else {
				o.Peers.Decisions = peers
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			h := preparedCoreTest(t, ctx, o)
			assertPreparedCore(t, h)
			if callbacks.Load() != 0 || len(work) != 1 || len(control) != 1 || len(assigned) != 1 || len(status) != 1 || len(decisions) != 1 || len(peers) != 1 {
				t.Fatal("prepared core consumed a caller input")
			}
			clock.mu.Lock()
			timers := len(clock.timers)
			clock.mu.Unlock()
			if timers != 0 {
				t.Fatal("preparation armed work timers", timers)
			}
			if err := collabClose(t, h); err != nil {
				t.Fatal(err)
			}
			if len(work) != 1 || len(control) != 1 || len(assigned) != 1 || len(status) != 1 || len(decisions) != 1 || len(peers) != 1 || callbacks.Load() != 0 {
				t.Fatal("shutdown consumed inputs or called host code")
			}
			preparedOutputClosed(t, h.Admissions())
			preparedOutputClosed(t, h.Outcomes())
			preparedOutputClosed(t, h.Events())
			preparedOutputClosed(t, h.AssignedAdmissions())
			preparedOutputClosed(t, h.AssignedOutcomes())
			preparedOutputClosed(t, h.WorkStatusResults())
			if !coordinator {
				preparedOutputClosed(t, h.PeerProposals())
			}
			preparedOutputClosed(t, h.PeerReceipts())
			preparedOutputClosed(t, h.WorkPingReceipts())
			preparedOutputClosed(t, h.WorkEscalations())
			if coordinator {
				preparedOutputClosed(t, h.CoordinatorRequests())
				preparedOutputClosed(t, h.CoordinatorResults())
			}
			// Closing every caller input here also detects an SDK ownership violation.
			close(work)
			close(control)
			close(assigned)
			close(status)
			close(decisions)
			close(peers)
		})
	}
}

func TestCollaborationPreparationRejectsHostMutations(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var callbacks atomic.Int32
	clock, err := NewManualCollaborationClock(time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	h := preparedCoreTest(t, ctx, CollaborationOptions{
		Room:        &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "p"}}},
		Coordinator: &CoordinatorOptions{Clock: clock}, Participants: &ParticipantOptions{},
		WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error {
			callbacks.Add(1)
			return nil
		}},
	})
	before := h.Snapshot()
	clock.state.mu.Lock()
	timers := len(clock.state.timers)
	clock.state.mu.Unlock()
	if timers != 0 {
		t.Fatal("prepared Room armed a deadline timer")
	}
	if err := h.SetPeerGroup("new-group"); !errors.Is(err, ErrClosed) {
		t.Fatal("prepared Room accepted a group change", err)
	}
	if err := h.SetParticipantPolicy(ParticipantOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatal("prepared Room accepted a participant policy", err)
	}
	if err := h.InvalidateCoordinatorPolicy(); !errors.Is(err, ErrClosed) {
		t.Fatal("prepared coordinator changed revision", err)
	}
	if err := h.InvalidateWorkOwnershipPolicy(); !errors.Is(err, ErrClosed) {
		t.Fatal("prepared ownership policy changed revision", err)
	}
	replacements := ReplacementOptions{
		Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
			callbacks.Add(1)
			return nil, ErrUnavailable
		},
		Validate: func(context.Context, ReplacementCandidate) error { callbacks.Add(1); return nil },
	}
	if err := h.EnableReplacements(replacements); !errors.Is(err, ErrReplacement) {
		t.Fatal("preparation enabled replacement authority", err)
	}
	tx := WorkTransaction{ID: "new-graph", Revision: before.WorkOwnership.Revision,
		Dependencies: []WorkDependency{{Dependent: "later", Prerequisite: "earlier"}}}
	if _, err := h.ApplyWorkTransaction(ctx, tx); !errors.Is(err, ErrClosed) {
		t.Fatal("preparation accepted a work transaction", err)
	}
	after := h.Snapshot()
	if before.Coordinator.Revision != after.Coordinator.Revision || before.ParticipantPolicy.Revision != after.ParticipantPolicy.Revision ||
		before.WorkOwnership.Revision != after.WorkOwnership.Revision || len(after.WorkOwnership.Transactions) != 0 || len(after.Peers.Groups) != 0 || callbacks.Load() != 0 {
		t.Fatal("rejected preparation mutation changed state", before, after)
	}
	assertPreparedCore(t, h)

	active := newCollaborationTest(t, CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{}})
	revision := active.Snapshot().WorkOwnership.Revision
	if err := active.InvalidateWorkOwnershipPolicy(); err != nil {
		t.Fatal("active ownership policy invalidation rejected", err)
	}
	if got := active.Snapshot().WorkOwnership.Revision; got == revision {
		t.Fatal("active ownership policy revision did not advance", got, revision)
	}
}

func TestCollaborationPreparationBindingFailurePreservesCandidate(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := preparedCoreTest(t, ctx, CollaborationOptions{})
	operation := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })
	bridge := mustBridge(t, operation)
	sessions := make(chan collaborationToolSession, 1)
	team, a := toolTestTeam(t, []Tool{bridge.Tool()}, toolSessionBackend(sessions))
	defer runtime.KeepAlive(a)
	task, err := a.Message(ctx, "hold actual native work")
	if err != nil {
		t.Fatal(err)
	}
	session := collabReceive(t, sessions)
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(session.finish) }) })
	if err := bridge.Bind(h, "p", a); !errors.Is(err, ErrAgentBusy) {
		t.Fatal("busy candidate bound", err)
	}
	release.Do(func() { close(session.finish) })
	waitCtx, waitCancel := context.WithTimeout(ctx, 3*time.Second)
	_, err = task.Wait(waitCtx)
	waitCancel()
	if err != nil {
		t.Fatal(err)
	}
	other := mustBridge(t, operation)
	if err := other.Bind(h, "p", a); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal("wrong catalog bound", err)
	}
	active := newCollaborationTest(t, CollaborationOptions{})
	if err := bridge.Bind(active, "p", a); err != nil {
		t.Fatal(err)
	}
	if err := active.Attach("p", a); err != nil {
		t.Fatal(err)
	}
	if err := bridge.Bind(h, "p", a); !errors.Is(err, ErrAgentLeased) {
		t.Fatal("leased candidate rebound", err)
	}
	if err := active.Detach("p"); err != nil {
		t.Fatal(err)
	}
	if err := bridge.Bind(h, "p", a); err != nil {
		t.Fatal(err)
	}
	if err := collabClose(t, h); err != nil {
		t.Fatal(err)
	}
	if err := bridge.Bind(h, "p", a); !errors.Is(err, ErrClosed) {
		t.Fatal("closed preparation rebound", err)
	}
	// No failed bind acquired membership or closed the caller-owned candidate.
	again, err := a.Message(ctx, "ordinary caller work")
	if err != nil {
		t.Fatal(err)
	}
	next := collabReceive(t, sessions)
	close(next.finish)
	waitCtx, waitCancel = context.WithTimeout(ctx, 3*time.Second)
	_, err = again.Wait(waitCtx)
	waitCancel()
	if err != nil {
		t.Fatal(err)
	}
	if len(team.Ledger().Entries()) != 2 {
		t.Fatal("unexpected preparation accounting")
	}
}

func TestCollaborationPreparationContextAndActivationRaces(t *testing.T) {
	t.Parallel()
	for i := 0; i < 40; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		h := preparedCoreTest(t, ctx, CollaborationOptions{})
		ready := make(chan struct{})
		results := make(chan error, 2)
		go func() {
			<-ready
			h.mu.Lock()
			err := h.startLocked()
			h.mu.Unlock()
			results <- err
		}()
		go func() { <-ready; results <- h.Close() }()
		close(ready)
		cancel()
		for n := 0; n < 2; n++ {
			err := collabReceive(t, results)
			if err != nil && !errors.Is(err, ErrClosed) && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		}
		collabDone(t, h.Done())
		h.mu.Lock()
		err := h.startLocked()
		h.mu.Unlock()
		if !errors.Is(err, ErrClosed) {
			t.Fatal("closed core restarted intake", err)
		}
		preparedOutputClosed(t, h.Admissions())
		preparedOutputClosed(t, h.Outcomes())
		preparedOutputClosed(t, h.Events())
	}
	for _, deadline := range []bool{false, true} {
		t.Run(fmt.Sprint("deadline=", deadline), func(t *testing.T) {
			var ctx context.Context
			var cancel context.CancelFunc
			if deadline {
				ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
			} else {
				ctx, cancel = context.WithCancel(context.Background())
			}
			defer cancel()
			h := preparedCoreTest(t, ctx, CollaborationOptions{})
			if !deadline {
				cancel()
			}
			collabDone(t, h.Done())
			want := context.Canceled
			if deadline {
				want = context.DeadlineExceeded
			}
			if !errors.Is(h.Err(), want) {
				t.Fatal("prepared cancellation lost its cause", h.Err(), want)
			}
			preparedOutputClosed(t, h.Events())
		})
	}
}
