package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSupervisorDetachReattachRetainsHistoryFreshAuthority(t *testing.T) {
	t.Parallel()

	f := newSupervisorFixture(t, 1, SupervisorOptions{}, nil)
	source := f.start(t, "first")
	peerPropose(t, source, "first", "b")
	finishPeerSession(source)
	first := collabReceive(t, f.calls)
	reply := supervisorReplyFor(first, "reject")
	supervisorSend(first, reply)
	before := collabReceive(t, f.h.SupervisorResults())
	oldEpoch := f.h.Snapshot().Supervisor.Epoch
	f.h.mu.Lock()
	oldLease := f.h.supervisor.lease
	f.h.mu.Unlock()
	if err := f.h.DetachSupervisor(); err != nil {
		t.Fatal(err)
	}
	// Caller ownership resumes without closing the native conversation.
	prompt, _ := json.Marshal(SupervisorRequest{})
	task, err := f.supervisor.Message(context.Background(), string(prompt))
	if err != nil {
		t.Fatal(err)
	}
	ordinary := collabReceive(t, f.calls)
	ordinary.reply <- supervisorTestReply{response: Response{Structured: mustCoordinatorJSON(SupervisorResponse{Version: 1, Decision: SupervisorDecision{Kind: "reject"}}), Accounting: testAccounting()}}
	if _, err = task.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err = f.h.AttachSupervisor("coordinator", f.supervisor, SupervisorOptions{}); err != nil {
		t.Fatal(err)
	}
	if s := f.h.Snapshot().Supervisor; s.Epoch != oldEpoch+1 || len(s.Records) != 1 || s.Records[0].Turns[0].Outcome.Result.TaskID != before.Turns[0].Outcome.Result.TaskID {
		t.Fatal(s)
	}
	if oldLease.context.Err() == nil {
		t.Fatal("retired role remained live")
	}
	secondSource := f.start(t, "second")
	peerPropose(t, secondSource, "second", "b")
	finishPeerSession(secondSource)
	second := collabReceive(t, f.calls)
	// A valid old response cannot be relabelled as the new request's decision.
	supervisorSend(second, reply)
	repair := collabReceive(t, f.calls)
	if repair.request.Request.ID != second.request.Request.ID {
		t.Fatal(repair.request)
	}
	supervisorSend(repair, supervisorReplyFor(repair, "reject"))
	out := collabReceive(t, f.h.SupervisorResults())
	if out.Err != nil || len(out.Turns) != 2 {
		t.Fatal(out)
	}
	if len(f.h.Snapshot().Supervisor.Records) != 2 {
		t.Fatal("reattachment lost history")
	}
	if !reflect.DeepEqual(f.supervisor.c.config.OutputSchema, CoordinatorOutputSchema()) { // normalized numeric types can differ; compare canonical bytes.
		a, _ := compileOutputSchema(CoordinatorOutputSchema())
		if !reflect.DeepEqual(f.supervisor.c.team.outputs[f.supervisor.c.name].document, a.document) {
			t.Fatal("attachment mutated schema")
		}
	}
}

func TestSupervisorRoleConfigurationAndAttachmentOrders(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"schema", "busy", "closed", "leased", "code-input", "alias", "same-name"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			bridge := mustBridge(t, CollaborationPeerOperation())
			sessions := make(chan collaborationToolSession, 2)
			co := &CoordinatorOptions{}
			if mode == "code-input" {
				co.Decisions = make(chan CoordinatorDecision)
			}
			h := newCollaborationTest(t, CollaborationOptions{Peers: &PeerOptions{}, Coordinator: co, EventCapacity: 128})
			config := AgentConfig{Provider: Codex, OutputSchema: CoordinatorOutputSchema(), Tools: []Tool{bridge.Tool()}}
			if mode == "schema" {
				config.OutputSchema = map[string]any{"type": "object"}
			}
			team, err := New(Options{Backend: toolSessionBackend(sessions), Agents: map[string]AgentConfig{"same": config}})
			if err != nil {
				t.Fatal(err)
			}
			a, err := team.Start(ctx, "same")
			if err != nil {
				t.Fatal(err)
			}
			var b *Agent
			t.Cleanup(func() {
				cancel()
				done := make(chan struct{})
				go func() { _ = h.Close(); _ = team.Close(); close(done) }()
				collabDone(t, done)
				runtime.KeepAlive(a)
				runtime.KeepAlive(b)
			})
			want := ErrSupervisorConfiguration
			switch mode {
			case "busy":
				if _, err = a.Message(ctx, "occupied"); err != nil {
					t.Fatal(err)
				}
				_ = collabReceive(t, sessions)
				want = ErrAgentBusy
			case "closed":
				if err = a.Close(); err != nil {
					t.Fatal(err)
				}
				want = ErrClosed
			case "leased":
				if err = bridge.Bind(h, "participant", a); err != nil {
					t.Fatal(err)
				}
				if err = h.Attach("participant", a); err != nil {
					t.Fatal(err)
				}
				want = ErrAgentLeased
			case "alias", "same-name":
				if err = bridge.Bind(h, "coordinator", a); err != nil {
					t.Fatal(err)
				}
				if err = h.AttachSupervisor("coordinator", a, SupervisorOptions{}); err != nil {
					t.Fatal(err)
				}
				b, err = team.Start(ctx, "same")
				if err != nil {
					t.Fatal(err)
				}
				if mode == "alias" {
					if err = bridge.Bind(h, "coordinator", b); err != nil {
						t.Fatal(err)
					}
					if err = h.Attach("coordinator", b); !errors.Is(err, ErrAgentLeased) {
						t.Fatal(err)
					}
					return
				}
				if err = bridge.Bind(h, "participant", b); err != nil {
					t.Fatal(err)
				}
				if err = h.Attach("participant", b); err != nil {
					t.Fatal(err)
				}
				snapshot := h.Snapshot()
				if snapshot.Supervisor.AgentID == snapshot.Participants[0].AgentID || a.Status().Agent != b.Status().Agent {
					t.Fatal(snapshot)
				}
				return
			}
			if err = h.AttachSupervisor("coordinator", a, SupervisorOptions{}); !errors.Is(err, want) {
				t.Fatalf("got %v want %v", err, want)
			}
		})
	}
}

func TestSupervisorInjectedClockQueueTurnAndRootDeadlines(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"queue", "turn", "root"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			clock := newCoordinatorClock()
			f := newSupervisorFixture(t, 1, SupervisorOptions{TurnTimeout: time.Second}, func(o *CollaborationOptions) { o.Coordinator.Clock = clock })
			source := f.start(t, "deadline")
			peerPropose(t, source, "proposal", "b")
			if mode != "queue" {
				finishPeerSession(source)
				call := collabReceive(t, f.calls)
				if mode == "root" {
					clock.Advance(6 * time.Second)
					// Observe expiry before releasing the model response. Advancing
					// the clock alone does not schedule its cancellation observer.
					collabDone(t, call.ctx.Done())
					supervisorSend(call, supervisorReplyFor(call, "accept"))
				} else {
					clock.Advance(time.Second)
				}
			} else {
				// task.queued proves actual ordinary queue acceptance while the
				// participant still owns the sole native slot.
				for {
					e := collabReceive(t, f.h.Events())
					if e.Participant == "coordinator" && e.Type == "task.queued" {
						break
					}
				}
				clock.Advance(time.Second)
			}
			out := collabReceive(t, f.h.SupervisorResults())
			if out.Err == nil || out.Decision != nil || len(out.Turns) != 1 {
				t.Fatal(out)
			}
			if mode != "root" && !errors.Is(out.Err, context.DeadlineExceeded) {
				t.Fatal("timeout lost cause", out.Err)
			}
			if mode == "queue" {
				select {
				case call := <-f.calls:
					t.Fatal("queued expired task invoked model", call)
				default:
				}
				finishPeerSession(source)
			}
			if len(f.h.Snapshot().Peers.Routes[0].Deliveries) != 0 {
				t.Fatal("expired output approved")
			}
		})
	}
}

func TestSupervisorFiniteRepairTurnPromptResponseAndOutputBounds(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"repairs", "root-turns", "turns", "requests", "pending", "prompt", "response", "output"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			o := SupervisorOptions{}
			switch mode {
			case "root-turns":
				o.MaxTurnsPerRoot = 1
			case "turns":
				o.MaxTurns = 1
			case "requests":
				o.MaxRequests = 1
			case "pending":
				o.MaxPending = 1
			case "prompt":
				o.MaxPromptBytes = 1
			case "response":
				o.MaxResponseBytes = 1
			case "output":
				o.ResultCapacity = 1
			}
			f := newSupervisorFixture(t, 2, o, nil)
			source := f.start(t, "bounds")
			peerPropose(t, source, "one", "b")
			if mode == "prompt" {
				out := collabReceive(t, f.h.SupervisorResults())
				if !errors.Is(out.Err, ErrCollaborationOverflow) || len(out.Turns) != 0 {
					t.Fatal(out)
				}
				return
			}
			call := collabReceive(t, f.calls)
			if mode == "pending" {
				_, err := peerCall(t, source, map[string]any{"action": "propose", "key": "two", "content": "bound", "recipients": []string{"b"}})
				if !errors.Is(err, ErrCollaborationOverflow) {
					t.Fatal(err)
				}
				collabDone(t, f.h.Done())
				if !errors.Is(f.h.Err(), ErrCollaborationOverflow) {
					t.Fatal(f.h.Err())
				}
				return
			}
			if mode == "repairs" || mode == "root-turns" || mode == "response" {
				call.reply <- supervisorTestReply{response: Response{Structured: []byte(`{}`), Accounting: testAccounting()}}
				if mode != "root-turns" {
					repair := collabReceive(t, f.calls)
					if repair.request.Repair != 1 {
						t.Fatal(repair.request)
					}
					if mode == "response" {
						supervisorSend(repair, supervisorReplyFor(repair, "accept"))
					} else {
						repair.reply <- supervisorTestReply{response: Response{Structured: []byte(`{}`), Accounting: testAccounting()}}
					}
				}
				out := collabReceive(t, f.h.SupervisorResults())
				if out.Err == nil || out.Decision != nil {
					t.Fatal(out)
				}
				return
			}
			supervisorSend(call, supervisorReplyFor(call, "reject"))
			if mode != "output" {
				_ = collabReceive(t, f.h.SupervisorResults())
			} else {
				f.h.mu.Lock()
				firstDone := f.h.supervisor.active == 0
				f.h.mu.Unlock()
				if !firstDone { // output occupancy is established by the actual result send.
					for {
						e := collabReceive(t, f.h.CoordinatorResults())
						if e.Decision.ID != "" {
							break
						}
					}
					collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.supervisor.active == 0 })
				}
			}
			_, err := peerCall(t, source, map[string]any{"action": "propose", "key": "two", "content": "bound", "recipients": []string{"b"}})
			if mode == "requests" {
				if !errors.Is(err, ErrCollaborationOverflow) {
					t.Fatal(err)
				}
				collabDone(t, f.h.Done())
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "turns" {
				out := collabReceive(t, f.h.SupervisorResults())
				if !errors.Is(out.Err, ErrWorkLimit) || len(out.Turns) != 0 {
					t.Fatal(out)
				}
				return
			}
			second := collabReceive(t, f.calls)
			supervisorSend(second, supervisorReplyFor(second, "reject"))
			collabDone(t, f.h.Done())
			snapshot := f.h.Snapshot()
			if !errors.Is(snapshot.Err, ErrCollaborationOverflow) || len(snapshot.Supervisor.Records) != 2 || snapshot.Supervisor.Records[1].State != "decided" {
				t.Fatal(snapshot)
			}
		})
	}
}

func TestSupervisorSerializedQueueAndRepairsKeepAdmissionDeadline(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"queue", "repair", "stale-repair"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			clock := newCoordinatorClock()
			f := newSupervisorFixture(t, 2, SupervisorOptions{TurnTimeout: time.Second}, func(o *CollaborationOptions) {
				o.Coordinator.Clock = clock
				o.Delivery = &WorkDeliveryOptions{MaxActive: 2}
			})
			firstSource := f.start(t, "bounded-first")
			peerPropose(t, firstSource, "first", "b")
			finishPeerSession(firstSource)
			first := collabReceive(t, f.calls)
			if mode == "queue" {
				secondSource := f.start(t, "bounded-second")
				peerPropose(t, secondSource, "second", "b")
				finishPeerSession(secondSource)
				// The second private request is admitted but cannot start another
				// supervisor turn while the first request owns the serialized adapter.
				if s := f.h.Snapshot().Supervisor; len(s.Records) != 2 || len(s.Records[1].Turns) != 0 {
					t.Fatal(s)
				}
				clock.Advance(time.Second)
				one := collabReceive(t, f.h.SupervisorResults())
				two := collabReceive(t, f.h.SupervisorResults())
				if !errors.Is(one.Err, context.DeadlineExceeded) || !errors.Is(two.Err, context.DeadlineExceeded) || len(one.Turns) != 1 || len(two.Turns) != 0 {
					t.Fatal(one, two)
				}
			} else {
				clock.Advance(600 * time.Millisecond)
				if mode == "stale-repair" {
					if err := f.h.InvalidateCoordinatorPolicy(); err != nil {
						t.Fatal(err)
					}
				}
				first.reply <- supervisorTestReply{response: Response{Structured: json.RawMessage(`{"broken"`), Accounting: testAccounting()}}
				if mode == "repair" {
					repair := collabReceive(t, f.calls)
					if repair.request.Request.Deadline != first.request.Request.Deadline {
						t.Fatal("repair restamped original deadline")
					}
					clock.Advance(400 * time.Millisecond)
				}
				out := collabReceive(t, f.h.SupervisorResults())
				if out.Err == nil || out.Decision != nil || len(out.Turns) != map[string]int{"repair": 2, "stale-repair": 1}[mode] {
					t.Fatal(out)
				}
			}
			select {
			case extra := <-f.calls:
				t.Fatal("expired or stale queued request executed", extra.request)
			default:
			}
		})
	}
}

func TestSupervisorCallbackClosureReadSetsAndFIFOProcessing(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"validator-close", "fifo"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var h *Collaboration
			f := newSupervisorFixture(t, 2, SupervisorOptions{AllowStatusSuggestions: true}, func(o *CollaborationOptions) {
				o.Coordinator.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
					_ = h.Snapshot()
					close(entered)
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if mode == "fifo" {
					o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}
				}
			})
			h = f.h
			source := f.start(t, "callbacks")
			peerPropose(t, source, "proposal", "b")
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			r := supervisorReplyFor(call, "accept")
			r.Decision.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer", "coordinate", "work", "participant"}}}
			r.Decision.Effects.Metadata = []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"approved": "yes"}}}
			supervisorSend(call, r)
			collabDone(t, entered)
			if mode == "fifo" {
				f.work <- Work{ID: "next", Goal: "next", Assignee: "c"}
				if !collabReceive(t, h.Admissions()).Admitted {
					t.Fatal("next not admitted")
				}
				snapshot := h.Snapshot()
				if snapshot.Delivery.Work[1].Phase != "pending" || snapshot.Delivery.Active != 1 || snapshot.Supervisor.Records[0].State != "submitted" {
					t.Fatal(snapshot)
				}
				unblock()
				out := collabReceive(t, h.SupervisorResults())
				if out.Err != nil {
					t.Fatal(out)
				}
				target := collabReceive(t, f.sessions)
				if target.request.WorkID != "callbacks" {
					t.Fatal(target.request)
				}
				finishPeerSession(target)
				next := collabReceive(t, f.sessions)
				if next.request.WorkID != "next" {
					t.Fatal(next.request)
				}
				finishPeerSession(next)
			} else {
				done := make(chan struct{})
				go func() { _ = f.supervisor.Close(); close(done) }()
				collabDone(t, done)
				unblock()
				out := collabReceive(t, h.SupervisorResults())
				if out.Decision == nil || out.Decision.Applied || len(h.Snapshot().Coordinator.Metadata) != 0 {
					t.Fatal(out)
				}
			}
		})
	}
}

func TestSupervisorSeparateStatusReceiptsUnauthorizedStaleAndPolicyClosure(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"unauthorized", "stale", "stale-room", "policy-close"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			f := newSupervisorFixture(t, 2, SupervisorOptions{AllowStatusSuggestions: mode != "unauthorized"}, func(o *CollaborationOptions) {
				o.Work = nil
				o.AssignedWork = &AssignedWorkOptions{StatusPolicy: func(ctx context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					close(entered)
					select {
					case <-release:
						return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
					case <-ctx.Done():
						return WorkStatusDecision{}, ctx.Err()
					}
				}}
			})
			f.assigned <- AssignedWork{ID: "status-errors", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "author"}}}
			_ = collabReceive(t, f.h.AssignedAdmissions())
			source := collabReceive(t, f.sessions)
			peerPropose(t, source, "proposal", "b")
			call := collabReceive(t, f.calls)
			r := supervisorReplyFor(call, "reject")
			revision := uint64(1)
			if call.request.Status != nil {
				revision = call.request.Status.Revision
			}
			if mode == "stale" {
				revision++
			}
			if mode == "stale-room" {
				if err := f.h.InvalidateCoordinatorPolicy(); err != nil {
					t.Fatal(err)
				}
			}
			r.Status = &SupervisorStatusSuggestion{Key: "claim", Kind: "completion", Content: "done", Revision: revision}
			supervisorSend(call, r)
			out := collabReceive(t, f.h.SupervisorResults())
			if out.Decision == nil || out.Decision.Applied == (mode == "stale-room") || out.Status == nil {
				t.Fatal(out)
			}
			if mode == "policy-close" {
				collabDone(t, entered)
				if err := f.h.DetachSupervisor(); !errors.Is(err, ErrAgentBusy) {
					t.Fatal(err)
				}
				done := make(chan struct{})
				go func() { _ = f.supervisor.Close(); close(done) }()
				collabDone(t, done)
				unblock()
				policy := collabReceive(t, f.h.WorkStatusResults())
				if policy.Err == nil || policy.State != "rejected" {
					t.Fatal(policy)
				}
				collabDone(t, f.h.Done())
				if s := f.h.Snapshot().Supervisor.Records[0]; s.StatusResult == nil || s.StatusResult.Err == nil {
					t.Fatal(s)
				}
			} else {
				if out.Status.State != "rejected" || out.Status.Err == nil {
					t.Fatal(out)
				}
				if f.h.Snapshot().AssignedWork[0].Status != WorkPending {
					t.Fatal("suggestion bypassed host")
				}
				finishPeerSession(source)
			}
		})
	}
}

func TestSupervisorConfiguredOverlapAndPartialUnknownSpending(t *testing.T) {
	t.Parallel()

	f := newSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) { o.Delivery = &WorkDeliveryOptions{MaxActive: 2} }, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
		o.SpendingLimits = &SpendingLimits{Agents: map[string]SpendingLimit{"supervisor": {LimitUSD: 1, ReservationUSD: 1, Valuation: EstimatedValuation, UnknownCost: ReserveUnknownCost}}}
	})
	source := f.start(t, "unknown")
	peerPropose(t, source, "proposal", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	partial := testAccounting()
	partial.Usage = json.RawMessage(`{"input_tokens":3,"output_tokens":2}`)
	call.reply <- supervisorTestReply{response: Response{Text: "genuine partial", Accounting: partial}, err: errors.New("failed")}
	out := collabReceive(t, f.h.SupervisorResults())
	if out.Err == nil || len(out.Turns) != 1 || out.Turns[0].Outcome.Result.Cost.EstimatedUSD != nil {
		t.Fatal(out)
	}
	rows := f.team.Ledger().Entries()
	seen := 0
	for _, row := range rows {
		if row.Participant == "coordinator" {
			seen++
			if row.TaskID != call.native.TaskID || row.EstimatedUSD != nil || !strings.Contains(row.Status, "failed") {
				t.Fatal(row)
			}
		}
	}
	if seen != 1 {
		t.Fatal(fmt.Sprint(rows))
	}
	// The genuine unknown turn consumes its reservation. The next supervisor
	// task is accounted as a normal no-model budget denial, without a retry.
	nextSource := f.start(t, "budget-denied")
	peerPropose(t, nextSource, "next", "b")
	finishPeerSession(nextSource)
	denied := collabReceive(t, f.h.SupervisorResults())
	if !errors.Is(denied.Err, ErrBudgetExhausted) || len(denied.Turns) != 1 || denied.Decision != nil || denied.Turns[0].Outcome.Result.TaskID == "" || denied.Turns[0].Outcome.Result.Cost.Status != "budget_denied" {
		t.Fatal(denied)
	}
	select {
	case call := <-f.calls:
		t.Fatal("budget denial invoked model", call.request)
	default:
	}
}

func TestSupervisorMissingStatusPolicyRejectsBeforeNativeWork(t *testing.T) {
	t.Parallel()

	f := newSupervisorFixture(t, 1, SupervisorOptions{AllowStatusSuggestions: true}, func(o *CollaborationOptions) {
		o.Work = nil
		o.AssignedWork = &AssignedWorkOptions{}
	})
	f.assigned <- AssignedWork{ID: "missing-policy", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "author"}}}
	admission := collabReceive(t, f.h.AssignedAdmissions())
	if admission.Admitted || !errors.Is(admission.Err, ErrWorkStatusPolicy) || len(f.team.Ledger().Entries()) != 0 || len(f.h.Snapshot().Supervisor.Records) != 0 {
		t.Fatal(admission)
	}
}

func TestSupervisorLateStatusCannotReopenTerminalWork(t *testing.T) {
	t.Parallel()

	clock := &supervisorStopGateClock{coordinatorFakeClock: newCoordinatorClock(), entered: make(chan struct{}), release: make(chan struct{})}
	proposals := make(chan WorkStatusProposal, 1)
	f := newSupervisorFixture(t, 2, SupervisorOptions{AllowStatusSuggestions: true, TurnTimeout: time.Second}, func(o *CollaborationOptions) {
		o.Work = nil
		o.Coordinator.Clock = clock
		o.AssignedWork = &AssignedWorkOptions{Proposals: proposals, StatusPolicy: func(_ context.Context, report WorkReport, snapshot AssignedWorkSnapshot) (WorkStatusDecision, error) {
			if !report.Host {
				t.Error("late supervisor suggestion reached policy")
			}
			return WorkStatusDecision{Revision: snapshot.Revision, Status: WorkCompleted}, nil
		}}
	})
	var once sync.Once
	unblock := func() { once.Do(func() { close(clock.release) }) }
	t.Cleanup(unblock) // Release the processing barrier before fixture cleanup.
	f.assigned <- AssignedWork{ID: "terminal", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "author"}}}
	if admission := collabReceive(t, f.h.AssignedAdmissions()); !admission.Admitted {
		t.Fatal(admission)
	}
	source := collabReceive(t, f.sessions)
	peerPropose(t, source, "proposal", "b")
	call := collabReceive(t, f.calls)
	reply := supervisorReplyFor(call, "reject")
	reply.Status = &SupervisorStatusSuggestion{Key: "late", Kind: "completion", Content: "old judgment", Revision: call.request.Status.Revision}
	supervisorSend(call, reply)
	collabDone(t, clock.entered)
	snapshot := f.h.Snapshot().AssignedWork[0]
	proposals <- WorkStatusProposal{WorkID: "terminal", Key: "verified", Kind: "completion", Content: "host evidence", Revision: snapshot.Revision}
	if result := collabReceive(t, f.h.WorkStatusResults()); result.State != "committed" || result.Err != nil {
		t.Fatal(result)
	}
	if s := f.h.Snapshot().AssignedWork[0]; s.Status != WorkCompleted || s.Settled {
		t.Fatal("processing reservation released before late response recording", s)
	}
	unblock()
	out := collabReceive(t, f.h.SupervisorResults())
	if out.Decision == nil || out.Decision.Applied || out.Status == nil || out.Status.State != "rejected" || !errors.Is(out.Status.Err, ErrWorkStatusStale) {
		t.Fatal(out)
	}
	if status := collabReceive(t, f.h.WorkStatusResults()); status.State != "rejected" {
		t.Fatal(status)
	}
	if outcome := collabReceive(t, f.h.AssignedOutcomes()); outcome.Work.Status != WorkCompleted || !outcome.Work.Settled || len(outcome.Work.Reports) != 1 {
		t.Fatal(outcome)
	}
}
