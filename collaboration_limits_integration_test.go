package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type executionLimitFixture struct {
	h       *Collaboration
	team    *Orchestrator
	agent   *Agent
	work    chan Work
	control chan CollaborationControl
	cancel  context.CancelFunc
	bridge  *CollaborationBridge
}

func newExecutionLimitFixture(t *testing.T, backend Backend, adjust func(*CollaborationOptions, *Options), prebound bool, journals ...*CheckpointJournalOptions) *executionLimitFixture {
	return newExecutionLimitFixtureTimeout(t, 15*time.Second, backend, adjust, prebound, journals...)
}
func newExecutionLimitFixtureTimeout(t *testing.T, timeout time.Duration, backend Backend, adjust func(*CollaborationOptions, *Options), prebound bool, journals ...*CheckpointJournalOptions) *executionLimitFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	f := &executionLimitFixture{work: make(chan Work, 32), control: make(chan CollaborationControl, 8), cancel: cancel}
	o := CollaborationOptions{Work: f.work, Control: f.control, EventCapacity: 8192, AdmissionCapacity: 1024, OutcomeCapacity: 1024, Limits: &CollaborationLimits{}}
	teamOptions := Options{Backend: backend, Concurrency: 1, Agents: map[string]AgentConfig{"worker": {Provider: Codex}}, Prices: testPrices()}
	if adjust != nil {
		adjust(&o, &teamOptions)
	}
	var err error
	var journal *CheckpointJournalOptions
	if len(journals) > 0 {
		journal = journals[0]
	}
	f.h, err = newCollaboration(ctx, collaborationOptions{CollaborationOptions: o, Journal: journal})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			_ = f.h.Close()
			if f.team != nil {
				_ = f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("execution limits cleanup timed out")
		}
		runtime.KeepAlive(f.agent)
	})
	cfg := teamOptions.Agents["worker"]
	var bridge *CollaborationBridge
	if prebound {
		var collaborationTools []Tool
		collaborationTools, err = f.h.Tools("worker", CollaborationPeerOperation(), CollaborationCoordinatorOperation(), CollaborationWorkOperation())
		cfg.Tools = append(cfg.Tools, collaborationTools...)
	} else {
		bridge, err = NewCollaborationBridge(CollaborationPeerOperation(), CollaborationCoordinatorOperation(), CollaborationWorkOperation())
		if err == nil {
			cfg.Tools = append(cfg.Tools, bridge.Tool())
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	f.bridge = bridge
	teamOptions.Agents["worker"] = cfg
	f.team, err = New(teamOptions)
	if err != nil {
		t.Fatal(err)
	}
	f.agent, err = f.team.Start(ctx, "worker")
	if err != nil {
		t.Fatal(err)
	}
	if bridge != nil {
		if err = bridge.Bind(f.h, "worker", f.agent); err != nil {
			t.Fatal(err)
		}
	}
	if err = f.h.Attach("worker", f.agent); err != nil {
		t.Fatal(err)
	}
	return f
}
func (f *executionLimitFixture) admit(t *testing.T, id string) WorkAdmission {
	t.Helper()
	f.work <- Work{ID: id, Goal: "goal", Assignee: "worker"}
	return collabReceive(t, f.h.Admissions())
}
func limitStateFor(t *testing.T, h *Collaboration, id string) WorkExecutionLimitState {
	t.Helper()
	s := h.Snapshot()
	if s.Limits != nil {
		for _, w := range s.Limits.Work {
			if w.WorkID == id {
				return w
			}
		}
	}
	t.Fatalf("missing execution limits %q", id)
	return WorkExecutionLimitState{}
}
func limitAwait(t *testing.T, h *Collaboration, predicate func(CollaborationSnapshot) bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for !predicate(h.Snapshot()) {
		if time.Now().After(end) {
			t.Fatal("limit state timed out", h.Snapshot())
		}
		runtime.Gosched()
	}
}
func reportedLimitResponse(value float64) Response {
	return Response{Text: "genuine answer", Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(value)}}
}

type wrappedLimitClock struct{ CollaborationClock }
type incomparableLimitClock struct{ values []int }

func (incomparableLimitClock) Now() time.Time { return time.Now() }
func (incomparableLimitClock) NewTimer(d time.Duration) CollaborationTimer {
	return collaborationClock{}.NewTimer(d)
}

func TestExecutionLimitsClockConfigurationCompatibility(t *testing.T) {
	t.Parallel()

	manual := manualClockForTest(t, manualClockTestTime)
	another := manualClockForTest(t, manualClockTestTime)
	custom := newCoordinatorClock()
	for _, test := range []struct {
		name    string
		options CollaborationOptions
		bad     bool
	}{
		{"real", CollaborationOptions{Limits: &CollaborationLimits{}}, false},
		{"manual_limits", CollaborationOptions{Limits: &CollaborationLimits{Clock: manual}}, false},
		{"inherit_coordinator", CollaborationOptions{Limits: &CollaborationLimits{}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: manual}}, false},
		{"inherit_liveness", CollaborationOptions{Limits: &CollaborationLimits{}, WorkLiveness: &WorkLivenessOptions{Clock: manual}}, false},
		{"same_pointer", CollaborationOptions{Limits: &CollaborationLimits{Clock: manual}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: manual}, WorkLiveness: &WorkLivenessOptions{Clock: manual}}, false},
		{"different_pointer", CollaborationOptions{Limits: &CollaborationLimits{Clock: manual}, WorkLiveness: &WorkLivenessOptions{Clock: another}}, true},
		{"legacy_coordinator", CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: custom}}, false},
		{"legacy_liveness", CollaborationOptions{WorkLiveness: &WorkLivenessOptions{Clock: custom}}, false},
		{"unsupported", CollaborationOptions{Limits: &CollaborationLimits{Clock: custom}}, true},
		{"incomparable", CollaborationOptions{Limits: &CollaborationLimits{Clock: incomparableLimitClock{[]int{1}}}}, true},
		{"wrapper", CollaborationOptions{Limits: &CollaborationLimits{Clock: wrappedLimitClock{manual}}}, true},
		{"unsupported_coordinator", CollaborationOptions{Limits: &CollaborationLimits{}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: custom}}, true},
		{"unsupported_liveness", CollaborationOptions{Limits: &CollaborationLimits{}, WorkLiveness: &WorkLivenessOptions{Clock: custom}}, true},
		{"disabled_ignores", CollaborationOptions{Limits: &CollaborationLimits{Clock: manual}, WorkLiveness: &WorkLivenessOptions{Disabled: true, Clock: custom}}, false},
		{"zero_manual", CollaborationOptions{Limits: &CollaborationLimits{Clock: &ManualCollaborationClock{}}}, true},
		{"nil_manual", CollaborationOptions{Limits: &CollaborationLimits{Clock: (*ManualCollaborationClock)(nil)}}, true},
		{"real_manual_conflict", CollaborationOptions{Limits: &CollaborationLimits{Clock: manual}, WorkLiveness: &WorkLivenessOptions{Clock: collaborationClock{}}}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			h, err := NewCollaboration(ctx, test.options)
			if test.bad {
				if h != nil || !errors.Is(err, ErrCollaborationClock) {
					t.Fatalf("bad clock accepted: %v %v", h, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if test.options.Limits != nil && test.options.WorkLiveness != nil && test.options.WorkLiveness.Disabled && h.liveness != nil {
				t.Fatal("limits enabled disabled liveness")
			}
			cancel()
			collabClose(t, h)
		})
	}
}

func TestExecutionLimitsFiveHundredTurnsSharedMoneyAndCount(t *testing.T) {
	t.Parallel()

	for _, money := range []bool{true, false} {
		t.Run(fmt.Sprint(money), func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int64
			f := newExecutionLimitFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				calls.Add(1)
				return reportedLimitResponse(1), nil
			}), func(o *CollaborationOptions, team *Options) {
				o.Limits.MaxTotalNativeAttempts = 600
				if !money {
					o.Limits.MaxTotalNativeAttempts = 500
				}
				limit := float64(600)
				if money {
					limit = 500
				}
				team.SpendingLimits = &SpendingLimits{Run: &SpendingLimit{LimitUSD: 600, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: DenyUnknownCost}, Agents: map[string]SpendingLimit{"worker": {LimitUSD: limit, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: DenyUnknownCost}}}
			}, false)
			for i := 0; i < 500; i++ {
				id := fmt.Sprintf("work-%d", i)
				if a := f.admit(t, id); !a.Admitted {
					t.Fatal(a)
				}
				out := collabReceive(t, f.h.Outcomes())
				if out.WorkID != id || out.Outcome.Err != nil {
					t.Fatal(out)
				}
			}
			if len(f.team.Ledger().Entries()) != 500 || calls.Load() != 500 {
				t.Fatal("actual task/accounting count", calls.Load(), len(f.team.Ledger().Entries()))
			}
			before, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"})
			if err != nil {
				t.Fatal(err)
			}
			if before.AgentID != f.agent.Status().AgentID || before.Spending.RunID != f.team.runID || before.Spending.Agent != "worker" || before.Spending.NamedAgent.SpentUSD == nil || *before.Spending.NamedAgent.SpentUSD != 500 || before.Spending.NamedAgent.ReservedUSD != 0 {
				t.Fatal(before)
			}
			*before.Spending.NamedAgent.SpentUSD = -100
			before.Spending.Run.KnownSpentUSD = -1
			again, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"})
			if err != nil || *again.Spending.NamedAgent.SpentUSD != 500 || again.Spending.Run.KnownSpentUSD != 500 {
				t.Fatal("query mutated policy", again, err)
			}
			admission := f.admit(t, "exhausted")
			if money {
				if admission.Admitted || !errors.Is(admission.Err, ErrBudgetExhausted) {
					t.Fatal("known ineligible work was admitted", admission)
				}
			} else {
				if !admission.Admitted {
					t.Fatal(admission)
				}
				out := collabReceive(t, f.h.Outcomes())
				if out.WorkID != "exhausted" || !errors.Is(out.Outcome.Err, ErrCollaborationLimit) {
					t.Fatal(out)
				}
			}
			if calls.Load() != 500 || len(f.team.Ledger().Entries()) != 500 {
				t.Fatal(calls.Load(), len(f.team.Ledger().Entries()))
			}
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool {
				return s.Limits.Accepted == 500 && s.Limits.Reserved == 0 && s.Limits.InFlight == 0
			})
		})
	}
}

func TestExecutionLimitsPendingLifetimeWithLivenessDisabled(t *testing.T) {
	t.Parallel()

	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprint(disabled), func(t *testing.T) {
			t.Parallel()

			clock := manualClockForTest(t, manualClockTestTime)
			sessions := make(chan Request, 4)
			f := newExecutionLimitFixture(t, backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
				sessions <- r
				<-ctx.Done()
				return Response{Text: "partial", Accounting: testAccounting()}, ctx.Err()
			}), func(o *CollaborationOptions, _ *Options) {
				o.Limits.Clock = clock
				o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}
				if disabled {
					o.WorkLiveness = &WorkLivenessOptions{Disabled: true}
				}
			}, false)
			if a := f.admit(t, "first"); !a.Admitted {
				t.Fatal(a)
			}
			collabReceive(t, sessions)
			second := Work{ID: "pending", Goal: "not announced", Assignee: "worker", Limits: WorkLimits{Timeout: time.Second}}
			f.work <- second
			if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
				t.Fatal(a)
			}
			row := limitStateFor(t, f.h, "pending")
			if err := clock.Advance(row.Deadline.Sub(clock.Now())); err != nil {
				t.Fatal(err)
			}
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool {
				for _, w := range s.Work {
					if w.WorkID == "pending" {
						return w.Outcome != nil
					}
				}
				return false
			})
			row = limitStateFor(t, f.h, "pending")
			if row.Accepted != 0 || row.Reserved != 0 || row.Exhaustion == nil || row.Exhaustion.WorkID != "pending" {
				t.Fatal(row)
			}
			select {
			case r := <-sessions:
				t.Fatal("expired pending announcement ran", r.WorkID)
			default:
			}
			if f.h.WorkPingReceipts() != nil || f.h.WorkEscalations() != nil {
				t.Fatal("limits implicitly enabled liveness")
			}
		})
	}
}

// Actual submitOwned, real accepted handles and workload ledger are exercised.
// h.mu is held during the final manual-clock advance/guard boundary, preventing
// collaboration timer processing. The private clock seam delays notifications.
func TestExecutionLimitsFinalClockGuardBothOrders(t *testing.T) {
	t.Parallel()

	for _, cause := range []string{"clock", "terminal"} {
		for _, permissionFirst := range []bool{false, true} {
			t.Run(fmt.Sprint(cause, permissionFirst), func(t *testing.T) {
				t.Parallel()

				clock := manualClockForTest(t, manualClockTestTime)
				f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) { o.Limits = &CollaborationLimits{Clock: clock} })
				f.input <- AssignedWork{ID: "work", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
				if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
					t.Fatal(a)
				}
				original := collabReceive(t, f.sessions)
				h := f.h
				h.mu.Lock()
				roomLocked := true
				defer func() {
					if roomLocked {
						h.mu.Unlock()
					}
				}()
				w := h.byID["work"]
				a := w.assigned.assignments[0]
				claim, err := h.limits.reserveNativeLocked("work", collaborationLimitTarget{lease: a.lease, participant: "a", assignmentID: a.row.AssignmentID, epoch: a.row.Epoch, role: "participant", purpose: "repair"}, clock.Now())
				if err != nil {
					t.Fatal(err)
				}
				claim.guard = &nativeIntentGuard{manual: clock.state, deadline: w.limitDeadline, expired: &CollaborationLimitError{Kind: CollaborationWorkLifetime, Scope: CollaborationLimitWork, CollaborationID: h.id, WorkID: "work", Deadline: w.limitDeadline}}
				ctx := context.WithValue(w.assigned.execution, nativeIntentGuardKey{}, claim.guard)
				controller := a.lease.agent.c
				// Permission-first blocks real workload.accept after the actual controller
				// consumed the permit. Advance-first blocks the actual controller entry.
				if permissionFirst {
					f.team.work.mu.Lock()
				} else {
					controller.mu.Lock()
				}
				gateLocked := true
				defer func() {
					if gateLocked {
						if permissionFirst {
							f.team.work.mu.Unlock()
						} else {
							controller.mu.Unlock()
						}
					}
				}()
				type submission struct {
					task *TaskHandle
					err  error
				}
				returned := make(chan submission, 1)
				queued := make(chan string, 1)
				go func() {
					task, err := controller.submitOwned(ctx, "guarded followup", nil, MessageOptions{Correlation: original.request.Correlation}, h, func(e Event) {
						if e.Type == "task.queued" {
							queued <- e.TaskID
							h.mu.Lock()
							if err := h.limits.queuedLocked(claim, e.TaskID); err != nil {
								h.stopLocked(err)
							}
							h.mu.Unlock()
						}
					})
					returned <- submission{task, err}
				}()
				if permissionFirst {
					end := time.Now().Add(2 * time.Second)
					for claim.guard.authorization().Load() != 1 {
						if time.Now().After(end) {
							t.Fatal("controller permission did not win before workload.accept")
						}
						runtime.Gosched()
					}
				}
				var signals []manualCollaborationClockSignal
				if cause == "clock" {
					signals, err = clock.advance(w.limitDeadline.Sub(clock.Now()))
					if err != nil {
						t.Fatal(err)
					}
				} else {
					h.assignedTerminalLocked(w, WorkCompleted)
				}
				if permissionFirst {
					f.team.work.mu.Unlock()
				} else {
					controller.mu.Unlock()
				}
				gateLocked = false
				if !permissionFirst {
					// This return happens with h.mu held and NO timer notification delivery.
					denied := collabReceive(t, returned)
					if denied.task != nil || cause == "clock" && !errors.Is(denied.err, ErrCollaborationLimit) || cause == "terminal" && !errors.Is(denied.err, ErrWorkStatusStale) && !errors.Is(denied.err, context.Canceled) {
						t.Fatal(denied)
					}
					if err = h.limits.rejectedLocked(claim); err != nil {
						t.Fatal(err)
					}
					select {
					case id := <-queued:
						t.Fatal("expired guard accepted", id)
					default:
					}
					if cause == "clock" && len(f.team.Ledger().Entries()) != 0 {
						t.Fatal("nonaccepted guard wrote accounting")
					}
				} else {
					id := collabReceive(t, queued)
					if id == "" || claim.row.TaskID != "" {
						t.Fatal("permission became accepted evidence before actual queued hook")
					}
				}
				h.mu.Unlock()
				roomLocked = false
				deliverManualCollaborationClockSignals(signals)
				if permissionFirst {
					accepted := collabReceive(t, returned)
					if accepted.err != nil || accepted.task == nil {
						t.Fatal(accepted)
					}
					controller.cancelQueued(accepted.task)
					waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					result, taskErr := accepted.task.Wait(waitCtx)
					cancel()
					if !errors.Is(taskErr, context.Canceled) {
						t.Fatal(result, taskErr)
					}
					h.mu.Lock()
					if err = h.limits.settledLocked(claim, result.TaskID); err != nil {
						h.mu.Unlock()
						t.Fatal(err)
					}
					h.mu.Unlock()
				}
				limitAwait(t, h, func(s CollaborationSnapshot) bool { return s.Limits.Reserved == 0 && s.Limits.InFlight == 0 })
				if row := limitStateFor(t, h, "work"); row.Accepted != uint64(1+boolInt(permissionFirst)) || row.Attempts[1].AgentID != original.request.AgentID {
					t.Fatal(row)
				}
			})
		}
	}
}
func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func TestExecutionLimitsSupervisorAndParticipantRepairsShareRoot(t *testing.T) {
	t.Parallel()

	for _, scenario := range []struct {
		name              string
		participantRepair bool
		budget            int
	}{{"schema", false, 1}, {"shared-denial", true, 1}, {"shared-admission", true, 2}} {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			participantRepair := scenario.participantRepair
			clock := manualClockForTest(t, manualClockTestTime)
			f := newSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) {
				o.Limits = &CollaborationLimits{Clock: clock, MaxRepairsPerRoot: scenario.budget}
			})
			source := f.start(t, "repairs")
			peerPropose(t, source, "root", "b")
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			call.reply <- supervisorTestReply{response: Response{Structured: []byte(`{}`), Accounting: testAccounting()}}
			retry := collabReceive(t, f.calls)
			if retry.request.Repair != 1 || !retry.request.Request.RootDeadline.Equal(call.request.Request.RootDeadline) || !retry.request.Request.RootDeadline.After(clock.Now()) {
				t.Fatal(retry.request)
			}
			reply := supervisorReplyFor(retry, "reject")
			if participantRepair {
				reply.Decision.Kind, reply.Decision.Guidance = "revise", "correct the evidence"
			}
			supervisorSend(retry, reply)
			result := collabReceive(t, f.h.SupervisorResults())
			if result.Err != nil || len(result.Turns) != 2 || result.Decision == nil || !result.Decision.Applied {
				t.Fatal(result)
			}
			if participantRepair {
				guidance := collabReceive(t, f.sessions)
				var delivery PeerDelivery
				if err := json.Unmarshal([]byte(guidance.request.Prompt), &delivery); err != nil || delivery.Repair == nil {
					t.Fatal(delivery, err)
				}
				_, err := coordinateCall(t, guidance, map[string]any{"action": "repair", "key": "child", "request": delivery.Repair.RequestID, "content": "corrected", "recipients": []string{"b"}})
				if scenario.budget == 1 && !errors.Is(err, ErrCollaborationLimit) || scenario.budget == 2 && err != nil {
					t.Fatal("C3 repair did not share the schema retry root budget", err)
				}
				finishPeerSession(guidance)
				if scenario.budget == 2 {
					child := collabReceive(t, f.calls)
					if child.request.Request.RootID != call.request.Request.RootID || child.request.Request.RootDeadline != call.request.Request.RootDeadline || child.request.Request.Attempt != 1 {
						t.Fatal(child.request)
					}
					supervisorSend(child, supervisorReplyFor(child, "reject"))
					if result := collabReceive(t, f.h.SupervisorResults()); result.Err != nil {
						t.Fatal(result)
					}
				}
			}
			want := uint64(3 + boolInt(participantRepair) + boolInt(scenario.budget == 2))
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == want && s.Limits.InFlight == 0 })
			row := limitStateFor(t, f.h, "repairs")
			if len(row.Roots) != 1 || len(row.Roots[0].Repairs) != scenario.budget || row.Roots[0].Repairs[0].Kind != "schema" || len(f.team.Ledger().Entries()) != int(want) {
				t.Fatal(row, f.team.Ledger().Entries())
			}
			s := f.h.Snapshot()
			if s.Limits.Capacities["supervisor.repairs"] != 1 || s.Limits.Timeouts["supervisor.turn"] > s.Limits.Effective.CoordinationTimeout {
				t.Fatal(s.Limits)
			}
			s.Limits.Capacities["supervisor.repairs"] = 999
			if f.h.Snapshot().Limits.Capacities["supervisor.repairs"] != 1 {
				t.Fatal("mutable capacity snapshot")
			}
		})
	}
}

func TestExecutionLimitsReminderResetRetainsPhysicalAttempt(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			clock := manualClockForTest(t, manualClockTestTime)
			f := newAssignedFixture(t, prebound, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
				o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 2}
				o.WorkLiveness = livenessOptions(clock)
			})
			f.input <- AssignedWork{ID: "reminder", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
			if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
				t.Fatal(a)
			}
			original := collabReceive(t, f.sessions)
			tick := func(d time.Duration) {
				t.Helper()
				if err := clock.Advance(d); err != nil {
					t.Fatal(err)
				}
				f.h.mu.Lock()
				f.h.advanceLimitsLocked()
				f.h.advanceLivenessLocked()
				f.h.advanceDeliveryLocked()
				f.h.mu.Unlock()
			}
			tick(100 * time.Millisecond)
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Reserved == 1 })
			livenessReport(t, original, "progress", "reset-pending")
			collabReceive(t, f.h.WorkStatusResults())
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Reserved == 0 && s.Limits.Accepted == 1 })
			finishPeerSession(original)
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool {
				return s.Limits.InFlight == 0 && s.AssignedWork[0].Assignments[0].Outcome != nil
			})
			tick(100 * time.Millisecond)
			ping := collabReceive(t, f.sessions)
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 2 })
			livenessReport(t, ping, "progress", "reset-accepted")
			collabReceive(t, f.h.WorkStatusResults())
			tick(100 * time.Millisecond)
			row := livenessRow(t, f.h, "reminder", "a")
			if !row.PhysicalOutstanding || row.LogicalOutstanding || limitStateFor(t, f.h, "reminder").InFlight != 1 {
				t.Fatal(row)
			}
			finishPeerSession(ping)
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
			tick(0)
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Work[0].Exhaustion != nil })
			if s := limitStateFor(t, f.h, "reminder"); s.Accepted != 2 || s.Reserved != 0 || len(f.team.Ledger().Entries()) != 2 {
				t.Fatal(s)
			}
		})
	}
}

func partialLimitAccounting() *NativeAccounting {
	return &NativeAccounting{Provider: Codex, Model: "test", Usage: json.RawMessage(`{"input_tokens":1000000,"cached_input_tokens":0,"cache_write_input_tokens":0}`)}
}
func partialLimitPolicy(policy UnknownCostPolicy) SpendingLimit {
	return SpendingLimit{LimitUSD: 3, ReservationUSD: 1, Valuation: EstimatedValuation, UnknownCost: policy}
}
func assertPartialLimitAllowance(t *testing.T, e SpendingEligibility, reserve bool) {
	t.Helper()
	for _, a := range []*SpendingAllowance{e.Run, e.NamedAgent} {
		if a == nil || a.SpentUSD != nil || a.KnownSpentUSD != .25 || a.UnknownTasks != 1 || a.ReservedUSD != 0 || a.AmountsOverflow {
			t.Fatal(e)
		}
		if reserve && (a.RetainedUSD != .75 || a.AvailableUSD != 2) {
			t.Fatal(e)
		}
		if !reserve && (!errors.Is(e.Reason, ErrBudgetUnknownCost) || e.Eligible) {
			t.Fatal(e)
		}
	}
}
func TestExecutionLimitsPartialSpendingBothRoles(t *testing.T) {
	t.Parallel()

	for _, reserve := range []bool{false, true} {
		policy := DenyUnknownCost
		if reserve {
			policy = ReserveUnknownCost
		}
		t.Run(fmt.Sprint(reserve), func(t *testing.T) {
			t.Parallel()

			f := newExecutionLimitFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				return Response{Text: "incurred partial", Accounting: partialLimitAccounting()}, errors.New("native failure")
			}), func(_ *CollaborationOptions, o *Options) {
				o.Prices = PriceBook{Codex: {"test": {Input: .25, Output: 1}}}
				limit := partialLimitPolicy(policy)
				o.SpendingLimits = &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"worker": limit}}
			}, true)
			if a := f.admit(t, "partial"); !a.Admitted {
				t.Fatal(a)
			}
			out := collabReceive(t, f.h.Outcomes())
			if out.Outcome.Result.Text != "incurred partial" || out.Outcome.Err == nil {
				t.Fatal(out)
			}
			e, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker", WorkID: "partial"})
			if err != nil {
				t.Fatal(err)
			}
			assertPartialLimitAllowance(t, e.Spending, reserve)
			e.Spending.NamedAgent.RetainedUSD = 999
			e.Spending.Run.KnownSpentUSD = 999
			again, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"})
			if err != nil {
				t.Fatal(err)
			}
			assertPartialLimitAllowance(t, again.Spending, reserve)
			if e.Spending.RunID != f.team.runID || e.Spending.Agent != "worker" || len(f.team.Ledger().Entries()) != 1 {
				t.Fatal(e)
			}
		})
	}
	t.Run("supervisor", func(t *testing.T) {
		t.Parallel()

		f := newSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) { o.Limits = &CollaborationLimits{} }, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
			o.Prices = PriceBook{Codex: {"test": {Input: .25, Output: 1}}}
			limit := partialLimitPolicy(ReserveUnknownCost)
			o.SpendingLimits = &SpendingLimits{Agents: map[string]SpendingLimit{"supervisor": limit}}
		})
		source := f.start(t, "partial-supervisor")
		peerPropose(t, source, "root", "b")
		finishPeerSession(source)
		call := collabReceive(t, f.calls)
		call.reply <- supervisorTestReply{response: Response{Text: "incurred supervisor partial", Accounting: partialLimitAccounting()}, err: errors.New("native failure")}
		result := collabReceive(t, f.h.SupervisorResults())
		if result.Err == nil || len(result.Turns) != 1 || result.Turns[0].Outcome.Result.Text != "incurred supervisor partial" {
			t.Fatal(result)
		}
		e, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"})
		if err != nil || e.Spending.NamedAgent == nil || e.Spending.NamedAgent.SpentUSD != nil || e.Spending.NamedAgent.KnownSpentUSD != .25 || e.Spending.NamedAgent.RetainedUSD != .75 || e.Spending.RunID != f.team.runID || e.Spending.Agent != "supervisor" || e.AgentID != f.supervisor.c.id {
			t.Fatal(e, err)
		}
		limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 2 && s.Limits.InFlight == 0 })
		if len(f.team.Ledger().Entries()) != 2 {
			t.Fatal(f.team.Ledger().Entries())
		}
	})
}

func TestExecutionLimitsAcceptedFinancialDenialAfterEligibleRead(t *testing.T) {
	t.Parallel()

	started := make(chan Request, 4)
	release := make(chan struct{})
	var invoked atomic.Int64
	f := newExecutionLimitFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		invoked.Add(1)
		started <- r
		select {
		case <-release:
			return reportedLimitResponse(2), nil
		case <-ctx.Done():
			return Response{Text: "partial"}, ctx.Err()
		}
	}), func(o *CollaborationOptions, team *Options) {
		o.Delivery = &WorkDeliveryOptions{MaxActive: 2}
		limit := SpendingLimit{LimitUSD: 2, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: DenyUnknownCost}
		team.SpendingLimits = &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"worker": limit}}
	}, false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	second, err := f.team.Start(ctx, "worker")
	if err != nil {
		t.Fatal(err)
	}
	if err = f.bridge.Bind(f.h, "second", second); err != nil {
		t.Fatal(err)
	}
	// The generic bridge binds this additional instance before Attach; authority
	// still requires a separate current lease.
	if err = f.h.Attach("second", second); err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(second)
	if a := f.admit(t, "first-financial"); !a.Admitted {
		t.Fatal(a)
	}
	collabReceive(t, started)
	eligible, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "second"})
	if err != nil || !eligible.Spending.Eligible || eligible.Spending.Run.ReservedUSD != 1 || eligible.Spending.NamedAgent.ReservedUSD != 1 {
		t.Fatal(eligible, err)
	}
	f.work <- Work{ID: "second-financial", Assignee: "second", Goal: "queued"}
	if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 2 })
	close(release)
	seenDenied := false
	for i := 0; i < 2; i++ {
		out := collabReceive(t, f.h.Outcomes())
		if out.WorkID == "second-financial" {
			seenDenied = errors.Is(out.Outcome.Err, ErrBudgetExhausted)
		}
	}
	if !seenDenied || invoked.Load() != 1 {
		t.Fatal(seenDenied, invoked.Load())
	}
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 && s.Limits.Accepted == 2 })
	rows := f.team.Ledger().Entries()
	if len(rows) != 2 || rows[0].TaskID == rows[1].TaskID {
		t.Fatal(rows)
	}
	found := false
	for _, row := range rows {
		if row.WorkID == "second-financial" {
			found = row.ReportedUSD != nil && *row.ReportedUSD == 0
		}
	}
	if !found {
		t.Fatal("accepted no-model financial denial missing once-only zero accounting", rows)
	}
}

func TestExecutionLimitsSupervisorUsesActualSeparateFinancialDomain(t *testing.T) {
	t.Parallel()

	var backend Backend
	f := newSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) { o.Limits = &CollaborationLimits{} }, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) { backend = o.Backend })
	if err := f.h.DetachSupervisor(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	limit := SpendingLimit{LimitUSD: 3, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: ReserveUnknownCost}
	other, err := New(Options{Backend: backend, Concurrency: 1, SpendingLimits: &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"supervisor": limit}}, Agents: map[string]AgentConfig{"supervisor": {Provider: Codex, OutputSchema: CoordinatorOutputSchema()}}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	var supervisor *Agent
	t.Cleanup(func() {
		f.cancel()
		cancel()
		done := make(chan struct{})
		go func() { _ = other.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("separate owner cleanup timed out")
		}
		runtime.KeepAlive(supervisor)
	})
	supervisor, err = other.Start(ctx, "supervisor")
	if err != nil {
		t.Fatal(err)
	}
	if err = f.h.AttachSupervisor("coordinator", supervisor, SupervisorOptions{}); err != nil {
		t.Fatal(err)
	}
	e, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"})
	if err != nil || e.Spending.RunID != other.runID || e.Spending.RunID == f.team.runID || e.Spending.Agent != "supervisor" || e.AgentID != supervisor.c.id || e.Epoch != 2 {
		t.Fatal(e, err)
	}
	if _, err = f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator"}); !errors.Is(err, ErrWorkStatusStale) {
		t.Fatal("role accidentally became participant", err)
	}
	source := f.start(t, "separate-domain")
	peerPropose(t, source, "root", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	reply := supervisorReplyFor(call, "reject")
	data, _ := json.Marshal(reply)
	call.reply <- supervisorTestReply{response: Response{Structured: data, Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(1)}}}
	if out := collabReceive(t, f.h.SupervisorResults()); out.Err != nil {
		t.Fatal(out)
	}
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 && s.Limits.Accepted == 2 })
	e, err = f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"})
	if err != nil || e.Spending.NamedAgent.SpentUSD == nil || *e.Spending.NamedAgent.SpentUSD != 1 || e.Spending.Run.KnownSpentUSD != 1 || len(other.Ledger().Entries()) != 1 || len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(e, err)
	}
	if err = f.h.DetachSupervisor(); err != nil {
		t.Fatal(err)
	}
	if _, err = f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"}); !errors.Is(err, ErrWorkStatusStale) {
		t.Fatal(err)
	}
}

func TestExecutionLimitsPinnedNativeParentChildCumulativeAccounting(t *testing.T) {
	t.Parallel()

	release := filepath.Join(t.TempDir(), "child-release")
	backend := fixtureRuntime(t, Claude, "FIXTURE_CHILD_RELEASE="+release, "FIXTURE_CHILD_WHOLE_USD=1", "FIXTURE_CHILD_LARGE_USAGE=1")
	events := make(chan Event, 128)
	f := newExecutionLimitFixture(t, backend, func(o *CollaborationOptions, team *Options) {
		o.Limits.MaxNativeAttempts, o.Limits.MaxTotalNativeAttempts = 2, 2
		team.OnEvent = func(e Event) {
			select {
			case events <- e:
			default:
			}
		}
		team.Agents["worker"] = AgentConfig{Provider: Claude, Model: "test", Tools: []Tool{{Name: "child_tool", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
			info, ok := NativeToolContext(ctx)
			if !ok || info.OriginKnown || info.WorkID != "" || info.TaskID != "" {
				return nil, errors.New("uncertain native child borrowed work authority")
			}
			return "ok", nil
		}}}}
		limit := SpendingLimit{LimitUSD: 20, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: DenyUnknownCost}
		team.SpendingLimits = &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"worker": limit}}
	}, true, &CheckpointJournalOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	f.work <- Work{ID: "parent-first", Goal: "native-children", Assignee: "worker"}
	if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	first := collabReceive(t, f.h.Outcomes())
	if first.Outcome.Err != nil {
		t.Fatal(first)
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	child := receiveChild(t, ctx, events, func(c NativeChild) bool { return c.Usage.TotalTokens != nil && *c.Usage.TotalTokens == 3 })
	if !child.OriginKnown || child.WorkID != "parent-first" || child.TaskID != first.Outcome.Result.TaskID {
		t.Fatal(child)
	}
	f.work <- Work{ID: "parent-second", Goal: "native-children-followup", Assignee: "worker"}
	if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	second := collabReceive(t, f.h.Outcomes())
	if second.Outcome.Err != nil {
		t.Fatal(second)
	}
	terminal := receiveChild(t, ctx, events, func(c NativeChild) bool {
		return c.Terminal && c.Usage.TotalTokens != nil && *c.Usage.TotalTokens == 500
	})
	if terminal.TaskID != first.Outcome.Result.TaskID || terminal.WorkID != "parent-first" {
		t.Fatal(terminal)
	}
	e, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"})
	if err != nil || e.Spending.NamedAgent.SpentUSD == nil || *e.Spending.NamedAgent.SpentUSD != 10 {
		t.Fatal(e, err)
	}
	rows := f.team.Ledger().Entries()
	if len(rows) != 2 || rows[0].ReportedUSD == nil || rows[1].ReportedUSD == nil || *rows[0].ReportedUSD+*rows[1].ReportedUSD != 10 {
		t.Fatal(rows)
	}
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 2 && s.Limits.InFlight == 0 })
	children, err := f.agent.NativeChildren()
	if err != nil || children.Complete || len(children.Children) != 1 {
		t.Fatal(children, err)
	}
	if a := f.admit(t, "host-limit"); !a.Admitted {
		t.Fatal(a)
	}
	if out := collabReceive(t, f.h.Outcomes()); !errors.Is(out.Outcome.Err, ErrCollaborationLimit) {
		t.Fatal(out)
	}
	if len(f.team.Ledger().Entries()) != 2 {
		t.Fatal("child or rejected claim invented accounting")
	}
	checkpointLifetimeExact(t, f.h)
	for _, n := range nativeObservations(t, f.h) {
		if n.Domain == nil || n.Domain.RunID != f.team.RunID() || n.Domain.Agent != "worker" {
			t.Fatal("changed original financial domain", n)
		}
	}
	checkpointPipelineDocument(t, f.h)

}

func TestExecutionLimitsCancellationKeepsPartialFinanceOnce(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"work", "close", "external", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			clock := manualClockForTest(t, manualClockTestTime)
			started := make(chan struct{}, 1)
			f := newExecutionLimitFixture(t, backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
				started <- struct{}{}
				<-ctx.Done()
				return Response{Text: "genuine incurred cancellation", Accounting: partialLimitAccounting()}, ctx.Err()
			}), func(o *CollaborationOptions, team *Options) {
				o.Limits.Clock = clock
				team.Prices = PriceBook{Codex: {"test": {Input: .25, Output: 1}}}
				limit := partialLimitPolicy(ReserveUnknownCost)
				team.SpendingLimits = &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"worker": limit}}
			}, false)
			if a := f.admit(t, "cancel-partial"); !a.Admitted {
				t.Fatal(a)
			}
			collabReceive(t, started)
			switch mode {
			case "work":
				f.control <- CollaborationControl{CancelWorkID: "cancel-partial"}
			case "close":
				done := make(chan error, 1)
				go func() { done <- f.h.Close() }()
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Fatal("collaboration close blocked")
				}
			case "external":
				done := make(chan error, 1)
				go func() { done <- f.agent.Close() }()
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Fatal("external close blocked")
				}
			case "deadline":
				if err := clock.Advance(f.h.Snapshot().Limits.Effective.WorkTimeout); err != nil {
					t.Fatal(err)
				}
			}
			out := collabReceive(t, f.h.Outcomes())
			if out.Outcome.Err == nil || out.Outcome.Result.Text != "genuine incurred cancellation" {
				t.Fatal(out)
			}
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 1 && s.Limits.InFlight == 0 })
			rows := f.team.Ledger().Entries()
			if len(rows) != 1 || rows[0].TaskID != out.Outcome.Result.TaskID || rows[0].WorkID != "cancel-partial" {
				t.Fatal(rows)
			}
			e, err := f.team.SpendingEligibility("worker")
			if err != nil {
				t.Fatal(err)
			}
			assertPartialLimitAllowance(t, e, true)
			if mode == "deadline" && !errors.Is(out.Outcome.Err, ErrCollaborationLimit) {
				t.Fatal(out)
			}
		})
	}
}

func TestExecutionLimitsSupervisorCancellationRetainsIncurredFinance(t *testing.T) {
	t.Parallel()

	f := newSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) { o.Limits = &CollaborationLimits{} }, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
		original := o.Backend
		o.Backend = backendFunc(func(ctx context.Context, r Request, e func(Event)) (Response, error) {
			response, err := original.Run(ctx, r, e)
			if r.Agent.OutputSchema != nil && err != nil {
				response.Accounting = partialLimitAccounting()
			}
			return response, err
		})
		o.Prices = PriceBook{Codex: {"test": {Input: .25, Output: 1}}}
		o.SpendingLimits = &SpendingLimits{Agents: map[string]SpendingLimit{"supervisor": partialLimitPolicy(ReserveUnknownCost)}}
	})
	source := f.start(t, "cancel-supervisor")
	peerPropose(t, source, "root", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	f.control <- CollaborationControl{CancelWorkID: "cancel-supervisor"}
	out := collabReceive(t, f.h.SupervisorResults())
	if out.Err == nil || len(out.Turns) != 1 || out.Turns[0].Outcome.Result.Text != "partial supervisor" || out.Turns[0].Outcome.Result.TaskID != call.native.TaskID {
		t.Fatal(out)
	}
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 2 && s.Limits.InFlight == 0 })
	e, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"})
	if err != nil || e.Spending.NamedAgent.SpentUSD != nil || e.Spending.NamedAgent.KnownSpentUSD != .25 || e.Spending.NamedAgent.RetainedUSD != .75 || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(e, err)
	}
}

func TestExecutionLimitsPeerFallbackAndSameWorkInbox(t *testing.T) {
	t.Parallel()

	t.Run("fallback", func(t *testing.T) {
		t.Parallel()

		sessions := make(chan collaborationToolSession, 8)
		decisions := make(chan PeerDecision, 4)
		f := newExecutionLimitFixture(t, toolSessionBackend(sessions), func(o *CollaborationOptions, _ *Options) {
			o.Peers = &PeerOptions{Decisions: decisions}
			o.Limits.MaxNativeAttempts = 2
		}, false)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		target, err := f.team.Start(ctx, "worker")
		if err != nil {
			t.Fatal(err)
		}
		defer runtime.KeepAlive(target)
		if err = f.bridge.Bind(f.h, "second", target); err != nil {
			t.Fatal(err)
		}
		if err = f.h.Attach("second", target); err != nil {
			t.Fatal(err)
		}
		if a := f.admit(t, "peer"); !a.Admitted {
			t.Fatal(a)
		}
		source := collabReceive(t, sessions)
		peerPropose(t, source, "root", "second")
		p := collabReceive(t, f.h.PeerProposals())
		finishPeerSession(source)
		collabReceive(t, f.h.Outcomes())
		decisions <- peerDecisionFor(p, "approve", "approve")
		peer := collabReceive(t, sessions)
		if peer.request.Participant != "second" || peer.request.WorkID != "peer" {
			t.Fatal(peer.request)
		}
		finishPeerSession(peer)
		row := peerRouteSnapshot(t, f.h, p.ProposalID, true)
		if len(row.Deliveries) != 1 || row.Deliveries[0].Mode != "turn" || row.Deliveries[0].TaskID != peer.request.TaskID {
			t.Fatal(row)
		}
		limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 2 && s.Limits.InFlight == 0 })
		if len(f.team.Ledger().Entries()) != 2 {
			t.Fatal(f.team.Ledger().Entries())
		}
	})
	t.Run("same-work-inbox", func(t *testing.T) {
		t.Parallel()

		decisions := make(chan PeerDecision, 4)
		f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
			o.Limits = &CollaborationLimits{MaxNativeAttempts: 2}
			o.Peers = &PeerOptions{Decisions: decisions}
		})
		ss := f.start(t, "inbox", false)
		peerPropose(t, ss["a"], "root", "b")
		p := collabReceive(t, f.h.PeerProposals())
		decisions <- peerDecisionFor(p, "approve", "approve")
		collabEventually(t, func() bool {
			r := f.h.Snapshot().Peers.Routes
			return len(r) == 1 && len(r[0].Deliveries) == 1 && r[0].Deliveries[0].State == "waiting"
		})
		got, err := peerCall(t, ss["b"], map[string]any{"action": "receive"})
		if err != nil || len(got.Deliveries) != 1 {
			t.Fatal(got, err)
		}
		if row := limitStateFor(t, f.h, "inbox"); row.Accepted != 2 || row.Reserved != 0 || len(row.Attempts) != 2 {
			t.Fatal(row)
		}
		finishPeerSession(ss["a"])
		finishPeerSession(ss["b"])
		limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
		if len(f.team.Ledger().Entries()) != 2 {
			t.Fatal("inbox delivery invented a task")
		}
	})
}

func TestExecutionLimitsOriginalRootExpiresBeforeDelayedSupervisorReply(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	f := newSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) {
		o.Limits = &CollaborationLimits{Clock: clock, CoordinationTimeout: time.Second}
	})
	source := f.start(t, "expired-root")
	peerPropose(t, source, "root", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	root := call.request.Request
	if !root.Deadline.Equal(clock.Now().Add(time.Second)) || root.Deadline.After(root.RootDeadline) {
		t.Fatal(root)
	}
	f.h.mu.Lock()
	signals, err := clock.advance(time.Second)
	if err != nil {
		f.h.mu.Unlock()
		t.Fatal(err)
	}
	supervisorSend(call, supervisorReplyFor(call, "accept"))
	f.h.mu.Unlock()
	// Reply processing itself must check canonical time; delayed timer notification
	// cannot turn a response at equality into an approved decision.
	out := collabReceive(t, f.h.SupervisorResults())
	deliverManualCollaborationClockSignals(signals)
	if out.Err == nil || out.Decision != nil && out.Decision.Applied {
		t.Fatal(out)
	}
	for _, d := range f.h.Snapshot().Coordinator.Decisions {
		if d.Applied {
			t.Fatal(d)
		}
	}
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 2 && s.Limits.InFlight == 0 })
	if len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(f.team.Ledger().Entries())
	}
}

func TestExecutionLimitsQueueRejectionAfterPermissionRefundsOnlyUnaccepted(t *testing.T) {
	t.Parallel()

	started := make(chan struct{}, 1)
	f := newExecutionLimitFixture(t, backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
		started <- struct{}{}
		<-ctx.Done()
		return Response{Text: "partial", Accounting: testAccounting()}, ctx.Err()
	}), func(_ *CollaborationOptions, o *Options) { o.QueueCapacity = 1 }, false)
	if a := f.admit(t, "queue"); !a.Admitted {
		t.Fatal(a)
	}
	collabReceive(t, started)
	h, c := f.h, f.agent.c
	reserve := func() *collaborationAttemptClaim {
		h.mu.Lock()
		defer h.mu.Unlock()
		claim, err := h.limits.reserveNativeLocked("queue", collaborationLimitTarget{lease: h.leases["worker"], participant: "worker", role: "participant", purpose: "peer"}, h.limitClock.Now())
		if err != nil {
			t.Fatal(err)
		}
		claim.guard = &nativeIntentGuard{deadline: claim.row.Deadline, expired: ErrCollaborationLimit}
		return claim
	}
	queued := reserve()
	ctx := context.WithValue(context.Background(), nativeIntentGuardKey{}, queued.guard)
	task, err := c.submitOwned(ctx, "queue fill", nil, MessageOptions{Correlation: Correlation{CollaborationID: h.id, WorkID: "queue", Participant: "worker"}}, h, func(e Event) {
		if e.Type == "task.queued" {
			h.mu.Lock()
			defer h.mu.Unlock()
			if err := h.limits.queuedLocked(queued, e.TaskID); err != nil {
				panic(err)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	rejected := reserve()
	ctx = context.WithValue(context.Background(), nativeIntentGuardKey{}, rejected.guard)
	denied, err := c.submitOwned(ctx, "queue reject", nil, MessageOptions{}, h, nil)
	if denied != nil || !errors.Is(err, ErrQueueFull) || rejected.guard.authorization().Load() != 1 {
		t.Fatal(denied, err)
	}
	h.mu.Lock()
	err = h.limits.rejectedLocked(rejected)
	again := h.limits.rejectedLocked(rejected)
	h.mu.Unlock()
	if err != nil || again != nil {
		t.Fatal(err, again)
	}
	if s := limitStateFor(t, h, "queue"); s.Accepted != 2 || s.Reserved != 0 || s.InFlight != 2 || s.Attempts[2].TaskID != "" {
		t.Fatal(s)
	}
	c.cancelQueued(task)
	waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result, err := task.Wait(waitCtx)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(result, err)
	}
	h.mu.Lock()
	err = h.limits.settledLocked(queued, result.TaskID)
	h.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if len(f.team.Ledger().Entries()) != 1 {
		t.Fatal("preaccept rejection wrote accounting", f.team.Ledger().Entries())
	}
}

func TestExecutionLimitsSDKPolicyDeadlineRetainsWorkerUntilReturn(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	entered := make(chan context.Context, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	f := newAssignedFixture(t, false, 1, func(ctx context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
		entered <- ctx
		<-release
		return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
	}, func(o *CollaborationOptions) {
		o.Limits = &CollaborationLimits{Clock: clock, CoordinationTimeout: 100 * time.Millisecond}
	})
	// Cleanup release runs before the fixture's bounded Close even after Fatal.
	t.Cleanup(unblock)
	f.input <- AssignedWork{ID: "policy", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	source := collabReceive(t, f.sessions)
	livenessReport(t, source, "completion", "complete")
	policyContext := collabReceive(t, entered)
	finishPeerSession(source)
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
	if err := clock.Advance(100 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	collabDone(t, policyContext.Done())
	f.h.mu.Lock()
	workers := f.h.assigned.workers
	f.h.mu.Unlock()
	if workers != 1 {
		t.Fatal("timeout released an occupied host callback", workers)
	}
	unblock()
	result := collabReceive(t, f.h.WorkStatusResults())
	if result.Err == nil || result.Decision.Status == WorkCompleted && result.State == "applied" {
		t.Fatal(result)
	}
	if s := f.h.Snapshot().AssignedWork[0]; s.Status != WorkPending || s.Settled {
		t.Fatal("expired policy committed semantic completion", s)
	}
	if err := clock.Advance(8 * time.Second); err != nil {
		t.Fatal(err)
	}
	out := collabReceive(t, f.h.AssignedOutcomes())
	if out.Work.Status != WorkCancelled || !errors.Is(out.Work.Err, ErrCollaborationLimit) || len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(out)
	}
}

func TestExecutionLimitsReplacementKeepsLifetimeAndActualNameBudget(t *testing.T) {
	t.Parallel()

	f := newExecutionLimitFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return reportedLimitResponse(1), nil }), func(_ *CollaborationOptions, o *Options) {
		limit := SpendingLimit{LimitUSD: 3, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: DenyUnknownCost}
		o.SpendingLimits = &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"worker": limit}}
	}, false, &CheckpointJournalOptions{})
	complete := func(id string) {
		t.Helper()
		if a := f.admit(t, id); !a.Admitted {
			t.Fatal(a)
		}
		if out := collabReceive(t, f.h.Outcomes()); out.Outcome.Err != nil {
			t.Fatal(out)
		}
		limitAwait(t, f.h, func(s CollaborationSnapshot) bool {
			for _, w := range s.Delivery.Work {
				if w.WorkID == id {
					return w.Settled
				}
			}
			return false
		})
	}
	complete("old")
	old, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	if err = f.h.Detach("worker"); err != nil {
		t.Fatal(err)
	}
	if _, err = f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"}); !errors.Is(err, ErrWorkStatusStale) {
		t.Fatal(err)
	}
	if err = f.bridge.Bind(f.h, "worker", f.agent); err != nil {
		t.Fatal(err)
	}
	if err = f.h.Attach("worker", f.agent); err != nil {
		t.Fatal(err)
	}
	same, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"})
	if err != nil || same.AgentID != old.AgentID || same.Epoch == old.Epoch || same.Spending.NamedAgent.KnownSpentUSD != 1 {
		t.Fatal(same, err)
	}
	complete("reattached")
	if err = f.h.Detach("worker"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	replacement, err := f.team.Start(ctx, "worker")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(replacement)
	if err = f.bridge.Bind(f.h, "worker", replacement); err != nil {
		t.Fatal(err)
	}
	if err = f.h.Attach("worker", replacement); err != nil {
		t.Fatal(err)
	}
	current, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"})
	if err != nil || current.AgentID == old.AgentID || current.Epoch == same.Epoch || current.Spending.RunID != old.Spending.RunID || current.Spending.NamedAgent.KnownSpentUSD != 2 {
		t.Fatal(current, err)
	}
	complete("replacement")
	if a := f.admit(t, "no-reset"); a.Admitted || !errors.Is(a.Err, ErrBudgetExhausted) {
		t.Fatal(a)
	}
	s := f.h.Snapshot().Limits
	if s.Accepted != 3 || s.Work[0].Attempts[0].AgentID != old.AgentID || s.Work[2].Attempts[0].AgentID != current.AgentID || len(f.team.Ledger().Entries()) != 3 {
		t.Fatal(s)
	}
	checkpointLifetimeExact(t, f.h)
	for _, n := range nativeObservations(t, f.h) {
		if n.Domain == nil || n.Domain.RunID != f.team.RunID() || n.Domain.Agent != "worker" {
			t.Fatal("changed original financial domain", n)
		}
	}
	checkpointPipelineDocument(t, f.h)

}

func TestExecutionLimitsHistoryAndAbandonedOutputRecovery(t *testing.T) {
	t.Parallel()

	t.Run("claim-history", func(t *testing.T) {
		t.Parallel()

		f := newExecutionLimitFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return reportedLimitResponse(1), nil }), func(o *CollaborationOptions, _ *Options) { o.Limits.MaxClaimRecords = 1 }, false)
		if a := f.admit(t, "one"); !a.Admitted {
			t.Fatal(a)
		}
		collabReceive(t, f.h.Outcomes())
		if a := f.admit(t, "two"); !a.Admitted {
			t.Fatal(a)
		}
		out := collabReceive(t, f.h.Outcomes())
		var exhausted *CollaborationLimitError
		if !errors.As(out.Outcome.Err, &exhausted) || exhausted.Kind != CollaborationClaimRecords || exhausted.WorkID != "two" || exhausted.Scope != CollaborationLimitHandle {
			t.Fatal(out)
		}
		collabDone(t, f.h.Done())
		if s := f.h.Snapshot().Limits; s.Accepted != 1 || s.ClaimRecords != 1 || s.Reserved != 0 || s.InFlight != 0 || len(f.team.Ledger().Entries()) != 1 {
			t.Fatal(s)
		}
	})
	t.Run("events", func(t *testing.T) {
		t.Parallel()

		f := newExecutionLimitFixture(t, backendFunc(func(ctx context.Context, _ Request, emit func(Event)) (Response, error) {
			emit(Event{Type: "answer.delta"})
			<-ctx.Done()
			return Response{Text: "partial retained", Accounting: testAccounting()}, ctx.Err()
		}), func(o *CollaborationOptions, _ *Options) { o.EventCapacity = 1 }, false)
		f.work <- Work{ID: "unread-events", Assignee: "worker", Goal: "goal"}
		// No admission, outcome or event reader is required for failure/cleanup.
		collabDone(t, f.h.Done())
		s := f.h.Snapshot()
		if !errors.Is(s.Err, ErrCollaborationOverflow) || len(s.Work) != 1 || s.Work[0].Outcome == nil || s.Limits.Accepted != 1 || s.Limits.InFlight != 0 || len(f.team.Ledger().Entries()) != 1 {
			t.Fatal(s)
		}
		if f.agent.Status().Closed {
			t.Fatal("overflow closed borrowed agent")
		}
	})
}
