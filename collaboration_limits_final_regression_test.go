package agents

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// This context is passed only to NewCollaboration; Agent/Work contexts use the
// underlying context. With no coordinator/supervisor, the loop select is its
// only Done caller. Arming pauses that existing observation after h.mu unlocks,
// without changing the channel, error, deadline, native result or limit state.
type limitCoreWaitBarrier struct {
	context.Context
	armed            atomic.Bool
	entered, release chan struct{}
}

func (b *limitCoreWaitBarrier) Done() <-chan struct{} {
	if b.armed.CompareAndSwap(true, false) {
		close(b.entered)
		<-b.release
	}
	return b.Context.Done()
}

func TestExecutionLimitsInitialGuardExpiryTerminalOrdering(t *testing.T) {
	t.Parallel()

	for _, order := range []string{"execute-first", "core-first"} {
		t.Run(order, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			core := &limitCoreWaitBarrier{Context: ctx, entered: make(chan struct{}), release: make(chan struct{})}
			var coreOnce sync.Once
			releaseCore := func() { coreOnce.Do(func() { close(core.release) }) }
			clock := manualClockForTest(t, manualClockTestTime)
			work := make(chan Work, 4)
			h, err := NewCollaboration(core, CollaborationOptions{Work: work, EventCapacity: 128, Limits: &CollaborationLimits{Clock: clock, WorkTimeout: 2 * time.Second}})
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			sessions := make(chan collaborationToolSession, 4)
			var team *Orchestrator
			var agent *Agent
			t.Cleanup(func() {
				releaseCore()
				cancel()
				done := make(chan struct{})
				go func() {
					_ = h.Close()
					if team != nil {
						_ = team.Close()
					}
					close(done)
				}()
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Error("initial guard cleanup timed out")
				}
				runtime.KeepAlive(agent)
			})
			bridge := mustBridge(t, CollaborationPeerOperation())
			team, err = New(Options{Backend: toolSessionBackend(sessions), Concurrency: 1, Agents: map[string]AgentConfig{"worker": {Provider: Codex, Tools: []Tool{bridge.Tool()}}}, Prices: testPrices()})
			if err != nil {
				t.Fatal(err)
			}
			agent, err = team.Start(ctx, "worker")
			if err != nil {
				t.Fatal(err)
			}
			if err = bridge.Bind(h, "worker", agent); err != nil {
				t.Fatal(err)
			}
			if err = h.Attach("worker", agent); err != nil {
				t.Fatal(err)
			}
			// One real accepted occupier holds the participant queue, so the target's
			// actual initial request can be wrapped before its outside-lock dispatch.
			work <- Work{ID: "occupier", Goal: "hold queue", Assignee: "worker"}
			if a := collabReceive(t, h.Admissions()); !a.Admitted {
				t.Fatal(a)
			}
			occupier := collabReceive(t, sessions)
			work <- Work{ID: "initial-expiry", Goal: "target", Assignee: "worker", Limits: WorkLimits{Timeout: time.Second}}
			if a := collabReceive(t, h.Admissions()); !a.Admitted {
				t.Fatal(a)
			}
			var request *collaborationIntentRequest
			collabEventually(t, func() bool {
				h.mu.Lock()
				defer h.mu.Unlock()
				w := h.byID["initial-expiry"]
				request = w.initial
				return request != nil && w.delivery.Announcements[0].State == "ready"
			})
			submission := &limitSubmissionValueBarrier{entered: make(chan struct{}), release: make(chan struct{})}
			var submitOnce sync.Once
			releaseSubmit := func() { submitOnce.Do(func() { close(submission.release) }) }
			t.Cleanup(releaseSubmit)
			h.mu.Lock()
			submission.Context = request.context
			request.context = submission
			h.mu.Unlock()
			finishPeerSession(occupier)
			collabDone(t, submission.entered)
			if out := collabReceive(t, h.Outcomes()); out.WorkID != "occupier" || out.Outcome.Err != nil {
				t.Fatal(out)
			}
			core.armed.Store(true)
			h.signal()
			collabDone(t, core.entered)
			h.mu.Lock()
			w := h.byID["initial-expiry"]
			before := h.limits.snapshotLocked().Work[1]
			unmarked := w.limitErr == nil && w.context.Err() == nil && before.Exhaustion == nil && w.row.Outcome == nil
			h.mu.Unlock()
			if !unmarked || before.Accepted != 0 || before.Reserved != 1 || before.Attempts[0].TaskID != "" {
				t.Fatal("target was not live before final permission", before)
			}
			// Authority advances even though both timer delivery and the core wait are
			// paused. No exhausted marker or cancellation is supplied by this test.
			signals, err := clock.advance(before.Deadline.Sub(clock.Now()))
			if err != nil {
				t.Fatal(err)
			}
			if order == "core-first" {
				releaseCore()
				deliverManualCollaborationClockSignals(signals)
				limitAwait(t, h, func(s CollaborationSnapshot) bool { return s.Limits.Work[1].Exhaustion != nil })
			} else {
				h.mu.Lock()
				stillUnmarked := w.limitErr == nil && h.limits.works[w.row.WorkID].row.Exhaustion == nil
				h.mu.Unlock()
				if !stillUnmarked {
					t.Fatal("core supplied expiry before execute")
				}
			}
			releaseSubmit()
			out := collabReceive(t, h.Outcomes())
			var cause *CollaborationLimitError
			if out.State != "cancelled" || out.WorkID != "initial-expiry" || !errors.As(out.Outcome.Err, &cause) || cause.Kind != CollaborationWorkLifetime || cause.Scope != CollaborationLimitWork || cause.CollaborationID != h.id || cause.WorkID != out.WorkID || !cause.Deadline.Equal(before.Deadline) {
				t.Fatal("initial guard expiry terminal category", out, cause)
			}
			// The guard, not preflight or a fabricated rejection, supplied this exact
			// targeted lifetime cause; core-first cancellation does not bypass its check.
			if !errors.As(request.err, &cause) || cause.Participant != "worker" || cause.AgentID != agent.c.id || !cause.Deadline.Equal(before.Deadline) {
				t.Fatal("missing actual final guard rejection", request.err)
			}
			snapshot := h.Snapshot()
			row := snapshot.Work[1]
			state := snapshot.Limits.Work[1]
			announcement := snapshot.Delivery.Work[1].Announcements[0]
			if row.State != out.State || row.Outcome == nil || row.Outcome.State != out.State || state.Exhaustion == nil || state.Exhaustion.Kind != CollaborationWorkLifetime || state.Exhaustion.WorkID != out.WorkID || !state.Exhaustion.Deadline.Equal(before.Deadline) || !state.Retired {
				t.Fatal("conflicting terminal recovery", row, state)
			}
			if state.Accepted != 0 || state.Reserved != 0 || state.InFlight != 0 || len(state.Attempts) != 1 || state.Attempts[0].TaskID != "" || state.Attempts[0].State != "rejected" || announcement.Accepted || announcement.TaskID != "" || announcement.State != "rejected" || !errors.Is(announcement.Err, ErrCollaborationLimit) || out.Outcome.Result.TaskID != "" {
				t.Fatal("preaccept rejection invented task", state, announcement)
			}
			if len(team.Ledger().Entries()) != 1 || snapshot.Limits.Accepted != 1 {
				t.Fatal("target invented accounting", snapshot.Limits)
			}
			if order == "execute-first" {
				select {
				case <-core.release:
					t.Fatal("core resumed before terminal publication")
				default:
				}
			}
			releaseCore()
			deliverManualCollaborationClockSignals(signals)
			limitAwait(t, h, func(s CollaborationSnapshot) bool { return s.Delivery.Work[1].Settled })
			select {
			case extra := <-h.Outcomes():
				t.Fatal("duplicate terminal outcome", extra)
			default:
			}
			select {
			case extra := <-sessions:
				t.Fatal("target reached backend", extra.request)
			default:
			}
			for n := 0; n < 128; n++ {
				select {
				case event := <-h.Events():
					if event.WorkID == "initial-expiry" && event.TaskID != "" {
						t.Fatal("target emitted native task", event)
					}
				default:
					return
				}
			}
			t.Fatal("native event stream did not settle")
		})
	}
}

func TestExecutionLimitsCalendarBoundedPeerRoot(t *testing.T) {
	t.Parallel()

	start := time.Date(9999, 12, 31, 23, 59, 50, 0, time.UTC)
	clock := manualClockForTest(t, start)
	work := make(chan Work, 1)
	decisions := make(chan PeerDecision, 1)
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.Work = work
		o.WorkTimeout = time.Minute
		o.Limits = &CollaborationLimits{Clock: clock, WorkTimeout: 5 * time.Second}
		o.Peers = &PeerOptions{Timeout: 30 * time.Second, Decisions: decisions}
	})
	work <- Work{ID: "calendar-root", Goal: "source", Assignee: "a"}
	if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	source := collabReceive(t, f.sessions)
	result, err := peerCall(t, source, map[string]any{"action": "propose", "key": "bounded", "content": "payload", "recipients": []string{"b"}})
	if err != nil || result.Receipt == nil {
		t.Fatal("valid bounded peer root rejected", result, err)
	}
	proposal := collabReceive(t, f.h.PeerProposals())
	want := start.Add(5 * time.Second)
	if proposal.WorkID != "calendar-root" || proposal.ProposalID != result.Receipt.ProposalID || !proposal.CreatedAt.Equal(start) || !proposal.Deadline.Equal(want) || !proposal.Deadline.Equal(limitStateFor(t, f.h, "calendar-root").Deadline) {
		t.Fatal(proposal)
	}
	decision := peerDecisionFor(proposal, "reject-bounded", "reject")
	decision.Recipients = nil
	decisions <- decision
	peerRouteSnapshot(t, f.h, proposal.ProposalID, true)
	finishPeerSession(source)
	out := collabReceive(t, f.h.Outcomes())
	if out.Outcome.Err != nil || out.Outcome.Result.TaskID == "" || len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(out)
	}
	if state := limitStateFor(t, f.h, "calendar-root"); state.Accepted != 1 || len(state.Attempts) != 1 || state.Reserved != 0 || state.InFlight != 0 {
		t.Fatal(state)
	}
	select {
	case extra := <-f.sessions:
		t.Fatal("rejected route invented native task", extra.request)
	default:
	}
}

func TestExecutionLimitsCalendarBoundedLaterCoordinatorRequest(t *testing.T) {
	t.Parallel()

	start := time.Date(9999, 12, 31, 23, 59, 50, 0, time.UTC)
	clock := manualClockForTest(t, start)
	work := make(chan Work, 1)
	decisions := make(chan CoordinatorDecision, 2)
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.Work = work
		o.WorkTimeout = time.Minute
		o.Limits = &CollaborationLimits{Clock: clock, WorkTimeout: 9 * time.Second, CoordinationTimeout: 8 * time.Second}
		o.Peers = &PeerOptions{Timeout: time.Second}
		o.Coordinator = &CoordinatorOptions{Timeout: 8 * time.Second, Decisions: decisions}
	})
	work <- Work{ID: "calendar-wait", Goal: "source", Assignee: "a"}
	if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	source := collabReceive(t, f.sessions)
	var original CoordinatorRequest
	for index, key := range []string{"first", "later"} {
		if index == 1 {
			if err := clock.Advance(4 * time.Second); err != nil {
				t.Fatal(err)
			}
		}
		result, err := peerCall(t, source, map[string]any{"action": "propose", "key": key, "content": "payload", "recipients": []string{"b"}})
		if err != nil || result.Receipt == nil {
			t.Fatal("valid bounded coordinator request rejected", key, result, err)
		}
		request := collabReceive(t, f.h.CoordinatorRequests())
		want := clock.Now().Add(time.Second)
		if request.Kind != "peer" || request.Proposal.WorkID != "calendar-wait" || request.Proposal.ProposalID != result.Receipt.ProposalID || request.RootID != request.ID || request.ParentID != "" || request.Attempt != 0 || !request.CreatedAt.Equal(clock.Now()) || !request.RootDeadline.Equal(want) || !request.Deadline.Equal(want) {
			t.Fatal(request)
		}
		if index == 0 {
			original = request
		} else if request.ID == original.ID || request.RootID == original.RootID || !original.RootDeadline.Equal(start.Add(time.Second)) || !limitStateFor(t, f.h, "calendar-wait").Deadline.Equal(start.Add(9*time.Second)) {
			t.Fatal("original identity/deadline changed", original, request)
		}
		decision := coordinatorDecisionFor(request, key, "reject")
		decisions <- decision
		if result := coordinatorResultFor(t, f.h, decision.ID); !result.Applied || result.Err != nil {
			t.Fatal(result)
		}
	}
	finishPeerSession(source)
	if out := collabReceive(t, f.h.Outcomes()); out.Outcome.Err != nil {
		t.Fatal(out)
	}
	if len(f.team.Ledger().Entries()) != 1 {
		t.Fatal("coordinator waits invented native accounting")
	}
	state := limitStateFor(t, f.h, "calendar-wait")
	if state.Accepted != 1 || state.Reserved != 0 || state.InFlight != 0 || len(state.Attempts) != 1 || len(f.h.Snapshot().Coordinator.Records) != 2 {
		t.Fatal(state)
	}
}

// Both modes exercise the actual core timer, not a direct advanceLocked call:
// inactivity -> logical response -> live handler -> timed-out retained handler.
func TestExecutionLimitsLivenessNearestTimerBothModes(t *testing.T) {
	t.Parallel()

	for _, limited := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "limits"}[limited], func(t *testing.T) {
			t.Parallel()

			clock := manualClockForTest(t, time.Now().UTC())
			entered := make(chan context.Context, 1)
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
				if limited {
					o.Limits = &CollaborationLimits{Clock: clock}
				}
				o.WorkLiveness = livenessOptions(clock)
				o.WorkLiveness.Handler = func(ctx context.Context, _ WorkEscalation) error { entered <- ctx; <-release; return ctx.Err() }
			})
			t.Cleanup(unblock)
			f.input <- AssignedWork{ID: "nearest", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
			if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
				t.Fatal(a)
			}
			original := collabReceive(t, f.sessions)
			finishPeerSession(original)
			waitTimer := func(deadline time.Time) {
				t.Helper()
				collabEventually(t, func() bool {
					f.h.mu.Lock()
					defer f.h.mu.Unlock()
					if limited {
						return f.h.limitTimer != nil && f.h.limitTimerDeadline.Equal(deadline) && f.h.liveness.timer == nil
					}
					return f.h.liveness.timer != nil && f.h.liveness.timerDeadline.Equal(deadline) && f.h.limitTimer == nil
				})
			}
			row := livenessRow(t, f.h, "nearest", "a")
			waitTimer(row.NextDeadline)
			if err := clock.Advance(row.NextDeadline.Sub(clock.Now())); err != nil {
				t.Fatal(err)
			}
			ping := collabReceive(t, f.sessions)
			livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
				return s.WorkLiveness[0].LogicalOutstanding && s.WorkLiveness[0].Pings[0].Accepted
			})
			row = livenessRow(t, f.h, "nearest", "a")
			waitTimer(row.Pings[0].ResponseDeadline)
			if err := clock.Advance(row.Pings[0].ResponseDeadline.Sub(clock.Now())); err != nil {
				t.Fatal(err)
			}
			handler := collabReceive(t, entered)
			f.h.mu.Lock()
			var deadline time.Time
			for e := range f.h.liveness.handlers {
				deadline = e.deadline
			}
			f.h.mu.Unlock()
			waitTimer(deadline)
			if err := clock.Advance(deadline.Sub(clock.Now())); err != nil {
				t.Fatal(err)
			}
			collabDone(t, handler.Done())
			f.h.mu.Lock()
			retained := f.h.liveness.workers == 1
			f.h.mu.Unlock()
			if !retained {
				t.Fatal("handler timeout released physical occupancy")
			}
			if row := livenessRow(t, f.h, "nearest", "a"); row.LogicalOutstanding || len(row.Escalations) != 1 {
				t.Fatal(row)
			}
			// Logical cancellation leaves actual native settlement with TaskHandle.Wait;
			// finishing the backend signal does not supply synthetic task evidence.
			// Commit cancellation before releasing the reminder, so its settlement
			// cannot trigger another reminder while the work is still active.
			f.control <- CollaborationControl{CancelWorkID: "nearest"}
			livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
				return s.AssignedWork[0].Status == WorkCancelled
			})
			finishPeerSession(ping)
			unblock()
			out := collabReceive(t, f.h.AssignedOutcomes())
			entries := f.team.Ledger().Entries()
			if !out.Work.Settled || len(entries) != 2 {
				t.Fatal(out, entries)
			}
		})
	}
}
