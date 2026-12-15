package agents

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func livenessOptions(clock CollaborationClock) *WorkLivenessOptions {
	return &WorkLivenessOptions{Clock: clock, InactivityInterval: 100 * time.Millisecond, ResponseTimeout: 50 * time.Millisecond, HandlerTimeout: 25 * time.Millisecond, ReceiptCapacity: 256, EscalationCapacity: 256}
}
func livenessRow(t *testing.T, h *Collaboration, work, alias string) WorkLivenessState {
	t.Helper()
	for _, r := range h.Snapshot().WorkLiveness {
		if r.WorkID == work && r.Participant == alias {
			return r
		}
	}
	t.Fatalf("missing liveness %s/%s", work, alias)
	return WorkLivenessState{}
}

// Advance clock and acknowledge processing under the same owner lock as loop.
// Native dispatch and actual acceptance/settlement still use real goroutines.
func livenessTick(h *Collaboration, clock *coordinatorFakeClock, d time.Duration) {
	clock.Advance(d)
	h.mu.Lock()
	h.advanceLivenessLocked()
	h.advanceDeliveryLocked()
	h.liveness.timerChannelLocked()
	h.mu.Unlock()
}
func livenessEvent(t *testing.T, f *assignedFixture, kind, work, participant string) Event {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for {
		select {
		case e := <-f.observed:
			if e.Type == kind && e.WorkID == work && (participant == "" || e.Participant == participant) {
				return e
			}
		case <-timer.C:
			t.Fatalf("missing %s/%s/%s", kind, work, participant)
			return Event{}
		}
	}
}
func livenessAwait(t *testing.T, h *Collaboration, condition func(CollaborationSnapshot) bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !condition(h.Snapshot()) {
		if time.Now().After(deadline) {
			t.Fatal("state commitment timed out", h.Snapshot())
		}
		runtime.Gosched()
	}
}
func livenessReport(t *testing.T, s collaborationToolSession, kind, key string) (map[string]any, WorkStatusResult) {
	t.Helper()
	v := assignedView(t, s)
	input := map[string]any{"action": kind, "assignmentId": v.AssignmentID, "epoch": v.Epoch, "revision": v.Revision, "key": key, "content": "explicit update"}
	out, err := assignedTool(t, s, "work", input)
	if err != nil {
		t.Fatal(err)
	}
	return input, out.(WorkStatusResult)
}
func TestWorkLivenessExactReportsAndPendingNativeBoundary(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(map[bool]string{false: "bridge", true: "prebound"}[prebound], func(t *testing.T) {
			t.Parallel()

			clock := newCoordinatorClock()
			f := newAssignedFixture(t, prebound, 3, rejectWorkPolicy, func(o *CollaborationOptions) { o.WorkLiveness = livenessOptions(clock) })
			ss := f.start(t, "shared", true)
			if len(f.h.Snapshot().WorkLiveness) != 2 || !f.h.Snapshot().Delivery.Configured {
				t.Fatal(f.h.Snapshot())
			}
			initial := livenessRow(t, f.h, "shared", "a")
			if !initial.Armed || initial.AnnouncementTaskID != ss["a"].request.TaskID {
				t.Fatal(initial)
			}
			// Incidental native output and a supervisor report have no reset authority.
			f.h.emit(Event{Type: "answer.delta", Correlation: ss["a"].request.Correlation, AgentID: ss["a"].request.AgentID, TaskID: ss["a"].request.TaskID})
			livenessReport(t, ss["supervisor"], "completion", "supervisor")
			collabReceive(t, f.h.WorkStatusResults())
			livenessTick(f.h, clock, 100*time.Millisecond-time.Nanosecond)
			if r := livenessRow(t, f.h, "shared", "a"); r.PingsIssued != 0 || r.UpdateSequence != 0 {
				t.Fatal(r)
			}
			livenessTick(f.h, clock, time.Nanosecond)
			if r := livenessRow(t, f.h, "shared", "a"); r.PingsIssued != 1 || !r.PhysicalOutstanding || r.Pings[0].Accepted {
				t.Fatal(r)
			}
			before := f.h.Snapshot().Delivery.OutstandingIntents
			for i := 0; i < 20; i++ {
				livenessTick(f.h, clock, 0)
			}
			if f.h.Snapshot().Delivery.OutstandingIntents != before {
				t.Fatal("timer flooded native intents")
			}
			// Busy Detach cannot reset/retire the monitor.
			if !errors.Is(f.h.Detach("a"), ErrAgentBusy) || livenessRow(t, f.h, "shared", "a").Retired {
				t.Fatal("busy detach mutated liveness")
			}
			raw, receipt := livenessReport(t, ss["a"], "completion", "accepted")
			collabReceive(t, f.h.WorkStatusResults())
			after := livenessRow(t, f.h, "shared", "a")
			if after.Generation != 2 || after.UpdateSequence != 1 || after.LastReportID != receipt.ReportID || after.LogicalOutstanding {
				t.Fatal(after)
			}
			if other := livenessRow(t, f.h, "shared", "b"); other.Generation != 1 {
				t.Fatal(other)
			}
			livenessTick(f.h, clock, 25*time.Millisecond)
			if _, err := assignedTool(t, ss["a"], "work", raw); err != nil {
				t.Fatal(err)
			}
			if r := livenessRow(t, f.h, "shared", "a"); r.Generation != 2 || r.LastUpdate != after.LastUpdate {
				t.Fatal("duplicate reset", r)
			}
			// Wrong epoch, assignment, stale revision, wrong work correlation and HTTP-like
			// contexts are rejected by the real immutable C1/W1 dispatch path.
			for _, field := range []string{"epoch", "assignmentId", "revision"} {
				bad := map[string]any{}
				for k, v := range raw {
					bad[k] = v
				}
				bad["key"] = "bad-" + field
				if field == "assignmentId" {
					bad[field] = "forged"
				} else {
					bad[field] = uint64(999)
				}
				if _, err := assignedTool(t, ss["a"], "work", bad); err == nil {
					t.Fatal("forged report accepted", field)
				}
			}
			forged := ss["a"]
			forged.ctx = context.Background()
			if _, err := assignedTool(t, forged, "work", raw); err == nil {
				t.Fatal("unidentified origin accepted")
			}
			if r := livenessRow(t, f.h, "shared", "a"); r.Generation != 2 {
				t.Fatal(r)
			}
			close(ss["a"].finish)
			close(ss["b"].finish)
			close(ss["supervisor"].finish)
			// The queued old A reminder is suppressed; B's ordinary follow-up starts only
			// after its original turn, carrying B's original work and instance identity.
			next := collabReceive(t, f.sessions)
			if next.request.Participant != "b" || next.request.WorkID != "shared" || !strings.Contains(next.request.Prompt, "explicit") {
				t.Fatal(next.request)
			}
			if f.h.Snapshot().AssignedWork[0].Status.terminal() {
				t.Fatal("native completion finalized host work")
			}
			if r := livenessRow(t, f.h, "shared", "a"); r.Generation != 2 {
				t.Fatal("native answer reset", r)
			}
			close(next.finish)
		})
	}
}
func TestWorkLivenessFIFOAndAcceptedProviderBlockedBaseline(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.WorkLiveness = livenessOptions(clock)
		o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}
	})
	f.input <- assignedInput("first", false)
	collabReceive(t, f.h.AssignedAdmissions())
	first := collabReceive(t, f.sessions)
	if first.request.WorkID != "first" || (first.request.Participant != "a" && first.request.Participant != "b") || first.request.TaskID == "" {
		t.Fatal(first.request)
	}
	blocked := "a"
	if first.request.Participant == "a" {
		blocked = "b"
	}
	t.Logf("first native assignee=%s; blocked accepted assignee=%s", first.request.Participant, blocked)
	// The observed first native turn holds the sole provider permit. The other
	// original assignee is actually controller-accepted but cannot run yet.
	queued := livenessEvent(t, f, "task.queued", "first", blocked)
	baseline := livenessRow(t, f.h, "first", blocked)
	if queued.TaskID == "" || queued.TaskID == first.request.TaskID || !baseline.Armed || baseline.AnnouncementTaskID != queued.TaskID || baseline.AgentID != queued.AgentID || !baseline.LastUpdate.Equal(clock.Now()) {
		t.Fatal("blocked assignee did not arm at actual acceptance", baseline, queued)
	}
	f.input <- assignedInput("second", false)
	collabReceive(t, f.h.AssignedAdmissions())
	livenessTick(f.h, clock, 100*time.Millisecond)
	for _, alias := range []string{"a", "b"} {
		if r := livenessRow(t, f.h, "second", alias); r.Armed || r.PingsIssued != 0 {
			t.Fatal(r)
		}
	}
	if r := livenessRow(t, f.h, "first", blocked); !r.Armed || r.PingsIssued != 1 || r.AnnouncementTaskID != queued.TaskID || !r.LastUpdate.Equal(baseline.LastUpdate) {
		t.Fatal("blocked assignee did not issue from its accepted baseline", r)
	}
	select {
	case unexpected := <-f.sessions:
		t.Fatal("another native turn bypassed the held provider permit", unexpected.request)
	default:
	}
	close(first.finish)
	// No slot was acquired by coordination; the other original task progresses.
	next := collabReceive(t, f.sessions)
	if next.request.WorkID != "first" || next.request.Participant != blocked || next.request.TaskID != queued.TaskID {
		t.Fatal(next.request)
	}
	f.control <- CollaborationControl{CancelWorkID: "first"}
	collabReceive(t, f.h.AssignedOutcomes())
	second := collabReceive(t, f.sessions)
	if second.request.WorkID != "second" {
		t.Fatal(second.request)
	}
	if r := livenessRow(t, f.h, "first", "a"); !r.Retired {
		t.Fatal(r)
	}
	if r := livenessRow(t, f.h, "second", second.request.Participant); !r.Armed || !r.LastUpdate.Equal(clock.Now()) {
		t.Fatal(r)
	}
}
func TestWorkLivenessRunningPingResetRetainsPhysicalAndAccounting(t *testing.T) {
	t.Parallel()

	runPhysicalLivenessAccounting(t, false)
}
func TestConnectionLivenessPhysicalAccounting(t *testing.T) {
	t.Parallel()
	runPhysicalLivenessAccounting(t, true)
}
func runPhysicalLivenessAccounting(t *testing.T, connection bool) {
	legacy := newCoordinatorClock()
	var clock CollaborationClock = legacy
	var manual *ManualCollaborationClock
	if connection {
		manual = manualClockForTest(t, manualClockTestTime)
		clock = manual
	}
	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.WorkLiveness = livenessOptions(clock)
		if connection {
			o.Connection = &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: &ReviewReviseOptions{Author: "a", Reviewer: "b"}}
			o.Coordinator = &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}
		}
	})
	tick := func(d time.Duration) {
		if manual == nil {
			livenessTick(f.h, legacy, d)
			return
		}
		if err := manual.Advance(d); err != nil {
			t.Fatal(err)
		}
		f.h.mu.Lock()
		f.h.advanceLivenessLocked()
		f.h.advanceDeliveryLocked()
		f.h.liveness.timerChannelLocked()
		f.h.mu.Unlock()
	}
	ss := f.start(t, "work", false)
	close(ss["a"].finish)
	// Wait on the actual original intent before advancing; no fake task outcome.
	f.h.mu.Lock()
	initial := f.h.byID["work"].assigned.assignments[0].initial
	f.h.mu.Unlock()
	collabDone(t, initial.done)
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.AssignedWork[0].Assignments[0].Outcome != nil })
	tick(100 * time.Millisecond)
	ping := collabReceive(t, f.sessions)
	if ping.request.Participant != "a" {
		t.Fatal(ping.request)
	}
	row := livenessRow(t, f.h, "work", "a")
	if !row.Pings[0].Accepted || row.Pings[0].TaskID != ping.request.TaskID {
		t.Fatal(row)
	}
	livenessReport(t, ping, "progress", "responded")
	collabReceive(t, f.h.WorkStatusResults())
	tick(100 * time.Millisecond)
	row = livenessRow(t, f.h, "work", "a")
	if row.PingsIssued != 1 || row.LogicalOutstanding || !row.PhysicalOutstanding || row.Generation != 2 {
		t.Fatal(row)
	}
	select {
	case <-ping.ctx.Done():
		t.Fatal("reset interrupted accepted ping")
	default:
	}
	close(ping.finish)
	// The ordinary task accounting finishes before physical gate opens and retry.
	retry := collabReceive(t, f.sessions)
	if retry.request.Participant != "a" || retry.request.TaskID == ping.request.TaskID {
		t.Fatal(retry.request)
	}
	entries := f.team.Ledger().Entries()
	seen := 0
	for _, e := range entries {
		if e.TaskID == ping.request.TaskID {
			seen++
			if e.WorkID != "work" || e.Participant != "a" {
				t.Fatal(e)
			}
		}
	}
	if seen != 1 {
		t.Fatal("actual ping accounting missing/duplicated", entries)
	}
	close(retry.finish)
	f.control <- CollaborationControl{CancelWorkID: "work"}
	collabReceive(t, f.h.AssignedOutcomes())
	if r := livenessRow(t, f.h, "work", "a"); !r.Retired || r.PhysicalOutstanding {
		t.Fatal(r)
	}
	if err := f.h.Detach("a"); err != nil {
		t.Fatal(err)
	}
	// Same alias can reattach the borrowed original instance after release; old
	// history stays retired and cannot send a reminder to a new membership.
	if err := f.h.Attach("a", f.agents[0]); err != nil {
		t.Fatal(err)
	}
	tick(time.Second)
	if r := livenessRow(t, f.h, "work", "a"); r.PingsIssued != 2 || !r.Retired {
		t.Fatal(r)
	}
}

func TestWorkLivenessInternalGuardBothOrdersAndRejectedWorkload(t *testing.T) {
	t.Parallel()

	for _, invalidFirst := range []bool{true, false} {
		t.Run(map[bool]string{true: "reset_wins", false: "claim_wins"}[invalidFirst], func(t *testing.T) {
			t.Parallel()

			clock := newCoordinatorClock()
			f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) { o.WorkLiveness = livenessOptions(clock) })
			f.input <- AssignedWork{ID: "work", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
			if admission := collabReceive(t, f.h.AssignedAdmissions()); !admission.Admitted {
				t.Fatal(admission)
			}
			ss := map[string]collaborationToolSession{"a": collabReceive(t, f.sessions)}
			// Reserve the real liveness claim while holding its owner lock. Directly use
			// the real controller entry to isolate its exact guard/acceptance boundary.
			f.h.mu.Lock()
			clock.Advance(100 * time.Millisecond)
			claims := f.h.liveness.advanceLocked()
			p := claims[0]
			a := p.record.key.assignment
			ctx := context.WithValue(f.h.byID["work"].assigned.execution, assignmentContextKey{}, a)
			ctx = context.WithValue(ctx, nativeIntentGuardKey{}, &nativeIntentGuard{liveness: p})
			f.h.mu.Unlock()
			if invalidFirst {
				livenessReport(t, ss["a"], "progress", "before-claim")
				collabReceive(t, f.h.WorkStatusResults())
			}
			task, err := a.lease.agent.c.submitOwned(ctx, "guarded reminder", nil, MessageOptions{Correlation: p.record.row.Correlation}, f.h, func(e Event) {
				if e.Type == "task.queued" {
					f.h.mu.Lock()
					f.h.liveness.pingQueuedLocked(p, e.TaskID)
					f.h.mu.Unlock()
				}
			})
			if invalidFirst {
				if !errors.Is(err, ErrWorkStatusStale) || task != nil {
					t.Fatal(task, err)
				}
			} else {
				if err != nil || task == nil {
					t.Fatal(task, err)
				}
				// Real accepted native task survives subsequent reset, not a permit receipt.
				_, _ = assignedReport(t, ss[p.record.row.Participant], "progress", "after-accept")
				collabReceive(t, f.h.WorkStatusResults())
				if !livenessRow(t, f.h, "work", p.record.row.Participant).Pings[0].Accepted {
					t.Fatal("lost actual acceptance")
				}
				if !a.lease.agent.c.cancelQueued(task) {
					t.Fatal("expected actual queued task")
				}
				waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer waitCancel()
				result, taskErr := task.Wait(waitCtx)
				if !errors.Is(taskErr, context.Canceled) || errors.Is(taskErr, context.DeadlineExceeded) {
					t.Fatal("accepted queued task did not publish cancellation", result, taskErr)
				}
				f.h.mu.Lock()
				f.h.liveness.pingSettledLocked(p, result, taskErr)
				f.h.mu.Unlock()
			}
			if invalidFirst {
				f.h.mu.Lock()
				f.h.liveness.pingSettledLocked(p, Result{}, err)
				f.h.mu.Unlock()
			}
			if invalidFirst && len(f.team.Ledger().Entries()) != 0 {
				t.Fatal("nonaccepted guard created ledger row")
			}
		})
	}
}

func TestWorkLivenessHandlerCancellationDrainAndOverflow(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"timeout", "close", "terminal", "external", "receipt_overflow", "escalation_overflow"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			clock := newCoordinatorClock()
			entered := make(chan struct{}, 1)
			canceled := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			var h *Collaboration
			f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
				o.WorkLiveness = livenessOptions(clock)
				o.WorkLiveness.MaxWorkers = 1
				if mode == "receipt_overflow" {
					o.WorkLiveness.ReceiptCapacity = 1
				}
				if mode == "escalation_overflow" {
					o.WorkLiveness.EscalationCapacity = 1
				}
				o.WorkLiveness.Handler = func(ctx context.Context, row WorkEscalation) error {
					_ = h.Snapshot()
					row.Pings[0].ID = "mutated"
					entered <- struct{}{}
					<-ctx.Done()
					canceled <- struct{}{}
					select {
					case <-release:
					case <-time.After(time.Second):
					}
					return nil
				}
			})
			h = f.h
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			_ = f.start(t, "work", false)
			livenessTick(h, clock, 100*time.Millisecond)
			if mode == "receipt_overflow" {
				collabDone(t, h.Done())
				if !errors.Is(h.Err(), ErrCollaborationOverflow) {
					t.Fatal(h.Err())
				}
				return
			}
			livenessTick(h, clock, 50*time.Millisecond)
			if mode == "escalation_overflow" {
				once.Do(func() { close(release) })
				collabDone(t, h.Done())
				if !errors.Is(h.Err(), ErrCollaborationOverflow) {
					t.Fatal(h.Err())
				}
				return
			}
			collabReceive(t, entered)
			switch mode {
			case "timeout":
				livenessTick(h, clock, 25*time.Millisecond)
			case "close":
				h.mu.Lock()
				h.stopLocked(nil)
				h.mu.Unlock()
			case "terminal":
				h.controlCancelForLivenessTest("work")
			case "external":
				go f.agents[0].Close()
			}
			collabReceive(t, canceled)
			h.mu.Lock()
			n := h.liveness.workers
			h.mu.Unlock()
			if n == 0 {
				t.Fatal("timeout abandoned worker")
			}
			select {
			case <-h.Done():
				t.Fatal("closed before handler returned")
			default:
			}
			once.Do(func() { close(release) })
			f.cancel()
			collabDone(t, h.Done())
			livenessDrainClosed(t, h.WorkPingReceipts())
			livenessDrainClosed(t, h.WorkEscalations())
			for _, r := range h.Snapshot().WorkLiveness {
				if !r.Retired {
					t.Fatal(r)
				}
			}
		})
	}
}
func (h *Collaboration) controlCancelForLivenessTest(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.assignedCancelLocked(h.byID[id], context.Canceled)
}

func TestWorkLivenessDisabledAndAdmissionBound(t *testing.T) {
	t.Parallel()

	for _, o := range []*WorkLivenessOptions{nil, {Disabled: true}} {
		h := newCollaborationTest(t, CollaborationOptions{WorkLiveness: o})
		if h.Snapshot().Delivery.Configured || h.WorkPingReceipts() != nil || h.WorkEscalations() != nil {
			t.Fatal(h.Snapshot())
		}
	}
	clock := newCoordinatorClock()
	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) { o.WorkLiveness = livenessOptions(clock); o.WorkLiveness.MaxRecords = 1 })
	f.input <- assignedInput("too-many", false)
	if a := collabReceive(t, f.h.AssignedAdmissions()); a.Admitted || !errors.Is(a.Err, ErrWorkLimit) {
		t.Fatal(a)
	}
	if s := f.h.Snapshot(); len(s.AssignedWork) != 0 || len(s.WorkLiveness) != 0 {
		t.Fatal(s)
	}
	runtime.KeepAlive(f.agents)
}

func TestWorkLivenessOverlappingWorkIdentityAndPartialSettlement(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	sessions := make(chan collaborationToolSession, 16)
	b := backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
		if !strings.Contains(r.Prompt, "\"Request\"") {
			return Response{Text: "native answer", Accounting: testAccounting()}, nil
		}
		s := collaborationToolSession{ctx: ctx, request: r, finish: make(chan struct{})}
		select {
		case sessions <- s:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		select {
		case <-s.finish:
			return Response{Text: "reminder answer", Accounting: testAccounting()}, nil
		case <-ctx.Done():
			return Response{Text: "real partial without usage"}, ctx.Err()
		}
	})
	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) { o.WorkLiveness = livenessOptions(clock) }, b)
	f.input <- assignedInput("one", false)
	collabReceive(t, f.h.AssignedAdmissions())
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
		return len(s.AssignedWork[0].Assignments) == 2 && s.AssignedWork[0].Assignments[0].Outcome != nil && s.AssignedWork[0].Assignments[1].Outcome != nil
	})
	livenessTick(f.h, clock, 50*time.Millisecond)
	f.input <- assignedInput("two", false)
	collabReceive(t, f.h.AssignedAdmissions())
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
		return len(s.AssignedWork) == 2 && s.AssignedWork[1].Assignments[0].Outcome != nil && s.AssignedWork[1].Assignments[1].Outcome != nil
	})
	livenessTick(f.h, clock, 50*time.Millisecond)
	a, bSession := collabReceive(t, sessions), collabReceive(t, sessions)
	if a.request.Participant != "a" {
		a, bSession = bSession, a
	}
	if a.request.WorkID != "one" || bSession.request.WorkID != "one" || f.agents[0].c.name != f.agents[1].c.name || a.request.AgentID == bSession.request.AgentID {
		t.Fatal(a.request, bSession.request)
	}
	livenessReport(t, a, "change", "one-update")
	collabReceive(t, f.h.WorkStatusResults())
	if r := livenessRow(t, f.h, "two", "a"); r.Generation != 1 || r.PingsIssued != 0 {
		t.Fatal("wrong work reset", r)
	}
	if r := livenessRow(t, f.h, "one", "b"); r.Generation != 1 {
		t.Fatal("wrong assignee reset", r)
	}
	foreign := f.h.Snapshot().AssignedWork[1].Assignments[0]
	if _, err := assignedTool(t, a, "work", map[string]any{"action": "progress", "assignmentId": foreign.AssignmentID, "epoch": foreign.Epoch, "revision": 1, "key": "foreign", "content": "forged"}); err == nil {
		t.Fatal("foreign work assignment accepted")
	}
	own := assignedView(t, a)
	if _, err := assignedTool(t, bSession, "work", map[string]any{"action": "progress", "assignmentId": own.AssignmentID, "epoch": own.Epoch, "revision": own.Revision, "key": "instance", "content": "forged"}); err == nil {
		t.Fatal("wrong same-name instance accepted")
	}
	// Host proposals pass the real W1 policy but cannot reset any assignee.
	snapshot := f.h.Snapshot().AssignedWork[0]
	f.proposals <- WorkStatusProposal{WorkID: "one", Key: "host", Kind: "progress", Content: "host observation", Revision: snapshot.Revision}
	collabReceive(t, f.h.WorkStatusResults())
	if r := livenessRow(t, f.h, "one", "a"); r.Generation != 2 {
		t.Fatal("host proposal reset liveness", r)
	}
	f.control <- CollaborationControl{CancelWorkID: "one"}
	out := collabReceive(t, f.h.AssignedOutcomes())
	if out.Work.WorkID != "one" {
		t.Fatal(out)
	}
	for _, s := range []collaborationToolSession{a, bSession} {
		count := 0
		for _, entry := range f.team.Ledger().Entries() {
			if entry.TaskID == s.request.TaskID {
				count++
				if entry.WorkID != "one" || entry.Participant != s.request.Participant || entry.EstimatedUSD != nil {
					t.Fatal(entry)
				}
			}
		}
		if count != 1 {
			t.Fatal("partial accepted task accounting must settle once", count)
		}
	}
	f.control <- CollaborationControl{CancelWorkID: "two"}
	collabReceive(t, f.h.AssignedOutcomes())
}

func TestWorkLivenessGuardPermitDoesNotInventAcceptedTask(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) { o.WorkLiveness = livenessOptions(clock) })
	_ = f.start(t, "work", false)
	// Use a real queued task to saturate the ordinary workload queue.
	f.team.work.mu.Lock()
	f.team.work.queueCapacity = 1
	f.team.work.mu.Unlock()
	f.h.mu.Lock()
	clock.Advance(100 * time.Millisecond)
	p := f.h.liveness.advanceLocked()[0]
	a := p.record.key.assignment
	ctx := f.h.byID["work"].assigned.execution
	f.h.mu.Unlock()
	filler, err := a.lease.agent.c.submitOwned(ctx, "actual queued turn", nil, MessageOptions{Correlation: p.record.row.Correlation}, f.h, nil)
	if err != nil {
		t.Fatal(err)
	}
	guarded := context.WithValue(ctx, nativeIntentGuardKey{}, &nativeIntentGuard{liveness: p})
	task, err := a.lease.agent.c.submitOwned(guarded, "rejected after permit", nil, MessageOptions{Correlation: p.record.row.Correlation}, f.h, nil)
	if !errors.Is(err, ErrQueueFull) || task != nil || p.acceptance.Load() != 1 {
		t.Fatal(task, err, p.acceptance.Load())
	}
	f.h.mu.Lock()
	f.h.liveness.pingSettledLocked(p, Result{}, err)
	row := p.record.row.Pings[p.index]
	f.h.mu.Unlock()
	if row.Accepted || row.TaskID != "" || row.Physical || !errors.Is(row.Err, ErrQueueFull) {
		t.Fatal(row)
	}
	if !a.lease.agent.c.cancelQueued(filler) {
		t.Fatal("filler not queued")
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer waitCancel()
	result, fillerErr := filler.Wait(waitCtx)
	if !errors.Is(fillerErr, context.Canceled) || errors.Is(fillerErr, context.DeadlineExceeded) {
		t.Fatal("queued filler did not publish cancellation", result, fillerErr)
	}
	if len(f.team.Ledger().Entries()) != 1 {
		t.Fatal("permit rejection created accounting", f.team.Ledger().Entries())
	}
}

func TestWorkLivenessHostTerminalAndInputClosure(t *testing.T) {
	t.Parallel()

	for _, terminalPolicy := range []bool{false, true} {
		t.Run(map[bool]string{false: "closed_input_drains", true: "host_terminal"}[terminalPolicy], func(t *testing.T) {
			t.Parallel()

			clock := newCoordinatorClock()
			policy := rejectWorkPolicy
			if terminalPolicy {
				policy = acceptWorkPolicy
			}
			f := newAssignedFixture(t, false, 2, policy, func(o *CollaborationOptions) { o.WorkLiveness = livenessOptions(clock) })
			ss := f.start(t, "work", false)
			close(f.input)
			livenessTick(f.h, clock, 100*time.Millisecond)
			if !livenessRow(t, f.h, "work", "a").LogicalOutstanding {
				t.Fatal("closing input retired pending admitted work")
			}
			livenessReport(t, ss["a"], "completion", "completion")
			collabReceive(t, f.h.WorkStatusResults())
			if !terminalPolicy {
				if f.h.Snapshot().AssignedWork[0].Status.terminal() {
					t.Fatal("rejected policy finalized work")
				}
				f.control <- CollaborationControl{CancelWorkID: "work"}
			}
			collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			f.h.mu.Lock()
			timer := f.h.liveness.timer
			workers := f.h.liveness.workers
			f.h.mu.Unlock()
			if timer != nil || workers != 0 {
				t.Fatal("terminal timer/worker survived")
			}
			for _, row := range f.h.Snapshot().WorkLiveness {
				if !row.Retired || row.PhysicalOutstanding {
					t.Fatal(row)
				}
			}
			// SDK never closes the caller-owned control input.
			f.control <- CollaborationControl{CancelWorkID: "unknown"}
		})
	}
}

func TestWorkLivenessReplacementKeepsHistoricalInstance(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) { o.WorkLiveness = livenessOptions(clock) })
	ss := f.start(t, "old", false)
	oldID := ss["a"].request.AgentID
	oldAgent := f.agents[0]
	defer runtime.KeepAlive(oldAgent)
	closed := make(chan error, 1)
	go func() { closed <- oldAgent.Close() }()
	if err := collabReceive(t, closed); err != nil {
		t.Fatal(err)
	}
	collabReceive(t, f.h.AssignedOutcomes())
	old := livenessRow(t, f.h, "old", "a")
	if !old.Retired || old.AgentID != oldID {
		t.Fatal(old)
	}
	ctx, cancel := context.WithCancel(context.Background())
	tools, err := f.h.Tools("a", CollaborationWorkOperation())
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	team, err := New(Options{Concurrency: 1, Backend: toolSessionBackend(f.sessions), Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: tools}}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	replacement, err := team.Start(ctx, "same")
	if err != nil {
		cancel()
		closed := make(chan error, 1)
		go func() { closed <- team.Close() }()
		if closeErr := collabReceive(t, closed); closeErr != nil {
			t.Error(closeErr)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { _ = team.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("replacement cleanup timed out")
		}
		runtime.KeepAlive(replacement)
	})
	if err := f.h.Attach("a", replacement); err != nil {
		t.Fatal(err)
	}
	f.input <- AssignedWork{ID: "new", Goal: "replacement work", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
	collabReceive(t, f.h.AssignedAdmissions())
	next := collabReceive(t, f.sessions)
	if next.request.AgentID == oldID || next.request.WorkID != "new" {
		t.Fatal(next.request)
	}
	livenessTick(f.h, clock, 100*time.Millisecond)
	if row := livenessRow(t, f.h, "old", "a"); row.PingsIssued != 0 || !row.Retired || row.AgentID != oldID {
		t.Fatal(row)
	}
	if row := livenessRow(t, f.h, "new", "a"); row.PingsIssued != 1 || row.AgentID == oldID {
		t.Fatal(row)
	}
	runtime.KeepAlive(replacement)
}
