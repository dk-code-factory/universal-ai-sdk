package agents

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// submitOwned resolves this private value outside SDK locks, after the real
// request/context/financial preflight. The wrapper changes no context value,
// deadline, error or cancellation; it supplies only a deterministic test barrier.
type limitSubmissionValueBarrier struct {
	context.Context
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *limitSubmissionValueBarrier) Value(key any) any {
	if _, ok := key.(nativeIntentGuardKey); ok {
		b.once.Do(func() { close(b.entered); <-b.release })
	}
	return b.Context.Value(key)
}

func TestExecutionLimitsAssignmentParentErrorAfterPreflight(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"deadline", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			clock := manualClockForTest(t, manualClockTestTime)
			legacy := make(chan Work, 1)
			f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
				o.Limits = &CollaborationLimits{Clock: clock}
				o.Work = legacy
			})
			// The real initial native task occupies this participant's actual intent
			// queue, allowing the second request to be inspected before dispatch.
			legacy <- Work{ID: "occupier", Goal: "hold queue", Assignee: "a"}
			if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
				t.Fatal(a)
			}
			first := collabReceive(t, f.sessions)
			var parent context.Context
			var cancel context.CancelFunc
			if mode == "deadline" {
				parent, cancel = context.WithDeadline(context.Background(), time.Now().Add(2*time.Second))
			} else {
				parent, cancel = context.WithCancel(context.Background())
			}
			defer cancel()
			f.input <- AssignedWork{ID: "parent-race", Goal: "goal", Context: parent, Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
			if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
				t.Fatal(a)
			}
			var request *collaborationIntentRequest
			collabEventually(t, func() bool {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				w := f.h.byID["parent-race"]
				if w.assigned.assignments[0].initial == nil {
					return false
				}
				request = w.assigned.assignments[0].initial
				return w.delivery.Announcements[0].State == "ready"
			})
			barrier := &limitSubmissionValueBarrier{entered: make(chan struct{}), release: make(chan struct{})}
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(barrier.release) }) }
			// Register after the fixture cleanup so a Fatal releases submission before
			// owner shutdown. Controller unlocking below has the same cleanup ordering.
			t.Cleanup(unblock)
			f.h.mu.Lock()
			barrier.Context = request.context
			request.context = barrier
			f.h.mu.Unlock()
			finishPeerSession(first)
			collabDone(t, barrier.entered)
			// Reaching Value proves submitNativeIntent finished its real financial and
			// context preflight. It has not acquired the controller or consumed a permit.
			if parent.Err() != nil {
				t.Fatal("parent expired before post-preflight barrier", parent.Err())
			}
			controller := request.intent.lease.agent.c
			controller.mu.Lock()
			locked := true
			unlock := func() {
				if locked {
					locked = false
					controller.mu.Unlock()
				}
			}
			t.Cleanup(unlock)
			unblock()
			if mode == "cancel" {
				cancel()
			}
			collabDone(t, parent.Done())
			// A parent's Done can close before cancellation reaches its children.
			// The acceptance guard observes this execution context's Done channel.
			collabDone(t, request.context.Done())
			if !clock.Now().Equal(manualClockTestTime) {
				t.Fatal("manual clock advanced")
			}
			// The broad public snapshot also reads controller revisions. Inspect only
			// the copied limits owner while deliberately holding controller.mu.
			f.h.mu.Lock()
			limits := f.h.limits.snapshotLocked()
			f.h.mu.Unlock()
			var before WorkExecutionLimitState
			for _, row := range limits.Work {
				if row.WorkID == "parent-race" {
					before = row
				}
			}
			if !clock.Now().Before(before.Deadline) || before.Accepted != 0 || before.Reserved != 1 || before.InFlight != 1 || len(before.Attempts) != 1 || before.Attempts[0].TaskID != "" {
				t.Fatal("blocked rejection released or accepted its physical request", before)
			}
			if len(f.team.Ledger().Entries()) != 1 {
				t.Fatal("blocked request invented accounting")
			}
			unlock()
			outcome := collabReceive(t, f.h.AssignedOutcomes())
			if outcome.Work.WorkID != "parent-race" || !outcome.Work.Settled || len(outcome.Work.Assignments) != 1 {
				t.Fatal(outcome)
			}
			assignment := outcome.Work.Assignments[0]
			if assignment.Outcome == nil {
				t.Fatal("missing individual assignment outcome")
			}
			want := error(context.DeadlineExceeded)
			if mode == "cancel" {
				want = context.Canceled
			}
			if !errors.Is(assignment.Outcome.Err, want) {
				t.Fatal("individual assignment lost parent category", assignment.Outcome.Err)
			}
			if !errors.Is(assignment.Outcome.Err, context.Canceled) {
				t.Fatal("lost original guard cancellation", assignment.Outcome.Err)
			}
			if mode == "cancel" && errors.Is(assignment.Outcome.Err, context.DeadlineExceeded) {
				t.Fatal("explicit cancellation became deadline", assignment.Outcome.Err)
			}
			if assignment.TaskID != "" || assignment.Outcome.Result.TaskID != "" {
				t.Fatal("rejected assignment acquired task identity", assignment)
			}
			snapshot := f.h.Snapshot()
			row := snapshot.AssignedWork[0].Assignments[0]
			if row.Outcome == nil || !errors.Is(row.Outcome.Err, want) {
				t.Fatal("copied individual outcome lost category", row)
			}
			var announcement WorkAnnouncement
			for _, w := range snapshot.Delivery.Work {
				if w.WorkID == "parent-race" {
					announcement = w.Announcements[0]
				}
			}
			if announcement.State != "rejected" || announcement.Accepted || announcement.TaskID != "" || !errors.Is(announcement.Err, want) {
				t.Fatal("announcement lost rejected parent cause", announcement)
			}
			state := limitStateFor(t, f.h, "parent-race")
			if state.Accepted != 0 || state.Reserved != 0 || state.InFlight != 0 || state.Attempts[0].State != "rejected" || state.Attempts[0].TaskID != "" {
				t.Fatal(state)
			}
			if snapshot.Limits.Accepted != 1 || snapshot.Limits.InFlight != 0 || len(f.team.Ledger().Entries()) != 1 {
				t.Fatal("rejection fabricated native accounting", snapshot.Limits)
			}
			select {
			case extra := <-f.sessions:
				t.Fatal("rejected assignment reached backend", extra.request)
			default:
			}
		})
	}
}

func TestExecutionLimitsAssignmentParentExpiredBeforeAdmission(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) { o.Limits = &CollaborationLimits{Clock: clock} })
	parent, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	collabDone(t, parent.Done())
	f.input <- AssignedWork{ID: "already-expired", Goal: "goal", Context: parent, Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
	admission := collabReceive(t, f.h.AssignedAdmissions())
	if admission.Admitted || !errors.Is(admission.Err, context.DeadlineExceeded) {
		t.Fatal(admission)
	}
	if len(f.h.Snapshot().AssignedWork) != 0 || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("expired admission fabricated work")
	}
	select {
	case request := <-f.sessions:
		t.Fatal("expired admission reached backend", request.request)
	default:
	}
}
