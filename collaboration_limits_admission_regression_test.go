package agents

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Only the existing Deadline observation is paused. The real context supplies
// all time/cancellation/error/value behavior unchanged. Work first calls Deadline
// during reservation; AssignedWork first reads its provisional row deadline and
// calls it again during reservation. Neither has published an admitted lifetime.
type limitAdmissionDeadlineBarrier struct {
	context.Context
	target           int32
	calls            atomic.Int32
	entered, release chan struct{}
}

func (b *limitAdmissionDeadlineBarrier) Deadline() (time.Time, bool) {
	deadline, ok := b.Context.Deadline()
	if b.calls.Add(1) == b.target {
		close(b.entered)
		<-b.release
	}
	return deadline, ok
}

func assertEmptyLimitAdmission(t *testing.T, f *assignedFixture) {
	t.Helper()
	s := f.h.Snapshot()
	if len(s.Work) != 0 || len(s.AssignedWork) != 0 || len(s.Delivery.Work) != 0 || s.Delivery.Active != 0 || s.Delivery.Pending != 0 || s.Delivery.OutstandingIntents != 0 || s.Delivery.IntentBytes != 0 || s.Limits == nil || len(s.Limits.Work) != 0 || s.Limits.ClaimRecords != 0 || s.Limits.Accepted != 0 || s.Limits.Reserved != 0 || s.Limits.InFlight != 0 || s.Limits.Exhaustion != nil {
		t.Fatal("rejected admission retained lifetime or capacity", s)
	}
	if len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("rejected admission charged accounting")
	}
	select {
	case r := <-f.sessions:
		t.Fatal("rejected admission invoked backend", r.request)
	default:
	}
	select {
	case r := <-f.h.Outcomes():
		t.Fatal("rejected admission invented work outcome", r)
	default:
	}
	select {
	case r := <-f.h.AssignedOutcomes():
		t.Fatal("rejected admission invented assigned outcome", r)
	default:
	}
}

func TestExecutionLimitsParentExpiresDuringAdmission(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"work", "assigned"} {
		for _, mode := range []string{"deadline", "cancel-first", "cancel-no-deadline"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				t.Parallel()
				clock := manualClockForTest(t, manualClockTestTime)
				legacy := make(chan Work, 1)
				f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
					o.Limits = &CollaborationLimits{Clock: clock}
					o.Work = legacy
					o.Peers = &PeerOptions{}
				})
				// A real base deadline permits proof that explicit cancellation wins even
				// when the previously captured remaining duration becomes nonpositive.
				var deadlineContext context.Context
				var cancelDeadline context.CancelFunc
				if mode == "cancel-no-deadline" {
					deadlineContext, cancelDeadline = context.WithCancel(context.Background())
				} else {
					deadlineContext, cancelDeadline = context.WithDeadline(context.Background(), time.Now().Add(time.Second))
				}
				defer cancelDeadline()
				parent, cancelParent := context.WithCancel(deadlineContext)
				defer cancelParent()
				barrier := &limitAdmissionDeadlineBarrier{Context: parent, target: 1, entered: make(chan struct{}), release: make(chan struct{})}
				if kind == "assigned" {
					barrier.target = 2
				}
				var once sync.Once
				unblock := func() { once.Do(func() { close(barrier.release) }) }
				t.Cleanup(unblock)
				if kind == "work" {
					legacy <- Work{ID: "middle", Goal: "goal", Assignee: "a", Context: barrier}
				} else {
					f.input <- AssignedWork{ID: "middle", Goal: "goal", Context: barrier, Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
				}
				collabDone(t, barrier.entered)
				if parent.Err() != nil {
					t.Fatal("parent expired before reservation observation", parent.Err())
				}
				if mode != "deadline" {
					cancelParent()
					collabDone(t, parent.Done())
				}
				if mode != "cancel-no-deadline" {
					collabDone(t, deadlineContext.Done())
				}
				if !clock.Now().Equal(manualClockTestTime) {
					t.Fatal("manual clock advanced")
				}
				// No snapshot is taken while the existing admission call holds h.mu.
				unblock()
				want := error(context.DeadlineExceeded)
				if mode != "deadline" {
					want = context.Canceled
				}
				var err error
				var admitted bool
				var workID, collaborationID string
				if kind == "work" {
					r := collabReceive(t, f.h.Admissions())
					err, admitted, workID, collaborationID = r.Err, r.Admitted, r.WorkID, r.CollaborationID
				} else {
					r := collabReceive(t, f.h.AssignedAdmissions())
					err, admitted, workID, collaborationID = r.Err, r.Admitted, r.WorkID, r.CollaborationID
				}
				if admitted || workID != "middle" || collaborationID != f.h.id || !errors.Is(err, want) {
					t.Fatal("middle admission lost parent category", admitted, workID, err)
				}
				if mode != "deadline" && errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("first cancellation changed category", err)
				}
				if errors.Is(err, ErrCollaborationLimit) {
					t.Fatal("real parent expiry became SDK exhaustion", err)
				}
				assertEmptyLimitAdmission(t, f)
			})
		}
	}
}

func TestExecutionLimitsAdmissionParentAndConfigurationControls(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"work", "assigned"} {
		for _, mode := range []string{"live", "earlier-expired", "invalid-timeout", "calendar-overflow"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				t.Parallel()

				initial := manualClockTestTime
				if mode == "calendar-overflow" {
					initial = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
				}
				clock := manualClockForTest(t, initial)
				legacy := make(chan Work, 1)
				f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) { o.Limits = &CollaborationLimits{Clock: clock}; o.Work = legacy })
				deadline := time.Now().Add(time.Hour)
				if mode == "earlier-expired" || mode == "invalid-timeout" {
					deadline = time.Now().Add(-time.Second)
				}
				if mode == "live" {
					deadline = time.Now().Add(2 * time.Second)
				}
				parent, cancel := context.WithDeadline(context.Background(), deadline)
				defer cancel()
				limits := WorkLimits{}
				if mode == "invalid-timeout" {
					limits.Timeout = -1
				}
				before := time.Now()
				if kind == "work" {
					legacy <- Work{ID: "control", Goal: "goal", Assignee: "a", Context: parent, Limits: limits}
				} else {
					f.input <- AssignedWork{ID: "control", Goal: "goal", Context: parent, Limits: limits, Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
				}
				var admitted bool
				var err error
				if kind == "work" {
					r := collabReceive(t, f.h.Admissions())
					admitted, err = r.Admitted, r.Err
				} else {
					r := collabReceive(t, f.h.AssignedAdmissions())
					admitted, err = r.Admitted, r.Err
				}
				after := time.Now()
				if mode != "live" {
					if admitted || err == nil {
						t.Fatal(admitted, err)
					}
					if errors.Is(err, context.DeadlineExceeded) != (mode == "earlier-expired") {
						t.Fatal("invalid configuration or earlier expiry misclassified", mode, err)
					}
					if errors.Is(err, context.Canceled) || errors.Is(err, ErrCollaborationLimit) {
						t.Fatal("configuration diagnostic reclassified", err)
					}
					assertEmptyLimitAdmission(t, f)
					return
				}
				if !admitted || err != nil {
					t.Fatal(admitted, err)
				}
				source := collabReceive(t, f.sessions)
				state := limitStateFor(t, f.h, "control")
				// The original real remaining lifetime is translated once into the far SDK
				// epoch, within the two real observation bounds around actual admission.
				earliest := initial.Add(deadline.Sub(after))
				latest := initial.Add(deadline.Sub(before))
				if state.Deadline.Before(earliest) || state.Deadline.After(latest) || !state.Deadline.After(initial) {
					t.Fatal("live parent translation changed original bound", state.Deadline, earliest, latest)
				}
				cancel()
				collabDone(t, source.ctx.Done())
				if kind == "work" {
					collabReceive(t, f.h.Outcomes())
				} else {
					collabReceive(t, f.h.AssignedOutcomes())
				}
				if len(f.team.Ledger().Entries()) != 1 {
					t.Fatal("live control lost actual accounting")
				}
			})
		}
	}
}
