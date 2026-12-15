package agents

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func awaitLimitCoreDeadline(t *testing.T, h *Collaboration, deadline time.Time) {
	t.Helper()
	collabEventually(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.limitTimer != nil && h.limitTimerDeadline.Equal(deadline) && len(h.wake) == 0
	})
}

// A participant tool admits this policy while the native task stays active.
// There is no host-input receive, native settlement, W4 update or later wake to
// hide the need to rearm the already sleeping core loop.
func TestExecutionLimitsParticipantPolicyWakesDeadline(t *testing.T) {
	t.Parallel()

	for _, disabled := range []bool{false, true} {
		for _, bound := range []string{"policy", "coordination", "work"} {
			t.Run(fmt.Sprintf("disabled-%v/%s", disabled, bound), func(t *testing.T) {
				t.Parallel()

				clock := manualClockForTest(t, manualClockTestTime)
				entered := make(chan context.Context, 1)
				expired := make(chan struct{}, 1)
				release := make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				f := newAssignedFixture(t, false, 1, func(ctx context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					entered <- ctx
					<-ctx.Done()
					expired <- struct{}{}
					<-release
					return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
				}, func(o *CollaborationOptions) {
					o.Limits = &CollaborationLimits{Clock: clock, CoordinationTimeout: 3 * time.Second}
					o.AssignedWork.PolicyTimeout = 3 * time.Second
					if disabled {
						o.WorkLiveness = &WorkLivenessOptions{Disabled: true}
					}
					switch bound {
					case "policy":
						o.AssignedWork.PolicyTimeout = time.Second
					case "coordination":
						o.Limits.CoordinationTimeout = time.Second
					case "work":
						o.WorkTimeout = time.Second
					}
				})
				t.Cleanup(unblock)
				f.input <- AssignedWork{ID: "quiet", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
				if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
					t.Fatal(a)
				}
				source := collabReceive(t, f.sessions)
				original := f.h.Snapshot().AssignedWork[0].Deadline
				awaitLimitCoreDeadline(t, f.h, original)
				if _, err := assignedReport(t, source, "completion", "quiet"); err != nil {
					t.Fatal(err)
				}
				policy := collabReceive(t, entered)
				if err := clock.Advance(time.Second); err != nil {
					t.Fatal(err)
				}
				select {
				case <-expired:
				case <-time.After(2 * time.Second):
					t.Fatal("quiet participant policy missed original deadline")
				}
				if policy.Err() == nil {
					t.Fatal("policy still live")
				}
				f.h.mu.Lock()
				workers := f.h.assigned.workers
				f.h.mu.Unlock()
				if workers != 1 {
					t.Fatal("deadline released occupied worker", workers)
				}
				if bound != "work" && source.ctx.Err() != nil {
					t.Fatal("policy timeout cancelled native task", source.ctx.Err())
				}
				if f.h.Snapshot().AssignedWork[0].Status == WorkCompleted {
					t.Fatal("timeout committed completion")
				}
				unblock()
				result := collabReceive(t, f.h.WorkStatusResults())
				if result.State != "rejected" || !errors.Is(result.Err, context.DeadlineExceeded) {
					t.Fatal(result)
				}
				if bound != "work" {
					f.control <- CollaborationControl{CancelWorkID: "quiet"}
				}
				collabDone(t, source.ctx.Done())
				out := collabReceive(t, f.h.AssignedOutcomes())
				if out.Work.Status != WorkCancelled || !out.Work.Settled || len(f.team.Ledger().Entries()) != 1 {
					t.Fatal(out)
				}
			})
		}
	}
}

func TestExecutionLimitsPolicyDeadlineErrorCategory(t *testing.T) {
	t.Parallel()

	for _, domain := range []string{"manual", "real", "legacy"} {
		for _, mode := range []string{"deadline", "wrapped", "host-error", "parent-first"} {
			t.Run(domain+"/"+mode, func(t *testing.T) {
				t.Parallel()

				clock := manualClockForTest(t, manualClockTestTime)
				entered := make(chan context.Context, 1)
				rawErrors := make(chan error, 1)
				release := make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				parent, cancelParent := context.WithCancel(context.Background())
				defer cancelParent()
				timeout := 40 * time.Millisecond
				if domain == "manual" {
					timeout = time.Second
				}
				f := newAssignedFixture(t, false, 1, func(ctx context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					entered <- ctx
					<-ctx.Done()
					err := ctx.Err()
					if mode == "wrapped" {
						err = fmt.Errorf("cooperative policy: %w", err)
					}
					if mode == "host-error" {
						err = errors.New("host policy evidence")
					}
					rawErrors <- err
					<-release
					return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, err
				}, func(o *CollaborationOptions) {
					o.AssignedWork.PolicyTimeout = timeout
					if domain != "legacy" {
						o.Limits = &CollaborationLimits{CoordinationTimeout: timeout}
						if domain == "manual" {
							o.Limits.Clock = clock
						}
					}
				})
				t.Cleanup(unblock)
				f.input <- AssignedWork{ID: "category", Goal: "goal", Context: parent, Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
				if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
					t.Fatal(a)
				}
				source := collabReceive(t, f.sessions)
				before := f.h.Snapshot().AssignedWork[0]
				// The host-input path itself wakes the loop: DI1 must be distinguished from
				// the missing participant wake, even in the old-behavior negative control.
				f.proposals <- WorkStatusProposal{WorkID: "category", Key: "host", Kind: "completion", Content: "claim", Revision: before.Revision}
				policy := collabReceive(t, entered)
				if domain == "manual" {
					awaitLimitCoreDeadline(t, f.h, clock.Now().Add(timeout))
				}
				if mode == "parent-first" {
					cancelParent()
				} else if domain == "manual" {
					if err := clock.Advance(timeout); err != nil {
						t.Fatal(err)
					}
				}
				raw := collabReceive(t, rawErrors)
				collabDone(t, policy.Done())
				if domain == "manual" && mode == "parent-first" {
					// Completing SDK expiry after the parent won cannot change its cause.
					if err := clock.Advance(timeout); err != nil {
						t.Fatal(err)
					}
				}
				f.h.mu.Lock()
				workers := f.h.assigned.workers
				f.h.mu.Unlock()
				if workers != 1 {
					t.Fatal("callback released before actual return", workers)
				}
				unblock()
				result := collabReceive(t, f.h.WorkStatusResults())
				if result.State != "rejected" || !errors.Is(result.Err, raw) {
					t.Fatal("lost raw policy error", result)
				}
				switch mode {
				case "parent-first":
					if !errors.Is(result.Err, context.Canceled) || errors.Is(result.Err, context.DeadlineExceeded) {
						t.Fatal("parent cancellation changed category", result)
					}
				case "host-error":
					if errors.Is(result.Err, context.DeadlineExceeded) {
						t.Fatal("arbitrary host error changed category", result)
					}
				default:
					if !errors.Is(result.Err, context.DeadlineExceeded) {
						t.Fatal("policy deadline lost category", result)
					}
				}
				if f.h.Snapshot().AssignedWork[0].Status == WorkCompleted {
					t.Fatal("rejected callback committed completion")
				}
				if mode != "parent-first" {
					f.control <- CollaborationControl{CancelWorkID: "category"}
				}
				collabDone(t, source.ctx.Done())
				out := collabReceive(t, f.h.AssignedOutcomes())
				if !out.Work.Settled || len(f.team.Ledger().Entries()) != 1 {
					t.Fatal(out)
				}
			})
		}
	}
}

// Capture the old expression's duration before Advance. Registration deliberately
// follows completed Advance, with no intervening notification or lifecycle work.
// The production absolute registration must not use that stale observation.
func TestManualCollaborationClockAbsoluteRegistrationAfterAdvance(t *testing.T) {
	t.Parallel()

	for _, initial := range []time.Time{manualClockTestTime, time.Date(9999, 12, 31, 23, 59, 0, 0, time.UTC)} {
		clock := manualClockForTest(t, initial)
		deadline := initial.Add(60*time.Second - time.Nanosecond)
		observedDuration := deadline.Sub(clock.Now())
		signals, err := clock.advance(observedDuration)
		if err != nil {
			t.Fatal(err)
		}
		if len(signals) != 0 {
			t.Fatal("unrelated timer supplied a wake")
		}
		timer := clock.state.newTimerAt(deadline)
		manualClockTick(t, timer, deadline)
		if timer.Stop() || manualClockActiveTimers(clock) != 0 {
			t.Fatal("due registration retained active timer")
		}
	}
	// Registration-first and Stop keep the original deadline too.
	clock := manualClockForTest(t, manualClockTestTime)
	deadline := clock.Now().Add(time.Second)
	timer := clock.state.newTimerAt(deadline)
	if !timer.Stop() {
		t.Fatal("future absolute timer not active")
	}
	if err := clock.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	manualClockNoTick(t, timer)
}

func TestExecutionLimitsCoreRearmsOriginalAbsoluteDeadline(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	entered := make(chan context.Context, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	f := newAssignedFixture(t, false, 1, func(ctx context.Context, _ WorkReport, _ AssignedWorkSnapshot) (WorkStatusDecision, error) {
		entered <- ctx
		<-release
		return WorkStatusDecision{}, ctx.Err()
	}, func(o *CollaborationOptions) {
		o.Limits = &CollaborationLimits{Clock: clock, CoordinationTimeout: time.Second}
	})
	t.Cleanup(unblock)
	f.input <- AssignedWork{ID: "rearm", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	source := collabReceive(t, f.sessions)
	original := f.h.Snapshot().AssignedWork[0].Deadline
	if _, err := assignedReport(t, source, "progress", "rearm"); err != nil {
		t.Fatal(err)
	}
	policy := collabReceive(t, entered)
	awaitLimitCoreDeadline(t, f.h, clock.Now().Add(time.Second))
	if err := clock.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	collabDone(t, policy.Done())
	// The expired policy remains physically occupied. Its consumed timer cannot
	// supply another notification; the core must rearm the original work lifetime.
	awaitLimitCoreDeadline(t, f.h, original)
	if source.ctx.Err() != nil {
		t.Fatal("source already settled")
	}
	if err := clock.Advance(original.Sub(clock.Now())); err != nil {
		t.Fatal(err)
	}
	collabDone(t, source.ctx.Done())
	unblock()
	result := collabReceive(t, f.h.WorkStatusResults())
	if !errors.Is(result.Err, context.DeadlineExceeded) {
		t.Fatal(result)
	}
	out := collabReceive(t, f.h.AssignedOutcomes())
	if out.Work.Status != WorkCancelled || !errors.Is(out.Work.Err, ErrCollaborationLimit) || len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(out)
	}
}

func TestManualCollaborationClockAbsoluteRegistrationConcurrentAdvance(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	var workers sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for n := 0; n < 100; n++ {
				timer := clock.state.newTimerAt(clock.Now().Add(time.Nanosecond))
				timer.Stop()
			}
		}()
	}
	workers.Add(1)
	failures := make(chan error, 1)
	go func() {
		defer workers.Done()
		for n := 0; n < 1000; n++ {
			if err := clock.Advance(time.Nanosecond); err != nil {
				failures <- err
				return
			}
		}
	}()
	done := make(chan struct{})
	go func() { workers.Wait(); close(done) }()
	manualClockWait(t, done)
	select {
	case err := <-failures:
		t.Fatal(err)
	default:
	}
	if err := clock.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	if manualClockActiveTimers(clock) != 0 {
		t.Fatal("absolute timer registrations retained")
	}
}
