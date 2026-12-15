package agents

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

// Exercise the final authority check with a successful host policy, rather than
// a rejecting callback or a direct private terminal-state transition.
func TestExecutionLimitsAssignedPolicyUsesCanonicalClock(t *testing.T) {
	t.Parallel()

	for _, domain := range []string{"manual", "real", "legacy"} {
		for _, status := range []WorkStatus{WorkInProgress, WorkCompleted} {
			t.Run(domain+"/"+string(status), func(t *testing.T) {
				t.Parallel()

				clock := manualClockForTest(t, time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC))
				f := newAssignedFixture(t, false, 1, func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					return WorkStatusDecision{Revision: s.Revision, Status: status}, nil
				}, func(o *CollaborationOptions) {
					if domain != "legacy" {
						o.Limits = &CollaborationLimits{}
						if domain == "manual" {
							o.Limits.Clock = clock
						}
					}
				})
				f.input <- AssignedWork{ID: "timely-policy", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
				if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
					t.Fatal(a)
				}
				source := collabReceive(t, f.sessions)
				before := f.h.Snapshot().AssignedWork[0]
				if domain == "manual" && !before.Deadline.After(clock.Now()) {
					t.Fatal(before)
				}
				f.proposals <- WorkStatusProposal{WorkID: "timely-policy", Key: "host", Kind: "completion", Content: "reviewed", Revision: before.Revision}
				result := collabReceive(t, f.h.WorkStatusResults())
				if result.Err != nil || result.State != "committed" || result.Decision.Status != status {
					t.Fatal("timely host policy rejected", result)
				}
				after := f.h.Snapshot().AssignedWork[0]
				if after.Status != status || after.Revision <= before.Revision || !after.Deadline.Equal(before.Deadline) {
					t.Fatal(after)
				}
				finishPeerSession(source)
				if status == WorkInProgress {
					f.control <- CollaborationControl{CancelWorkID: "timely-policy"}
				}
				out := collabReceive(t, f.h.AssignedOutcomes())
				if !out.Work.Settled || len(f.team.Ledger().Entries()) != 1 {
					t.Fatal(out)
				}
				runtime.KeepAlive(f.agents)
			})
		}
	}
	t.Run("manual-expired-policy", func(t *testing.T) {
		t.Parallel()

		clock := manualClockForTest(t, time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC))
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		defer unblock()
		f := newAssignedFixture(t, false, 1, func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
			entered <- struct{}{}
			<-release
			return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
		}, func(o *CollaborationOptions) { o.Limits = &CollaborationLimits{Clock: clock} })
		t.Cleanup(unblock)
		f.input <- AssignedWork{ID: "expired-policy", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}}}
		if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
			t.Fatal(a)
		}
		source := collabReceive(t, f.sessions)
		before := f.h.Snapshot().AssignedWork[0]
		f.proposals <- WorkStatusProposal{WorkID: "expired-policy", Key: "host", Kind: "completion", Content: "late", Revision: before.Revision}
		collabReceive(t, entered)
		if err := clock.Advance(before.Deadline.Sub(clock.Now())); err != nil {
			t.Fatal(err)
		}
		collabDone(t, source.ctx.Done())
		unblock()
		result := collabReceive(t, f.h.WorkStatusResults())
		if result.Err == nil || result.State != "rejected" {
			t.Fatal(result)
		}
		out := collabReceive(t, f.h.AssignedOutcomes())
		if out.Work.Status != WorkCancelled || !errors.Is(out.Work.Err, ErrCollaborationLimit) || len(f.team.Ledger().Entries()) != 1 {
			t.Fatal(out)
		}
	})
}

// A real timer is an explicit observation barrier for the old wall timeout.
// The SDK clock remains stationary throughout; this does not extend any bound.
func observePastPeerWallTimeout(t *testing.T, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(3 * timeout)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-time.After(time.Second):
		t.Fatal("real-time observation barrier did not fire")
	}
}

func TestExecutionLimitsOriginalPeerRootUsesCanonicalClock(t *testing.T) {
	t.Parallel()

	const peerTimeout = 40 * time.Millisecond
	for _, mode := range []string{"peer", "coordinator"} {
		for _, action := range []string{"timely", "sdk-expiry", "parent-cancel"} {
			t.Run(mode+"/"+action, func(t *testing.T) {
				t.Parallel()

				clock := manualClockForTest(t, time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC))
				sessions := make(chan collaborationToolSession, 4)
				decisions := make(chan PeerDecision, 4)
				coordDecisions := make(chan CoordinatorDecision, 4)
				f := newExecutionLimitFixture(t, toolSessionBackend(sessions), func(o *CollaborationOptions, _ *Options) {
					o.Limits.Clock = clock
					o.Peers = &PeerOptions{Timeout: peerTimeout, Decisions: decisions}
					if mode == "coordinator" {
						o.Peers.Decisions = nil
						o.Coordinator = &CoordinatorOptions{Timeout: time.Second, Decisions: coordDecisions}
					}
				}, false)
				parent, cancel := context.WithCancel(context.Background())
				defer cancel()
				f.work <- Work{ID: "original-root", Goal: "source", Assignee: "worker", Context: parent}
				if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
					t.Fatal(a)
				}
				source := collabReceive(t, sessions)
				peerPropose(t, source, "root", "worker")
				var proposal PeerProposal
				var request CoordinatorRequest
				if mode == "peer" {
					proposal = collabReceive(t, f.h.PeerProposals())
				} else {
					request = collabReceive(t, f.h.CoordinatorRequests())
					proposal = request.Proposal
				}
				f.h.mu.Lock()
				route := f.h.peers.byID[proposal.ProposalID]
				f.h.mu.Unlock()
				originalSDKTime := clock.Now()
				observePastPeerWallTimeout(t, peerTimeout)
				if !clock.Now().Equal(originalSDKTime) || route.context.Err() != nil {
					t.Fatal("paused SDK root acquired a wall timeout", route.context.Err())
				}
				finishPeerSession(source)
				collabReceive(t, f.h.Outcomes())
				switch action {
				case "sdk-expiry":
					if err := clock.Advance(proposal.Deadline.Sub(clock.Now())); err != nil {
						t.Fatal(err)
					}
					collabDone(t, route.context.Done())
				case "parent-cancel":
					cancel()
					collabDone(t, route.context.Done())
				}
				if mode == "peer" {
					decision := peerDecisionFor(proposal, "decision", "reject")
					decision.Recipients = nil
					decisions <- decision
					collabEventually(t, func() bool { return len(f.h.Snapshot().Peers.Decisions) == 1 })
					result := f.h.Snapshot().Peers.Decisions[0]
					if result.Applied != (action == "timely") {
						t.Fatal(result)
					}
				} else {
					decision := coordinatorDecisionFor(request, "decision", "reject")
					coordDecisions <- decision
					result := coordinatorResultFor(t, f.h, decision.ID)
					if result.Applied != (action == "timely") {
						t.Fatal(result)
					}
				}
				row := peerRouteSnapshot(t, f.h, proposal.ProposalID, false)
				if !row.Proposal.Deadline.Equal(proposal.Deadline) || row.State == "approved" {
					t.Fatal(row)
				}
				if len(f.team.Ledger().Entries()) != 1 {
					t.Fatal("decision created native accounting", f.team.Ledger().Entries())
				}
			})
		}
	}
	for _, limits := range []bool{false, true} {
		t.Run(fmt.Sprintf("real-clock/%v", limits), func(t *testing.T) {
			t.Parallel()

			sessions := make(chan collaborationToolSession, 2)
			f := newExecutionLimitFixture(t, toolSessionBackend(sessions), func(o *CollaborationOptions, _ *Options) {
				if !limits {
					o.Limits = nil
				}
				o.Peers = &PeerOptions{Timeout: peerTimeout}
			}, false)
			if a := f.admit(t, "real-root"); !a.Admitted {
				t.Fatal(a)
			}
			source := collabReceive(t, sessions)
			peerPropose(t, source, "root", "worker")
			p := collabReceive(t, f.h.PeerProposals())
			f.h.mu.Lock()
			route := f.h.peers.byID[p.ProposalID]
			f.h.mu.Unlock()
			collabDone(t, route.context.Done())
			collabEventually(t, func() bool {
				row := peerRouteSnapshot(t, f.h, p.ProposalID, false)
				return row.State == "cancelled" || row.State == "expired"
			})
			row := peerRouteSnapshot(t, f.h, p.ProposalID, false)
			if row.State != "cancelled" && row.State != "expired" {
				t.Fatal(row)
			}
		})
	}
}

func TestExecutionLimitsSupervisorOriginalRootPausedClock(t *testing.T) {
	t.Parallel()

	const peerTimeout = 40 * time.Millisecond
	for _, expire := range []bool{false, true} {
		t.Run(fmt.Sprint(expire), func(t *testing.T) {
			t.Parallel()

			clock := manualClockForTest(t, time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC))
			f := newSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) {
				o.Limits = &CollaborationLimits{Clock: clock}
				o.Peers.Timeout = peerTimeout
			})
			source := f.start(t, "paused-supervisor")
			peerPropose(t, source, "root", "b")
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			observePastPeerWallTimeout(t, peerTimeout)
			if call.ctx.Err() != nil {
				t.Fatal("supervisor root expired in wall time", call.ctx.Err())
			}
			if expire {
				if err := clock.Advance(call.request.Request.RootDeadline.Sub(clock.Now())); err != nil {
					t.Fatal(err)
				}
				collabDone(t, call.ctx.Done())
			} else {
				supervisorSend(call, supervisorReplyFor(call, "reject"))
			}
			result := collabReceive(t, f.h.SupervisorResults())
			if expire {
				if result.Err == nil || result.Decision != nil && result.Decision.Applied {
					t.Fatal(result)
				}
			} else if result.Err != nil || result.Decision == nil || !result.Decision.Applied {
				t.Fatal(result)
			}
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 2 && s.Limits.InFlight == 0 })
			if len(f.team.Ledger().Entries()) != 2 {
				t.Fatal(f.team.Ledger().Entries())
			}
		})
	}
}

// This legitimate host error callback occurs in execute's outside-lock
// participant classification, after preliminary completed/failed classification.
// It does not fabricate task results, limit state or terminal publication.
type limitPublicationBarrierError struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (*limitPublicationBarrierError) Error() string { return "genuine backend failure" }
func (e *limitPublicationBarrierError) Is(target error) bool {
	if target == ErrParticipantPolicy {
		e.once.Do(func() { close(e.entered); <-e.release })
	}
	return false
}
func TestExecutionLimitsLateExpiryPublishesOneTerminalState(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC))
	host := &limitPublicationBarrierError{entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	unblock := func() { once.Do(func() { close(host.release) }) }
	defer unblock()
	f := newExecutionLimitFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		return Response{Text: "genuine partial", Accounting: testAccounting()}, host
	}), func(o *CollaborationOptions, _ *Options) { o.Limits.Clock = clock; o.Limits.WorkTimeout = time.Second }, false)
	t.Cleanup(unblock)
	if a := f.admit(t, "late-limit"); !a.Admitted {
		t.Fatal(a)
	}
	collabDone(t, host.entered)
	// Actual accounting has settled, while the first terminal publication is held.
	if len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(f.team.Ledger().Entries())
	}
	if err := clock.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	observed := make(chan CollaborationSnapshot, 1)
	go func() {
		end := time.Now().Add(2 * time.Second)
		for {
			s := f.h.Snapshot()
			if s.Limits.Work[0].Exhaustion != nil || time.Now().After(end) {
				observed <- s
				return
			}
			runtime.Gosched()
		}
	}()
	var snapshot CollaborationSnapshot
	select {
	case snapshot = <-observed:
	case <-time.After(3 * time.Second):
		unblock()
		select {
		case <-observed:
		case <-time.After(3 * time.Second):
			t.Error("snapshot observer did not drain")
		}
		t.Fatal("expiry producer could not run while host error classification waited")
	}
	if snapshot.Work[0].Outcome != nil || snapshot.Limits.Work[0].Exhaustion == nil {
		t.Fatal(snapshot)
	}
	unblock()
	out := collabReceive(t, f.h.Outcomes())
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 && s.Delivery.Work[0].Settled })
	row := f.h.Snapshot().Work[0]
	if out.State != "cancelled" || row.State != out.State || row.Outcome == nil || row.Outcome.State != out.State || !errors.Is(out.Outcome.Err, ErrCollaborationLimit) || !errors.Is(row.Outcome.Outcome.Err, ErrCollaborationLimit) || !errors.Is(out.Outcome.Err, host) || out.Outcome.Result.Text != "genuine partial" {
		t.Fatal("conflicting first terminal publication", row, out)
	}
	if len(f.team.Ledger().Entries()) != 1 || f.h.Snapshot().Limits.Accepted != 1 {
		t.Fatal("duplicate settlement", f.h.Snapshot())
	}
	select {
	case extra := <-f.h.Outcomes():
		t.Fatal("duplicate terminal outcome", extra)
	default:
	}
}
