package agents

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestReplacementRetirementPeerReceiptCapacityIsAtomic(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name            string
		capacity, works int
		sender          string
		targets         []string
		claim, reject   bool
	}{
		{"overflow", 1, 1, "a", []string{"b"}, false, true},
		{"exact", 2, 1, "a", []string{"b"}, false, false},
		{"multiwork_overflow", 3, 2, "a", []string{"b"}, false, true},
		{"multiwork_exact", 4, 2, "a", []string{"b"}, false, false},
		{"claimed_full_no_terminal", 2, 1, "a", []string{"b"}, true, false},
		{"shared_route_exact", 2, 1, "b", []string{"a", "b"}, false, false},
		{"shared_route_overflow", 1, 1, "b", []string{"a", "b"}, false, true},
		{"partial_route_full_no_terminal", 1, 1, "a", []string{"a", "b"}, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			decisions := make(chan CoordinatorDecision, 8)
			sessions := make(chan collaborationToolSession, 4)
			release := make(chan struct{})
			var once sync.Once
			f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Peers = &PeerOptions{ReceiptCapacity: test.capacity}
				o.Coordinator = &CoordinatorOptions{Decisions: decisions}
			}, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				s := collaborationToolSession{ctx, r, make(chan struct{})}
				sessions <- s
				select {
				case <-s.finish:
				case <-release:
				}
				return Response{Text: "actual old physical return", Accounting: testAccounting()}, nil
			}))
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			candidate := replacementCandidate(t, f, "b", false)
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			var originals []collaborationToolSession
			for i := 0; i < test.works; i++ {
				id := fmt.Sprint("receipt-owner-", i)
				f.input <- assignedInput(id, false)
				if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
					t.Fatal(a)
				}
				ss := map[string]collaborationToolSession{}
				for j := 0; j < 2; j++ {
					s := collabReceive(t, sessions)
					ss[s.request.Participant] = s
					originals = append(originals, s)
				}
				if i+1 == test.works {
					for routeIndex := 0; routeIndex < test.works; routeIndex++ {
						peerPropose(t, ss[test.sender], fmt.Sprint("waiting-old-recipient-", routeIndex), test.targets...)
						proposal := collabReceive(t, f.h.CoordinatorRequests())
						decisions <- coordinatorDecisionFor(proposal, fmt.Sprint("approve-peer-", routeIndex), "accept")
						if r := collabReceive(t, f.h.CoordinatorResults()); !r.Applied {
							t.Fatal(r)
						}
						collabEventually(t, func() bool {
							route := f.h.Snapshot().Peers.Routes[routeIndex]
							if len(route.Deliveries) != len(test.targets) {
								return false
							}
							for _, d := range route.Deliveries {
								if d.State != "waiting" {
									return false
								}
							}
							return true
						})
					}
					if test.claim {
						out, err := peerCall(t, ss["b"], map[string]any{"action": "receive"})
						if err != nil || len(out.Deliveries) != 1 {
							t.Fatal(out, err)
						}
					}
				}
				if i+1 < test.works {
					for _, s := range ss {
						close(s.finish)
					}
					collabEventually(t, func() bool {
						w := findOwnershipWork(t, f.h, id)
						return w.Assignments[0].Outcome != nil && w.Assignments[1].Outcome != nil
					})
				}
			}
			// Approved receipts stay buffered; only actual terminal retirements need
			// extra space. Claimed or still-partial routes produce none here.
			before := f.h.Snapshot()
			request, err := f.h.ReplacementView("b")
			if err != nil {
				t.Fatal(err)
			}
			if len(request.Assignments) != test.works {
				t.Fatal(request)
			}
			request.ID, request.Profile, request.Reason = "receipt-replacement", "prepared", "replace original recipient"
			if _, err = f.h.RequestReplacement(context.Background(), request); err != nil {
				t.Fatal(err)
			}
			approval := collabReceive(t, f.h.CoordinatorRequests())
			decisions <- coordinatorDecisionFor(approval, "replace-recipient", "replace")
			result := collabReceive(t, f.h.CoordinatorResults())
			snapshot := f.h.Snapshot()
			record := snapshot.Replacements[0]
			if test.reject {
				if result.Applied || record.Applied || record.State != "rejected" || !errors.Is(record.Err, ErrCollaborationOverflow) || !errors.Is(result.Err, ErrCollaborationOverflow) || !errors.Is(snapshot.Err, ErrCollaborationOverflow) {
					t.Fatal("overflow committed a cancelled replacement", record, result, snapshot.Err)
				}
				if len(snapshot.WorkOwnership.Fences) != 0 {
					t.Fatal(snapshot.WorkOwnership)
				}
			} else {
				if !result.Applied || !record.Applied || record.State != "committed" || record.Err != nil || snapshot.Err != nil {
					t.Fatal(record, result, snapshot.Err)
				}
				if len(snapshot.WorkOwnership.Fences) != test.works {
					t.Fatal(snapshot.WorkOwnership)
				}
			}
			expected := before.AssignedWork[0].Assignments[1].AgentID
			if !test.reject {
				expected = candidate.Status().AgentID
			}
			for i, work := range snapshot.AssignedWork {
				old := before.AssignedWork[i].Assignments[1]
				epoch, history := old.Epoch, 0
				if !test.reject {
					epoch++
					history++
				}
				if work.Assignments[1].AgentID != expected || work.Assignments[1].Epoch != epoch || len(work.History) != history {
					t.Fatal("transfer was partial", work)
				}
				if i == test.works-1 && work.Settled {
					t.Fatal("held physical owner settled", work)
				}
			}
			for _, participant := range snapshot.Participants {
				if participant.Participant == "b" && participant.AgentID != expected {
					t.Fatal("alias and assignment diverged", participant)
				}
			}
			if !test.reject && snapshot.WorkOwnership.Fences[test.works-1].PhysicalSettled {
				t.Fatal("held old native owner was forgotten")
			}
			recovered, _ := f.h.ReplacementAgent(request.ID)
			if recovered != candidate || candidate.Status().Closed || len(candidate.Results()) != 0 {
				t.Fatal("borrowed candidate recovery changed")
			}
			if !test.reject {
				for _, work := range snapshot.AssignedWork {
					f.control <- CollaborationControl{CancelWorkID: work.WorkID}
				}
				// Cancel pending peer deliveries before releasing their physical owners.
				collabEventually(t, func() bool {
					for _, work := range f.h.Snapshot().AssignedWork {
						if !work.CancellationRequested {
							return false
						}
					}
					return true
				})
			}
			once.Do(func() { close(release) })
			for i := 0; i < test.works; i++ {
				if out := collabReceive(t, f.h.AssignedOutcomes()); !out.Work.Settled {
					t.Fatal(out)
				}
			}
			entries := f.team.Ledger().Entries()
			if len(entries) != len(originals) {
				t.Fatal(entries)
			}
			for _, s := range originals {
				count := 0
				for _, e := range entries {
					if e.TaskID == s.request.TaskID {
						count++
						if e.AgentID != s.request.AgentID || e.WorkID != s.request.WorkID || e.RunID != f.team.RunID() {
							t.Fatal("old accounting owner changed", e)
						}
					}
				}
				if count != 1 {
					t.Fatal("accepted old task lost or duplicated", s.request.TaskID, entries)
				}
			}
		})
	}
}

func TestReplacementLegacyRetirementPeerReceiptCapacity(t *testing.T) {
	t.Parallel()

	for _, capacity := range []int{1, 2} {
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			t.Parallel()

			decisions := make(chan CoordinatorDecision, 4)
			sessions := make(chan collaborationToolSession, 1)
			release := make(chan struct{})
			var once sync.Once
			backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				sessions <- collaborationToolSession{ctx: ctx, request: r}
				<-release
				return Response{Text: "old legacy return", Accounting: testAccounting()}, nil
			})
			f, _ := replacementReviewLegacy(t, CollaborationOptions{Peers: &PeerOptions{ReceiptCapacity: capacity}, Coordinator: &CoordinatorOptions{Decisions: decisions}}, backend, false)
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			replacementReviewEnable(t, f)
			f.admit(t, "legacy-sender")
			native := collabReceive(t, sessions)
			// A genuine self-recipient has the same legacy WorkID and waits at
			// this native turn's inbox boundary, without assigned-work opt-in.
			peerPropose(t, native, "legacy-waiting", "a")
			q := collabReceive(t, f.h.CoordinatorRequests())
			decisions <- coordinatorDecisionFor(q, "approve-legacy-peer", "accept")
			if r := collabReceive(t, f.h.CoordinatorResults()); !r.Applied {
				t.Fatal(r)
			}
			collabEventually(t, func() bool {
				s := f.h.Snapshot()
				return len(s.Peers.Routes[0].Deliveries) == 1 && s.Peers.Routes[0].Deliveries[0].State == "waiting"
			})
			request := replacementRequest(t, f.h, "legacy-receipt")
			if len(request.Assignments) != 1 {
				t.Fatal(request)
			}
			if _, err := f.h.RequestReplacement(f.ctx, request); err != nil {
				t.Fatal(err)
			}
			q = collabReceive(t, f.h.CoordinatorRequests())
			decisions <- coordinatorDecisionFor(q, "replace-legacy", "replace")
			result := collabReceive(t, f.h.CoordinatorResults())
			snapshot := f.h.Snapshot()
			record := snapshot.Replacements[0]
			view, err := f.h.ReplacementView("a")
			if err != nil {
				t.Fatal(err)
			}
			if capacity == 1 {
				if result.Applied || record.Applied || record.State != "rejected" || !errors.Is(record.Err, ErrCollaborationOverflow) || !errors.Is(result.Err, ErrCollaborationOverflow) || !errors.Is(snapshot.Err, ErrCollaborationOverflow) || view.AgentID != f.old.Status().AgentID || len(snapshot.WorkOwnership.Fences) != 0 {
					t.Fatal(record, result, view, snapshot.Err)
				}
			} else {
				if !result.Applied || !record.Applied || record.State != "committed" || record.Err != nil || snapshot.Err != nil || view.AgentID != f.candidate.Status().AgentID || len(view.Assignments) != 1 || view.Assignments[0].Epoch != request.Assignments[0].Epoch+1 || len(snapshot.WorkOwnership.Fences) != 1 || snapshot.WorkOwnership.Fences[0].PhysicalSettled {
					t.Fatal(record, result, view, snapshot.WorkOwnership)
				}
			}
			recovered, _ := f.h.ReplacementAgent(request.ID)
			if recovered != f.candidate || f.candidate.Status().Closed || len(f.candidate.Results()) != 0 {
				t.Fatal("legacy candidate ownership changed")
			}
			once.Do(func() { close(release) })
			out := collabReceive(t, f.h.Outcomes())
			if out.AgentID != native.request.AgentID || out.Outcome.Result.TaskID != native.request.TaskID {
				t.Fatal("legacy physical outcome retargeted", out, native.request)
			}
			if len(f.team.Ledger().Entries()) != 1 {
				t.Fatal("legacy accounting domain changed")
			}
		})
	}
}

func TestReplacementLivenessOverflowStopsAfterCompleteTransfer(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, time.Now())
	decisions := make(chan CoordinatorDecision, 4)
	sessions := make(chan collaborationToolSession, 4)
	release := make(chan struct{})
	var once sync.Once
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{Clock: clock, Decisions: decisions}
		o.WorkLiveness = livenessOptions(clock)
		o.WorkLiveness.ReceiptCapacity = 2
	}, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		s := collaborationToolSession{ctx, r, make(chan struct{})}
		sessions <- s
		select {
		case <-s.finish:
		case <-release:
		}
		return Response{Text: "actual old return", Accounting: testAccounting()}, nil
	}))
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	candidate := replacementCandidate(t, f, "a", false)
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	admitOwnershipWork(t, f, ownershipWork("ping-owner", "a"))
	initial := collabReceive(t, sessions)
	close(initial.finish)
	collabEventually(t, func() bool {
		s := f.h.Snapshot()
		return len(s.WorkLiveness) == 1 && s.WorkLiveness[0].Armed && s.AssignedWork[0].Assignments[0].Outcome != nil
	})
	if err := clock.Advance(100 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	ping := collabReceive(t, sessions)
	collabEventually(t, func() bool {
		s := f.h.Snapshot()
		return len(s.WorkLiveness[0].Pings) == 1 && s.WorkLiveness[0].Pings[0].Accepted
	})
	// Both reserved and accepted ping receipts remain buffered. Retirement's
	// logical invalidation publishes one more receipt synchronously under h.mu.
	admitOwnershipWork(t, f, ownershipWork("other-live-owner", "a"))
	// Admission precedes delivery activation, which changes the work read set.
	// The held ping keeps this second announcement queued behind its instance.
	collabEventually(t, func() bool {
		for _, work := range f.h.Snapshot().Delivery.Work {
			if work.WorkID == "other-live-owner" {
				return work.Phase == "active"
			}
		}
		return false
	})
	before := f.h.Snapshot()
	request := replacementRequest(t, f.h, "liveness-output-stop")
	if len(request.Assignments) != 2 || before.Err != nil {
		t.Fatal(request, before.Err)
	}
	if _, err := f.h.RequestReplacement(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	q := collabReceive(t, f.h.CoordinatorRequests())
	decisions <- coordinatorDecisionFor(q, "commit-before-stop", "replace")
	result := collabReceive(t, f.h.CoordinatorResults())
	snapshot := f.h.Snapshot()
	record := snapshot.Replacements[0]
	if !errors.Is(snapshot.Err, ErrCollaborationOverflow) || !record.Applied || record.State != "committed" || record.Err != nil || !result.Applied || result.Err != nil {
		t.Fatal("nested stop split commit state", record, result, snapshot.Err)
	}
	if len(snapshot.WorkOwnership.Fences) != 2 || len(snapshot.WorkLiveness) != 4 {
		t.Fatal(snapshot.WorkOwnership, snapshot.WorkLiveness)
	}
	for _, work := range snapshot.AssignedWork {
		if work.Assignments[0].AgentID != candidate.Status().AgentID || work.Assignments[0].Epoch != 2 || len(work.History) != 1 || work.Status != WorkCancelled || !work.CancellationRequested {
			t.Fatal("stop interrupted complete transfer", work)
		}
	}
	for _, row := range snapshot.WorkLiveness {
		if !row.Retired || row.Armed {
			t.Fatal("deferred stop lost successor liveness obligation", row)
		}
	}
	expectedTasks := map[string]string{}
	for _, fence := range snapshot.WorkOwnership.Fences {
		for _, id := range fence.TaskIDs {
			expectedTasks[id] = fence.WorkID
		}
		if fence.WorkID == "ping-owner" && (fence.PhysicalSettled || fence.AgentID != ping.request.AgentID) {
			t.Fatal(fence)
		}
	}
	if expectedTasks[initial.request.TaskID] != "ping-owner" || expectedTasks[ping.request.TaskID] != "ping-owner" {
		t.Fatal("old actual native identity lost", expectedTasks)
	}
	for _, p := range snapshot.Participants {
		if p.Participant == "a" && p.AgentID != candidate.Status().AgentID {
			t.Fatal(p)
		}
	}
	recovered, _ := f.h.ReplacementAgent(request.ID)
	if recovered != candidate || candidate.Status().Closed || len(candidate.Results()) != 0 {
		t.Fatal("stopped candidate recovery changed")
	}
	select {
	case <-f.h.Done():
		t.Fatal("logical stop forgot held ping")
	default:
	}
	once.Do(func() { close(release) })
	for i := 0; i < 2; i++ {
		if out := collabReceive(t, f.h.AssignedOutcomes()); !out.Work.Settled {
			t.Fatal(out)
		}
	}
	waitOwnershipSignal(t, f.h.Done())
	entries := f.team.Ledger().Entries()
	if len(entries) != len(expectedTasks) {
		t.Fatal(entries, expectedTasks)
	}
	for _, e := range entries {
		if e.AgentID != initial.request.AgentID || e.WorkID != expectedTasks[e.TaskID] || e.RunID != f.team.RunID() {
			t.Fatal("old held accounting retargeted", e)
		}
	}
	f.h.mu.Lock()
	leaked := f.h.replacementWrite != nil
	f.h.mu.Unlock()
	if leaked {
		t.Fatal("write-phase stop deferral leaked after commit")
	}
}
