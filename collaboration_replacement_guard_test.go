package agents

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestReplacementFinalPermissionInvalidationBothFeatureOrders(t *testing.T) {
	t.Parallel()

	for _, features := range []bool{false, true} {
		t.Run(fmt.Sprint(features), func(t *testing.T) {
			t.Parallel()

			clock := manualClockForTest(t, time.Now())
			f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Peers = &PeerOptions{}
				o.Coordinator = &CoordinatorOptions{Clock: clock}
				if features {
					o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 4}
					o.WorkLiveness = &WorkLivenessOptions{Clock: clock, InactivityInterval: time.Hour}
				}
			})
			candidate := replacementCandidate(t, f, "a", false)
			if e := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); e != nil {
				t.Fatal(e)
			}
			admitOwnershipWork(t, f, ownershipWork("occupier", "a"))
			first := collabReceive(t, f.sessions)
			admitOwnershipWork(t, f, ownershipWork("outside-submit", "a"))
			var request *collaborationIntentRequest
			collabEventually(t, func() bool {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				a := f.h.byID["outside-submit"].assigned.assignments[0]
				request = a.initial
				return request != nil && f.h.byID["outside-submit"].delivery.Announcements[0].State == "ready"
			})
			barrier := &limitSubmissionValueBarrier{entered: make(chan struct{}), release: make(chan struct{})}
			var once sync.Once
			unblock := func() { once.Do(func() { close(barrier.release) }) }
			t.Cleanup(unblock)
			f.h.mu.Lock()
			barrier.Context = request.context
			request.context = barrier
			f.h.mu.Unlock()
			finishPeerSession(first)
			waitOwnershipSignal(t, barrier.entered)
			collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "occupier").Assignments[0].Outcome != nil })
			w := findOwnershipWork(t, f.h, "outside-submit")
			replacementRequest := replacementRequest(t, f.h, "unclaimed")
			record, e := f.h.RequestReplacement(context.Background(), replacementRequest)
			if e != nil {
				t.Fatal(e)
			}
			replacementApprove(t, f.h, record)
			done := replacementAwait(t, f.h, "unclaimed", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !done.Applied {
				t.Fatal(done)
			}
			snapshot := f.h.Snapshot()
			var found bool
			for _, r := range snapshot.WorkOwnership.Executions {
				if r.WorkID == w.WorkID && r.Epoch == 1 {
					found = true
					if r.State != "invalidated" || r.TaskID != "" || r.Settled {
						t.Fatal(r)
					}
				}
			}
			if !found {
				t.Fatal(snapshot.WorkOwnership)
			}
			if features {
				for _, row := range snapshot.Limits.Work {
					if row.WorkID == w.WorkID && (row.Reserved < 1 || row.InFlight < 1) {
						t.Fatal(row)
					}
				}
			}
			assertNoOwnershipSession(t, f)
			unblock()
			collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return request.finished })
			w = findOwnershipWork(t, f.h, w.WorkID)
			if w.History[0].TaskID != "" {
				t.Fatal(w)
			}
			f.control <- CollaborationControl{CancelWorkID: w.WorkID}
			f.control <- CollaborationControl{CancelWorkID: "occupier"}
			collabReceive(t, f.h.AssignedOutcomes())
			collabReceive(t, f.h.AssignedOutcomes())
			for _, fence := range f.h.Snapshot().WorkOwnership.Fences {
				if fence.WorkID == w.WorkID && (!fence.Reconciled || fence.Outcome != "not_started" || !fence.PhysicalSettled) {
					t.Fatal("unclaimed guard fabricated uncertainty", fence)
				}
			}
			if len(f.team.Ledger().Entries()) != 1 {
				t.Fatal(f.team.Ledger().Entries())
			}
		})
	}
}
