package agents

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestReplacementRetiredPolicyAndC3ValidationKeepPhysicalObligations(t *testing.T) {
	t.Parallel()

	t.Run("old-status-policy", func(t *testing.T) {
		t.Parallel()

		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		f := newAssignedFixture(t, false, 2, func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
			close(entered)
			<-release
			return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
		}, func(o *CollaborationOptions) {
			ownershipOptions(o)
			o.Peers = &PeerOptions{}
			o.Coordinator = &CoordinatorOptions{}
		})
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		candidate := replacementCandidate(t, f, "a", false)
		if e := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); e != nil {
			t.Fatal(e)
		}
		admitOwnershipWork(t, f, ownershipWork("old-policy", "a"))
		old := collabReceive(t, f.sessions)
		if _, err := assignedReport(t, old, "completion", "old-claim"); err != nil {
			t.Fatal(err)
		}
		waitOwnershipSignal(t, entered)
		w := findOwnershipWork(t, f.h, "old-policy")
		request := replacementRequest(t, f.h, "policy-retirement")
		record, e := f.h.RequestReplacement(context.Background(), request)
		if e != nil {
			t.Fatal(e)
		}
		replacementApprove(t, f.h, record)
		done := replacementAwait(t, f.h, "policy-retirement", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
		if !done.Applied {
			t.Fatal(done)
		}
		finishPeerSession(old)
		collabEventually(t, func() bool { return findOwnershipWork(t, f.h, w.WorkID).History[0].Outcome != nil })
		if f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
			t.Fatal("policy callback was dropped")
		}
		once.Do(func() { close(release) })
		result := collabReceive(t, f.h.WorkStatusResults())
		if !errors.Is(result.Err, ErrWorkStatusStale) || result.State != "rejected" {
			t.Fatal(result)
		}
		collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
		if findOwnershipWork(t, f.h, w.WorkID).Status != WorkPending {
			t.Fatal("old policy finalized successor")
		}
		assertNoOwnershipSession(t, f)
		f.control <- CollaborationControl{CancelWorkID: w.WorkID}
		collabReceive(t, f.h.AssignedOutcomes())
	})
	t.Run("old-c3-validator", func(t *testing.T) {
		t.Parallel()

		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
			ownershipOptions(o)
			o.Peers = &PeerOptions{}
			o.Coordinator = &CoordinatorOptions{ValidateGrants: func(_ context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
				close(entered)
				<-release
				return nil
			}}
		})
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		candidate := replacementCandidate(t, f, "a", false)
		if e := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); e != nil {
			t.Fatal(e)
		}
		admitOwnershipWork(t, f, ownershipWork("old-validator", "a"))
		old := collabReceive(t, f.sessions)
		effects := CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"state": "must-not-commit"}}}, Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"work"}}}}
		if _, err := assignedTool(t, old, "coordinate", map[string]any{"action": "state", "key": "pending-grant", "effects": effects}); err != nil {
			t.Fatal(err)
		}
		req := collabReceive(t, f.h.CoordinatorRequests())
		d := coordinatorDecisionFor(req, "slow-original-validator", "update")
		d.Effects = effects
		f.h.coordinatorDecision(d)
		waitOwnershipSignal(t, entered)
		w := findOwnershipWork(t, f.h, "old-validator")
		request := replacementRequest(t, f.h, "c3-retirement")
		record, e := f.h.RequestReplacement(context.Background(), request)
		if e != nil {
			t.Fatal(e)
		}
		replacementApprove(t, f.h, record)
		done := replacementAwait(t, f.h, "c3-retirement", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
		if !done.Applied {
			t.Fatal(done)
		}
		finishPeerSession(old)
		collabEventually(t, func() bool { return findOwnershipWork(t, f.h, w.WorkID).History[0].Outcome != nil })
		if f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
			t.Fatal("C3 worker was dropped")
		}
		once.Do(func() { close(release) })
		var result CoordinatorResult
		for {
			result = collabReceive(t, f.h.CoordinatorResults())
			if result.Decision.ID == d.ID {
				break
			}
		}
		if result.Applied || result.Err == nil || len(f.h.Snapshot().Coordinator.Metadata) != 0 {
			t.Fatal(result)
		}
		collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
		assertNoOwnershipSession(t, f)
	})
}
