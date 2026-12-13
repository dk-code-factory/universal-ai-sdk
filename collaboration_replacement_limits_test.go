package agents

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReplacementLimitsAndOriginalDeadlineSurviveEpoch(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, time.Now())
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{Clock: clock}
		o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 1}
	})
	candidate := replacementCandidate(t, f, "a", false)
	if e := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); e != nil {
		t.Fatal(e)
	}

	admitOwnershipWork(t, f, ownershipWork("one-attempt", "a"))
	old := collabReceive(t, f.sessions)
	before := findOwnershipWork(t, f.h, "one-attempt")
	request := replacementRequest(t, f.h, "limits")
	record, e := f.h.RequestReplacement(context.Background(), request)
	if e != nil {
		t.Fatal(e)
	}
	replacementApprove(t, f.h, record)
	done := replacementAwait(t, f.h, "limits", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied {
		t.Fatal(done)
	}
	finishPeerSession(old)
	collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
	w := findOwnershipWork(t, f.h, "one-attempt")
	fence := f.h.Snapshot().WorkOwnership.Fences[0]
	_, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "host-disposition", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host observed transaction"}}})
	if err != nil {
		t.Fatal(err)
	}
	w = findOwnershipWork(t, f.h, w.WorkID)
	applyOwnership(t, f.h, "no-budget-reset", ownershipChange(w, "continue", "a"))
	out := collabReceive(t, f.h.AssignedOutcomes())
	if out.Work.Status != WorkCancelled || !errors.Is(out.Work.Err, ErrCollaborationLimit) || out.Work.Deadline != before.Deadline {
		t.Fatal(out)
	}
	snapshot := f.h.Snapshot()
	if snapshot.Limits.Accepted != 1 || len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(snapshot.Limits, f.team.Ledger().Entries())
	}
	assertNoOwnershipSession(t, f)
}
