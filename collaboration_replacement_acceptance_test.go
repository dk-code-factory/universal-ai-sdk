package agents

import (
	"context"
	"sync"
	"testing"
)

func TestReplacementAcceptedQueuedRetainsOriginalAttemptAndActualSettlement(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{}
		o.Limits = &CollaborationLimits{MaxNativeAttempts: 2}
	})
	candidate := replacementCandidate(t, f, "b", false)
	if e := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); e != nil {
		t.Fatal(e)
	}

	admitOwnershipWork(t, f, ownershipWork("global-blocker", "a"))
	blocker := collabReceive(t, f.sessions)
	admitOwnershipWork(t, f, ownershipWork("accepted-queued", "b"))
	var queued WorkAnnouncement
	collabEventually(t, func() bool {
		for _, row := range f.h.Snapshot().Delivery.Work {
			if row.WorkID == "accepted-queued" {
				queued = row.Announcements[0]
				return queued.Accepted
			}
		}
		return false
	})
	if queued.TaskID == "" {
		t.Fatal(queued)
	}
	w := findOwnershipWork(t, f.h, "accepted-queued")
	request, e := f.h.ReplacementView("b")
	if e != nil {
		t.Fatal(e)
	}
	request.ID = "boundary"
	request.Profile = "candidate"
	request.Reason = "explicit actual boundary"
	record, e := f.h.RequestReplacement(context.Background(), request)
	if e != nil {
		t.Fatal(e)
	}
	replacementApprove(t, f.h, record)
	done := replacementAwait(t, f.h, "boundary", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied {
		t.Fatal(done)
	}
	snapshot := f.h.Snapshot()
	if len(snapshot.WorkOwnership.Fences) != 1 || snapshot.WorkOwnership.Fences[0].PhysicalSettled || snapshot.WorkOwnership.Fences[0].TaskIDs[0] != queued.TaskID {
		t.Fatal(snapshot.WorkOwnership)
	}
	for _, row := range snapshot.Limits.Work {
		if row.WorkID == w.WorkID && (row.Accepted != 1 || row.Attempts[0].Epoch != 1 || row.Attempts[0].TaskID != queued.TaskID) {
			t.Fatal(row)
		}
	}
	// Cancellation goes through the real controller cancelQueued/Wait owner.
	f.control <- CollaborationControl{CancelWorkID: w.WorkID}
	out := collabReceive(t, f.h.AssignedOutcomes())
	if !out.Work.Settled || out.Work.History[0].TaskID != queued.TaskID || out.Work.History[0].Outcome.Result.TaskID != queued.TaskID {
		t.Fatal(out)
	}
	entries := f.team.Ledger().Entries()
	if len(entries) != 1 || entries[0].TaskID != queued.TaskID || entries[0].EstimatedUSD != nil {
		t.Fatal(entries)
	}
	assertNoOwnershipSession(t, f)
	f.control <- CollaborationControl{CancelWorkID: "global-blocker"}
	collabReceive(t, f.h.AssignedOutcomes())
	_ = blocker
	if f.h.Snapshot().Limits.Accepted != 2 || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(f.h.Snapshot().Limits)
	}
}

func TestReplacementAcceptedBeforeHandlePublicationKeepsPhysicalIdentity(t *testing.T) {
	t.Parallel()

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{}
		o.Limits = &CollaborationLimits{MaxNativeAttempts: 2}
	})
	candidate := replacementCandidate(t, f, "a", false)
	if e := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); e != nil {
		t.Fatal(e)
	}

	t.Cleanup(func() { once.Do(func() { close(release) }) })
	// Install the host event observer while every instance is idle, before intake.
	// The real task.queued owner runs first; only public event delivery is held.
	f.team.onEvent = func(e Event) {
		if e.WorkID == "publication" && e.Type == "task.queued" {
			close(entered)
			<-release
		}
	}
	admitOwnershipWork(t, f, ownershipWork("publication", "a"))
	waitOwnershipSignal(t, entered)
	w := findOwnershipWork(t, f.h, "publication")
	id := w.Assignments[0].TaskID
	if id == "" {
		t.Fatal("missing real queued identity")
	}
	f.h.mu.Lock()
	initial := f.h.byID[w.WorkID].assigned.assignments[0].initial
	if initial.intent.assignment.task != nil {
		f.h.mu.Unlock()
		t.Fatal("handle unexpectedly returned")
	}
	f.h.mu.Unlock()
	request, e := f.h.ReplacementView("a")
	if e != nil {
		t.Fatal(e)
	}
	request.ID = "boundary"
	request.Profile = "candidate"
	request.Reason = "explicit actual boundary"
	record, e := f.h.RequestReplacement(context.Background(), request)
	if e != nil {
		t.Fatal(e)
	}
	replacementApprove(t, f.h, record)
	done := replacementAwait(t, f.h, "boundary", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied {
		t.Fatal(done)
	}
	snapshot := f.h.Snapshot()
	if snapshot.WorkOwnership.Fences[0].PhysicalSettled || snapshot.WorkOwnership.Fences[0].TaskIDs[0] != id || snapshot.Limits.Accepted != 1 {
		t.Fatal(snapshot.WorkOwnership, snapshot.Limits)
	}
	f.control <- CollaborationControl{CancelWorkID: w.WorkID}
	collabEventually(t, func() bool { return findOwnershipWork(t, f.h, w.WorkID).Status == WorkCancelled })
	if findOwnershipWork(t, f.h, w.WorkID).Settled {
		t.Fatal("event callback invented settlement")
	}
	once.Do(func() { close(release) })
	out := collabReceive(t, f.h.AssignedOutcomes())
	if !out.Work.Settled || out.Work.History[0].TaskID != id || out.Work.History[0].Outcome.Result.TaskID != id {
		t.Fatal(out)
	}
	if len(f.team.Ledger().Entries()) != 1 || f.h.Snapshot().Limits.Accepted != 1 {
		t.Fatal(f.team.Ledger().Entries())
	}
	assertNoOwnershipSession(t, f)
}
