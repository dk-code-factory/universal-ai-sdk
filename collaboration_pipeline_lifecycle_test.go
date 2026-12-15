package agents

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPipelineRuntimePartialUnusedCancellationHasImmutableSeal(t *testing.T) {
	t.Parallel()

	g := pipelineFanInFixture(PipelinePartial)
	g.Stages[0].Join.Unused = PipelineUnusedCancel
	f, input := pipelineFixture(t, g, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "partial-cancel")
	close(input)
	first, second := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
	left, right := first, second
	if left.request.Participant != "a" {
		left, right = right, left
	}
	close(left.finish)
	target := collabReceive(t, f.sessions)
	if target.request.Participant != "supervisor" {
		t.Fatal(target.request)
	}
	select {
	case <-right.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("unused actual native task was not cancelled")
	}
	// Cancellation closes the native context before its outcome and physical
	// seal are published. Join that return before the target's stage policy
	// snapshot so the late unused outcome cannot make that decision stale.
	collabEventually(t, func() bool {
		for _, row := range pipelineWorkSnapshot(t, f).Pipeline {
			if row.StageID == "right" && row.Kind == "seal" {
				return row.Dependency != nil && row.Dependency.PhysicallySettled
			}
		}
		return false
	})
	close(target.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 3 {
		t.Fatal(out)
	}
	var skipped, seal *PipelineRecord
	for _, row := range pipelineRecords(t, f, out.Work.WorkID) {
		row := row
		if row.StageID == "right" {
			switch row.Kind {
			case "skipped":
				skipped = &row
			case "seal":
				seal = &row
			}
		}
	}
	if skipped == nil || skipped.Dependency.PhysicallySettled || seal == nil || !seal.Dependency.PhysicallySettled || seal.Dependency.State != PipelineCancelled || seal.Dependency.Outcome == nil || seal.Dependency.Outcome.Err == nil {
		t.Fatal("missing immutable cancellation/physical distinction", skipped, seal)
	}
}

func TestPipelineRuntimeOwnershipEpochRequiresReconciliationAndFreshTransform(t *testing.T) {
	t.Parallel()

	g := pipelineLinearFixture(false)
	g.Limits.MaxAttempts = 2
	g.Limits.MaxHistory = 21
	f, input := pipelineFixture(t, g, true, pipelinePolicy, pipelineOwnershipOptions)
	pipelineSubmit(t, f, input, "fence")
	old := collabReceive(t, f.sessions)
	w := findOwnershipWork(t, f.h, "fence")
	applyOwnership(t, f.h, "move", ownershipChange(w, "reassign", "b"))
	snapshot := f.h.Snapshot()
	w = findOwnershipWork(t, f.h, "fence")
	if len(snapshot.WorkOwnership.Fences) != 1 || !w.Assignments[0].ContinuationBlocked || w.Assignments[0].Epoch != 2 {
		t.Fatal(snapshot)
	}
	if _, err := assignedTool(t, old, "work", map[string]any{"action": "inspect"}); err == nil {
		t.Fatal("old task retained assignment authority")
	}
	select {
	case <-f.sessions:
		t.Fatal("new epoch bypassed unresolved fence")
	default:
	}
	fence := snapshot.WorkOwnership.Fences[0]
	tx := WorkTransaction{ID: "reconcile", Revision: snapshot.WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host fenced old external effects"}}}
	if result, err := f.h.ApplyWorkTransaction(context.Background(), tx); err != nil || !result.Applied {
		t.Fatal(result, err)
	}
	close(old.finish)
	collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
	w = findOwnershipWork(t, f.h, "fence")
	applyOwnership(t, f.h, "continue", ownershipChange(w, "continue", "b"))
	fresh := collabReceive(t, f.sessions)
	current := findOwnershipWork(t, f.h, "fence")
	revision := f.h.Snapshot().WorkOwnership.Revision
	if result, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "beyond-final-epoch", Revision: revision, Ownership: []WorkOwnershipChange{ownershipChange(current, "reassign", "a")}}); !errors.Is(err, ErrWorkLimit) || result.Applied {
		t.Fatal("new generation exceeded MaxAttempts", result, err)
	}
	var notice struct {
		StageID, AssignmentID, Continuation string
		Epoch                               uint64
	}
	if err := json.Unmarshal([]byte(fresh.request.Prompt), &notice); err != nil || notice.StageID != "source" || notice.Epoch != 2 || notice.Continuation == "" || notice.AssignmentID != w.Assignments[0].AssignmentID {
		t.Fatal(notice, err)
	}
	close(fresh.finish)
	target := collabReceive(t, f.sessions)
	close(target.finish)
	close(input)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || len(out.Work.History) != 1 || len(f.team.Ledger().Entries()) != 3 || len(pipelineRecords(t, f, out.Work.WorkID)) > 21 {
		t.Fatal(out)
	}
	for _, r := range pipelineRecords(t, f, out.Work.WorkID) {
		if r.StageID == "source" && r.Kind == "acceptance" && r.Epoch != 2 {
			t.Fatal("old epoch accepted", r)
		}
	}
}

func TestPipelineRuntimeLivenessExactStageAndPhysicalPing(t *testing.T) {
	t.Parallel()

	sourcePolicyRelease := make(chan struct{})
	var releaseSourcePolicy sync.Once
	policy := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
		if r.Stage != nil && r.Stage.StageID == "source" {
			select {
			case <-sourcePolicyRelease:
			case <-ctx.Done():
				return PipelineStatusDecision{}, ctx.Err()
			}
		}
		return pipelinePolicy(ctx, r, s)
	}
	clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
	f, input := pipelineFixture(t, pipelineLinearFixture(true), true, policy, func(o *collaborationOptions) { o.WorkLiveness = livenessOptions(clock) })
	t.Cleanup(func() { releaseSourcePolicy.Do(func() { close(sourcePolicyRelease) }) })
	pipelineSubmit(t, f, input, "ping")
	close(input)
	source := collabReceive(t, f.sessions)
	var sourceID string
	collabEventually(t, func() bool {
		rows := f.h.Snapshot().WorkLiveness
		for _, r := range rows {
			if r.Armed {
				sourceID = r.AssignmentID
				return true
			}
		}
		return false
	})
	rows := f.h.Snapshot().WorkLiveness
	for _, r := range rows {
		if r.AssignmentID != sourceID && r.Armed {
			t.Fatal("future graph stage armed", r)
		}
	}
	if err := clock.Advance(100 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	collabEventually(t, func() bool {
		for _, r := range f.h.Snapshot().WorkLiveness {
			if r.AssignmentID == sourceID {
				return r.PhysicalOutstanding
			}
		}
		return false
	})
	close(source.finish)
	ping := collabReceive(t, f.sessions)
	if !strings.Contains(ping.request.Prompt, "explicit") {
		t.Fatal(ping.request.Prompt)
	}
	// The source turn must return to admit its queued ping. Hold its stage
	// decision until that ping is running so retirement cannot suppress it.
	releaseSourcePolicy.Do(func() { close(sourcePolicyRelease) })
	collabEventually(t, func() bool {
		for _, r := range f.h.Snapshot().WorkLiveness {
			if r.AssignmentID == sourceID {
				return r.Retired && r.PhysicalOutstanding
			}
		}
		return false
	})
	select {
	case <-f.sessions:
		t.Fatal("target bypassed source physical ping")
	default:
	}
	for _, r := range f.h.Snapshot().WorkLiveness {
		if r.AssignmentID == sourceID && r.UpdateSequence != 0 {
			t.Fatal("automatic output policy reset liveness", r)
		}
	}
	close(ping.finish)
	target := collabReceive(t, f.sessions)
	close(target.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 3 {
		t.Fatal(out)
	}
}

func TestPipelineRuntimeStagePolicyRetryReceiptAndConflict(t *testing.T) {
	t.Parallel()

	f, input := pipelineFixture(t, pipelineLinearFixture(false), true, rejectPipelinePolicy, nil)
	pipelineSubmit(t, f, input, "retry-receipt")
	first := collabReceive(t, f.sessions)
	close(first.finish)
	collabReceive(t, f.h.WorkStatusResults())
	s := pipelineWorkSnapshot(t, f)
	var id string
	for _, r := range s.Pipeline {
		if r.Kind == "output" {
			id = r.ID
		}
	}
	p := PipelineStageProposal{WorkID: s.WorkID, OutputID: id, Key: "once", Revision: s.Revision}
	firstReceipt, err := f.h.ProposePipelineStage(p)
	if err != nil {
		t.Fatal(err)
	}
	collabReceive(t, f.h.WorkStatusResults())
	retry, err := f.h.ProposePipelineStage(p)
	if err != nil || retry.ReportID != firstReceipt.ReportID {
		t.Fatal(firstReceipt, retry, err)
	}
	p.OutputID = "conflicting-output"
	if _, err := f.h.ProposePipelineStage(p); !errors.Is(err, ErrWorkReportConflict) {
		t.Fatal(err)
	}
	close(input)
	f.control <- CollaborationControl{CancelWorkID: s.WorkID}
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
}
