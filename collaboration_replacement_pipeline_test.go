package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

func TestReplacementRepeatedAliasAllLiveStagesAndAtomicContinuation(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f, input := pipelineFixture(t, pipelineLinearFixture(true), prebound, pipelinePolicy, func(o *collaborationOptions) { ownershipOptions(&o.CollaborationOptions) })
			candidate := replacementCandidate(t, f, "a", prebound)
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			pipelineSubmit(t, f, input, "repeated")
			source := collabReceive(t, f.sessions)
			request := replacementRequest(t, f.h, "all-stages")
			if len(request.Assignments) != 2 {
				t.Fatal(request)
			}
			record, err := f.h.RequestReplacement(context.Background(), request)
			if err != nil {
				t.Fatal(err)
			}
			replacementApprove(t, f.h, record)
			done := replacementAwait(t, f.h, "all-stages", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !done.Applied {
				t.Fatal(done)
			}
			w := findOwnershipWork(t, f.h, "repeated")
			for _, a := range w.Assignments {
				if a.Epoch != 2 || a.AgentID != candidate.c.id {
					t.Fatal(w)
				}
			}
			close(source.finish)
			livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
				for _, f := range s.WorkOwnership.Fences {
					if !f.PhysicalSettled {
						return false
					}
				}
				return true
			})
			snapshot := f.h.Snapshot()
			w = findOwnershipWork(t, f.h, "repeated")
			var reconciliations []WorkReconciliation
			for _, fence := range snapshot.WorkOwnership.Fences {
				if !fence.Reconciled {
					reconciliations = append(reconciliations, WorkReconciliation{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host reconciles original exact task"})
				}
			}
			if r, e := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "stage-fences", Revision: snapshot.WorkOwnership.Revision, Reconciliations: reconciliations}); e != nil || !r.Applied {
				t.Fatal(r, e)
			}
			w = findOwnershipWork(t, f.h, "repeated")
			changes := make([]WorkOwnershipChange, 0, 2)
			for _, a := range w.Assignments {
				changes = append(changes, WorkOwnershipChange{WorkID: w.WorkID, AssignmentID: a.AssignmentID, Epoch: a.Epoch, Revision: w.Revision, Kind: "continue", Participant: "a", Content: "explicit fresh stage instruction"})
			}
			if r, e := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "both-fresh", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: changes}); e != nil || !r.Applied {
				t.Fatal(r, e)
			}
			next := collabReceive(t, f.sessions)
			if next.request.AgentID != candidate.c.id {
				t.Fatal(next.request)
			}
			close(next.finish)
			target := collabReceive(t, f.sessions)
			var notice struct {
				StageID string
				Epoch   uint64
			}
			if err := json.Unmarshal([]byte(target.request.Prompt), &notice); err != nil || notice.StageID != "target" || notice.Epoch != 2 {
				t.Fatal(notice, err)
			}
			close(target.finish)
			livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
				w := findOwnershipWork(t, f.h, "repeated")
				return w.Assignments[1].Outcome != nil
			})
		})
	}
}
func TestReplacementPreservesSealedStageCertificateAndTransfersFutureAlias(t *testing.T) {
	t.Parallel()

	f, input := pipelineFixture(t, pipelineLinearFixture(true), false, pipelinePolicy, func(o *collaborationOptions) { ownershipOptions(&o.CollaborationOptions) })
	candidate := replacementCandidate(t, f, "a", false)
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	pipelineSubmit(t, f, input, "sealed")
	first := collabReceive(t, f.sessions)
	close(first.finish)
	second := collabReceive(t, f.sessions)
	before := f.h.PipelineSnapshot()[0]
	request := replacementRequest(t, f.h, "future")
	if len(request.Assignments) != 1 || request.Assignments[0].AssignmentID == before.Assignments[0].AssignmentID {
		t.Fatal(request, before)
	}
	record, err := f.h.RequestReplacement(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, record)
	done := replacementAwait(t, f.h, "future", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied {
		t.Fatal(done)
	}
	after := f.h.PipelineSnapshot()[0]
	if !reflect.DeepEqual(before.Assignments[0], after.Assignments[0]) {
		t.Fatal("sealed stage evidence rewritten", before.Assignments[0], after.Assignments[0])
	}
	var beforeSeal, afterSeal []PipelineRecord
	for _, r := range before.Pipeline {
		if r.StageID == "source" {
			beforeSeal = append(beforeSeal, r)
		}
	}
	for _, r := range after.Pipeline {
		if r.StageID == "source" {
			afterSeal = append(afterSeal, r)
		}
	}
	if !reflect.DeepEqual(beforeSeal, afterSeal) {
		t.Fatal("certificate history rewritten")
	}
	if after.Assignments[1].Epoch != 2 || after.Assignments[1].AgentID != candidate.c.id {
		t.Fatal(after)
	}
	close(second.finish)
}
