package agents

import (
	"context"
	"fmt"
	"testing"
)

func TestCheckpointResumeConnectionHistory(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, review := range []bool{false, true} {
			t.Run(fmt.Sprint(generic, "/review=", review), func(t *testing.T) {
				input := make(chan AssignedWork, 1)
				o := collaborationOptions{CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision, 16)}, Connection: &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}}}, Journal: &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"work_messages"}}}, PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}}}}
				if review {
					o.Connection.ReviewRevise = &ReviewReviseOptions{Author: "a", Reviewer: "b"}
					o.Journal.PolicyRequirements = append(o.Journal.PolicyRequirements, CheckpointPolicyRequirement{Kind: "review_revise", HostID: "review", Version: "v1"})
				}
				f := newPipelineAssignedFixture(t, !generic, 2, o, nil)
				f.input = input
				sessions := f.start(t, "connection", false)
				for _, s := range sessions {
					coordinatorFinishOnCleanup(t, s)
				}
				if review {
					connectionArtifactReview(t, f, sessions, "artifact")
				} else {
					peerPropose(t, sessions["a"], "pending", "b")
					collabReceive(t, f.h.CoordinatorRequests())
				}
				original := f.h.Snapshot().AssignedWork[0].ReviewRevise
				source := capturedCheckpoint(t, f.h)
				current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{StatusPolicy: rejectWorkPolicy}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, Connection: o.Connection}}
				r, request, calls := resumeCandidates(t, source, current, generic)
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					collabClose(t, f.h)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err := r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				got := h.Snapshot().AssignedWork[0].ReviewRevise
				if review {
					journalFailIf(t, got == nil || got.Author != original.Author || got.Reviewer != original.Reviewer || got.RootID != original.RootID || got.CurrentArtifactID != original.CurrentArtifactID || got.Phase != original.Phase || got.Revisions != original.Revisions || len(got.Records) != len(original.Records), "original review lineage changed", got, original)
					for i, row := range got.Records {
						old := original.Records[i]
						journalFailIf(t, row.Reference != old.Reference || row.RequestID != old.RequestID || row.ProposalID != old.ProposalID || row.State != old.State || len(row.Decisions) != len(old.Decisions), "original causal review record changed", row, old)
					}
					journalFailIf(t, !h.Snapshot().Coordinator.Records[1].Request.Redacted, "uncaptured pending request content reported complete")
				} else {
					journalFailIf(t, got != nil, "ordinary connection acquired a review profile")
				}
				capturedCheckpoint(t, h)
				collabClose(t, h)
				journalFailIf(t, calls.Load() != 3, "connection history replayed")
				preparedOutputClosed(t, h.CoordinatorRequests())
				preparedOutputClosed(t, h.CoordinatorResults())
			})
		}
	}
}
