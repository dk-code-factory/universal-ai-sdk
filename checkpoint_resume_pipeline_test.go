package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckpointResumeCanonicalPipeline(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, mode := range []string{"inflight", "completed", "pending_transform", "lost_evidence"} {
			t.Run(fmt.Sprint(generic, "/", mode), func(t *testing.T) {
				g := pipelineLinearFixture(true) // Distinct stage slots share one actual instance.
				var effects atomic.Int32
				var release func()
				var entered chan struct{}
				held := mode == "pending_transform" || mode == "lost_evidence"
				if held {
					entered, release = checkpointPipelineHold(&g.Stages[0].Input, true, func(in PipelineTransformInput) (PipelineValue, error) {
						effects.Add(1)
						return pipelineIdentityValue(in)
					})
				} else {
					release = func() {}
				}
				var once sync.Once
				finish := func() { once.Do(release) }
				identities := []CheckpointPolicyRequirement{{Kind: "pipeline_status", HostID: "status", Version: "v1"}, {Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}
				if held {
					identities = append(identities, CheckpointPolicyRequirement{Kind: "pipeline_transform", HostID: "transform", Version: "v1"})
				}
				f, input := pipelineFixture(t, g, !generic, pipelinePolicy, func(o *collaborationOptions) {
					pipelineOwnershipOptions(o)
					o.Journal = &CheckpointJournalOptions{PolicyRequirements: identities, Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"reports", "work_messages"}}, Reports: CheckpointContentBounds{MaxBytes: 4096}, WorkMessages: CheckpointContentBounds{MaxBytes: 2048}}}
				})
				t.Cleanup(finish)
				pipelineSubmit(t, f, input, "original-pipeline")
				complete := func() {
					for range 2 {
						var s collaborationToolSession
						select {
						case s = <-f.sessions:
						case <-time.After(time.Second):
							t.Fatal("pipeline source stalled", f.h.PipelineSnapshot(), f.h.Err())
						}
						finishPeerSession(s)
					}
					journalFailIf(t, collabReceive(t, f.h.AssignedOutcomes()).Work.Status != WorkCompleted, "source pipeline did not complete")
				}
				if held {
					collabReceive(t, entered)
				} else if mode == "completed" {
					complete()
				} else {
					coordinatorFinishOnCleanup(t, collabReceive(t, f.sessions))
				}
				original := f.h.PipelineSnapshot()[0]
				source := capturedCheckpoint(t, f.h)
				if mode == "lost_evidence" {
					finish()
					complete()
					journalFailIf(t, effects.Load() != 1, "post-cut transform effect did not happen")
				}
				var callbacks atomic.Int32
				if held {
					g.Stages[0].Input.Apply = func(context.Context, PipelineTransformInput) (PipelineValue, error) {
						callbacks.Add(1)
						return PipelineValue{}, errors.New("replayed transform")
					}
				}
				currentGraph, err := CompilePipelineGraph(g)
				journalError(t, err, nil)
				current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error {
					callbacks.Add(1)
					return errors.New("replayed ownership")
				}}}, Pipeline: &CollaborationPipelineOptions{Graph: currentGraph, StatusPolicy: func(context.Context, PipelineWorkReport, PipelineWorkSnapshot) (PipelineStatusDecision, error) {
					callbacks.Add(1)
					return PipelineStatusDecision{}, errors.New("replayed pipeline policy")
				}}}
				r, request, calls := resumeCandidates(t, source, current, generic)
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					_ = f.h.Stop()
					finish()
					collabClose(t, f.h)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err = r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				rows := h.PipelineSnapshot()
				journalFailIf(t, len(rows) != 1 || len(rows[0].Pipeline) != len(original.Pipeline), "canonical pipeline history disappeared", rows)
				for i := range original.Pipeline {
					// D1 retains original amounts/models, not the old price book.
					if d := original.Pipeline[i].Dependency; d != nil && d.Outcome != nil {
						d.Outcome.Result.Cost.AppliedRates = nil
					}
					if !reflect.DeepEqual(rows[0].Pipeline[i], original.Pipeline[i]) {
						t.Fatal("original pipeline evidence changed", rows[0].Pipeline[i], original.Pipeline[i])
					}
				}
				journalFailIf(t, rows[0].Status != original.Status || len(rows[0].StageReports) != len(original.StageReports), "stage status history disappeared", rows[0])
				ledger := len(f.team.Ledger().Entries())
				capturedCheckpoint(t, h)
				_, err = h.ProposePipelineStage(PipelineStageProposal{WorkID: "original-pipeline", Key: "replay"})
				journalFailIf(t, !errors.Is(err, ErrWorkUnresolved), "old pipeline accepted a fresh policy proposal", err)
				collabClose(t, h)
				capturedCheckpoint(t, h)
				journalFailIf(t, !reflect.DeepEqual(h.PipelineSnapshot()[0].Pipeline, rows[0].Pipeline) || len(f.team.Ledger().Entries()) != ledger || calls.Load() != 3 || callbacks.Load() != 0, "pipeline recovery replayed original work", calls.Load(), callbacks.Load())
				preparedOutputClosed(t, h.AssignedOutcomes())
				preparedOutputClosed(t, h.WorkStatusResults())
			})
		}
	}
}

func TestCheckpointResumePipelineSelectionEvidenceLoss(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, join := range []bool{false, true} {
			t.Run(fmt.Sprint(generic, "/join=", join), func(t *testing.T) {
				entered, wait := make(chan struct{}), make(chan struct{})
				var once sync.Once
				finish := func() { once.Do(func() { close(wait) }) }
				var effects, replay atomic.Int32
				g := pipelineLinearFixture(false)
				kind := "pipeline_branch"
				if join {
					g, kind = pipelineFanInFixture(PipelinePartial), "pipeline_join"
				}
				if join {
					g.Stages[0].Join.Select = func(_ context.Context, in PipelineJoinInput) ([]string, error) {
						close(entered)
						<-wait
						effects.Add(1)
						for _, d := range in.Dependencies {
							if d.State == PipelineSucceeded {
								return []string{d.EdgeID}, nil
							}
						}
						return nil, ErrPipeline
					}
				} else {
					g.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyReject, OnError: PipelineWaitDeadline, Select: func(context.Context, PipelineBranchInput) ([]string, error) {
						close(entered)
						<-wait
						effects.Add(1)
						return []string{"data"}, nil
					}}
				}
				ids := []CheckpointPolicyRequirement{{Kind: "pipeline_status", HostID: "status", Version: "v1"}, {Kind: "ownership_validator", HostID: "ownership", Version: "v1"}, {Kind: kind, HostID: "selection", Version: "v1"}}
				if join {
					ids = append(ids, CheckpointPolicyRequirement{Kind: "pipeline_transform", HostID: "transform", Version: "v1"})
				}
				f, input := pipelineFixture(t, g, !generic, pipelinePolicy, func(o *collaborationOptions) {
					pipelineOwnershipOptions(o)
					o.Journal = &CheckpointJournalOptions{PolicyRequirements: ids, Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"reports", "work_messages"}}, Reports: CheckpointContentBounds{MaxBytes: 4096}, WorkMessages: CheckpointContentBounds{MaxBytes: 2048}}}
				})
				t.Cleanup(finish)
				pipelineSubmit(t, f, input, "selection")
				first := collabReceive(t, f.sessions)
				coordinatorFinishOnCleanup(t, first)
				if join {
					coordinatorFinishOnCleanup(t, collabReceive(t, f.sessions))
				}
				finishPeerSession(first)
				collabDone(t, entered)
				original := f.h.PipelineSnapshot()[0].Pipeline
				source := capturedCheckpoint(t, f.h)
				finish()
				collabEventually(t, func() bool { return effects.Load() == 1 })
				if join {
					g.Stages[0].Join.Select = func(context.Context, PipelineJoinInput) ([]string, error) { replay.Add(1); return nil, ErrPipeline }
				} else {
					g.Stages[0].Branch.Select = func(context.Context, PipelineBranchInput) ([]string, error) { replay.Add(1); return nil, ErrPipeline }
				}
				graph, err := CompilePipelineGraph(g)
				journalError(t, err, nil)
				current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { replay.Add(1); return nil }}}, Pipeline: &CollaborationPipelineOptions{Graph: graph, StatusPolicy: func(context.Context, PipelineWorkReport, PipelineWorkSnapshot) (PipelineStatusDecision, error) {
					replay.Add(1)
					return PipelineStatusDecision{}, ErrPipeline
				}}}
				r, request, calls := resumeCandidates(t, source, current, generic)
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					collabClose(t, f.h)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err = r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				rows := h.PipelineSnapshot()[0].Pipeline
				journalFailIf(t, len(rows) != len(original), "selection history disappeared")
				for i, row := range rows {
					journalFailIf(t, row.ID != original[i].ID || row.Revision != original[i].Revision || row.Kind != original[i].Kind || row.State != original[i].State, "selection identity changed", row, original[i])
				}
				capturedCheckpoint(t, h)
				collabClose(t, h)
				journalFailIf(t, effects.Load() != 1 || replay.Load() != 0 || calls.Load() != 3, "selection callback replayed")
				preparedOutputClosed(t, h.WorkStatusResults())
			})
		}
	}
}
