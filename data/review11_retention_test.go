package data

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPendingIngestionProposalRetainsRunUntilResolution(t *testing.T) {
	t.Parallel()
	for _, pressure := range []string{"history-ttl", "pipeline-budget"} {
		t.Run(pressure, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			var ingestions atomic.Int32
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				policy := defaultRetention()
				policy.Snapshots.Eviction = CheapestToRebuild
				policy.Snapshots.KeepLast = 100
				policy.History.RunDetailsTTL = time.Nanosecond
				if pressure == "pipeline-budget" {
					policy.Budget.MaxBytes = 128 << 10
				}
				spec.Retention = &policy
				input := retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://pending-run", URI: "test://pending-run", Content: []byte("input")}})
				ingest := input.Ingest
				input.Ingest = IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
					ingestions.Add(1)
					return ingest.Ingest(ctx, r)
				})
				spec.Inputs = []Input[string, testValue]{input}
				spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					if r.Origin.RunID != "" && len(r.Grants) == 0 {
						return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "semantic", Reason: "host approval required", ChangeIndex: 0}}}, nil
					}
					return ReviewDecision{Kind: Accept}, nil
				})
			})
			run, err := instance.Refresh(ctx, RefreshOptions{})
			if err != nil {
				t.Fatal(err)
			}
			outcome, err := run.Wait(ctx)
			if err != nil || outcome.Status != RunFailed || len(outcome.Proposals) != 1 {
				t.Fatal("initial conflict run", outcome, err)
			}
			proposalID := outcome.Proposals[0]
			waitWorkerIdle(t, catalog, "run:"+string(run.ID()))
			waitWorkerIdle(t, catalog, "proposal:"+string(proposalID))
			state, err := instance.Proposal(ctx, proposalID)
			if err != nil || state.Status != Conflicted {
				t.Fatal("pending semantic conflict", state, err)
			}
			if pressure == "history-ttl" {
				if _, err = catalog.Collect(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				history, err := instance.pipeline.For("history")
				if err != nil {
					t.Fatal(err)
				}
				snapshots := []SnapshotID{}
				reclaimed := false
				for revision := uint64(0); revision < 10 && !reclaimed; revision++ {
					receipt, err := history.Submit(ctx, Proposal[testValue]{RequestKey: fmt.Sprintf("history-%d", revision), Changes: []Change[testValue]{put("history", strings.Repeat("h", 8<<10), revision)}})
					if err != nil {
						t.Fatal("public budget pressure admission", err)
					}
					published, err := history.WaitProposal(ctx, receipt.ID)
					if err != nil || published.Status != Published {
						t.Fatal("public budget pressure publication", published, err)
					}
					waitWorkerIdle(t, catalog, "proposal:"+string(receipt.ID))
					if err = catalog.options.Store.read(ctx, func(st *storeState) error {
						for _, id := range snapshots {
							if st.Snapshots[id] == nil {
								reclaimed = true
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					snapshots = append(snapshots, published.PublishedSnapshot)
				}
				if !reclaimed {
					t.Fatal("ordinary writes did not exercise budget history reclamation")
				}
			}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				if st.Runs[run.ID()] == nil {
					t.Error("collection removed run needed by pending ingestion proposal")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if _, err = instance.Approve(ctx, Approval{RequestKey: "approve", ProposalID: proposalID, ProposalRevision: state.Submission.Revision, Conflicts: []ConflictRef{{ID: "semantic"}}, Actor: "host", Reason: "accepted exception", ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
				t.Fatal(err)
			}
			published, err := instance.WaitProposal(ctx, proposalID)
			if err != nil || published.Status != Published {
				t.Fatal("retained pending proposal could not publish after approval", published, err)
			}
			waitWorkerIdle(t, catalog, "proposal:"+string(proposalID))
			if ingestions.Load() != 1 {
				t.Fatal("approval replayed ingestion", ingestions.Load())
			}
			view, err := instance.OpenSnapshot(ctx, published.PublishedSnapshot)
			if err != nil {
				t.Fatal(err)
			}
			record, err := view.Get(ctx, "derived")
			if err != nil || record.Value.Text != "input" {
				_ = view.Close()
				t.Fatal(record, err)
			}
			manifest := view.Snapshot().Manifest
			if err = view.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err = catalog.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				if st.Runs[run.ID()] != nil {
					t.Error("resolved proposal kept expired run details protected")
				}
				if len(manifest.Bindings) != 1 || string(st.Sources[manifest.Bindings[0].Revision].Content) != "input" {
					t.Error("run metadata collection removed accepted source evidence")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
