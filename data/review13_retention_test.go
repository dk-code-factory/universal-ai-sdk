package data

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRejectedIngestionProposalRetainsRevisionDependencies(t *testing.T) {
	t.Parallel()
	for _, sourceTTL := range []time.Duration{0, time.Nanosecond} {
		t.Run(sourceTTL.String(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			var ingestions atomic.Int32
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				policy := defaultRetention()
				policy.Snapshots.Eviction = CheapestToRebuild
				policy.History.RunDetailsTTL = time.Nanosecond
				policy.History.RejectedProposalTTL = 0
				policy.Sources.UnreferencedTTL = sourceTTL
				spec.Retention = &policy
				input := retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://rejected-run", URI: "test://rejected-run", Content: []byte("input")}})
				ingest := input.Ingest
				input.Ingest = IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
					ingestions.Add(1)
					return ingest.Ingest(ctx, r)
				})
				spec.Inputs = []Input[string, testValue]{input}
				spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					for _, change := range r.Proposal.Changes {
						if change.Record != nil && change.Record.Value.Text == "input" {
							return ReviewDecision{Kind: Reject}, nil
						}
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
				t.Fatal(outcome, err)
			}
			id := outcome.Proposals[0]
			waitWorkerIdle(t, catalog, "run:"+string(run.ID()))
			waitWorkerIdle(t, catalog, "proposal:"+string(id))
			state, err := instance.Proposal(ctx, id)
			if err != nil || state.Status != Rejected {
				t.Fatal(state, err)
			}
			if _, err = catalog.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			replacement := state.Proposal
			replacement.RequestKey = "correct-rejected"
			for j := range replacement.Changes {
				if replacement.Changes[j].Record != nil {
					replacement.Changes[j].Record.Value.Text = "corrected"
				}
			}
			revised, err := instance.ReviseProposal(ctx, id, state.Submission.Revision, replacement)
			if err != nil {
				t.Fatal("retained rejected revision admission", err)
			}
			published, err := instance.WaitProposal(ctx, revised.ID)
			if err != nil || published.Status != Published {
				t.Fatal("retained rejected correction did not publish", published, err)
			}
			waitWorkerIdle(t, catalog, "proposal:"+string(id))
			if ingestions.Load() != 1 {
				t.Fatal("revision replayed ingestion", ingestions.Load())
			}
			view, err := instance.OpenSnapshot(ctx, published.PublishedSnapshot)
			if err != nil {
				t.Fatal(err)
			}
			record, err := view.Get(ctx, "derived")
			if err != nil || record.Value.Text != "corrected" {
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
			if _, err = run.Status(ctx); !errors.Is(err, ErrNotFound) {
				t.Fatal("published revision retained optional run details", err)
			}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				if len(manifest.Bindings) != 1 || string(st.Sources[manifest.Bindings[0].Revision].Content) != "input" {
					t.Error("revision lost captured evidence", manifest)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRejectedBodyCollectionReleasesDependencies(t *testing.T) {
	t.Parallel()
	for _, pressure := range []string{"history-ttl", "pipeline-budget"} {
		t.Run(pressure, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				policy := defaultRetention()
				policy.Snapshots.Eviction = CheapestToRebuild
				policy.Snapshots.KeepLast = 100
				policy.History.RunDetailsTTL = time.Nanosecond
				policy.History.RejectedProposalTTL = time.Nanosecond
				policy.Sources.UnreferencedTTL = time.Nanosecond
				if pressure == "pipeline-budget" {
					policy.History.RejectedProposalTTL = 0
					policy.Budget.MaxBytes = 128 << 10
				}
				spec.Retention = &policy
				spec.Inputs = []Input[string, testValue]{retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://optional-rejection", URI: "test://optional-rejection", Content: []byte("input")}})}
				spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					if r.Origin.RunID != "" {
						return ReviewDecision{Kind: Reject}, nil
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
				t.Fatal(outcome, err)
			}
			id := outcome.Proposals[0]
			waitWorkerIdle(t, catalog, "run:"+string(run.ID()))
			waitWorkerIdle(t, catalog, "proposal:"+string(id))
			state, err := instance.Proposal(ctx, id)
			if err != nil || state.Status != Rejected {
				t.Fatal(state, err)
			}
			var sourceID SourceRevisionID
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				stored := st.Runs[run.ID()]
				if stored == nil || len(stored.Manifest.Bindings) != 1 {
					return ErrNotFound
				}
				sourceID = stored.Manifest.Bindings[0].Revision
				return nil
			}); err != nil {
				t.Fatal(err)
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
				compacted := false
				for revision := uint64(0); revision < 16 && !compacted; revision++ {
					receipt, err := history.Submit(ctx, Proposal[testValue]{RequestKey: fmt.Sprintf("history-%d", revision), Changes: []Change[testValue]{put("history", strings.Repeat("h", 8<<10), revision)}})
					if err != nil {
						t.Fatal("budget pressure admission", err)
					}
					published, err := history.WaitProposal(ctx, receipt.ID)
					if err != nil || published.Status != Published {
						t.Fatal("budget pressure publication", published, err)
					}
					waitWorkerIdle(t, catalog, "proposal:"+string(receipt.ID))
					if err = catalog.options.Store.read(ctx, func(st *storeState) error {
						compacted = st.Proposals[id] == nil
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				}
				if !compacted {
					t.Fatal("ordinary pipeline budget pressure did not compact the optional rejected body")
				}
			}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				if st.Proposals[id] != nil || st.Runs[run.ID()] != nil {
					t.Error("optional body collection retained rejected run dependencies")
				}
				if st.Decisions[id].State != Rejected {
					t.Error("compaction lost the retained rejection receipt")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			state.Proposal.RequestKey = "new-after-compaction"
			if _, err = instance.ReviseProposal(ctx, id, state.Submission.Revision, state.Proposal); !errors.Is(err, ErrNotFound) {
				t.Fatal("collected optional body unexpectedly remained revisable", err)
			}
			if _, err = catalog.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				if st.Sources[sourceID].ID != "" {
					t.Error("collected optional body retained unreferenced captured evidence")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
