package data

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestHostRevisionCorrectsIngestionClaims(t *testing.T) {
	t.Parallel()
	for _, status := range []ReviewKind{ReportConflict, Reject} {
		for _, rename := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/rename=%t", status, rename), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				file := filepath.Join(t.TempDir(), "source")
				if err := os.WriteFile(file, []byte("captured"), 0600); err != nil {
					t.Fatal(err)
				}
				var ingestions, correctedReviews atomic.Int32
				catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
					input := fileInput(file, nil)
					input.Ingest = IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
						ingestions.Add(1)
						change := put("a", "derived", 0)
						change.Record.Sources = []SourceRef{{URI: "claim:X"}}
						return Proposal[testValue]{Changes: []Change[testValue]{change}}, nil
					})
					spec.Inputs = []Input[string, testValue]{input}
					spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
						if r.Origin.RunID == "" {
							return ReviewDecision{Kind: Accept}, nil
						}
						corrected := false
						for _, change := range r.Proposal.Changes {
							if change.Record != nil {
								for _, ref := range change.Record.Sources {
									if ref.URI == "claim:Y" {
										corrected = true
									}
									if ref.URI == "claim:X" {
										return ReviewDecision{Kind: status, Conflicts: []Conflict{{ID: "citation", ChangeIndex: 0}}}, nil
									}
								}
							}
						}
						if corrected {
							correctedReviews.Add(1)
							return ReviewDecision{Kind: Accept}, nil
						}
						return ReviewDecision{Kind: Reject}, nil
					})
				})
				host := put("a", "host", 0)
				host.Record.Sources = []SourceRef{{URI: "claim:host"}}
				publish(t, instance, "host", host)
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
				if err != nil || state.Status != Conflicted && state.Status != Rejected {
					t.Fatal(state, err)
				}
				replacement := state.Proposal
				replacement.RequestKey = "host-correction"
				key := "a"
				if rename {
					key = "renamed"
				}
				for n := range replacement.Changes {
					change := &replacement.Changes[n]
					if change.Kind != Put {
						continue
					}
					change.Record.Key = key
					for j := range change.Record.Sources {
						if change.Record.Sources[j].URI == "claim:X" {
							change.Record.Sources[j] = SourceRef{URI: "claim:Y"}
						}
					}
				}
				revised, err := instance.ReviseProposal(ctx, id, state.Submission.Revision, replacement)
				if err != nil {
					t.Fatal(err)
				}
				published, err := instance.WaitProposal(ctx, revised.ID)
				if err != nil || published.Status != Published {
					t.Fatal(published, err)
				}
				waitWorkerIdle(t, catalog, "proposal:"+string(id))
				record := get(t, instance, key)
				seen := map[string]bool{}
				for _, ref := range record.Sources {
					seen[ref.URI] = true
				}
				if seen["claim:X"] || !seen["claim:Y"] || !seen["claim:host"] || !seen[(&url.URL{Scheme: "file", Path: file}).String()] || len(record.Sources) != 3 {
					t.Fatal("published claims differ from host replacement or lost captured/other-writer evidence", record.Sources)
				}
				if ingestions.Load() != 1 || correctedReviews.Load() != 1 {
					t.Fatal("replacement replayed ingestion or skipped guard", ingestions.Load(), correctedReviews.Load())
				}
				retry, err := instance.ReviseProposal(ctx, id, state.Submission.Revision, replacement)
				if err != nil || retry != revised {
					t.Fatal("idempotent replacement receipt", retry, revised, err)
				}
			})
		}
	}
}
