package data

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

type retentionReviewSource struct{ revision SourceRevision }

func (s retentionReviewSource) Capture(ctx context.Context, request CaptureRequest) (SourceRevision, error) {
	revision := s.revision
	if request.Selector.Ref != "" {
		revision.Content = []byte(request.Selector.Ref)
	}
	return revision, ctx.Err()
}

func retentionReviewInput(source Source) Input[string, testValue] {
	return Input[string, testValue]{
		ID: "evidence", Revision: "1",
		Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{ID: "evidence", Source: source}}, nil
		},
		Ingest: IngestorFunc[string, testValue](func(_ context.Context, request IngestRequest[string, testValue]) (Proposal[testValue], error) {
			return Proposal[testValue]{Changes: []Change[testValue]{put("derived", string(request.Sources[0].Content), 0)}}, nil
		}),
	}
}

func TestRetentionReviewCurrentHeadsDoNotConsumeHistory(t *testing.T) {
	t.Parallel()
	for _, mode := range []StorageMode{Durable, Cache} {
		t.Run(string(mode), func(t *testing.T) {
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Mode = mode
				spec.Inputs = []Input[string, testValue]{retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://retention", URI: "test://retention"}})}
			})
			history := []SnapshotID{}
			for revision := uint64(0); revision < 5; revision++ {
				state := publish(t, instance, fmt.Sprint(revision), put("host", fmt.Sprint(revision), revision))
				history = append(history, state.PublishedSnapshot)
			}
			ctx := context.Background()
			heads := []SnapshotID{}
			for _, ref := range []string{"branch-a", "branch-b"} {
				run, err := instance.Refresh(ctx, RefreshOptions{Sources: SourceSelection{"evidence": {Ref: ref}}})
				if err != nil {
					t.Fatal(err)
				}
				heads = append(heads, waitRun(t, run).Snapshot)
			}
			if heads[0] == heads[1] {
				t.Fatal("expected distinct current selector heads")
			}
			if mode == Cache {
				view, err := instance.OpenSnapshot(ctx, heads[0])
				if err != nil {
					t.Fatal(err)
				}
				defer view.Close()
			}
			if _, err := catalog.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			for _, id := range append(history, heads...) {
				view, err := instance.OpenSnapshot(ctx, id)
				if err != nil {
					t.Fatalf("current heads consumed the five-snapshot history allowance: %s: %v", id, err)
				}
				_ = view.Close()
			}
		})
	}
}

func TestRetentionReviewDurableRecordPreservesCapturedEvidence(t *testing.T) {
	t.Parallel()
	for _, mode := range []EvidenceMode{CapturedEvidence, ReferenceMetadata} {
		for _, form := range []string{"id", "digest", "git"} {
			t.Run(string(mode)+"/"+form, func(t *testing.T) {
				ctx := context.Background()
				store, err := NewMemoryStore(StoreOptions{})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = store.Close() })
				catalog, err := New(Options{Store: store, Namespace: "retention-evidence"})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = catalog.Close() })
				evidence := completeCapture(SourceRevision{Identity: "test://evidence", URI: "test://evidence", Content: []byte("captured bytes"), CapturedAt: time.Now().Add(-time.Hour), Origin: map[string]string{"git_commit": "retained-commit"}})
				cachePolicy := defaultRetention()
				cachePolicy.Snapshots.KeepLast = 0
				cachePolicy.Sources.UnreferencedTTL = time.Nanosecond
				cachePolicy.History.RunDetailsTTL = time.Nanosecond
				cache, err := Define(catalog, PipelineSpec[string, testValue]{ID: "cache", Revision: "1", Key: StringKey(), Contract: testContract(t), Mode: Cache, Guard: acceptGuard(), Retention: &cachePolicy, Inputs: []Input[string, testValue]{retentionReviewInput(retentionReviewSource{evidence})}})
				if err != nil {
					t.Fatal(err)
				}
				policy := defaultRetention()
				policy.Sources.EvidenceMode = mode
				durable, err := Define(catalog, PipelineSpec[string, testValue]{ID: "durable", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Retention: &policy})
				if err != nil {
					t.Fatal(err)
				}
				if err := catalog.Start(ctx); err != nil {
					t.Fatal(err)
				}
				cached, _ := cache.For("key")
				run, err := cached.Refresh(ctx, RefreshOptions{})
				if err != nil {
					t.Fatal(err)
				}
				cachedSnapshot := waitRun(t, run).Snapshot
				instance, _ := durable.For("key")
				revision := string(evidence.ID)
				if form == "digest" {
					revision = evidence.Digest
				} else if form == "git" {
					revision = evidence.Origin["git_commit"]
				}
				change := put("decision", "curated", 0)
				change.Record.Sources = []SourceRef{{URI: evidence.URI, Revision: revision}}
				publish(t, instance, "curated", change)
				if _, err := catalog.Collect(ctx); err != nil {
					t.Fatal(err)
				}
				if view, err := cached.OpenSnapshot(ctx, cachedSnapshot); !errors.Is(err, ErrNotFound) {
					if view != nil {
						_ = view.Close()
					}
					t.Fatalf("cache snapshot was not collected: %v", err)
				}
				if err := store.read(ctx, func(state *storeState) error {
					retained, ok := state.Sources[evidence.ID]
					if !ok {
						t.Fatal("durable record lost its recognized captured revision")
					}
					if mode == CapturedEvidence && (!bytes.Equal(retained.Content, evidence.Content) || retained.ContentOmitted) {
						t.Fatal("durable record lost captured supporting content")
					}
					if mode == ReferenceMetadata && (len(retained.Content) != 0 || !retained.ContentOmitted) {
						t.Fatal("metadata-only evidence retained content")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				run, err = cached.Refresh(ctx, RefreshOptions{Sources: SourceSelection{"evidence": {Revision: evidence.ID}}})
				if mode == ReferenceMetadata {
					if !errors.Is(err, ErrStale) {
						t.Fatalf("metadata-only capture could be replayed: %v", err)
					}
				} else {
					if err != nil {
						t.Fatal("retained captured evidence could not be replayed", err)
					}
					waitRun(t, run)
				}
				state := publish(t, instance, "retract", Change[testValue]{Kind: RetractSource, SourceRevision: evidence.ID})
				view, err := instance.OpenSnapshot(ctx, state.PublishedSnapshot)
				if err != nil {
					t.Fatal(err)
				}
				defer view.Close()
				if _, err := view.Get(ctx, "decision"); !errors.Is(err, ErrNotFound) {
					t.Fatalf("recognized captured support could not be retracted: %v", err)
				}
			})
		}
	}
}

func TestRetentionReviewCarriedRecordRetainsDecisionAndApproval(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		policy := defaultRetention()
		policy.Snapshots.KeepLast = 0
		policy.Snapshots.Eviction = CheapestToRebuild
		policy.History.DecisionTTL = time.Nanosecond
		spec.Retention = &policy
		spec.Guard = GuardFunc[string, testValue](func(_ context.Context, request ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if request.Proposal.RequestKey == "approved-record" && len(request.Grants) == 0 {
				return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "semantic", ChangeIndex: 0}}}, nil
			}
			return ReviewDecision{Kind: Accept}, nil
		})
	})
	receipt, err := instance.Submit(ctx, Proposal[testValue]{RequestKey: "approved-record", Changes: []Change[testValue]{put("a", "approved", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	state, err := instance.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Conflicted {
		t.Fatal(state, err)
	}
	grant, err := instance.Approve(ctx, Approval{RequestKey: "approve", ProposalID: receipt.ID, ProposalRevision: state.Submission.Revision, Conflicts: []ConflictRef{{ID: "semantic"}}, Actor: "host", Reason: "Accept the semantic exception", ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	state, err = instance.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Published {
		t.Fatal(state, err)
	}
	publish(t, instance, "unrelated", put("b", "unrelated", 0))
	if _, err := catalog.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	state, err = instance.Proposal(ctx, receipt.ID)
	if err != nil || !state.HistoryPruned || state.Status != Published {
		t.Fatal("carried record lost its compact decision receipt", state, err)
	}
	if err := catalog.options.Store.read(ctx, func(store *storeState) error {
		decision := store.Decisions[receipt.ID]
		if len(decision.Grants) != 1 || decision.Grants[0].ID != grant.ID {
			t.Fatal("carried record lost its exact approval")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	publish(t, instance, "replace", put("a", "new revision", 1))
	if _, err := catalog.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := instance.Proposal(ctx, receipt.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unreferenced receipt did not expire: %v", err)
	}
}

func TestRetentionReviewRankingAndProtectionRecheck(t *testing.T) {
	t.Parallel()
	for _, pinCandidate := range []bool{false, true} {
		t.Run(fmt.Sprint("pin=", pinCandidate), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var instance *Instance[string, testValue]
			var pin *Pin
			enabled, called := false, false
			catalog, created := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				policy := defaultRetention()
				policy.Snapshots.KeepLast = 2
				policy.Snapshots.Rank = func(info SnapshotInfo) float64 {
					if info.Revision != 2 {
						return 0
					}
					if enabled {
						called = true
						if pinCandidate && pin == nil {
							view, err := instance.OpenSnapshot(ctx, info.ID)
							if err != nil {
								t.Fatal(err)
							}
							pin, err = view.Pin(ctx, "rank callback evidence")
							_ = view.Close()
							if err != nil {
								t.Fatal(err)
							}
						}
					}
					return -1
				}
				spec.Retention = &policy
			})
			instance = created
			publish(t, instance, "one", put("a", "one", 0))
			middle := publish(t, instance, "two", put("a", "two", 1))
			publish(t, instance, "three", put("a", "three", 2))
			enabled = true
			if _, err := catalog.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			if pin != nil {
				defer pin.Close()
			}
			if !called {
				t.Fatal("configured ranking callback was not used")
			}
			view, err := instance.OpenSnapshot(ctx, middle.PublishedSnapshot)
			if pinCandidate {
				if err != nil {
					t.Fatal("collector did not recheck the callback's new pin", err)
				}
				_ = view.Close()
			} else if !errors.Is(err, ErrNotFound) {
				if view != nil {
					_ = view.Close()
				}
				t.Fatalf("custom ranking did not select the newer historical snapshot: %v", err)
			}
		})
	}
}

func retentionReviewDisk(t *testing.T, directory string) (*Store, *Catalog, *Instance[string, testValue]) {
	t.Helper()
	ctx := context.Background()
	store, err := OpenFileStore(ctx, directory, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	catalog, err := New(Options{Store: store, Namespace: "retention-crash"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = catalog.Close() })
	policy := defaultRetention()
	policy.Snapshots.KeepLast = 0
	policy.Snapshots.Eviction = CheapestToRebuild
	policy.Pins = PinPolicy{LeaseDuration: 2 * time.Second, RenewEvery: 500 * time.Millisecond}
	pipeline, err := Define(catalog, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Retention: &policy})
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.Start(ctx); err != nil {
		t.Fatal(err)
	}
	instance, err := pipeline.For("key")
	if err != nil {
		t.Fatal(err)
	}
	return store, catalog, instance
}

func TestRetentionReviewExpiredCrashedOwnerPin(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("local file store requires Linux")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if os.Getenv("DATA_RETENTION_REVIEW_CHILD") == "1" {
		_, _, instance := retentionReviewDisk(t, os.Getenv("DATA_RETENTION_REVIEW_DIRECTORY"))
		view, err := instance.OpenSnapshot(ctx, SnapshotID(os.Getenv("DATA_RETENTION_REVIEW_SNAPSHOT")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := view.Pin(ctx, "crashed evidence"); err != nil {
			t.Fatal(err)
		}
		_ = view.Close()
		// Terminate without closing the named pin, catalog, or store.
		os.Exit(0)
	}
	directory := filepath.Join(t.TempDir(), "store")
	store, catalog, instance := retentionReviewDisk(t, directory)
	old := publish(t, instance, "old", put("a", "old", 0))
	publish(t, instance, "new", put("a", "new", 1))
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRetentionReviewExpiredCrashedOwnerPin$", "-test.timeout=8s")
	child.Env = append(os.Environ(), "DATA_RETENTION_REVIEW_CHILD=1", "DATA_RETENTION_REVIEW_DIRECTORY="+directory, "DATA_RETENTION_REVIEW_SNAPSHOT="+string(old.PublishedSnapshot), "GORACE="+os.Getenv("GORACE")+" atexit_sleep_ms=0")
	if output, err := child.CombinedOutput(); err != nil {
		t.Fatalf("crashed-owner fixture: %v: %s", err, output)
	}
	if _, err := catalog.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	view, err := instance.OpenSnapshot(ctx, old.PublishedSnapshot)
	if err != nil {
		t.Fatal("crashed owner's unexpired pin was not protected", err)
	}
	_ = view.Close()
	crashed := []string{}
	if err := store.update(ctx, func(state *storeState) error {
		for id, pin := range state.Pins {
			if pin.Name == "crashed evidence" {
				crashed = append(crashed, id)
				pin.Expires = time.Now().Add(-time.Second)
				state.Pins[id] = pin
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(crashed) != 1 {
		t.Fatalf("expected one persisted crashed-owner pin, found %d", len(crashed))
	}
	if _, err := catalog.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := instance.OpenSnapshot(ctx, old.PublishedSnapshot); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired crashed-owner pin retained optional history: %v", err)
	}
	if err := store.read(ctx, func(state *storeState) error {
		if _, exists := state.Pins[crashed[0]]; exists {
			t.Fatal("expired crashed-owner lease remained stored")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRetentionReviewHostEvidencePinsExactUpstreamSnapshot(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	catalog, err := New(Options{Store: store, Namespace: "retention-upstream"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = catalog.Close() })
	policy := defaultRetention()
	policy.Snapshots.KeepLast = 0
	policy.Snapshots.Eviction = CheapestToRebuild
	spec := PipelineSpec[string, testValue]{ID: "upstream", Revision: "1", Key: StringKey(), Contract: testContract(t), Mode: Cache, Guard: acceptGuard(), Retention: &policy}
	upstreamPipeline, err := Define(catalog, spec)
	if err != nil {
		t.Fatal(err)
	}
	upstream, err := upstreamPipeline.For("key")
	if err != nil {
		t.Fatal(err)
	}
	spec.ID = "bridge"
	spec.Inputs = []Input[string, testValue]{retentionReviewInput(PipelineSource(upstream, AcquireOptions{Freshness: CachedOnly}))}
	bridgePipeline, err := Define(catalog, spec)
	if err != nil {
		t.Fatal(err)
	}
	spec.ID = "durable"
	spec.Mode = Durable
	spec.Inputs = nil
	durablePipeline, err := Define(catalog, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.Start(ctx); err != nil {
		t.Fatal(err)
	}
	old := publish(t, upstream, "old", put("a", "original", 0))
	bridge, _ := bridgePipeline.For("key")
	run, err := bridge.Refresh(ctx, RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	bridgeSnapshot := waitRun(t, run).Snapshot
	derived := get(t, bridge, "derived")
	durable, _ := durablePipeline.For("key")
	change := put("decision", "curated", 0)
	change.Record.Sources = derived.Sources
	publish(t, durable, "curated", change)
	publish(t, upstream, "new", put("a", "replacement", 1))
	// The first pass removes bridge history; the second must protect the exact
	// upstream snapshot solely through the durable record's captured support.
	for n := 0; n < 2; n++ {
		if _, err := catalog.Collect(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if view, err := bridge.OpenSnapshot(ctx, bridgeSnapshot); !errors.Is(err, ErrNotFound) {
		if view != nil {
			_ = view.Close()
		}
		t.Fatalf("bridge snapshot survived collection: %v", err)
	}
	view, err := upstream.OpenSnapshot(ctx, old.PublishedSnapshot)
	if err != nil {
		t.Fatal("captured record evidence lost its exact upstream snapshot", err)
	}
	record, err := view.Get(ctx, "a")
	_ = view.Close()
	if err != nil || record.Value.Text != "original" {
		t.Fatal(record, err)
	}
	publish(t, durable, "remove", Change[testValue]{Kind: Delete, Key: "decision", ExpectedRevision: 1})
	for n := 0; n < 2; n++ {
		if _, err := catalog.Collect(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := upstream.OpenSnapshot(ctx, old.PublishedSnapshot); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unreferenced upstream snapshot did not become collectible: %v", err)
	}
}
