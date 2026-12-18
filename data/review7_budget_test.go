package data

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRefreshRequestReceiptsConsumePipelineBudget(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var ingests atomic.Int32
	catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		policy := defaultRetention()
		policy.Budget.MaxBytes = 32 << 10
		spec.Retention = &policy
		input := retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://receipt-budget", URI: "test://receipt-budget", Content: []byte("small")}})
		original := input.Ingest
		input.Ingest = IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
			ingests.Add(1)
			return original.Ingest(ctx, r)
		})
		spec.Inputs = []Input[string, testValue]{input}
	})
	first, err := instance.Refresh(ctx, RefreshOptions{RequestKey: "warm"})
	if err != nil {
		t.Fatal(err)
	}
	outcome := waitRun(t, first)
	oversized := strings.Repeat("r", 64<<10)
	if run, err := instance.Refresh(ctx, RefreshOptions{RequestKey: oversized}); !errors.Is(err, ErrLimit) {
		bytes := 0
		if readErr := catalog.options.Store.read(ctx, func(st *storeState) error {
			for key, value := range st.Requests {
				bytes += len(key) + len(value)
			}
			return nil
		}); readErr != nil {
			t.Fatal(readErr)
		}
		t.Fatal("cached request receipt exceeded pipeline budget", run, err, "request bytes", bytes)
	}
	if err = catalog.options.Store.read(ctx, func(st *storeState) error {
		if _, ok := st.Requests[addressKey(instance.address)+":refresh:"+oversized]; ok {
			t.Error("rejected request receipt survived")
		}
		if st.Instances[addressKey(instance.address)].Head != outcome.Snapshot {
			t.Error("rejected receipt changed accepted head")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	small, err := instance.Refresh(ctx, RefreshOptions{RequestKey: "small"})
	if err != nil || small.ID() != first.ID() {
		t.Fatal("small cached request failed", small, err)
	}
	retry, err := instance.Refresh(ctx, RefreshOptions{RequestKey: "small"})
	if err != nil || retry.ID() != first.ID() || ingests.Load() != 1 {
		t.Fatal("retained request lost idempotency", retry, err, ingests.Load())
	}
	if _, err = instance.Refresh(ctx, RefreshOptions{RequestKey: "small", Force: true}); !errors.Is(err, ErrConflict) {
		t.Fatal("changed retry did not conflict", err)
	}
}

func TestResolverReplacementAdmissionRespectsPipelineBudget(t *testing.T) {
	t.Parallel()
	for _, size := range []int{8, 64 << 10} {
		name := "small"
		if size > 32<<10 {
			name = "oversized"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			entered := make(chan struct{})
			release := make(chan struct{})
			defer close(release)
			var calls atomic.Int32
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				policy := defaultRetention()
				policy.Budget.MaxBytes = 32 << 10
				spec.Retention = &policy
				spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					calls.Add(1)
					if r.Proposal.RequestKey == "original" {
						return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "replace", ChangeIndex: 0}}}, nil
					}
					close(entered)
					if size > 32<<10 {
						select {
						case <-release:
						case <-ctx.Done():
							return ReviewDecision{}, ctx.Err()
						}
					}
					return ReviewDecision{Kind: Accept}, nil
				})
				spec.Resolver = ResolverFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue], _ []Conflict) (Resolution[testValue], error) {
					replacement := Proposal[testValue]{RequestKey: "replacement", Base: r.Proposal.Base, Changes: []Change[testValue]{put("record", strings.Repeat("x", size), 0)}}
					return Resolution[testValue]{Kind: ReplaceProposal, Proposal: &replacement}, nil
				})
			})
			original := Proposal[testValue]{RequestKey: "original", Changes: []Change[testValue]{put("record", "small", 0)}}
			receipt, err := instance.Submit(ctx, original)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan ProposalState[testValue], 1)
			failure := make(chan error, 1)
			joined := make(chan struct{})
			defer func() {
				cancel()
				select {
				case <-joined:
				case <-time.After(time.Second):
					t.Error("proposal waiter did not stop after cancellation")
				}
			}()
			go func() {
				defer close(joined)
				state, e := instance.WaitProposal(ctx, receipt.ID)
				if e != nil {
					failure <- e
				} else {
					done <- state
				}
			}()
			var state ProposalState[testValue]
			if size > 32<<10 {
				select {
				case <-entered:
					bytes := 0
					if err := catalog.options.Store.read(ctx, func(st *storeState) error {
						encoded, e := json.Marshal(st.Proposals[receipt.ID])
						bytes = len(encoded)
						return e
					}); err != nil {
						t.Fatal(err)
					}
					t.Fatal("oversized replacement reached a second review", bytes)
				case state = <-done:
				case err := <-failure:
					t.Fatal(err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if state.Status != Failed || state.FailureCode != "retention_budget" || calls.Load() != 1 {
					t.Fatal("replacement limit lost terminal outcome", state, calls.Load())
				}
				if state.Submission != receipt || len(state.Proposal.Changes) != 1 || state.Proposal.Changes[0].Record.Value.Text != "small" {
					t.Fatal("rejected replacement changed proposal", state)
				}
			} else {
				select {
				case state = <-done:
				case err := <-failure:
					t.Fatal(err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if state.Status != Published || state.Submission.Revision != 2 || calls.Load() != 2 || get(t, instance, "record").Value.Text != strings.Repeat("x", size) {
					t.Fatal("valid replacement was not published", state, calls.Load())
				}
			}
			retry, err := instance.Submit(ctx, original)
			if err != nil || retry != receipt {
				t.Fatal("replacement lost original receipt", retry, err)
			}
		})
	}
}

func TestInstanceAdmissionRejectsOversizedDurableMetadata(t *testing.T) {
	t.Parallel()
	for _, mode := range []StorageMode{Durable, Cache, Ephemeral} {
		for _, refresh := range []bool{false, true} {
			name := string(mode) + "/acquire"
			if refresh {
				name = string(mode) + "/refresh"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				catalog, ordinary := fixture(t, func(spec *PipelineSpec[string, testValue]) {
					spec.Mode = mode
					policy := defaultRetention()
					policy.Budget.MaxBytes = 32 << 10
					spec.Retention = &policy
					spec.Inputs = []Input[string, testValue]{retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://metadata", URI: "test://metadata", Content: []byte("small")}})}
				})
				run, err := ordinary.Refresh(ctx, RefreshOptions{})
				if err != nil {
					t.Fatal(err)
				}
				waitRun(t, run)
				view, err := ordinary.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
				if err != nil {
					t.Fatal("ordinary instance admission failed", err)
				}
				defer view.Close()
				large, err := ordinary.pipeline.For(strings.Repeat("k", 64<<10))
				if err != nil {
					t.Fatal(err)
				}
				if refresh {
					_, err = large.Refresh(ctx, RefreshOptions{})
				} else {
					var extra *ReadView[testValue]
					extra, err = large.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
					if extra != nil {
						_ = extra.Close()
					}
				}
				if !errors.Is(err, ErrLimit) {
					t.Fatal("instance key exceeded its pipeline metadata budget", err)
				}
				if err = catalog.options.Store.read(ctx, func(st *storeState) error {
					if st.Instances[addressKey(large.address)] != nil {
						t.Error("rejected instance metadata survived admission")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestTinyCacheBudgetCannotReturnCollectedAdmissionHead(t *testing.T) {
	t.Parallel()
	for _, mode := range []StorageMode{Cache, Ephemeral} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Mode = mode
				policy := defaultRetention()
				policy.Budget.MaxBytes = 600
				spec.Retention = &policy
			})
			view, err := instance.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
			if view != nil {
				_ = view.Close()
			}
			if !errors.Is(err, ErrLimit) {
				t.Fatal("tiny budget returned a collected admission head", err)
			}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				if st.Instances[addressKey(instance.address)] != nil || len(st.Snapshots) != 0 {
					t.Error("failed head admission was not atomic")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
