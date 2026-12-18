package data

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGuardFeedbackRespectsRetentionBudget(t *testing.T) {
	t.Parallel()
	for _, kind := range []ReviewKind{Accept, Reject, RequestChanges, ReportConflict} {
		t.Run(string(kind), func(t *testing.T) {
			const budget = 32 << 10
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				policy := defaultRetention()
				policy.Budget.MaxBytes = budget
				spec.Retention = &policy
				spec.Guard = GuardFunc[string, testValue](func(_ context.Context, request ReviewRequest[string, testValue]) (ReviewDecision, error) {
					if request.Proposal.RequestKey != "oversized" {
						return ReviewDecision{Kind: Accept}, nil
					}
					return ReviewDecision{Kind: kind, Reason: strings.Repeat("x", 64<<10), Repairs: []RepairRequest{{ChangeIndex: 0, Correction: "correct value"}}, Conflicts: []Conflict{{ID: "semantic", ChangeIndex: 0}}}, nil
				})
			})
			first := publish(t, instance, "seed", put("seed", "original", 0))
			second := publish(t, instance, "newer", put("seed", "retained", 1))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			view, err := instance.OpenSnapshot(ctx, first.PublishedSnapshot)
			if err != nil {
				t.Fatal(err)
			}
			defer view.Close()
			history := []SnapshotID{}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				for id := range st.Snapshots {
					history = append(history, id)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			proposal := Proposal[testValue]{RequestKey: "oversized", Changes: []Change[testValue]{put("new", "unpublished", 0)}}
			receipt, err := instance.Submit(ctx, proposal)
			if err != nil {
				t.Fatal(err)
			}
			state, err := instance.WaitProposal(ctx, receipt.ID)
			if err != nil || state.FailureCode != "retention_budget" || state.Status == Queued || state.Status == Reviewing || state.Status == ChangesRequested || state.Status == Conflicted || state.Status == Published {
				t.Fatal("oversized feedback did not finish within its budget", state.Status, state.FailureCode, err)
			}
			if state.Decision.Reason != "" || state.PublishedSnapshot != "" {
				t.Fatal("unretained feedback or publication escaped the budget")
			}
			if err = catalog.options.Store.read(ctx, func(st *storeState) error {
				if size := pipelineBytes(st, instance.address); size > budget {
					t.Errorf("pipeline grew beyond retention budget: %d > %d", size, budget)
				}
				if st.Instances[addressKey(instance.address)].Head != second.PublishedSnapshot || st.Snapshots[first.PublishedSnapshot] == nil {
					t.Error("budget failure changed durable head or pinned history")
				}
				for _, id := range history {
					if st.Snapshots[id] == nil {
						t.Error("failed full-feedback reclamation discarded optional history", id)
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if get(t, instance, "seed").Value.Text != "retained" {
				t.Fatal("accepted record changed")
			}
			retry, err := instance.Submit(ctx, proposal)
			if err != nil || retry != receipt {
				t.Fatal("budget failure lost its retry receipt", retry, err)
			}
			proposal.Changes[0].Record.Value.Text = "different"
			if _, err = instance.Submit(ctx, proposal); !errors.Is(err, ErrConflict) {
				t.Fatal("changed retry did not conflict", err)
			}
		})
	}
}

func TestTerminalFeedbackRespectsStoreTransactionLimit(t *testing.T) {
	t.Parallel()
	for name, options := range map[string]StoreOptions{"transaction": {MaxTransactionBytes: 16 << 10}, "store": {MaxBytes: 16 << 10}} {
		t.Run(name, func(t *testing.T) {
			store, err := NewMemoryStore(options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			catalog, err := New(Options{Store: store, Namespace: "budget"})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = catalog.Close() })
			pipeline, err := Define(catalog, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: GuardFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue]) (ReviewDecision, error) {
				return ReviewDecision{Kind: Reject, Reason: strings.Repeat("x", 64<<10)}, nil
			})})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err = catalog.Start(ctx); err != nil {
				t.Fatal(err)
			}
			instance, err := pipeline.For("key")
			if err != nil {
				t.Fatal(err)
			}
			proposal := Proposal[testValue]{RequestKey: "receipt", Changes: []Change[testValue]{put("record", "value", 0)}}
			receipt, err := instance.Submit(ctx, proposal)
			if err != nil {
				t.Fatal(err)
			}
			state, err := instance.WaitProposal(ctx, receipt.ID)
			if err != nil || state.FailureCode != "retention_budget" || !state.HistoryPruned {
				t.Fatal("transaction limit left admitted work unfinished", state.Status, state.FailureCode, err)
			}
			retry, err := instance.Submit(ctx, proposal)
			if err != nil || retry != receipt {
				t.Fatal("compact transaction lost receipt", retry, err)
			}
		})
	}
}

func TestCompactOutcomePreservesCancellationAndInterruption(t *testing.T) {
	t.Parallel()
	for _, status := range []ProposalStatus{Cancelled, Interrupted} {
		t.Run(string(status), func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, _ ReviewRequest[string, testValue]) (ReviewDecision, error) {
					calls.Add(1)
					close(entered)
					select {
					case <-release:
					case <-ctx.Done():
					}
					return ReviewDecision{Kind: Accept}, nil
				})
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			proposal := Proposal[testValue]{RequestKey: "receipt", Changes: []Change[testValue]{put("record", "value", 0)}}
			receipt, err := instance.Submit(ctx, proposal)
			if err != nil {
				t.Fatal(err)
			}
			waitSignal(t, entered)
			code := ""
			if status == Interrupted {
				code = "catalog_closed"
			}
			if err = catalog.options.Store.update(ctx, func(st *storeState) error {
				st.Proposals[receipt.ID].Fence++
				return retainProposalOutcome(st, receipt.ID, status, ReviewDecision{Kind: Accept, Reason: strings.Repeat("x", 64<<10)}, code, 1, true)
			}); err != nil {
				t.Fatal(err)
			}
			close(release)
			waitWorkerIdle(t, catalog, "proposal:"+string(receipt.ID))
			state, err := instance.WaitProposal(ctx, receipt.ID)
			wantCode := "retention_budget"
			if code != "" {
				wantCode = code
			}
			if err != nil || state.Status != status || state.FailureCode != wantCode || !state.HistoryPruned || calls.Load() != 1 {
				t.Fatal("compact receipt lost terminal meaning", state, calls.Load(), err)
			}
			retry, err := instance.Submit(ctx, proposal)
			if err != nil || retry != receipt {
				t.Fatal("compact receipt lost request identity", retry, err)
			}
		})
	}
}

func TestOutcomeBudgetPreservesPublishedApprovals(t *testing.T) {
	t.Parallel()
	catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		policy := defaultRetention()
		policy.Budget.MaxBytes = 32 << 10
		spec.Retention = &policy
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, request ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if request.Proposal.RequestKey == "seed" {
				return ReviewDecision{Kind: Accept}, nil
			}
			record, err := request.Current.Get(ctx, "record")
			if err != nil {
				return ReviewDecision{}, err
			}
			return ReviewDecision{Kind: ReportConflict, Reason: "requires approval", Conflicts: []Conflict{{ID: "semantic", ChangeIndex: 0, Records: []ConflictRecord{{ID: record.ID, Revision: record.Revision}}}}}, nil
		})
	})
	publish(t, instance, "seed", put("record", "original", 0))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	receipt, err := instance.Submit(ctx, Proposal[testValue]{RequestKey: "approved", Changes: []Change[testValue]{put("record", "approved", 1)}})
	if err != nil {
		t.Fatal(err)
	}
	state, err := instance.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Conflicted {
		t.Fatal(state, err)
	}
	conflict := state.Decision.Conflicts[0]
	_, err = instance.Approve(ctx, Approval{RequestKey: "oversized-approval", ProposalID: receipt.ID, ProposalRevision: receipt.Revision, Conflicts: []ConflictRef{{ID: conflict.ID, Records: conflict.Records}}, Actor: "host", Reason: strings.Repeat("x", 64<<10), ExpiresAt: time.Now().Add(time.Hour)})
	if !errors.Is(err, ErrLimit) {
		t.Fatal("oversized approval escaped retention budget", err)
	}
	if err = catalog.options.Store.read(ctx, func(st *storeState) error {
		p := st.Proposals[receipt.ID]
		if p.State.Status != Conflicted || len(p.Grants) != 0 || len(st.Decisions[receipt.ID].Grants) != 0 {
			t.Fatal("rejected approval changed durable conflict or grants")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	grant, err := instance.Approve(ctx, Approval{RequestKey: "approval", ProposalID: receipt.ID, ProposalRevision: receipt.Revision, Conflicts: []ConflictRef{{ID: conflict.ID, Records: conflict.Records}}, Actor: "host", Reason: "approved", ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	state, err = instance.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Published {
		t.Fatal(state, err)
	}
	if err = catalog.options.Store.update(ctx, func(st *storeState) error {
		if err := retainProposalOutcome(st, receipt.ID, Failed, ReviewDecision{}, "retention_budget", 1, true); !errors.Is(err, ErrConflict) {
			t.Fatal("published evidence accepted compaction", err)
		}
		decision := st.Decisions[receipt.ID]
		if decision.State != Published || decision.Snapshot != state.PublishedSnapshot || len(decision.Grants) != 1 || decision.Grants[0].ID != grant.ID {
			t.Fatal("published decision or approval evidence changed", decision)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
