package data

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetainedOutcomeRetrySurvivesCompatibleDefinitionRevision(t *testing.T) {
	t.Parallel()
	for _, want := range []ProposalStatus{Published, Rejected, ChangesRequested, Conflicted, Failed, Cancelled, Interrupted} {
		t.Run(string(want), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			store, err := NewMemoryStore(StoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			open := func(revision string, guard Guard[string, testValue]) (*Catalog, *Instance[string, testValue]) {
				t.Helper()
				c, err := New(Options{Store: store, Namespace: "terminal-retries"})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = c.Close() })
				p, err := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: revision, Key: StringKey(), Contract: testContract(t), Guard: guard})
				if err != nil {
					t.Fatal(err)
				}
				if err = c.Start(ctx); err != nil {
					t.Fatal(err)
				}
				i, err := p.For("key")
				if err != nil {
					t.Fatal(err)
				}
				return c, i
			}
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			old, first := open("1", GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
				switch want {
				case Rejected:
					return ReviewDecision{Kind: Reject, Reason: "retained rejection"}, nil
				case ChangesRequested:
					return ReviewDecision{Kind: RequestChanges, Repairs: []RepairRequest{{ChangeIndex: 0, Correction: "revise value"}}}, nil
				case Conflicted:
					return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "semantic", Reason: "host decision required", ChangeIndex: 0}}}, nil
				case Failed:
					return ReviewDecision{}, errors.New("guard failed")
				case Cancelled, Interrupted:
					close(entered)
					select {
					case <-release:
					case <-ctx.Done():
						return ReviewDecision{}, ctx.Err()
					}
				}
				return ReviewDecision{Kind: Accept, Reason: "retained acceptance"}, nil
			}))
			proposal := Proposal[testValue]{RequestKey: "original", Changes: []Change[testValue]{put("record", "original", 0)}}
			receipt, err := first.Submit(ctx, proposal)
			if err != nil {
				t.Fatal(err)
			}
			if want == Cancelled || want == Interrupted {
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if want == Cancelled {
					if err = first.CancelProposal(ctx, receipt.ID); err != nil {
						t.Fatal(err)
					}
					unblock()
				} else {
					if err = old.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			state, err := first.WaitProposal(ctx, receipt.ID)
			if err != nil || state.Status != want {
				t.Fatal("initial outcome", state, err)
			}
			if err = old.Close(); err != nil {
				t.Fatal(err)
			}
			before, err := first.Proposal(ctx, receipt.ID)
			if err != nil {
				t.Fatal(err)
			}
			var beforeFence uint64
			if err = store.read(ctx, func(st *storeState) error { beforeFence = st.Proposals[receipt.ID].Fence; return nil }); err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int32
			current, second := open("2", GuardFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue]) (ReviewDecision, error) {
				calls.Add(1)
				return ReviewDecision{Kind: Accept}, nil
			}))
			retry, err := second.Submit(ctx, proposal)
			if err != nil || retry != receipt {
				t.Fatal("retained receipt", retry, err)
			}
			waitWorkerIdle(t, current, "proposal:"+string(receipt.ID))
			after, err := second.Proposal(ctx, receipt.ID)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(after, before) {
				t.Errorf("identical retry rewrote retained outcome: before=%+v after=%+v", before, after)
			}
			if err = store.read(ctx, func(st *storeState) error {
				if st.Proposals[receipt.ID].Fence != beforeFence {
					t.Error("retry changed retained proposal fence")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 0 {
				t.Fatal("retry repeated guard under new revision", calls.Load())
			}
			changed := proposal
			changed.Changes = []Change[testValue]{put("record", "different", 0)}
			if _, err = second.Submit(ctx, changed); !errors.Is(err, ErrConflict) {
				t.Fatal("changed request was not rejected", err)
			}
			fresh, err := second.Submit(ctx, Proposal[testValue]{RequestKey: "fresh", Changes: []Change[testValue]{put("fresh", "new revision", 0)}})
			if err != nil {
				t.Fatal(err)
			}
			freshState, err := second.WaitProposal(ctx, fresh.ID)
			if err != nil || freshState.Status != Published || calls.Load() != 1 {
				t.Fatal("fresh work did not use current guard", freshState, err, calls.Load())
			}
			if want == Published {
				// A persisted pre-review job still invalidates before model work when its
				// definition changes. Simulate this recoverable queued crash boundary.
				queuedID := ProposalID(newID())
				if err = store.update(ctx, func(st *storeState) error {
					p := copyJSON(st.Proposals[receipt.ID])
					p.State.Submission.ID = queuedID
					p.State.Proposal.RequestKey = "old-queued"
					p.State.Status = Queued
					p.State.Decision = ReviewDecision{}
					p.State.PublishedSnapshot = ""
					p.State.FailureCode = ""
					p.Digest = digest([]any{p.State.Proposal, p.Origin, p.Authority})
					p.Receipts = map[string]storedReceipt{"old-queued": {Digest: p.Digest, Submission: p.State.Submission, Base: p.State.Proposal.Base}}
					st.Proposals[queuedID] = p
					st.Requests[addressKey(second.address)+":proposal:old-queued"] = string(queuedID)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				second.review(queuedID)
				queued, err := second.Proposal(ctx, queuedID)
				if err != nil || queued.Status != Interrupted || queued.FailureCode != "definition_changed" || calls.Load() != 1 {
					t.Fatal("old queued work did not invalidate before review", queued, err, calls.Load())
				}
			}
		})
	}
}
