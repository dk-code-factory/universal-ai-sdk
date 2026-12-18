package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type accessSampleKey struct{}

// Observe a completed real transaction for this caller, rather than counting
// context checks. The next caller checkpoint runs after the store mutex drops.
type accessSampleLocker struct {
	fileLocker
	token  *int
	marked bool
	armed  atomic.Bool
	ready  atomic.Bool
}

func (l *accessSampleLocker) acquire(ctx context.Context, write bool) error {
	if err := l.fileLocker.acquire(ctx, write); err != nil {
		return err
	}
	l.marked = ctx.Value(accessSampleKey{}) == l.token
	return nil
}
func (l *accessSampleLocker) release() error {
	err := l.fileLocker.release()
	if err == nil && l.marked && l.armed.CompareAndSwap(true, false) {
		l.ready.Store(true)
	}
	return err
}

type sampledAccessContext struct {
	context.Context
	locker  *accessSampleLocker
	between func() error
	ran     bool
	err     error
}

func (c *sampledAccessContext) Err() error {
	if err := c.Context.Err(); err != nil {
		return err
	}
	if c.locker.ready.CompareAndSwap(true, false) {
		c.ran = true
		c.err = c.between()
	}
	return c.Context.Err()
}

func TestAutomaticAccessSelectionPinsBeforePublicationCollection(t *testing.T) {
	t.Parallel()
	for _, mode := range []StorageMode{Durable, Cache, Ephemeral} {
		for _, consistency := range []ReadConsistency{Latest, ReadYourWrites} {
			t.Run(string(mode)+"/"+string(consistency), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				store, err := OpenFileStore(ctx, filepath.Join(t.TempDir(), "store"), StoreOptions{})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = store.Close() })
				catalog, err := New(Options{Store: store, Namespace: "automatic-access"})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = catalog.Close() })
				firstEntered, secondEntered := make(chan struct{}), make(chan struct{})
				firstRelease, secondRelease := make(chan struct{}), make(chan struct{})
				var firstOnce, secondOnce, firstSeen, secondSeen sync.Once
				unblockFirst := func() { firstOnce.Do(func() { close(firstRelease) }) }
				unblockSecond := func() { secondOnce.Do(func() { close(secondRelease) }) }
				defer unblockFirst()
				defer unblockSecond()
				guard := GuardFunc[string, testValue](func(ctx context.Context, request ReviewRequest[string, testValue]) (ReviewDecision, error) {
					if consistency == ReadYourWrites {
						switch request.Proposal.RequestKey {
						case "own-first":
							firstSeen.Do(func() { close(firstEntered) })
							select {
							case <-firstRelease:
							case <-ctx.Done():
								return ReviewDecision{}, ctx.Err()
							}
						case "own-second":
							secondSeen.Do(func() { close(secondEntered) })
							select {
							case <-secondRelease:
							case <-ctx.Done():
								return ReviewDecision{}, ctx.Err()
							}
						}
					}
					return ReviewDecision{Kind: Accept}, nil
				})
				policy := defaultRetention()
				policy.Snapshots.KeepLast = 0
				role := EditorPolicy()
				role.Scope = Scope{Labels: map[string]string{"team": "red"}}
				pipeline, err := Define(catalog, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Mode: mode, Guard: guard, Roles: map[string]AccessPolicy{"editor": role}, Retention: &policy})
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
				hidden := put("hidden", "secret", 0)
				hidden.Record.Scope = Scope{Labels: map[string]string{"team": "blue"}}
				seed := publish(t, instance, "seed", hidden)
				waitWorkerIdle(t, catalog, "proposal:"+string(seed.Submission.ID))
				access, err := instance.OpenAccess(ctx, AccessOptions{Role: "editor", Freshness: CachedOnly, Consistency: consistency})
				if err != nil {
					t.Fatal(err)
				}
				defer access.Close()
				red := func(key string) Change[testValue] {
					change := put(key, key, 0)
					change.Record.Scope = Scope{Labels: map[string]string{"team": "red"}}
					return change
				}
				var target SnapshotID
				var second Submission
				if consistency == ReadYourWrites {
					tool, err := access.Tool(OpPropose)
					if err != nil {
						t.Fatal(err)
					}
					submit := func(request, key string) Submission {
						t.Helper()
						args, err := json.Marshal(Proposal[testValue]{RequestKey: request, Changes: []Change[testValue]{red(key)}})
						if err != nil {
							t.Fatal(err)
						}
						out, err := tool.Execute(ctx, args)
						if err != nil {
							t.Fatal(err)
						}
						receipt, ok := out.(Submission)
						if !ok {
							t.Fatalf("unexpected receipt %T", out)
						}
						return receipt
					}
					first := submit("own-first", "first")
					second = submit("own-second", "second")
					for _, entered := range []chan struct{}{firstEntered, secondEntered} {
						select {
						case <-entered:
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						}
					}
					unblockFirst()
					state, err := instance.WaitProposal(ctx, first.ID)
					if err != nil || state.Status != Published {
						t.Fatal(state, err)
					}
					target = state.PublishedSnapshot
					waitWorkerIdle(t, catalog, "proposal:"+string(first.ID))
				} else {
					state := publish(t, instance, "host-first", red("first"))
					target = state.PublishedSnapshot
					waitWorkerIdle(t, catalog, "proposal:"+string(state.Submission.ID))
				}
				token := new(int)
				store.mu.Lock()
				locker := &accessSampleLocker{fileLocker: store.lock, token: token}
				locker.armed.Store(true)
				store.lock = locker
				store.mu.Unlock()
				var superseding SnapshotID
				hook := &sampledAccessContext{Context: context.WithValue(ctx, accessSampleKey{}, token), locker: locker}
				hook.between = func() error {
					if consistency == ReadYourWrites {
						unblockSecond()
						state, err := instance.WaitProposal(ctx, second.ID)
						if err != nil {
							return err
						}
						if state.Status != Published {
							return fmt.Errorf("second own proposal ended %s", state.Status)
						}
						superseding = state.PublishedSnapshot
						waitWorkerIdle(t, catalog, "proposal:"+string(second.ID))
					} else {
						state := publish(t, instance, "host-second", red("second"))
						superseding = state.PublishedSnapshot
						waitWorkerIdle(t, catalog, "proposal:"+string(state.Submission.ID))
					}
					_, err := catalog.Collect(ctx)
					return err
				}
				view, err := access.Acquire(hook)
				if view != nil {
					defer view.Close()
				}
				if !hook.ran || hook.err != nil || superseding == "" || superseding == target {
					t.Fatal("publication/collection interleaving absent", hook.ran, hook.err)
				}
				if err != nil {
					t.Fatal("automatic read lost selected snapshot", err)
				}
				if id := view.Snapshot().ID; id != target && id != superseding {
					t.Fatal("unexpected read snapshot", id)
				}
				if record, err := view.Get(ctx, "first"); err != nil || record.Value.Text != "first" {
					t.Fatal(record, err)
				}
				if _, err := view.Get(ctx, "hidden"); !errors.Is(err, ErrNotFound) {
					t.Fatal("automatic update widened scope", err)
				}
				if err := view.Close(); err != nil {
					t.Fatal(err)
				}
				if err := access.Close(); err != nil {
					t.Fatal(err)
				}
				if _, err := catalog.Collect(ctx); err != nil {
					t.Fatal(err)
				}
				if remaining, err := instance.OpenSnapshot(ctx, target); !errors.Is(err, ErrNotFound) {
					if remaining != nil {
						_ = remaining.Close()
					}
					t.Fatal("closed access retained sampled history", err)
				}
			})
		}
	}
}
