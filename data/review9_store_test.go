package data

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestStoreAdmissionAllowsProposalClaim(t *testing.T) {
	t.Parallel()
	const maximum = 16 << 10
	fixture := func(padding int, wait bool) bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		store, err := NewMemoryStore(StoreOptions{MaxBytes: maximum})
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		c, err := New(Options{Store: store, Namespace: "global-budget"})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		p, err := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: GuardFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue]) (ReviewDecision, error) {
			return ReviewDecision{Kind: Reject}, nil
		})})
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
		change := put("record", "value", 0)
		change.Record.Context = strings.Repeat("x", padding)
		receipt, err := i.Submit(ctx, Proposal[testValue]{RequestKey: "boundary", Changes: []Change[testValue]{change}})
		if errors.Is(err, ErrLimit) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		if wait {
			state, err := i.WaitProposal(ctx, receipt.ID)
			if err != nil {
				t.Fatalf("admitted padding=%d proposal remains %s: %v", padding, state.Status, err)
			}
			if state.Status == Queued || state.Status == Reviewing {
				t.Fatalf("nonterminal admitted proposal: %s", state.Status)
			}
		}
		return true
	}
	lo, hi := 0, maximum
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if fixture(mid, false) {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	t.Logf("largest admitted payload near %d", lo)
	admitted := 0
	for padding := lo + 8; padding >= lo-8; padding-- {
		if fixture(padding, true) {
			admitted++
		}
	}
	if admitted == 0 {
		t.Fatal("boundary search admitted no control")
	}
}

func TestStoreReservesClaimCapacityAcrossManifestGrowth(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := NewMemoryStore(StoreOptions{MaxBytes: 64 << 10, MaxTransactionBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Now().UTC()
	if err = store.update(ctx, func(st *storeState) error {
		st.Proposals["proposal"] = &storedProposal{Owner: strings.Repeat("o", 32), State: ProposalState[json.RawMessage]{Submission: Submission{ID: "proposal", Revision: 1}, Proposal: Proposal[json.RawMessage]{RequestKey: "request", Changes: []Change[json.RawMessage]{{Kind: Put, Key: "record", Record: &Record[json.RawMessage]{Key: "record", Context: strings.Repeat("x", 1500), Value: json.RawMessage(`{}`)}}}}, Status: Queued, CreatedAt: now, UpdatedAt: now}}
		return nil
	}); err != nil {
		t.Fatal("initial queued job", err)
	}
	claim := func() error {
		return store.update(ctx, func(st *storeState) error {
			p := st.Proposals["proposal"]
			p.State.Status = Reviewing
			p.Fence++
			p.Lease = time.Now().Add(time.Minute)
			p.State.UpdatedAt = time.Now()
			return nil
		})
	}
	rejected := false
	for n := 0; n < 32; n++ {
		key := strings.Repeat("k", 200) + strconv.Itoa(n)
		err = store.update(ctx, func(st *storeState) error { st.Requests[key] = "receipt"; return nil })
		if errors.Is(err, ErrLimit) {
			rejected = true
			if err = store.read(ctx, func(st *storeState) error {
				if _, ok := st.Requests[key]; ok {
					t.Error("rejected manifest growth persisted")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err = claim(); err != nil {
			t.Fatalf("small admission stranded an earlier job after %d entries: %v", n+1, err)
		}
		if err = store.update(ctx, func(st *storeState) error {
			p := st.Proposals["proposal"]
			p.State.Status = Queued
			p.Lease = time.Time{}
			p.State.UpdatedAt = now
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if !rejected {
		t.Fatal("manifest never reached transaction boundary")
	}
	if err = claim(); err != nil {
		t.Fatal("last admitted job cannot claim", err)
	}
}

func TestStoreLifecycleCapacityAtByteBoundary(t *testing.T) {
	t.Parallel()
	stamp := time.Date(2000, 1, 1, 0, 0, 0, 999999999, time.FixedZone("wide", 3600))
	cases := []struct {
		name          string
		seed, advance func(*storeState)
	}{
		{"proposal", func(st *storeState) {
			st.Proposals["p"] = &storedProposal{State: ProposalState[json.RawMessage]{Status: Queued}}
		}, func(st *storeState) {
			p := st.Proposals["p"]
			p.State.Status = Reviewing
			p.Lease = stamp
			p.State.UpdatedAt = stamp
			p.Fence = ^uint64(0)
		}},
		{"run", func(st *storeState) { st.Runs["r"] = &storedRun{Outcome: RunOutcome{ID: "r", Status: RunQueued}} }, func(st *storeState) {
			r := st.Runs["r"]
			r.Outcome.Status = RunInterrupted
			r.Outcome.FailureCode = "worker_lease_expired"
			r.Lease = stamp
			r.UpdatedAt = stamp
			r.Fence = ^uint64(0)
		}},
		{"pin", func(st *storeState) { st.Pins["pin"] = storedPin{Snapshot: "snapshot", Owner: "owner", Name: "read"} }, func(st *storeState) { p := st.Pins["pin"]; p.Expires = stamp; st.Pins["pin"] = p }},
		{"instance", func(st *storeState) { st.Instances["instance"] = &storedInstance{} }, func(st *storeState) {
			st.Instances["instance"].LastAccess = stamp
			st.Instances["instance"].LastSuccess = stamp
		}},
		{"snapshot", func(st *storeState) { st.Snapshots["snapshot"] = &storedSnapshot{} }, func(st *storeState) { st.Snapshots["snapshot"].LastAccess = stamp }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			seed := emptyState()
			test.seed(seed)
			documents, manifest, _, err := encodeState(seed)
			if err != nil {
				t.Fatal(err)
			}
			actual := int64(len(manifest))
			for _, doc := range documents {
				actual += int64(len(doc))
			}
			for _, extra := range []int64{0, 2048} {
				store, err := NewMemoryStore(StoreOptions{MaxBytes: actual + extra})
				if err != nil {
					t.Fatal(err)
				}
				err = store.update(context.Background(), func(st *storeState) error { test.seed(st); return nil })
				if errors.Is(err, ErrLimit) {
					if extra != 0 {
						t.Fatal("generous admission rejected", err)
					}
					if err = store.read(context.Background(), func(st *storeState) error {
						if len(st.Proposals)+len(st.Runs)+len(st.Pins)+len(st.Instances)+len(st.Snapshots) != 0 {
							t.Error("rejected admission changed state")
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				} else {
					if err != nil {
						t.Fatal(err)
					}
					if err = store.update(context.Background(), func(st *storeState) error { test.advance(st); return nil }); err != nil {
						t.Fatalf("admitted lifecycle metadata cannot advance (extra=%d): %v", extra, err)
					}
				}
				if err = store.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
