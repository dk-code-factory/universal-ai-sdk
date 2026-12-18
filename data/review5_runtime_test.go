package data

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

func TestSelectedMaintenanceUsesItsUpstream(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, upstreamA := fixture(t, nil)
	upstreamB, err := upstreamA.pipeline.For("other")
	if err != nil {
		t.Fatal(err)
	}
	publish(t, upstreamA, "a-first", put("rule", "a1", 0))
	publish(t, upstreamB, "b-first", put("rule", "b1", 0))
	down, err := New(Options{Store: c.options.Store, Namespace: "selected-upstream"})
	if err != nil {
		t.Fatal(err)
	}
	defer down.Close()
	branchFile := filepath.Join(t.TempDir(), "branch")
	if err = os.WriteFile(branchFile, []byte("branch"), 0600); err != nil {
		t.Fatal(err)
	}
	var captures atomic.Int32
	p, err := Define(down, PipelineSpec[string, testValue]{ID: "mapped", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Inputs: []Input[string, testValue]{{ID: "upstream", Revision: "1", Sources: func(_ context.Context, _ string, selection SourceSelection) ([]SourceBinding, error) {
		upstream := upstreamA
		if selection["branch"].Ref == "b" {
			upstream = upstreamB
		}
		return []SourceBinding{{"branch", review4Source{id: "branch", path: branchFile, captures: &captures, failures: &atomic.Int32{}}}, {"upstream", PipelineSource(upstream, AcquireOptions{Freshness: CachedOnly})}}, nil
	}, Ingest: IngestorFunc[string, testValue](func(_ context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
		var wire struct {
			Records []Record[testValue] `json:"records"`
		}
		if err := json.Unmarshal(r.Sources[1].Content, &wire); err != nil {
			return Proposal[testValue]{}, err
		}
		return Proposal[testValue]{Changes: []Change[testValue]{put("mapped", wire.Records[0].Value.Text, 0)}}, nil
	})}}})
	if err != nil {
		t.Fatal(err)
	}
	if err = down.Start(ctx); err != nil {
		t.Fatal(err)
	}
	instance, err := p.For("key")
	if err != nil {
		t.Fatal(err)
	}
	a := SourceSelection{"branch": {Ref: "a"}}
	b := SourceSelection{"branch": {Ref: "b"}}
	for _, selection := range []SourceSelection{a, b} {
		run, err := instance.Refresh(ctx, RefreshOptions{Sources: selection})
		if err != nil {
			t.Fatal(err)
		}
		waitRun(t, run)
	}
	maintenance, err := instance.Maintain(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	defer maintenance.Close()
	publish(t, upstreamA, "a-next", put("rule", "a2", 1))
	for {
		view, err := instance.Acquire(ctx, AcquireOptions{Freshness: CachedOnly, Sources: a})
		if err != nil {
			t.Fatal(err)
		}
		record, err := view.Get(ctx, "mapped")
		view.Close()
		if err != nil {
			t.Fatal(err)
		}
		if record.Value.Text == "a2" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("selected upstream was not observed", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	view, err := instance.Acquire(ctx, AcquireOptions{Freshness: CachedOnly, Sources: b})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	record, err := view.Get(ctx, "mapped")
	if err != nil || record.Value.Text != "b1" {
		t.Fatal("other dataset changed", record, err)
	}
}

func TestRejectedRevisionRechecksPendingCapacity(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan string, 2)
	release := make(chan struct{}, 2)
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Limits.MaxPendingProposals = 1
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if r.Proposal.RequestKey == "reject" {
				return ReviewDecision{Kind: Reject}, nil
			}
			select {
			case entered <- r.Proposal.RequestKey:
			case <-ctx.Done():
				return ReviewDecision{}, ctx.Err()
			}
			select {
			case <-release:
				return ReviewDecision{Kind: Accept}, nil
			case <-ctx.Done():
				return ReviewDecision{}, ctx.Err()
			}
		})
	})
	first, err := instance.Submit(ctx, Proposal[testValue]{RequestKey: "reject", Changes: []Change[testValue]{put("a", "a", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	rejected, err := instance.WaitProposal(ctx, first.ID)
	if err != nil || rejected.Status != Rejected {
		t.Fatal(rejected, err)
	}
	occupying, err := instance.Submit(ctx, Proposal[testValue]{RequestKey: "occupy", Changes: []Change[testValue]{put("b", "b", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	replacement := Proposal[testValue]{RequestKey: "revision", Changes: []Change[testValue]{put("a", "a", 0)}}
	if _, err = instance.ReviseProposal(ctx, first.ID, first.Revision, replacement); !errors.Is(err, ErrBusy) {
		t.Fatal("rejected revision bypassed capacity", err)
	}
	unchanged, err := instance.Proposal(ctx, first.ID)
	if err != nil || unchanged.Status != Rejected || unchanged.Submission.Revision != first.Revision {
		t.Fatal(unchanged, err)
	}
	release <- struct{}{}
	if done, err := instance.WaitProposal(ctx, occupying.ID); err != nil || done.Status != Published {
		t.Fatal(done, err)
	}
	revised, err := instance.ReviseProposal(ctx, first.ID, first.Revision, replacement)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case key := <-entered:
		if key != "revision" {
			t.Fatal(key)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	retry, err := instance.ReviseProposal(ctx, first.ID, first.Revision, replacement)
	if err != nil || retry != revised {
		t.Fatal("idempotent revision rejected at capacity", retry, err)
	}
	if _, err = instance.Submit(ctx, Proposal[testValue]{RequestKey: "third", Changes: []Change[testValue]{put("c", "c", 0)}}); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	release <- struct{}{}
	if done, err := instance.WaitProposal(ctx, first.ID); err != nil || done.Status != Published {
		t.Fatal(done, err)
	}
}

func TestFailedDefinitionRollsBackManagedBindings(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"input", "store", "preserve-existing"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			store, err := NewMemoryStore(StoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			backend := backendFunc(func(context.Context, agents.Request, func(agents.Event)) (agents.Response, error) {
				return agents.Response{Structured: json.RawMessage(`{"kind":"accept"}`)}, nil
			})
			c, err := New(Options{Store: store, Namespace: "binding", Agents: agents.Options{Backend: backend}})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			guard := AgentGuard[string, testValue](AgentSpec{Config: agents.AgentConfig{Provider: agents.Provider("invalid")}})
			spec := PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: guard}
			var existing *Pipeline[string, testValue]
			var provisional Ingestor[string, testValue]
			if phase == "store" {
				seed := spec
				seed.Guard = acceptGuard()
				seed.Contract, err = JSONContract[testValue]("different/v1", map[string]any{"type": "object"}, nil)
				if err != nil {
					t.Fatal(err)
				}
				prior, err := New(Options{Store: store, Namespace: "binding"})
				if err != nil {
					t.Fatal(err)
				}
				if _, err = Define(prior, seed); err != nil {
					t.Fatal(err)
				}
				prior.Close()
			} else {
				if phase == "preserve-existing" {
					guard = AgentGuard[string, testValue](AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex}})
					spec.Guard = guard
					good := spec
					good.ID = "existing"
					existing, err = Define(c, good)
					if err != nil {
						t.Fatal(err)
					}
				}
				provisional = AgentIngestor[string, testValue](AgentSpec{Config: agents.AgentConfig{Provider: agents.Provider("invalid")}})
				spec.Inputs = []Input[string, testValue]{{ID: "provisional", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) { return nil, nil }, Ingest: provisional}, {ID: "bad", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) { return nil, nil }, Ingest: AgentIngestor[string, testValue](AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex, OutputSchema: map[string]any{"type": "string"}}})}}
			}
			_, err = Define(c, spec)
			want := ErrInvalidConfig
			if phase == "store" {
				want = ErrContractMismatch
			}
			if !errors.Is(err, want) {
				t.Fatal(err)
			}
			if provisional != nil && provisional.(*agentIngestor[string, testValue]).catalog != nil {
				t.Fatal("failed registration retained provisional ingestor")
			}
			if phase == "preserve-existing" {
				if len(c.profiles) != 1 {
					t.Fatal("existing profile lost", len(c.profiles))
				}
			} else {
				if len(c.profiles) != 0 || guard.(*agentGuard[string, testValue]).catalog != nil {
					t.Fatal("failed registration retained worker/profile", len(c.profiles))
				}
			}
			spec.Guard = acceptGuard()
			spec.Inputs = nil
			if phase == "store" {
				spec.Contract, err = JSONContract[testValue]("different/v1", map[string]any{"type": "object"}, nil)
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, err = Define(c, spec); err != nil {
				t.Fatal(err)
			}
			if err = c.Start(ctx); err != nil {
				t.Fatal("callback retry poisoned", err)
			}
			if existing != nil {
				instance, err := existing.For("key")
				if err != nil {
					t.Fatal(err)
				}
				publish(t, instance, "existing-still-works", put("a", "a", 0))
			}
		})
	}
}

func TestPendingRevisionKeepsItsCapacitySlot(t *testing.T) {
	t.Parallel()
	for _, kind := range []ReviewKind{RequestChanges, ReportConflict} {
		t.Run(string(kind), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Limits.MaxPendingProposals = 1
				spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					if r.Proposal.RequestKey == "initial" {
						if kind == RequestChanges {
							return ReviewDecision{Kind: kind, Repairs: []RepairRequest{{ChangeIndex: 0, Correction: "provide correction"}}}, nil
						}
						return ReviewDecision{Kind: kind, Conflicts: []Conflict{{ID: "semantic", ChangeIndex: 0}}}, nil
					}
					return ReviewDecision{Kind: Accept}, nil
				})
			})
			first, err := instance.Submit(ctx, Proposal[testValue]{RequestKey: "initial", Changes: []Change[testValue]{put("a", "a", 0)}})
			if err != nil {
				t.Fatal(err)
			}
			state, err := instance.WaitProposal(ctx, first.ID)
			if err != nil || !pendingProposal(state.Status) {
				t.Fatal(state, err)
			}
			if _, err = instance.ReviseProposal(ctx, first.ID, first.Revision, Proposal[testValue]{RequestKey: "corrected", Changes: []Change[testValue]{put("a", "a", 0)}}); err != nil {
				t.Fatal("existing slot was counted twice", err)
			}
			state, err = instance.WaitProposal(ctx, first.ID)
			if err != nil || state.Status != Published {
				t.Fatal(state, err)
			}
		})
	}
}
