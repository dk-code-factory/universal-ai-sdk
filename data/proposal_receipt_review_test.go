package data

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRevisionRetrySurvivesRetainedBodyRemoval(t *testing.T) {
	t.Parallel()
	for _, removal := range []string{"ttl", "transaction-limit"} {
		for _, toolMode := range []bool{false, true} {
			name := removal + "/host"
			if toolMode {
				name = removal + "/tool"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				options := StoreOptions{}
				if removal == "transaction-limit" {
					options.MaxTransactionBytes = 16 << 10
				}
				store, err := NewMemoryStore(options)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = store.Close() })
				catalog, err := New(Options{Store: store, Namespace: "retry"})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = catalog.Close() })
				policy := defaultRetention()
				policy.History.RejectedProposalTTL = time.Nanosecond
				writer := ContributorPolicy()
				writer.Writes.RequireSources = false
				var calls atomic.Int32
				pipeline, err := Define(catalog, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Retention: &policy, Roles: map[string]AccessPolicy{"writer": writer}, Guard: GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					calls.Add(1)
					if r.Proposal.RequestKey == "initial" {
						return ReviewDecision{Kind: RequestChanges, Repairs: []RepairRequest{{ChangeIndex: 0, Correction: "replace value"}}}, nil
					}
					reason := "rejected"
					if removal == "transaction-limit" {
						reason = strings.Repeat("x", 64<<10)
					}
					return ReviewDecision{Kind: Reject, Reason: reason}, nil
				})})
				if err != nil {
					t.Fatal(err)
				}
				if err = catalog.Start(ctx); err != nil {
					t.Fatal(err)
				}
				instance, err := pipeline.For("key")
				if err != nil {
					t.Fatal(err)
				}
				initial := Proposal[testValue]{RequestKey: "initial", Changes: []Change[testValue]{put("record", "initial", 0)}}
				replacement := Proposal[testValue]{RequestKey: "replacement", Changes: []Change[testValue]{put("record", "replacement", 0)}}
				submit := func(p Proposal[testValue]) (Submission, error) { return instance.Submit(ctx, p) }
				revise := func(id ProposalID, expected uint64, p Proposal[testValue]) (Submission, error) {
					return instance.ReviseProposal(ctx, id, expected, p)
				}
				revisionArgs := func(id ProposalID, expected uint64, p Proposal[testValue]) json.RawMessage {
					args, e := json.Marshal(map[string]any{"proposal_id": id, "expected_revision": expected, "request_key": p.RequestKey, "changes": p.Changes})
					if e != nil {
						t.Fatal(e)
					}
					return args
				}
				if toolMode {
					access, e := instance.OpenAccess(ctx, AccessOptions{Role: "writer", Principal: "owner"})
					if e != nil {
						t.Fatal(e)
					}
					defer access.Close()
					propose, e := access.Tool(OpPropose)
					if e != nil {
						t.Fatal(e)
					}
					tool, e := access.Tool(OpReviseProposal)
					if e != nil {
						t.Fatal(e)
					}
					submit = func(p Proposal[testValue]) (Submission, error) {
						args, e := json.Marshal(p)
						if e != nil {
							return Submission{}, e
						}
						result, e := propose.Execute(ctx, args)
						if e != nil {
							return Submission{}, e
						}
						return result.(Submission), nil
					}
					revise = func(id ProposalID, expected uint64, p Proposal[testValue]) (Submission, error) {
						result, e := tool.Execute(ctx, revisionArgs(id, expected, p))
						if e != nil {
							return Submission{}, e
						}
						return result.(Submission), nil
					}
				}
				first, err := submit(initial)
				if err != nil {
					t.Fatal(err)
				}
				if state, e := instance.WaitProposal(ctx, first.ID); e != nil || state.Status != ChangesRequested {
					t.Fatal(state, e)
				}
				revised, err := revise(first.ID, first.Revision, replacement)
				if err != nil || revised.ID != first.ID || revised.Revision != 2 {
					t.Fatal(revised, err)
				}
				if state, e := instance.WaitProposal(ctx, first.ID); e != nil || state.Status != Rejected {
					t.Fatal(state, e)
				}
				if removal == "ttl" {
					if _, err = catalog.Collect(ctx); err != nil {
						t.Fatal(err)
					}
				}
				state, err := instance.Proposal(ctx, first.ID)
				if err != nil || !state.HistoryPruned || state.Submission != revised {
					t.Fatal("body was not removed with receipt retained", state, err)
				}
				retry, err := revise(first.ID, first.Revision, replacement)
				if err != nil || retry != revised {
					t.Fatal("identical revised request lost retained receipt", retry, err)
				}
				changed := replacement
				changed.Changes = []Change[testValue]{put("record", "different", 0)}
				if _, err = revise(first.ID, first.Revision, changed); !errors.Is(err, ErrConflict) {
					t.Fatal("changed retry did not conflict", err)
				}
				if _, err = revise(first.ID, first.Revision+1, replacement); !errors.Is(err, ErrConflict) {
					t.Fatal("changed expected revision did not conflict", err)
				}
				other, err := instance.OpenAccess(ctx, AccessOptions{Role: "writer", Principal: "other"})
				if err != nil {
					t.Fatal(err)
				}
				defer other.Close()
				tool, err := other.Tool(OpReviseProposal)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = tool.Execute(ctx, revisionArgs(first.ID, first.Revision, replacement)); !errors.Is(err, ErrForbidden) && !errors.Is(err, ErrNotFound) {
					t.Fatal("another binding obtained receipt", err)
				}
				if calls.Load() != 2 {
					t.Fatal("receipt retry replayed guard", calls.Load())
				}
			})
		}
	}
}

func TestMixedRetractionUsesSequentialRecordState(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		sources  int
		expected uint64
		create   bool
		want     error
		putFirst bool
	}{
		{"sole-source-stale-update", 1, 1, false, ErrConflict, false},
		{"sole-source-forbidden-create", 1, 0, false, ErrForbidden, false},
		{"sole-source-authorized-create", 1, 0, true, nil, false},
		{"remaining-source-update", 2, 2, false, nil, false},
		{"put-before-retract-preserves-host", 1, 1, false, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			dir := t.TempDir()
			inputs := []Input[string, testValue]{}
			for index := 0; index < tc.sources; index++ {
				path := filepath.Join(dir, string(rune('a'+index)))
				if err := os.WriteFile(path, []byte("initial"), 0600); err != nil {
					t.Fatal(err)
				}
				input := fileInput(path, nil)
				input.ID = string(rune('a' + index))
				binding := input.ID
				input.Sources = func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
					return []SourceBinding{{ID: binding, Source: FileSource(FileSourceOptions{Path: path})}}, nil
				}
				inputs = append(inputs, input)
			}
			_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Inputs = inputs
				policy := EditorPolicy()
				policy.Writes.AllowCreate = tc.create
				spec.Roles["limited"] = policy
			})
			run, err := instance.Refresh(ctx, RefreshOptions{})
			if err != nil {
				t.Fatal(err)
			}
			waitRun(t, run)
			old := get(t, instance, "rule")
			if old.ID == "" || old.Revision != 1 || len(old.Sources) != tc.sources {
				t.Fatal("invalid source-backed control", old)
			}
			access, err := instance.OpenAccess(ctx, AccessOptions{Role: "limited"})
			if err != nil {
				t.Fatal(err)
			}
			defer access.Close()
			tool, err := access.Tool(OpPropose)
			if err != nil {
				t.Fatal(err)
			}
			proposal := Proposal[testValue]{RequestKey: "mixed", Changes: []Change[testValue]{{Kind: RetractSource, SourceRevision: SourceRevisionID(old.Sources[0].Revision)}, put("rule", "updated", tc.expected)}}
			if tc.putFirst {
				proposal.Changes[0], proposal.Changes[1] = proposal.Changes[1], proposal.Changes[0]
			}
			args, err := json.Marshal(proposal)
			if err != nil {
				t.Fatal(err)
			}
			result, err := tool.Execute(ctx, args)
			if tc.want != nil {
				if !errors.Is(err, tc.want) {
					t.Fatal("mixed change admitted against inconsistent state", result, err, "want", tc.want)
				}
				current := get(t, instance, "rule")
				if current.ID != old.ID || current.Revision != old.Revision || current.Value != old.Value || len(current.Sources) != len(old.Sources) {
					t.Fatal("rejected change was not atomic", current, old)
				}
				return
			}
			if err != nil {
				t.Fatal("authorized sequential change rejected", err)
			}
			receipt := result.(Submission)
			if state, e := instance.WaitProposal(ctx, receipt.ID); e != nil || state.Status != Published {
				t.Fatal(state, e)
			}
			current := get(t, instance, "rule")
			if current.Value.Text != "updated" {
				t.Fatal(current)
			}
			if tc.sources == 1 && !tc.putFirst {
				if current.ID == old.ID || current.Revision != 1 {
					t.Fatal("explicit recreation did not receive fresh identity", current, old)
				}
			} else if current.ID != old.ID || current.Revision != 3 || len(current.Sources) != tc.sources-1 {
				t.Fatal("remaining support lost stable identity or sequential revision", current, old)
			}
		})
	}
}
