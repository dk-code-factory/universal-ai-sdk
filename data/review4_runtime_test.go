package data

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

type review4Source struct {
	id, path           string
	captures, failures *atomic.Int32
}

func (s review4Source) watchTargets(context.Context) ([]string, []string, error) {
	return []string{s.path}, nil, nil
}
func (s review4Source) Capture(ctx context.Context, _ CaptureRequest) (SourceRevision, error) {
	if err := ctx.Err(); err != nil {
		return SourceRevision{}, err
	}
	s.captures.Add(1)
	if s.failures.CompareAndSwap(1, 0) {
		return SourceRevision{}, errors.New("transient capture")
	}
	b, err := os.ReadFile(s.path)
	return SourceRevision{Identity: "test://" + s.id, URI: "test://" + s.id, Content: b}, err
}

func TestSelectedMultiInputTriggers(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"access", "poll", "interval", "watch", "poll-recovery"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var captures [2]atomic.Int32
			var ingestions [2]atomic.Int32
			var failures [2]atomic.Int32
			paths := [2]string{filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")}
			for _, path := range paths {
				if err := os.WriteFile(path, []byte("first"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				for index, id := range []string{"a", "b"} {
					index, id := index, id
					source := review4Source{id, paths[index], &captures[index], &failures[index]}
					input := Input[string, testValue]{ID: id, Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
						return []SourceBinding{{ID: id, Source: source}}, nil
					}, Ingest: IngestorFunc[string, testValue](func(_ context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
						ingestions[index].Add(1)
						return Proposal[testValue]{Changes: []Change[testValue]{put(id, string(r.Sources[0].Content), 0)}}, nil
					})}
					if index == 0 {
						switch kind {
						case "access":
							input.Triggers.OnAccess = true
						case "poll", "poll-recovery":
							input.Triggers.PollEvery = 20 * time.Millisecond
						case "interval":
							input.Triggers.Every = 20 * time.Millisecond
						case "watch":
							input.Triggers.WatchFiles = true
						}
					}
					spec.Inputs = append(spec.Inputs, input)
				}
			})
			selection := SourceSelection{"a": {Ref: "main"}, "b": {Ref: "main"}}
			run, err := instance.Refresh(ctx, RefreshOptions{Sources: selection})
			if err != nil {
				t.Fatal(err)
			}
			waitRun(t, run)
			var access *Access[string, testValue]
			if kind == "access" {
				access, err = instance.OpenAccess(ctx, AccessOptions{Role: "reader", Freshness: CachedOnly, Sources: selection, Consistency: Latest})
				if err != nil {
					t.Fatal(err)
				}
				defer access.Close()
			} else {
				interest, err := instance.Maintain(ctx, selection)
				if err != nil {
					t.Fatal(err)
				}
				defer interest.Close()
			}
			if kind == "poll-recovery" {
				failures[0].Store(1)
			}
			if err = os.WriteFile(paths[0], []byte("second"), 0600); err != nil {
				t.Fatal(err)
			}
			for {
				var view *ReadView[testValue]
				if access != nil {
					view, err = access.Acquire(ctx)
				} else {
					view, err = instance.Acquire(ctx, AcquireOptions{Freshness: CachedOnly, Sources: selection})
				}
				if err != nil {
					t.Fatal(err)
				}
				a, aerr := view.Get(ctx, "a")
				b, berr := view.Get(ctx, "b")
				manifest := view.Snapshot().Manifest
				view.Close()
				if aerr != nil || berr != nil {
					t.Fatal(aerr, berr)
				}
				if a.Value.Text == "second" {
					if b.Value.Text != "first" || len(manifest.Bindings) != 2 || ingestions[1].Load() != 1 || captures[1].Load() != 1 {
						t.Fatal("subset refresh changed or recaptured excluded input", b, manifest, ingestions[1].Load(), captures[1].Load())
					}
					if kind == "poll-recovery" && (failures[0].Load() != 0 || captures[0].Load() < 3) {
						t.Fatal("poll did not recover failed capture")
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			if _, err = instance.Refresh(ctx, RefreshOptions{Sources: SourceSelection{"a": {Ref: "main"}, "b": {Ref: "main"}, "unknown": {Ref: "main"}}, InputIDs: []string{"a"}}); !errors.Is(err, ErrInvalidConfig) {
				t.Fatal("unknown selector accepted", err)
			}
		})
	}
}

func TestClosedCatalogApprovalDoesNotAdmitWork(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Guard = GuardFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue]) (ReviewDecision, error) {
			return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "semantic", ChangeIndex: 0}}}, nil
		})
	})
	receipt, err := instance.Submit(ctx, Proposal[testValue]{RequestKey: "conflict", Changes: []Change[testValue]{put("a", "a", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	state, err := instance.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Conflicted {
		t.Fatal(state, err)
	}
	if err = catalog.Close(); err != nil {
		t.Fatal(err)
	}
	grant, err := instance.Approve(ctx, Approval{RequestKey: "approval", ProposalID: receipt.ID, ProposalRevision: state.Submission.Revision, Actor: "host", Reason: "approved", ExpiresAt: time.Now().Add(time.Hour), Conflicts: []ConflictRef{{ID: "semantic"}}})
	if !errors.Is(err, ErrClosed) || grant.ID != "" {
		t.Fatal("closed catalog admitted approval", grant, err)
	}
	if err = catalog.options.Store.read(ctx, func(st *storeState) error {
		p := st.Proposals[receipt.ID]
		if p.State.Status != Conflicted || len(p.Grants) != 0 {
			t.Error("rejected approval changed durable work", p.State.Status, p.Grants)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
