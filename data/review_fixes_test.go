package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func waitSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not reach synchronization point")
	}
}

func TestFirstBuildPreservesConcurrentHostPublicationAndRetry(t *testing.T) {
	t.Parallel()
	for _, retryRequest := range []bool{false, true} {
		t.Run(fmt.Sprint("retry=", retryRequest), func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "source")
			if err := os.WriteFile(file, []byte("source"), 0600); err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				input := fileInput(file, nil)
				input.Ingest = IngestorFunc[string, testValue](func(ctx context.Context, request IngestRequest[string, testValue]) (Proposal[testValue], error) {
					close(entered)
					select {
					case <-release:
					case <-ctx.Done():
						return Proposal[testValue]{}, ctx.Err()
					}
					return Proposal[testValue]{Changes: []Change[testValue]{put("source", "source", 0)}}, nil
				})
				spec.Inputs = []Input[string, testValue]{input}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			run, err := instance.Refresh(ctx, RefreshOptions{RequestKey: "same"})
			if err != nil {
				t.Fatal(err)
			}
			waitSignal(t, entered)
			if retryRequest {
				retry, err := instance.Refresh(ctx, RefreshOptions{RequestKey: "same"})
				if err != nil || retry.ID() != run.ID() {
					t.Fatal(retry, err)
				}
			}
			publish(t, instance, "host", put("host", "accepted", 0))
			close(release)
			outcome := waitRun(t, run)
			if outcome.Status != RunSucceeded {
				t.Fatal(outcome)
			}
			if get(t, instance, "host").Value.Text != "accepted" || get(t, instance, "source").Value.Text != "source" {
				t.Fatal("publication lost data")
			}
		})
	}
}

func TestInputVersionsUseUnambiguousBuildIdentity(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		for _, version := range [][2]string{{"a", "b:c"}, {"a:b", "c"}} {
			id, revision := version[0], version[1]
			spec.Inputs = append(spec.Inputs, Input[string, testValue]{ID: id, Revision: revision, Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) { return nil, nil }, Ingest: IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
				calls.Add(1)
				return Proposal[testValue]{Changes: []Change[testValue]{put(id, id, 0)}}, nil
			})})
		}
	})
	first, err := instance.Refresh(context.Background(), RefreshOptions{InputIDs: []string{"a"}})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, first)
	second, err := instance.Refresh(context.Background(), RefreshOptions{InputIDs: []string{"a:b"}})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, second)
	if first.ID() == second.ID() || calls.Load() != 2 {
		t.Fatal("different inputs shared build", first.ID(), second.ID(), calls.Load())
	}
}

func TestCallbackPanicsReleaseReadPins(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"guard", "resolver", "ingest"} {
		t.Run(kind, func(t *testing.T) {
			c, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				switch kind {
				case "guard":
					spec.Guard = GuardFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue]) (ReviewDecision, error) { panic("guard") })
				case "resolver":
					spec.Guard = GuardFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue]) (ReviewDecision, error) {
						return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "conflict", ChangeIndex: 0}}}, nil
					})
					spec.Resolver = ResolverFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue], []Conflict) (Resolution[testValue], error) {
						panic("resolver")
					})
				case "ingest":
					spec.Inputs = []Input[string, testValue]{{ID: "input", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) { return nil, nil }, Ingest: IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) { panic("ingest") })}}
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if kind == "ingest" {
				run, err := instance.Refresh(ctx, RefreshOptions{})
				if err != nil {
					t.Fatal(err)
				}
				outcome, err := run.Wait(ctx)
				if err != nil || outcome.FailureCode != "callback_panic" {
					t.Fatal("panic not recorded", outcome, err)
				}
			} else {
				receipt, err := instance.Submit(ctx, Proposal[testValue]{RequestKey: "panic", Changes: []Change[testValue]{put("a", "a", 0)}})
				if err != nil {
					t.Fatal(err)
				}
				state, err := instance.WaitProposal(ctx, receipt.ID)
				if err != nil || state.FailureCode != "callback_panic" {
					t.Fatal(state, err)
				}
			}
			c.mu.Lock()
			pins := len(c.pins)
			c.mu.Unlock()
			if pins != 0 {
				t.Fatal("callback leaked renewable read pins", pins)
			}
		})
	}
}

func TestReadYourWritesPublicationSurvivesCollection(t *testing.T) {
	t.Parallel()
	c, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		policy := defaultRetention()
		policy.Snapshots.KeepLast = 0
		spec.Retention = &policy
	})
	access, err := instance.OpenAccess(context.Background(), AccessOptions{Role: "editor", Consistency: ReadYourWrites})
	if err != nil {
		t.Fatal(err)
	}
	defer access.Close()
	tool, _ := access.Tool(OpPropose)
	result, err := tool.Execute(context.Background(), json.RawMessage(`{"request_key":"own","changes":[{"kind":"put","record":{"key":"own","title":"own","context":"","value":{"text":"own"}}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	state, err := instance.WaitProposal(ctx, result.(Submission).ID)
	if err != nil || state.Status != Published {
		t.Fatal(state, err)
	}
	publish(t, instance, "later", put("later", "later", 0))
	if _, err = c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	view, err := access.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if view.Snapshot().ID != state.PublishedSnapshot {
		t.Fatal("read-own-writes lost actual publication snapshot")
	}
	if _, err = view.Get(ctx, "own"); err != nil {
		t.Fatal(err)
	}
}

func TestToolRetryRetainsBaseAfterProposalPruning(t *testing.T) {
	t.Parallel()
	c, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if r.Proposal.RequestKey == "retry" {
				return ReviewDecision{Kind: Reject}, nil
			}
			return ReviewDecision{Kind: Accept}, nil
		})
	})
	access, err := instance.OpenAccess(context.Background(), AccessOptions{Role: "editor"})
	if err != nil {
		t.Fatal(err)
	}
	defer access.Close()
	tool, _ := access.Tool(OpPropose)
	args := json.RawMessage(`{"request_key":"retry","changes":[{"kind":"put","record":{"key":"own","title":"own","context":"","value":{"text":"own"}}}]}`)
	result, err := tool.Execute(context.Background(), args)
	if err != nil {
		t.Fatal(err)
	}
	receipt := result.(Submission)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	state, err := instance.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Rejected {
		t.Fatal(state, err)
	}
	if err = c.options.Store.update(ctx, func(st *storeState) error { delete(st.Proposals, receipt.ID); return nil }); err != nil {
		t.Fatal(err)
	}
	publish(t, instance, "later", put("later", "later", 0))
	if err = access.Advance(ctx, AcquireOptions{}); err != nil {
		t.Fatal(err)
	}
	retry, err := tool.Execute(ctx, args)
	if err != nil || retry.(Submission) != receipt {
		t.Fatal("retained tool receipt failed", retry, err)
	}
	changed := json.RawMessage(`{"request_key":"retry","changes":[{"kind":"put","record":{"key":"own","title":"own","context":"","value":{"text":"changed"}}}]}`)
	if _, err = tool.Execute(ctx, changed); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}

func TestRunFinalizationNeverRewindsAcceptedHead(t *testing.T) {
	t.Parallel()
	c, instance := fixture(t, nil)
	first := publish(t, instance, "first", put("first", "first", 0))
	id := RunID("finalization-gap")
	if err := c.options.Store.update(context.Background(), func(st *storeState) error {
		inst := st.Instances[addressKey(instance.address)]
		inst.Heads["selector"] = first.PublishedSnapshot
		inst.Desired["selector"] = 1
		st.Runs[id] = &storedRun{Address: instance.address, Owner: c.owner, Fence: 1, Lease: time.Now().Add(time.Minute), Outcome: RunOutcome{ID: id, Status: RunRunning}, Targets: map[string]uint64{"selector": 1}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c.dispatch()
	later := publish(t, instance, "later", put("later", "later", 0))
	if !instance.finishRun(id, 1, RunSucceeded, first.PublishedSnapshot, "") {
		t.Fatal("finalization not recorded")
	}
	if err := c.options.Store.read(context.Background(), func(st *storeState) error {
		inst := st.Instances[addressKey(instance.address)]
		if inst.Head != later.PublishedSnapshot || inst.Heads["selector"] != later.PublishedSnapshot {
			t.Error("run finalization rewound accepted head")
		}
		if st.Runs[id].Outcome.Snapshot != first.PublishedSnapshot {
			t.Error("actual publication snapshot not retained")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func waitWorkerIdle(t *testing.T, catalog *Catalog, key string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		catalog.mu.Lock()
		active := catalog.active[key]
		catalog.mu.Unlock()
		if !active {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("worker did not finish", key)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCachedBuildCannotUndoHostWriteDuringCapture(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "rules")
	if err := os.WriteFile(file, []byte("source"), 0600); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var resolutions atomic.Int32
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := fileInput(file, nil)
		resolve := input.Sources
		input.Sources = func(ctx context.Context, key string, selection SourceSelection) ([]SourceBinding, error) {
			if resolutions.Add(1) == 2 {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return resolve(ctx, key, selection)
		}
		spec.Inputs = []Input[string, testValue]{input}
	})
	initial, err := instance.Refresh(context.Background(), RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, initial)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type result struct {
		run *Run
		err error
	}
	done := make(chan result, 1)
	go func() { run, err := instance.Refresh(ctx, RefreshOptions{}); done <- result{run, err} }()
	waitSignal(t, entered)
	publish(t, instance, "during-capture", put("host", "accepted", 0))
	close(release)
	select {
	case next := <-done:
		if next.err != nil {
			t.Fatal(next.err)
		}
		waitRun(t, next.run)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if get(t, instance, "host").Value.Text != "accepted" {
		t.Fatal("cached build undid host publication")
	}
}

type fixedReviewSource struct{}

func (fixedReviewSource) Capture(context.Context, CaptureRequest) (SourceRevision, error) {
	return SourceRevision{Identity: "test://fixed", URI: "test://fixed", Content: []byte("same")}, nil
}
func TestSharedBuildJoinAfterPublicationUpdatesNewSelector(t *testing.T) {
	t.Parallel()
	c, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Inputs = []Input[string, testValue]{{ID: "input", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{ID: "source", Source: fixedReviewSource{}}}, nil
		}, Ingest: IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
			return Proposal[testValue]{Changes: []Change[testValue]{put("a", "source", 0)}}, nil
		})}}
	})
	first := SourceSelection{"source": {Ref: "one"}}
	second := SourceSelection{"source": {Ref: "two"}}
	run, err := instance.Refresh(context.Background(), RefreshOptions{Sources: first})
	if err != nil {
		t.Fatal(err)
	}
	outcome := waitRun(t, run)
	// Recreate the exact durable gap between proposal publication and run finalization.
	if err = c.options.Store.update(context.Background(), func(st *storeState) error { st.Runs[run.ID()].Outcome.Status = RunRunning; return nil }); err != nil {
		t.Fatal(err)
	}
	joined, err := instance.Refresh(context.Background(), RefreshOptions{Sources: second})
	if err != nil || joined.ID() != run.ID() {
		t.Fatal(joined, err)
	}
	if err = c.options.Store.read(context.Background(), func(st *storeState) error {
		if st.Instances[addressKey(instance.address)].Heads[selectionKey(second)] != outcome.Snapshot {
			t.Error("joined selector missed already accepted publication")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBuildIdentitySeparatesSelectorHostOverrides(t *testing.T) {
	t.Parallel()
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Inputs = []Input[string, testValue]{{ID: "input", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{ID: "source", Source: fixedReviewSource{}}}, nil
		}, Ingest: IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
			return Proposal[testValue]{Changes: []Change[testValue]{put("source", "source", 0)}}, nil
		})}}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	selections := []SourceSelection{{"source": {Ref: "a"}}, {"source": {Ref: "b"}}}
	for _, selection := range selections {
		run, err := instance.Refresh(ctx, RefreshOptions{Sources: selection})
		if err != nil {
			t.Fatal(err)
		}
		waitRun(t, run)
	}
	for index, selection := range selections {
		access, err := instance.OpenAccess(ctx, AccessOptions{Role: "editor", Sources: selection, Freshness: CachedOnly})
		if err != nil {
			t.Fatal(err)
		}
		tool, _ := access.Tool(OpPropose)
		key := fmt.Sprint("host-", index)
		args, _ := json.Marshal(map[string]any{"request_key": key, "changes": []Change[testValue]{put(key, key, 0)}})
		value, err := tool.Execute(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		state, err := instance.WaitProposal(ctx, value.(Submission).ID)
		if err != nil || state.Status != Published {
			t.Fatal(state, err)
		}
		_ = access.Close()
	}
	ids := []RunID{}
	for index, selection := range selections {
		run, err := instance.Refresh(ctx, RefreshOptions{Sources: selection})
		if err != nil {
			t.Fatal(err)
		}
		waitRun(t, run)
		ids = append(ids, run.ID())
		view, err := instance.Acquire(ctx, AcquireOptions{Sources: selection, Freshness: CachedOnly})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = view.Get(ctx, fmt.Sprint("host-", index)); err != nil {
			t.Fatal("selector lost accepted host data", err)
		}
		_ = view.Close()
	}
	if ids[0] == ids[1] {
		t.Fatal("different applicable host overrides shared one build")
	}
}

func TestOlderSharedBuildStillPublishesCurrentAlias(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(file, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := fileInput(file, nil)
		input.Sources = func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{ID: "source", Source: FileSource(FileSourceOptions{Path: file})}}, nil
		}
		input.Ingest = IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
			text := string(r.Sources[0].Content)
			if text == "old" {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return Proposal[testValue]{}, ctx.Err()
				}
			}
			return Proposal[testValue]{Changes: []Change[testValue]{put("rule", text, 0)}}, nil
		})
		spec.Inputs = []Input[string, testValue]{input}
	})
	// Exact captured revisions distinguish selectors while the same manifest shares work.
	first, err := instance.Refresh(context.Background(), RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, entered)
	var source SourceRevisionID
	if err = instance.pipeline.catalog.options.Store.read(context.Background(), func(st *storeState) error { source = st.Runs[first.ID()].Manifest.Bindings[0].Revision; return nil }); err != nil {
		t.Fatal(err)
	}
	alias := SourceSelection{"source": {Revision: source}}
	joined, err := instance.Refresh(context.Background(), RefreshOptions{Sources: alias})
	if err != nil || joined.ID() != first.ID() {
		t.Fatal(joined, err)
	}
	if err = os.WriteFile(file, []byte("new"), 0600); err != nil {
		t.Fatal(err)
	}
	newer, err := instance.Refresh(context.Background(), RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, newer)
	close(release)
	waitRun(t, first)
	for _, test := range []struct {
		selection SourceSelection
		text      string
	}{{nil, "new"}, {alias, "old"}} {
		view, err := instance.Acquire(context.Background(), AcquireOptions{Sources: test.selection, Freshness: CachedOnly})
		if err != nil {
			t.Fatal(err)
		}
		record, err := view.Get(context.Background(), "rule")
		_ = view.Close()
		if err != nil || record.Value.Text != test.text {
			t.Fatal("selector head moved incorrectly", record, err)
		}
	}
}
