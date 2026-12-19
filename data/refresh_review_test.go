package data

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPartialCaptureRetainsLatestExcludedManifest(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var values [2]atomic.Value
	values[0].Store("A1")
	values[1].Store("B1")
	guardEntered, releaseGuard := make(chan struct{}), make(chan struct{})
	captureEntered, releaseCapture := make(chan struct{}), make(chan struct{})
	var guardOnce, captureOnce sync.Once
	unblockGuard := func() { guardOnce.Do(func() { close(releaseGuard) }) }
	unblockCapture := func() { captureOnce.Do(func() { close(releaseCapture) }) }
	defer unblockGuard()
	defer unblockCapture()
	var pauseGuard, pauseCapture atomic.Bool
	var seenCurrent, seenPrevious atomic.Value
	seenCurrent.Store("")
	seenPrevious.Store(SourceRevisionID(""))
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		for index, key := range []string{"a", "b"} {
			index, key := index, key
			spec.Inputs = append(spec.Inputs, Input[string, testValue]{ID: key, Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
				return []SourceBinding{{ID: key, Source: admissionSource(func(ctx context.Context, _ CaptureRequest) (SourceRevision, error) {
					if key == "b" && pauseCapture.CompareAndSwap(true, false) {
						close(captureEntered)
						select {
						case <-releaseCapture:
						case <-ctx.Done():
							return SourceRevision{}, ctx.Err()
						}
					}
					return SourceRevision{Identity: "test://" + key, URI: "test://" + key, Content: []byte(values[index].Load().(string))}, nil
				})}}, nil
			}, Ingest: IngestorFunc[string, testValue](func(ctx context.Context, request IngestRequest[string, testValue]) (Proposal[testValue], error) {
				if key == "b" && string(request.Sources[0].Content) == "B2" {
					record, err := request.Current.Get(ctx, "a")
					if err != nil {
						return Proposal[testValue]{}, err
					}
					seenCurrent.Store(record.Value.Text)
					for _, binding := range request.Previous.Bindings {
						if binding.InputID == "a" {
							seenPrevious.Store(binding.Revision)
						}
					}
				}
				return Proposal[testValue]{Changes: []Change[testValue]{put(key, string(request.Sources[0].Content), 0)}}, nil
			})})
		}
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, request ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if request.Origin.InputID == "a" && pauseGuard.CompareAndSwap(true, false) {
				close(guardEntered)
				select {
				case <-releaseGuard:
				case <-ctx.Done():
					return ReviewDecision{}, ctx.Err()
				}
			}
			return ReviewDecision{Kind: Accept}, nil
		})
	})
	seed, err := instance.Refresh(ctx, RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, seed)
	values[0].Store("A2")
	values[1].Store("B2")
	pauseGuard.Store(true)
	a, err := instance.Refresh(ctx, RefreshOptions{InputIDs: []string{"a"}})
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, guardEntered)
	pauseCapture.Store(true)
	type result struct {
		run *Run
		err error
	}
	resultB := make(chan result, 1)
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		run, err := instance.Refresh(ctx, RefreshOptions{InputIDs: []string{"b"}})
		resultB <- result{run, err}
	}()
	defer func() {
		unblockCapture()
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Error("partial capture caller did not finish")
		}
	}()
	waitSignal(t, captureEntered)
	unblockGuard()
	outA := waitRun(t, a)
	viewA, err := instance.OpenSnapshot(ctx, outA.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer viewA.Close()
	var revisionA SourceRevisionID
	for _, binding := range viewA.Snapshot().Manifest.Bindings {
		if binding.InputID == "a" {
			revisionA = binding.Revision
		}
	}
	if revisionA == "" {
		t.Fatal("A publication lacks captured provenance")
	}
	unblockCapture()
	var b *Run
	select {
	case result := <-resultB:
		if result.err != nil {
			t.Fatal(result.err)
		}
		b = result.run
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	outB := waitRun(t, b)
	view, err := instance.OpenSnapshot(ctx, outB.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	score, scoreErr := ScoreRebuildCost(view.Snapshot().RebuildCost, CallbackNanoseconds)
	if scoreErr != nil || score.Coverage != CostPartial || view.Snapshot().RebuildCost.FullBuild {
		t.Fatal("partial input refresh claimed a complete rebuild", score, scoreErr)
	}
	for key, want := range map[string]string{"a": "A2", "b": "B2"} {
		record, err := view.Get(ctx, key)
		if err != nil || record.Value.Text != want {
			t.Fatal("partial publication lost current records", record, err)
		}
	}
	found := false
	for _, binding := range view.Snapshot().Manifest.Bindings {
		if binding.InputID == "a" {
			found = true
			if binding.Revision != revisionA {
				t.Fatal("excluded input manifest reverted", binding.Revision, revisionA)
			}
		}
	}
	if !found {
		t.Fatal("excluded input vanished from complete manifest")
	}
	if seenCurrent.Load() != "A2" || seenPrevious.Load() != revisionA {
		t.Fatal("ingestion sampled inconsistent current records or previous manifest", seenCurrent.Load(), seenPrevious.Load())
	}
	reused, err := instance.Refresh(ctx, RefreshOptions{InputIDs: []string{"b"}})
	if err != nil || reused.ID() != b.ID() {
		t.Fatal("partial build identity does not match its accepted manifest", reused, err)
	}
}

func TestCachedBuildJoinRespectsPipelineBudget(t *testing.T) {
	t.Parallel()
	const budget = 32 << 10
	var calls atomic.Int32
	catalog, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		policy := defaultRetention()
		policy.Budget.MaxBytes = budget
		spec.Retention = &policy
		spec.Inputs = []Input[string, testValue]{{ID: "input", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{ID: "source", Source: admissionSource(func(context.Context, CaptureRequest) (SourceRevision, error) {
				return SourceRevision{Identity: "test://aliases", URI: "test://aliases", Content: make([]byte, 16<<10)}, nil
			})}}, nil
		}, Ingest: IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
			calls.Add(1)
			return Proposal[testValue]{Changes: []Change[testValue]{put("a", "source", 0)}}, nil
		})}}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	initial := RefreshOptions{Sources: SourceSelection{"source": {Ref: "initial"}}, RequestKey: "initial"}
	run, err := instance.Refresh(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, run)
	limited := false
	var rejected RefreshOptions
	for index := 0; index < 512; index++ {
		options := RefreshOptions{Sources: SourceSelection{"source": {Ref: fmt.Sprintf("alias-%d", index)}}, RequestKey: fmt.Sprintf("alias-%d", index)}
		joined, err := instance.Refresh(ctx, options)
		if errors.Is(err, ErrLimit) {
			limited = true
			rejected = options
			break
		}
		if err != nil || joined.ID() != run.ID() {
			t.Fatal("alias did not join the same accepted build", joined, err)
		}
		if err := catalog.options.Store.read(ctx, func(st *storeState) error {
			if size := pipelineBytes(st, instance.address); size > budget {
				t.Fatalf("successful cache join exceeds pipeline budget: %d > %d", size, budget)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if !limited || calls.Load() != 1 {
		t.Fatal("expected bounded cached growth without new ingestion", limited, calls.Load())
	}
	if err := catalog.options.Store.read(ctx, func(st *storeState) error {
		selector := selectionKey(rejected.Sources)
		if pipelineBytes(st, instance.address) > budget || st.Runs[run.ID()].Targets[selector] != 0 || st.Instances[addressKey(instance.address)].Heads[selector] != "" || st.Requests[addressKey(instance.address)+":refresh:"+rejected.RequestKey] != "" {
			t.Fatal("rejected join left budget growth or selector/request changes")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	retry, err := instance.Refresh(ctx, initial)
	if err != nil || retry.ID() != run.ID() {
		t.Fatal("budget limit broke a retained request retry", retry, err)
	}
}
