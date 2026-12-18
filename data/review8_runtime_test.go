package data

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPartialCacheCaptureCollectionReturnsStale(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var pause atomic.Bool
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Mode = Cache
		policy := defaultRetention()
		policy.Snapshots.KeepLast = 0
		spec.Retention = &policy
		for _, key := range []string{"a", "b"} {
			key := key
			spec.Inputs = append(spec.Inputs, Input[string, testValue]{ID: key, Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
				return []SourceBinding{{ID: key, Source: admissionSource(func(ctx context.Context, _ CaptureRequest) (SourceRevision, error) {
					if key == "a" && pause.CompareAndSwap(true, false) {
						close(entered)
						select {
						case <-release:
						case <-ctx.Done():
							return SourceRevision{}, ctx.Err()
						}
					}
					return SourceRevision{Identity: "test://" + key, URI: "test://" + key, Content: []byte(key)}, nil
				})}}, nil
			}, Ingest: IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
				return Proposal[testValue]{Changes: []Change[testValue]{put(key, key, 0)}}, nil
			})})
		}
	})
	warm, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	snapshot := waitRun(t, warm).Snapshot
	type result struct {
		err        error
		panicValue any
	}
	done := make(chan result, 1)
	joined := make(chan struct{})
	defer func() {
		unblock()
		cancel()
		select {
		case <-joined:
		case <-time.After(time.Second):
			t.Error("refresh caller did not stop after release")
		}
	}()
	pause.Store(true)
	go func() {
		defer close(joined)
		r := result{}
		defer func() { r.panicValue = recover(); done <- r }()
		_, r.err = i.Refresh(ctx, RefreshOptions{InputIDs: []string{"a"}})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, e = c.Collect(ctx); e != nil {
		t.Fatal(e)
	}
	if e = c.options.Store.read(ctx, func(st *storeState) error {
		if st.Snapshots[snapshot] != nil {
			t.Error("collection did not remove unpinned cache head")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	unblock()
	select {
	case r := <-done:
		if r.panicValue != nil || !errors.Is(r.err, ErrStale) {
			t.Fatalf("collected capture: panic=%v error=%v", r.panicValue, r.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	retry, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal("full rebuild retry", e)
	}
	rebuilt := waitRun(t, retry)
	view, e := i.OpenSnapshot(ctx, rebuilt.Snapshot)
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	for _, key := range []string{"a", "b"} {
		record, e := view.Get(ctx, key)
		if e != nil || record.Value.Text != key {
			t.Fatal("rebuilt record", key, record, e)
		}
	}
}

func TestFailedRunCommitDoesNotEmitTerminalEvent(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	events := make(chan Event, 8)
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://event", URI: "test://event", Content: []byte("small")}})
		input.Ingest = IngestorFunc[string, testValue](func(ctx context.Context, _ IngestRequest[string, testValue]) (Proposal[testValue], error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return Proposal[testValue]{}, ctx.Err()
			}
			return Proposal[testValue]{}, errors.New("ingest failure")
		})
		spec.Inputs = []Input[string, testValue]{input}
	})
	c.options.OnEvent = func(e Event) {
		if strings.HasPrefix(e.Kind, "run.") {
			events <- e
		}
	}
	run, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	store := c.options.Store
	store.mu.Lock()
	old := store.options.MaxTransactionBytes
	store.options.MaxTransactionBytes = 1
	store.mu.Unlock()
	defer func() { store.mu.Lock(); store.options.MaxTransactionBytes = old; store.mu.Unlock() }()
	unblock()
	waitWorkerIdle(t, c, "run:"+string(run.ID()))
	if status, e := run.Status(ctx); e != nil || status != RunRunning {
		t.Fatal("failed transaction changed durable status", status, e)
	}
	select {
	case event := <-events:
		t.Fatal("terminal event without committed outcome", event)
	default:
	}
	store.mu.Lock()
	store.options.MaxTransactionBytes = old
	store.mu.Unlock()
	var fence uint64
	var lease time.Time
	if e = store.read(ctx, func(st *storeState) error {
		fence = st.Runs[run.ID()].Fence
		lease = st.Runs[run.ID()].Lease
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if !lease.After(time.Now()) {
		t.Fatal("failed-commit fixture no longer has a valid lease")
	}
	c.renew()
	if e = store.read(ctx, func(st *storeState) error {
		if !st.Runs[run.ID()].Lease.Equal(lease) {
			t.Error("finished worker retained an indefinitely renewable lease")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if !i.finishRun(run.ID(), fence, RunFailed, "", "ingestion_failed") {
		t.Fatal("successful retry did not persist outcome")
	}
	if outcome, e := run.Wait(ctx); e != nil || outcome.Status != RunFailed {
		t.Fatal("persisted failure unavailable", outcome, e)
	}
}

func TestRunCompletionFitsAdmittedPipelineBudget(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const limit = int64(8 << 10)
	for padding := int(limit); padding >= 0; padding -= 8 {
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
			policy := defaultRetention()
			policy.Budget.MaxBytes = limit
			spec.Retention = &policy
			input := retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://capacity", URI: "test://capacity", Content: []byte("small")}})
			input.Ingest = IngestorFunc[string, testValue](func(ctx context.Context, _ IngestRequest[string, testValue]) (Proposal[testValue], error) {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return Proposal[testValue]{}, ctx.Err()
				}
				return Proposal[testValue]{}, errors.New("ingest failure")
			})
			spec.Inputs = []Input[string, testValue]{input}
		})
		run, e := i.Refresh(ctx, RefreshOptions{RequestKey: strings.Repeat("r", padding)})
		if errors.Is(e, ErrLimit) {
			unblock()
			if e = c.Close(); e != nil {
				t.Fatal(e)
			}
			continue
		}
		if e != nil {
			unblock()
			t.Fatal(e)
		}
		defer unblock()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if e = c.options.Store.read(ctx, func(st *storeState) error {
			if n := pipelineBytes(st, i.address); n > limit {
				t.Errorf("claim exceeded admitted budget: %d > %d", n, limit)
			}
			return nil
		}); e != nil {
			t.Fatal(e)
		}
		unblock()
		outcome, e := run.Wait(ctx)
		if e != nil || outcome.Status != RunFailed {
			t.Fatal("completion lost", outcome, e)
		}
		if e = c.options.Store.read(ctx, func(st *storeState) error {
			if n := pipelineBytes(st, i.address); n > limit {
				t.Errorf("completion exceeded admitted budget: %d > %d (padding %d)", n, limit, padding)
			}
			return nil
		}); e != nil {
			t.Fatal(e)
		}
		return
	}
	t.Fatal("no admissible request found within bounded search")
}

func TestTriggerLastSuccessTracksRunsOnly(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	seen := make(chan time.Time, 4)
	var fail atomic.Bool
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://success", URI: "test://success", Content: []byte("small")}})
		original := input.Ingest
		input.Ingest = IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
			if fail.Load() {
				return Proposal[testValue]{}, errors.New("ingest failure")
			}
			return original.Ingest(ctx, r)
		})
		input.Triggers.Condition = func(_ context.Context, r TriggerContext[string]) (bool, error) {
			seen <- r.LastSuccessfulRun
			return false, nil
		}
		spec.Inputs = []Input[string, testValue]{input}
	})
	condition := func(id string) time.Time {
		t.Helper()
		if e := i.Notify(ctx, TriggerEvent{ID: id, Kind: HostSignal}); e != nil {
			t.Fatal(e)
		}
		select {
		case stamp := <-seen:
			return stamp
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return time.Time{}
		}
	}
	publish(t, i, "host-before", put("host", "first", 0))
	if stamp := condition("before-run"); !stamp.IsZero() {
		t.Fatalf("host proposal invented successful run: %s", stamp)
	}
	run, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	stamp := condition("after-run")
	if stamp.IsZero() {
		t.Fatal("successful run did not advance timestamp")
	}
	host := get(t, i, "host")
	publish(t, i, "host-after", put("host", "second", host.Revision))
	if after := condition("after-host"); !after.Equal(stamp) {
		t.Fatal("host write reset run clock", stamp, after)
	}
	fail.Store(true)
	failed, e := i.Refresh(ctx, RefreshOptions{Force: true})
	if e != nil {
		t.Fatal(e)
	}
	if outcome, e := failed.Wait(ctx); e != nil || outcome.Status != RunFailed {
		t.Fatal("failed run control", outcome, e)
	}
	if after := condition("after-failure"); !after.Equal(stamp) {
		t.Fatal("failed run reset success clock", stamp, after)
	}
}

func TestSharedSourceAccountingKeepsIndependentOwners(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	catalog, err := New(Options{Store: store, Namespace: "shared"})
	if err != nil {
		t.Fatal(err)
	}
	defer catalog.Close()
	instances := []*Instance[string, testValue]{}
	for _, id := range []string{"a", "b"} {
		input := retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://shared", URI: "test://shared", Content: []byte("same")}})
		pipeline, err := Define(catalog, PipelineSpec[string, testValue]{ID: id, Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Inputs: []Input[string, testValue]{input}})
		if err != nil {
			t.Fatal(err)
		}
		instance, err := pipeline.For("key")
		if err != nil {
			t.Fatal(err)
		}
		instances = append(instances, instance)
	}
	if err = catalog.Start(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := instances[0].Refresh(ctx, RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, first)
	var before int64
	if err = store.read(ctx, func(st *storeState) error { before = pipelineBytes(st, instances[0].address); return nil }); err != nil {
		t.Fatal(err)
	}
	second, err := instances[1].Refresh(ctx, RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, second)
	if err = store.read(ctx, func(st *storeState) error {
		if len(st.Sources) != 1 {
			t.Error("fixture did not share a captured source")
		}
		if after := pipelineBytes(st, instances[0].address); after != before {
			t.Errorf("another pipeline changed retained owner charge: %d -> %d", before, after)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
