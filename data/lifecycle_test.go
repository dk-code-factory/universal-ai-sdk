package data

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func lifecyclePolicy() RetentionPolicy {
	p := defaultRetention()
	p.Snapshots.KeepLast = 100
	p.Snapshots.IdleTTL = 0
	p.Snapshots.Thinning = HistoryThinning{Recent: 24 * time.Hour, Interval: 24 * time.Hour}
	p.Budget.MaxBytes = 0
	p.Lifecycle = LifecycleArchival{Revision: "host-v1", MaxEvents: 64, Grace: map[LifecycleKind]time.Duration{PRClosed: time.Hour, BranchDeleted: time.Hour, WorkflowCompleted: time.Hour, ReleaseRetired: time.Hour}}
	return p
}
func lifecycleEvent(id string, sequence uint64, kind LifecycleKind) LifecycleEvent {
	return LifecycleEvent{ID: id, Sequence: sequence, Kind: kind, PolicyRevision: "host-v1", OccurredAt: time.Now().UTC().Add(-2 * time.Hour)}
}
func recordLifecycle(t *testing.T, i *Instance[string, testValue], event LifecycleEvent) {
	t.Helper()
	if err := i.RecordLifecycle(context.Background(), event); err != nil {
		t.Fatal(err)
	}
}
func lifecycleDigest(t *testing.T, store *Store) string {
	t.Helper()
	var hash string
	if err := store.read(context.Background(), func(st *storeState) error { hash = digest(st); return nil }); err != nil {
		t.Fatal(err)
	}
	return hash
}

func TestLifecycleEveryKindGraceAndReactivation(t *testing.T) {
	t.Parallel()
	for _, kind := range []LifecycleKind{PRClosed, BranchDeleted, WorkflowCompleted, ReleaseRetired} {
		t.Run(string(kind), func(t *testing.T) {
			policy := lifecyclePolicy()
			c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &policy })
			first := publish(t, i, "first", put("first", "old", 0)).PublishedSnapshot
			head := publish(t, i, "head", put("head", "current", 0)).PublishedSnapshot
			before := thinningIDs(t, c)
			future := lifecycleEvent("close", 1, kind)
			future.OccurredAt = time.Now().Add(time.Hour)
			recordLifecycle(t, i, future)
			if _, err := c.Collect(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := thinningIDs(t, c); !reflect.DeepEqual(got, before) {
				t.Fatalf("grace removed history: %v", got)
			}
			reopen := lifecycleEvent("reopen", 2, kind)
			reopen.Reactivate = true
			recordLifecycle(t, i, reopen)
			recordLifecycle(t, i, lifecycleEvent("delayed-close", 1+2, kind))
			// A later reactivation supersedes the close even with an older timestamp.
			reopen.ID = "reopen-again"
			reopen.Sequence = 4
			reopen.OccurredAt = reopen.OccurredAt.Add(-24 * time.Hour)
			recordLifecycle(t, i, reopen)
			if _, err := c.Collect(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := thinningIDs(t, c); !reflect.DeepEqual(got, before) {
				t.Fatalf("reopening removed history: %v", got)
			}
			recordLifecycle(t, i, lifecycleEvent("final-close", 5, kind))
			if _, err := c.Collect(context.Background()); err != nil {
				t.Fatal(err)
			}
			requireThinningIDs(t, c, head)
			if _, err := i.OpenSnapshot(context.Background(), first); !errors.Is(err, ErrNotFound) {
				t.Fatalf("history still readable: %v", err)
			}
			reopen.ID = "after-collection"
			reopen.Sequence = 6
			recordLifecycle(t, i, reopen)
			if _, err := c.Collect(context.Background()); err != nil {
				t.Fatal(err)
			}
			requireThinningIDs(t, c, head)
		})
	}
}

func TestLifecycleExactGraceBoundaryAndTimestampRange(t *testing.T) {
	t.Parallel()
	for _, at := range []time.Time{time.Date(1, 1, 1, 0, 0, 1, 0, time.UTC), time.Date(1969, 12, 31, 23, 0, 0, 0, time.FixedZone("zone", 3600)), time.Date(9999, 12, 31, 22, 0, 0, 0, time.UTC)} {
		st := emptyState()
		a := Address{Namespace: "n", PipelineID: "p", DataKey: "k"}
		p := lifecyclePolicy()
		st.Definitions[definitionKey("n", "p")] = storedDefinition{Retention: p}
		event := lifecycleEvent("e", 1, PRClosed)
		event.OccurredAt = at
		st.Lifecycle[addressKey(a)] = &storedLifecycle{Address: a, Current: event}
		deadline := at.Add(time.Hour)
		if lifecycleEligible(st, a, deadline.Add(-time.Nanosecond)) || !lifecycleEligible(st, a, deadline) || !lifecycleEligible(st, a, deadline.Add(time.Nanosecond)) {
			t.Fatalf("bad grace boundary: %v", at)
		}
		p.Lifecycle.Grace[PRClosed] = time.Duration(1<<63 - 1)
		st.Definitions[definitionKey("n", "p")] = storedDefinition{Retention: p}
		if lifecycleEligible(st, a, at) {
			t.Fatal("duration overflow bypassed grace")
		}
	}
}

func TestLifecycleRetriesOrderPolicyRevisionAndReceiptLimits(t *testing.T) {
	t.Parallel()
	p := lifecyclePolicy()
	p.Lifecycle.MaxEvents = 3
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &p })
	event := lifecycleEvent("close", 10, PRClosed)
	recordLifecycle(t, i, event)
	before := lifecycleDigest(t, c.options.Store)
	retry := event
	retry.OccurredAt = retry.OccurredAt.In(time.FixedZone("offset", -3600))
	recordLifecycle(t, i, retry)
	if lifecycleDigest(t, c.options.Store) != before {
		t.Fatal("retry mutated state")
	}
	for _, conflict := range []LifecycleEvent{func() LifecycleEvent { x := event; x.Reactivate = true; return x }(), func() LifecycleEvent { x := event; x.ID = "different"; return x }()} {
		if err := i.RecordLifecycle(context.Background(), conflict); !errors.Is(err, ErrConflict) {
			t.Fatalf("conflict: %v", err)
		}
	}
	old := lifecycleEvent("old-reopen", 2, BranchDeleted)
	old.Reactivate = true
	recordLifecycle(t, i, old)
	if err := c.options.Store.read(context.Background(), func(st *storeState) error {
		if !lifecycleEligible(st, i.address, time.Now()) {
			t.Fatal("old event superseded current")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Re-register through another catalog: old receipts survive and the old
	// lifecycle revision is inapplicable until the host supplies a new event.
	other, err := New(Options{Store: c.options.Store, Namespace: c.options.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	spec := i.pipeline.spec
	p.Lifecycle.Revision = "host-v2"
	spec.Retention = &p
	newer, err := Define(other, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.options.Store.read(context.Background(), func(st *storeState) error {
		if lifecycleEligible(st, i.address, time.Now()) {
			t.Fatal("old revision archived under new policy")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	recordLifecycle(t, i, event)
	wrong := lifecycleEvent("wrong-policy", 11, PRClosed)
	if err = i.RecordLifecycle(context.Background(), wrong); !errors.Is(err, ErrStale) {
		t.Fatalf("old revision accepted: %v", err)
	}
	if err = other.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	key, err := newer.For("key")
	if err != nil {
		t.Fatal(err)
	}
	current := lifecycleEvent("new-policy", 11, WorkflowCompleted)
	current.PolicyRevision = "host-v2"
	recordLifecycle(t, key, current)
	before = lifecycleDigest(t, c.options.Store)
	over := current
	over.ID = "full"
	over.Sequence++
	if err = key.RecordLifecycle(context.Background(), over); !errors.Is(err, ErrLimit) {
		t.Fatalf("receipt bound: %v", err)
	}
	if lifecycleDigest(t, c.options.Store) != before {
		t.Fatal("full receipt transaction partially committed")
	}
	recordLifecycle(t, key, current)
}

func TestLifecycleConfigurationAndInputValidation(t *testing.T) {
	t.Parallel()
	for _, bad := range []LifecycleArchival{{Revision: "unenabled"}, {Grace: map[LifecycleKind]time.Duration{PRClosed: 0}, MaxEvents: 1}, {Revision: "v1", Grace: map[LifecycleKind]time.Duration{PRClosed: -1}, MaxEvents: 1}, {Revision: "v1", Grace: map[LifecycleKind]time.Duration{"unknown": 0}, MaxEvents: 1}, {Revision: "v1", Grace: map[LifecycleKind]time.Duration{PRClosed: 0}}} {
		p := lifecyclePolicy()
		p.Lifecycle = bad
		if err := validateRetention(p); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("accepted policy %+v: %v", bad, err)
		}
	}
	p := lifecyclePolicy()
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &p })
	for _, bad := range []LifecycleEvent{{}, func() LifecycleEvent { x := lifecycleEvent("id", 1, PRClosed); x.OccurredAt = time.Time{}; return x }(), func() LifecycleEvent { x := lifecycleEvent("id", 1, PRClosed); x.Kind = "unknown"; return x }(), func() LifecycleEvent {
		x := lifecycleEvent("id", 1, PRClosed)
		x.OccurredAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
		return x
	}()} {
		before := lifecycleDigest(t, c.options.Store)
		if err := i.RecordLifecycle(context.Background(), bad); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("accepted event %+v: %v", bad, err)
		}
		if lifecycleDigest(t, c.options.Store) != before {
			t.Fatal("invalid event mutated store")
		}
	}
	// Registered policy owns its maps; host mutation cannot silently change it.
	p.Lifecycle.Grace[PRClosed] = 24 * time.Hour
	recordLifecycle(t, i, lifecycleEvent("configured-copy", 1, PRClosed))
	if err := c.options.Store.read(context.Background(), func(st *storeState) error {
		if !lifecycleEligible(st, i.address, time.Now()) {
			t.Fatal("caller mutated registered policy")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleIsolationAcrossKeysPipelinesAndNamespaces(t *testing.T) {
	t.Parallel()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	type entry struct {
		c      *Catalog
		i      *Instance[string, testValue]
		head   SnapshotID
		before []SnapshotID
	}
	entries := []entry{}
	for _, namespace := range []string{"one", "two"} {
		c, err := New(Options{Store: store, Namespace: namespace})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		for _, pipeline := range []string{"one", "two"} {
			policy := lifecyclePolicy()
			p, err := Define(c, PipelineSpec[string, testValue]{ID: pipeline, Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Retention: &policy})
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"one", "two"} {
				i, err := p.For(key)
				if err != nil {
					t.Fatal(err)
				}
				entries = append(entries, entry{c: c, i: i})
			}
		}
		if err = c.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	for n := range entries {
		e := &entries[n]
		publish(t, e.i, "old", put("old", "old", 0))
		e.head = publish(t, e.i, "head", put("head", "new", 0)).PublishedSnapshot
	}
	counts := func() map[string]int {
		result := map[string]int{}
		if err := store.read(context.Background(), func(st *storeState) error {
			for _, s := range st.Snapshots {
				result[addressKey(s.Info.Address)]++
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return result
	}
	before := counts()
	recordLifecycle(t, entries[0].i, lifecycleEvent("shared-event-id", 1, ReleaseRetired))
	for _, e := range entries {
		if _, err = e.c.Collect(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	after := counts()
	for n, e := range entries {
		want := before[addressKey(e.i.address)]
		if n == 0 {
			want = 1
		}
		if after[addressKey(e.i.address)] != want {
			t.Fatalf("wrong key affected: %+v counts=%v", e.i.address, after)
		}
	}
	// The same identity and sequence belong to independent exact-key streams.
	recordLifecycle(t, entries[1].i, lifecycleEvent("shared-event-id", 1, BranchDeleted))
	if err = entries[1].i.PinSnapshot(context.Background(), entries[0].head, "foreign"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-key pin: %v", err)
	}
}

func TestLifecycleConcurrentReopenAndDurablePin(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"reopen", "pin"} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var enabled atomic.Bool
			entered := make(chan struct{}, 1)
			release := make(chan struct{}, 1)
			defer close(release)
			p := lifecyclePolicy()
			p.Snapshots.Rank = func(SnapshotInfo) float64 {
				if enabled.CompareAndSwap(true, false) {
					entered <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
					}
				}
				return 0
			}
			c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &p })
			old := publish(t, i, "old", put("old", "old", 0)).PublishedSnapshot
			head := publish(t, i, "head", put("head", "new", 0)).PublishedSnapshot
			before := thinningIDs(t, c)
			recordLifecycle(t, i, lifecycleEvent("closed", 1, PRClosed))
			enabled.Store(true)
			done := make(chan error, 1)
			go func() { _, err := c.Collect(ctx); done <- err }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("collector did not enter rank")
			}
			if action == "reopen" {
				e := lifecycleEvent("reopened", 2, PRClosed)
				e.Reactivate = true
				recordLifecycle(t, i, e)
			} else {
				if err := i.PinSnapshot(ctx, old, "audit"); err != nil {
					t.Fatal(err)
				}
			}
			release <- struct{}{}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("collector did not finish")
			}
			if action == "reopen" {
				if got := thinningIDs(t, c); !reflect.DeepEqual(got, before) {
					t.Fatalf("stale close deleted after reopen: %v", got)
				}
			} else {
				requireThinningIDs(t, c, old, head)
				if err := i.UnpinSnapshot(ctx, "audit"); err != nil {
					t.Fatal(err)
				}
				if _, err := c.Collect(ctx); err != nil {
					t.Fatal(err)
				}
				requireThinningIDs(t, c, head)
			}
		})
	}
}

func lifecycleFileFixture(t *testing.T, store *Store, modifiers ...func(*RetentionPolicy)) (*Catalog, *Instance[string, testValue]) {
	t.Helper()
	c, err := New(Options{Store: store, Namespace: "lifecycle-file"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	p := lifecyclePolicy()
	for _, modify := range modifiers {
		modify(&p)
	}
	pipeline, err := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Retention: &p})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	i, err := pipeline.For("key")
	if err != nil {
		t.Fatal(err)
	}
	return c, i
}
func TestLifecycleDurablePinAndCrashedLeaseAcrossStoreReopen(t *testing.T) {
	if os.Getenv("DATA_LIFECYCLE_CRASH_STORE") == "" {
		t.Parallel()
	}
	if runtime.GOOS != "linux" {
		t.Skip("file store requires Linux")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if directory := os.Getenv("DATA_LIFECYCLE_CRASH_STORE"); directory != "" {
		store, err := OpenFileStore(ctx, directory, StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_, i := lifecycleFileFixture(t, store)
		if err = i.PinSnapshot(ctx, SnapshotID(os.Getenv("DATA_LIFECYCLE_DURABLE")), "release-audit"); err != nil {
			t.Fatal(err)
		}
		view, err := i.OpenSnapshot(ctx, SnapshotID(os.Getenv("DATA_LIFECYCLE_LEASE")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = view.Pin(ctx, "crashed-lifecycle-lease"); err != nil {
			t.Fatal(err)
		}
		if err = view.Close(); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	}
	directory := filepath.Join(t.TempDir(), "store")
	store, err := OpenFileStore(ctx, directory, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	c, i := lifecycleFileFixture(t, store)
	durable := publish(t, i, "durable", put("durable", "evidence", 0)).PublishedSnapshot
	lease := publish(t, i, "lease", put("lease", "evidence", 0)).PublishedSnapshot
	head := publish(t, i, "head", put("head", "current", 0)).PublishedSnapshot
	event := lifecycleEvent("release", 1, ReleaseRetired)
	recordLifecycle(t, i, event)
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLifecycleDurablePinAndCrashedLeaseAcrossStoreReopen$", "-test.timeout=15s")
	child.Env = append(os.Environ(), "DATA_LIFECYCLE_CRASH_STORE="+directory, "DATA_LIFECYCLE_DURABLE="+string(durable), "DATA_LIFECYCLE_LEASE="+string(lease), "GORACE=atexit_sleep_ms=0")
	if output, err := child.CombinedOutput(); err != nil {
		t.Fatalf("crashed owner: %v\n%s", err, output)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenFileStore(ctx, directory, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	c, i = lifecycleFileFixture(t, reopened)
	recordLifecycle(t, i, event)
	if _, err = c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	requireThinningIDs(t, c, durable, lease, head)
	var found bool
	if err = reopened.update(ctx, func(st *storeState) error {
		for id, pin := range st.Pins {
			if pin.Name == "crashed-lifecycle-lease" {
				found = true
				pin.Expires = time.Now().Add(-time.Second)
				st.Pins[id] = pin
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("crashed lease missing")
	}
	if _, err = c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	requireThinningIDs(t, c, durable, head)
	if err = i.PinSnapshot(ctx, durable, "release-audit"); err != nil {
		t.Fatal(err)
	}
	if err = i.PinSnapshot(ctx, head, "release-audit"); !errors.Is(err, ErrConflict) {
		t.Fatalf("durable pin rebound: %v", err)
	}
	if err = i.UnpinSnapshot(ctx, "release-audit"); err != nil {
		t.Fatal(err)
	}
	if err = i.UnpinSnapshot(ctx, "release-audit"); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	requireThinningIDs(t, c, head)
}

func TestLifecycleEvidencePendingDecisionsAndApprovals(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	c, err := New(Options{Store: store, Namespace: "thin-evidence"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	policy := lifecyclePolicy()
	policy.Snapshots.Thinning.Recent = 0
	policy.History.DecisionTTL = time.Nanosecond
	guard := GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
		if r.Proposal.RequestKey == "approved" && len(r.Grants) == 0 {
			return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "exception", ChangeIndex: 0}}}, nil
		}
		if r.Proposal.RequestKey == "pending" {
			return ReviewDecision{Kind: RequestChanges, Repairs: []RepairRequest{{ChangeIndex: 0, Correction: "keep pending"}}}, nil
		}
		return ReviewDecision{Kind: Accept}, nil
	})
	spec := PipelineSpec[string, testValue]{ID: "upstream", Revision: "1", Key: StringKey(), Contract: testContract(t), Mode: Durable, Guard: guard, Retention: &policy}
	upstreamPipeline, err := Define(c, spec)
	if err != nil {
		t.Fatal(err)
	}
	upstream, err := upstreamPipeline.For("key")
	if err != nil {
		t.Fatal(err)
	}
	spec.ID = "downstream"
	spec.Mode = Durable
	spec.Guard = acceptGuard()
	spec.Inputs = []Input[string, testValue]{retentionReviewInput(PipelineSource(upstream, AcquireOptions{Freshness: CachedOnly}))}
	downstreamPipeline, err := Define(c, spec)
	if err != nil {
		t.Fatal(err)
	}
	downstream, err := downstreamPipeline.For("key")
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	receipt, err := upstream.Submit(ctx, Proposal[testValue]{RequestKey: "approved", Changes: []Change[testValue]{put("approved", "old evidence", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	state, err := upstream.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Conflicted {
		t.Fatal(state, err)
	}
	grant, err := upstream.Approve(ctx, Approval{RequestKey: "grant", ProposalID: receipt.ID, ProposalRevision: state.Submission.Revision, Conflicts: []ConflictRef{{ID: "exception"}}, Actor: "host", Reason: "approved evidence", ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	state, err = upstream.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Published {
		t.Fatal(state, err)
	}
	evidenceID := state.PublishedSnapshot
	run, err := downstream.Refresh(ctx, RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	downstreamID := waitRun(t, run).Snapshot
	pendingBase := publish(t, upstream, "pending-base", put("approved", "pending base", 1)).PublishedSnapshot
	newest := publish(t, upstream, "replace", put("approved", "newest", 2)).PublishedSnapshot
	pending, err := upstream.Submit(ctx, Proposal[testValue]{Base: pendingBase, RequestKey: "pending", Changes: []Change[testValue]{put("later", "awaiting repair", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	pendingState, err := upstream.WaitProposal(ctx, pending.ID)
	if err != nil || pendingState.Status != ChangesRequested {
		t.Fatal(pendingState, err)
	}
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
	if err = store.update(ctx, func(st *storeState) error {
		for _, s := range st.Snapshots {
			s.Info.CreatedAt = base
		}
		st.Snapshots[evidenceID].Info.CreatedAt = base.Add(time.Hour)
		st.Snapshots[pendingBase].Info.CreatedAt = base.Add(2 * time.Hour)
		st.Snapshots[newest].Info.CreatedAt = base.Add(3 * time.Hour)
		st.Snapshots[downstreamID].Info.CreatedAt = base.Add(4 * time.Hour)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	recordLifecycle(t, upstream, lifecycleEvent("upstream-close", 1, BranchDeleted))
	recordLifecycle(t, downstream, lifecycleEvent("downstream-close", 1, WorkflowCompleted))
	for n := 0; n < 2; n++ {
		if _, err = c.Collect(ctx); err != nil {
			t.Fatal(err)
		}
	}
	requireThinningIDs(t, c, evidenceID, pendingBase, newest, downstreamID)
	if err = store.read(ctx, func(st *storeState) error {
		decision := st.Decisions[receipt.ID]
		if len(decision.Grants) != 1 || decision.Grants[0].ID != grant.ID {
			t.Fatal("retained exact upstream lost decision/approval")
		}
		found := false
		for _, source := range st.Sources {
			if source.Upstream != nil && source.Upstream.ID == evidenceID {
				found = true
				if len(source.Content) == 0 || source.ContentOmitted {
					t.Fatal("retained downstream lost captured upstream evidence")
				}
			}
		}
		if !found {
			t.Fatal("exact upstream source missing")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = upstream.CancelProposal(ctx, pending.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	requireThinningIDs(t, c, evidenceID, newest, downstreamID)
}

func TestLifecycleBudgetPriorityAdmissionAndCollection(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"collect", "admission"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			gate := make(chan struct{}, 1)
			defer close(gate)
			entered := make(chan struct{}, 1)
			store, err := NewMemoryStore(StoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			c, active, value := costFixture(t, store, false, func(spec *PipelineSpec[string, testValue]) {
				spec.Retention.Lifecycle = lifecyclePolicy().Lifecycle
				spec.Retention.Snapshots.KeepLast = 100
				spec.Retention.Snapshots.IdleTTL = 0
				spec.Retention.Snapshots.Thinning = HistoryThinning{Interval: 24 * time.Hour}
				spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					if r.Proposal.RequestKey == "archival-budget" {
						entered <- struct{}{}
						select {
						case <-gate:
						case <-ctx.Done():
							return ReviewDecision{}, ctx.Err()
						}
					}
					return ReviewDecision{Kind: Accept}, nil
				})
			})
			value.Store("cheap")
			cheap := costRefresh(t, active, RefreshOptions{})
			value.Store("active-head")
			activeHead := costRefresh(t, active, RefreshOptions{})
			archived, err := active.pipeline.For("retired-key")
			if err != nil {
				t.Fatal(err)
			}
			value.Store("expensive")
			expensive := costRefresh(t, archived, RefreshOptions{})
			value.Store("retired-head")
			archivedHead := costRefresh(t, archived, RefreshOptions{})
			recordLifecycle(t, archived, lifecycleEvent("retired", 1, ReleaseRetired))
			// The archived history is a preferred thinning representative, whereas cheap
			// active history is not. The lifecycle tier must precede thinning and cost.
			var max int64
			if err = store.update(ctx, func(st *storeState) error {
				base := time.Now().UTC().Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
				for id, s := range st.Snapshots {
					if s.Info.Revision == 0 {
						removeSnapshot(st, id)
					} else {
						s.Info.CreatedAt = base
					}
				}
				st.Snapshots[activeHead.ID].Info.CreatedAt = base.Add(time.Hour)
				st.Snapshots[archivedHead.ID].Info.CreatedAt = base.Add(24 * time.Hour)
				max = pipelineBytes(st, active.address)
				if mode == "collect" {
					max--
				}
				d := st.Definitions[definitionKey("cost", "facts")]
				d.Retention.Budget.MaxBytes = max
				st.Definitions[definitionKey("cost", "facts")] = d
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			active.pipeline.policy.Budget.MaxBytes = max
			if mode == "collect" {
				if _, err = c.Collect(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				receipt, err := active.Submit(ctx, Proposal[testValue]{RequestKey: "archival-budget", Changes: []Change[testValue]{put("new", "pending", 0)}})
				if err != nil {
					t.Fatal(err)
				}
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("admitted guard did not enter")
				}
				if err = active.CancelProposal(ctx, receipt.ID); err != nil {
					t.Fatal(err)
				}
			}
			if err = store.read(ctx, func(st *storeState) error {
				if st.Snapshots[expensive.ID] != nil || st.Snapshots[cheap.ID] == nil || st.Snapshots[activeHead.ID] == nil || st.Snapshots[archivedHead.ID] == nil {
					t.Fatalf("archival budget priority: expensive=%v cheap=%v activeHead=%v retiredHead=%v", st.Snapshots[expensive.ID] != nil, st.Snapshots[cheap.ID] != nil, st.Snapshots[activeHead.ID] != nil, st.Snapshots[archivedHead.ID] != nil)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			// Durable pins and durable primary heads cannot be used to admit growth.
			if err = active.PinSnapshot(ctx, cheap.ID, "protected-budget"); err != nil {
				t.Fatal(err)
			}
			before := lifecycleDigest(t, store)
			active.pipeline.policy.Budget.MaxBytes = 1
			if _, err = active.Submit(ctx, Proposal[testValue]{RequestKey: "impossible-archive-budget", Changes: []Change[testValue]{put("no", "fit", 0)}}); !errors.Is(err, ErrLimit) {
				t.Fatalf("protected budget accepted: %v", err)
			}
			if lifecycleDigest(t, store) != before {
				t.Fatal("failed admission changed protected state")
			}
		})
	}
}

func TestLifecycleTerminalBudgetInvalidatesReopenedPlan(t *testing.T) {
	t.Parallel()
	for _, terminal := range []string{"cancel", "complete", "shutdown"} {
		t.Run(terminal, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			gate := make(chan struct{}, 1)
			defer close(gate)
			entered := make(chan struct{}, 1)
			var failRank atomic.Bool
			var preferred atomic.Value
			preferred.Store(SnapshotID(""))
			store, err := NewMemoryStore(StoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			c, i, value := costFixture(t, store, false, func(spec *PipelineSpec[string, testValue]) {
				spec.Retention.Lifecycle = lifecyclePolicy().Lifecycle
				spec.Retention.Snapshots.Rank = func(info SnapshotInfo) float64 {
					if failRank.Load() {
						panic("terminal transition invoked Rank")
					}
					if info.ID == preferred.Load().(SnapshotID) {
						return -1
					}
					return 0
				}
				spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					if r.Proposal.RequestKey == "terminal-lifecycle" {
						entered <- struct{}{}
						select {
						case <-gate:
						case <-ctx.Done():
							return ReviewDecision{}, ctx.Err()
						}
						return ReviewDecision{Kind: Reject, Reason: "bounded terminal feedback"}, nil
					}
					return ReviewDecision{Kind: Accept}, nil
				})
			})
			value.Store("expensive")
			expensive := costRefresh(t, i, RefreshOptions{})
			value.Store("cheap")
			cheap := costRefresh(t, i, RefreshOptions{})
			value.Store("current")
			head := costRefresh(t, i, RefreshOptions{})
			initial, err := i.OpenSnapshot(ctx, expensive.RebuildCost.Base)
			if err != nil {
				t.Fatal(err)
			}
			defer initial.Close()
			preferred.Store(expensive.ID)
			recordLifecycle(t, i, lifecycleEvent("closed", 1, PRClosed))
			receipt, err := i.Submit(ctx, Proposal[testValue]{RequestKey: "terminal-lifecycle", Changes: []Change[testValue]{put("host", "terminal", 0)}})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("terminal guard did not enter")
			}
			plan := i.pipeline.lastBudgetOrder()
			reopen := lifecycleEvent("reopened", 2, PRClosed)
			reopen.Reactivate = true
			recordLifecycle(t, i, reopen)
			var max int64
			if err = store.update(ctx, func(st *storeState) error {
				if len(plan.order(st, i.address)) != 0 {
					t.Fatal("lifecycle change kept a terminal custom plan")
				}
				max = pipelineBytes(st, i.address)
				d := st.Definitions[definitionKey("cost", "facts")]
				d.Retention.Budget.MaxBytes = max
				st.Definitions[definitionKey("cost", "facts")] = d
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			i.pipeline.policy.Budget.MaxBytes = max
			failRank.Store(true)
			switch terminal {
			case "cancel":
				if err = i.CancelProposal(ctx, receipt.ID); err != nil {
					t.Fatal(err)
				}
			case "complete":
				gate <- struct{}{}
				state, err := i.WaitProposal(ctx, receipt.ID)
				if err != nil || state.Status != Rejected {
					t.Fatal(state, err)
				}
			case "shutdown":
				if err = c.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err = store.read(ctx, func(st *storeState) error {
				if st.Snapshots[cheap.ID] != nil || st.Snapshots[expensive.ID] == nil || st.Snapshots[head.ID] == nil {
					t.Fatalf("terminal %s consumed stale custom plan or removed primary data", terminal)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLifecycleReceiptAndPinCapacityRollback(t *testing.T) {
	t.Parallel()
	p := lifecyclePolicy()
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &p })
	old := publish(t, i, "old", put("old", "old", 0)).PublishedSnapshot
	publish(t, i, "head", put("head", "head", 0))
	if err := c.options.Store.update(context.Background(), func(st *storeState) error {
		d := st.Definitions[definitionKey("test", "facts")]
		d.Retention.Budget.MaxBytes = pipelineBytes(st, i.address)
		st.Definitions[definitionKey("test", "facts")] = d
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := lifecycleDigest(t, c.options.Store)
	for _, operation := range []func() error{func() error {
		return i.RecordLifecycle(context.Background(), lifecycleEvent("cannot-fit", 1, PRClosed))
	}, func() error { return i.PinSnapshot(context.Background(), old, "cannot-fit") }} {
		if err := operation(); !errors.Is(err, ErrLimit) {
			t.Fatalf("budget admitted metadata: %v", err)
		}
		if lifecycleDigest(t, c.options.Store) != before {
			t.Fatal("metadata admission partially committed")
		}
	}
	// Disable the pipeline limit and admit a receipt before exercising the
	// independent store transaction limit with a different valid event.
	if err := c.options.Store.update(context.Background(), func(st *storeState) error {
		d := st.Definitions[definitionKey("test", "facts")]
		d.Retention.Budget.MaxBytes = 0
		st.Definitions[definitionKey("test", "facts")] = d
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	recordLifecycle(t, i, lifecycleEvent("pipeline-admits", 1, PRClosed))
	before = lifecycleDigest(t, c.options.Store)
	store := c.options.Store
	store.mu.Lock()
	oldLimit := store.options.MaxTransactionBytes
	store.options.MaxTransactionBytes = 1
	store.mu.Unlock()
	defer func() { store.mu.Lock(); store.options.MaxTransactionBytes = oldLimit; store.mu.Unlock() }()
	event := lifecycleEvent("store-full", 2, PRClosed)
	if err := i.RecordLifecycle(context.Background(), event); !errors.Is(err, ErrLimit) {
		t.Fatalf("store capacity admitted event: %v", err)
	}
	if lifecycleDigest(t, store) != before {
		t.Fatal("store capacity failure partially committed")
	}
	store.mu.Lock()
	store.options.MaxTransactionBytes = oldLimit
	store.mu.Unlock()
	// The identical event succeeds after changing only store capacity, proving
	// the failed attempt reached the store limit rather than pipeline admission.
	recordLifecycle(t, i, event)
	if lifecycleDigest(t, store) == before {
		t.Fatal("restored capacity did not admit event")
	}

}

func TestLifecycleRevisionReuseRequiresNewEvent(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"memory", "file"} {
		t.Run(kind, func(t *testing.T) {
			if kind == "file" && runtime.GOOS != "linux" {
				t.Skip("file store requires Linux")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			var store *Store
			var err error
			directory := filepath.Join(t.TempDir(), "store")
			if kind == "file" {
				store, err = OpenFileStore(ctx, directory, StoreOptions{})
			} else {
				store, err = NewMemoryStore(StoreOptions{})
			}
			if err != nil {
				t.Fatal(err)
			}
			initialStore := store
			t.Cleanup(func() { _ = initialStore.Close() })
			customRank := func(p *RetentionPolicy) {
				p.Snapshots.Eviction = CheapestToRebuild
				p.Snapshots.Rank = func(SnapshotInfo) float64 { return 0 }
			}
			c, i := lifecycleFileFixture(t, store, customRank)
			publish(t, i, "old", put("old", "history", 0))
			head := publish(t, i, "head", put("head", "current", 0)).PublishedSnapshot
			before := thinningIDs(t, c)
			event := lifecycleEvent("original-A", 1, PRClosed)
			recordLifecycle(t, i, event)
			policy := i.pipeline.policy
			redefine := func(next LifecycleArchival) {
				t.Helper()
				other, err := New(Options{Store: store, Namespace: c.options.Namespace})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = other.Close() })
				spec := i.pipeline.spec
				replacement := policy
				replacement.Lifecycle = next
				spec.Retention = &replacement
				if _, err = Define(other, spec); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = i.pipeline.budgetOrder(ctx); err != nil {
				t.Fatal(err)
			}
			plan := i.pipeline.lastBudgetOrder()
			if err = store.read(ctx, func(st *storeState) error {
				if len(plan.order(st, i.address)) == 0 {
					t.Fatal("custom plan was not applicable before transition")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			versionB := copyJSON(policy.Lifecycle)
			versionB.Revision = "host-v2"
			redefine(versionB)
			redefine(policy.Lifecycle)
			if err = store.read(ctx, func(st *storeState) error {
				d := st.Definitions[definitionKey(c.options.Namespace, i.address.PipelineID)]
				// Hold registration fixed to distinguish transition invalidation from
				// the independently refreshed callback registration identity.
				d.RankingPolicyID = plan.Registration
				if plan.matches(d, c.options.Namespace, i.address.PipelineID) {
					t.Fatal("revision rollback retained stale rank plan")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if kind == "file" {
				if err = c.Close(); err != nil {
					t.Fatal(err)
				}
				if err = store.Close(); err != nil {
					t.Fatal(err)
				}
				reopened, reopenErr := OpenFileStore(ctx, directory, StoreOptions{})
				if reopenErr != nil {
					t.Fatal(reopenErr)
				}
				t.Cleanup(func() { _ = reopened.Close() })
				store = reopened
				c, i = lifecycleFileFixture(t, store, customRank)
			}
			// Old retries must not adopt a later policy transition's identity.
			recordLifecycle(t, i, event)
			if _, err = c.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			if got := thinningIDs(t, c); !reflect.DeepEqual(got, before) {
				t.Fatalf("A-to-B-to-A revived old closure: got %v want %v", got, before)
			}
			event.ID = "new-A"
			event.Sequence = 2
			recordLifecycle(t, i, event)
			if _, err = c.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			requireThinningIDs(t, c, head)
			latest := publish(t, i, "latest", put("latest", "current", 0)).PublishedSnapshot
			before = thinningIDs(t, c)
			redefine(LifecycleArchival{})
			redefine(policy.Lifecycle)
			recordLifecycle(t, i, event)
			if _, err = c.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			if got := thinningIDs(t, c); !reflect.DeepEqual(got, before) {
				t.Fatalf("disable/re-enable revived old closure: got %v want %v", got, before)
			}
			event.ID = "after-enable"
			event.Sequence = 3
			recordLifecycle(t, i, event)
			longer := copyJSON(policy.Lifecycle)
			longer.Grace[PRClosed] = 24 * time.Hour
			redefine(longer)
			if _, err = c.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			if got := thinningIDs(t, c); !reflect.DeepEqual(got, before) {
				t.Fatal("same-revision grace extension did not reinterpret current event")
			}
			// The current event remains applicable when only grace changes under the
			// same revision, so shortening grace must archive without another event.
			shorter := copyJSON(policy.Lifecycle)
			shorter.Grace[PRClosed] = 0
			redefine(shorter)
			if _, err = c.Collect(ctx); err != nil {
				t.Fatal(err)
			}
			requireThinningIDs(t, c, latest)
		})
	}
}

func TestLifecyclePolicyEpochOverflowRollsBack(t *testing.T) {
	t.Parallel()
	p := lifecyclePolicy()
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &p })
	if err := c.options.Store.update(context.Background(), func(st *storeState) error {
		d := st.Definitions[definitionKey("test", "facts")]
		d.LifecycleEpoch = ^uint64(0)
		st.Definitions[definitionKey("test", "facts")] = d
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := lifecycleDigest(t, c.options.Store)
	other, err := New(Options{Store: c.options.Store, Namespace: c.options.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	spec := i.pipeline.spec
	p.Lifecycle.Revision = "overflow"
	spec.Retention = &p
	if _, err = Define(other, spec); !errors.Is(err, ErrLimit) {
		t.Fatalf("epoch overflow: %v", err)
	}
	if lifecycleDigest(t, c.options.Store) != before {
		t.Fatal("epoch overflow partially changed policy")
	}
	// A same-revision grace edit needs no new transition counter value.
	p.Lifecycle.Revision = "host-v1"
	p.Lifecycle.Grace[PRClosed] = 0
	if _, err = Define(other, spec); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleRejectsMalformedPolicyRevisionBeforeCopy(t *testing.T) {
	t.Parallel()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	c, err := New(Options{Store: store, Namespace: "invalid-policy"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	p := lifecyclePolicy()
	p.Lifecycle.Revision = string([]byte{0xff})
	before := lifecycleDigest(t, store)
	_, err = Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Retention: &p})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("malformed policy revision was changed and accepted: %v", err)
	}
	if lifecycleDigest(t, store) != before {
		t.Fatal("invalid policy registered state")
	}
}

func TestLifecycleValidatesUTCYearBeforeReceiptAdmission(t *testing.T) {
	t.Parallel()
	p := lifecyclePolicy()
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &p })
	for n, stamp := range []time.Time{
		time.Date(1, 1, 1, 0, 30, 0, 0, time.FixedZone("plus-one", 3600)),
		time.Date(9999, 12, 31, 23, 30, 0, 0, time.FixedZone("minus-one", -3600)),
	} {
		before := lifecycleDigest(t, c.options.Store)
		event := lifecycleEvent(string(rune('a'+n)), uint64(n+1), PRClosed)
		event.OccurredAt = stamp
		if err := i.RecordLifecycle(context.Background(), event); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid UTC year %d admitted from %v: %v", stamp.UTC().Year(), stamp, err)
		}
		if lifecycleDigest(t, c.options.Store) != before {
			t.Fatal("invalid UTC year changed receipts")
		}
	}
	// These local calendar dates are outside the documented UTC range, but their
	// normalized instants are valid and must accept equivalent UTC retries.
	for n, stamp := range []time.Time{
		time.Date(0, 12, 31, 23, 30, 0, 0, time.FixedZone("minus-one", -3600)),
		time.Date(10000, 1, 1, 0, 30, 0, 0, time.FixedZone("plus-one", 3600)),
	} {
		event := lifecycleEvent(string(rune('c'+n)), uint64(n+3), BranchDeleted)
		event.OccurredAt = stamp
		recordLifecycle(t, i, event)
		before := lifecycleDigest(t, c.options.Store)
		event.OccurredAt = stamp.UTC()
		recordLifecycle(t, i, event)
		if lifecycleDigest(t, c.options.Store) != before {
			t.Fatal("equivalent UTC boundary retry mutated receipts")
		}
	}
}
