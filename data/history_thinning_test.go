package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"sync/atomic"
	"testing"
	"time"
)

func thinningPolicy() RetentionPolicy {
	p := defaultRetention()
	p.Snapshots.KeepLast = 0
	p.Snapshots.IdleTTL = 0
	p.Snapshots.Thinning = HistoryThinning{Recent: 24 * time.Hour, Interval: 24 * time.Hour}
	p.Budget.MaxBytes = 0
	return p
}

// Publish through the ordinary review/publication path; only the persisted clock
// is controlled so collection tests never depend on waiting for history to age.
func thinningPublications(t *testing.T, i *Instance[string, testValue], times ...time.Time) []SnapshotID {
	t.Helper()
	ids := make([]SnapshotID, len(times))
	for n := range times {
		ids[n] = publish(t, i, fmt.Sprintf("thin-%d", n), put(fmt.Sprintf("record-%d", n), "history", 0)).PublishedSnapshot
	}
	if err := i.pipeline.catalog.options.Store.update(context.Background(), func(st *storeState) error {
		for _, snapshot := range st.Snapshots {
			if snapshot.Info.Address == i.address && snapshot.Info.Revision == 0 {
				snapshot.Info.CreatedAt = times[0]
			}
		}
		for n, id := range ids {
			st.Snapshots[id].Info.CreatedAt = times[n]
			st.Snapshots[id].LastAccess = time.Now().UTC()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return ids
}

func thinningIDs(t *testing.T, c *Catalog) []SnapshotID {
	t.Helper()
	ids := []SnapshotID{}
	if err := c.options.Store.read(context.Background(), func(st *storeState) error {
		for id, s := range st.Snapshots {
			if s.Info.Address.Namespace == c.options.Namespace {
				ids = append(ids, id)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func requireThinningIDs(t *testing.T, c *Catalog, want ...SnapshotID) {
	t.Helper()
	want = append([]SnapshotID(nil), want...)
	sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
	if got := thinningIDs(t, c); !reflect.DeepEqual(got, want) {
		t.Fatalf("retained snapshots = %v, want %v", got, want)
	}
}

func TestHistoryThinningDenseSparseAndRepeatedCollection(t *testing.T) {
	t.Parallel()
	p := thinningPolicy()
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &p })
	now := time.Now().UTC()
	base := now.Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
	ids := thinningPublications(t, i, base, base.Add(time.Hour), base.Add(23*time.Hour), base.Add(24*time.Hour), base.Add(25*time.Hour), now.Add(-23*time.Hour), now.Add(-2*time.Hour), now.Add(-time.Hour), now.Add(time.Hour), now)
	other, err := i.pipeline.For("other-key")
	if err != nil {
		t.Fatal(err)
	}
	otherIDs := thinningPublications(t, other, base.Add(2*time.Hour), base.Add(3*time.Hour), now)
	report, err := c.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []SnapshotID{ids[2], ids[4], ids[5], ids[6], ids[7], ids[8], ids[9], otherIDs[1], otherIDs[2]}
	requireThinningIDs(t, c, want...)
	if report.Snapshots != 6 {
		t.Fatalf("removed %d, want 6", report.Snapshots)
	}
	for n := 0; n < 3; n++ {
		report, err = c.Collect(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		requireThinningIDs(t, c, want...)
		if report.Snapshots != 0 {
			t.Fatalf("repeated collection removed representative: %+v", report)
		}
	}
}

func TestHistoryThinningBoundariesAndTimeRange(t *testing.T) {
	t.Parallel()
	for _, now := range []time.Time{time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC), time.Date(2400, 1, 1, 0, 0, 0, 0, time.UTC)} {
		st := emptyState()
		address := Address{Namespace: "n", PipelineID: "p", DataKey: "k"}
		policy := thinningPolicy()
		policy.Snapshots.Thinning.Interval = 7 * time.Hour
		st.Definitions[definitionKey("n", "p")] = storedDefinition{Retention: policy}
		boundary := now.Add(-10 * 24 * time.Hour).Truncate(7 * time.Hour)
		stamps := map[SnapshotID]time.Time{
			"before": boundary.Add(-time.Nanosecond), "on": boundary, "after": boundary.Add(time.Nanosecond),
			"tie-z": boundary.Add(time.Hour), "tie-a": boundary.Add(time.Hour).In(time.FixedZone("offset", 3600)),
			"cutoff": now.Add(-24 * time.Hour), "older-than-cutoff": now.Add(-24*time.Hour - time.Nanosecond),
			"recent-newer": now.Add(-23 * time.Hour), "future": now.Add(time.Hour),
		}
		for id, stamp := range stamps {
			st.Snapshots[id] = &storedSnapshot{Info: SnapshotInfo{ID: id, Address: address, CreatedAt: stamp}}
		}
		got := thinnedHistory(st, now)
		for _, id := range []SnapshotID{"before", "tie-a", "cutoff", "recent-newer", "future"} {
			if !got[id] {
				t.Fatalf("%v: lost %s at interval/dense boundary", now, id)
			}
		}
		for _, id := range []SnapshotID{"on", "after", "tie-z", "older-than-cutoff"} {
			if got[id] {
				t.Fatalf("%v: kept nonrepresentative %s", now, id)
			}
		}
	}
}

func TestHistoryThinningCountAgeIdleAndEphemeral(t *testing.T) {
	t.Parallel()
	for _, rule := range []string{"count", "age", "idle", "ephemeral"} {
		t.Run(rule, func(t *testing.T) {
			p := thinningPolicy()
			p.Snapshots.KeepLast = 2
			if rule == "age" {
				p.Snapshots.MaxAge = 48 * time.Hour
			}
			if rule == "idle" {
				p.Snapshots.IdleTTL = time.Hour
			}
			c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Retention = &p
				if rule == "ephemeral" {
					spec.Mode = Ephemeral
				}
			})
			now := time.Now().UTC()
			base := now.Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
			ids := thinningPublications(t, i, base, base.Add(time.Hour), base.Add(2*time.Hour), base.Add(3*time.Hour), now)
			if rule == "idle" {
				if err := c.options.Store.update(context.Background(), func(st *storeState) error {
					for _, snapshot := range st.Snapshots {
						if snapshot.Info.CreatedAt.Before(now.Add(-time.Hour)) {
							snapshot.LastAccess = now.Add(-2 * time.Hour)
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := c.Collect(context.Background()); err != nil {
				t.Fatal(err)
			}
			got := thinningIDs(t, c)
			switch rule {
			case "count":
				if len(got) != 3 {
					t.Fatalf("KeepLast floor should retain two history entries plus head: %v", got)
				}
				found := false
				for _, id := range got {
					found = found || id == ids[3]
				}
				if !found {
					t.Fatal("count floor removed interval representative")
				}
			case "age", "idle":
				requireThinningIDs(t, c, ids[4])
			case "ephemeral":
				if len(got) != 0 {
					t.Fatalf("ephemeral mode retained optional thinning history: %v", got)
				}
			}
		})
	}
}

func TestHistoryThinningInvalidConfiguration(t *testing.T) {
	t.Parallel()
	for _, bad := range []HistoryThinning{{Recent: -1, Interval: time.Hour}, {Interval: -1}, {Recent: time.Hour}} {
		p := thinningPolicy()
		p.Snapshots.Thinning = bad
		if err := validateRetention(p); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("accepted %+v: %v", bad, err)
		}
	}
	for _, valid := range []HistoryThinning{{}, {Interval: time.Hour}, {Recent: time.Hour, Interval: time.Nanosecond}} {
		p := thinningPolicy()
		p.Snapshots.Thinning = valid
		if err := validateRetention(p); err != nil {
			t.Fatal(valid, err)
		}
	}
}

func TestHistoryThinningFreshProcessCollection(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("local file store requires Linux")
	}
	if directory := os.Getenv("DATA_THIN_CHILD_STORE"); directory != "" {
		store, err := OpenFileStore(context.Background(), directory, StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		c, _ := thinningFileFixture(t, store)
		if _, err = c.Collect(context.Background()); err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(thinningIDs(t, c))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(os.Getenv("DATA_THIN_CHILD_RESULT"), b, 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "store")
	store, err := OpenFileStore(context.Background(), directory, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	c, i := thinningFileFixture(t, store)
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
	ids := thinningPublications(t, i, base, base.Add(time.Hour), base.Add(24*time.Hour), base.Add(25*time.Hour), base.Add(25*time.Hour), time.Now().Add(-time.Hour), time.Now())
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	tie := ids[3]
	if ids[4] < tie {
		tie = ids[4]
	}
	want := []SnapshotID{ids[1], tie, ids[5], ids[6]}
	sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
	for n := 0; n < 2; n++ {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		result := filepath.Join(t.TempDir(), "result.json")
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHistoryThinningFreshProcessCollection$")
		cmd.Env = append(os.Environ(), "DATA_THIN_CHILD_STORE="+directory, "DATA_THIN_CHILD_RESULT="+result)
		output, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("fresh collector: %v\n%s", err, output)
		}
		b, err := os.ReadFile(result)
		if err != nil {
			t.Fatal(err)
		}
		var got []SnapshotID
		if err = json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("fresh process retained %v, want %v", got, want)
		}
	}
}

func thinningFileFixture(t *testing.T, store *Store) (*Catalog, *Instance[string, testValue]) {
	t.Helper()
	c, err := New(Options{Store: store, Namespace: "thinning-file"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	policy := thinningPolicy()
	p, err := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Retention: &policy})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	i, err := p.For("key")
	if err != nil {
		t.Fatal(err)
	}
	return c, i
}

func TestHistoryThinningConcurrentProtectionAndPublication(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var enabled atomic.Bool
	entered := make(chan SnapshotInfo, 1)
	resume := make(chan struct{}, 1)
	defer close(resume)
	p := thinningPolicy()
	p.Snapshots.Rank = func(info SnapshotInfo) float64 {
		if enabled.CompareAndSwap(true, false) {
			entered <- info
			select {
			case <-resume:
			case <-ctx.Done():
			}
		}
		return 0
	}
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &p })
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
	ids := thinningPublications(t, i, base, base.Add(time.Hour), base.Add(2*time.Hour), time.Now())
	done := make(chan error, 1)
	enabled.Store(true)
	go func() { _, err := c.Collect(ctx); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("collector did not reach callback")
	}
	view, err := i.OpenSnapshot(ctx, ids[0])
	if err != nil {
		t.Fatal(err)
	}
	pin, err := view.Pin(ctx, "nonrepresentative")
	_ = view.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	// Renew the acquired pin while the collector holds a stale read, then publish
	// a new durable head. Both must be observed by its deletion transaction.
	var expires time.Time
	if err = c.options.Store.read(ctx, func(st *storeState) error { expires = st.Pins[pin.id].Expires; return nil }); err != nil {
		t.Fatal(err)
	}
	c.renew()
	newest := publish(t, i, "while-ranking", put("new-current", "new", 0)).PublishedSnapshot
	if err = c.options.Store.update(ctx, func(st *storeState) error {
		if !st.Pins[pin.id].Expires.After(expires) {
			t.Fatal("named pin lease was not renewed")
		}
		// Make the newly published head a nonrepresentative as well. Its
		// durable-head protection must win independently of thinning preference.
		st.Snapshots[newest].Info.CreatedAt = base.Add(30 * time.Minute)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	resume <- struct{}{}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("collection did not finish")
	}
	requireThinningIDs(t, c, ids[0], ids[2], ids[3], newest)
	if _, err = c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	requireThinningIDs(t, c, ids[0], ids[2], ids[3], newest)
}

func TestHistoryThinningBudgetCostPriorityAndExhaustion(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"collect", "admission"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			store, err := NewMemoryStore(StoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			release := make(chan struct{})
			defer close(release)
			entered := make(chan struct{}, 1)
			c, i, value := costFixture(t, store, false, func(spec *PipelineSpec[string, testValue]) {
				spec.Retention.Snapshots.KeepLast = 3
				spec.Retention.Snapshots.IdleTTL = 0
				spec.Retention.Snapshots.Thinning = HistoryThinning{Interval: 24 * time.Hour}
				spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					if r.Proposal.RequestKey == "budget-thinning" {
						entered <- struct{}{}
						select {
						case <-release:
						case <-ctx.Done():
							return ReviewDecision{}, ctx.Err()
						}
					}
					return ReviewDecision{Kind: Accept}, nil
				})
			})
			value.Store("expensive")
			expensive := costRefresh(t, i, RefreshOptions{})
			value.Store("unreported")
			unknown := costRefresh(t, i, RefreshOptions{})
			value.Store("cheap")
			representative := costRefresh(t, i, RefreshOptions{})
			value.Store("current")
			current := costRefresh(t, i, RefreshOptions{})
			base := time.Now().UTC().Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
			var max int64
			if err = store.update(ctx, func(st *storeState) error {
				for _, s := range st.Snapshots {
					if s.Info.Revision == 0 {
						s.Info.CreatedAt = base
					}
				}
				for n, id := range []SnapshotID{expensive.ID, unknown.ID, representative.ID} {
					st.Snapshots[id].Info.CreatedAt = base.Add(time.Duration(n) * time.Hour)
				}
				max = pipelineBytes(st, i.address)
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
			i.pipeline.policy.Budget.MaxBytes = max
			var receipt Submission
			if mode == "collect" {
				_, err = c.Collect(ctx)
			} else {
				receipt, err = i.Submit(ctx, Proposal[testValue]{RequestKey: "budget-thinning", Changes: []Change[testValue]{put("new", "pending", 0)}})
				if err == nil {
					select {
					case <-entered:
					case <-ctx.Done():
						t.Fatal("budget guard did not start")
					}
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = store.read(ctx, func(st *storeState) error {
				// Cost is secondary to thinning preference: the cheap representative must
				// outlive the expensive complete nonrepresentative. Within nonreps complete
				// observed cost is evicted before unknown cost, as in ordinary cost retention.
				if st.Snapshots[expensive.ID] != nil || st.Snapshots[unknown.ID] == nil || st.Snapshots[representative.ID] == nil || st.Snapshots[current.ID] == nil {
					t.Fatalf("budget failed thinning/cost tiers: expensive=%v unknown=%v representative=%v head=%v", st.Snapshots[expensive.ID] != nil, st.Snapshots[unknown.ID] != nil, st.Snapshots[representative.ID] != nil, st.Snapshots[current.ID] != nil)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if mode == "admission" {
				if err = i.CancelProposal(ctx, receipt.ID); err != nil {
					t.Fatal(err)
				}
			}
			// A live pin on a nonrepresentative and the durable head survive an
			// impossible admission budget. The rejected transaction rolls back deletions.
			view, err := i.OpenSnapshot(ctx, unknown.ID)
			if err != nil {
				t.Fatal(err)
			}
			pin, err := view.Pin(ctx, "budget-evidence")
			_ = view.Close()
			if err != nil {
				t.Fatal(err)
			}
			defer pin.Close()
			before := thinningIDs(t, c)
			i.pipeline.policy.Budget.MaxBytes = 1
			if _, err = i.Submit(ctx, Proposal[testValue]{RequestKey: "cannot-fit-thinning", Changes: []Change[testValue]{put("cannot", "fit", 0)}}); !errors.Is(err, ErrLimit) {
				t.Fatalf("protected budget admitted growth: %v", err)
			}
			if got := thinningIDs(t, c); !reflect.DeepEqual(got, before) {
				t.Fatalf("failed budget partially evicted history: %v -> %v", before, got)
			}
		})
	}
}

func TestHistoryThinningPolicyChangeDuringCollection(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var enabled atomic.Bool
	var callbacks atomic.Int32
	entered := make(chan struct{}, 1)
	release := make(chan struct{}, 1)
	defer close(release)
	p := thinningPolicy()
	p.Snapshots.Thinning = HistoryThinning{}
	p.Snapshots.Rank = func(SnapshotInfo) float64 {
		callbacks.Add(1)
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
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
	ids := thinningPublications(t, i, base, base.Add(time.Hour), time.Now())
	done := make(chan error, 1)
	enabled.Store(true)
	go func() { _, err := c.Collect(ctx); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("Rank did not start")
	}
	// A second catalog re-registers the same pipeline while the original catalog
	// is evaluating its old callback. Its stored policy must govern deletion.
	other, err := New(Options{Store: c.options.Store, Namespace: c.options.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	policy := thinningPolicy()
	spec := i.pipeline.spec
	spec.Retention = &policy
	if _, err = Define(other, spec); err != nil {
		t.Fatal(err)
	}
	release <- struct{}{}
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("collection did not finish")
	}
	requireThinningIDs(t, c, ids[1], ids[2])
	beforeCallbacks := callbacks.Load()
	if _, err = c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	if callbacks.Load() != beforeCallbacks {
		t.Fatal("stale catalog executed an old policy callback")
	}
	plan := i.pipeline.lastBudgetOrder()
	if err = c.options.Store.read(ctx, func(st *storeState) error {
		if len(plan.order(st, i.address)) != 0 {
			t.Fatal("old registration/thinning plan remained applicable")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryThinningEvidencePendingDecisionsAndApprovals(t *testing.T) {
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
	policy := thinningPolicy()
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
	spec := PipelineSpec[string, testValue]{ID: "upstream", Revision: "1", Key: StringKey(), Contract: testContract(t), Mode: Cache, Guard: guard, Retention: &policy}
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

func TestHistoryThinningCrashedOwnerLease(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("local file store requires Linux")
	}
	if os.Getenv("DATA_THIN_CRASH_STORE") == "" {
		t.Parallel()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if directory := os.Getenv("DATA_THIN_CRASH_STORE"); directory != "" {
		store, err := OpenFileStore(ctx, directory, StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_, i := thinningFileFixture(t, store)
		view, err := i.OpenSnapshot(ctx, SnapshotID(os.Getenv("DATA_THIN_CRASH_SNAPSHOT")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = view.Pin(ctx, "crashed-thinning-owner"); err != nil {
			t.Fatal(err)
		}
		if err = view.Close(); err != nil {
			t.Fatal(err)
		}
		// Exit without any deferred cleanup: the persisted pin belongs to a process
		// that no longer exists, so only its lease can protect the nonrepresentative.
		os.Exit(0)
	}
	directory := filepath.Join(t.TempDir(), "store")
	store, err := OpenFileStore(ctx, directory, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	c, i := thinningFileFixture(t, store)
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
	ids := thinningPublications(t, i, base, base.Add(time.Hour), time.Now())
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHistoryThinningCrashedOwnerLease$", "-test.timeout=15s")
	child.Env = append(os.Environ(), "DATA_THIN_CRASH_STORE="+directory, "DATA_THIN_CRASH_SNAPSHOT="+string(ids[0]), "GORACE=atexit_sleep_ms=0")
	if output, err := child.CombinedOutput(); err != nil {
		t.Fatalf("crashed owner: %v\n%s", err, output)
	}
	if _, err = c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	requireThinningIDs(t, c, ids...)
	var pinID string
	if err = store.update(ctx, func(st *storeState) error {
		for id, pin := range st.Pins {
			if pin.Name == "crashed-thinning-owner" {
				pinID = id
				pin.Expires = time.Now().Add(-time.Second)
				st.Pins[id] = pin
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if pinID == "" {
		t.Fatal("crashed owner's persisted pin missing")
	}
	if _, err = c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	requireThinningIDs(t, c, ids[1], ids[2])
	if err = store.read(ctx, func(st *storeState) error {
		if _, exists := st.Pins[pinID]; exists {
			t.Fatal("expired crashed-owner pin remained stored")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryThinningAdmissionRechecksPolicyAndRankPlan(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var enabled atomic.Bool
	var other *Catalog
	var replacement PipelineSpec[string, testValue]
	gate := make(chan struct{})
	defer close(gate)
	entered := make(chan struct{}, 1)
	c, i, value := costFixture(t, store, false, func(spec *PipelineSpec[string, testValue]) {
		spec.Retention.Snapshots.KeepLast = 3
		spec.Retention.Snapshots.Rank = func(info SnapshotInfo) float64 {
			if enabled.CompareAndSwap(true, false) {
				if _, err := Define(other, replacement); err != nil {
					t.Error(err)
				}
			}
			return -float64(info.Revision)
		}
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if r.Proposal.RequestKey == "policy-budget" {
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
	cheap := costRefresh(t, i, RefreshOptions{})
	value.Store("expensive")
	expensive := costRefresh(t, i, RefreshOptions{})
	value.Store("representative")
	representative := costRefresh(t, i, RefreshOptions{})
	value.Store("current")
	head := costRefresh(t, i, RefreshOptions{})
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
	var max int64
	if err = store.update(ctx, func(st *storeState) error {
		for _, s := range st.Snapshots {
			if s.Info.Revision == 0 {
				s.Info.CreatedAt = base
			}
		}
		for n, id := range []SnapshotID{cheap.ID, expensive.ID, representative.ID} {
			st.Snapshots[id].Info.CreatedAt = base.Add(time.Duration(n) * time.Hour)
		}
		max = pipelineBytes(st, i.address)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The old custom order prefers expensive history; redefinition removes that
	// callback and enables thinning. The current intrinsic cost order must win
	// within the newly computed nonrepresentative tier during admission.
	other, err = New(Options{Store: store, Namespace: c.options.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	replacement = i.pipeline.spec
	replacement.Inputs = nil // Managed ingestors are bound to their original catalog.
	policy := i.pipeline.policy
	policy.Snapshots.Rank = nil
	policy.Snapshots.Thinning = HistoryThinning{Interval: 24 * time.Hour}
	policy.Budget.MaxBytes = max
	replacement.Retention = &policy
	i.pipeline.policy.Budget.MaxBytes = max
	enabled.Store(true)
	receipt, err := i.Submit(ctx, Proposal[testValue]{RequestKey: "policy-budget", Changes: []Change[testValue]{put("new", "policy", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("policy-budget guard did not start")
	}
	if err = store.read(ctx, func(st *storeState) error {
		if st.Snapshots[cheap.ID] != nil || st.Snapshots[expensive.ID] == nil || st.Snapshots[representative.ID] == nil || st.Snapshots[head.ID] == nil {
			t.Fatal("admission consumed stale rank/thinning policy")
		}
		plan := i.pipeline.lastBudgetOrder()
		d := st.Definitions[definitionKey(c.options.Namespace, "facts")]
		// Hold registration/revision/unit fixed to distinguish thinning itself as
		// an invalidation key for terminal consumers, not just re-registration.
		d.RankingPolicyID = plan.Registration
		d.HasCustomRank = true
		if plan.matches(d, c.options.Namespace, "facts") {
			t.Fatal("changed thinning policy did not invalidate completed plan")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = i.CancelProposal(ctx, receipt.ID); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryThinningCollectionBudgetAcrossKeys(t *testing.T) {
	t.Parallel()
	policy := thinningPolicy()
	policy.Snapshots.KeepLast = 100
	c, first := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Retention = &policy })
	second, err := first.pipeline.For("other-key")
	if err != nil {
		t.Fatal(err)
	}
	// Force the optional representative to the earlier address in the old
	// comparator, independently of the digest ordering of human-readable keys.
	if addressKey(first.address) > addressKey(second.address) {
		first, second = second, first
	}
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-10 * 24 * time.Hour)
	a := thinningPublications(t, first, base.Add(2*time.Hour), time.Now())
	b := thinningPublications(t, second, base.Add(time.Hour), base.Add(2*time.Hour), time.Now())
	if err = c.options.Store.update(context.Background(), func(st *storeState) error {
		// The real empty initial snapshots are not part of this budget choice.
		for id, s := range st.Snapshots {
			if s.Info.Revision == 0 {
				delete(st.Snapshots, id)
			}
		}
		d := st.Definitions[definitionKey(c.options.Namespace, first.address.PipelineID)]
		d.Retention.Budget.MaxBytes = pipelineBytes(st, first.address) - 1
		st.Definitions[definitionKey(c.options.Namespace, first.address.PipelineID)] = d
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	report, err := c.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Snapshots != 1 {
		t.Fatalf("budget evicted %d snapshots, want exactly one", report.Snapshots)
	}
	requireThinningIDs(t, c, a[0], a[1], b[1], b[2])
}
