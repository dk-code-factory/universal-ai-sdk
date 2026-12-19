package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

// All accounting in these tests travels through the SDK's real managed-worker
// result/valuation path. No test injects a cost record into a stored snapshot.
func costBackend(repair bool) agents.Backend {
	return backendFunc(func(_ context.Context, request agents.Request, _ func(agents.Event)) (agents.Response, error) {
		var prompt struct {
			Sources  []SourceRevision    `json:"sources"`
			Repair   *ReviewDecision     `json:"repair"`
			Proposal Proposal[testValue] `json:"proposal"`
		}
		if err := json.Unmarshal([]byte(request.Prompt), &prompt); err != nil {
			return agents.Response{}, err
		}
		amount := 0.25
		var output any
		if len(prompt.Sources) > 0 {
			text := string(prompt.Sources[0].Content)
			if text == "expensive" {
				amount = 0.75
			}
			output = Proposal[testValue]{RequestKey: "model-output", Changes: []Change[testValue]{put("derived", text, 0)}}
		} else if prompt.Proposal.RequestKey == "reject-cost" {
			output = ReviewDecision{Kind: Reject}
		} else if repair && prompt.Proposal.RequestKey != "" && strings.HasSuffix(prompt.Proposal.RequestKey, ":0") {
			output = ReviewDecision{Kind: RequestChanges, Repairs: []RepairRequest{{ChangeIndex: 0, Correction: "retry"}}}
		} else {
			output = ReviewDecision{Kind: Accept}
		}
		b, _ := json.Marshal(output)
		if len(prompt.Sources) > 0 && string(prompt.Sources[0].Content) == "unreported" {
			return agents.Response{Structured: b}, nil
		}
		response := agents.Response{Structured: b, Accounting: &agents.NativeAccounting{Provider: agents.Claude, Model: "test-model-secret-name", ReportedUSD: agents.USD(amount), Models: map[string]json.RawMessage{"test-model-secret-name": json.RawMessage(`{"inputTokens":10,"outputTokens":5,"cacheReadInputTokens":0,"cacheCreationInputTokens":0,"webSearchRequests":0}`)}}}
		if len(prompt.Sources) > 0 && string(prompt.Sources[0].Content) == "partial" {
			response.Accounting.ReportedUSD = nil
			response.Accounting.Models["test-model-secret-name"] = json.RawMessage(`{"inputTokens":10}`)
		}
		return response, nil
	})
}

func costFixture(t *testing.T, store *Store, managedGuard bool, modify func(*PipelineSpec[string, testValue]), backends ...agents.Backend) (*Catalog, *Instance[string, testValue], *atomic.Value) {
	t.Helper()
	sourceValue := &atomic.Value{}
	sourceValue.Store("cheap")
	backend := costBackend(managedGuard)
	if len(backends) > 0 {
		backend = backends[0]
	}
	c, err := New(Options{Store: store, Namespace: "cost", Agents: agents.Options{Backend: backend, Prices: agents.PriceBook{agents.Claude: {"test-model-secret-name": {Input: 1, Output: 2, CacheRead: agents.USD(0), CacheWrite: agents.USD(0), WebSearchPerRequest: agents.USD(0), Label: "secret-label"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	input := retentionReviewInput(admissionSource(func(context.Context, CaptureRequest) (SourceRevision, error) {
		return SourceRevision{Identity: "secret-identity", URI: "https://credential:password@example.invalid", Content: []byte(sourceValue.Load().(string))}, nil
	}))
	input.Ingest = AgentIngestor[string, testValue](AgentSpec{Config: agents.AgentConfig{Provider: agents.Claude}})
	policy := defaultRetention()
	policy.Snapshots.Eviction = CheapestToRebuild
	policy.Snapshots.CostUnit = SDKReportedUSD
	spec := PipelineSpec[string, testValue]{ID: "facts", Revision: "build-1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Inputs: []Input[string, testValue]{input}, Retention: &policy}
	if managedGuard {
		spec.Guard = AgentGuard[string, testValue](AgentSpec{Config: agents.AgentConfig{Provider: agents.Claude}})
	}
	if modify != nil {
		modify(&spec)
	}
	p, err := Define(c, spec)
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
	return c, i, sourceValue
}
func costRefresh(t *testing.T, i *Instance[string, testValue], options RefreshOptions) SnapshotInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	run, err := i.Refresh(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := run.Wait(ctx)
	if err != nil || outcome.Status != RunSucceeded {
		t.Fatal(outcome, err)
	}
	view, err := i.OpenSnapshot(ctx, outcome.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	return view.Snapshot()
}
func costScore(t *testing.T, info SnapshotInfo, unit CostUnit) RebuildScore {
	t.Helper()
	score, err := ScoreRebuildCost(info.RebuildCost, unit)
	if err != nil {
		t.Fatal(err)
	}
	return score
}

func TestRebuildCostManagedMeasurementsRepairsAndPrivacy(t *testing.T) {
	t.Parallel()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	_, i, _ := costFixture(t, store, true, nil)
	info := costRefresh(t, i, RefreshOptions{})
	cost := info.RebuildCost
	if cost == nil || cost.Version != RebuildCostVersion || cost.DefinitionRevision != "build-1" || cost.ManifestDigest != digest(info.Manifest) || cost.BuildKey != info.BuildKey || cost.InputRevisionsDigest == "" || cost.Base == "" || !cost.FullBuild {
		t.Fatalf("missing exact build provenance: %+v", cost)
	}
	counts := map[string]int{}
	sdkRows := 0
	for _, work := range cost.Work {
		counts[work.Stage]++
		if work.Nanoseconds <= 0 {
			t.Fatalf("unmeasured work: %+v", work)
		}
		sdkRows += len(work.SDK)
		if work.Stage == "capture" && work.CapturedBytes != 5 {
			t.Fatal(work)
		}
	}
	if counts["capture"] != 1 || counts["select_sources"] != 1 || counts["ingest"] != 2 || counts["review"] != 2 || sdkRows != 4 {
		t.Fatal("missing or double-counted retry work", counts, sdkRows)
	}
	if score := costScore(t, info, CallbackNanoseconds); score.Coverage != CostComplete || score.Value == "0" {
		t.Fatal(score)
	}
	if score := costScore(t, info, SDKReportedUSD); score.Coverage != CostPartial || score.Value != "1" {
		t.Fatal("USD must retain unaccounted source work", score)
	}
	if score := costScore(t, info, SDKEstimatedUSD); score.Coverage != CostPartial || score.Value == "0" {
		t.Fatal(score)
	}
	encoded, _ := json.Marshal(cost)
	for _, secret := range []string{"secret-identity", "credential", "password", "secret-label", "test-model-secret-name", "derived", "retry"} {
		if bytes.Contains(encoded, []byte(secret)) {
			t.Fatalf("diagnostic retained %q: %s", secret, encoded)
		}
	}
	// Same source/build reuses the accepted observation; it must not replace it
	// with a fresh complete zero measurement or add this cache lookup's work.
	cached := costRefresh(t, i, RefreshOptions{})
	if cached.ID != info.ID || !reflect.DeepEqual(cached.RebuildCost, cost) {
		t.Fatal("cached build rewrote measured provenance")
	}
}

func TestRebuildCostMissingPartialExactReuseAndRevisions(t *testing.T) {
	t.Parallel()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	c, i, value := costFixture(t, store, false, nil)
	first := costRefresh(t, i, RefreshOptions{})
	if costScore(t, first, SDKReportedUSD).Coverage != CostPartial {
		t.Fatal("custom guard/source accounting became complete")
	}
	var revision SourceRevisionID
	for _, binding := range first.Manifest.Bindings {
		revision = binding.Revision
	}
	exact := costRefresh(t, i, RefreshOptions{Force: true, Sources: SourceSelection{"evidence": {Revision: revision}}})
	if exact.RebuildCost.FullBuild || costScore(t, exact, CallbackNanoseconds).Coverage != CostPartial {
		t.Fatal("exact captured revision reuse became complete capture measurement")
	}
	value.Store("expensive")
	next := costRefresh(t, i, RefreshOptions{})
	if next.RebuildCost.ManifestDigest == first.RebuildCost.ManifestDigest || next.BuildKey == first.BuildKey {
		t.Fatal("different source borrowed old cost provenance")
	}
	if costScore(t, next, SDKReportedUSD).Value != "3/4" {
		t.Fatal("new source did not retain its own SDK result")
	}
	old := costScore(t, first, SDKEstimatedUSD)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// Defining another build revision cannot reprice stored estimates or make an
	// old observation newer. Historical scores do not depend on the current clock.
	c2, i2, _ := costFixture(t, store, false, func(spec *PipelineSpec[string, testValue]) { spec.Revision = "build-2" })
	_ = c2
	view, err := i2.OpenSnapshot(context.Background(), first.ID)
	if err != nil {
		t.Fatal(err)
	}
	persisted := view.Snapshot()
	_ = view.Close()
	if got := costScore(t, persisted, SDKEstimatedUSD); !reflect.DeepEqual(got, old) {
		t.Fatal("historical score changed with definition revision", got, old)
	}
	newer := costRefresh(t, i2, RefreshOptions{})
	if newer.RebuildCost.DefinitionRevision != "build-2" || newer.BuildKey == first.BuildKey {
		t.Fatal("new build borrowed old revision observation")
	}
	unknown, err := ScoreRebuildCost(nil, SDKReportedUSD)
	if err != nil || unknown.Coverage != CostUnknown {
		t.Fatal(unknown, err)
	}
	// A host write has review measurements, but no observed capture/ingestion.
	host := publish(t, i2, "host", put("host", "manual", 0))
	view, err = i2.OpenSnapshot(context.Background(), host.PublishedSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if costScore(t, view.Snapshot(), SDKReportedUSD).Coverage != CostUnknown || costScore(t, view.Snapshot(), CallbackNanoseconds).Coverage != CostPartial {
		t.Fatal("host-only review claimed a full rebuild")
	}
}

func TestRebuildCostUnavailableAndPartialSDKAccounting(t *testing.T) {
	t.Parallel()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	_, i, value := costFixture(t, store, false, nil)
	value.Store("unreported")
	unknown := costRefresh(t, i, RefreshOptions{})
	if costScore(t, unknown, SDKReportedUSD).Coverage != CostUnknown || costScore(t, unknown, SDKEstimatedUSD).Coverage != CostUnknown {
		t.Fatal("unreported SDK cost became a complete zero")
	}
	value.Store("partial")
	partial := costRefresh(t, i, RefreshOptions{})
	if costScore(t, partial, SDKReportedUSD).Coverage != CostUnknown || costScore(t, partial, SDKEstimatedUSD).Coverage != CostPartial || costScore(t, partial, SDKEstimatedUSD).Value == "0" {
		t.Fatal("partial usage lost its lower bound or invented a full cost")
	}
	value.Store("cheap")
	measured := costRefresh(t, i, RefreshOptions{})
	order, err := i.pipeline.budgetOrder(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	positions := map[SnapshotID]int{}
	for n, id := range order {
		positions[id] = n
	}
	if positions[measured.ID] >= positions[unknown.ID] {
		t.Fatal("unknown accounting was treated as free", order)
	}
}

func TestRebuildCostFailedWorkAndInvalidConfiguration(t *testing.T) {
	t.Parallel()
	cost := &RebuildCost{Version: RebuildCostVersion, FullBuild: true}
	_, err := measureRebuildWork(context.Background(), cost, "capture", func(context.Context) (int, error) { return 0, ErrInterrupted })
	if !errors.Is(err, ErrInterrupted) || cost.FullBuild || len(cost.Work) != 1 || !cost.Work[0].Failed {
		t.Fatal("failed stage claimed complete measurement", cost, err)
	}
	score, err := ScoreRebuildCost(cost, CallbackNanoseconds)
	if err != nil || score.Coverage != CostPartial {
		t.Fatal(score, err)
	}
	for _, unit := range []CostUnit{CallbackNanoseconds, SDKReportedUSD, SDKEstimatedUSD} {
		p := defaultRetention()
		p.Snapshots.Eviction = CheapestToRebuild
		p.Snapshots.CostUnit = unit
		if err := validateRetention(p); err != nil {
			t.Fatal(unit, err)
		}
	}
	p := defaultRetention()
	p.Snapshots.CostUnit = "unknown"
	if !errors.Is(validateRetention(p), ErrInvalidConfig) {
		t.Fatal("invalid unit accepted")
	}
	if _, err := ScoreRebuildCost(cost, "unknown"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatal(err)
	}
}

func TestRebuildCostCollectionAndBudgetOrdering(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"collect", "budget"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			store, err := NewMemoryStore(StoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			c, i, value := costFixture(t, store, false, func(spec *PipelineSpec[string, testValue]) { spec.Retention.Snapshots.KeepLast = 2 })
			value.Store("expensive")
			expensive := costRefresh(t, i, RefreshOptions{})
			value.Store("cheap")
			cheap := costRefresh(t, i, RefreshOptions{})
			value.Store("current")
			current := costRefresh(t, i, RefreshOptions{})
			if mode == "collect" {
				if _, err := c.Collect(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				// Tighten the real admission budget by the exact retained cheap snapshot
				// charge, then submit work to the existing instance. This exercises pipelineBudget rather
				// than sorting a helper-only fixture.
				var max int64
				err := store.read(ctx, func(st *storeState) error {
					max = pipelineBytes(st, i.address) - retainedEntryBytes(string(cheap.ID), st.Snapshots[cheap.ID])
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				i.pipeline.policy.Budget.MaxBytes = max
				// The existing durable current head remains protected under the
				// tightened policy. Submission below triggers transactional eviction.
				if err := store.update(ctx, func(st *storeState) error {
					d := st.Definitions[definitionKey("cost", "facts")]
					d.Retention.Budget.MaxBytes = max
					st.Definitions[definitionKey("cost", "facts")] = d
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				// Publication admission enforces the tightened budget using the
				// configured cost order before admitting new pending work.
				receipt, err := i.Submit(ctx, Proposal[testValue]{RequestKey: "budget-work", Changes: []Change[testValue]{put("new", "budget", 0)}})
				if err != nil {
					t.Fatal(err)
				}
				state, err := i.WaitProposal(ctx, receipt.ID)
				if err != nil || state.Status != Published {
					t.Fatal(state, err)
				}
			}
			view, err := i.OpenSnapshot(ctx, cheap.ID)
			if view != nil {
				_ = view.Close()
			}
			if !errors.Is(err, ErrNotFound) {
				t.Fatal("cheaper recent build survived eligible eviction", err)
			}
			view, err = i.OpenSnapshot(ctx, expensive.ID)
			if err != nil {
				t.Fatal("more expensive old build evicted first", err)
			}
			_ = view.Close()
			view, err = i.OpenSnapshot(ctx, current.ID)
			if err != nil {
				t.Fatal("durable head lost", err)
			}
			_ = view.Close()
		})
	}
}

func TestRebuildCostCrossProcessOrdering(t *testing.T) {
	t.Parallel()
	if directory := os.Getenv("DATA_COST_CHILD_STORE"); directory != "" {
		store, err := OpenFileStore(context.Background(), directory, StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		_, i, _ := costFixture(t, store, false, nil)
		order, err := i.pipeline.budgetOrder(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var records []SnapshotInfo
		err = store.read(context.Background(), func(st *storeState) error {
			for _, id := range order {
				records = append(records, st.Snapshots[id].Info)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(records)
		if err := os.WriteFile(os.Getenv("DATA_COST_CHILD_RESULT"), b, 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	directory := filepath.Join(t.TempDir(), "store")
	store, err := OpenFileStore(context.Background(), directory, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	c, i, value := costFixture(t, store, false, nil)
	for _, text := range []string{"expensive", "cheap", "another-cheap"} {
		value.Store(text)
		costRefresh(t, i, RefreshOptions{})
	}
	order, err := i.pipeline.budgetOrder(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var records []SnapshotInfo
	err = store.read(context.Background(), func(st *storeState) error {
		for _, id := range order {
			records = append(records, st.Snapshots[id].Info)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if records[0].ID > records[1].ID || costScore(t, records[0], SDKReportedUSD).Value != "1/4" || costScore(t, records[1], SDKReportedUSD).Value != "1/4" {
		t.Fatal("equal costs lack stable snapshot-ID tie break", order)
	}
	expected, _ := json.Marshal(records)
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	result := filepath.Join(t.TempDir(), "result.json")
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRebuildCostCrossProcessOrdering$")
	cmd.Env = append(os.Environ(), "DATA_COST_CHILD_STORE="+directory, "DATA_COST_CHILD_RESULT="+result)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("fresh process: %v\n%s", err, output)
	}
	actual, err := os.ReadFile(result)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(expected, actual) {
		t.Fatalf("stored score inputs/order changed across process:\n%s\n%s", expected, actual)
	}
}

func TestRebuildCostConcurrentPublicationPinAndProtectedBudget(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var i *Instance[string, testValue]
	var pin *Pin
	var enabled atomic.Bool
	var newest SnapshotID
	c, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		p := defaultRetention()
		p.Snapshots.KeepLast = 0
		p.Snapshots.Eviction = CheapestToRebuild
		p.Snapshots.Rank = func(info SnapshotInfo) float64 {
			if enabled.CompareAndSwap(true, false) {
				view, err := i.OpenSnapshot(ctx, info.ID)
				if err != nil {
					t.Fatal(err)
				}
				pin, err = view.Pin(ctx, "concurrent-cost-evidence")
				_ = view.Close()
				if err != nil {
					t.Fatal(err)
				}
				newest = publish(t, i, "during-ranking", put("concurrent", "new", 0)).PublishedSnapshot
			}
			return 0
		}
		spec.Retention = &p
	})
	i = instance
	for n := uint64(0); n < 3; n++ {
		publish(t, i, fmt.Sprint(n), put("host", fmt.Sprint(n), n))
	}
	enabled.Store(true)
	if _, err := c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	if pin == nil || newest == "" {
		t.Fatal("concurrency transition was not stimulated")
	}
	defer pin.Close()
	view, err := i.OpenSnapshot(ctx, newest)
	if err != nil {
		t.Fatal("concurrent durable publication lost", err)
	}
	defer view.Close()
	if err := c.options.Store.read(ctx, func(st *storeState) error {
		if st.Snapshots[st.Pins[pin.id].Snapshot] == nil {
			t.Fatal("transaction did not recheck newly pinned candidate")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Force an impossible budget with live pins and a durable current head.
	// The failed transaction must not weaken protections or partially delete data.
	before := 0
	if err := c.options.Store.read(ctx, func(st *storeState) error { before = len(st.Snapshots); return nil }); err != nil {
		t.Fatal(err)
	}
	i.pipeline.policy.Budget.MaxBytes = 1
	if _, err := i.Submit(ctx, Proposal[testValue]{RequestKey: "cannot-fit", Changes: []Change[testValue]{put("new", "too large", 0)}}); !errors.Is(err, ErrLimit) {
		t.Fatalf("protected budget accepted growth: %v", err)
	}
	if err := c.options.Store.read(ctx, func(st *storeState) error {
		if len(st.Snapshots) != before || st.Snapshots[newest] == nil {
			t.Fatal("budget failure partially evicted protected data")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRebuildCostPublicInvalidNumbersReturnErrors(t *testing.T) {
	t.Parallel()
	for _, invalid := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		cost := &RebuildCost{Version: RebuildCostVersion, Work: []RebuildWork{{SDK: []RebuildAccounting{{ReportedUSD: &invalid}}}}}
		if _, err := ScoreRebuildCost(cost, SDKReportedUSD); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("non-finite public input: %v", err)
		}
		if _, err := ScoreRebuildCost(cost, "invalid-unit"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid unit was masked: %v", err)
		}
	}
}

func TestRebuildCostReviewCompletionUsesCustomRankOrder(t *testing.T) {
	t.Parallel()
	for _, primary := range []bool{false, true} {
		t.Run(fmt.Sprint("primary=", primary), func(t *testing.T) { testCostCompletionOrder(t, false, "available", primary) })
	}
}
func TestRebuildCostCancellationUsesCustomRankOrder(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"available", "callback_would_panic", "new_registration"} {
		for _, primary := range []bool{false, true} {
			t.Run(fmt.Sprint(mode, "/primary=", primary), func(t *testing.T) { testCostCompletionOrder(t, true, mode, primary) })
		}
	}
}
func testCostCompletionOrder(t *testing.T, cancelProposal bool, rankMode string, primary bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	scripted := costBackend(true)
	backend := backendFunc(func(ctx context.Context, request agents.Request, emit func(agents.Event)) (agents.Response, error) {
		response, err := scripted.Run(ctx, request, emit)
		if strings.Contains(request.Prompt, `"request_key":"reject-cost"`) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return response, ctx.Err()
			}
		}
		return response, err
	})
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var failRank atomic.Bool
	var preferred atomic.Value
	preferred.Store(SnapshotID(""))
	_, i, value := costFixture(t, store, true, func(spec *PipelineSpec[string, testValue]) {
		spec.Retention.Snapshots.Rank = func(info SnapshotInfo) float64 {
			if failRank.Load() {
				panic("private rank panic")
			}
			if info.ID == preferred.Load().(SnapshotID) {
				return -1
			}
			return 0
		}
	}, backend)
	value.Store("expensive")
	expensive := costRefresh(t, i, RefreshOptions{})
	value.Store("cheap")
	cheap := costRefresh(t, i, RefreshOptions{})
	value.Store("current")
	current := costRefresh(t, i, RefreshOptions{})
	// Protect the unknown initial baseline so the two differently priced history
	// snapshots are the eligible history choices during terminal bookkeeping.
	initial, err := i.OpenSnapshot(ctx, expensive.RebuildCost.Base)
	if err != nil {
		t.Fatal(err)
	}
	defer initial.Close()
	if primary {
		preferred.Store(expensive.ID)
	}
	receipt, err := i.Submit(ctx, Proposal[testValue]{RequestKey: "reject-cost", Changes: []Change[testValue]{put("host", "rejected", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var max int64
	if err := store.read(ctx, func(st *storeState) error { max = pipelineBytes(st, i.address); return nil }); err != nil {
		t.Fatal(err)
	}
	i.pipeline.policy.Budget.MaxBytes = max
	if err := store.update(ctx, func(st *storeState) error {
		d := st.Definitions[definitionKey("cost", "facts")]
		d.Retention.Budget.MaxBytes = max
		st.Definitions[definitionKey("cost", "facts")] = d
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	expectedStatus := Rejected
	if cancelProposal {
		failRank.Store(rankMode == "callback_would_panic")
		cancelling := i
		if rankMode == "new_registration" {
			// Redefinition invalidates the old catalog's cached primary order.
			// Cancellation from the old handle must not invoke either callback.
			costFixture(t, store, true, func(spec *PipelineSpec[string, testValue]) {
				spec.Retention.Budget.MaxBytes = max
				spec.Retention.Snapshots.Rank = func(SnapshotInfo) float64 { panic("cancel must not rank a new registration") }
			})
		}
		if err := cancelling.CancelProposal(ctx, receipt.ID); err != nil {
			t.Fatal(err)
		}
		expectedStatus = Cancelled
	}
	unblock()
	state, err := i.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != expectedStatus {
		t.Fatal(state, err)
	}
	evicted, retained := cheap, expensive
	if primary && rankMode != "new_registration" {
		evicted, retained = expensive, cheap
	}
	view, err := i.OpenSnapshot(ctx, evicted.ID)
	if view != nil {
		_ = view.Close()
	}
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("terminal bookkeeping ignored the available primary plan or cost fallback: %v", err)
	}
	for _, info := range []SnapshotInfo{retained, current} {
		view, err := i.OpenSnapshot(ctx, info.ID)
		if err != nil {
			t.Fatal("terminal bookkeeping lost retained history/head", info.ID, err)
		}
		_ = view.Close()
	}
	if err := store.read(ctx, func(st *storeState) error {
		proposal := st.Proposals[receipt.ID]
		if cancelProposal {
			if pipelineBytes(st, i.address) > max {
				t.Fatal("cancellation exceeded budget")
			}
			return nil
		}
		if proposal == nil {
			t.Fatal("rejection discarded the full measurement record")
		}
		if cost := proposal.RebuildCost; cost == nil || len(cost.Work) != 1 || len(cost.Work[0].SDK) != 1 {
			t.Fatal("rejection did not retain actual managed review accounting", cost)
		}
		if pipelineBytes(st, i.address) > max {
			t.Fatal("review completion exceeded budget")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRebuildCostRankPanicRetainsFailedOutcome(t *testing.T) {
	t.Parallel()
	if os.Getenv("DATA_COST_RANK_PANIC_CHILD") != "1" {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRebuildCostRankPanicRetainsFailedOutcome$", "-test.timeout=15s")
		cmd.Env = append(os.Environ(), "DATA_COST_RANK_PANIC_CHILD=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("rank panic escaped recovery process: %v\n%s", err, output)
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var failRank atomic.Bool
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		policy := defaultRetention()
		policy.Snapshots.Eviction = CheapestToRebuild
		policy.Snapshots.Rank = func(SnapshotInfo) float64 {
			if failRank.Load() {
				panic("private rank panic")
			}
			return 0
		}
		spec.Retention = &policy
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, _ ReviewRequest[string, testValue]) (ReviewDecision, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ReviewDecision{}, ctx.Err()
			}
			return ReviewDecision{Kind: Accept}, nil
		})
	})
	receipt, err := i.Submit(ctx, Proposal[testValue]{RequestKey: "rank-panic", Changes: []Change[testValue]{put("host", "value", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	failRank.Store(true)
	unblock()
	state, err := i.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Failed || state.FailureCode != "callback_panic" {
		t.Fatal("rank panic did not retain failure outcome", state, err)
	}
	if err := c.options.Store.read(ctx, func(st *storeState) error {
		if len(st.Pins) != 0 || len(st.Snapshots) != 1 {
			t.Fatal("rank panic leaked read pins or published", len(st.Pins), len(st.Snapshots))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRebuildCostMeasuresExcludedSourceSelection(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var generation atomic.Int32
	generation.Store(1)
	var bSelections atomic.Int32
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		for _, name := range []string{"a", "b"} {
			name := name
			spec.Inputs = append(spec.Inputs, Input[string, testValue]{ID: name, Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
				if name == "b" {
					bSelections.Add(1)
				}
				return []SourceBinding{{ID: name, Source: admissionSource(func(context.Context, CaptureRequest) (SourceRevision, error) {
					return SourceRevision{Identity: "test://" + name, URI: "test://" + name, Content: []byte(fmt.Sprint(name, generation.Load()))}, nil
				})}}, nil
			}, Ingest: IngestorFunc[string, testValue](func(_ context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
				return Proposal[testValue]{Changes: []Change[testValue]{put(name, string(r.Sources[0].Content), 0)}}, nil
			})})
		}
	})
	options := RefreshOptions{Sources: SourceSelection{"b": {Ref: "branch"}}}
	costRefresh(t, i, options)
	generation.Store(2)
	options.InputIDs = []string{"a"}
	info := costRefresh(t, i, options)
	selections := 0
	for _, work := range info.RebuildCost.Work {
		if work.Stage == "select_sources" {
			selections++
		}
	}
	if bSelections.Load() != 2 || selections != 2 || costScore(t, info, CallbackNanoseconds).Coverage != CostPartial {
		t.Fatal("executed excluded source selection was omitted", bSelections.Load(), selections, info.RebuildCost)
	}
	view, err := i.OpenSnapshot(ctx, info.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	b, err := view.Get(ctx, "b")
	if err != nil || b.Value.Text != "b1" {
		t.Fatal("excluded input was ingested", b, err)
	}
}

func TestRebuildCostCancellationDoesNotReenterRank(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var hostRankState sync.Mutex
	var rankCalls atomic.Int32
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		p := defaultRetention()
		p.Snapshots.Eviction = CheapestToRebuild
		p.Snapshots.Rank = func(SnapshotInfo) float64 {
			hostRankState.Lock()
			defer hostRankState.Unlock()
			rankCalls.Add(1)
			return 0
		}
		spec.Retention = &p
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, _ ReviewRequest[string, testValue]) (ReviewDecision, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ReviewDecision{}, ctx.Err()
			}
			return ReviewDecision{Kind: Reject}, nil
		})
	})
	receipt, err := i.Submit(ctx, Proposal[testValue]{RequestKey: "cancel-with-ranking-state", Changes: []Change[testValue]{put("host", "value", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	before := rankCalls.Load()
	hostRankState.Lock()
	locked := true
	defer func() {
		if locked {
			hostRankState.Unlock()
		}
	}()
	cancelCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	result := make(chan error, 1)
	joined := make(chan struct{})
	go func() { defer close(joined); result <- i.CancelProposal(cancelCtx, receipt.ID) }()
	defer func() {
		if locked {
			hostRankState.Unlock()
			locked = false
		}
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Error("cancellation did not release after ranking-state unlock")
		}
	}()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-cancelCtx.Done():
		t.Fatal("cancellation reentered a host rank lock and ignored its context")
	}
	if rankCalls.Load() != before {
		t.Fatal("cancellation invoked a user rank callback")
	}
	hostRankState.Unlock()
	locked = false
	unblock()
	state, err := i.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Cancelled {
		t.Fatal(state, err)
	}
}
