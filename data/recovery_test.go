package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLateBuildNeverMovesDesiredHeadBackward(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "rules")
	_ = os.WriteFile(file, []byte("old"), 0600)
	entered := make(chan struct{})
	release := make(chan struct{})
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := fileInput(file, nil)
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
	ctx := context.Background()
	old, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	defer close(release)
	waitSignal(t, entered)
	_ = os.WriteFile(file, []byte("new"), 0600)
	newer, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, newer)
	// Release explicitly, keeping cleanup safe if a failure occurs above.
	select {
	case release <- struct{}{}:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not receive release")
	}
	oldOutcome := waitRun(t, old)
	if get(t, i, "rule").Value.Text != "new" {
		t.Fatal("older generation became current")
	}
	view, e := i.OpenSnapshot(ctx, oldOutcome.Snapshot)
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	r, e := view.Get(ctx, "rule")
	if e != nil || r.Value.Text != "old" {
		t.Fatal("old manifest history lost", r, e)
	}
}
func TestFencedReviewCannotPublishOrReplay(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			calls.Add(1)
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return ReviewDecision{Kind: Accept}, nil
		})
	})
	receipt, e := i.Submit(ctx, Proposal[testValue]{RequestKey: "fenced", Changes: []Change[testValue]{put("a", "value", 0)}})
	if e != nil {
		t.Fatal(e)
	}
	waitSignal(t, entered)
	_ = c.options.Store.update(ctx, func(st *storeState) error {
		p := st.Proposals[receipt.ID]
		p.Fence++
		p.State.Status = Interrupted
		p.State.FailureCode = "host_fenced"
		return nil
	})
	close(release)
	state, e := i.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != Interrupted {
		t.Fatal(state, e)
	}
	waitWorkerIdle(t, c, "proposal:"+string(receipt.ID))
	c.dispatch()
	if calls.Load() != 1 {
		t.Fatal("uncertain work replayed")
	}
	if e := c.options.Store.read(ctx, func(st *storeState) error {
		if _, exists := st.Snapshots[st.Instances[addressKey(i.address)].Head].Records["a"]; exists {
			t.Error("stale worker published")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}
func TestRecoveryMarksExpiredWorkersInterrupted(t *testing.T) {
	t.Parallel()
	c, i := fixture(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if e := i.ensure(ctx); e != nil {
		t.Fatal(e)
	}
	id := ProposalID(newID())
	runID := RunID(newID())
	_ = c.options.Store.update(ctx, func(st *storeState) error {
		base := st.Instances[addressKey(i.address)].Head
		raw, _ := i.rawProposal(Proposal[testValue]{RequestKey: "lost", Base: base, Changes: []Change[testValue]{put("a", "lost", 0)}})
		st.Proposals[id] = &storedProposal{DefinitionRevision: "1", Address: i.address, State: ProposalState[json.RawMessage]{Submission: Submission{ID: id, Revision: 1}, Proposal: raw, Status: Reviewing}, Owner: "crashed", Fence: 7, Lease: time.Now().Add(-time.Second)}
		st.Runs[runID] = &storedRun{Address: i.address, Outcome: RunOutcome{ID: runID, Status: RunRunning}, Owner: "crashed", Fence: 3, Lease: time.Now().Add(-time.Second)}
		return nil
	})
	c.dispatch()
	deadline := time.Now().Add(time.Second)
	for {
		state, e := i.Proposal(ctx, id)
		if e != nil {
			t.Fatal(e)
		}
		if state.Status == Interrupted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("expired guard was not interrupted")
		}
		time.Sleep(time.Millisecond)
	}
	run := &Run{c, i.address, runID}
	out, e := run.Wait(ctx)
	if !errors.Is(e, ErrInterrupted) || out.Status != RunInterrupted {
		t.Fatal(out, e)
	}
}
func TestFileStoreLostReceiptAndImmutableObjects(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("Linux local file store")
	}
	dir := filepath.Join(t.TempDir(), "store")
	store, e := OpenFileStore(context.Background(), dir, StoreOptions{})
	if e != nil {
		t.Fatal(e)
	}
	initialStore := store
	t.Cleanup(func() { _ = initialStore.Close() })
	contract := testContract(t)
	open := func(store *Store) (*Catalog, *Instance[string, testValue]) {
		t.Helper()
		c, e := New(Options{Store: store, Namespace: "test"})
		if e != nil {
			t.Fatal(e)
		}
		p, e := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: contract, Guard: acceptGuard()})
		if e != nil {
			t.Fatal(e)
		}
		if e = c.Start(context.Background()); e != nil {
			t.Fatal(e)
		}
		i, _ := p.For("key")
		return c, i
	}
	c, i := open(store)
	initialCatalog := c
	t.Cleanup(func() { _ = initialCatalog.Close() })
	state := publish(t, i, "request", put("a", "one", 0))
	_ = c.Close()
	_ = store.Close()
	store, e = OpenFileStore(context.Background(), dir, StoreOptions{})
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	c, i = open(store)
	defer c.Close()
	retry, e := i.Submit(context.Background(), Proposal[testValue]{RequestKey: "request", Changes: []Change[testValue]{put("a", "one", 0)}})
	if e != nil || retry.ID != state.Submission.ID {
		t.Fatal(retry, e)
	}
	entries, e := os.ReadDir(filepath.Join(dir, "objects"))
	if e != nil || len(entries) < 5 {
		t.Fatal("state was not split into immutable objects", len(entries), e)
	}
}
func TestTransactionLimitCountsNewObjects(t *testing.T) {
	t.Parallel()
	store, e := NewMemoryStore(StoreOptions{MaxTransactionBytes: 12 << 10})
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	c, e := New(Options{Store: store, Namespace: "test"})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	p, e := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard()})
	if e != nil {
		t.Fatal(e)
	}
	_ = c.Start(context.Background())
	for n := 0; n < 8; n++ {
		i, _ := p.For(fmt.Sprint(n))
		publish(t, i, "one", put("a", strings.Repeat("x", 300), 0))
	}
}
func TestConditionsSeeCapturedManifestAndEvidenceMode(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "rules")
	_ = os.WriteFile(file, []byte("evidence"), 0600)
	var observed atomic.Bool
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		policy := defaultRetention()
		policy.Sources.EvidenceMode = ReferenceMetadata
		spec.Retention = &policy
		input := fileInput(file, nil)
		input.Triggers.Condition = func(_ context.Context, r TriggerContext[string]) (bool, error) {
			observed.Store(r.Current != nil && len(r.Current.Bindings) == 1)
			return true, nil
		}
		spec.Inputs = []Input[string, testValue]{input}
	})
	if e := i.Notify(context.Background(), TriggerEvent{ID: "event", Kind: HostSignal}); e != nil {
		t.Fatal(e)
	}
	if !observed.Load() {
		t.Fatal("condition cannot compare captured and previous manifests")
	}
	run, e := i.Refresh(context.Background(), RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	if _, e = c.Collect(context.Background()); e != nil {
		t.Fatal(e)
	}
	var omitted bool
	if err := c.options.Store.read(context.Background(), func(st *storeState) error {
		for _, source := range st.Sources {
			omitted = source.ContentOmitted && len(source.Content) == 0
		}
		return nil
	}); err != nil {
		t.Fatal("could not read recovery state", err)
	}
	if !omitted {
		t.Fatal("metadata evidence policy retained bytes")
	}
}

func TestPaginationCanContinueBeyondCursorPinCount(t *testing.T) {
	t.Parallel()
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) { spec.Limits.MaxCursorPins = 1 })
	changes := []Change[testValue]{}
	for n := 0; n < 25; n++ {
		changes = append(changes, put(fmt.Sprintf("%02d", n), "record", 0))
	}
	publish(t, i, "seed", changes...)
	ctx := context.Background()
	a, e := i.OpenAccess(ctx, AccessOptions{Role: "reader"})
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	tool, _ := a.Tool(OpList)
	cursor := ""
	count := 0
	for {
		args, _ := json.Marshal(Query{Limit: 1, Cursor: cursor})
		value, e := tool.Execute(ctx, args)
		if e != nil {
			t.Fatal(e)
		}
		page := value.(Page[RecordSummary])
		count += len(page.Items)
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if count != 25 {
		t.Fatal(count)
	}
}
func TestResolverReplacementAndRetainedReceipts(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if r.Proposal.Changes[0].Record.Value.Text == "replacement" {
				return ReviewDecision{Kind: Accept}, nil
			}
			return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "rule", ChangeIndex: 0}}}, nil
		})
		spec.Resolver = ResolverFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue], _ []Conflict) (Resolution[testValue], error) {
			p := Proposal[testValue]{RequestKey: "replacement", Base: r.Proposal.Base, Changes: []Change[testValue]{put("a", "replacement", 0)}}
			return Resolution[testValue]{Kind: ReplaceProposal, Proposal: &p}, nil
		})
	})
	original := Proposal[testValue]{RequestKey: "original", Changes: []Change[testValue]{put("a", "original", 0)}}
	receipt, e := i.Submit(ctx, original)
	if e != nil {
		t.Fatal(e)
	}
	state, e := i.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != Published || state.Proposal.Changes[0].Record.Value.Text != "replacement" {
		t.Fatal(state, e)
	}
	retry, e := i.Submit(ctx, original)
	if e != nil || retry != receipt {
		t.Fatal("lost original receipt", retry, receipt, e)
	}
}
func TestManagedRepairsAndFreshConversationAccounting(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "rules")
	_ = os.WriteFile(file, []byte("rule"), 0600)
	store, _ := NewMemoryStore(StoreOptions{})
	defer store.Close()
	var ingestions atomic.Int32
	seen := sync.Map{}
	backend := backendFunc(func(ctx context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
		if _, loaded := seen.LoadOrStore(r.AgentID, true); loaded {
			t.Error("independent jobs reused a conversation")
		}
		if r.Agent.OutputSchema["properties"].(map[string]any)["kind"] != nil {
			var request struct {
				Proposal Proposal[testValue] `json:"proposal"`
			}
			_ = json.Unmarshal([]byte(r.Prompt), &request)
			if request.Proposal.Changes[0].Record.Value.Text == "bad" {
				return agents.Response{Structured: json.RawMessage(`{"kind":"request_changes","repairs":[{"change_index":0,"correction":"use good"}]}`)}, nil
			}
			return agents.Response{Structured: json.RawMessage(`{"kind":"accept"}`)}, nil
		}
		text := "bad"
		if ingestions.Add(1) > 1 {
			text = "good"
		}
		proposal := Proposal[testValue]{RequestKey: "output", Changes: []Change[testValue]{put("rule", text, 0)}}
		b, _ := json.Marshal(proposal)
		return agents.Response{Structured: b}, nil
	})
	ledger := agents.NewLedger()
	c, e := New(Options{Store: store, Namespace: "managed", Agents: agents.Options{Backend: backend, Ledger: ledger, Concurrency: 1}})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	input := fileInput(file, nil)
	input.ID = "guard" // Input and guard profile namespaces must remain distinct.
	input.Ingest = AgentIngestor[string, testValue](AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex}})
	p, e := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: AgentGuard[string, testValue](AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex}}), Inputs: []Input[string, testValue]{input}})
	if e != nil {
		t.Fatal(e)
	}
	_ = c.Start(context.Background())
	i, _ := p.For("key")
	run, e := i.Refresh(context.Background(), RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	if len(ledger.Entries()) != 4 || ingestions.Load() != 2 || get(t, i, "rule").Value.Text != "good" {
		t.Fatal(ledger.Entries(), ingestions.Load())
	}
}

func TestUncertainCommitReconcilesPublishedRoot(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("Linux local file store")
	}
	for _, point := range []string{"after_objects", "after_root", "after_sync"} {
		t.Run(point, func(t *testing.T) {
			store, e := OpenFileStore(context.Background(), filepath.Join(t.TempDir(), "store"), StoreOptions{})
			if e != nil {
				t.Fatal(e)
			}
			defer store.Close()
			key := definitionKey("test", "facts")
			_ = store.update(context.Background(), func(st *storeState) error { st.Definitions[key] = storedDefinition{Name: "before"}; return nil })
			store.fault = func(at string) error {
				if at == point {
					return ErrInterrupted
				}
				return nil
			}
			e = store.update(context.Background(), func(st *storeState) error {
				definition := st.Definitions[key]
				definition.Name = "after"
				st.Definitions[key] = definition
				return nil
			})
			store.fault = nil
			if point == "after_objects" && !errors.Is(e, ErrInterrupted) || point != "after_objects" && !errors.Is(e, ErrCommitUncertain) {
				t.Fatal(e)
			}
			if err := store.read(context.Background(), func(st *storeState) error {
				want := "after"
				if point == "after_objects" {
					want = "before"
				}
				if st.Definitions[key].Name != want {
					t.Fatal("wrong root after uncertain publication", st.Definitions[key].Name, want)
				}
				return nil
			}); err != nil {
				t.Fatal("could not reload root after uncertain publication", err)
			}
		})
	}
}
func TestFileStoreProcessCrashLeavesWholeGeneration(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("Linux local file store")
	}
	key := definitionKey("test", "facts")
	if point := os.Getenv("DATA_CRASH_POINT"); point != "" {
		store, e := OpenFileStore(context.Background(), os.Getenv("DATA_CRASH_DIRECTORY"), StoreOptions{})
		if e != nil {
			t.Fatal(e)
		}
		store.fault = func(at string) error {
			if at == point {
				os.Exit(93)
			}
			return nil
		}
		_ = store.update(context.Background(), func(st *storeState) error {
			definition := st.Definitions[key]
			definition.Name = "after"
			st.Definitions[key] = definition
			return nil
		})
		t.Fatal("crash seam not reached")
		return
	}
	for _, point := range []string{"after_objects", "after_root", "after_sync"} {
		t.Run(point, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "store")
			store, e := OpenFileStore(context.Background(), dir, StoreOptions{})
			if e != nil {
				t.Fatal(e)
			}
			_ = store.update(context.Background(), func(st *storeState) error { st.Definitions[key] = storedDefinition{Name: "before"}; return nil })
			_ = store.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFileStoreProcessCrashLeavesWholeGeneration$", "-test.timeout=10s")
			cmd.WaitDelay = time.Second
			cmd.Env = append(os.Environ(), "DATA_CRASH_POINT="+point, "DATA_CRASH_DIRECTORY="+dir)
			output, e := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatal("crash child exceeded local deadline", ctx.Err(), string(output))
			}
			var exit *exec.ExitError
			if !errors.As(e, &exit) || exit.ExitCode() != 93 {
				t.Fatal(e, string(output))
			}
			store, e = OpenFileStore(context.Background(), dir, StoreOptions{})
			if e != nil {
				t.Fatal(e)
			}
			defer store.Close()
			if err := store.read(context.Background(), func(st *storeState) error {
				want := "after"
				if point == "after_objects" {
					want = "before"
				}
				if st.Definitions[key].Name != want {
					t.Fatal(st.Definitions[key].Name, want)
				}
				return nil
			}); err != nil {
				t.Fatal("could not read recovery state", err)
			}
		})
	}
}
func TestMaintenanceProtectsCacheAndAgeCollection(t *testing.T) {
	t.Parallel()
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Mode = Cache
		policy := defaultRetention()
		policy.Snapshots.KeepLast = 0
		policy.Snapshots.MaxAge = time.Hour
		spec.Retention = &policy
	})
	state := publish(t, i, "seed", put("a", "cache", 0))
	maintenance, e := i.Maintain(context.Background(), nil)
	if e != nil {
		t.Fatal(e)
	}
	defer maintenance.Close()
	_ = c.options.Store.update(context.Background(), func(st *storeState) error {
		snapshot := st.Snapshots[state.PublishedSnapshot]
		snapshot.Info.CreatedAt = time.Now().Add(-2 * time.Hour)
		return nil
	})
	if _, e = c.Collect(context.Background()); e != nil {
		t.Fatal(e)
	}
	view, e := i.OpenSnapshot(context.Background(), state.PublishedSnapshot)
	if e != nil {
		t.Fatal("active maintenance lost cache", e)
	}
	_ = view.Close()
	_ = maintenance.Close()
	if _, e = c.Collect(context.Background()); e != nil {
		t.Fatal(e)
	}
	if _, e = i.OpenSnapshot(context.Background(), state.PublishedSnapshot); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
}

func TestFileStoreBuildDedupProcesses(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("Linux local file store")
	}
	if os.Getenv("DATA_BUILD_CHILD") == "1" {
		directory := os.Getenv("DATA_BUILD_DIRECTORY")
		store, e := OpenFileStore(context.Background(), filepath.Join(directory, "store"), StoreOptions{})
		if e != nil {
			t.Fatal(e)
		}
		defer store.Close()
		catalog, e := New(Options{Store: store, Namespace: "test"})
		if e != nil {
			t.Fatal(e)
		}
		defer catalog.Close()
		input := fileInput(filepath.Join(directory, "source"), nil)
		input.Ingest = IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
			file, e := os.OpenFile(filepath.Join(directory, "ingestions"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
			if e != nil {
				return Proposal[testValue]{}, e
			}
			_, e = file.WriteString("ingested\n")
			_ = file.Close()
			if e != nil {
				return Proposal[testValue]{}, e
			}
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				return Proposal[testValue]{}, ctx.Err()
			}
			return Proposal[testValue]{Changes: []Change[testValue]{put("rule", string(r.Sources[0].Content), 0)}}, nil
		})
		pipeline, e := Define(catalog, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Inputs: []Input[string, testValue]{input}})
		if e != nil {
			t.Fatal(e)
		}
		if e = catalog.Start(context.Background()); e != nil {
			t.Fatal(e)
		}
		instance, _ := pipeline.For("key")
		run, e := instance.Refresh(context.Background(), RefreshOptions{})
		if e != nil {
			t.Fatal(e)
		}
		waitRun(t, run)
		if e = os.WriteFile(filepath.Join(directory, "receipt-"+os.Getenv("DATA_BUILD_NAME")), []byte(run.ID()), 0600); e != nil {
			t.Fatal(e)
		}
		return
	}
	directory := t.TempDir()
	if e := os.WriteFile(filepath.Join(directory, "source"), []byte("shared source"), 0600); e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for _, name := range []string{"a", "b"} {
		name := name
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd := exec.Command(os.Args[0], "-test.run=^TestFileStoreBuildDedupProcesses$", "-test.timeout=15s")
			cmd.Env = append(os.Environ(), "DATA_BUILD_CHILD=1", "DATA_BUILD_DIRECTORY="+directory, "DATA_BUILD_NAME="+name)
			if output, e := cmd.CombinedOutput(); e != nil {
				t.Errorf("%v: %s", e, output)
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	a, _ := os.ReadFile(filepath.Join(directory, "receipt-a"))
	b, _ := os.ReadFile(filepath.Join(directory, "receipt-b"))
	ingestions, _ := os.ReadFile(filepath.Join(directory, "ingestions"))
	if string(a) != string(b) || string(ingestions) != "ingested\n" {
		t.Fatal("duplicate cross-process build", string(a), string(b), string(ingestions))
	}
}

func TestFencedRunCannotPublishThroughReviewWorker(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "source")
	_ = os.WriteFile(file, []byte("value"), 0600)
	entered := make(chan struct{})
	release := make(chan struct{})
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Inputs = []Input[string, testValue]{fileInput(file, nil)}
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ReviewDecision{}, ctx.Err()
			}
			return ReviewDecision{Kind: Accept}, nil
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	run, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var proposalID ProposalID
	_ = c.options.Store.update(ctx, func(st *storeState) error {
		r := st.Runs[run.ID()]
		r.Fence++
		r.Outcome.Status = RunInterrupted
		for id, p := range st.Proposals {
			if p.Origin.RunID == run.ID() {
				proposalID = id
			}
		}
		return nil
	})
	close(release)
	state, e := i.WaitProposal(ctx, proposalID)
	if e != nil || state.Status != Interrupted {
		t.Fatal("fenced ingestion published through valid review lease", state, e)
	}
	if err := c.options.Store.read(ctx, func(st *storeState) error {
		instance := st.Instances[addressKey(i.address)]
		if st.Snapshots[instance.Head].Info.Revision != 0 {
			t.Fatal("fenced run changed accepted head")
		}
		return nil
	}); err != nil {
		t.Fatal("could not read recovery state", err)
	}
}
func TestDecisionReceiptsOutliveProposalHistory(t *testing.T) {
	t.Parallel()
	c, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		policy := defaultRetention()
		policy.Snapshots.KeepLast = 0
		spec.Retention = &policy
		spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if r.Proposal.RequestKey == "seed" {
				return ReviewDecision{Kind: Accept}, nil
			}
			return ReviewDecision{Kind: Reject, Reason: "not accepted"}, nil
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	original := Proposal[testValue]{RequestKey: "rejected", Changes: []Change[testValue]{put("bad", "no", 0)}}
	receipt, e := i.Submit(ctx, original)
	if e != nil {
		t.Fatal(e)
	}
	if state, e := i.WaitProposal(ctx, receipt.ID); e != nil || state.Status != Rejected {
		t.Fatal(state, e)
	}
	publish(t, i, "seed", put("good", "yes", 0))
	_ = c.options.Store.update(ctx, func(st *storeState) error {
		st.Proposals[receipt.ID].State.UpdatedAt = time.Now().Add(-8 * 24 * time.Hour)
		return nil
	})
	if _, e = c.Collect(ctx); e != nil {
		t.Fatal(e)
	}
	state, e := i.Proposal(ctx, receipt.ID)
	if e != nil || !state.HistoryPruned || state.Status != Rejected {
		t.Fatal(state, e)
	}
	retry, e := i.Submit(ctx, original)
	if e != nil || retry != receipt {
		t.Fatal("retained receipt lost with old base/history", retry, receipt, e)
	}
	_ = c.options.Store.update(ctx, func(st *storeState) error {
		decision := st.Decisions[receipt.ID]
		decision.UpdatedAt = time.Now().Add(-91 * 24 * time.Hour)
		st.Decisions[receipt.ID] = decision
		return nil
	})
	if _, e = c.Collect(ctx); e != nil {
		t.Fatal(e)
	}
	if _, e = i.Proposal(ctx, receipt.ID); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
}
