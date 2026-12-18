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
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testValue struct {
	Text string `json:"text"`
}

func testContract(t *testing.T) Contract[testValue] {
	t.Helper()
	c, e := JSONContract[testValue]("text/v1", obj(map[string]any{"text": nonempty()}, "text"), nil)
	if e != nil {
		t.Fatal(e)
	}
	return c
}
func acceptGuard() Guard[string, testValue] {
	return GuardFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue]) (ReviewDecision, error) {
		return ReviewDecision{Kind: Accept}, nil
	})
}
func fixture(t *testing.T, modify func(*PipelineSpec[string, testValue])) (*Catalog, *Instance[string, testValue]) {
	t.Helper()
	store, e := NewMemoryStore(StoreOptions{})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = store.Close() })
	c, e := New(Options{Store: store, Namespace: "test"})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = c.Close() })
	spec := PipelineSpec[string, testValue]{ID: "facts", Name: "Facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Roles: map[string]AccessPolicy{"reader": ReaderPolicy(), "writer": ContributorPolicy(), "editor": EditorPolicy()}}
	if modify != nil {
		modify(&spec)
	}
	p, e := Define(c, spec)
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Start(context.Background()); e != nil {
		t.Fatal(e)
	}
	i, e := p.For("key")
	if e != nil {
		t.Fatal(e)
	}
	return c, i
}
func put(key, text string, revision uint64) Change[testValue] {
	return Change[testValue]{Kind: Put, Key: key, ExpectedRevision: revision, Record: &Record[testValue]{Key: key, Title: key, Context: "context " + text, Value: testValue{text}}}
}
func publish(t *testing.T, i *Instance[string, testValue], request string, changes ...Change[testValue]) ProposalState[testValue] {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	receipt, e := i.Submit(ctx, Proposal[testValue]{RequestKey: request, Changes: changes})
	if e != nil {
		t.Fatal(e)
	}
	state, e := i.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != Published {
		t.Fatalf("publication: %+v %v", state, e)
	}
	return state
}
func get(t *testing.T, i *Instance[string, testValue], key string) Record[testValue] {
	t.Helper()
	v, e := i.Acquire(context.Background(), AcquireOptions{Freshness: CachedOnly})
	if e != nil {
		t.Fatal(e)
	}
	defer v.Close()
	r, e := v.Get(context.Background(), key)
	if e != nil {
		t.Fatal(e)
	}
	return r
}
func TestContractsAndKeys(t *testing.T) {
	t.Parallel()
	type key struct {
		Repo   string `json:"repo"`
		Number int    `json:"number"`
	}
	codec := JSONKey("pr/v1", func(k key) error {
		if k.Number < 1 {
			return ErrInvalidKey
		}
		return nil
	})
	a, e := codec.Encode(key{"repo", 1})
	if e != nil {
		t.Fatal(e)
	}
	b, _ := codec.Encode(key{"repo", 1})
	if a != b || !strings.HasPrefix(a, "{\"number\"") {
		t.Fatal(a, b)
	}
	if _, e = codec.Encode(key{}); !errors.Is(e, ErrInvalidKey) {
		t.Fatal(e)
	}
	c := testContract(t)
	if _, e = c.Decode(json.RawMessage(`{"text":""}`)); !errors.Is(e, ErrInvalidRecord) {
		t.Fatal(e)
	}
	if _, e = c.Decode(json.RawMessage(`{"text":"yes","extra":1}`)); !errors.Is(e, ErrInvalidRecord) {
		t.Fatal(e)
	}
	schema := c.Schema()
	schema["required"] = nil
	if _, e = c.Decode(json.RawMessage(`{}`)); !errors.Is(e, ErrInvalidRecord) {
		t.Fatal("schema aliases caller")
	}
	if _, e = JSONContract[testValue]("bad/v1", map[string]any{"$ref": "https://invalid.example/schema"}, nil); !errors.Is(e, ErrInvalidConfig) {
		t.Fatal(e)
	}
	if _, e = StringKey().Encode(" "); !errors.Is(e, ErrInvalidKey) {
		t.Fatal(e)
	}
}
func TestAtomicPublicationRenameAndIdempotency(t *testing.T) {
	t.Parallel()
	_, i := fixture(t, nil)
	state := publish(t, i, "first", put("a", "one", 0), put("b", "two", 0))
	a := get(t, i, "a")
	if a.Revision != 1 || a.ID == "" {
		t.Fatal(a)
	}
	receipt, e := i.Submit(context.Background(), state.Proposal)
	if e != nil || receipt.ID != state.Submission.ID {
		t.Fatal(receipt, e)
	}
	if _, e = i.Submit(context.Background(), Proposal[testValue]{RequestKey: "first", Changes: []Change[testValue]{put("a", "different", 0)}}); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	renamed := put("a", "renamed", 1)
	renamed.Record.Key = "renamed"
	publish(t, i, "rename", renamed)
	got := get(t, i, "renamed")
	if got.ID != a.ID || got.Revision != 2 {
		t.Fatal(got)
	}
	if _, e = i.Submit(context.Background(), Proposal[testValue]{RequestKey: "atomic", Changes: []Change[testValue]{put("c", "no", 0), put("b", "invalid", 99)}}); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	v, _ := i.Acquire(context.Background(), AcquireOptions{})
	defer v.Close()
	if _, e = v.Get(context.Background(), "c"); !errors.Is(e, ErrNotFound) {
		t.Fatal("partial transaction", e)
	}
}
func TestToolBindingsScopeAndCopies(t *testing.T) {
	t.Parallel()
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Scope = Scope{Labels: map[string]string{"repo": "x"}, Paths: []string{"src"}}
		policy := EditorPolicy()
		policy.Scope = Scope{Paths: []string{"src/public"}}
		spec.Roles["scoped"] = policy
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, e := i.OpenAccess(ctx, AccessOptions{Role: "scoped", ToolPrefix: "facts"})
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	if len(a.Tools()) != 7 || len(a.ToolNames()) != 7 {
		t.Fatal(a.ToolNames())
	}
	for index, tool := range a.Tools() {
		if tool.Name != a.ToolNames()[index] || !strings.Contains(a.Instructions(), tool.Name) {
			t.Fatal(tool)
		}
	}
	tools := a.Tools()
	tools[0].InputSchema["type"] = "string"
	tools[0].Name = "changed"
	if a.Tools()[0].InputSchema["type"] != "object" || a.ToolNames()[0] == "changed" {
		t.Fatal("tool definitions share memory")
	}
	propose, _ := a.Tool(OpPropose)
	for _, input := range []string{`{"request_key":"x","changes":[],"role":"editor"}`, `{"request_key":"x","base":"other","changes":[]}`, `{"request_key":"x","changes":[{"kind":"put","record":{"key":"a","title":"a","context":"","value":{"text":"yes"}},"authority":"host"}]}`} {
		if _, e = propose.Execute(ctx, json.RawMessage(input)); e == nil {
			t.Fatal("handler accepted", input)
		}
	}
	input := `{"request_key":"outside","changes":[{"kind":"put","record":{"key":"src/public/punctuation","title":"a","context":"","value":{"text":"yes"},"scope":{"paths":["src/private"]}}}]}`
	if _, e = propose.Execute(ctx, json.RawMessage(input)); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
	input = `{"request_key":"allowed","changes":[{"kind":"put","record":{"key":"private-looking/key","title":"a","context":"","value":{"text":"yes"},"scope":{"paths":["src/public/pkg"]}}}]}`
	result, e := propose.Execute(ctx, json.RawMessage(input))
	if e != nil {
		t.Fatal(e)
	}
	receipt := result.(Submission)
	if state, e := i.WaitProposal(ctx, receipt.ID); e != nil || state.Status != Published {
		t.Fatal(state, e)
	}
	reader, e := i.OpenAccess(ctx, AccessOptions{Role: "reader", ToolPrefix: "read"})
	if e != nil {
		t.Fatal(e)
	}
	defer reader.Close()
	if _, e = reader.Tool(OpPropose); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
	if len(reader.Tools()) != 4 {
		t.Fatal(reader.Tools())
	}
	writer, e := i.OpenAccess(ctx, AccessOptions{Role: "writer"})
	if e != nil {
		t.Fatal(e)
	}
	defer writer.Close()
	if _, e = writer.Acquire(ctx); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
	status, _ := writer.Tool(OpProposalStatus)
	if _, e = status.Execute(ctx, json.RawMessage(fmt.Sprintf(`{"proposal_id":%q}`, receipt.ID))); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
	if _, e = i.OpenAccess(ctx, AccessOptions{Role: "reader", ToolPrefix: strings.Repeat("a", 64)}); !errors.Is(e, ErrInvalidConfig) {
		t.Fatal(e)
	}
	_ = a.Close()
	if _, e = propose.Execute(ctx, json.RawMessage(input)); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
}
func TestReadModesAndStablePagination(t *testing.T) {
	t.Parallel()
	_, i := fixture(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	publish(t, i, "seed", put("a", "one", 0), put("b", "two", 0), put("c", "three", 0))
	accesses := map[ReadConsistency]*Access[string, testValue]{}
	for _, mode := range []ReadConsistency{Pinned, ReadYourWrites, Latest} {
		a, e := i.OpenAccess(ctx, AccessOptions{Role: "editor", Consistency: mode})
		if e != nil {
			t.Fatal(e)
		}
		defer a.Close()
		accesses[mode] = a
	}
	list, _ := accesses[Latest].Tool(OpList)
	first, e := list.Execute(ctx, json.RawMessage(`{"limit":1}`))
	if e != nil {
		t.Fatal(e)
	}
	page := first.(Page[RecordSummary])
	if page.NextCursor == "" {
		t.Fatal(page)
	}
	propose, _ := accesses[ReadYourWrites].Tool(OpPropose)
	result, e := propose.Execute(ctx, json.RawMessage(`{"request_key":"own","changes":[{"kind":"put","key":"a","expected_revision":1,"record":{"key":"a","title":"updated","context":"","value":{"text":"new"}}},{"kind":"put","key":"b","expected_revision":1,"record":{"key":"b","title":"updated b","context":"","value":{"text":"new b"}}}]}`))
	if e != nil {
		t.Fatal(e)
	}
	if _, e = i.WaitProposal(ctx, result.(Submission).ID); e != nil {
		t.Fatal(e)
	}
	for mode, a := range accesses {
		v, e := a.Acquire(ctx)
		if e != nil {
			t.Fatal(e)
		}
		r, e := v.Get(ctx, "a")
		_ = v.Close()
		if e != nil {
			t.Fatal(e)
		}
		want := "new"
		if mode == Pinned {
			want = "one"
		}
		if r.Value.Text != want {
			t.Fatalf("%s=%s", mode, r.Value.Text)
		}
	}
	second, e := list.Execute(ctx, json.RawMessage(fmt.Sprintf(`{"limit":1,"cursor":%q}`, page.NextCursor)))
	if e != nil {
		t.Fatal(e)
	}
	continuation := second.(Page[RecordSummary])
	if len(continuation.Items) != 1 || continuation.Items[0].Key != "b" || continuation.Items[0].Revision != 1 || continuation.Items[0].Title != "b" {
		t.Fatal("cursor did not retain original snapshot", continuation)
	}
	fresh, e := list.Execute(ctx, json.RawMessage(`{"limit":3}`))
	if e != nil {
		t.Fatal(e)
	}
	latest := fresh.(Page[RecordSummary])
	if len(latest.Items) != 3 || latest.Items[1].Key != "b" || latest.Items[1].Revision != 2 || latest.Items[1].Title != "updated b" {
		t.Fatal("fresh latest read did not observe concurrent update", latest)
	}
	if e = accesses[Pinned].Advance(ctx, AcquireOptions{Freshness: CachedOnly}); e != nil {
		t.Fatal(e)
	}
	v, e := accesses[Pinned].Acquire(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer v.Close()
	r, _ := v.Get(ctx, "a")
	if r.Value.Text != "new" {
		t.Fatal(r)
	}
	if _, e = list.Execute(ctx, json.RawMessage(fmt.Sprintf(`{"limit":2,"cursor":%q}`, page.NextCursor))); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
	accesses[Latest].mu.Lock()
	expired := accesses[Latest].cursors[strings.Split(page.NextCursor, ".")[0]]
	expired.expires = time.Now().Add(-time.Second)
	accesses[Latest].cursors[strings.Split(page.NextCursor, ".")[0]] = expired
	accesses[Latest].mu.Unlock()
	if _, e = list.Execute(ctx, json.RawMessage(fmt.Sprintf(`{"limit":1,"cursor":%q}`, page.NextCursor))); !errors.Is(e, ErrCursorExpired) {
		t.Fatal(e)
	}
}
func TestConcurrentRevalidationAndStalePolicy(t *testing.T) {
	t.Parallel()
	for _, policy := range []ConcurrencyPolicy{Revalidate, RejectStale} {
		t.Run(string(policy), func(t *testing.T) {
			entered := make(chan struct{}, 2)
			release := make(chan struct{})
			var reviews atomic.Int32
			_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Concurrency = policy
				spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
					if reviews.Add(1) <= 2 {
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
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			a, e := i.Submit(ctx, Proposal[testValue]{RequestKey: "a", Changes: []Change[testValue]{put("a", "a", 0)}})
			if e != nil {
				t.Fatal(e)
			}
			b, e := i.Submit(ctx, Proposal[testValue]{RequestKey: "b", Changes: []Change[testValue]{put("b", "b", 0)}})
			if e != nil {
				t.Fatal(e)
			}
			for n := 0; n < 2; n++ {
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			close(release)
			first, e := i.WaitProposal(ctx, a.ID)
			if e != nil {
				t.Fatal(e)
			}
			second, e := i.WaitProposal(ctx, b.ID)
			if e != nil {
				t.Fatal(e)
			}
			if policy == Revalidate {
				if first.Status != Published || second.Status != Published || reviews.Load() != 3 {
					t.Fatal(first.Status, second.Status, reviews.Load())
				}
			} else {
				if !(first.Status == Published && second.Status == Conflicted || first.Status == Conflicted && second.Status == Published) {
					t.Fatal(first.Status, second.Status)
				}
			}
		})
	}
}
func TestConflictApprovalExactAndRepair(t *testing.T) {
	t.Parallel()
	var guardCalls atomic.Int32
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			guardCalls.Add(1)
			if r.Proposal.RequestKey == "seed" {
				return ReviewDecision{Kind: Accept}, nil
			}
			record, _ := r.Current.Get(ctx, "a")
			if r.Proposal.Changes[0].Record.Value.Text == "repair" {
				return ReviewDecision{Kind: RequestChanges, Repairs: []RepairRequest{{0, "provide corrected text"}}}, nil
			}
			return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "semantic", ChangeIndex: 0, Records: []ConflictRecord{{record.ID, record.Revision}}}}}, nil
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	publish(t, i, "seed", put("a", "original", 0))
	receipt, e := i.Submit(ctx, Proposal[testValue]{RequestKey: "repair", Changes: []Change[testValue]{put("a", "repair", 1)}})
	if e != nil {
		t.Fatal(e)
	}
	state, e := i.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != ChangesRequested {
		t.Fatal(state, e)
	}
	receipt, e = i.ReviseProposal(ctx, receipt.ID, 1, Proposal[testValue]{RequestKey: "fixed", Changes: []Change[testValue]{put("a", "corrected", 1)}})
	if e != nil || receipt.Revision != 2 {
		t.Fatal(receipt, e)
	}
	state, e = i.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != Conflicted {
		t.Fatal(state, e)
	}
	conflict := state.Decision.Conflicts[0]
	approval := Approval{RequestKey: "approval", ProposalID: receipt.ID, ProposalRevision: 2, Actor: "host", Reason: "confirmed source", ExpiresAt: time.Now().Add(time.Hour), Conflicts: []ConflictRef{{conflict.ID, conflict.Records}}}
	grant, e := i.Approve(ctx, approval)
	if e != nil || grant.ID == "" {
		t.Fatal(grant, e)
	}
	again, e := i.Approve(ctx, approval)
	if e != nil || again.ID != grant.ID {
		t.Fatal(again, e)
	}
	state, e = i.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != Published {
		t.Fatal(state, e)
	}
	if get(t, i, "a").Value.Text != "corrected" {
		t.Fatal("approval did not update target")
	}
}
func TestCancellationAndClosingAccessDoNotLoseAdmittedWork(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			entered <- struct{}{}
			select {
			case <-release:
				return ReviewDecision{Kind: Accept}, nil
			case <-ctx.Done():
				return ReviewDecision{}, ctx.Err()
			}
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, e := i.OpenAccess(ctx, AccessOptions{Role: "editor"})
	if e != nil {
		t.Fatal(e)
	}
	tool, _ := a.Tool(OpPropose)
	value, e := tool.Execute(ctx, json.RawMessage(`{"request_key":"continue","changes":[{"kind":"put","record":{"key":"a","title":"a","context":"","value":{"text":"one"}}}]}`))
	if e != nil {
		t.Fatal(e)
	}
	receipt := value.(Submission)
	waitSignal(t, entered)
	_ = a.Close()
	close(release)
	state, e := i.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != Published {
		t.Fatal(state, e)
	}
}
func TestDefinitionMismatchAndNamespaceSeparation(t *testing.T) {
	t.Parallel()
	store, _ := NewMemoryStore(StoreOptions{})
	defer store.Close()
	contract := testContract(t)
	define := func(namespace string, changed bool) (*Catalog, *Instance[string, testValue], error) {
		c, e := New(Options{Store: store, Namespace: namespace})
		if e != nil {
			return nil, nil, e
		}
		spec := PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: contract, Guard: acceptGuard()}
		if changed {
			spec.Key = JSONKey[string]("string/v2", nil)
		}
		p, e := Define(c, spec)
		if e != nil {
			_ = c.Close()
			return nil, nil, e
		}
		if e = c.Start(context.Background()); e != nil {
			t.Fatal(e)
		}
		i, e := p.For("key")
		return c, i, e
	}
	a, first, e := define("one", false)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	publish(t, first, "first", put("a", "first", 0))
	_ = a.Close()
	if _, _, e = define("one", true); !errors.Is(e, ErrContractMismatch) {
		t.Fatal(e)
	}
	b, other, e := define("two", false)
	if e != nil {
		t.Fatal(e)
	}
	defer b.Close()
	v, e := other.Acquire(context.Background(), AcquireOptions{})
	if e != nil {
		t.Fatal(e)
	}
	defer v.Close()
	if _, e = v.Get(context.Background(), "a"); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
}
func TestFileStoreProcesses(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("Linux local file store")
	}
	if os.Getenv("DATA_TEST_CHILD") == "1" {
		dir := os.Getenv("DATA_TEST_DIRECTORY")
		store, e := OpenFileStore(context.Background(), dir, StoreOptions{})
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
		if e = c.Start(context.Background()); e != nil {
			t.Fatal(e)
		}
		i, _ := p.For("key")
		key := os.Getenv("DATA_TEST_RECORD")
		publish(t, i, key, put(key, key, 0))
		// Either catalog can claim either process's queued proposal. Keep both
		// alive until both publications finish so shutdown cannot cancel a peer.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			published := 0
			if err := store.read(ctx, func(st *storeState) error {
				for _, proposal := range st.Proposals {
					if proposal.State.Status == Published {
						published++
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if published == 2 {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("peer publication did not finish", ctx.Err())
			case <-tick.C:
			}
		}
		return
	}
	dir := filepath.Join(t.TempDir(), "store")
	commands := []*exec.Cmd{}
	for _, key := range []string{"a", "b"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestFileStoreProcesses$", "-test.timeout=15s")
		cmd.Env = append(os.Environ(), "DATA_TEST_CHILD=1", "DATA_TEST_DIRECTORY="+dir, "DATA_TEST_RECORD="+key)
		commands = append(commands, cmd)
	}
	var wg sync.WaitGroup
	for _, cmd := range commands {
		cmd := cmd
		wg.Add(1)
		go func() {
			defer wg.Done()
			if output, e := cmd.CombinedOutput(); e != nil {
				t.Errorf("child: %v %s", e, output)
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	store, e := OpenFileStore(context.Background(), dir, StoreOptions{})
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	if e = store.read(context.Background(), func(st *storeState) error {
		address := Address{Namespace: "test", PipelineID: "facts", DataKey: "key"}
		instance := st.Instances[addressKey(address)]
		if instance == nil {
			t.Fatal("cross-process instance missing after reopen", address)
		}
		snapshot := st.Snapshots[instance.Head]
		if snapshot == nil {
			t.Fatal("cross-process current snapshot missing after reopen", instance.Head)
		}
		if len(snapshot.Records) != 2 {
			t.Fatalf("lost cross-process update: %+v", snapshot.Records)
		}
		for _, key := range []string{"a", "b"} {
			if _, ok := snapshot.Records[key]; !ok {
				t.Fatal("cross-process record missing after reopen", key)
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}
func TestRetentionPinsAndBudget(t *testing.T) {
	t.Parallel()
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		p := defaultRetention()
		p.Snapshots.KeepLast = 0
		spec.Retention = &p
	})
	ctx := context.Background()
	seed := publish(t, i, "seed", put("a", "old", 0))
	view, e := i.OpenSnapshot(ctx, seed.PublishedSnapshot)
	if e != nil {
		t.Fatal(e)
	}
	pin, e := view.Pin(ctx, "release evidence")
	if e != nil {
		t.Fatal(e)
	}
	_ = view.Close()
	publish(t, i, "next", put("a", "new", 1))
	if _, e = i.pipeline.catalog.Collect(ctx); e != nil {
		t.Fatal(e)
	}
	view, e = i.OpenSnapshot(ctx, seed.PublishedSnapshot)
	if e != nil {
		t.Fatal("active pin lost", e)
	}
	_ = view.Close()
	_ = pin.Close()
	report, e := i.pipeline.catalog.Collect(ctx)
	if e != nil || report.Snapshots < 1 {
		t.Fatal(report, e)
	}
	if _, e = i.OpenSnapshot(ctx, seed.PublishedSnapshot); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
	if get(t, i, "a").Value.Text != "new" {
		t.Fatal("durable head evicted")
	}
	_, limited := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		p := defaultRetention()
		p.Budget.MaxBytes = 2000
		spec.Retention = &p
	})
	_, e = limited.Submit(ctx, Proposal[testValue]{RequestKey: "large", Changes: []Change[testValue]{put("a", strings.Repeat("x", 4000), 0)}})
	if !errors.Is(e, ErrLimit) {
		t.Fatal(e)
	}
}
func TestManagedWorkers(t *testing.T) {
	t.Parallel()
	store, _ := NewMemoryStore(StoreOptions{})
	defer store.Close()
	var calls atomic.Int32
	backend := backendFunc(func(ctx context.Context, request agents.Request, _ func(agents.Event)) (agents.Response, error) {
		calls.Add(1)
		if request.Agent.OutputSchema == nil {
			t.Error("no generated schema")
		}
		return agents.Response{Structured: json.RawMessage(`{"kind":"accept"}`)}, nil
	})
	c, e := New(Options{Store: store, Namespace: "managed", Agents: agents.Options{Backend: backend}})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	p, e := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: AgentGuard[string, testValue](AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex}})})
	if e != nil {
		t.Fatal(e)
	}
	if calls.Load() != 0 {
		t.Fatal("registration performed work")
	}
	if e = c.Start(context.Background()); e != nil {
		t.Fatal(e)
	}
	i, _ := p.For("key")
	publish(t, i, "one", put("a", "first", 0))
	publish(t, i, "two", put("b", "second", 0))
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}

type backendFunc func(context.Context, agents.Request, func(agents.Event)) (agents.Response, error)

func (f backendFunc) Run(ctx context.Context, r agents.Request, emit func(agents.Event)) (agents.Response, error) {
	return f(ctx, r, emit)
}
func TestJSONCopyPrecision(t *testing.T) {
	t.Parallel()
	m := map[string]any{"large": json.Number("9007199254740993")}
	if !reflect.DeepEqual(m, copyJSON(m)) {
		t.Fatal("precision lost")
	}
}

func TestCatalogDiscoveryScopeAndPagination(t *testing.T) {
	t.Parallel()
	c, i := fixture(t, nil)
	publish(t, i, "first", put("a", "one", 0))
	other, e := i.pipeline.For("another")
	if e != nil {
		t.Fatal(e)
	}
	publish(t, other, "second", put("a", "two", 0))
	page, e := c.List(context.Background(), InstanceQuery{PipelineID: "facts", Limit: 1})
	if e != nil || len(page.Items) != 1 || page.NextCursor == "" || page.Items[0].PipelineName != "Facts" {
		t.Fatal(page, e)
	}
	next, e := c.List(context.Background(), InstanceQuery{PipelineID: "facts", Limit: 1, Cursor: page.NextCursor})
	if e != nil || len(next.Items) != 1 || next.Items[0].Address == page.Items[0].Address {
		t.Fatal(next, e)
	}
	hidden, e := c.List(context.Background(), InstanceQuery{Scope: Scope{Labels: map[string]string{"repo": "unknown"}}})
	if e != nil || len(hidden.Items) != 0 {
		t.Fatal(hidden, e)
	}
	if _, e = c.List(context.Background(), InstanceQuery{PipelineID: "other", Limit: 1, Cursor: page.NextCursor}); !errors.Is(e, ErrInvalidKey) {
		t.Fatal(e)
	}
}
func TestRenewalNeverResurrectsExpiredPins(t *testing.T) {
	t.Parallel()
	c, i := fixture(t, nil)
	view, e := i.Acquire(context.Background(), AcquireOptions{})
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	before := time.Now()
	c.renew()
	var expires time.Time
	_ = c.options.Store.read(context.Background(), func(st *storeState) error { expires = st.Pins[view.pin].Expires; return nil })
	if !expires.After(before.Add(59 * time.Second)) {
		t.Fatal(expires)
	}
	_ = c.options.Store.update(context.Background(), func(st *storeState) error {
		pin := st.Pins[view.pin]
		pin.Expires = time.Now().Add(-time.Second)
		st.Pins[view.pin] = pin
		return nil
	})
	c.renew()
	if _, e = view.Get(context.Background(), "missing"); !errors.Is(e, ErrStale) {
		t.Fatal(e)
	}
}
func TestPendingLimitCancellationAndSearchExport(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Limits.MaxPendingProposals = 1
		spec.Guard = GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if calls.Add(1) == 1 {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return ReviewDecision{}, ctx.Err()
				}
			}
			return ReviewDecision{Kind: Accept}, nil
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	receipt, e := i.Submit(ctx, Proposal[testValue]{RequestKey: "cancel", Changes: []Change[testValue]{put("a", "cancelled", 0)}})
	if e != nil {
		t.Fatal(e)
	}
	waitSignal(t, entered)
	if _, e = i.Submit(ctx, Proposal[testValue]{RequestKey: "busy", Changes: []Change[testValue]{put("b", "blocked", 0)}}); !errors.Is(e, ErrBusy) {
		t.Fatal(e)
	}
	if e = i.CancelProposal(ctx, receipt.ID); e != nil {
		t.Fatal(e)
	}
	close(release)
	state, e := i.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != Cancelled {
		t.Fatal(state, e)
	}
	publish(t, i, "accepted", put("b", "SEARCHABLE", 0))
	access, e := i.OpenAccess(ctx, AccessOptions{Role: "reader"})
	if e != nil {
		t.Fatal(e)
	}
	defer access.Close()
	search, _ := access.Tool(OpSearch)
	result, e := search.Execute(ctx, json.RawMessage(`{"search":"searchable"}`))
	if e != nil || len(result.(Page[RecordSummary]).Items) != 1 {
		t.Fatal(result, e)
	}
	export, _ := access.Tool(OpExport)
	result, e = export.Execute(ctx, json.RawMessage(`{}`))
	if e != nil || len(result.([]Record[json.RawMessage])) != 1 {
		t.Fatal(result, e)
	}
}

// The contract wire format may differ from encoding/json's default for T.
type customNumber int
type numberContract struct{}

func (numberContract) ID() string             { return "number-object/v1" }
func (numberContract) Schema() map[string]any { return obj(map[string]any{"text": nonempty()}, "text") }
func (numberContract) Encode(value customNumber) (json.RawMessage, error) {
	return json.Marshal(map[string]string{"text": fmt.Sprint(value)})
}
func (numberContract) Decode(raw json.RawMessage) (customNumber, error) {
	var value struct {
		Text string `json:"text"`
	}
	if e := json.Unmarshal(raw, &value); e != nil {
		return 0, e
	}
	number, e := strconv.Atoi(value.Text)
	return customNumber(number), e
}
func TestCustomContractWireUsedByToolsAndManagedWorkers(t *testing.T) {
	t.Parallel()
	store, _ := NewMemoryStore(StoreOptions{})
	defer store.Close()
	backend := backendFunc(func(_ context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
		properties := r.Agent.OutputSchema["properties"].(map[string]any)
		if properties["kind"] != nil {
			var request struct {
				Proposal Proposal[json.RawMessage] `json:"proposal"`
			}
			if e := json.Unmarshal([]byte(r.Prompt), &request); e != nil {
				t.Error(e)
			}
			if string(request.Proposal.Changes[0].Record.Value) != `{"text":"42"}` {
				t.Error("guard received Go representation", string(request.Proposal.Changes[0].Record.Value))
			}
			return agents.Response{Structured: json.RawMessage(`{"kind":"accept"}`)}, nil
		}
		return agents.Response{Structured: json.RawMessage(`{"request_key":"output","changes":[{"kind":"put","record":{"key":"a","title":"A","context":"custom value","value":{"text":"42"}}}]}`)}, nil
	})
	c, e := New(Options{Store: store, Namespace: "custom", Agents: agents.Options{Backend: backend}})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	file := filepath.Join(t.TempDir(), "source")
	_ = os.WriteFile(file, []byte("source"), 0600)
	pipeline, e := Define(c, PipelineSpec[string, customNumber]{ID: "numbers", Revision: "1", Key: StringKey(), Contract: numberContract{}, Guard: AgentGuard[string, customNumber](AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex}}), Roles: map[string]AccessPolicy{"reader": ReaderPolicy()}, Inputs: []Input[string, customNumber]{{ID: "file", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
		return []SourceBinding{{"file", FileSource(FileSourceOptions{Path: file})}}, nil
	}, Ingest: AgentIngestor[string, customNumber](AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex}})}}})
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Start(context.Background()); e != nil {
		t.Fatal(e)
	}
	instance, _ := pipeline.For("key")
	access, e := instance.OpenAccess(context.Background(), AccessOptions{Role: "reader"})
	if e != nil {
		t.Fatal(e)
	}
	defer access.Close()
	tool, _ := access.Tool(OpGet)
	value, e := tool.Execute(context.Background(), json.RawMessage(`{"key":"a"}`))
	if e != nil {
		t.Fatal(e)
	}
	encoded, e := json.Marshal(value)
	if e != nil || !strings.Contains(string(encoded), `"value":{"text":"42"}`) {
		t.Fatal(string(encoded), e)
	}
	source, e := PipelineSource(instance, AcquireOptions{Freshness: CachedOnly}).Capture(context.Background(), CaptureRequest{})
	if e != nil || !strings.Contains(string(source.Content), `"value":{"text":"42"}`) {
		t.Fatal(string(source.Content), e)
	}
}

func TestProposalToolsDecodeCustomContract(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, _ := NewMemoryStore(StoreOptions{})
	defer store.Close()
	c, e := New(Options{Store: store, Namespace: "custom-proposals"})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	pipeline, e := Define(c, PipelineSpec[string, customNumber]{
		ID: "numbers", Revision: "1", Key: StringKey(), Contract: numberContract{},
		Roles: map[string]AccessPolicy{"editor": EditorPolicy()},
		Guard: GuardFunc[string, customNumber](func(_ context.Context, request ReviewRequest[string, customNumber]) (ReviewDecision, error) {
			if request.Proposal.Changes[0].Record.Value == 43 {
				return ReviewDecision{Kind: RequestChanges, Repairs: []RepairRequest{{ChangeIndex: 0, Correction: "Use 44."}}}, nil
			}
			return ReviewDecision{Kind: Accept}, nil
		}),
	})
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Start(ctx); e != nil {
		t.Fatal(e)
	}
	instance, _ := pipeline.For("key")
	access, e := instance.OpenAccess(ctx, AccessOptions{Role: "editor", Consistency: ReadYourWrites})
	if e != nil {
		t.Fatal(e)
	}
	defer access.Close()
	propose, _ := access.Tool(OpPropose)
	result, e := propose.Execute(ctx, json.RawMessage(`{"request_key":"initial","changes":[{"kind":"put","record":{"key":"number","title":"Number","context":"Custom wire value","value":{"text":"43"}}}]}`))
	if e != nil {
		t.Fatal(e)
	}
	receipt := result.(Submission)
	state, e := instance.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != ChangesRequested || state.Proposal.Changes[0].Record.Value != 43 {
		t.Fatal(state, e)
	}
	revise, _ := access.Tool(OpReviseProposal)
	args := fmt.Sprintf(`{"proposal_id":%q,"expected_revision":%d,"request_key":"replacement","changes":[{"kind":"put","record":{"key":"number","title":"Number","context":"Corrected custom value","value":{"text":"44"}}}]}`, receipt.ID, state.Submission.Revision)
	if _, e = revise.Execute(ctx, json.RawMessage(args)); e != nil {
		t.Fatal(e)
	}
	state, e = instance.WaitProposal(ctx, receipt.ID)
	if e != nil || state.Status != Published || state.Proposal.Changes[0].Record.Value != 44 {
		t.Fatal(state, e)
	}
	view, e := access.Acquire(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	record, e := view.Get(ctx, "number")
	if e != nil || record.Value != 44 {
		t.Fatal(record, e)
	}
}
