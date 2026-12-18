package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func fileInput(file string, calls *atomic.Int32) Input[string, testValue] {
	return Input[string, testValue]{ID: "file", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
		return []SourceBinding{{ID: "rules", Source: FileSource(FileSourceOptions{Path: file})}}, nil
	}, Ingest: IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
		if calls != nil {
			calls.Add(1)
		}
		p := Proposal[testValue]{}
		for _, source := range r.Sources {
			if !source.Absent && len(source.Content) > 0 {
				p.Changes = append(p.Changes, put("rule", string(source.Content), 0))
			}
		}
		return p, nil
	})}
}
func waitRun(t *testing.T, run *Run) RunOutcome {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, e := run.Wait(ctx)
	if e != nil || out.Status != RunSucceeded {
		t.Fatalf("run: %+v %v", out, e)
	}
	return out
}
func TestSourceRefreshDedupVersionsAndRemoval(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "rules")
	if e := os.WriteFile(file, []byte("first"), 0600); e != nil {
		t.Fatal(e)
	}
	var calls atomic.Int32
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Inputs = []Input[string, testValue]{fileInput(file, &calls)}
	})
	ctx := context.Background()
	run, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	first := waitRun(t, run)
	old := get(t, i, "rule")
	if old.Value.Text != "first" || len(old.Sources) != 1 {
		t.Fatal(old)
	}
	duplicate, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	if duplicate.ID() != run.ID() {
		t.Fatal("build was not shared")
	}
	waitRun(t, duplicate)
	if calls.Load() != 1 {
		t.Fatal(calls.Load())
	}
	if e = os.WriteFile(file, []byte("second"), 0600); e != nil {
		t.Fatal(e)
	}
	run, e = i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	second := waitRun(t, run)
	if second.Snapshot == first.Snapshot {
		t.Fatal("manifest versions merged")
	}
	record := get(t, i, "rule")
	if record.ID != old.ID || record.Value.Text != "second" {
		t.Fatal(record, old)
	}
	view, e := i.OpenSnapshot(ctx, first.Snapshot)
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	record, _ = view.Get(ctx, "rule")
	if record.Value.Text != "first" {
		t.Fatal(record)
	}
	if e = os.Remove(file); e != nil {
		t.Fatal(e)
	}
	run, e = i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	view, e = i.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	if _, e = view.Get(ctx, "rule"); !errors.Is(e, ErrNotFound) {
		t.Fatal("removed source retained record", e)
	}
}
func TestMultiSourceSupportAndRetraction(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	_ = os.WriteFile(a, []byte("shared"), 0600)
	_ = os.WriteFile(b, []byte("shared"), 0600)
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		first := fileInput(a, nil)
		second := fileInput(b, nil)
		second.ID = "other"
		second.Sources = func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{ID: "other", Source: FileSource(FileSourceOptions{Path: b})}}, nil
		}
		spec.Inputs = []Input[string, testValue]{first, second}
	})
	ctx := context.Background()
	run, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	record := get(t, i, "rule")
	if len(record.Sources) != 2 {
		t.Fatal(record.Sources)
	}
	_ = os.Remove(a)
	run, e = i.Refresh(ctx, RefreshOptions{InputIDs: []string{"file"}})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	record = get(t, i, "rule")
	if len(record.Sources) != 1 {
		t.Fatal(record.Sources)
	}
	id := SourceRevisionID(record.Sources[0].Revision)
	publish(t, i, "retract", Change[testValue]{Kind: RetractSource, SourceRevision: id})
	view, e := i.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	if _, e = view.Get(ctx, "rule"); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
}
func TestWatchPollingAndHostConditions(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "rules")
	_ = os.WriteFile(file, []byte("first"), 0600)
	var conditions atomic.Int32
	var hostConditions atomic.Int32
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := fileInput(file, nil)
		input.Triggers = TriggerPolicy[string]{WatchFiles: true, PollEvery: 30 * time.Millisecond, Every: 40 * time.Millisecond, Condition: func(_ context.Context, c TriggerContext[string]) (bool, error) {
			conditions.Add(1)
			if c.Event.Kind == HostSignal {
				hostConditions.Add(1)
			}
			return c.Event.Kind != HostSignal || string(c.Event.Payload) == `"allow"`, nil
		}}
		spec.Inputs = []Input[string, testValue]{input}
	})
	ctx := context.Background()
	run, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	maintenance, e := i.Maintain(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer maintenance.Close()
	_ = os.WriteFile(file, []byte("second"), 0600)
	deadline := time.Now().Add(5 * time.Second)
	for {
		view, e := i.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
		if e != nil {
			t.Fatal(e)
		}
		record, e := view.Get(ctx, "rule")
		_ = view.Close()
		if e == nil && record.Value.Text == "second" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("watch/poll did not refresh")
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = maintenance.Close()
	_ = os.WriteFile(file, []byte("denied"), 0600)
	if e = i.Notify(ctx, TriggerEvent{ID: "host", Kind: HostSignal, Payload: json.RawMessage(`"deny"`)}); e != nil {
		t.Fatal(e)
	}
	if hostConditions.Load() != 1 || get(t, i, "rule").Value.Text != "second" {
		t.Fatal("condition was not called")
	}
	_ = maintenance.Close()
}
func TestHTTPAndGitSources(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "secret" {
			t.Error("host headers lost")
		}
		_, _ = w.Write([]byte("response"))
	}))
	defer server.Close()
	source := HTTPSource(HTTPSourceOptions{URL: server.URL + "/rules?token=secret", Client: server.Client(), Headers: http.Header{"Authorization": []string{"secret"}}})
	revision, e := source.Capture(ctx, CaptureRequest{MaxBytes: 100})
	if e != nil || string(revision.Content) != "response" || strings.Contains(revision.URI, "secret") {
		t.Fatal(revision, e)
	}
	if _, e = source.Capture(ctx, CaptureRequest{MaxBytes: 2}); !errors.Is(e, ErrLimit) {
		t.Fatal(e)
	}
	dir := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if b, e := cmd.CombinedOutput(); e != nil {
			t.Fatal(e, string(b))
		}
	}
	git("init", "-q")
	git("config", "user.email", "example@example.invalid")
	git("config", "user.name", "Example")
	_ = os.WriteFile(filepath.Join(dir, "rules"), []byte("one"), 0600)
	git("add", "rules")
	git("commit", "-qm", "one")
	git("branch", "second")
	first, e := GitFileSource(GitFileSourceOptions{Directory: dir, Path: "rules"}).Capture(ctx, CaptureRequest{})
	if e != nil || first.Origin["git_commit"] == "" {
		t.Fatal(first, e)
	}
	git("checkout", "-q", "second")
	_ = os.WriteFile(filepath.Join(dir, "rules"), []byte("two"), 0600)
	git("commit", "-qam", "two")
	second, e := GitFileSource(GitFileSourceOptions{Directory: dir, Path: "rules"}).Capture(ctx, CaptureRequest{Selector: SourceSelector{Ref: "second"}})
	if e != nil || second.ID == first.ID {
		t.Fatal(second, e)
	}
}
func TestPipelineCompositionProvenanceAndCycle(t *testing.T) {
	t.Parallel()
	c, upstream := fixture(t, nil)
	publish(t, upstream, "seed", put("a", "upstream", 0))
	_ = c // A separate catalog may register downstream definitions in the shared store.
	downstreamCatalog, e := New(Options{Store: c.options.Store, Namespace: "test"})
	if e != nil {
		t.Fatal(e)
	}
	defer downstreamCatalog.Close()
	p, e := Define(downstreamCatalog, PipelineSpec[string, testValue]{ID: "mapped", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Inputs: []Input[string, testValue]{{ID: "upstream", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
		return []SourceBinding{{ID: "upstream", Source: PipelineSource(upstream, AcquireOptions{Freshness: CachedOnly})}}, nil
	}, Ingest: IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
		var source struct {
			Records []Record[testValue] `json:"records"`
		}
		if e := json.Unmarshal(r.Sources[0].Content, &source); e != nil {
			return Proposal[testValue]{}, e
		}
		return Proposal[testValue]{Changes: []Change[testValue]{put("mapped", source.Records[0].Value.Text, 0)}}, nil
	})}}})
	if e != nil {
		t.Fatal(e)
	}
	if e = downstreamCatalog.Start(context.Background()); e != nil {
		t.Fatal(e)
	}
	downstream, _ := p.For("key")
	view, e := downstream.Acquire(context.Background(), AcquireOptions{})
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	r, e := view.Get(context.Background(), "mapped")
	if e != nil || r.Value.Text != "upstream" || len(view.Snapshot().Manifest.Bindings) != 1 {
		t.Fatal(r, e)
	}
	maintenance, e := downstream.Maintain(context.Background(), nil)
	if e != nil {
		t.Fatal(e)
	}
	defer maintenance.Close()
	publish(t, upstream, "changed", put("a", "updated upstream", 1))
	deadline := time.Now().Add(5 * time.Second)
	for get(t, downstream, "mapped").Value.Text != "updated upstream" {
		if time.Now().After(deadline) {
			t.Fatal("upstream publication did not trigger downstream refresh")
		}
		time.Sleep(time.Millisecond)
	}
	// Cycle detection follows context across nested source capture.
	cycleCatalog, e := New(Options{Store: c.options.Store, Namespace: "cycles"})
	if e != nil {
		t.Fatal(e)
	}
	defer cycleCatalog.Close()
	var cyclic *Instance[string, testValue]
	cycle, e := Define(cycleCatalog, PipelineSpec[string, testValue]{ID: "cycle", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Inputs: []Input[string, testValue]{{ID: "self", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
		return []SourceBinding{{"self", PipelineSource(cyclic, AcquireOptions{})}}, nil
	}, Ingest: IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
		return Proposal[testValue]{}, fmt.Errorf("must not ingest")
	})}}})
	if e != nil {
		t.Fatal(e)
	}
	_ = cycleCatalog.Start(context.Background())
	cyclic, _ = cycle.For("key")
	if _, e = cyclic.Refresh(context.Background(), RefreshOptions{}); !errors.Is(e, ErrInvalidConfig) {
		t.Fatal(e)
	}
}

func TestSourceClaimsDoNotOutliveTheirIngestionContribution(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "source")
	_ = os.WriteFile(file, []byte("rule"), 0600)
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := fileInput(file, nil)
		input.Ingest = IngestorFunc[string, testValue](func(_ context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
			p := Proposal[testValue]{}
			if !r.Sources[0].Absent {
				change := put("rule", "accepted", 0)
				change.Record.Sources = []SourceRef{{URI: "https://example.invalid/claimed-evidence", Revision: "claim"}}
				p.Changes = []Change[testValue]{change}
			}
			return p, nil
		})
		spec.Inputs = []Input[string, testValue]{input}
	})
	ctx := context.Background()
	run, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	if len(get(t, i, "rule").Sources) != 2 {
		t.Fatal("claim and captured provenance were not retained")
	}
	_ = os.Remove(file)
	run, e = i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	out := waitRun(t, run)
	view, e := i.OpenSnapshot(ctx, out.Snapshot)
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	if _, e = view.Get(ctx, "rule"); !errors.Is(e, ErrNotFound) {
		t.Fatal("a claim became an independent source owner", e)
	}
}
func TestIndependentInputsCanSupportTheSameCapturedRevision(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "source")
	_ = os.WriteFile(file, []byte("rule"), 0600)
	var removed atomic.Int32
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		for index := 0; index < 2; index++ {
			index := index
			input := fileInput(file, nil)
			input.ID = fmt.Sprint(index)
			input.Sources = func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
				if removed.Load() > int32(index) {
					return nil, nil
				}
				return []SourceBinding{{ID: fmt.Sprint(index), Source: FileSource(FileSourceOptions{Path: file})}}, nil
			}
			spec.Inputs = append(spec.Inputs, input)
		}
	})
	ctx := context.Background()
	run, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	removed.Store(1)
	run, e = i.Refresh(ctx, RefreshOptions{InputIDs: []string{"0"}})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	if get(t, i, "rule").Value.Text != "rule" {
		t.Fatal("one input removed another's contribution")
	}
	removed.Store(2)
	run, e = i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	out := waitRun(t, run)
	view, e := i.OpenSnapshot(ctx, out.Snapshot)
	if e != nil {
		t.Fatal(e)
	}
	defer view.Close()
	if _, e = view.Get(ctx, "rule"); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
}

func TestNativeWatchCreateChangeRenameDeleteWithoutPolling(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	file := filepath.Join(directory, "nested", "rules")
	_, i := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := fileInput(file, nil)
		input.Triggers = TriggerPolicy[string]{WatchFiles: true, PollEvery: time.Hour}
		spec.Inputs = []Input[string, testValue]{input}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	run, e := i.Refresh(ctx, RefreshOptions{})
	if e != nil {
		t.Fatal(e)
	}
	waitRun(t, run)
	maintenance, e := i.Maintain(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer maintenance.Close()
	wait := func(want string) {
		t.Helper()
		for {
			view, e := i.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
			if e != nil {
				t.Fatal(e)
			}
			record, e := view.Get(ctx, "rule")
			_ = view.Close()
			if want == "" && errors.Is(e, ErrNotFound) || e == nil && record.Value.Text == want {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("native watch failed for %q: %v", want, ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	if e = os.Mkdir(filepath.Dir(file), 0700); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(file, []byte("created"), 0600); e != nil {
		t.Fatal(e)
	}
	wait("created")
	if e = os.WriteFile(file, []byte("changed"), 0600); e != nil {
		t.Fatal(e)
	}
	wait("changed")
	replacement := filepath.Join(filepath.Dir(file), "replacement")
	if e = os.WriteFile(replacement, []byte("renamed"), 0600); e != nil {
		t.Fatal(e)
	}
	if e = os.Rename(replacement, file); e != nil {
		t.Fatal(e)
	}
	wait("renamed")
	if e = os.Remove(file); e != nil {
		t.Fatal(e)
	}
	wait("")
}
