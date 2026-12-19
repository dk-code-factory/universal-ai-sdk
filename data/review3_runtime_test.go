package data

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestMaximumCaptureLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "one-byte")
	if err := os.WriteFile(file, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("x")) }))
	defer server.Close()
	for _, source := range []Source{FileSource(FileSourceOptions{Path: file}), HTTPSource(HTTPSourceOptions{URL: server.URL, Client: server.Client()})} {
		got, err := source.Capture(ctx, CaptureRequest{MaxBytes: math.MaxInt})
		if err != nil || string(got.Content) != "x" {
			t.Fatalf("maximum limit capture: %q %v", got.Content, err)
		}
	}
	for _, size := range []int{1, 2} {
		b, err := readSource(strings.NewReader("xx"), size)
		if size == 1 && !errors.Is(err, ErrLimit) || size == 2 && (err != nil || string(b) != "xx") {
			t.Fatal(size, b, err)
		}
	}
}

func TestMaximumStoreBudgetReadsObjects(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("file stores require Linux")
	}
	ctx := context.Background()
	directory := filepath.Join(t.TempDir(), "store")
	store, err := OpenFileStore(ctx, directory, StoreOptions{MaxBytes: math.MaxInt64})
	if err != nil {
		t.Fatal(err)
	}
	if err = store.update(ctx, func(st *storeState) error { st.Requests["proof"] = "retained"; return nil }); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenFileStore(ctx, directory, StoreOptions{MaxBytes: math.MaxInt64})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err = store.read(ctx, func(st *storeState) error {
		if st.Requests["proof"] != "retained" {
			t.Fatal("lost object")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestFileSourceRejectsDirectoryWithTypedError(t *testing.T) {
	t.Parallel()
	_, err := FileSource(FileSourceOptions{Path: t.TempDir()}).Capture(context.Background(), CaptureRequest{})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatal(err)
	}
}

func TestIngestionExplicitRenamePreservesIdentity(t *testing.T) {
	t.Parallel()
	renamed := false
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Inputs = []Input[string, testValue]{{ID: "input", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) { return nil, nil }, Ingest: IngestorFunc[string, testValue](func(ctx context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
			change := put("a", "original", 0)
			if renamed {
				old, err := r.Current.Get(ctx, "a")
				if err != nil {
					return Proposal[testValue]{}, err
				}
				change = put("a", "renamed", old.Revision)
				change.Record.Key = "b"
			}
			return Proposal[testValue]{Changes: []Change[testValue]{change}}, nil
		})}}
	})
	run, err := instance.Refresh(context.Background(), RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, run)
	old := get(t, instance, "a")
	renamed = true
	run, err = instance.Refresh(context.Background(), RefreshOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, run)
	got := get(t, instance, "b")
	if got.ID != old.ID || got.Revision != old.Revision+1 {
		t.Fatal("rename changed identity", old, got)
	}
	view, err := instance.Acquire(context.Background(), AcquireOptions{Freshness: CachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if _, err = view.Get(context.Background(), "a"); !errors.Is(err, ErrNotFound) {
		t.Fatal("old key survives", err)
	}
}

func TestResolverReplacementCorrectsIngestionClaims(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(file, []byte("captured"), 0600); err != nil {
		t.Fatal(err)
	}
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := fileInput(file, nil)
		input.Ingest = IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
			ch := put("a", "a", 0)
			ch.Record.Sources = []SourceRef{{URI: "claim:X"}}
			return Proposal[testValue]{Changes: []Change[testValue]{ch}}, nil
		})
		spec.Inputs = []Input[string, testValue]{input}
		spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			if r.Origin.RunID == "" || r.Proposal.Changes[0].Record.Sources[0].URI == "claim:Y" {
				return ReviewDecision{Kind: Accept}, nil
			}
			return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "citation", ChangeIndex: 0}}}, nil
		})
		spec.Resolver = ResolverFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue], _ []Conflict) (Resolution[testValue], error) {
			p := r.Proposal
			p.Changes[0].Record.Sources = []SourceRef{{URI: "claim:Y"}}
			return Resolution[testValue]{Kind: ReplaceProposal, Proposal: &p}, nil
		})
	})
	host := put("a", "host", 0)
	host.Record.Sources = []SourceRef{{URI: "claim:host"}}
	publish(t, instance, "host", host)
	run, err := instance.Refresh(context.Background(), RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, run)
	got := get(t, instance, "a")
	seen := map[string]bool{}
	for _, ref := range got.Sources {
		seen[ref.URI] = true
	}
	if seen["claim:X"] || !seen["claim:Y"] || !seen["claim:host"] || len(got.Sources) != 3 {
		t.Fatal("published claims differ from replacement or lost captured evidence", got.Sources)
	}
}

func TestCachedOnlyNeverReturnsAnotherExplicitSelector(t *testing.T) {
	t.Parallel()
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Inputs = []Input[string, testValue]{{ID: "input", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{ID: "source", Source: fixedReviewSource{}}}, nil
		}, Ingest: IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
			return Proposal[testValue]{Changes: []Change[testValue]{put("a", "a", 0)}}, nil
		})}}
	})
	selected := SourceSelection{"source": {Ref: "main"}}
	run, err := instance.Refresh(context.Background(), RefreshOptions{Sources: selected})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, run)
	for _, selection := range []SourceSelection{{"source": {Ref: "missing"}}, {"source": {Revision: "missing"}}} {
		v, err := instance.Acquire(context.Background(), AcquireOptions{Freshness: CachedOnly, Sources: selection})
		if v != nil {
			v.Close()
		}
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("missing selector returned another dataset: %v", err)
		}
	}
	v, err := instance.Acquire(context.Background(), AcquireOptions{Freshness: CachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	v.Close()
}
