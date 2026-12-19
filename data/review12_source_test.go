package data

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTPMediaTypeChangeInvalidatesBuild(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var media atomic.Value
	media.Store("text/x-one")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", media.Load().(string))
		_, _ = w.Write([]byte("unchanged bytes"))
	}))
	defer server.Close()
	var ingestions atomic.Int32
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Inputs = []Input[string, testValue]{{ID: "http", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{ID: "response", Source: HTTPSource(HTTPSourceOptions{URL: server.URL, Client: server.Client()})}}, nil
		}, Ingest: IngestorFunc[string, testValue](func(_ context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
			ingestions.Add(1)
			return Proposal[testValue]{Changes: []Change[testValue]{put("media", r.Sources[0].MediaType, 0)}}, nil
		})}}
	})
	refresh := func() RunOutcome {
		t.Helper()
		run, err := instance.Refresh(ctx, RefreshOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return waitRun(t, run)
	}
	first := refresh()
	media.Store("text/x-two")
	second := refresh()
	if second.ID == first.ID || second.Snapshot == first.Snapshot || ingestions.Load() != 2 {
		t.Error("observable response metadata reused the old build", first, second, ingestions.Load())
	}
	if record := get(t, instance, "media"); record.Value.Text != "text/x-two" {
		t.Error("accepted record used stale source media type", record.Value.Text)
	}
	if third := refresh(); third.ID != second.ID || ingestions.Load() != 2 {
		t.Error("identical metadata and bytes stopped sharing the build", third, ingestions.Load())
	}
	// An explicit media type shields ingestion from response-header changes.
	source := HTTPSource(HTTPSourceOptions{URL: server.URL, Client: server.Client(), MediaType: "application/fixed"})
	a, err := source.Capture(ctx, CaptureRequest{})
	if err != nil {
		t.Fatal(err)
	}
	media.Store("application/other")
	b, err := source.Capture(ctx, CaptureRequest{})
	if err != nil || a.ID != b.ID || b.MediaType != "application/fixed" || a.Digest != b.Digest {
		t.Fatal("fixed media type changed capture identity", a, b, err)
	}
}

func TestGitWatchSupportsMetadataIndirection(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("native Linux watcher regression")
	}
	for _, kind := range []string{"worktree", "submodule"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			root := t.TempDir()
			git := func(dir string, args ...string) string {
				t.Helper()
				out, err := exec.CommandContext(ctx, "git", append([]string{"-C", dir, "-c", "user.name=Data test", "-c", "user.email=data@example.invalid", "-c", "protocol.file.allow=always"}, args...)...).CombinedOutput()
				if err != nil {
					t.Fatalf("git %v: %s: %v", args, out, err)
				}
				return strings.TrimSpace(string(out))
			}
			repo := filepath.Join(root, "source")
			if err := os.Mkdir(repo, 0700); err != nil {
				t.Fatal(err)
			}
			git(repo, "init", "-b", "main")
			for _, text := range []string{"one", "two"} {
				if err := os.WriteFile(filepath.Join(repo, "rules"), []byte(text), 0600); err != nil {
					t.Fatal(err)
				}
				git(repo, "add", "rules")
				git(repo, "commit", "-m", text)
			}
			first, second := git(repo, "rev-parse", "HEAD~1"), git(repo, "rev-parse", "HEAD")
			dir := filepath.Join(root, "checkout")
			if kind == "worktree" {
				git(repo, "worktree", "add", "--detach", dir, first)
			} else {
				parent := filepath.Join(root, "parent")
				if err := os.Mkdir(parent, 0700); err != nil {
					t.Fatal(err)
				}
				git(parent, "init", "-b", "main")
				git(parent, "submodule", "add", repo, "checkout")
				dir = filepath.Join(parent, "checkout")
			}
			git(dir, "update-ref", "refs/heads/topic", first)
			if info, err := os.Stat(filepath.Join(dir, ".git")); err != nil || !info.Mode().IsRegular() {
				t.Fatal("fixture did not create Git metadata indirection", info, err)
			}
			_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				input := fileInput("", nil)
				input.Sources = func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
					return []SourceBinding{{ID: "rules", Source: GitFileSource(GitFileSourceOptions{Directory: dir, Path: "rules", Ref: "topic"})}}, nil
				}
				input.Triggers = TriggerPolicy[string]{WatchFiles: true, PollEvery: time.Hour}
				spec.Inputs = []Input[string, testValue]{input}
			})
			run, err := instance.Refresh(ctx, RefreshOptions{})
			if err != nil {
				t.Fatal(err)
			}
			waitRun(t, run)
			if record := get(t, instance, "rule"); record.Value.Text != "one" {
				t.Fatal(record)
			}
			access, err := instance.OpenAccess(ctx, AccessOptions{Role: "reader", Freshness: CachedOnly})
			if err != nil {
				t.Fatal("valid Git capture could not establish access/watch interest", err)
			}
			defer access.Close()
			git(dir, "update-ref", "refs/heads/topic", second)
			for {
				view, err := instance.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
				if err != nil {
					t.Fatal(err)
				}
				record, err := view.Get(ctx, "rule")
				view.Close()
				if err != nil {
					t.Fatal(err)
				}
				if record.Value.Text == "two" {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("Git common refs were not watched", ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
		})
	}
}
