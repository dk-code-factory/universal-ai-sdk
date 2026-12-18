package data

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGitWatchRefreshesLooseSelectedRefsWithoutPolling(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("native Linux watcher regression")
	}
	for _, branch := range []string{"topic", "team/topic"} {
		t.Run(branch, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			dir := t.TempDir()
			git := func(args ...string) string {
				t.Helper()
				command := exec.CommandContext(ctx, "git", append([]string{"-C", dir, "-c", "user.name=Data test", "-c", "user.email=data@example.invalid"}, args...)...)
				out, err := command.CombinedOutput()
				if err != nil {
					t.Fatalf("git %v: %s: %v", args, out, err)
				}
				return strings.TrimSpace(string(out))
			}
			git("init", "-b", "main")
			file := filepath.Join(dir, "rules")
			for _, value := range []string{"one", "two"} {
				if err := os.WriteFile(file, []byte(value), 0600); err != nil {
					t.Fatal(err)
				}
				git("add", "rules")
				git("commit", "-m", value)
			}
			first, second := git("rev-parse", "HEAD~1"), git("rev-parse", "HEAD")
			git("update-ref", "refs/heads/"+branch, first)
			_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				input := fileInput(file, nil)
				input.Sources = func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
					return []SourceBinding{{ID: "rules", Source: GitFileSource(GitFileSourceOptions{Directory: dir, Path: "rules", Ref: branch})}}, nil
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
			maintenance, err := instance.Maintain(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer maintenance.Close()
			// Change only the valid loose ref. HEAD and the working file stay put.
			ref := filepath.Join(dir, ".git", "refs", "heads", filepath.FromSlash(branch))
			if err = os.WriteFile(ref+".next", []byte(second+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if err = os.Rename(ref+".next", ref); err != nil {
				t.Fatal(err)
			}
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
					t.Fatal("selected Git ref update was not observed without polling", ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
		})
	}
}

func TestPipelineMaintenanceObservesSelectedUpstreamHead(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var a atomic.Value
	a.Store("a0")
	up, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		input := fileInput("", nil)
		input.Sources = func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{ID: "branch", Source: admissionSource(func(_ context.Context, request CaptureRequest) (SourceRevision, error) {
				value := "b0"
				if request.Selector.Ref == "a" {
					value = a.Load().(string)
				}
				return completeCapture(SourceRevision{Identity: "branches", URI: "test:branches", Content: []byte(value)}), nil
			})}}, nil
		}
		spec.Inputs = []Input[string, testValue]{input}
	})
	selected := SourceSelection{"branch": {Ref: "a"}}
	other := SourceSelection{"branch": {Ref: "b"}}
	refresh := func(selection SourceSelection) *Run {
		t.Helper()
		run, err := instance.Refresh(ctx, RefreshOptions{Sources: selection})
		if err != nil {
			t.Fatal(err)
		}
		waitRun(t, run)
		return run
	}
	refresh(selected)
	b := refresh(other)
	down, err := New(Options{Store: up.options.Store, Namespace: "upstream-selector"})
	if err != nil {
		t.Fatal(err)
	}
	defer down.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	var polls atomic.Int32
	p, err := Define(down, PipelineSpec[string, testValue]{ID: "mapped", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Inputs: []Input[string, testValue]{{ID: "upstream", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
		return []SourceBinding{{ID: "upstream", Source: PipelineSource(instance, AcquireOptions{Sources: selected, Freshness: CachedOnly})}}, nil
	}, Ingest: IngestorFunc[string, testValue](func(_ context.Context, r IngestRequest[string, testValue]) (Proposal[testValue], error) {
		var wire struct {
			Records []Record[testValue] `json:"records"`
		}
		if err := json.Unmarshal(r.Sources[0].Content, &wire); err != nil {
			return Proposal[testValue]{}, err
		}
		return Proposal[testValue]{Changes: []Change[testValue]{put("mapped", wire.Records[0].Value.Text, 0)}}, nil
	}), Triggers: TriggerPolicy[string]{PollEvery: time.Nanosecond, Condition: func(ctx context.Context, event TriggerContext[string]) (bool, error) {
		if event.Event.Kind == PollEvent {
			if polls.Add(1) == 2 {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return false, ctx.Err()
				}
			}
			return false, nil // Polls synchronize the observer; only upstream changes refresh.
		}
		return event.Event.Kind == UpstreamPublication, nil
	}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err = down.Start(ctx); err != nil {
		t.Fatal(err)
	}
	mapped, err := p.For("key")
	if err != nil {
		t.Fatal(err)
	}
	run, err := mapped.Refresh(ctx, RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitRun(t, run)
	maintenance, err := mapped.Maintain(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		maintenance.Close()
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("observer did not reach second tick", ctx.Err())
	}
	a.Store("a1")
	refresh(selected)
	if joined := refresh(other); joined.ID() != b.ID() {
		t.Fatal("other selection did not rejoin its unchanged build")
	}
	close(release)
	for {
		view, err := mapped.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
		if err != nil {
			t.Fatal(err)
		}
		record, err := view.Get(ctx, "mapped")
		view.Close()
		if err != nil {
			t.Fatal(err)
		}
		if record.Value.Text == "a1" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("selected upstream publication was masked by other cached head", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	view, err := instance.Acquire(ctx, AcquireOptions{Sources: other, Freshness: CachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if record, err := view.Get(ctx, "rule"); err != nil || record.Value.Text != "b0" {
		t.Fatal("other selected dataset changed", record, err)
	}
}
