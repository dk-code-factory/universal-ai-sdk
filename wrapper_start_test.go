package agents

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type wrapperContentBackend struct{ *lifecycleBackend }

func (*wrapperContentBackend) ValidateContent(Request) error { return nil }

func awaitWrapperSignal[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal("timed out waiting for wrapper lifecycle signal", ctx.Err())
		var zero T
		return zero
	}
}

func TestConcurrentWrapperSubmissionsInitializeOnce(t *testing.T) {
	t.Parallel()
	for _, provider := range []Provider{Codex, Claude, Antigravity, OpenCode} {
		t.Run(string(provider), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			entered, release := make(chan struct{}), make(chan struct{})
			var unblock sync.Once
			defer unblock.Do(func() { close(release) })
			var starts, closes atomic.Int32
			backend := &lifecycleBackend{
				start: func(ctx context.Context, _ Request) error {
					if starts.Add(1) == 1 {
						close(entered)
					}
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				},
				backendFunc: func(_ context.Context, r Request, _ func(Event)) (Response, error) {
					return Response{Text: r.AgentID}, nil
				},
				close: func(context.Context, string) error { closes.Add(1); return nil },
			}
			team, err := New(Options{Backend: &wrapperContentBackend{backend}, Agents: map[string]AgentConfig{"a": {Provider: provider}}})
			if err != nil {
				t.Fatal(err)
			}
			defer team.Close()
			results := make(chan Outcome, 4)
			go func() {
				r, err := team.Run(ctx, "a", "first")
				results <- Outcome{Result: r, Err: err}
			}()
			awaitWrapperSignal(t, ctx, entered)
			calls := []func(context.Context) (Result, error){
				func(ctx context.Context) (Result, error) {
					return team.RunContent(ctx, "a", ContentBlock{Type: ContentText, Text: "second"})
				},
				func(ctx context.Context) (Result, error) {
					out := team.Parallel(ctx, Task{Agent: "a", Prompt: "third"})[0]
					return out.Result, out.Err
				},
				func(ctx context.Context) (Result, error) {
					out := team.ParallelContent(ctx, ContentTask{Agent: "a", Content: []ContentBlock{{Type: ContentText, Text: "fourth"}}})[0]
					return out.Result, out.Err
				},
			}
			for _, call := range calls {
				waiting := &observedWaitContext{Context: ctx, observed: make(chan struct{})}
				go func(call func(context.Context) (Result, error)) {
					r, err := call(waiting)
					results <- Outcome{Result: r, Err: err}
				}(call)
				awaitWrapperSignal(t, ctx, waiting.observed)
			}
			unblock.Do(func() { close(release) })
			var id string
			for i := 0; i < 4; i++ {
				out := awaitWrapperSignal(t, ctx, results)
				if out.Err != nil {
					t.Fatal(out.Err)
				}
				if id == "" {
					id = out.Result.Text
				}
				if id == "" || out.Result.Text != id {
					t.Fatal("submissions used different instances")
				}
			}
			if starts.Load() != 1 || closes.Load() != 0 {
				t.Fatalf("starts=%d closes=%d before shutdown", starts.Load(), closes.Load())
			}
			if r, err := team.Run(ctx, "a", "followup"); err != nil || r.Text != id || starts.Load() != 1 {
				t.Fatal("followup did not reuse initialized instance", r, err)
			}
			if err := team.Close(); err != nil || closes.Load() != 1 {
				t.Fatal("instance not closed exactly once", err, closes.Load())
			}
		})
	}
}

func TestWrapperInitializationWaiterCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var starts atomic.Int32
	backend := &lifecycleBackend{
		start: func(ctx context.Context, _ Request) error {
			if starts.Add(1) == 1 {
				close(entered)
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		backendFunc: func(context.Context, Request, func(Event)) (Response, error) { return Response{Text: "ok"}, nil },
	}
	team := newTestTeam(t, backend)
	first := make(chan error, 1)
	go func() { _, err := team.Run(ctx, "a", "first"); first <- err }()
	awaitWrapperSignal(t, ctx, entered)
	waitCtx, stop := context.WithCancel(ctx)
	defer stop()
	waiting := &observedWaitContext{Context: waitCtx, observed: make(chan struct{})}
	second := make(chan error, 1)
	go func() { _, err := team.Run(waiting, "a", "cancelled"); second <- err }()
	awaitWrapperSignal(t, ctx, waiting.observed)
	stop()
	if err := awaitWrapperSignal(t, ctx, second); !errors.Is(err, context.Canceled) {
		t.Fatal("waiting caller did not cancel", err)
	}
	close(release)
	if err := awaitWrapperSignal(t, ctx, first); err != nil {
		t.Fatal("waiter cancelled shared initialization", err)
	}
	if _, err := team.Run(ctx, "a", "followup"); err != nil || starts.Load() != 1 || len(team.Ledger().Entries()) != 2 {
		t.Fatal("cancelled waiter started or submitted work", err, starts.Load())
	}
}

func TestWrapperInitializationFailureSharedAndRetryable(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	want := errors.New("initialization failed")
	var starts atomic.Int32
	backend := &lifecycleBackend{
		start: func(ctx context.Context, _ Request) error {
			if starts.Add(1) != 1 {
				return nil
			}
			close(entered)
			select {
			case <-release:
				return want
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		backendFunc: func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil },
	}
	team := newTestTeam(t, backend)
	results := make(chan error, 2)
	go func() { _, err := team.Run(ctx, "a", "first"); results <- err }()
	awaitWrapperSignal(t, ctx, entered)
	waiting := &observedWaitContext{Context: ctx, observed: make(chan struct{})}
	go func() { _, err := team.Run(waiting, "a", "second"); results <- err }()
	awaitWrapperSignal(t, ctx, waiting.observed)
	close(release)
	for i := 0; i < 2; i++ {
		if err := awaitWrapperSignal(t, ctx, results); !errors.Is(err, want) {
			t.Fatal("caller did not receive shared initialization failure", err)
		}
	}
	if starts.Load() != 1 || len(team.Ledger().Entries()) != 0 {
		t.Fatal("failed initialization submitted work or was duplicated")
	}
	if _, err := team.Run(ctx, "a", "retry"); err != nil || starts.Load() != 2 {
		t.Fatal("failed initialization was not retryable", err, starts.Load())
	}
}

func TestWrapperInitializationDifferentNamesProceedIndependently(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, release := make(chan string, 2), make(chan struct{})
	backend := &lifecycleBackend{
		start: func(ctx context.Context, r Request) error {
			entered <- r.AgentID
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		backendFunc: func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil },
	}
	team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex}, "b": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	results := make(chan error, 2)
	for _, name := range []string{"a", "b"} {
		go func(name string) { _, err := team.Run(ctx, name, "work"); results <- err }(name)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("different names serialized initialization")
		}
	}
	close(release)
	for i := 0; i < 2; i++ {
		if err := awaitWrapperSignal(t, ctx, results); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWrapperInitializationCloseReleasesWaiters(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	var starts, closes atomic.Int32
	backend := &lifecycleBackend{
		start: func(ctx context.Context, _ Request) error {
			if starts.Add(1) == 1 {
				close(entered)
			}
			<-ctx.Done()
			return ctx.Err()
		},
		backendFunc: func(context.Context, Request, func(Event)) (Response, error) {
			t.Error("closed initialization submitted work")
			return Response{}, nil
		},
		close: func(context.Context, string) error { closes.Add(1); return nil },
	}
	team := newTestTeam(t, backend)
	results := make(chan error, 2)
	go func() { _, err := team.Run(ctx, "a", "first"); results <- err }()
	awaitWrapperSignal(t, ctx, entered)
	waiting := &observedWaitContext{Context: ctx, observed: make(chan struct{})}
	go func() { _, err := team.Run(waiting, "a", "second"); results <- err }()
	awaitWrapperSignal(t, ctx, waiting.observed)
	if err := team.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := awaitWrapperSignal(t, ctx, results); err == nil {
			t.Fatal("initialization survived close")
		}
	}
	if starts.Load() != 1 || closes.Load() != 1 || len(team.Ledger().Entries()) != 0 {
		t.Fatal("unexpected startup, cleanup or work after close", starts.Load(), closes.Load())
	}
}
