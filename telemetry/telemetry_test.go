package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

func newAdapter(t *testing.T, o Options) *Adapter {
	t.Helper()
	a, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(t, a, context.Background()) })
	return a
}
func wait(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out")
	}
}

func onEvent(t *testing.T, a *Adapter, event agents.Event) {
	t.Helper()
	finished := make(chan struct{})
	go func() { a.OnEvent(event); close(finished) }()
	wait(t, finished)
}

// Bound the observation independently of the implementation under test.
func shutdown(t *testing.T, a *Adapter, ctx context.Context) error {
	t.Helper()
	result := make(chan error, 1)
	go func() { result <- a.Shutdown(ctx) }()
	select {
	case err := <-result:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not return")
	}
	return nil
}

func TestOverflowAndExecutionIsolation(t *testing.T) {
	t.Parallel()
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	a := newAdapter(t, Options{Capacity: 2, ShutdownTimeout: time.Millisecond, Export: func(context.Context, Record) error {
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
		return nil
	}})
	onEvent(t, a, agents.Event{Type: "first"})
	wait(t, started)
	finished := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			a.OnEvent(agents.Event{Type: "queued"})
		}
		close(finished)
	}()
	wait(t, finished)
	s := a.Stats()
	if s.Enqueued != 3 || s.Pending != 2 || s.DroppedOverflow != 98 {
		t.Fatalf("stats: %+v", s)
	}
}

func TestQueueOrderAcrossFreedCapacity(t *testing.T) {
	t.Parallel()
	received, release := make(chan Record, 4), make(chan struct{}, 4)
	defer close(release)
	a := newAdapter(t, Options{Capacity: 2, Export: func(_ context.Context, record Record) error {
		received <- record
		<-release
		return nil
	}})
	next := func(want string) {
		t.Helper()
		select {
		case record := <-received:
			if record.Type != want {
				t.Fatalf("exported %q, want %q", record.Type, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("export did not start")
		}
	}
	onEvent(t, a, agents.Event{Type: "first"})
	next("first")
	onEvent(t, a, agents.Event{Type: "second"})
	onEvent(t, a, agents.Event{Type: "third"})
	onEvent(t, a, agents.Event{Type: "overflow"})
	release <- struct{}{}
	next("second")
	onEvent(t, a, agents.Event{Type: "fourth"})
	release <- struct{}{}
	next("third")
	release <- struct{}{}
	next("fourth")
	release <- struct{}{}
	if err := shutdown(t, a, context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := a.Stats(); s.Enqueued != 4 || s.Exported != 4 || s.DroppedOverflow != 1 || s.Pending != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestProjection(t *testing.T) {
	t.Parallel()
	for _, content := range []bool{false, true} {
		t.Run(map[bool]string{false: "metadata", true: "content"}[content], func(t *testing.T) {
			var records []Record
			a := newAdapter(t, Options{Capacity: 8, IncludeContent: content, MaxFieldBytes: 4, MaxContentBytes: 128, Export: func(_ context.Context, r Record) error { records = append(records, r); return nil }})
			data := json.RawMessage(`{"text":"answer","arguments":"secret","native":{"credential":"secret"}}`)
			e := agents.Event{Type: agents.EventOutputDelta, Agent: "agent-secret", TaskID: "task-secret", Data: data}
			a.OnEvent(e)
			for i := range data {
				data[i] = 'x'
			} // The queue owns no raw payload reference.
			a.OnEvent(agents.Event{Type: "tool.call", Data: json.RawMessage(`{"text":"secret","arguments":"secret"}`)})
			a.OnEvent(agents.Event{Type: agents.EventOutputMessage, Data: json.RawMessage(`{"text":42}`)})
			oversized := json.RawMessage(`{"text":"` + strings.Repeat("x", 129) + `"}`)
			if !json.Valid(oversized) {
				t.Fatal("oversized fixture must be valid JSON")
			}
			a.OnEvent(agents.Event{Type: agents.EventOutputMessage, Data: oversized})
			if err := shutdown(t, a, context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(records) != 4 || records[0].Agent != "agen" || records[0].TaskID != "task" {
				t.Fatalf("records: %+v", records)
			}
			want := ""
			if content {
				want = "answer"
			}
			if records[0].Text != want {
				t.Fatalf("content: %q", records[0].Text)
			}
			for _, r := range records[1:] {
				if r.Text != "" {
					t.Fatalf("unsafe projection: %+v", r)
				}
			}
		})
	}
	if got := bounded("ééé", 5); got != "éé" {
		t.Fatalf("UTF-8 bound: %q", got)
	}
}

func TestMetadataTruncationPreservesPrefix(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, input, want string
		limit             int
	}{
		{"ASCII", "abcdef", "abc", 3},
		{"split-rune", "ééé", "éé", 5},
		{"split-three-byte-rune", "a€z", "a", 3},
		{"replacement-rune", "a\uFFFDbcd", "a\uFFFDb", 5},
		{"replacement-before-invalid", "a\uFFFD\xfftail", "a\uFFFD", 6},
		{"invalid-prefix", "ab\xfftail", "ab", 5},
		{"invalid-first-byte", "\xfftail", "", 3},
		{"invalid-after-bound", "ab\xfftail", "ab", 2},
		{"exact-bound-unchanged", "ab\xff", "ab\xff", 3},
		{"short-unchanged", "a\xff", "a\xff", 4},
		{"zero", "abc", "", 0},
		{"large-invalid-prefix", strings.Repeat("a", 32768) + "\xff" + strings.Repeat("b", 32768), strings.Repeat("a", 32768), 65536},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := bounded(test.input, test.limit); got != test.want {
				t.Fatalf("truncated metadata: got %q, want %q", got, test.want)
			}
		})
	}
}

func TestConcurrentProducersAndShutdown(t *testing.T) {
	t.Parallel()
	var active, maximum atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	var entered, unblocked sync.Once
	unblock := func() { unblocked.Do(func() { close(release) }) }
	defer unblock()
	a := newAdapter(t, Options{Capacity: 32, Export: func(context.Context, Record) error {
		n := active.Add(1)
		for old := maximum.Load(); n > old && !maximum.CompareAndSwap(old, n); old = maximum.Load() {
		}
		entered.Do(func() { close(started) })
		<-release
		active.Add(-1)
		return nil
	}})
	onEvent(t, a, agents.Event{Type: "seed"})
	wait(t, started)
	var producers sync.WaitGroup
	for i := 0; i < 16; i++ {
		producers.Add(1)
		go func() {
			defer producers.Done()
			for j := 0; j < 500; j++ {
				a.OnEvent(agents.Event{Type: "test"})
				_ = a.Stats()
			}
		}()
	}
	var shutdowns sync.WaitGroup
	for i := 0; i < 4; i++ {
		shutdowns.Add(1)
		go func() {
			defer shutdowns.Done()
			if err := a.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	unblock()
	finished := make(chan struct{})
	go func() { producers.Wait(); shutdowns.Wait(); close(finished) }()
	wait(t, finished)
	s := a.Stats()
	if s.Enqueued+s.DroppedOverflow+s.DroppedClosed != 8001 || s.Exported != s.Enqueued || s.Pending != 0 || maximum.Load() != 1 {
		t.Fatalf("stats %+v maximum %d", s, maximum.Load())
	}
}

func TestShutdownBoundsIgnoringCancellation(t *testing.T) {
	t.Parallel()
	started, release := make(chan struct{}), make(chan struct{})
	var released sync.Once
	unblock := func() { released.Do(func() { close(release) }) }
	defer unblock()
	a := newAdapter(t, Options{Capacity: 2, ShutdownTimeout: 10 * time.Millisecond, Export: func(context.Context, Record) error { close(started); <-release; return nil }})
	onEvent(t, a, agents.Event{Type: "active"})
	wait(t, started)
	onEvent(t, a, agents.Event{Type: "pending"})
	before := time.Now()
	if err := shutdown(t, a, context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown: %v", err)
	}
	if time.Since(before) > time.Second {
		t.Fatal("shutdown exceeded bound")
	}
	onEvent(t, a, agents.Event{Type: "closed"})
	if s := a.Stats(); s.Pending != 0 || s.DroppedShutdown != 1 || s.DroppedClosed != 1 {
		t.Fatalf("stats %+v", s)
	}
	unblock()
	wait(t, a.done)
}

func TestShutdownDiscardsBacklogWithUncooperativeExporter(t *testing.T) {
	t.Parallel()
	for name, scenario := range map[string]struct {
		capacity int
		cancel   bool
	}{"one": {1, true}, "large": {8192, true}, "large-timeout": {8192, false}} {
		t.Run(name, func(t *testing.T) {
			capacity := scenario.capacity
			started, release := make(chan struct{}), make(chan struct{})
			var entered, released sync.Once
			var calls atomic.Int32
			unblock := func() { released.Do(func() { close(release) }) }
			defer unblock()
			a := newAdapter(t, Options{Capacity: capacity, ShutdownTimeout: time.Millisecond, Export: func(context.Context, Record) error {
				calls.Add(1)
				entered.Do(func() { close(started) })
				<-release // Deliberately ignore cancellation.
				return nil
			}})
			onEvent(t, a, agents.Event{Type: "active"})
			wait(t, started)
			queued := make(chan struct{})
			go func() {
				for i := 0; i < capacity; i++ {
					a.OnEvent(agents.Event{Type: "pending"})
				}
				close(queued)
			}()
			wait(t, queued)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			want := context.DeadlineExceeded
			if scenario.cancel {
				cancel()
				want = context.Canceled
			}
			if err := shutdown(t, a, ctx); !errors.Is(err, want) {
				t.Fatalf("shutdown: %v", err)
			}
			// Repeated expiry must not count the detached backlog again.
			if err := shutdown(t, a, ctx); !errors.Is(err, want) {
				t.Fatalf("repeated shutdown: %v", err)
			}
			onEvent(t, a, agents.Event{Type: "closed"})
			if s := a.Stats(); s.Pending != 0 || s.DroppedShutdown != uint64(capacity) || s.DroppedClosed != 1 || s.Exported != 0 || calls.Load() != 1 {
				t.Fatalf("stats %+v calls %d", s, calls.Load())
			}
			// The adapter releases pending payload references before the active
			// callback returns, rather than leaving cleanup to that worker.
			a.mu.Lock()
			detached := a.queue == nil
			a.mu.Unlock()
			if !detached {
				t.Fatal("expired shutdown retained the pending queue")
			}
			unblock()
			wait(t, a.done)
			if s := a.Stats(); s.Exported != 1 || s.DroppedShutdown != uint64(capacity) || calls.Load() != 1 {
				t.Fatalf("settled stats %+v calls %d", s, calls.Load())
			}
		})
	}
}

func TestShutdownCancellationAndExporterFailures(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	a := newAdapter(t, Options{Capacity: 2, Export: func(ctx context.Context, _ Record) error { close(started); <-ctx.Done(); return ctx.Err() }})
	onEvent(t, a, agents.Event{})
	wait(t, started)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := shutdown(t, a, ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown: %v", err)
	}
	wait(t, a.done)
	b := newAdapter(t, Options{Capacity: 2, Export: func(_ context.Context, r Record) error {
		if r.Type == "panic" {
			panic("private")
		}
		return errors.New("private")
	}})
	b.OnEvent(agents.Event{Type: "panic"})
	b.OnEvent(agents.Event{Type: "error"})
	if err := shutdown(t, b, context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := b.Stats(); s.ExportErrors != 2 || s.Exported != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestInvalidOptions(t *testing.T) {
	t.Parallel()
	for _, o := range []Options{{}, {Capacity: 1}, {Capacity: -1, Export: func(context.Context, Record) error { return nil }}, {Capacity: 1, Export: func(context.Context, Record) error { return nil }, ShutdownTimeout: -1}} {
		if a, err := New(o); err == nil {
			_ = shutdown(t, a, context.Background())
			t.Fatal("accepted invalid options")
		}
	}
}
