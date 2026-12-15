package collabfixture_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

func TestBackendCapacityAndScriptResult(t *testing.T) {
	t.Parallel()

	scriptErr := errors.New("synthetic script failure")
	for _, limit := range []int{-1, 0} {
		if _, err := collabfixture.NewBackend(limit, func(context.Context, agents.Request, func(agents.Event)) (agents.Response, error) {
			return agents.Response{}, nil
		}); err == nil {
			t.Fatal("accepted nonpositive call limit")
		}
	}
	if _, err := collabfixture.NewBackend(1, nil); err == nil {
		t.Fatal("accepted missing script")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	want := agents.Response{Text: "synthetic partial", Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(0.25)}}
	var backend *collabfixture.Backend
	var invoked int
	backend, _ = collabfixture.NewBackend(1, func(actual context.Context, request agents.Request, emit func(agents.Event)) (agents.Response, error) {
		invoked++
		if actual != ctx || len(backend.Calls()) != 1 {
			t.Error("script lost context or cannot reenter Calls")
		}
		emit(agents.Event{Type: "fixture.synthetic", TaskID: request.TaskID})
		return want, scriptErr
	})
	request := agents.Request{AgentID: "instance", TaskID: "task", Correlation: agents.Correlation{CollaborationID: "collaboration", WorkID: "work", Participant: "alias"}}
	var events []agents.Event
	got, err := backend.Run(ctx, request, func(event agents.Event) { events = append(events, event) })
	if !errors.Is(err, scriptErr) || !reflect.DeepEqual(got, want) || len(events) != 1 || events[0].TaskID != request.TaskID {
		t.Fatalf("script response/error/event changed: %+v %v %+v", got, err, events)
	}
	copy := backend.Calls()
	copy[0].AgentID = "changed"
	if backend.Calls()[0].AgentID != request.AgentID || backend.Calls()[0].Ordinal != 1 {
		t.Fatal("Calls exposed mutable retained history")
	}
	if _, err := backend.Run(ctx, request, nil); !errors.Is(err, collabfixture.ErrCallLimit) || invoked != 1 || len(backend.Calls()) != 1 {
		t.Fatalf("overflow invoked script or evicted history: %v", err)
	}
}

func TestBackendConcurrentCapacity(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var invoked atomic.Int32
	var backend *collabfixture.Backend
	backend, _ = collabfixture.NewBackend(3, func(context.Context, agents.Request, func(agents.Event)) (agents.Response, error) {
		_ = backend.Calls() // No fixture mutex is held while the script runs.
		invoked.Add(1)
		return agents.Response{}, nil
	})
	var wg sync.WaitGroup
	var limited atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := backend.Run(ctx, agents.Request{}, nil); errors.Is(err, collabfixture.ErrCallLimit) {
				limited.Add(1)
			} else if err != nil {
				t.Error(err)
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if invoked.Load() != 3 || limited.Load() != 17 || len(backend.Calls()) != 3 {
		t.Fatalf("capacity exceeded: invoked=%d limited=%d calls=%d", invoked.Load(), limited.Load(), len(backend.Calls()))
	}
	for i, call := range backend.Calls() {
		if call.Ordinal != i+1 {
			t.Fatal("entry ordinals are not unique")
		}
	}
}

func TestBarrierCancellationAndRelease(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	barrier := collabfixture.NewBarrier()
	results := make(chan error, 2)
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		barrier.Release()
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("barrier cleanup timed out")
		}
	})
	arrivalCtx, cancelArrival := context.WithCancel(ctx)
	defer cancelArrival()
	wg.Add(1)
	go func() { defer wg.Done(); results <- barrier.Arrive(arrivalCtx) }()
	if err := barrier.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	cancelArrival()
	if err := receive(t, ctx, results); !errors.Is(err, context.Canceled) {
		t.Fatalf("arrival cancellation: %v", err)
	}
	wg.Add(1)
	go func() { defer wg.Done(); results <- barrier.Arrive(ctx) }()
	barrier.Release()
	barrier.Release()
	if err := receive(t, ctx, results); err != nil {
		t.Fatal(err)
	}
	if err := barrier.Arrive(ctx); err != nil {
		t.Fatal("release did not permit future arrival:", err)
	}
}

func TestBarrierRequiresFiniteContext(t *testing.T) {
	t.Parallel()

	barrier := collabfixture.NewBarrier()
	defer barrier.Release()
	for _, ctx := range []context.Context{nil, context.Background()} {
		if !errors.Is(barrier.Wait(ctx), collabfixture.ErrDeadlineRequired) || !errors.Is(barrier.Arrive(ctx), collabfixture.ErrDeadlineRequired) {
			t.Fatal("unbounded barrier wait accepted")
		}
	}
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if !errors.Is(barrier.Wait(expired), context.DeadlineExceeded) || !errors.Is(barrier.Arrive(expired), context.DeadlineExceeded) {
		t.Fatal("deadline did not terminate barrier wait")
	}
	barrier.Release()
	if !errors.Is(barrier.Wait(expired), context.DeadlineExceeded) || !errors.Is(barrier.Arrive(expired), context.DeadlineExceeded) {
		t.Fatal("release overrode already observed cancellation")
	}
}

func TestPublicAgentQueueIdentityAndAccounting(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	gate := collabfixture.NewBarrier()
	var team *agents.Orchestrator
	var owner *agents.Agent
	t.Cleanup(func() {
		defer runtime.KeepAlive(owner)
		cancel()
		gate.Release()
		if team != nil {
			closed := make(chan error, 1)
			go func() { closed <- team.Close() }()
			cleanupCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			if err := receive(t, cleanupCtx, closed); err != nil {
				t.Error(err)
			}
		}
	})
	scriptErr := errors.New("synthetic second-turn failure")
	var backend *collabfixture.Backend
	backend, _ = collabfixture.NewBackend(2, func(actual context.Context, request agents.Request, emit func(agents.Event)) (agents.Response, error) {
		_ = backend.Calls()
		if request.Prompt == "first" {
			if err := gate.Arrive(actual); err != nil {
				return agents.Response{Text: "synthetic canceled partial"}, err
			}
			emit(agents.Event{Type: "fixture.synthetic"})
			return agents.Response{Text: "synthetic first answer", Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(0.25)}}, nil
		}
		return agents.Response{Text: "synthetic failure partial"}, scriptErr
	})
	var mu sync.Mutex
	var events []agents.Event
	var err error
	team, err = agents.New(agents.Options{Backend: backend, Concurrency: 1, Agents: map[string]agents.AgentConfig{"worker": {Provider: agents.Codex}}, OnEvent: func(event agents.Event) {
		_ = team.Status() // Lifecycle callbacks must remain safe to reenter.
		mu.Lock()
		events = append(events, event)
		mu.Unlock()
	}})
	if err != nil {
		t.Fatal(err)
	}
	owner, err = team.Start(ctx, "worker")
	if err != nil {
		t.Fatal(err)
	}
	first, err := owner.Message(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	second, err := owner.Message(ctx, "second")
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	queued := 0
	for _, event := range events {
		if event.Type == "task.queued" {
			queued++
		}
	}
	mu.Unlock()
	if queued != 2 || len(backend.Calls()) != 1 {
		t.Fatal("accepted second task was not queued while first backend remained blocked")
	}
	gate.Release()
	one, err := first.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	two, err := second.Wait(ctx)
	if !errors.Is(err, scriptErr) || two.Text != "synthetic failure partial" {
		t.Fatalf("lost partial/error: %+v %v", two, err)
	}
	if again, err := first.Wait(ctx); err != nil || again.TaskID != one.TaskID {
		t.Fatal("repeat wait changed the accepted task", err)
	}
	calls := backend.Calls()
	if len(calls) != 2 || calls[0].TaskID != one.TaskID || calls[1].TaskID != two.TaskID || one.TaskID == two.TaskID || calls[0].AgentID != owner.Status().AgentID || calls[1].AgentID != one.AgentID {
		t.Fatalf("SDK task identity changed: calls=%+v results=%+v %+v", calls, one, two)
	}
	for _, result := range []agents.Result{one, two} {
		rows := team.Ledger().SummaryFor(agents.SpendingFilter{AgentID: result.AgentID})
		if rows.Tasks != 2 || result.TaskID == "" {
			t.Fatalf("accepted accounting not retained exactly once: %+v", rows)
		}
	}
	entries := team.Ledger().Entries()
	if len(entries) != 2 || entries[0].TaskID != one.TaskID || entries[1].TaskID != two.TaskID || entries[1].ReportedUSD != nil || entries[1].EstimatedUSD != nil {
		t.Fatalf("task accounting/unknown values changed: %+v", entries)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, result := range []agents.Result{one, two} {
		count := 0
		for _, event := range events {
			if event.TaskID == result.TaskID && event.Type == "task.queued" {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("task %s has %d queue events", result.TaskID, count)
		}
	}
}

func TestPublicAgentCancellationPreservesPartial(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	turnCtx, cancelTurn := context.WithCancel(ctx)
	gate := collabfixture.NewBarrier()
	var team *agents.Orchestrator
	var owner *agents.Agent
	t.Cleanup(func() {
		defer runtime.KeepAlive(owner)
		cancel()
		cancelTurn()
		gate.Release()
		if team != nil {
			closed := make(chan error, 1)
			go func() { closed <- team.Close() }()
			cleanupCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			_ = receive(t, cleanupCtx, closed)
		}
	})
	backend, _ := collabfixture.NewBackend(1, func(actual context.Context, _ agents.Request, _ func(agents.Event)) (agents.Response, error) {
		err := gate.Arrive(actual)
		return agents.Response{Text: "synthetic canceled partial"}, err
	})
	var err error
	team, err = agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{"worker": {Provider: agents.Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	owner, err = team.Start(ctx, "worker")
	if err != nil {
		t.Fatal(err)
	}
	task, err := owner.Message(turnCtx, "cancel at script barrier")
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	cancelTurn()
	result, err := task.Wait(ctx)
	if !errors.Is(err, context.Canceled) || result.Text != "synthetic canceled partial" {
		t.Fatalf("cancellation lost script partial: %+v %v", result, err)
	}
	entries := team.Ledger().Entries()
	if len(entries) != 1 || entries[0].TaskID != result.TaskID || entries[0].EstimatedUSD != nil || entries[0].ReportedUSD != nil {
		t.Fatalf("cancellation accounting changed: %+v", entries)
	}
	if _, err := task.Wait(ctx); !errors.Is(err, context.Canceled) || len(team.Ledger().Entries()) != 1 {
		t.Fatal("repeat canceled wait changed accounting", err)
	}
}

func TestExecutePreparedToolUsesActualRunContext(t *testing.T) {
	t.Parallel()

	for _, generic := range []bool{false, true} {
		name := "prebound"
		if generic {
			name = "generic"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			work := make(chan agents.Work, 1)
			var handle *agents.Collaboration
			var team *agents.Orchestrator
			var owner *agents.Agent
			t.Cleanup(func() {
				defer runtime.KeepAlive(owner)
				cancel()
				closed := make(chan error, 1)
				go func() {
					var err error
					if handle != nil {
						err = errors.Join(err, handle.Close())
					}
					if team != nil {
						err = errors.Join(err, team.Close())
					}
					closed <- err
				}()
				cleanupCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
				defer stop()
				_ = receive(t, cleanupCtx, closed) // Cancellation is expected during cleanup.
			})
			var err error
			handle, err = agents.NewCollaboration(ctx, agents.CollaborationOptions{Work: work})
			if err != nil {
				t.Fatal(err)
			}
			var invocation agents.CollaborationInvocation
			operation := agents.CollaborationOperation{Name: "inspect", Description: "Return SDK-owned fixture identity.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false}, Execute: func(_ context.Context, got agents.CollaborationInvocation, _ json.RawMessage) (any, error) {
				invocation = got
				return "synthetic tool receipt", nil
			}}
			var tools []agents.Tool
			var bridge *agents.CollaborationBridge
			toolName, input := "collaboration_inspect", json.RawMessage(`{}`)
			if generic {
				bridge, err = agents.NewCollaborationBridge(operation)
				if err == nil {
					tools = []agents.Tool{bridge.Tool()}
				}
				toolName, input = "collaboration", json.RawMessage(`{"operation":"inspect","input":{}}`)
			} else {
				tools, err = handle.Tools("alias", operation)
			}
			if err != nil {
				t.Fatal(err)
			}
			backend, _ := collabfixture.NewBackend(1, func(actual context.Context, request agents.Request, _ func(agents.Event)) (agents.Response, error) {
				out, err := collabfixture.ExecuteTool(actual, request, toolName, input)
				if err != nil {
					return agents.Response{}, err
				}
				if out != "synthetic tool receipt" {
					return agents.Response{}, errors.New("fixture changed tool result")
				}
				return agents.Response{Text: "synthetic answer"}, nil
			})
			team, err = agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{"worker": {Provider: agents.Codex, Tools: tools}}})
			if err != nil {
				t.Fatal(err)
			}
			owner, err = team.Start(ctx, "worker")
			if err != nil {
				t.Fatal(err)
			}
			if generic {
				if err := bridge.Bind(handle, "alias", owner); err != nil {
					t.Fatal(err)
				}
			}
			if err := handle.Attach("alias", owner); err != nil {
				t.Fatal(err)
			}
			work <- agents.Work{ID: "fixture-work", Goal: "inspect actual authority", Assignee: "alias"}
			close(work)
			select {
			case <-handle.Done():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			snapshot := handle.Snapshot()
			if handle.Err() != nil || len(snapshot.Work) != 1 || snapshot.Work[0].Outcome == nil || snapshot.Work[0].Outcome.Outcome.Err != nil {
				t.Fatalf("public prepared-tool run failed: %+v", snapshot)
			}
			calls := backend.Calls()
			if len(calls) != 1 || invocation.TaskID != calls[0].TaskID || invocation.AgentID != owner.Status().AgentID || invocation.Correlation != calls[0].Correlation || invocation.WorkID != "fixture-work" || invocation.Participant != "alias" {
				t.Fatalf("actual SDK authority was not preserved: %+v %+v", invocation, calls)
			}
		})
	}
}

func TestExecuteToolMissingAndHandlerError(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	handlerErr := errors.New("synthetic handler failure")
	request := agents.Request{Agent: agents.AgentConfig{Tools: []agents.Tool{{Name: "missing-handler"}, {Name: "error", Execute: func(actual context.Context, _ json.RawMessage) (any, error) {
		if actual != ctx {
			t.Error("tool context changed")
		}
		return "synthetic partial", handlerErr
	}}}}}
	for _, name := range []string{"absent", "missing-handler"} {
		if _, err := collabfixture.ExecuteTool(ctx, request, name, nil); err == nil {
			t.Fatal("missing tool/handler accepted")
		}
	}
	if out, err := collabfixture.ExecuteTool(ctx, request, "error", nil); out != "synthetic partial" || !errors.Is(err, handlerErr) {
		t.Fatal("handler return changed", out, err)
	}
}

func receive[T any](t *testing.T, ctx context.Context, values <-chan T) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-ctx.Done():
		t.Fatal("fixture wait:", ctx.Err())
		var zero T
		return zero
	}
}
