package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type nativeToolEvents struct {
	mu   sync.Mutex
	rows []Event
}

type forwardingNativeToolBackend struct {
	*SDKRuntime
	toolsForwarded atomic.Int32
}

func (b *forwardingNativeToolBackend) Run(ctx context.Context, request Request, emit func(Event)) (Response, error) {
	return b.SDKRuntime.Run(ctx, request, func(e Event) {
		if e.Type == "tool.call" || e.Type == "tool.result" {
			b.toolsForwarded.Add(1)
		}
		emit(e)
	})
}

func (v *nativeToolEvents) emit(e Event) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.rows = append(v.rows, e)
}
func (v *nativeToolEvents) tools() []Event {
	v.mu.Lock()
	defer v.mu.Unlock()
	var out []Event
	for _, e := range v.rows {
		if e.Type == "tool.call" || e.Type == "tool.result" {
			out = append(out, e)
		}
	}
	return out
}
func assertNativeToolPair(t *testing.T, rows []Event) {
	t.Helper()
	if len(rows) != 2 || rows[0].Type != "tool.call" || rows[1].Type != "tool.result" {
		t.Fatalf("per-Run tool events missing or duplicated: %+v", rows)
	}
	var call, result NativeChildToolEvent
	if json.Unmarshal(rows[0].Data, &call) != nil || json.Unmarshal(rows[1].Data, &result) != nil || call.CallID == "" || call.CallID != result.CallID || call.Name != "add" || result.Name != "add" || call.Status != "started" || result.Status != "succeeded" || call.Origin != NativeToolUnknown || result.Origin != NativeToolUnknown {
		t.Fatal("tool event metadata changed", call, result)
	}
	for _, e := range rows {
		if e.TaskID != "" || e.Correlation != (Correlation{}) {
			t.Fatal("unverified native tool inherited active work", e)
		}
	}
}
func nativeToolConfig(p Provider, events *nativeToolEvents, synchronous *atomic.Bool, stamped *atomic.Bool) AgentConfig {
	config := AgentConfig{Provider: p, Model: "test", Tools: []Tool{{Name: "add", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
		synchronous.Store(len(events.tools()) == 1)
		if stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution); ok && (stamp.controller != nil || stamp.membership != nil || stamp.taskID != "") {
			stamped.Store(true)
		}
		info, ok := NativeToolContext(ctx)
		if !ok || info.Origin != NativeToolUnknown || info.OriginKnown || info.TaskID != "" || info.Correlation != (Correlation{}) {
			return nil, errors.New("native HTTP tool borrowed current work")
		}
		return 42, nil
	}}}}
	if p == Antigravity {
		config.Billing = API
	}
	return config
}

func TestNativeMainToolRunCallbackWithoutObserver(t *testing.T) {
	t.Parallel()

	for _, p := range []Provider{Claude, Codex, Antigravity} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			b := fixtureRuntime(t, p, "GEMINI_API_KEY=fixture-api-key")
			var events nativeToolEvents
			var synchronous, stamped atomic.Bool
			req := Request{AgentID: "direct-tool-instance", TaskID: "direct-tool-task", Agent: nativeToolConfig(p, &events, &synchronous, &stamped), Prompt: "tool"}
			if err := b.Start(ctx, req); err != nil {
				t.Fatal(err)
			}
			defer func() {
				cancel()
				cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
				defer stop()
				if err := b.CloseAgent(cleanup, req.AgentID); err != nil {
					t.Error(err)
				}
			}()
			answer, err := b.Run(ctx, req, events.emit)
			if err != nil || answer.Text != "42" || !synchronous.Load() || stamped.Load() {
				t.Fatalf("main tool callback lost established synchronous delivery: %+v %v beforeExecute=%t stamped=%t", answer, err, synchronous.Load(), stamped.Load())
			}
			assertNativeToolPair(t, events.tools())
		})
	}
}

func TestNativeMainToolObserverDeliversOnceWithoutWorkAssociation(t *testing.T) {
	t.Parallel()

	for _, p := range []Provider{Claude, Codex, Antigravity} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			b := &forwardingNativeToolBackend{SDKRuntime: fixtureRuntime(t, p, "GEMINI_API_KEY=fixture-api-key")}
			var events nativeToolEvents
			var synchronous, stamped atomic.Bool
			barrier := make(chan struct{}, 1)
			input := make(chan Work, 1)
			h := newCollaborationTest(t, CollaborationOptions{Work: input})
			prepared, err := h.Tools("p", testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return "unused", nil }))
			if err != nil {
				t.Fatal(err)
			}
			config := nativeToolConfig(p, &events, &synchronous, &stamped)
			config.Tools = append(config.Tools, prepared...)
			o, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"a": config}, OnEvent: func(e Event) {
				events.emit(e)
				if e.Type == EventNativeChild {
					var child NativeChildEvent
					_ = json.Unmarshal(e.Data, &child)
					if child.Kind == "delivery-test-barrier" {
						barrier <- struct{}{}
					}
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			var a *Agent
			defer func() { closeChildTeam(t, o, cancel); runtime.KeepAlive(a) }()
			a, err = o.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			if err := h.Attach("p", a); err != nil {
				t.Fatal(err)
			}
			input <- Work{ID: "active-work", Goal: "tool", Assignee: "p"}
			collabReceive(t, h.Admissions())
			out := collabReceive(t, h.Outcomes())
			if out.Outcome.Err != nil || out.Outcome.Result.Text != "42" || !synchronous.Load() || stamped.Load() {
				t.Fatalf("standard main tool delivery/authority: %+v beforeExecute=%t stamped=%t", out, synchronous.Load(), stamped.Load())
			}
			b.mu.Lock()
			n := b.agents[a.Status().AgentID]
			b.mu.Unlock()
			// Drain the prior observer and controller prefixes before counting;
			// optional-observer duplicates cannot hide behind scheduling.
			n.router.publish([]NativeChildEvent{{Kind: "delivery-test-barrier"}})
			select {
			case <-barrier:
			case <-ctx.Done():
				t.Fatal("observer delivery barrier", ctx.Err())
			}
			assertNativeToolPair(t, events.tools())
			if b.toolsForwarded.Load() != 2 {
				t.Fatal("native tool delivery bypassed Backend.Run wrapper", b.toolsForwarded.Load())
			}
			close(input)
			collabDone(t, h.Done())
			lifecycle := 0
			for e := range h.Events() {
				if e.Type == "tool.call" || e.Type == "tool.result" {
					t.Fatal("unverified HTTP tool reached active collaboration work", e)
				}
				if e.TaskID == out.Outcome.Result.TaskID && e.WorkID == "active-work" {
					lifecycle++
				}
			}
			if lifecycle == 0 {
				t.Fatal(fmt.Sprintf("lifecycle event association lost for %s", p))
			}
		})
	}
}

func TestNativeOlderChildToolDuringLaterTurnHasNoWorkAssociation(t *testing.T) {
	t.Parallel()

	for _, p := range []Provider{Claude, Codex} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			release := filepath.Join(t.TempDir(), "release")
			toolRelease := release + "-tool"
			b := fixtureRuntime(t, p, "FIXTURE_CHILD_RELEASE="+release, "FIXTURE_CHILD_TOOL_RELEASE="+toolRelease)
			var events nativeToolEvents
			childEvents := make(chan Event, 32)
			seen := make(chan NativeToolExecution, 1)
			var stamped atomic.Bool
			o, err := New(Options{Backend: b, OnEvent: func(e Event) {
				events.emit(e)
				if e.Type == EventNativeChild {
					select {
					case childEvents <- e:
					case <-ctx.Done():
					}
				}
			}, Agents: map[string]AgentConfig{"a": {Provider: p, Model: "test", Tools: []Tool{{Name: "child_tool", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
				if stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution); ok && (stamp.controller != nil || stamp.membership != nil || stamp.taskID != "") {
					stamped.Store(true)
				}
				info, _ := NativeToolContext(ctx)
				select {
				case seen <- info:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return "ok", nil
			}}}}}})
			if err != nil {
				t.Fatal(err)
			}
			var a *Agent
			defer func() { closeChildTeam(t, o, cancel); runtime.KeepAlive(a) }()
			a, err = o.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			first, err := a.Message(ctx, "native-children")
			if err != nil {
				t.Fatal(err)
			}
			original, err := first.Wait(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(release, nil, 0600); err != nil {
				t.Fatal(err)
			}
			child := receiveChild(t, ctx, childEvents, func(c NativeChild) bool { return c.Usage.TotalTokens != nil })
			laterCtx, stop := context.WithCancel(ctx)
			defer stop()
			later, err := a.Message(laterCtx, "stream-hang")
			if err != nil {
				t.Fatal(err)
			}
			b.mu.Lock()
			n := b.agents[a.Status().AgentID]
			b.mu.Unlock()
			collabEventually(t, func() bool {
				n.router.mu.Lock()
				active := n.router.active != nil && n.router.active.request.TaskID != original.TaskID
				n.router.mu.Unlock()
				n.tools.mu.Lock()
				active = active && n.tools.active != nil && n.tools.active.Err() == nil
				n.tools.mu.Unlock()
				return active
			})
			if err := os.WriteFile(toolRelease, nil, 0600); err != nil {
				t.Fatal(err)
			}
			info := collabReceive(t, seen)
			if info.OriginKnown || info.TaskID != "" || info.Correlation != (Correlation{}) || stamped.Load() {
				t.Fatal("older child borrowed newer work authority", info)
			}
			if p == Codex && (info.Origin != NativeToolChild || info.ChildID != child.ChildID) || p == Claude && info.Origin != NativeToolUnknown {
				t.Fatal("child identity changed during later parent", info)
			}
			collabEventually(t, func() bool { return len(events.tools()) == 2 })
			for _, e := range events.tools() {
				if e.TaskID != "" || e.Correlation != (Correlation{}) || e.AgentID != a.Status().AgentID {
					t.Fatal("older HTTP call stamped as active host turn", e)
				}
			}
			stop()
			if _, err := later.Wait(ctx); !errors.Is(err, context.Canceled) {
				t.Fatal("later turn cancellation", err)
			}
			snapshot, err := a.NativeChildren()
			if err != nil || len(snapshot.Children) != 1 || snapshot.Children[0].TaskID != original.TaskID {
				t.Fatal("later HTTP tool changed original launch", snapshot, err)
			}
		})
	}
}

func TestTrustedBackendToolEventsRetainWorkAssociation(t *testing.T) {
	t.Parallel()

	var events nativeToolEvents
	b := backendFunc(func(_ context.Context, _ Request, emit func(Event)) (Response, error) {
		emit(Event{Type: "tool.call", Data: json.RawMessage(`{"callId":"trusted-call","name":"add","status":"started"}`)})
		emit(Event{Type: "tool.result", Data: json.RawMessage(`{"callId":"trusted-call","name":"add","status":"succeeded"}`)})
		return Response{Text: "trusted"}, nil
	})
	_, a := collaborationFixture(t, b, events.emit)
	defer runtime.KeepAlive(a)
	input := make(chan Work, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input})
	attachTest(t, h, "p", a)
	input <- Work{ID: "trusted-work", Goal: "trusted", Assignee: "p"}
	collabReceive(t, h.Admissions())
	out := collabReceive(t, h.Outcomes())
	rows := events.tools()
	if len(rows) != 2 {
		t.Fatal(rows)
	}
	for _, e := range rows {
		if e.TaskID != out.Outcome.Result.TaskID || e.Correlation != out.Correlation {
			t.Fatal("native scope detection cleared a trusted Go event", e)
		}
	}
	close(input)
	collabDone(t, h.Done())
	tools := 0
	for e := range h.Events() {
		if e.Type == "tool.call" || e.Type == "tool.result" {
			tools++
		}
	}
	if tools != 2 {
		t.Fatal("trusted tool events lost from collaboration callback", tools)
	}
}
