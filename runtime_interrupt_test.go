package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"
)

// The fixture accepts real targeted RPCs while a turn is active. Settlement is
// explicitly released by the host after request acknowledgement; no model calls.
func nativeInterruptFixture() {
	if contains(os.Args, "--version") {
		fmt.Println(bindings()[Codex].VersionOutput)
		return
	}
	decoder := json.NewDecoder(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	send := func(v any) {
		if encoder.Encode(v) != nil {
			os.Exit(2)
		}
	}
	root := fmt.Sprintf("private-thread-%d", os.Getpid())
	turn := ""
	turns := 0
	for {
		var f struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if decoder.Decode(&f) != nil {
			return
		}
		reply := func(v any) { send(map[string]any{"jsonrpc": "2.0", "id": f.ID, "result": v}) }
		notify := func(m string, v any) { send(map[string]any{"jsonrpc": "2.0", "method": m, "params": v}) }
		terminal := func(thread, id, status string) {
			notify("turn/completed", map[string]any{"threadId": thread, "turn": map[string]any{"id": id, "status": status}})
		}
		switch f.Method {
		case "initialize":
			reply(map[string]any{"userAgent": "codex_cli_rs/" + bindings()[Codex].Version + " test"})
		case "initialized":
		case "account/read":
			reply(map[string]any{"account": map[string]any{"type": "chatgpt"}})
		case "thread/start":
			reply(map[string]any{"thread": map[string]any{"id": root}, "model": "test"})
		case "turn/start":
			turns++
			turn = fmt.Sprintf("private-turn-%d", turns)
			reply(map[string]any{"turn": map[string]any{"id": turn}})
			notify("item/agentMessage/delta", map[string]any{"threadId": root, "turnId": turn, "itemId": "answer", "delta": "partial"})
			if turns > 1 {
				notify("item/completed", map[string]any{"threadId": root, "turnId": turn, "item": map[string]any{"id": "answer", "type": "agentMessage", "text": fmt.Sprintf("followup-%d", turns)}})
				terminal(root, turn, "completed")
			}
		case "turn/interrupt":
			var p struct {
				Thread string `json:"threadId"`
				Turn   string `json:"turnId"`
			}
			_ = json.Unmarshal(f.Params, &p)
			if p.Thread != root || p.Turn != turn {
				os.Exit(8)
			}
			mode := os.Getenv("FIXTURE_INTERRUPT_MODE")
			if mode == "eof" {
				return
			}
			if mode == "rpc-error" {
				send(map[string]any{"jsonrpc": "2.0", "id": f.ID, "error": map[string]any{"code": -32000, "message": "secret-provider-error"}})
				continue
			}
			if mode == "bad-ack" {
				reply([]any{})
				terminal(root, turn, "interrupted")
				continue
			}
			if mode == "terminal-first" {
				terminal(root, turn, "interrupted")
			}
			reply(map[string]any{})
			if mode == "wrong-thread" {
				terminal("wrong-private-thread", turn, "interrupted")
			}
			if mode == "wrong-turn" {
				terminal(root, "wrong-private-turn", "interrupted")
			}
			if mode == "missing-thread" {
				terminal("", turn, "interrupted")
			}
			if mode == "normal" {
				terminal(root, turn, "completed")
			}
		case "fixture/settle":
			notify("thread/tokenUsage/updated", map[string]any{"threadId": root, "turnId": turn, "tokenUsage": map[string]any{"total": map[string]any{"inputTokens": 100, "outputTokens": 20, "cachedInputTokens": 0, "reasoningOutputTokens": 0, "totalTokens": 120}}})
			terminal(root, turn, "interrupted")
			reply(map[string]any{})
		}
	}
}

func interruptNativeTeam(t *testing.T, mode string) (*SDKRuntime, *Orchestrator, *Agent, context.Context) {
	t.Helper()
	r := fixtureRuntime(t, Codex, "FIXTURE_INTERRUPT=1", "FIXTURE_INTERRUPT_MODE="+mode)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": {Provider: Codex, StreamOutput: true}}, Prices: testPrices()})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	a, err := team.Start(ctx, "a")
	if err != nil {
		cancel()
		_ = team.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { _ = team.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("interrupt fixture cleanup timed out")
		}
		runtime.KeepAlive(a)
	})
	return r, team, a, ctx
}
func waitNativeInterrupt(t *testing.T, n *nativeAgent, needRequest bool) *nativeTurnScope {
	t.Helper()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		n.router.mu.Lock()
		s := n.router.active
		ready := s != nil && s.turn != ""
		var ack chan struct{}
		if ready && needRequest {
			ready = s.interrupt != nil
			if ready {
				ack = s.interrupt.acknowledged
			}
		}
		n.router.mu.Unlock()
		if ready {
			if ack != nil {
				select {
				case <-ack:
				case <-deadline.C:
					t.Fatal("interrupt acknowledgement timeout")
				}
			}
			return s
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("native turn readiness timeout")
		}
	}
}
func TestNativeInterruptAckSettlementAndReuse(t *testing.T) {
	t.Parallel()

	r, _, a, ctx := interruptNativeTeam(t, "")
	defer runtime.KeepAlive(a)
	task, err := a.Message(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	n := r.agents[a.c.id]
	r.mu.Unlock()
	waitNativeInterrupt(t, n, false)
	type result struct {
		r InterruptResult
		e error
	}
	done := make(chan result, 1)
	go func() { v, e := a.Interrupt(ctx); done <- result{v, e} }()
	waitNativeInterrupt(t, n, true)
	next, err := a.Message(ctx, "second")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-done:
		t.Fatalf("ack released interrupt: %+v", v)
	default:
	}
	select {
	case <-next.done:
		t.Fatal("ack released successor")
	default:
	}
	if err := n.conn.call(ctx, "fixture/settle", nil, nil); err != nil {
		t.Fatal(err)
	}
	v := collabReceive(t, done)
	if v.e != nil || v.r.State != InterruptInterrupted || !v.r.Reusable || v.r.TaskID == "" {
		t.Fatalf("%+v", v)
	}
	first, err := task.Wait(ctx)
	if !errors.Is(err, ErrInterrupted) || first.Text != "partial" || first.Cost.Status != "cancelled" {
		t.Fatalf("%+v %v", first, err)
	}
	second, err := next.Wait(ctx)
	if err != nil || second.Text != "followup-2" || second.AgentID != first.AgentID {
		t.Fatalf("%+v %v", second, err)
	}
	if len(a.Results()) != 2 {
		t.Fatal("duplicate terminal outcome")
	}
	s, err := a.Capabilities()
	if err != nil || s.State != "initialized" || s.Lookup(FeatureInterrupt).Availability != AvailabilityAvailable {
		t.Fatal(s, err)
	}
}
func TestNativeInterruptFailureAndCompletionRaces(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"normal", "terminal-first", "eof", "rpc-error", "bad-ack", "wrong-thread", "wrong-turn", "missing-thread", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			r, _, a, ctx := interruptNativeTeam(t, mode)
			defer runtime.KeepAlive(a)
			task, err := a.Message(ctx, "first")
			if err != nil {
				t.Fatal(err)
			}
			r.mu.Lock()
			n := r.agents[a.c.id]
			r.mu.Unlock()
			waitNativeInterrupt(t, n, false)
			control, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
			defer cancel()
			receipt, err := a.Interrupt(control)
			good := mode == "normal" || mode == "terminal-first"
			if good {
				if err != nil || !receipt.Reusable {
					t.Fatal(receipt, err)
				}
				if mode == "normal" && receipt.State != InterruptCompleted {
					t.Fatal(receipt)
				}
				if _, e := task.Wait(ctx); mode == "normal" && e != nil {
					t.Fatal(e)
				}
				follow, e := a.Message(ctx, "second")
				if e != nil {
					t.Fatal(e)
				}
				if _, e = follow.Wait(ctx); e != nil {
					t.Fatal(e)
				}
			} else {
				if !errors.Is(err, ErrConversationLost) || receipt.Reusable {
					t.Fatal(receipt, err)
				}
				if mode != "eof" && mode != "rpc-error" && mode != "bad-ack" && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
				if _, e := task.Wait(ctx); e == nil {
					t.Fatal("lost turn succeeded")
				}
				follow, e := a.Message(ctx, "second")
				if e != nil {
					t.Fatal(e)
				}
				if _, e = follow.Wait(ctx); !errors.Is(e, ErrConversationLost) {
					t.Fatal("lost conversation resumed", e)
				}
			}
		})
	}
}
func TestNativeInterruptUnsupportedProviders(t *testing.T) {
	t.Parallel()

	for _, p := range []Provider{Claude, Antigravity} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()

			r := fixtureRuntime(t, p, "GEMINI_API_KEY=test")
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			request := Request{AgentID: "a", Agent: AgentConfig{Provider: p, Billing: API}}
			if p == Claude {
				request.Agent.Billing = Subscription
			}
			cleanupFixtureAgent(t, r, "a")
			if err := r.Start(ctx, request); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Interrupt(ctx, InterruptRequest{AgentID: "a", TaskID: "task"}); !errors.Is(err, ErrUnsupportedFeature) {
				t.Fatal(err)
			}
			s, err := r.Capabilities("a")
			if err != nil || s.Lookup(FeatureInterrupt).Support != SupportUnsupported {
				t.Fatal(s, err)
			}
		})
	}
}

func TestNativeInterruptPartialUnknownAndHardCancellation(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"terminal-first", "hard-cancel"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			r, _, a, ctx := interruptNativeTeam(t, mode)
			defer runtime.KeepAlive(a)
			messageCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			task, err := a.Message(messageCtx, "first")
			if err != nil {
				t.Fatal(err)
			}
			r.mu.Lock()
			n := r.agents[a.c.id]
			r.mu.Unlock()
			waitNativeInterrupt(t, n, false)
			if mode == "terminal-first" {
				receipt, e := a.Interrupt(ctx)
				if e != nil || !receipt.Reusable {
					t.Fatal(receipt, e)
				}
			} else {
				cancel()
			}
			result, err := task.Wait(ctx)
			if !errors.Is(err, ErrInterrupted) || result.Cost.EstimatedUSD != nil || result.Cost.ReportedUSD != nil {
				t.Fatalf("missing interrupted usage was fabricated: %+v %v", result, err)
			}
			follow, e := a.Message(ctx, "second")
			if e != nil {
				t.Fatal(e)
			}
			_, e = follow.Wait(ctx)
			if mode == "hard-cancel" && !errors.Is(e, ErrConversationLost) {
				t.Fatal("hard cancellation resumed conversation", e)
			}
			if mode == "terminal-first" && e != nil {
				t.Fatal("confirmed interruption lost conversation", e)
			}
		})
	}
}

func TestNativeInterruptStaleControlCannotReachSuccessor(t *testing.T) {
	t.Parallel()

	r, _, a, ctx := interruptNativeTeam(t, "terminal-first")
	defer runtime.KeepAlive(a)
	task, err := a.Message(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	n := r.agents[a.c.id]
	r.mu.Unlock()
	scope := waitNativeInterrupt(t, n, false)
	stale := InterruptRequest{AgentID: a.c.id, TaskID: scope.request.TaskID}
	if _, err := a.Interrupt(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := task.Wait(ctx); !errors.Is(err, ErrInterrupted) {
		t.Fatal(err)
	}
	if _, err := r.Interrupt(ctx, stale); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	next, err := a.Message(ctx, "next")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := next.Wait(ctx); err != nil {
		t.Fatal("stale interruption damaged successor", err)
	}
}

func TestNativeInterruptTimeoutReleasesBlockedDelivery(t *testing.T) {
	t.Parallel()

	r := fixtureRuntime(t, Codex, "FIXTURE_INTERRUPT=1", "FIXTURE_INTERRUPT_MODE=terminal-first")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	request := Request{AgentID: "direct", TaskID: "target", Prompt: "first", Agent: AgentConfig{Provider: Codex, StreamOutput: true}}
	cleanupFixtureAgent(t, r, request.AgentID)
	if err := r.Start(ctx, request); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	run := make(chan error, 1)
	go func() {
		_, err := r.Run(ctx, request, func(e Event) {
			if e.Type == EventOutputDelta {
				close(entered)
				<-release
			}
		})
		run <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("delivery did not start")
	}
	control, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	receipt, err := r.Interrupt(control, InterruptRequest{AgentID: request.AgentID, TaskID: request.TaskID})
	if !errors.Is(err, ErrConversationLost) || !errors.Is(err, context.DeadlineExceeded) || receipt.Reusable {
		t.Fatal(receipt, err)
	}
	if err := collabReceive(t, run); err == nil {
		t.Fatal("blocked delivery reported success")
	}
	request.TaskID = "successor"
	if _, err := r.Run(ctx, request, nil); !errors.Is(err, ErrConversationLost) {
		t.Fatal("blocked delivery conversation resumed", err)
	}
}

func TestNativeInterruptCloseWins(t *testing.T) {
	t.Parallel()

	r, _, a, ctx := interruptNativeTeam(t, "")
	defer runtime.KeepAlive(a)
	task, err := a.Message(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	n := r.agents[a.c.id]
	r.mu.Unlock()
	waitNativeInterrupt(t, n, false)
	done := make(chan error, 1)
	go func() {
		receipt, e := a.Interrupt(ctx)
		if receipt.Reusable {
			e = errors.New("close allowed reuse")
		}
		done <- e
	}()
	waitNativeInterrupt(t, n, true)
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	if err := collabReceive(t, done); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err := collabReceive(t, closed); err != nil {
		t.Fatal(err)
	}
	if _, err := task.Wait(ctx); err == nil {
		t.Fatal("closed task succeeded")
	}
	if _, err := a.Message(ctx, "next"); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}
