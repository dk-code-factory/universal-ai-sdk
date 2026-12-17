package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// forkNativeFixture speaks only pinned model-free startup/fork plus minimal
// deterministic turns. Success and failure tests check that fork initialization
// adds no logged model turn.
func forkNativeFixture(p Provider, args []string) {
	decoder := json.NewDecoder(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	send := func(v any) {
		if encoder.Encode(v) != nil {
			os.Exit(2)
		}
	}
	arg := func(key string) string {
		for i, v := range args {
			if v == key && i+1 < len(args) {
				return args[i+1]
			}
		}
		return ""
	}
	log := func(value string) {
		if path := os.Getenv("FIXTURE_FORK_LOG"); path != "" {
			f, e := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
			if e != nil {
				os.Exit(3)
			}
			_, e = f.WriteString(value + "\n")
			_ = f.Close()
			if e != nil {
				os.Exit(3)
			}
		}
	}
	session := fmt.Sprintf("00000000-0000-4000-a000-%012d", os.Getpid())
	forked := arg("--resume") != ""
	if forked {
		if !contains(args, "--fork-session") || arg("--session-id") == "" || arg("--session-id") == arg("--resume") {
			os.Exit(4)
		}
		session = arg("--session-id")
	}
	mode := os.Getenv("FIXTURE_FORK_MODE")
	turns := 0
	for {
		var f map[string]json.RawMessage
		if decoder.Decode(&f) != nil {
			return
		}
		str := func(k string) string { var s string; _ = json.Unmarshal(f[k], &s); return s }
		method := str("method")
		params := object(f["params"])
		reply := func(v any) { send(map[string]any{"jsonrpc": "2.0", "id": f["id"], "result": v}) }
		isFork := method == "thread/fork" || (p == Claude && str("type") == "control_request" && forked)
		if os.Getenv("FIXTURE_FORK_START_HANG") == "1" && (method == "initialize" || (p == Claude && str("type") == "control_request")) {
			if ready := os.Getenv("FIXTURE_FORK_READY"); ready != "" {
				_ = os.WriteFile(ready, nil, 0600)
			}
			for {
				var unused any
				if decoder.Decode(&unused) != nil {
					return
				}
			}
		}
		if isFork {
			log("fork")
			if ready := os.Getenv("FIXTURE_FORK_READY"); ready != "" {
				_ = os.WriteFile(ready, nil, 0600)
			}
			if mode == "hang" {
				for {
					var unused any
					if decoder.Decode(&unused) != nil {
						return
					}
				}
			}
			if mode == "rpc_error" {
				if p == Codex {
					send(map[string]any{"jsonrpc": "2.0", "id": f["id"], "error": map[string]any{"code": -32603, "message": "secret-native-fork"}})
				} else {
					send(map[string]any{"type": "control_response", "response": map[string]any{"subtype": "error", "request_id": str("request_id"), "error": "secret-native-fork"}})
				}
				continue
			}
			if p == Codex {
				var source string
				_ = json.Unmarshal(params["threadId"], &source)
				if source == "" || string(params["excludeTurns"]) != "true" {
					os.Exit(5)
				}
				session = "fork-" + session
				if mode == "sameid" {
					session = source
				}
				if mode == "partial" {
					reply(map[string]any{"thread": map[string]any{}})
					continue
				}
				parent := source
				if mode == "malformed" {
					parent = "other-secret-id"
				}
				state := "idle"
				if mode == "nonidle" {
					state = "active"
				}
				reply(map[string]any{"thread": map[string]any{"id": session, "forkedFromId": parent, "status": map[string]any{"type": state}}, "model": "test"})
				continue
			}
		}
		if p == Claude {
			if str("type") == "control_request" {
				state := "idle"
				if forked && mode == "malformed" {
					state = ""
				}
				if forked && mode == "nonidle" {
					state = "running"
				}
				send(map[string]any{"type": "control_response", "response": map[string]any{"subtype": "success", "request_id": str("request_id"), "response": map[string]any{"session_state": state}}})
				continue
			}
			if str("type") != "user" {
				os.Exit(6)
			}
			log("turn")
			turns++
			send(map[string]any{"type": "system", "subtype": "init", "session_id": session})
			send(map[string]any{"type": "result", "subtype": "success", "is_error": false, "parent_tool_use_id": nil, "session_id": session, "result": "native answer", "total_cost_usd": float64(100 + turns), "modelUsage": map[string]any{"test": map[string]any{"inputTokens": 100 + turns*10, "outputTokens": 10 + turns, "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0, "webSearchRequests": 0}}})
			continue
		}
		switch method {
		case "initialize":
			reply(map[string]any{"userAgent": "codex_cli_rs/" + bindings()[Codex].Version + " test"})
		case "initialized":
		case "account/read":
			reply(map[string]any{"account": map[string]any{"type": "chatgpt"}})
		case "thread/start":
			log("start")
			reply(map[string]any{"thread": map[string]any{"id": session}, "model": "test"})
		case "turn/start":
			log("turn")
			turns++
			turn := fmt.Sprintf("turn-%d", turns)
			reply(map[string]any{"turn": map[string]any{"id": turn}})
			notify := func(method string, params map[string]any) {
				send(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
			}
			notify("item/completed", map[string]any{"threadId": session, "turnId": turn, "item": map[string]any{"id": fmt.Sprintf("answer-%d", turns), "type": "agentMessage", "phase": "final_answer", "text": "native answer"}})
			notify("thread/tokenUsage/updated", map[string]any{"threadId": session, "turnId": turn, "tokenUsage": map[string]any{"total": map[string]any{"inputTokens": 100 + turns*10, "cachedInputTokens": 0, "cacheWriteInputTokens": 0, "outputTokens": 10 + turns}}})
			notify("turn/completed", map[string]any{"threadId": session, "turn": map[string]any{"id": turn, "status": "completed"}})
		default:
			os.Exit(7)
		}
	}
}

func nativeForkTeam(t *testing.T, p Provider, mode string) (*Orchestrator, *Agent, *SDKRuntime, context.Context, string) {
	t.Helper()
	log := filepath.Join(t.TempDir(), "fork.log")
	ready := log + ".ready"
	b := fixtureRuntime(t, p, "FIXTURE_FORK=1", "FIXTURE_FORK_LOG="+log, "FIXTURE_FORK_READY="+ready, "FIXTURE_FORK_MODE="+mode)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	prices := testPrices()
	prices[Claude] = prices[Codex]
	o, e := New(Options{Backend: b, Concurrency: 1, Prices: prices, Agents: map[string]AgentConfig{"same": {Provider: p, Tools: []Tool{{Name: "plain", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { return "ok", nil }}}}}})
	if e != nil {
		cancel()
		t.Fatal(e)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan error, 1)
		go func() { done <- o.Close() }()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Error("native fork cleanup timed out")
		}
	})
	a, e := o.Start(ctx, "same")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { runtime.KeepAlive(a) })
	return o, a, b, ctx, log
}

func TestOfflineNativeForkPinnedSuccess(t *testing.T) {
	t.Parallel()

	for _, p := range []Provider{Codex, Claude} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()

			o, a, b, ctx, log := nativeForkTeam(t, p, "success")
			if p == Claude {
				if s, e := a.Capabilities(); e != nil || s.Lookup(FeatureFork).Availability != AvailabilityUnknown {
					t.Fatal(s, e)
				}
				if _, _, e := o.Fork(ctx, a, allowFork(a)); !errors.Is(e, ErrUnavailable) {
					t.Fatal(e)
				}
			}
			forkTurn(t, ctx, a)
			child, receipt, e := o.Fork(ctx, a, allowFork(a))
			if e != nil {
				t.Fatal(e)
			}
			defer runtime.KeepAlive(child)
			data, e := os.ReadFile(log)
			if e != nil {
				t.Fatal(e)
			}
			if strings.Count(string(data), "fork\n") != 1 || strings.Count(string(data), "turn\n") != 1 {
				t.Fatalf("fork replayed work: %s", data)
			}
			b.mu.Lock()
			parent := b.agents[a.Status().AgentID]
			nativeChild := b.agents[child.Status().AgentID]
			b.mu.Unlock()
			if parent.conversation == nativeChild.conversation || nativeChild.tools.url == parent.tools.url || nativeChild.tools.token == parent.tools.token {
				t.Fatal("native identity/endpoint ownership copied")
			}
			encoded, _ := json.Marshal(receipt)
			if strings.Contains(string(encoded), parent.conversation) || strings.Contains(string(encoded), nativeChild.conversation) {
				t.Fatal("native ID leaked")
			}
			first := forkTurn(t, ctx, child)
			if first.Cost.EstimatedUSD != nil || first.Cost.ReportedUSD != nil {
				t.Fatal("inherited spending charged")
			}
			second := forkTurn(t, ctx, child)
			if second.Cost.EstimatedUSD == nil {
				t.Fatal("child cumulative delta unavailable")
			}
			if e := child.Close(); e != nil {
				t.Fatal(e)
			}
			forkTurn(t, ctx, a)
			b.mu.Lock()
			remaining := len(b.agents)
			pending := len(b.initializing)
			b.mu.Unlock()
			if remaining != 1 || pending != 0 {
				t.Fatal("child resource ownership")
			}
		})
	}
}

func TestOfflineNativeForkFailureAndCancellation(t *testing.T) {
	t.Parallel()

	for _, p := range []Provider{Codex, Claude} {
		for _, mode := range []string{"malformed", "rpc_error", "hang", "partial", "sameid", "nonidle"} {
			if p == Claude && (mode == "partial" || mode == "sameid") {
				continue
			}
			t.Run(string(p)+"/"+mode, func(t *testing.T) {
				t.Parallel()

				o, a, b, ctx, log := nativeForkTeam(t, p, mode)
				forkTurn(t, ctx, a)
				forkCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				done := make(chan error, 1)
				go func() {
					child, receipt, e := o.Fork(forkCtx, a, allowFork(a))
					if e == nil || child != nil || receipt.State != ForkUncertain {
						done <- fmt.Errorf("invalid failed receipt: %+v %v", receipt, e)
						return
					}
					if mode != "hang" && mode != "rpc_error" && !errors.Is(e, ErrProtocolFailure) {
						done <- fmt.Errorf("protocol classification lost: %v", e)
						return
					}
					if p == Codex {
						diagnostic := map[string]string{"partial": "valid identifier", "sameid": "independent thread", "nonidle": "idle thread", "malformed": "requested parent"}[mode]
						if diagnostic != "" && !strings.Contains(e.Error(), diagnostic) {
							done <- fmt.Errorf("misleading fork diagnostic: %v", e)
							return
						}
					}
					if strings.Contains(e.Error(), "secret-native") || strings.Contains(e.Error(), "secret-id") {
						done <- fmt.Errorf("error leaked native payload")
						return
					}
					if mode == "hang" && !errors.Is(e, context.Canceled) {
						done <- fmt.Errorf("cancellation lost: %v", e)
						return
					}
					done <- nil
				}()
				if mode == "hang" {
					collabEventually(t, func() bool { _, e := os.Stat(log + ".ready"); return e == nil })
					cancel()
				}
				if e := collabReceive(t, done); e != nil {
					t.Fatal(e)
				}
				assertNativeForkTurns(t, log, 1)
				forkTurn(t, ctx, a)
				assertNativeForkTurns(t, log, 2)
				b.mu.Lock()
				remaining, pending := len(b.agents), len(b.initializing)
				b.mu.Unlock()
				if remaining != 1 || pending != 0 {
					t.Fatalf("partial child leaked: agents=%d pending=%d", remaining, pending)
				}
			})
		}
	}
}

func TestNativeForkRuntimePendingStartClose(t *testing.T) {
	t.Parallel()

	for _, p := range []Provider{Codex, Claude} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()

			ready := filepath.Join(t.TempDir(), "ready")
			b := fixtureRuntime(t, p, "FIXTURE_FORK=1", "FIXTURE_FORK_START_HANG=1", "FIXTURE_FORK_READY="+ready)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			t.Cleanup(func() {
				cancel()
				cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
				defer stop()
				_ = b.CloseAgent(cleanup, "pending")
			})
			started := make(chan error, 1)
			go func() { started <- b.Start(ctx, Request{AgentID: "pending", Agent: AgentConfig{Provider: p}}) }()
			collabEventually(t, func() bool { _, e := os.Stat(ready); return e == nil })
			if e := b.Start(ctx, Request{AgentID: "pending", Agent: AgentConfig{Provider: p}}); !errors.Is(e, ErrOwnershipConflict) {
				t.Fatal(e)
			}
			// Each close owns its phase budget; startup/authentication of the next
			// process must not consume the earlier close deadline.
			closeWithinPhase := func() {
				t.Helper()
				closeCtx, stop := context.WithTimeout(ctx, 2*time.Second)
				defer stop()
				if e := b.CloseAgent(closeCtx, "pending"); e != nil {
					t.Fatal(e)
				}
			}
			closeWithinPhase()
			if e := collabReceive(t, started); !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
			b.mu.Lock()
			left, pending := len(b.agents), len(b.initializing)
			b.mu.Unlock()
			if left != 0 || pending != 0 {
				t.Fatal("startup resources leaked")
			}
			// The rejected/closed startup does not retain the instance identity.
			b.Env = append(b.Env, "FIXTURE_FORK_START_HANG=0")
			if e := b.Start(ctx, Request{AgentID: "pending", Agent: AgentConfig{Provider: p}}); e != nil {
				t.Fatal(e)
			}
			closeWithinPhase()
		})
	}
}

func TestNativeForkRuntimePendingCloseLostRecovery(t *testing.T) {
	t.Parallel()

	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("expired=%v", expired), func(t *testing.T) {
			t.Parallel()

			b := fixtureRuntime(t, Codex, "FIXTURE_FORK=1")
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			startup, cancelStartup := context.WithCancel(ctx)
			pending := &nativeStartup{cancel: cancelStartup, done: make(chan struct{})}
			// A synthetic startup record controls cleanup without timing a native
			// process exit or adding a production hook. The real closer owns cancellation;
			// the startup record cannot quiesce until this cleanup barrier opens.
			b.initializing = map[string]*nativeStartup{"pending": pending}
			release, joined := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			go func() {
				defer close(joined)
				<-startup.Done()
				<-release
				b.mu.Lock()
				delete(b.initializing, "pending")
				close(pending.done)
				b.mu.Unlock()
			}()
			t.Cleanup(func() {
				cancel()
				cancelStartup()
				unblock()
				collabDone(t, joined)
				closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
				defer stop()
				if err := b.CloseAgent(closeCtx, "pending"); err != nil {
					t.Error("pending close cleanup", err)
				}
			})
			closeCtx, stop := context.WithCancel(ctx)
			want := error(context.Canceled)
			if expired {
				stop()
				closeCtx, stop = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				want = context.DeadlineExceeded
			} else {
				stop()
			}
			defer stop()
			snapshot, err := b.CloseAgentWithNativeChildren(closeCtx, "pending")
			if !errors.Is(err, want) || !snapshot.ObservationLost || snapshot.Availability != AvailabilityUnavailable || snapshot.Complete || !errors.Is(snapshot.Err, want) {
				t.Fatalf("pending close claimed quiescence: snapshot=%+v err=%v", snapshot, err)
			}
			collabDone(t, startup.Done())
			select {
			case <-pending.done:
				t.Fatal("pending initialization cleanup was not held")
			default:
			}
			request := Request{AgentID: "pending", Agent: AgentConfig{Provider: Codex}}
			if err := b.Start(ctx, request); !errors.Is(err, ErrOwnershipConflict) {
				t.Fatal("pending identity released before cleanup", err)
			}
			unblock()
			collabDone(t, joined)
			// After cleanup completes the actual native startup path can reuse ID.
			if err := b.Start(ctx, request); err != nil {
				t.Fatal("pending identity not reusable", err)
			}
			closeCtx, closeStop := context.WithTimeout(ctx, 3*time.Second)
			defer closeStop()
			if _, err := b.CloseAgentWithNativeChildren(closeCtx, "pending"); err != nil {
				t.Fatal(err)
			}
			b.mu.Lock()
			left, initializing := len(b.agents), len(b.initializing)
			b.mu.Unlock()
			if left != 0 || initializing != 0 {
				t.Fatal("startup ownership leaked", left, initializing)
			}
		})
	}
}

func TestNativeForkRuntimeIdentityAndBusyGuards(t *testing.T) {
	t.Parallel()

	o, a, b, ctx, log := nativeForkTeam(t, Codex, "success")
	_ = o
	id := a.Status().AgentID
	for _, tc := range []struct {
		name string
		r    NativeForkRequest
		kind error
	}{
		{"authorization", NativeForkRequest{SourceAgentID: id, AgentID: newID(), Agent: AgentConfig{Provider: Codex}}, ErrOwnershipConflict},
		{"same_instance", NativeForkRequest{SourceAgentID: id, AgentID: id, Agent: AgentConfig{Provider: Codex}, Authorized: true}, ErrOwnershipConflict},
		{"stale_source", NativeForkRequest{SourceAgentID: "stale", AgentID: newID(), Agent: AgentConfig{Provider: Codex}, Authorized: true}, ErrUnavailable},
		{"cross_provider", NativeForkRequest{SourceAgentID: id, AgentID: newID(), Agent: AgentConfig{Provider: Claude}, Authorized: true}, ErrUnsupportedFeature},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// These guards must finish before the parent closes their shared source agent.

			if _, e := b.ForkAgent(ctx, tc.r); !errors.Is(e, tc.kind) {
				t.Fatal(e)
			}
		})
	}
	b.mu.Lock()
	source := b.agents[id]
	b.mu.Unlock()
	func() {
		source.gate.Lock()
		defer source.gate.Unlock()
		if _, e := b.ForkAgent(ctx, NativeForkRequest{SourceAgentID: id, AgentID: newID(), Agent: AgentConfig{Provider: Codex}, Authorized: true}); !errors.Is(e, ErrAgentBusy) {
			t.Fatal(e)
		}
	}()
	if data, e := os.ReadFile(log); e != nil || strings.Contains(string(data), "fork\n") {
		t.Fatalf("guard invoked fork: %s %v", data, e)
	}
	if e := a.Close(); e != nil {
		t.Fatal(e)
	}
	if _, e := b.ForkAgent(ctx, NativeForkRequest{SourceAgentID: id, AgentID: newID(), Agent: AgentConfig{Provider: Codex}, Authorized: true}); !errors.Is(e, ErrUnavailable) {
		t.Fatal(e)
	}
}

func assertNativeForkTurns(t *testing.T, path string, expected int) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(data), "turn\n"); got != expected {
		t.Fatalf("fork initialization replayed model work: got %d turns, want %d", got, expected)
	}
}
