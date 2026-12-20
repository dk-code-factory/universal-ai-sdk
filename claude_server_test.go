package agents

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func fixtureClaudeService(t *testing.T, capacity int, extra ...string) (*SDKRuntime, *ClaudeService, string) {
	t.Helper()
	provider := fixtureRuntime(t, Claude, extra...)
	token := strings.Repeat("fixture-private-token-", 3)
	service, err := NewClaudeService(provider, token, capacity)
	if err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(service)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Close(ctx); err != nil {
			t.Error(err)
		}
		host.Close()
	})
	return &SDKRuntime{ClaudeServer: ClaudeServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: token}}, service, host.URL
}

func TestClaudeBridgeBorrowedContract(t *testing.T) {
	t.Parallel()
	runtime, service, base := fixtureClaudeService(t, 3)
	var calls, questions, approvals, output atomic.Int32
	config := AgentConfig{Provider: Claude, Model: "test", Instructions: "Native coding preset append", StreamOutput: true,
		Tools:   []Tool{{Name: "add", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "number"}, "b": map[string]any{"type": "number"}}, "required": []string{"a", "b"}, "additionalProperties": false}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) { calls.Add(1); return 42, ctx.Err() }}},
		OnInput: func(context.Context, string) (string, error) { return "Go", nil },
		OnQuestion: func(ctx context.Context, q QuestionRequest) (QuestionResponse, error) {
			questions.Add(1)
			return nativeQuestionAnswer(ctx, q)
		},
		OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) {
			approvals.Add(1)
			return AllowOnce, nil
		},
	}
	config.OutputSchema = map[string]any{"type": "object", "properties": map[string]any{"count": map[string]any{"type": "integer"}}, "required": []string{"count"}, "additionalProperties": false}
	team, err := New(Options{Backend: runtime, Prices: testPrices(), Agents: map[string]AgentConfig{"a": config}, OnEvent: func(e Event) {
		if e.Type == EventOutputDelta || e.Type == EventOutputMessage {
			output.Add(1)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	runtime.mu.Lock()
	na, nb := runtime.agents[a.c.id], runtime.agents[b.c.id]
	runtime.mu.Unlock()
	if na == nil || nb == nil || na.conn.ws == nil || nb.conn.ws == nil || na.conn.cmd != nil {
		t.Fatal("provider did not use independent network connections")
	}
	for _, item := range []struct{ prompt, want string }{{"tool", "42"}, {"input", "Go"}, {"questions-valid", "Questions accepted"}, {"approval", "allow"}, {"tool", "42"}} {
		h, err := a.Message(ctx, item.prompt)
		if err != nil {
			t.Fatal(err)
		}
		result, err := h.Wait(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(result.Text, item.want) {
			t.Fatalf("%s: %q", item.prompt, result.Text)
		}
		closeEnough(t, result.Cost.ReportedUSD, .01)
		if len(result.Structured) == 0 {
			t.Fatal("native structured output lost")
		}
	}
	if calls.Load() != 2 || questions.Load() != 1 || approvals.Load() != 1 {
		t.Fatal("callbacks not preserved", calls.Load(), questions.Load(), approvals.Load())
	}
	if output.Load() == 0 {
		t.Fatal("main-answer streaming lost")
	}
	h, err := b.Message(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if na.conversation == "" || na.conversation == nb.conversation {
		t.Fatal("fresh native conversations not isolated")
	}
	a.Close()
	b.Close()
	service.mu.Lock()
	remaining := len(service.sessions)
	service.mu.Unlock()
	if remaining != 0 {
		t.Fatal("closed clients retained processes", remaining)
	}
	req, _ := http.NewRequestWithContext(ctx, "GET", base+"/v1/ready", nil)
	req.Header.Set("Authorization", "Bearer "+runtime.ClaudeServer.BearerToken)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal("borrowed service was shut down", res.StatusCode)
	}
}

func TestClaudeBridgeStructuredAndLostNoReplay(t *testing.T) {
	t.Parallel()
	for _, prompt := range []string{"structured-invalid", "structured-missing", "crash", "malformed", "hang"} {
		t.Run(prompt, func(t *testing.T) {
			runtime, _, _ := fixtureClaudeService(t, 1)
			config := AgentConfig{Provider: Claude, Model: "test"}
			if strings.HasPrefix(prompt, "structured-") {
				config.OutputSchema = map[string]any{"type": "object", "properties": map[string]any{"count": map[string]any{"type": "integer"}}, "required": []string{"count"}, "additionalProperties": false}
			}
			team, err := New(Options{Backend: runtime, Agents: map[string]AgentConfig{"a": config}})
			if err != nil {
				t.Fatal(err)
			}
			defer team.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			work, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stop()
			h, err := a.Message(work, prompt)
			if err != nil {
				t.Fatal(err)
			}
			_, err = h.Wait(ctx)
			if err == nil {
				t.Fatal("missing native/local validation failure")
			}
			if strings.HasPrefix(prompt, "structured-") {
				h, err = a.Message(ctx, "valid")
				if err != nil {
					t.Fatal(err)
				}
				result, err := h.Wait(ctx)
				if err != nil || string(result.Structured) != "{\"count\":2}" {
					t.Fatal("completed conversation not reusable after local validation", result, err)
				}
			} else {
				h, err = a.Message(ctx, "must-not-replay")
				if err == nil {
					_, err = h.Wait(ctx)
				}
				if !errors.Is(err, ErrConversationLost) {
					t.Fatal("uncertain conversation reused", err)
				}
			}
		})
	}
}

func TestClaudeBridgeAuthenticationAdmissionAndShutdown(t *testing.T) {
	t.Parallel()
	runtime, service, base := fixtureClaudeService(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", base+"/v1/ready", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 401 {
		t.Fatal("readiness lacked authentication")
	}
	dialer := websocket.Dialer{HandshakeTimeout: time.Second, Subprotocols: []string{ClaudeBridgeProtocol}}
	ws, response, err := dialer.DialContext(ctx, runtime.ClaudeServer.Endpoint, nil)
	if ws != nil {
		ws.Close()
	}
	if response != nil {
		response.Body.Close()
	}
	if err == nil || response == nil || response.StatusCode != 401 {
		t.Fatal("upgrade lacked authentication", err)
	}
	request := Request{AgentID: "first", Agent: AgentConfig{Provider: Claude, Model: "test"}}
	if err := runtime.Start(ctx, request); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := runtime.CloseAgent(cleanup, request.AgentID); err != nil {
			t.Error(err)
		}
	})
	if err := runtime.Start(ctx, Request{AgentID: "second", Agent: request.Agent}); err == nil {
		t.Fatal("capacity exceeded")
	}
	if err := service.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.Run(ctx, Request{AgentID: request.AgentID, Prompt: "after shutdown"}, nil); err == nil {
		t.Fatal("shutdown conversation survived")
	}
	if err := runtime.Start(ctx, Request{AgentID: "third", Agent: request.Agent}); err == nil {
		t.Fatal("closed service admitted conversation")
	}
}

func TestClaudeBridgeConfiguration(t *testing.T) {
	t.Parallel()
	token := strings.Repeat("t", 32)
	for _, server := range []ClaudeServer{{BearerToken: token}, {Endpoint: "ws://localhost:3/v1/conversations", BearerToken: token}, {Endpoint: "ws://192.0.2.1/v1/conversations", BearerToken: token}, {Endpoint: "wss://example.com/other", BearerToken: token}, {Endpoint: "wss://example.com/v1/conversations?token=x", BearerToken: token}, {Endpoint: "ws://127.0.0.1/v1/conversations", BearerToken: "short"}} {
		if validateClaudeServer(server) == nil {
			t.Fatal("accepted invalid endpoint", server.Endpoint)
		}
	}
	if validateClaudeServer(ClaudeServer{Endpoint: "wss://example.com/v1/conversations", BearerToken: token}) != nil {
		t.Fatal("rejected TLS endpoint")
	}
}

func TestClaudeBridgeBorrowedNativeFork(t *testing.T) {
	t.Parallel()
	runtime, _, _ := fixtureClaudeService(t, 3, "FIXTURE_FORK=1")
	prices := testPrices()
	prices[Claude] = prices[Codex]
	team, err := New(Options{Backend: runtime, Prices: prices, Agents: map[string]AgentConfig{"a": {Provider: Claude, Model: "test"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	parent, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	forkTurn(t, ctx, parent)
	child, receipt, err := team.Fork(ctx, parent, allowFork(parent))
	if err != nil || receipt.State != ForkCreated {
		t.Fatal("borrowed native fork failed", receipt, err)
	}
	defer child.Close()
	first := forkTurn(t, ctx, child)
	if first.Cost.ReportedUSD != nil || first.Cost.EstimatedUSD != nil {
		t.Fatal("inherited native usage charged")
	}
	second := forkTurn(t, ctx, child)
	if second.Cost.EstimatedUSD == nil {
		t.Fatal("child cumulative delta lost")
	}
	if err := child.Close(); err != nil {
		t.Fatal(err)
	}
	forkTurn(t, ctx, parent)
}

func TestClaudeBridgeServerOwnsAuthentication(t *testing.T) {
	t.Parallel()
	runtime, _, _ := fixtureClaudeService(t, 1, "FIXTURE_AUTH=logged_out")
	// Neither client-side ambient auth nor a local runtime may replace the
	// independent server's native authentication decision.
	runtime.Env = []string{"CLAUDE_CODE_OAUTH_TOKEN=client-only-token"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := runtime.Start(ctx, Request{AgentID: "auth", Agent: AgentConfig{Provider: Claude}})
	if !errors.Is(err, ErrAuthenticationRequired) || strings.Contains(err.Error(), "client-only-token") {
		t.Fatal("server authentication classification or credential ownership lost", err)
	}
}

func TestClaudeBridgeShutdownCancelsPendingNativeProbe(t *testing.T) {
	t.Parallel()
	marker := filepath.Join(t.TempDir(), "auth-ready")
	runtime, service, _ := fixtureClaudeService(t, 1, "FIXTURE_AUTH=status_hang", "FIXTURE_AUTH_READY="+marker)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		finished <- runtime.Start(ctx, Request{AgentID: "pending", Agent: AgentConfig{Provider: Claude}})
	}()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("native authentication probe did not start", ctx.Err())
		case <-tick.C:
		}
	}
	if err := service.Close(ctx); err != nil {
		t.Fatal("shutdown did not cancel native startup", err)
	}
	select {
	case err := <-finished:
		if err == nil {
			t.Fatal("shutdown published pending agent")
		}
	case <-ctx.Done():
		t.Fatal("client startup did not finish", ctx.Err())
	}
}

func TestClaudeBridgeUnconfirmedShutdownIsFailure(t *testing.T) {
	t.Parallel()
	provider := fixtureRuntime(t, Claude)
	token := strings.Repeat("t", 32)
	service, err := NewClaudeService(provider, token, 1)
	if err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			http.Error(w, "uncertain", http.StatusServiceUnavailable)
			return
		}
		service.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Close(ctx); err != nil {
			t.Error(err)
		}
		host.Close()
	})
	runtime := &SDKRuntime{ClaudeServer: ClaudeServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: token}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := runtime.Start(ctx, Request{AgentID: "unconfirmed", Agent: AgentConfig{Provider: Claude}}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := runtime.CloseAgentWithNativeChildren(ctx, "unconfirmed")
	if !errors.Is(err, ErrConversationLost) || !snapshot.ObservationLost || snapshot.Err == nil {
		t.Fatal("missing process shutdown acknowledgement became settlement", snapshot, err)
	}
}

func TestClaudeBridgeAdmittedContentSurvivesJSONExpansion(t *testing.T) {
	t.Parallel()

	for _, borrowed := range []bool{false, true} {
		t.Run(map[bool]string{false: "owned", true: "borrowed"}[borrowed], func(t *testing.T) {
			var runtime *SDKRuntime
			if borrowed {
				runtime, _, _ = fixtureClaudeService(t, 1, "FIXTURE_CLAUDE_LARGE_INPUT=1")
			} else {
				runtime = fixtureRuntime(t, Claude, "FIXTURE_CLAUDE_LARGE_INPUT=1")
			}
			// The native event bound must never become a client input bound.
			runtime.MaxEventBytes = 512
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			request := Request{AgentID: "large", Agent: AgentConfig{Provider: Claude}, Content: []ContentBlock{{Type: ContentText, Text: strings.Repeat("<", 3<<20)}}}
			encoded, err := json.Marshal(request.Content)
			if err != nil {
				t.Fatal(err)
			}
			if len(encoded) <= 16<<20 {
				t.Fatal("fixture did not exceed old wire cap")
			}
			if err := runtime.Start(ctx, request); err != nil {
				t.Fatal(err)
			}
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				if err := runtime.CloseAgent(cleanup, request.AgentID); err != nil {
					t.Error(err)
				}
			}()
			result, err := runtime.Run(ctx, request, nil)
			if err != nil || result.Text != "large input accepted" {
				t.Fatal("admitted content lost to JSON expansion", result.Text, err)
			}
		})
	}
}

func TestClaudeBridgeStalledDeletionHonorsCloseDeadline(t *testing.T) {
	t.Parallel()
	provider := fixtureRuntime(t, Claude)
	token := strings.Repeat("t", 32)
	service, err := NewClaudeService(provider, token, 1)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	returned := make(chan struct{})
	var closingConnection *connection
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
			}
			http.Error(w, "uncertain", 503)
			return
		}
		service.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		unblock()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Close(ctx); err != nil {
			t.Error(err)
		}
		host.Close()
		if closingConnection != nil {
			select {
			case <-closingConnection.closeDone:
			case <-ctx.Done():
				t.Error("connection cleanup timed out")
			}
			select {
			case <-returned:
			case <-ctx.Done():
				t.Error("close caller cleanup timed out")
			}
		}
	})
	runtime := &SDKRuntime{ClaudeServer: ClaudeServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: token}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := runtime.Start(ctx, Request{AgentID: "stalled", Agent: AgentConfig{Provider: Claude}}); err != nil {
		t.Fatal(err)
	}
	runtime.mu.Lock()
	native := runtime.agents["stalled"]
	runtime.mu.Unlock()
	closingConnection = native.conn
	finished := make(chan struct {
		snapshot NativeChildSnapshot
		err      error
	}, 1)
	closing, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	go func() {
		defer close(returned)
		s, e := runtime.CloseAgentWithNativeChildren(closing, "stalled")
		finished <- struct {
			snapshot NativeChildSnapshot
			err      error
		}{s, e}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("DELETE was not stimulated", ctx.Err())
	}
	// Observe native cleanup while DELETE is still unanswered and the close
	// context is still live. A later context cancellation cannot satisfy this.
	physical := time.NewTimer(time.Second)
	defer physical.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		service.mu.Lock()
		remaining := len(service.sessions)
		service.mu.Unlock()
		if remaining == 0 {
			break
		}
		select {
		case <-physical.C:
			unblock()
			t.Fatal("socket remained live while DELETE stalled")
		case <-tick.C:
		}
	}
	if closing.Err() != nil {
		t.Fatal("physical close was observed only after caller cancellation")
	}
	select {
	case <-returned:
		t.Fatal("close settled without an acknowledgement")
	default:
	}
	select {
	case result := <-finished:
		if !errors.Is(result.err, context.DeadlineExceeded) || !result.snapshot.ObservationLost {
			t.Fatal("unconfirmed close became settlement", result)
		}
	case <-time.After(3 * time.Second):
		unblock()
		t.Fatal("caller deadline did not bound network shutdown")
	}
	unblock()
	select {
	case <-native.conn.closeDone:
	case <-ctx.Done():
		t.Fatal("background close did not drain", ctx.Err())
	}
}

func TestClaudeBridgeTaskCancellationWithStalledDeletion(t *testing.T) {
	t.Parallel()
	runtime, service, _ := fixtureClaudeService(t, 1)
	release := make(chan struct{})
	entered, requestCancelled := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
				close(requestCancelled)
			}
			http.Error(w, "uncertain", http.StatusServiceUnavailable)
			return
		}
		service.ServeHTTP(w, r)
	}))
	runtime.ClaudeServer.Endpoint = "ws" + strings.TrimPrefix(proxy.URL, "http") + "/v1/conversations"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request := Request{AgentID: "cancel-stalled", Agent: AgentConfig{Provider: Claude}, Prompt: "hang"}
	if err := runtime.Start(ctx, request); err != nil {
		unblock()
		proxy.Close()
		t.Fatal(err)
	}
	runtime.mu.Lock()
	native := runtime.agents[request.AgentID]
	runtime.mu.Unlock()
	// Force the reachable interleaving where the close goroutine dispatches
	// DELETE before the caller cancels its acknowledgement. Without this
	// barrier the test could pass by canceling before any request was sent.
	cancelClose := native.conn.cancelClose
	native.conn.cancelClose = func() {
		select {
		case <-entered:
		case <-ctx.Done():
		}
		cancelClose()
	}
	work, stop := context.WithCancel(ctx)
	finished := make(chan error, 1)
	returned := make(chan struct{})
	t.Cleanup(func() {
		stop()
		unblock()
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		_ = runtime.CloseAgent(cleanup, request.AgentID)
		proxy.Close()
		select {
		case <-native.conn.closeDone:
		case <-cleanup.Done():
			t.Error("cancelled connection cleanup did not drain")
		}
		select {
		case <-returned:
		case <-cleanup.Done():
			t.Error("cancelled run cleanup did not drain")
		}
	})
	go func() { defer close(returned); _, err := runtime.Run(work, request, nil); finished <- err }()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		service.mu.Lock()
		started := false
		for _, session := range service.sessions {
			started = started || session.conversation != ""
		}
		service.mu.Unlock()
		if started {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("native turn did not start")
		case <-tick.C:
		}
	}
	stop()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("task cancellation did not stimulate an in-flight DELETE")
	}
	select {
	case <-requestCancelled:
	case <-time.After(time.Second):
		t.Fatal("task cancellation did not cancel the unanswered DELETE")
	}
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("cancelled turn result lost", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation waited for stalled DELETE")
	}
	for {
		service.mu.Lock()
		remaining := len(service.sessions)
		service.mu.Unlock()
		if remaining == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("cancelled native process remained live")
		case <-tick.C:
		}
	}
}

func TestClaudeBridgeCancelledStartup(t *testing.T) {
	t.Parallel()

	for _, phase := range []string{"upgrade", "readiness"} {
		t.Run(phase, func(t *testing.T) {
			entered, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if phase == "readiness" {
					upgrader := websocket.Upgrader{Subprotocols: []string{ClaudeBridgeProtocol}}
					ws, err := upgrader.Upgrade(w, r, nil)
					if err != nil {
						return
					}
					defer ws.Close()
					_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
					// Signal only after receiving the startup envelope, while
					// withholding readiness from the client.
					if _, _, err := ws.ReadMessage(); err != nil {
						return
					}
					close(entered)
					for {
						if _, _, err := ws.ReadMessage(); err != nil {
							return
						}
					}
				}
				close(entered)
				select {
				case <-release:
				case <-r.Context().Done():
				}
				http.Error(w, "not ready", 503)
			}))
			runtime := &SDKRuntime{ClaudeServer: ClaudeServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: strings.Repeat("t", 32)}}
			ctx, cancel := context.WithCancel(context.Background())
			finished := make(chan error, 1)
			t.Cleanup(func() {
				cancel()
				unblock()
				host.Close()
				select {
				case <-returned:
				case <-time.After(5 * time.Second):
					t.Error("startup cleanup did not drain")
				}
			})
			go func() {
				defer close(returned)
				finished <- runtime.Start(ctx, Request{AgentID: "handshake", Agent: AgentConfig{Provider: Claude}})
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("upgrade request did not arrive")
			}
			cancel()
			select {
			case err := <-finished:
				if !errors.Is(err, context.Canceled) {
					t.Fatal("cancelled startup lost caller category", err)
				}
			case <-time.After(time.Second):
				t.Fatal("cancelled startup waited for handshake timeout")
			}
		})
	}
}

func TestClaudeBridgeCancellationDuringNativeInitialize(t *testing.T) {
	t.Parallel()

	marker := filepath.Join(t.TempDir(), "initialize-ready")
	runtime, service, _ := fixtureClaudeService(t, 1, "FIXTURE_FORK=1", "FIXTURE_FORK_START_HANG=1", "FIXTURE_FORK_READY="+marker)
	release, returned := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			http.Error(w, "uncertain", 503)
			return
		}
		service.ServeHTTP(w, r)
	}))
	runtime.ClaudeServer.Endpoint = "ws" + strings.TrimPrefix(proxy.URL, "http") + "/v1/conversations"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	startup, stop := context.WithCancel(ctx)
	finished := make(chan error, 1)
	t.Cleanup(func() {
		stop()
		unblock()
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		_ = runtime.CloseAgent(cleanup, "initialize-stalled")
		proxy.Close()
		select {
		case <-returned:
		case <-cleanup.Done():
			t.Error("native initialize startup did not drain")
		}
	})
	go func() {
		defer close(returned)
		finished <- runtime.Start(startup, Request{AgentID: "initialize-stalled", Agent: AgentConfig{Provider: Claude}})
	}()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("native initialize did not start")
		case <-tick.C:
		}
	}
	stop()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("cancelled native initialize lost category", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled native initialize waited for DELETE")
	}
	for {
		service.mu.Lock()
		remaining := len(service.sessions)
		service.mu.Unlock()
		if remaining == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("cancelled startup process stayed live")
		case <-tick.C:
		}
	}
}

// Signal the actual service-side pipe write, rather than just client delivery.
type claudeBridgeObservedInput struct {
	io.WriteCloser
	entered, returned chan struct{}
}

func (w *claudeBridgeObservedInput) Write(data []byte) (int, error) {
	if len(data) <= 1<<20 {
		return w.WriteCloser.Write(data)
	}
	close(w.entered)
	defer close(w.returned)
	return w.WriteCloser.Write(data)
}

func TestClaudeBridgeCancellationUnblocksNativeInput(t *testing.T) {
	t.Parallel()

	for _, overflow := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancellation", true: "backlog-overflow"}[overflow], func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "stdin-stopped")
			provider := fixtureRuntime(t, Claude, "FIXTURE_CLAUDE_BLOCK_STDIN="+marker)
			token := strings.Repeat("t", 32)
			service, err := NewClaudeService(provider, token, 1)
			if err != nil {
				t.Fatal(err)
			}
			entered, writeReturned := make(chan struct{}), make(chan struct{})
			launched := make(chan *connection, 1)
			service.launch = func(ctx context.Context, start claudeBridgeStart) (*connection, error) {
				process, err := service.launchNative(ctx, start)
				if err == nil {
					process.stdin = &claudeBridgeObservedInput{WriteCloser: process.stdin, entered: entered, returned: writeReturned}
					launched <- process
				}
				return process, err
			}
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "DELETE" {
					// Never let DELETE reach session.stop: socket observation must own cleanup.
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
					return
				}
				service.ServeHTTP(w, r)
			}))
			runtime := &SDKRuntime{ClaudeServer: ClaudeServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: token}}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			work, stop := context.WithCancel(ctx)
			finished, returned := make(chan error, 1), make(chan struct{})
			var client *connection
			running := false
			t.Cleanup(func() {
				stop()
				cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
				defer done()
				// Explicit service stop also bounds cleanup when the regression fails.
				if err := service.Close(cleanup); err != nil {
					t.Error(err)
				}
				_ = runtime.CloseAgent(cleanup, "blocked-input")
				host.Close()
				if running {
					select {
					case <-returned:
					case <-cleanup.Done():
						t.Error("blocked input run cleanup did not drain")
					}
				}
				if client != nil {
					select {
					case <-client.closeDone:
					case <-cleanup.Done():
						t.Error("blocked input connection cleanup did not drain")
					}
				}
			})
			request := Request{AgentID: "blocked-input", Agent: AgentConfig{Provider: Claude}, Prompt: strings.Repeat("x", 3<<20)}
			if err := runtime.Start(ctx, request); err != nil {
				t.Fatal(err)
			}
			runtime.mu.Lock()
			client = runtime.agents[request.AgentID].conn
			runtime.mu.Unlock()
			var process *connection
			select {
			case process = <-launched:
			case <-ctx.Done():
				t.Fatal("service did not launch native process")
			}
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for {
				if _, err := os.Stat(marker); err == nil {
					break
				}
				select {
				case <-tick.C:
				case <-ctx.Done():
					t.Fatal("native fixture did not stop consuming stdin")
				}
			}
			running = true
			go func() { defer close(returned); _, err := runtime.Run(work, request, nil); finished <- err }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("large message did not reach native stdin write")
			}
			select {
			case <-writeReturned:
				t.Fatal("pipe-filling write unexpectedly completed before cancellation")
			default:
			}
			service.mu.Lock()
			var sessionDone <-chan struct{}
			for _, session := range service.sessions {
				sessionDone = session.done
			}
			service.mu.Unlock()
			if sessionDone == nil {
				t.Fatal("native conversation vanished before cancellation")
			}
			if overflow {
				// With the native writer blocked, the 257th queued frame must fail the
				// bounded backlog rather than blocking the independent socket reader.
				for i := 0; i < 257; i++ {
					if err := client.send(map[string]any{"type": "control_response", "response": map[string]any{"request_id": i}}); err != nil {
						break
					}
				}
			} else {
				stop()
			}
			select {
			case err := <-finished:
				want := error(context.Canceled)
				if overflow {
					want = ErrConversationLost
				}
				if !errors.Is(err, want) {
					t.Fatal("blocked input failure lost expected category", err, want)
				}
			case <-time.After(time.Second):
				t.Fatal("blocked input failure did not return")
			}
			select {
			case <-sessionDone:
			case <-time.After(2 * time.Second):
				t.Fatal("socket disconnect did not join blocked native input without DELETE")
			}
			select {
			case <-process.exited:
			default:
				t.Fatal("service released admission before native process exit")
			}
			select {
			case <-writeReturned:
			default:
				t.Fatal("service released admission before native writer joined")
			}
			service.mu.Lock()
			remaining := len(service.sessions)
			service.mu.Unlock()
			if remaining != 0 {
				t.Fatal("cancelled blocked input retained admission", remaining)
			}
			if _, err := runtime.Run(ctx, request, nil); !errors.Is(err, ErrConversationLost) {
				t.Fatal("cancelled conversation allowed replay", err)
			}
		})
	}
}
