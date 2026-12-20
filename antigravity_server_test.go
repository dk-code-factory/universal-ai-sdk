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

func fixtureAntigravityService(t *testing.T, capacity int, extra ...string) (*SDKRuntime, *AntigravityService, string) {
	t.Helper()
	provider := fixtureRuntime(t, Antigravity, append([]string{"GEMINI_API_KEY=server-only"}, extra...)...)
	token := strings.Repeat("fixture-private-token-", 3)
	service, err := NewAntigravityService(provider, token, capacity)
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
	return &SDKRuntime{AntigravityServer: AntigravityServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: token}}, service, host.URL
}

func TestAntigravityBridgeBorrowedContract(t *testing.T) {
	t.Parallel()
	runtime, service, base := fixtureAntigravityService(t, 3)
	var calls, questions, approvals, output atomic.Int32
	config := AgentConfig{Provider: Antigravity, Billing: API, Model: "test", Instructions: "Native coding preset append", StreamOutput: true,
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
	for _, item := range []struct{ prompt, want string }{{"tool", "42"}, {"input", "Go"}, {"mcp-question", "rust"}, {"approval", "yes"}, {"tool", "42"}} {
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
		closeEnough(t, result.Cost.ReportedUSD, .02)
		if result.Cost.EstimatedUSD != nil {
			t.Fatal("context occupancy billed")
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
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	h, err = b.Message(ctx, "survives-other-close")
	if err != nil {
		t.Fatal(err)
	}
	if result, err := h.Wait(ctx); err != nil || result.Text != "survives-other-close" {
		t.Fatal("sibling was terminated", result.Text, err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	service.mu.Lock()
	remaining := len(service.sessions)
	service.mu.Unlock()
	if remaining != 0 {
		t.Fatal("closed clients retained processes", remaining)
	}
	req, _ := http.NewRequestWithContext(ctx, "GET", base+"/v1/ready", nil)
	req.Header.Set("Authorization", "Bearer "+runtime.AntigravityServer.BearerToken)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal("borrowed service was shut down", res.StatusCode)
	}
}

func TestAntigravityBridgeAuthenticationAdmissionAndShutdown(t *testing.T) {
	t.Parallel()
	runtime, service, base := fixtureAntigravityService(t, 1)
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
	dialer := websocket.Dialer{HandshakeTimeout: time.Second, Subprotocols: []string{AntigravityBridgeProtocol}}
	ws, response, err := dialer.DialContext(ctx, runtime.AntigravityServer.Endpoint, nil)
	if ws != nil {
		ws.Close()
	}
	if response != nil {
		response.Body.Close()
	}
	if err == nil || response == nil || response.StatusCode != 401 {
		t.Fatal("upgrade lacked authentication", err)
	}
	request := Request{AgentID: "first", Agent: AgentConfig{Provider: Antigravity, Billing: API, Model: "test"}}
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

func TestAntigravityBridgeConfiguration(t *testing.T) {
	t.Parallel()
	token := strings.Repeat("t", 32)
	for _, server := range []AntigravityServer{{BearerToken: token}, {Endpoint: "ws://localhost:3/v1/conversations", BearerToken: token}, {Endpoint: "ws://192.0.2.1/v1/conversations", BearerToken: token}, {Endpoint: "wss://example.com/other", BearerToken: token}, {Endpoint: "wss://example.com/v1/conversations?token=x", BearerToken: token}, {Endpoint: "ws://127.0.0.1/v1/conversations", BearerToken: "short"}} {
		if validateAntigravityServer(server) == nil {
			t.Fatal("accepted invalid endpoint", server.Endpoint)
		}
	}
	if validateAntigravityServer(AntigravityServer{Endpoint: "wss://example.com/v1/conversations", BearerToken: token}) != nil {
		t.Fatal("rejected TLS endpoint")
	}
}

func TestAntigravityBridgeUnconfirmedShutdownIsFailure(t *testing.T) {
	t.Parallel()
	provider := fixtureRuntime(t, Antigravity, "GEMINI_API_KEY=server-only")
	token := strings.Repeat("t", 32)
	service, err := NewAntigravityService(provider, token, 1)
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
	runtime := &SDKRuntime{AntigravityServer: AntigravityServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: token}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := runtime.Start(ctx, Request{AgentID: "unconfirmed", Agent: AgentConfig{Provider: Antigravity, Billing: API}}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := runtime.CloseAgentWithNativeChildren(ctx, "unconfirmed")
	if !errors.Is(err, ErrConversationLost) || !snapshot.ObservationLost || snapshot.Err == nil {
		t.Fatal("missing process shutdown acknowledgement became settlement", snapshot, err)
	}
}

func TestAntigravityBridgeAdmittedContentSurvivesJSONExpansion(t *testing.T) {
	t.Parallel()

	for _, borrowed := range []bool{false, true} {
		t.Run(map[bool]string{false: "owned", true: "borrowed"}[borrowed], func(t *testing.T) {
			var runtime *SDKRuntime
			if borrowed {
				runtime, _, _ = fixtureAntigravityService(t, 1, "FIXTURE_ACP_LARGE_INPUT=1")
			} else {
				runtime = fixtureRuntime(t, Antigravity, "GEMINI_API_KEY=server-only", "FIXTURE_ACP_LARGE_INPUT=1")
			}
			// The native event bound must never become a client input bound.
			runtime.MaxEventBytes = 1024
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			request := Request{AgentID: "large", Agent: AgentConfig{Provider: Antigravity, Billing: API}, Content: []ContentBlock{{Type: ContentText, Text: strings.Repeat("<", 3<<20)}}}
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

func TestAntigravityBridgeStalledDeletionHonorsCloseDeadline(t *testing.T) {
	t.Parallel()
	provider := fixtureRuntime(t, Antigravity, "GEMINI_API_KEY=server-only")
	token := strings.Repeat("t", 32)
	service, err := NewAntigravityService(provider, token, 1)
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
	runtime := &SDKRuntime{AntigravityServer: AntigravityServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: token}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := runtime.Start(ctx, Request{AgentID: "stalled", Agent: AgentConfig{Provider: Antigravity, Billing: API}}); err != nil {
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

func TestAntigravityBridgeTaskCancellationWithStalledDeletion(t *testing.T) {
	t.Parallel()
	marker := filepath.Join(t.TempDir(), "prompt-started")
	runtime, service, _ := fixtureAntigravityService(t, 1, "FIXTURE_ACP_PROMPT_READY="+marker)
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
	runtime.AntigravityServer.Endpoint = "ws" + strings.TrimPrefix(proxy.URL, "http") + "/v1/conversations"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request := Request{AgentID: "cancel-stalled", Agent: AgentConfig{Provider: Antigravity, Billing: API}, Prompt: "hang"}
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
		if _, err := os.Stat(marker); err == nil {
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

func TestAntigravityBridgeCancelledStartup(t *testing.T) {
	t.Parallel()

	for _, phase := range []string{"upgrade", "readiness"} {
		t.Run(phase, func(t *testing.T) {
			entered, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if phase == "readiness" {
					upgrader := websocket.Upgrader{Subprotocols: []string{AntigravityBridgeProtocol}}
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
			runtime := &SDKRuntime{AntigravityServer: AntigravityServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: strings.Repeat("t", 32)}}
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
				finished <- runtime.Start(ctx, Request{AgentID: "handshake", Agent: AgentConfig{Provider: Antigravity, Billing: API}})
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

func TestAntigravityBridgeCancellationDuringNativeInitialize(t *testing.T) {
	t.Parallel()

	marker := filepath.Join(t.TempDir(), "initialize-ready")
	runtime, service, _ := fixtureAntigravityService(t, 1, "FIXTURE_ACP_INIT_HANG="+marker)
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
	runtime.AntigravityServer.Endpoint = "ws" + strings.TrimPrefix(proxy.URL, "http") + "/v1/conversations"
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
		finished <- runtime.Start(startup, Request{AgentID: "initialize-stalled", Agent: AgentConfig{Provider: Antigravity, Billing: API}})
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
type antigravityBridgeObservedInput struct {
	io.WriteCloser
	entered, returned chan struct{}
}

func (w *antigravityBridgeObservedInput) Write(data []byte) (int, error) {
	if len(data) <= 1<<20 {
		return w.WriteCloser.Write(data)
	}
	close(w.entered)
	defer close(w.returned)
	return w.WriteCloser.Write(data)
}

func TestAntigravityBridgeCancellationUnblocksNativeInput(t *testing.T) {
	t.Parallel()

	for _, overflow := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancellation", true: "backlog-overflow"}[overflow], func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "stdin-stopped")
			provider := fixtureRuntime(t, Antigravity, "GEMINI_API_KEY=server-only", "FIXTURE_ACP_BLOCK_STDIN="+marker)
			token := strings.Repeat("t", 32)
			service, err := NewAntigravityService(provider, token, 1)
			if err != nil {
				t.Fatal(err)
			}
			entered, writeReturned := make(chan struct{}), make(chan struct{})
			launched := make(chan *connection, 1)
			service.launch = func(ctx context.Context, start antigravityBridgeStart) (*connection, error) {
				process, err := service.launchNative(ctx, start)
				if err == nil {
					process.stdin = &antigravityBridgeObservedInput{WriteCloser: process.stdin, entered: entered, returned: writeReturned}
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
			runtime := &SDKRuntime{AntigravityServer: AntigravityServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: token}}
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
			request := Request{AgentID: "blocked-input", Agent: AgentConfig{Provider: Antigravity, Billing: API, Model: "test"}, Prompt: strings.Repeat("x", 3<<20)}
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

func TestAntigravityBridgeServerOwnsAuthentication(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"gemini-api-key", "agent-platform", "missing"} {
		t.Run(method, func(t *testing.T) {
			env := []string{"FIXTURE_ACP_AUTH_METHOD=" + method}
			if method == "agent-platform" {
				env = append(env, "GEMINI_API_KEY=", "GOOGLE_APPLICATION_CREDENTIALS=fixture-server-credential-file")
			}
			if method == "missing" {
				env = append(env, "GEMINI_API_KEY=")
			}
			runtime, _, _ := fixtureAntigravityService(t, 1, env...)
			runtime.Env = []string{"GEMINI_API_KEY=client-only-secret", "GOOGLE_APPLICATION_CREDENTIALS=client-only-file"}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := runtime.Start(ctx, Request{AgentID: "auth", Agent: AgentConfig{Provider: Antigravity, Billing: API}})
			if method == "missing" {
				if !errors.Is(err, ErrAuthenticationRequired) || strings.Contains(err.Error(), "client-only") {
					t.Fatal("client credentials replaced server authentication", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				defer runtime.CloseAgent(ctx, "auth")
				if runtime.agents["auth"].antigravityAuthMethod != method {
					t.Fatal("wrong server-selected authentication")
				}
			}
		})
	}
}

func TestAntigravityBridgeCancellationDuringNativeVerification(t *testing.T) {
	t.Parallel()
	marker := filepath.Join(t.TempDir(), "version-started")
	runtime, service, _ := fixtureAntigravityService(t, 1, "FIXTURE_VERSION_HANG="+marker)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	startup, stop := context.WithCancel(ctx)
	defer stop()
	finished := make(chan error, 1)
	go func() {
		finished <- runtime.Start(startup, Request{AgentID: "pending", Agent: AgentConfig{Provider: Antigravity, Billing: API}})
	}()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("native version probe did not start")
		}
	}
	stop()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled native verification waited")
	}
	for {
		service.mu.Lock()
		remaining := len(service.sessions)
		service.mu.Unlock()
		if remaining == 0 {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("disconnected native verification retained admission")
		}
	}
}

func TestAntigravityBridgeLostNoReplay(t *testing.T) {
	t.Parallel()
	for _, prompt := range []string{"crash", "malformed", "hang", "native-error"} {
		t.Run(prompt, func(t *testing.T) {
			runtime, service, _ := fixtureAntigravityService(t, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			req := Request{AgentID: "loss", Agent: AgentConfig{Provider: Antigravity, Billing: API}, Prompt: prompt}
			if err := runtime.Start(ctx, req); err != nil {
				t.Fatal(err)
			}
			defer runtime.CloseAgent(ctx, req.AgentID)
			work, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stop()
			_, err := runtime.Run(work, req, nil)
			if err == nil || strings.Contains(err.Error(), "secret-credential") {
				t.Fatal("missing or unsafe native failure", err)
			}
			req.Prompt = "must-not-replay"
			if _, err := runtime.Run(ctx, req, nil); !errors.Is(err, ErrConversationLost) {
				t.Fatal("failed instance permitted replay", err)
			}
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
				case <-tick.C:
				case <-ctx.Done():
					t.Fatal("failed conversation kept process")
				}
			}
		})
	}
}

func TestAntigravityBridgeReadinessBoundary(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"native-version", "protocol", "missing-workspace", "missing-api-method", "wrong-subprotocol", "binary"} {
		t.Run(mode, func(t *testing.T) {
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				protocol := AntigravityBridgeProtocol
				if mode == "wrong-subprotocol" {
					protocol = "other"
				}
				upgrader := websocket.Upgrader{Subprotocols: []string{protocol}}
				ws, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer ws.Close()
				_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
				if _, _, err := ws.ReadMessage(); err != nil {
					return
				}
				ready := antigravityBridgeReady{Protocol: AntigravityBridgeProtocol, Version: "1.5.28", ID: newID(), Directory: "/server/workspace", AuthMethod: "gemini-api-key"}
				switch mode {
				case "native-version":
					ready.Version = "1.6.1"
				case "protocol":
					ready.Protocol = "other"
				case "missing-workspace":
					ready.Directory = ""
				case "missing-api-method":
					ready.AuthMethod = ""
				}
				if mode == "binary" {
					_ = ws.WriteMessage(websocket.BinaryMessage, []byte(`{}`))
				} else {
					_ = ws.WriteJSON(ready)
				}
				_, _, _ = ws.ReadMessage()
			}))
			defer host.Close()
			runtime := &SDKRuntime{AntigravityServer: AntigravityServer{Endpoint: "ws" + strings.TrimPrefix(host.URL, "http") + "/v1/conversations", BearerToken: strings.Repeat("t", 32)}}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err := runtime.Start(ctx, Request{AgentID: "mismatch", Agent: AgentConfig{Provider: Antigravity, Billing: API}})
			if !errors.Is(err, ErrProtocolFailure) {
				t.Fatal("unverified bridge admitted", mode, err)
			}
		})
	}
}
