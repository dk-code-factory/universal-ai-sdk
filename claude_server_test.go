package agents

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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
