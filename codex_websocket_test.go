package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func testCodexSocket(t *testing.T, handle func(*websocket.Conn)) string {
	t.Helper()
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-secret" {
			http.Error(w, "secret-provider-diagnostic", 401)
			return
		}
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		handle(ws)
	}))
	t.Cleanup(server.Close)
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

func TestCodexEndpointValidation(t *testing.T) {
	t.Parallel()
	for _, endpoint := range []string{"http://127.0.0.1:1", "ws://example.com:1", "ws://localhost:1", "wss://example.com", "ws://user:secret@127.0.0.1:1", "ws://127.0.0.1:1?token=secret", "ws://127.0.0.1:1#secret"} {
		if err := validateCodexServer(CodexServer{Endpoint: endpoint}); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("invalid or unsafe endpoint accepted: %q", endpoint)
		}
	}
	for _, server := range []CodexServer{{}, {Endpoint: "ws://127.0.0.1:1"}, {Endpoint: "ws://[::1]:1"}, {Endpoint: "wss://example.com/codex", BearerToken: "test-secret"}} {
		if err := validateCodexServer(server); err != nil {
			t.Fatal(err)
		}
	}
	if err := validateCodexServer(CodexServer{BearerToken: "test-secret"}); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
}

func TestCodexBorrowedServerIsolationAndAuthentication(t *testing.T) {
	t.Parallel()
	var connections, turns atomic.Int32
	endpoint := testCodexSocket(t, func(ws *websocket.Conn) {
		root := fmt.Sprintf("borrowed-%d", connections.Add(1))
		for {
			var f wireFrame
			if ws.ReadJSON(&f) != nil {
				return
			}
			if f.JSONRPC != "" {
				t.Error("Codex wire must omit jsonrpc header")
			}
			reply := func(result any) { _ = ws.WriteJSON(map[string]any{"id": f.ID, "result": result}) }
			notify := func(method string, params any) { _ = ws.WriteJSON(map[string]any{"method": method, "params": params}) }
			switch f.Method {
			case "initialize":
				reply(map[string]any{"userAgent": "codex_cli_rs/0.172.0 test"})
			case "initialized":
			case "account/read":
				if string(object(f.Params)["refreshToken"]) != "false" {
					t.Error("borrowed credentials refreshed")
				}
				reply(map[string]any{"account": map[string]any{"type": "apiKey"}})
			case "thread/start":
				reply(map[string]any{"thread": map[string]any{"id": root}, "model": "test"})
			case "turn/start":
				if string(object(f.Params)["threadId"]) != `"`+root+`"` {
					t.Error("wrong borrowed thread")
				}
				turns.Add(1)
				reply(map[string]any{"turn": map[string]any{"id": "turn"}})
				notify("item/completed", map[string]any{"threadId": "unrelated-thread", "turnId": "turn", "item": map[string]any{"id": "foreign", "type": "agentMessage", "text": "foreign answer"}})
				notify("item/completed", map[string]any{"threadId": root, "turnId": "turn", "item": map[string]any{"id": "answer", "type": "agentMessage", "text": "owned answer"}})
				notify("turn/completed", map[string]any{"threadId": root, "turn": map[string]any{"id": "turn", "status": "completed"}})
			default:
				t.Errorf("unexpected server mutation: %s", f.Method)
				return
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// A caller-managed server needs neither an installed executable nor local API
	// credentials. Native account identity still must match requested billing.
	r := &SDKRuntime{CodexServer: CodexServer{Endpoint: endpoint, BearerToken: "test-secret"}}
	request := func(id string) Request {
		return Request{AgentID: id, Agent: AgentConfig{Provider: Codex, Billing: API}, TaskID: newID(), Prompt: "hello"}
	}
	a, b := request("a"), request("b")
	defer r.CloseAgent(ctx, "a")
	defer r.CloseAgent(ctx, "b")
	for _, req := range []Request{a, b} {
		if err := r.Start(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if r.agents["a"].conversation == r.agents["b"].conversation {
		t.Fatal("borrowed agents share a thread")
	}
	if err := r.CloseAgent(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	response, err := r.Run(ctx, b, nil)
	if err != nil || response.Text != "owned answer" {
		t.Fatalf("remaining connection failed: %q %v", response.Text, err)
	}
	if turns.Load() != 1 {
		t.Fatal("unexpected submission")
	}
	// Closing both clients must leave the borrowed listener available.
	_ = r.CloseAgent(ctx, "b")
	if err := r.Start(ctx, request("c")); err != nil {
		t.Fatal(err)
	}
	_ = r.CloseAgent(ctx, "c")
	bad := &SDKRuntime{CodexServer: CodexServer{Endpoint: endpoint, BearerToken: "incorrect-secret"}}
	if err := bad.Start(ctx, request("bad")); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("unsafe auth result: %v", err)
	}
}

func TestCodexWebSocketFramingAndDisconnect(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"binary", "batch", "array", "malformed", "oversize", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var received atomic.Int32
			endpoint := testCodexSocket(t, func(ws *websocket.Conn) {
				_, _, err := ws.ReadMessage()
				if err != nil {
					return
				}
				received.Add(1)
				switch mode {
				case "binary":
					_ = ws.WriteMessage(websocket.BinaryMessage, []byte(`{"id":1,"result":{}}`))
				case "batch":
					_ = ws.WriteMessage(websocket.TextMessage, []byte("{\"id\":1,\"result\":{}}\n{\"id\":2,\"result\":{}}"))
				case "array":
					_ = ws.WriteMessage(websocket.TextMessage, []byte(`[{"id":1,"result":{}}]`))
				case "malformed":
					_ = ws.WriteMessage(websocket.TextMessage, []byte("provider-secret"))
				case "oversize":
					_ = ws.WriteMessage(websocket.TextMessage, []byte(strings.Repeat("x", 1025)))
				case "disconnect":
					return
				}
				// Keep the peer open: only rejection by the client can end this read.
				_, _, _ = ws.ReadMessage()
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			r := &SDKRuntime{MaxEventBytes: 1024, CodexServer: CodexServer{Endpoint: endpoint, BearerToken: "test-secret"}}
			c, err := r.openCodexConnection(ctx, "", nil, "", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.close()
			err = c.call(ctx, "turn/start", map[string]any{"input": "do not replay"}, nil)
			if err == nil || ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "provider-secret") {
				t.Fatalf("unexpected wire outcome: %v", err)
			}
			if mode != "disconnect" && mode != "oversize" && !errors.Is(err, ErrProtocolFailure) {
				t.Fatalf("invalid frame was not rejected: %v", err)
			}
			if received.Load() != 1 {
				t.Fatal("request was replayed")
			}
			if err := c.call(ctx, "turn/start", map[string]any{}, nil); err == nil {
				t.Fatal("lost connection reused")
			}
		})
	}
}

func TestCodexBorrowedHandshakeCancellation(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"start", "login"} {
		for _, mode := range []string{"deadline", "cancel"} {
			t.Run(operation+"/"+mode, func(t *testing.T) {
				t.Parallel()
				entered, release := make(chan struct{}), make(chan struct{})
				server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
					close(entered)
					<-release
				}))
				defer server.Close()
				defer close(release)
				r := &SDKRuntime{CodexServer: CodexServer{Endpoint: "ws" + strings.TrimPrefix(server.URL, "http")}}
				timeout := time.Second
				if mode == "cancel" {
					timeout = 5 * time.Second
				}
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				defer cancel()
				result := make(chan error, 1)
				go func() {
					if operation == "start" {
						result <- r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: Codex}})
					} else {
						result <- r.Login(ctx, Codex, LoginOptions{})
					}
				}()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("handshake never reached peer")
				}
				want := context.DeadlineExceeded
				if mode == "cancel" {
					want = context.Canceled
					cancel()
				}
				select {
				case err := <-result:
					if !errors.Is(err, want) {
						t.Fatalf("handshake context identity: %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("handshake ignored cancellation")
				}
			})
		}
	}
}

func TestCodexBorrowedVersionMismatch(t *testing.T) {
	t.Parallel()
	endpoint := testCodexSocket(t, func(ws *websocket.Conn) {
		var f wireFrame
		if ws.ReadJSON(&f) == nil {
			_ = ws.WriteJSON(map[string]any{"id": f.ID, "result": map[string]any{"userAgent": "codex_cli_rs/99.0.0 test"}})
			_, _, _ = ws.ReadMessage()
		}
	})
	r := &SDKRuntime{CodexServer: CodexServer{Endpoint: endpoint, BearerToken: "test-secret"}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: Codex}}); !errors.Is(err, ErrUnsupportedFeature) {
		t.Fatal(err)
	}
}

func TestCodexBorrowedCallbackWaitsForOwnership(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var approvals int
	n := &nativeAgent{config: AgentConfig{Provider: Codex}, borrowedCodex: true}
	n.tools = &toolEndpoint{active: ctx, config: AgentConfig{Provider: Codex, OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) {
		approvals++
		return AllowOnce, nil
	}}}
	n.conn = newConnection(true, 0, nil)
	defer n.conn.cancel()
	// Delay the router deliberately while a notification precedes the callback.
	n.router = &nativeRouter{n: n, id: "a", root: "root", children: make(map[string]*nativeChildRecord), barriers: make(chan chan struct{}), done: make(chan struct{})}
	n.conn.events <- wireFrame{Method: "thread/started", Params: json.RawMessage(`{"thread":{"id":"child","parentThreadId":"root"}}`)}
	for _, method := range []string{"item/commandExecution/requestApproval", "item/fileChange/requestApproval", "item/permissions/requestApproval"} {
		for _, thread := range []string{"child", "foreign"} {
			result := make(chan error, 1)
			go func() {
				_, err := n.callback(ctx, wireFrame{Method: method, Params: json.RawMessage(fmt.Sprintf(`{"threadId":%q,"permissions":{}}`, thread))})
				result <- err
			}()
			select {
			case err := <-result:
				t.Fatalf("ownership checked before queued notifications: %v", err)
			case ack := <-n.router.barriers:
				for len(n.conn.events) > 0 {
					n.router.route(<-n.conn.events)
				}
				close(ack)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-result:
				if thread == "child" && err != nil || thread == "foreign" && !errors.Is(err, ErrOwnershipConflict) {
					t.Fatalf("callback ownership: %s %v", thread, err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	if approvals != 3 {
		t.Fatalf("host approval calls: %d", approvals)
	}
}

func TestCodexListenerBanner(t *testing.T) {
	t.Parallel()
	w := &codexListenerAddress{ready: make(chan string, 1)}
	for _, p := range []string{"diagnostic secret\n  listening on: ws://127.0.0.1:", "4500\nmore secret\n"} {
		_, _ = w.Write([]byte(p))
	}
	select {
	case endpoint := <-w.ready:
		if endpoint != "ws://127.0.0.1:4500" {
			t.Fatal(endpoint)
		}
	default:
		t.Fatal("missing endpoint")
	}
	if len(w.line) != 0 {
		t.Fatal("retained diagnostic bytes")
	}
}

func TestCodexToolForwardingValidationAndCleanup(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"valid", "invalid", "error", "startup"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var cleaned, configured atomic.Int32
			endpoint := testCodexSocket(t, func(ws *websocket.Conn) {
				for {
					var f wireFrame
					if ws.ReadJSON(&f) != nil {
						return
					}
					var result any
					switch f.Method {
					case "initialize":
						version := "0.172.0"
						if mode == "startup" {
							version = "99.0.0"
						}
						result = map[string]any{"userAgent": "codex_cli_rs/" + version + " test"}
					case "initialized":
						continue
					case "account/read":
						result = map[string]any{"account": map[string]any{"type": "apiKey"}}
					case "thread/start":
						config := object(object(f.Params)["config"])
						mcp := object(config["mcp_servers.universal"])
						if string(mcp["url"]) != `"https://trusted.example/tools"` {
							t.Error("forwarded endpoint missing from thread config")
						}
						configured.Add(1)
						result = map[string]any{"thread": map[string]any{"id": "root"}}
					default:
						t.Errorf("unexpected startup request: %s", f.Method)
						return
					}
					_ = ws.WriteJSON(map[string]any{"id": f.ID, "result": result})
				}
			})
			r := &SDKRuntime{CodexServer: CodexServer{Endpoint: endpoint, BearerToken: "test-secret", ForwardTools: func(ctx context.Context, local string) (string, func(), error) {
				if !strings.HasPrefix(local, "http://127.0.0.1:") || !strings.HasSuffix(local, "/mcp") {
					t.Error("wrong local tool endpoint")
				}
				cleanup := func() { cleaned.Add(1) }
				if mode == "error" {
					return "", cleanup, errors.New("private-forwarding-secret")
				}
				if mode == "invalid" {
					return "http://public.example/tools", cleanup, nil
				}
				return "https://trusted.example/tools", cleanup, nil
			}}}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			defer r.CloseAgent(ctx, "a")
			config := AgentConfig{Provider: Codex, Billing: API, Tools: []Tool{{Name: "probe", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { return nil, nil }}}}
			err := r.Start(ctx, Request{AgentID: "a", Agent: config})
			if (err == nil) != (mode == "valid") || err != nil && strings.Contains(err.Error(), "secret") {
				t.Fatalf("unsafe startup outcome: %v", err)
			}
			if mode == "valid" && (configured.Load() != 1 || cleaned.Load() != 0) {
				t.Fatal("forwarding missing or cleaned before close")
			}
			if err := r.CloseAgent(ctx, "a"); err != nil {
				t.Fatal(err)
			}
			_ = r.CloseAgent(ctx, "a")
			if cleaned.Load() != 1 {
				t.Fatalf("lifecycle cleanup calls: %d", cleaned.Load())
			}
		})
	}
}
