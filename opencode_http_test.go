package agents

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestOpenCodeCallerManagedOwnership(t *testing.T) {
	t.Parallel()
	fixture := newOpenCodeFixture("private")
	var prompts, shutdown atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/prompt") {
			prompts.Add(1)
		}
		if strings.Contains(r.URL.Path, "shutdown") {
			shutdown.Add(1)
		}
		if strings.HasSuffix(r.URL.Path, "/export") {
			if u, p, ok := r.BasicAuth(); !ok || u != "opencode" || p != "private" {
				w.WriteHeader(401)
				return
			}
			io.WriteString(w, `{"data":"native archive"}`)
			return
		}
		fixture.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	runtime := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request := Request{AgentID: "borrowed", TaskID: "one", Agent: AgentConfig{Provider: OpenCode, Instructions: "private session guidance"}, Prompt: "hello"}
	if err := runtime.Start(ctx, request); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.CloseAgent(context.Background(), request.AgentID) })
	native := runtime.agents[request.AgentID]
	if native.conn.cmd != nil || native.executable != "" {
		t.Fatal("borrowed endpoint launched a process")
	}
	response, err := runtime.Run(ctx, request, nil)
	if err != nil || !strings.Contains(response.Text, ":1:hello") {
		t.Fatal(response, err)
	}
	export, err := runtime.NativeSessionExporter(request.AgentID, OpenCode)
	if err != nil {
		t.Fatal(err)
	}
	var archive strings.Builder
	if err = export(ctx, &archive); err != nil || !strings.Contains(archive.String(), "native archive") {
		t.Fatal(archive.String(), err)
	}
	first := native.conversation
	if err = runtime.CloseAgent(ctx, request.AgentID); err != nil {
		t.Fatal(err)
	}
	fixture.mu.Lock()
	remaining := len(fixture.sessions)
	fixture.mu.Unlock()
	if remaining != 0 || shutdown.Load() != 0 {
		t.Fatal("borrowed resource ownership changed", remaining, shutdown.Load())
	}
	if err = runtime.Start(ctx, request); err != nil {
		t.Fatal(err)
	}
	if runtime.agents[request.AgentID].conversation == first {
		t.Fatal("borrowed sessions reused history")
	}
	if err = runtime.CloseAgent(ctx, request.AgentID); err != nil {
		t.Fatal(err)
	}
	if prompts.Load() != 1 {
		t.Fatal("initialization or close submitted model work", prompts.Load())
	}
	bad := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "wrong"}}
	if err = bad.Start(ctx, request); !errors.Is(err, ErrAuthenticationRequired) {
		t.Fatal("server auth lost", err)
	}

}

func TestOpenCodeNativeUncertaintyNeverReplays(t *testing.T) {
	t.Parallel()
	for _, prompt := range []string{"disconnect", "uncertain-submit"} {
		t.Run(prompt, func(t *testing.T) {
			t.Parallel()
			r := fixtureRuntime(t, OpenCode)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			cleanupFixtureAgent(t, r, "a")
			request := Request{AgentID: "a", TaskID: "one", Agent: AgentConfig{Provider: OpenCode}, Prompt: prompt}
			if err := r.Start(ctx, request); err != nil {
				t.Fatal(err)
			}
			result, err := r.Run(ctx, request, nil)
			if err == nil {
				t.Fatal("uncertain native work settled", result)
			}
			if prompt == "disconnect" && (!strings.Contains(result.Text, ":1:disconnect") || result.Accounting.ReportedUSD == nil) {
				t.Fatal("disconnect lost available partial data", result)
			}
			request.TaskID = "two"
			request.Prompt = "must-not-replay"
			if _, err = r.Run(ctx, request, nil); !errors.Is(err, ErrConversationLost) {
				t.Fatal("uncertain conversation continued", err)
			}
		})
	}
}

func TestOpenCodeNativeCostTree(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"paged", "missing", "decreasing", "cycle", "broken-page"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if _, p, _ := r.BasicAuth(); p != "private" {
					w.WriteHeader(401)
					return
				}
				switch {
				case r.URL.Path == "/api/session/ses_root":
					io.WriteString(w, `{"data":{"cost":0.01}}`)
				case r.URL.Query().Get("cursor") == "page2":
					if mode == "broken-page" {
						w.WriteHeader(500)
						return
					}
					io.WriteString(w, `{"data":[{"id":"ses_second","cost":0.03}],"cursor":{}}`)
				case r.URL.Query().Get("parentID") == "ses_root":
					switch mode {
					case "cycle":
						io.WriteString(w, `{"data":[{"id":"ses_root","cost":5}],"cursor":{}}`)
					case "missing":
						io.WriteString(w, `{"data":[{"id":"ses_first"}],"cursor":{}}`)
					default:
						io.WriteString(w, `{"data":[{"id":"ses_first","cost":0.02}],"cursor":{"next":"page2"}}`)
					}
				case r.URL.Query().Get("parentID") == "ses_first":
					io.WriteString(w, `{"data":[{"id":"ses_grandchild","cost":0.04}],"cursor":{}}`)
				default:
					io.WriteString(w, `{"data":[],"cursor":{}}`)
				}
			}))
			defer server.Close()
			conn := newConnection(false, 0, nil)
			defer conn.cancel()
			h := &openCodeHTTP{base: server.URL, password: "private", client: server.Client(), conn: conn, session: "ses_root"}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			total, err := h.nativeCost(ctx)
			if mode == "paged" || mode == "decreasing" {
				if err != nil || total == nil || *total < .09999 || *total > .10001 {
					t.Fatal("descendant total wrong", total, err)
				}
				if mode == "decreasing" && subtract(total, USD(.2)) != nil {
					t.Fatal("decrease charged")
				}
			} else if total != nil {
				t.Fatal("incomplete child tree fabricated cost", total, err)
			}
			if mode == "broken-page" && err == nil {
				t.Fatal("failed page accepted")
			}
			if requests.Load() > 6 {
				t.Fatal("cost tree traversal unbounded", requests.Load())
			}
		})
	}
}

func TestOpenCodeNativeForms(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"text", "select", "multiselect", "unsupported", "invalid-answer", "cancel", "expired", "empty-options", "empty-custom-options", "required-empty-select", "required-empty-text", "optional-empty-select", "optional-empty-text", "multi-empty-select", "custom-multi-text", "custom-multi-select"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var replied, cancelled, called atomic.Int32
			var received map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "DELETE" {
					cancelled.Add(1)
				} else {
					replied.Add(1)
					_ = json.NewDecoder(r.Body).Decode(&received)
				}
				w.WriteHeader(204)
			}))
			defer server.Close()
			conn := newConnection(false, 0, nil)
			defer conn.cancel()
			n := &nativeAgent{conn: conn, conversation: "ses_owned", openCode: &openCodeHTTP{base: server.URL, password: "secret", client: server.Client(), conn: conn}}
			endpoint, err := openTools(AgentConfig{Provider: OpenCode, OnQuestion: func(ctx context.Context, request QuestionRequest) (QuestionResponse, error) {
				called.Add(1)
				q := request.Questions[0]
				if mode == "cancel" {
					return QuestionResponse{Canceled: true}, nil
				}
				answer := QuestionAnswer{QuestionID: q.ID}
				if mode == "invalid-answer" {
					answer.QuestionID = "wrong"
				} else if len(q.Options) == 0 || mode == "custom-multi-text" {
					text := "Go"
					if mode == "required-empty-text" || mode == "optional-empty-text" {
						text = ""
					}
					answer.Text = &text
				} else {
					answer.OptionIDs = []string{q.Options[0].ID}
					if mode == "custom-multi-select" {
						answer.OptionIDs = append(answer.OptionIDs, q.Options[1].ID)
					}
				}
				return QuestionResponse{Answers: []QuestionAnswer{answer}}, nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer endpoint.close()
			n.tools = endpoint
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			endpoint.begin(ctx, nil)
			defer endpoint.end()
			raw := `{"id":"frm_123","sessionID":"ses_owned","title":"Language?","fields":[{"key":"language","type":"string","required":true,"title":"Language?"}]}`
			if mode == "select" || mode == "multiselect" {
				kind := "string"
				if mode == "multiselect" {
					kind = "multiselect"
				}
				raw = `{"id":"frm_123","sessionID":"ses_owned","title":"Language?","fields":[{"key":"language","type":"` + kind + `","required":true,"title":"Language?","options":[{"value":"native-go","label":"Go"}]}]}`
			}
			if mode == "unsupported" {
				raw = `{"id":"frm_123","sessionID":"ses_owned","title":"Sensitive?","fields":[{"key":"secret","type":"string","required":true,"title":"Secret","pattern":"secret"}]}`
			}
			if mode == "empty-options" || mode == "empty-custom-options" {
				custom := "false"
				if mode == "empty-custom-options" {
					custom = "true"
				}
				raw = `{"id":"frm_123","sessionID":"ses_owned","title":"Language?","fields":[{"key":"language","type":"string","required":true,"title":"Language?","options":[],"custom":` + custom + `}]}`
			}
			if mode == "required-empty-select" || mode == "optional-empty-select" || mode == "multi-empty-select" {
				kind, required := "string", "true"
				if mode == "optional-empty-select" {
					required = "false"
				}
				if mode == "multi-empty-select" {
					kind = "multiselect"
				}
				raw = `{"id":"frm_123","sessionID":"ses_owned","title":"Language?","fields":[{"key":"language","type":"` + kind + `","required":` + required + `,"title":"Language?","options":[{"value":"","label":"Empty"}]}]}`
			}
			if mode == "optional-empty-text" {
				raw = `{"id":"frm_123","sessionID":"ses_owned","title":"Language?","fields":[{"key":"language","type":"string","title":"Language?"}]}`
			}
			if mode == "custom-multi-text" || mode == "custom-multi-select" {
				// Exact built-in question shape: omitted required and custom=true.
				raw = `{"id":"frm_123","sessionID":"ses_owned","title":"Questions","fields":[{"key":"language","type":"multiselect","title":"Language?","custom":true,"options":[{"value":"native-go","label":"Go"},{"value":"native-rust","label":"Rust"}]}]}`
			}
			var form openCodeForm
			if json.Unmarshal([]byte(raw), &form) != nil {
				t.Fatal("fixture")
			}
			if mode == "expired" {
				cancel()
			}
			if err = n.answerOpenCodeForm(ctx, form); err != nil {
				t.Fatal(err)
			}
			wantCancel := mode == "unsupported" || mode == "invalid-answer" || mode == "cancel" || mode == "expired" || mode == "empty-options" || mode == "required-empty-select" || mode == "required-empty-text"
			if wantCancel {
				if cancelled.Load() != 1 || replied.Load() != 0 {
					t.Fatal("unsupported answer escaped", replied.Load(), cancelled.Load())
				}
			} else if replied.Load() != 1 || cancelled.Load() != 0 {
				t.Fatal("native form did not answer")
			}
			if (mode == "unsupported" || mode == "empty-options" || mode == "expired") && called.Load() != 0 {
				t.Fatal("unsupported form reached callback")
			}
			if mode == "select" && received["answer"].(map[string]any)["language"] != "native-go" {
				t.Fatal("display label replaced native option value", received)
			}
			if mode == "optional-empty-text" || mode == "optional-empty-select" {
				if received["answer"].(map[string]any)["language"] != "" {
					t.Fatal("native optional empty string changed", received)
				}
			}
			if mode == "multi-empty-select" || mode == "custom-multi-text" || mode == "custom-multi-select" {
				want := ""
				if mode == "custom-multi-text" {
					want = "Go"
				}
				if mode == "custom-multi-select" {
					want = "native-go"
				}
				got := received["answer"].(map[string]any)["language"].([]any)
				count := 1
				if mode == "custom-multi-select" {
					count = 2
				}
				if len(got) != count || got[0] != want || (count == 2 && got[1] != "native-rust") {
					t.Fatal("native multiselect value changed", received)
				}
			}
		})
	}
}

func TestOpenCodeBorrowedToolsAreSessionBound(t *testing.T) {
	t.Parallel()
	fixture := newOpenCodeFixture("private")
	server := httptest.NewServer(fixture)
	t.Cleanup(server.Close)
	var calls, released atomic.Int32
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private", ForwardTools: func(ctx context.Context, local string) (string, func(), error) {
		return local, func() { released.Add(1) }, nil
	}}}
	config := AgentConfig{Provider: OpenCode, OnInput: func(context.Context, string) (string, error) { return "Go", nil }, Tools: []Tool{{Name: "add", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { calls.Add(1); return 42, nil }}}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, id := range []string{"a", "b"} {
		if err := r.Start(ctx, Request{AgentID: id, Agent: config}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.CloseAgent(context.Background(), id) })
	}
	a, b := r.agents["a"], r.agents["b"]
	if a.openCode.mcp == b.openCode.mcp || a.conversation == b.conversation {
		t.Fatal("borrowed resources reused")
	}
	foreignCall := func(session string) bool {
		body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "add", "arguments": map[string]any{}, "_meta": map[string]string{"ai.opencode/sessionID": session}}})
		request, _ := http.NewRequestWithContext(ctx, "POST", a.tools.url, strings.NewReader(string(body)))
		request.Header.Set("Authorization", "Bearer "+a.tools.token)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var value struct {
			Result struct {
				IsError bool `json:"isError"`
			}
		}
		if json.NewDecoder(response.Body).Decode(&value) != nil {
			t.Fatal("invalid MCP response")
		}
		return value.Result.IsError
	}
	if !foreignCall(b.conversation) || !foreignCall("") || calls.Load() != 0 {
		t.Fatal("foreign session invoked Go tool", calls.Load())
	}
	for _, id := range []string{"a", "b"} {
		response, err := r.Run(ctx, Request{AgentID: id, TaskID: id, Prompt: "tool"}, nil)
		if err != nil || !strings.Contains(response.Text, "42") {
			t.Fatal("borrowed tools failed", response, err)
		}
	}
	if calls.Load() != 2 {
		t.Fatal("borrowed tools lost handlers", calls.Load())
	}
	if err := r.CloseAgent(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	response, err := r.Run(ctx, Request{AgentID: "b", TaskID: "input", Prompt: "input"}, nil)
	if err != nil || !strings.Contains(response.Text, "Go") {
		t.Fatal("closing a borrowed agent affected its peer", response, err)
	}
	fixture.mu.Lock()
	remaining, kept := len(fixture.registrations), fixture.registrations["/api/experimental/mcp/"+b.openCode.mcp]
	fixture.mu.Unlock()
	if remaining != 1 || !kept {
		t.Fatal("borrowed close removed another registration or leaked its own", remaining, kept)
	}
	if released.Load() != 1 {
		t.Fatal("forwarding cleanup ownership", released.Load())
	}
	if err = r.CloseAgent(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	fixture.mu.Lock()
	remaining = len(fixture.registrations)
	fixture.mu.Unlock()
	if remaining != 0 {
		t.Fatal("borrowed Go MCP registration survived close", remaining)
	}
	if released.Load() != 2 {
		t.Fatal("forwarding cleanup lost", released.Load())
	}
}

func TestOpenCodeEndpointValidationAndPrefix(t *testing.T) {
	t.Parallel()
	for _, server := range []OpenCodeServer{{Endpoint: "http://example.com", Password: "private"}, {Endpoint: "http://localhost:1", Password: "private"}, {Endpoint: "http://127.0.0.1:1"}, {Endpoint: "https://user:pass@example.com", Password: "private"}, {Endpoint: "https://example.com?token=secret", Password: "private"}, {Password: "private"}} {
		if validateOpenCodeServer(server) == nil {
			t.Fatal("invalid endpoint accepted", server.Endpoint)
		}
	}
	fixture := newOpenCodeFixture("private")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/proxy/") {
			w.WriteHeader(404)
			return
		}
		r.URL.Path = strings.TrimPrefix(r.URL.Path, "/proxy")
		fixture.ServeHTTP(w, r)
	}))
	defer server.Close()
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL + "/proxy", Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode}}); err != nil {
		t.Fatal(err)
	}
	defer r.CloseAgent(context.Background(), "a")
	if _, err := r.Run(ctx, Request{AgentID: "a", TaskID: "one", Prompt: "hello"}, nil); err != nil {
		t.Fatal(err)
	}
}

func TestOpenCodeBorrowedToolAncestry(t *testing.T) {
	t.Parallel()
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		switch r.URL.Path {
		case "/api/session/ses_child":
			io.WriteString(w, `{"data":{"parentID":"ses_root"}}`)
		case "/api/session/ses_cycle":
			io.WriteString(w, `{"data":{"parentID":"ses_cycle"}}`)
		default:
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	conn := newConnection(false, 0, nil)
	defer conn.cancel()
	h := &openCodeHTTP{base: server.URL, password: "private", client: server.Client(), conn: conn, session: "ses_root"}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if !h.ownsSession(ctx, "ses_child") || h.ownsSession(ctx, "ses_cycle") || h.ownsSession(ctx, "ses_foreign") || h.ownsSession(ctx, "") {
		t.Fatal("borrowed ancestry accepted an unowned session")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if h.ownsSession(canceled, "ses_child") {
		t.Fatal("canceled ancestry check accepted")
	}
	conn.cancel()
	if h.ownsSession(ctx, "ses_root") {
		t.Fatal("closed connection retained tool ownership")
	}
	if reads.Load() > 4 {
		t.Fatal("ancestry cycle was not bounded", reads.Load())
	}
}

func TestOpenCodeNativeQuestionDispatch(t *testing.T) {
	t.Parallel()
	r := fixtureRuntime(t, OpenCode)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cleanupFixtureAgent(t, r, "a")
	var calls atomic.Int32
	config := AgentConfig{Provider: OpenCode, OnQuestion: func(ctx context.Context, request QuestionRequest) (QuestionResponse, error) {
		calls.Add(1)
		if request.Provider != OpenCode || len(request.Questions) != 1 || !request.Questions[0].AllowFreeText || request.Questions[0].ID != "q0" {
			t.Error("native question lost identity", request)
		}
		text := "Go"
		return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: request.Questions[0].ID, Text: &text}}}, nil
	}}
	if err := r.Start(ctx, Request{AgentID: "a", Agent: config}); err != nil {
		t.Fatal(err)
	}
	for i, prompt := range []string{"native-question", "native-multi-question"} {
		response, err := r.Run(ctx, Request{AgentID: "a", TaskID: prompt, Prompt: prompt}, nil)
		want := ":1:Go"
		if i == 1 {
			want = ":2:[Go]"
		}
		if err != nil || !strings.Contains(response.Text, want) || calls.Load() != int32(i+1) {
			t.Fatal("built-in native question form was not answered", response, err, calls.Load())
		}
	}
}

func TestOpenCodeNativeTextOrdinal(t *testing.T) {
	t.Parallel()
	r := fixtureRuntime(t, OpenCode)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cleanupFixtureAgent(t, r, "a")
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode}}); err != nil {
		t.Fatal(err)
	}
	response, err := r.Run(ctx, Request{AgentID: "a", TaskID: "one", Prompt: "out-of-order"}, nil)
	if err != nil || response.Text != "firstsecond" {
		t.Fatal("native answer ignored block ordinals", response, err)
	}
}

func TestOpenCodeBorrowedCancellationStopsOwnedExecution(t *testing.T) {
	t.Parallel()
	fixture := newOpenCodeFixture("private")
	server := httptest.NewServer(fixture)
	t.Cleanup(server.Close)
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode, StreamOutput: true}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
	active, stop := context.WithCancel(ctx)
	defer stop()
	ready := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		_, err := r.Run(active, Request{AgentID: "a", TaskID: "one", Prompt: "wait"}, func(e Event) {
			if e.Type == EventOutputDelta {
				select {
				case ready <- struct{}{}:
				default:
				}
			}
		})
		done <- err
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("borrowed work did not start")
	}
	stop()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("hard cancellation settled successfully")
		}
	case <-ctx.Done():
		t.Fatal("borrowed cancellation did not finish")
	}
	fixture.mu.Lock()
	nativeDone := fixture.sessions[r.agents["a"].conversation].done
	fixture.mu.Unlock()
	select {
	case <-nativeDone:
	case <-ctx.Done():
		t.Fatal("borrowed execution survived hard cancellation")
	}
	if _, err := r.Run(ctx, Request{AgentID: "a", TaskID: "two", Prompt: "must-not-replay"}, nil); !errors.Is(err, ErrConversationLost) {
		t.Fatal("hard cancellation reused native conversation", err)
	}
}
