package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOpenCodeSettlementServicesSuccessorInteractions(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"permission", "form"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			f := newOpenCodeFixture("private")
			var prompts, callbacks atomic.Int32
			var successors atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/prompt") {
					prompts.Add(1)
				}
				if strings.HasSuffix(r.URL.Path, "/wait") {
					// Rejoining the same settled period must not create new work.
					if successors.Load() >= prompts.Load() {
						w.WriteHeader(204)
						return
					}
					successors.Add(1)
					parts := strings.Split(r.URL.Path, "/")
					id := parts[len(parts)-2]
					ch := make(chan string, 1)
					f.mu.Lock()
					f.permissions[id] = ch
					f.mu.Unlock()
					// Pinned awaitIdle follows a late-doorbell successor. Model its
					// interactive dependency after the original terminal, not before it.
					f.event("session.execution.started", id, map[string]any{})
					if kind == "permission" {
						f.event("permission.asked", id, map[string]any{"id": "per_successor", "action": "read", "resources": []string{"fixture"}})
					} else {
						f.event("form.created", id, map[string]any{"form": map[string]any{"id": "frm_successor", "sessionID": id, "title": "Language?", "fields": []any{map[string]any{"key": "language", "type": "string", "required": true, "title": "Language?"}}}})
					}
					select {
					case answer := <-ch:
						if answer != "once" && answer != "Go" {
							t.Error("successor got wrong reply", answer)
						}
					case <-r.Context().Done():
						return
					}
					f.event("session.text.delta", id, map[string]any{"assistantMessageID": "msg_successor", "ordinal": 0, "delta": " successor"})
					f.event("session.execution.succeeded", id, map[string]any{})
					w.WriteHeader(204)
					return
				}
				f.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
			config := AgentConfig{Provider: OpenCode, OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) {
				callbacks.Add(1)
				return AllowOnce, nil
			}, OnQuestion: func(_ context.Context, q QuestionRequest) (QuestionResponse, error) {
				callbacks.Add(1)
				answer := "Go"
				return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: q.Questions[0].ID, Text: &answer}}}, nil
			}}
			if err := r.Start(ctx, Request{AgentID: "a", Agent: config}); err != nil {
				t.Fatal(err)
			}
			for turn := 0; turn < 2; turn++ {
				response, err := r.Run(ctx, Request{AgentID: "a", TaskID: fmt.Sprint(turn), Prompt: "hello"}, nil)
				if err != nil || !strings.Contains(response.Text, ":hello") || !strings.HasSuffix(response.Text, " successor") {
					t.Fatal("interactive successor did not settle", response, err)
				}
			}
			if prompts.Load() != 2 || callbacks.Load() != 2 {
				t.Fatal("successor handling replayed or lost work", prompts.Load(), callbacks.Load())
			}
		})
	}
}

func TestOpenCodePreflightPreservesPendingInteractions(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"permission", "form"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			f := newOpenCodeFixture("private")
			decision := make(chan string, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/prompt") {
					// An unread HTTP/1 request body can delay disconnect observation.
					// Keep this failure path bounded independently of the client.
					waitCtx, stop := context.WithTimeout(r.Context(), 2*time.Second)
					defer stop()
					select {
					case answer := <-decision:
						if answer != "once" && answer != "Go" {
							t.Error("wrong preflight decision", answer)
						}
					case <-waitCtx.Done():
						w.WriteHeader(http.StatusRequestTimeout)
						return
					}
				}
				f.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
			config := AgentConfig{Provider: OpenCode, OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) { return AllowOnce, nil }, OnQuestion: func(_ context.Context, q QuestionRequest) (QuestionResponse, error) {
				a := "Go"
				return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: q.Questions[0].ID, Text: &a}}}, nil
			}}
			if err := r.Start(ctx, Request{AgentID: "a", Agent: config}); err != nil {
				t.Fatal(err)
			}
			n := r.agents["a"]
			child := &openCodeFixtureSession{id: "ses_preflight_child", parentID: n.conversation, cost: USD(0), done: make(chan struct{})}
			close(child.done)
			f.mu.Lock()
			f.sessions[child.id] = child
			f.permissions[child.id] = decision
			f.mu.Unlock()
			scope, err := n.router.begin(Request{AgentID: "a", TaskID: "one"})
			if err != nil {
				t.Fatal(err)
			}
			defer n.router.end(scope)
			n.tools.begin(ctx, nil)
			defer n.tools.end()
			data := map[string]any{"id": "per_preflight", "sessionID": child.id, "action": "read", "resources": []string{"fixture"}}
			method := "permission.asked"
			if kind == "form" {
				method = "form.created"
				data = map[string]any{"form": map[string]any{"id": "frm_preflight", "sessionID": child.id, "title": "Language?", "fields": []any{map[string]any{"key": "language", "type": "string", "required": true, "title": "Language?"}}}}
			}
			params, _ := json.Marshal(data)
			// Route after begin, before runOpenCode's synchronization barrier.
			n.router.route(wireFrame{Method: method, Params: params})
			response, err := n.runOpenCode(ctx, []map[string]any{{"type": "text", "text": "hello"}}, func(Event) {}, scope)
			if err != nil || !strings.Contains(response.Text, ":hello") {
				t.Fatal("preflight interaction was discarded", response, err)
			}
		})
	}
}

func TestOpenCodeTurnEndDeniesQueuedInteraction(t *testing.T) {
	t.Parallel()
	f := newOpenCodeFixture("private")
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode}}); err != nil {
		t.Fatal(err)
	}
	n := r.agents["a"]
	reply := make(chan string, 1)
	f.mu.Lock()
	f.permissions[n.conversation] = reply
	f.mu.Unlock()
	scope, err := n.router.begin(Request{AgentID: "a", TaskID: "one"})
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(map[string]string{"id": "per_handoff", "sessionID": n.conversation})
	n.router.route(wireFrame{Method: "permission.asked", Params: data})
	n.router.end(scope)
	select {
	case decision := <-reply:
		if decision != "reject" {
			t.Fatal(decision)
		}
	case <-ctx.Done():
		t.Fatal("turn handoff lost pending interaction")
	}
}

func TestOpenCodeOwnershipPublicationConcurrentLookup(t *testing.T) {
	t.Parallel()
	c := newConnection(false, 0, nil)
	t.Cleanup(c.cancel)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, `{"data":{}}`) }))
	t.Cleanup(server.Close)
	h := &openCodeHTTP{conn: c, base: server.URL, client: server.Client()}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		for i := 0; i < 5000; i++ {
			h.mu.Lock()
			h.session = "ses_root"
			h.mu.Unlock()
		}
	}()
	for i := 0; i < 5000; i++ {
		h.ownsSession(ctx, "ses_root")
	}
	done := make(chan struct{})
	go func() { workers.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("ownership publication did not settle")
	}
}

func TestOpenCodeCostTraversalOverlapsIndependentChildren(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	var calls, active, peak atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/api/session/ses_root" {
			io.WriteString(w, `{"data":{"cost":0.01}}`)
			return
		}
		if r.URL.Query().Get("parentID") == "ses_root" {
			io.WriteString(w, `{"data":[{"id":"ses_1","cost":0.01},{"id":"ses_2","cost":0.01},{"id":"ses_3","cost":0.01},{"id":"ses_4","cost":0.01}],"cursor":{}}`)
			return
		}
		n := active.Add(1)
		defer active.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		entered <- struct{}{}
		select {
		case <-release:
			io.WriteString(w, `{"data":[],"cursor":{}}`)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(server.Close)
	c := newConnection(false, 0, nil)
	t.Cleanup(c.cancel)
	h := &openCodeHTTP{conn: c, session: "ses_root", base: server.URL, client: server.Client()}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type outcome struct {
		cost *float64
		err  error
	}
	result := make(chan outcome, 1)
	go func() { cost, err := h.nativeCost(ctx); result <- outcome{cost, err} }()
	for i := 0; i < 4; i++ {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("independent child requests were serialized")
		}
	}
	close(release)
	select {
	case got := <-result:
		if got.err != nil || got.cost == nil || *got.cost < .04999 || *got.cost > .05001 || peak.Load() != 4 || calls.Load() != 6 {
			t.Fatal(got, peak.Load(), calls.Load())
		}
	case <-ctx.Done():
		t.Fatal("cost traversal did not settle")
	}
}

func TestOpenCodeInteractionResolutionErrorIdentity(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, method, path, body string
		status                   int
		settled                  bool
	}{
		{"permission", "POST", "/api/session/ses_root/permission/per_1/reply", `{"_tag":"PermissionNotFoundError","requestID":"per_1","message":"gone"}`, 404, true},
		{"wrong-request", "POST", "/api/session/ses_root/permission/per_1/reply", `{"_tag":"PermissionNotFoundError","requestID":"per_other","message":"gone"}`, 404, false},
		{"session-gone", "POST", "/api/session/ses_root/permission/per_1/reply", `{"_tag":"SessionNotFoundError","sessionID":"ses_root","message":"gone"}`, 404, false},
		{"invalid-json", "POST", "/api/session/ses_root/permission/per_1/reply", `not-json`, 404, false},
		{"missing-field", "POST", "/api/session/ses_root/permission/per_1/reply", `{"_tag":"PermissionNotFoundError","requestID":"per_1"}`, 404, false},
		{"wrong-status", "POST", "/api/session/ses_root/permission/per_1/reply", `{"_tag":"PermissionNotFoundError","requestID":"per_1","message":"gone"}`, 500, false},
		{"other-operation", "GET", "/api/session/ses_root", `{"_tag":"PermissionNotFoundError","requestID":"per_1","message":"gone"}`, 404, false},
		{"form-gone", "DELETE", "/api/session/ses_root/form/frm_1", `{"_tag":"FormNotFoundError","id":"frm_1","message":"gone"}`, 404, true},
		{"form-settled", "POST", "/api/session/ses_root/form/frm_1/reply", `{"_tag":"FormAlreadySettledError","id":"frm_1","message":"settled"}`, 409, true},
		{"wrong-form", "DELETE", "/api/session/ses_root/form/frm_1", `{"_tag":"FormAlreadySettledError","id":"frm_other","message":"settled"}`, 409, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(test.status); io.WriteString(w, test.body) }))
			t.Cleanup(server.Close)
			c := newConnection(false, 0, nil)
			t.Cleanup(c.cancel)
			h := &openCodeHTTP{conn: c, base: server.URL, client: server.Client()}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := h.request(ctx, test.method, test.path, nil, nil)
			if (err == nil) != test.settled {
				t.Fatal("native resolution classification changed", test.name, err)
			}
		})
	}
}

func TestOpenCodeParallelIdleDenialsTolerateNativeResolution(t *testing.T) {
	t.Parallel()
	f := newOpenCodeFixture("private")
	replies := make(chan struct{}, 2)
	var replied atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/permission/") && strings.HasSuffix(r.URL.Path, "/reply") {
			defer func() { replies <- struct{}{} }()
			if replied.Swap(true) {
				parts := strings.Split(r.URL.Path, "/")
				id := parts[len(parts)-2]
				w.WriteHeader(404)
				_ = json.NewEncoder(w).Encode(map[string]string{"_tag": "PermissionNotFoundError", "requestID": id, "message": "already resolved by rejection of parallel ask"})
			} else {
				w.WriteHeader(204)
			}
			return
		}
		f.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode}}); err != nil {
		t.Fatal(err)
	}
	n := r.agents["a"]
	for _, id := range []string{"per_parallel1", "per_parallel2"} {
		f.event("permission.asked", n.conversation, map[string]any{"id": id, "action": "read", "resources": []string{"fixture"}})
	}
	for i := 0; i < 2; i++ {
		select {
		case <-replies:
		case <-ctx.Done():
			t.Fatal("parallel denials did not resolve")
		}
	}
	done := make(chan struct{})
	go func() { n.openCode.idleWorkers.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("parallel denial workers did not settle")
	}
	response, err := r.Run(ctx, Request{AgentID: "a", TaskID: "one", Prompt: "hello"}, nil)
	if err != nil || !strings.Contains(response.Text, ":hello") {
		t.Fatal("native resolution poisoned healthy controller", response, err)
	}
}

func TestOpenCodeSettlementFailureKeepsChildCostUnknown(t *testing.T) {
	t.Parallel()
	f := newOpenCodeFixture("private")
	var settling atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/wait") {
			settling.Store(true)
		}
		if r.URL.Path == "/api/session" && r.Method == "GET" && settling.Load() {
			if r.URL.Query().Get("parentID") == "ses_late_child" {
				w.WriteHeader(500)
				return
			}
			io.WriteString(w, `{"data":[{"id":"ses_late_child","cost":0.02}],"cursor":{}}`)
			return
		}
		f.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode}}); err != nil {
		t.Fatal(err)
	}
	response, err := r.Run(ctx, Request{AgentID: "a", TaskID: "one", Prompt: "hello"}, nil)
	if err == nil || !strings.Contains(response.Text, ":hello") || response.Accounting == nil || response.Accounting.ReportedUSD != nil {
		t.Fatal("incomplete asynchronous child snapshot reported parent-only cost", response, err)
	}
}

func TestOpenCodeQueuedPromptIgnoresPrecedingExecution(t *testing.T) {
	t.Parallel()
	f := newOpenCodeFixture("private")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/prompt") {
			parts := strings.Split(r.URL.Path, "/")
			id := parts[len(parts)-2]
			// Native background work can run before this queued prompt is promoted.
			f.event("session.execution.started", id, map[string]any{})
			f.event("session.text.delta", id, map[string]any{"assistantMessageID": "msg_old", "ordinal": 0, "delta": "secret-old-root"})
			f.event("session.step.ended", id, map[string]any{"assistantMessageID": "msg_old", "tokens": map[string]int{"input": 999999}})
			f.event("session.execution.failed", id, map[string]any{"error": map[string]string{"type": "provider.auth", "message": "secret-preceding-error"}})
		}
		f.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode}}); err != nil {
		t.Fatal(err)
	}
	response, err := r.Run(ctx, Request{AgentID: "a", TaskID: "one", Prompt: "hello"}, nil)
	var usage map[string]float64
	_ = json.Unmarshal(response.Usage, &usage)
	if err != nil || !strings.Contains(response.Text, ":hello") || strings.Contains(response.Text, "secret-") || usage["inputTokens"] != 100 {
		t.Fatal("preceding native execution replaced queued prompt outcome", response, err)
	}
}

func TestOpenCodePromptJoinsExistingBusyPeriod(t *testing.T) {
	t.Parallel()
	for _, startAt := range []string{"idle", "startup-prefix"} {
		t.Run(startAt, func(t *testing.T) {
			t.Parallel()
			f := newOpenCodeFixture("private")
			var prompts, waits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/prompt") {
					prompts.Add(1)
					var body struct{ ID string }
					if json.NewDecoder(r.Body).Decode(&body) != nil {
						t.Error("invalid prompt")
						w.WriteHeader(400)
						return
					}
					parts := strings.Split(r.URL.Path, "/")
					id := parts[len(parts)-2]
					// A native steer joins a busy period: no second started event.
					f.event("session.inbox.delivered", id, map[string]any{"inboxID": body.ID})
					f.event("session.text.delta", id, map[string]any{"assistantMessageID": "msg_joined", "ordinal": 0, "delta": "joined"})
					f.event("session.execution.succeeded", id, map[string]any{})
					_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"id": body.ID, "type": "user"}})
					return
				}
				if strings.HasSuffix(r.URL.Path, "/wait") {
					waits.Add(1)
				}
				f.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
			if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode}}); err != nil {
				t.Fatal(err)
			}
			n := r.agents["a"]
			start, _ := json.Marshal(map[string]string{"sessionID": n.conversation})
			if startAt == "idle" {
				n.router.route(wireFrame{Method: "session.execution.started", Params: start})
			}
			scope, err := n.router.begin(Request{AgentID: "a", TaskID: "one"})
			if err != nil {
				t.Fatal(err)
			}
			defer n.router.end(scope)
			if startAt == "startup-prefix" {
				n.router.route(wireFrame{Method: "session.execution.started", Params: start})
			}
			n.tools.begin(ctx, nil)
			defer n.tools.end()
			response, err := n.runOpenCode(ctx, []map[string]any{{"type": "text", "text": "hello"}}, func(Event) {}, scope)
			if err != nil || response.Text != "joined" || prompts.Load() != 1 || waits.Load() != 1 {
				t.Fatal("coalesced native execution did not settle", response, err, prompts.Load(), waits.Load())
			}
		})
	}
}

func TestOpenCodeApprovalPanicRejectsWithoutLosingController(t *testing.T) {
	t.Parallel()
	for _, panicAt := range []string{"approval-handler", "approval-event"} {
		t.Run(panicAt, func(t *testing.T) {
			t.Parallel()
			f := newOpenCodeFixture("private")
			server := httptest.NewServer(f)
			t.Cleanup(server.Close)
			r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
			var panics atomic.Int32
			config := AgentConfig{Provider: OpenCode, OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) {
				if panicAt == "approval-handler" {
					panics.Add(1)
					panic("secret-approval-panic")
				}
				return AllowOnce, nil
			}}
			if err := r.Start(ctx, Request{AgentID: "a", Agent: config}); err != nil {
				t.Fatal(err)
			}
			emit := func(event Event) {
				if panicAt == "approval-event" && event.Type == "approval.request" {
					panics.Add(1)
					panic("secret-event-panic")
				}
			}
			response, err := r.Run(ctx, Request{AgentID: "a", TaskID: "one", Prompt: "approval"}, emit)
			if err != nil || !strings.HasSuffix(response.Text, ":reject") || panics.Load() != 1 {
				t.Fatal("panicking approval did not fail closed", response, err, panics.Load())
			}
			response, err = r.Run(ctx, Request{AgentID: "a", TaskID: "two", Prompt: "hello"}, nil)
			if err != nil || !strings.HasSuffix(response.Text, ":hello") {
				t.Fatal("approval panic lost healthy controller", response, err)
			}
		})
	}
}

func TestOpenCodeSettlementWaitsForDelayedSuccessorTerminal(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"permission", "form"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			f := newOpenCodeFixture("private")
			accounted := make(chan struct{}, 1)
			var waits, prompts, callbacks atomic.Int32
			var nativeWaitReturned atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/prompt") {
					prompts.Add(1)
				}
				if strings.HasSuffix(r.URL.Path, "/wait") {
					if waits.Add(1) > 1 {
						w.WriteHeader(204)
						return
					}
					parts := strings.Split(r.URL.Path, "/")
					id := parts[len(parts)-2]
					reply := make(chan string, 1)
					f.mu.Lock()
					f.permissions[id] = reply
					f.mu.Unlock()
					f.event("session.execution.started", id, map[string]any{})
					if kind == "permission" {
						f.event("permission.asked", id, map[string]any{"id": "per_delayed", "action": "read", "resources": []string{"fixture"}})
					} else {
						f.event("form.created", id, map[string]any{"form": map[string]any{"id": "frm_delayed", "sessionID": id, "title": "Language?", "fields": []any{map[string]any{"key": "language", "type": "string", "title": "Language?"}}}})
					}
					select {
					case <-reply:
					case <-r.Context().Done():
						return
					}
					// Native completion and queued event delivery are independent.
					// Keep the successor tail off SSE until the test releases it.
					nativeWaitReturned.Store(true)
					w.WriteHeader(204)
					return
				}
				f.ServeHTTP(w, r)
				if r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/api/session/ses_") && nativeWaitReturned.Load() {
					select {
					case accounted <- struct{}{}:
					default:
					}
				}
			}))
			t.Cleanup(server.Close)
			r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
			config := AgentConfig{Provider: OpenCode, OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) {
				callbacks.Add(1)
				return AllowOnce, nil
			}, OnQuestion: func(_ context.Context, q QuestionRequest) (QuestionResponse, error) {
				callbacks.Add(1)
				answer := "Go"
				return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: q.Questions[0].ID, Text: &answer}}}, nil
			}}
			if err := r.Start(ctx, Request{AgentID: "a", Agent: config}); err != nil {
				t.Fatal(err)
			}
			type outcome struct {
				response Response
				err      error
			}
			result := make(chan outcome, 1)
			go func() {
				response, err := r.Run(ctx, Request{AgentID: "a", TaskID: "one", Prompt: "hello"}, nil)
				result <- outcome{response, err}
			}()
			select {
			case <-accounted:
			case <-ctx.Done():
				t.Fatal("initial native settlement did not reach accounting")
			}
			select {
			case got := <-result:
				t.Fatal("returned before known successor terminal reached the feed", got)
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				t.Fatal("delayed-feed schedule expired")
			}
			n := r.agents["a"]
			f.mu.Lock()
			f.sessions[n.conversation].cost = USD(.02)
			f.mu.Unlock()
			f.event("session.text.delta", n.conversation, map[string]any{"assistantMessageID": "msg_delayed", "ordinal": 0, "delta": " delayed"})
			// Preserve the original success even though this later period failed.
			f.event("session.execution.failed", n.conversation, map[string]any{"error": map[string]string{"type": "provider.auth", "message": "later failure"}})
			select {
			case got := <-result:
				if got.err != nil || !strings.HasSuffix(got.response.Text, " delayed") || got.response.Accounting == nil || got.response.Accounting.ReportedUSD == nil || *got.response.Accounting.ReportedUSD != .02 || prompts.Load() != 1 || waits.Load() != 2 || callbacks.Load() != 1 {
					t.Fatal("delayed successor lost text, original outcome or fresh accounting", got, prompts.Load(), waits.Load(), callbacks.Load())
				}
			case <-ctx.Done():
				t.Fatal("delayed successor did not settle")
			}
		})
	}
}

func TestOpenCodeUnobservedSuccessorFeedCutoff(t *testing.T) {
	t.Parallel()
	f := newOpenCodeFixture("private")
	var waits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/wait") {
			parts := strings.Split(r.URL.Path, "/")
			id := parts[len(parts)-2]
			f.mu.Lock()
			s := f.sessions[id]
			done := s.done
			f.mu.Unlock()
			select {
			case <-done:
			case <-r.Context().Done():
				return
			}
			f.mu.Lock()
			// A completed background period is reflected in the snapshot, but
			// its entire SSE sequence remains undelivered until after Run returns.
			s.cost = USD(float64(waits.Add(1)+1) * .01)
			f.mu.Unlock()
			w.WriteHeader(204)
			return
		}
		f.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode}}); err != nil {
		t.Fatal(err)
	}
	response, err := r.Run(ctx, Request{AgentID: "a", TaskID: "one", Prompt: "hello"}, nil)
	if err != nil || !strings.HasSuffix(response.Text, ":1:hello") || response.Accounting == nil || response.Accounting.ReportedUSD == nil || *response.Accounting.ReportedUSD != .02 {
		t.Fatal("unobserved period changed original answer or settled snapshot", response, err)
	}
	id := r.agents["a"].conversation
	f.event("session.execution.started", id, map[string]any{})
	f.event("session.text.delta", id, map[string]any{"assistantMessageID": "msg_unobserved", "ordinal": 0, "delta": "stale-unobserved-root"})
	f.event("session.execution.failed", id, map[string]any{"error": map[string]string{"type": "provider.auth", "message": "stale failure"}})
	response, err = r.Run(ctx, Request{AgentID: "a", TaskID: "two", Prompt: "hello"}, nil)
	if err != nil || !strings.HasSuffix(response.Text, ":2:hello") || strings.Contains(response.Text, "stale-") || response.Accounting == nil || response.Accounting.ReportedUSD == nil || *response.Accounting.ReportedUSD < .00999 || *response.Accounting.ReportedUSD > .01001 || waits.Load() != 2 {
		t.Fatal("delayed previous period leaked into next answer or baseline", response, err, waits.Load())
	}
}
