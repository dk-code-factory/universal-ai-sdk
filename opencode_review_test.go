package agents

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOpenCodeRequestsRejectClosedConnection(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(204)
	}))
	t.Cleanup(server.Close)
	c := newConnection(false, 0, nil)
	c.cancel()
	h := &openCodeHTTP{conn: c, base: server.URL, client: server.Client()}
	for _, operation := range []struct{ method, path string }{{"GET", "/api/session/ses_owned"}, {"POST", "/api/session/ses_owned/prompt"}, {"POST", "/api/experimental/session/ses_owned/wait"}} {
		if err := h.request(context.Background(), operation.method, operation.path, nil, nil); err == nil {
			t.Fatal("closed connection accepted active request", operation)
		}
	}
	if requests.Load() != 0 {
		t.Fatal("active HTTP requests escaped canceled lifetime", requests.Load())
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := h.requestDetached(ctx, "DELETE", "/api/session/ses_owned", nil, nil); err != nil || requests.Load() != 1 {
		t.Fatal("bounded ownership cleanup did not run", err, requests.Load())
	}
}

func TestOpenCodeChildCoverageDoesNotRescanKnownTree(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/api/session" || r.URL.Query().Get("parentID") != "ses_owned" || r.URL.Query().Get("limit") != "1" {
			t.Error("coverage performed a full cost scan", r.URL)
		}
		io.WriteString(w, `{"data":[{"id":"ses_child"}],"cursor":{}}`)
	}))
	t.Cleanup(server.Close)
	c := newConnection(false, 0, nil)
	t.Cleanup(c.cancel)
	h := &openCodeHTTP{conn: c, base: server.URL, client: server.Client(), session: "ses_owned"}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		if err := h.refreshChildCoverage(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if !h.hasChildren || requests.Load() != 1 {
		t.Fatal("known child coverage rescanned", h.hasChildren, requests.Load())
	}
}

func TestOpenCodeFixtureConcurrentTerminal(t *testing.T) {
	t.Parallel()
	f := newOpenCodeFixture("private")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 100; i++ {
		s := &openCodeFixtureSession{id: "ses_test", done: make(chan struct{})}
		gate := make(chan struct{})
		var workers sync.WaitGroup
		for _, kind := range []string{"session.execution.succeeded", "session.execution.interrupted"} {
			workers.Add(1)
			go func(kind string) { defer workers.Done(); <-gate; f.finish(s, kind) }(kind)
		}
		close(gate)
		joined := make(chan struct{})
		go func() { workers.Wait(); close(joined) }()
		select {
		case <-joined:
		case <-ctx.Done():
			t.Fatal("concurrent fixture finalizers did not settle")
		}
		select {
		case <-s.done:
		default:
			t.Fatal("terminal did not settle fixture")
		}
	}
}

func TestOpenCodeBorrowedCleanupClosesFinalHTTPConnection(t *testing.T) {
	t.Parallel()
	f := newOpenCodeFixture("private")
	var connections sync.Map
	server := httptest.NewUnstartedServer(f)
	server.Config.ConnState = func(c net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			if done, ok := connections.Load(c); ok {
				close(done.(chan struct{}))
			}
		} else if state == http.StateNew {
			connections.Store(c, make(chan struct{}))
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
	if err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: OpenCode}}); err != nil {
		t.Fatal(err)
	}
	if err := r.CloseAgent(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	connections.Range(func(_, value any) bool {
		select {
		case <-value.(chan struct{}):
		case <-ctx.Done():
			t.Error("released controller retained HTTP connection")
		}
		return true
	})
}

func TestOpenCodeOwnedChildInteractions(t *testing.T) {
	t.Parallel()
	for _, prompt := range []string{"child-approval", "child-question"} {
		for _, allow := range []bool{false, true} {
			t.Run(prompt+"/"+map[bool]string{false: "default-deny", true: "answer"}[allow], func(t *testing.T) {
				t.Parallel()
				r := fixtureRuntime(t, OpenCode)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				cleanupFixtureAgent(t, r, "a")
				var calls atomic.Int32
				config := AgentConfig{Provider: OpenCode}
				if allow {
					config.OnApproval = func(context.Context, ApprovalRequest) (ApprovalDecision, error) { calls.Add(1); return AllowOnce, nil }
					config.OnQuestion = func(_ context.Context, q QuestionRequest) (QuestionResponse, error) {
						calls.Add(1)
						answer := "Go"
						return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: q.Questions[0].ID, Text: &answer}}}, nil
					}
				}
				if err := r.Start(ctx, Request{AgentID: "a", Agent: config}); err != nil {
					t.Fatal(err)
				}
				response, err := r.Run(ctx, Request{AgentID: "a", TaskID: "one", Prompt: prompt}, nil)
				want := "reject"
				if prompt == "child-question" {
					want = "cancelled"
				}
				if allow {
					if prompt == "child-question" {
						want = "Go"
					} else {
						want = "once"
					}
				}
				if err != nil || !strings.HasSuffix(response.Text, ":"+want) || (allow && calls.Load() != 1) {
					t.Fatal("owned child interaction unsettled", response, err, calls.Load())
				}
			})
		}
	}
}

func TestOpenCodeIdleChildInteractionsDefaultDeny(t *testing.T) {
	t.Parallel()
	f := newOpenCodeFixture("private")
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	r := &SDKRuntime{OpenCodeServer: OpenCodeServer{Endpoint: server.URL, Password: "private"}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() { _ = r.CloseAgent(context.Background(), "a") })
	var calls atomic.Int32
	config := AgentConfig{Provider: OpenCode, OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) {
		calls.Add(1)
		return AllowOnce, nil
	}}
	if err := r.Start(ctx, Request{AgentID: "a", Agent: config}); err != nil {
		t.Fatal(err)
	}
	root := r.agents["a"].conversation
	child := &openCodeFixtureSession{id: "ses_idle_child", parentID: root, cost: USD(0), done: make(chan struct{})}
	close(child.done)
	ch := make(chan string, 2)
	f.mu.Lock()
	f.sessions[child.id] = child
	f.permissions[child.id] = ch
	f.mu.Unlock()
	f.event("permission.asked", child.id, map[string]any{"id": "per_idle"})
	f.event("form.created", child.id, map[string]any{"form": map[string]any{"id": "frm_idle", "sessionID": child.id}})
	decisions := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case decision := <-ch:
			decisions[decision] = true
		case <-ctx.Done():
			t.Fatal("idle child interaction remained pending", decisions)
		}
	}
	if !decisions["reject"] || !decisions["cancelled"] || calls.Load() != 0 {
		t.Fatal("idle interactions acquired host callback authority", decisions, calls.Load())
	}
	// A foreign idle ask must not be answered using this controller's authority.
	foreign := &openCodeFixtureSession{id: "ses_foreign_idle", cost: USD(0), done: make(chan struct{})}
	close(foreign.done)
	foreignReply := make(chan string, 1)
	f.mu.Lock()
	f.sessions[foreign.id] = foreign
	f.permissions[foreign.id] = foreignReply
	f.mu.Unlock()
	params, _ := json.Marshal(map[string]string{"id": "per_foreign", "sessionID": foreign.id})
	r.agents["a"].rejectIdleOpenCodeInteraction(wireFrame{Method: "permission.asked", Params: params})
	// The helper has registered its worker before returning; no more frames are
	// produced here, so joining it distinguishes ignored asks from late replies.
	done := make(chan struct{})
	go func() { r.agents["a"].openCode.idleWorkers.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("foreign interaction worker did not settle")
	}
	select {
	case answer := <-foreignReply:
		t.Fatal("foreign interaction answered", answer)
	default:
	}
}
