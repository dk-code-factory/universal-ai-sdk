package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
)

// This offline executable speaks the pinned HTTP/SSE shapes, never ACP. The
// ordinary provider conformance tests run through the real subprocess lifecycle.
func openCodeNativeFixture() {
	if openCodeSessionFixtureCommand() {
		return
	}
	if contains(os.Args, "--version") {
		fmt.Println(bindings()[OpenCode].VersionOutput)
		return
	}
	if contains(os.Args, "auth") {
		if os.Getenv("FIXTURE_AUTH") == "expired" {
			fmt.Println(`[]`)
		} else {
			fmt.Println(`[{"connections":[{"type":"credential"}]}]`)
		}
		return
	}
	if !contains(os.Args, "serve") || !contains(os.Args, "--stdio") {
		os.Exit(3)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		os.Exit(3)
	}
	fixture := newOpenCodeFixture(os.Getenv("OPENCODE_PASSWORD"))
	server := &http.Server{Handler: fixture}
	go func() { _, _ = io.Copy(io.Discard, os.Stdin); server.Close() }()
	fmt.Printf("{\"url\":\"http://%s\"}\n", listener.Addr())
	_ = server.Serve(listener)
}

type openCodeFixture struct {
	password        string
	mu              sync.Mutex
	streams         map[int]chan map[string]any
	streamID        int
	sessions        map[string]*openCodeFixtureSession
	endpoint, token string
	permissions     map[string]chan string
	registrations   map[string]bool
}
type openCodeFixtureSession struct {
	id              string
	turns           int
	cost            *float64
	done            chan struct{}
	prompt          string
	promptID        string
	parentID        string
	finishing       bool
	endpoint, token string
}

func newOpenCodeFixture(password string) *openCodeFixture {
	return &openCodeFixture{password: password, streams: map[int]chan map[string]any{}, sessions: map[string]*openCodeFixtureSession{}, permissions: map[string]chan string{}, registrations: map[string]bool{}}
}
func (f *openCodeFixture) event(kind, session string, data map[string]any) {
	data["sessionID"] = session
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, stream := range f.streams {
		stream <- map[string]any{"id": "evt_" + newID(), "type": kind, "data": data}
	}
}
func (f *openCodeFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	user, password, ok := r.BasicAuth()
	if !ok || user != "opencode" || password != f.password {
		w.WriteHeader(401)
		return
	}
	reply := func(value any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	}
	path := r.URL.Path
	switch {
	case path == "/api/info":
		version := bindings()[OpenCode].Version
		if os.Getenv("FIXTURE_BAD_VERSION") == "1" {
			version = "0.0.0"
		}
		reply(map[string]any{"version": version, "pid": os.Getpid()})
	case path == "/api/event":
		f.mu.Lock()
		streamID := f.streamID
		f.streamID++
		stream := make(chan map[string]any, 256)
		f.streams[streamID] = stream
		f.mu.Unlock()
		defer func() { f.mu.Lock(); delete(f.streams, streamID); f.mu.Unlock() }()
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"id\":\"evt_connected\",\"type\":\"server.connected\",\"data\":{\"stream\":\"fixture\"}}\n\n")
		w.(http.Flusher).Flush()
		for {
			select {
			case e := <-stream:
				data, _ := json.Marshal(e)
				fmt.Fprintf(w, "data: %s\n\n", data)
				w.(http.Flusher).Flush()
				if e["type"] == "fixture.disconnect" {
					return
				}
			case <-r.Context().Done():
				return
			}
		}
	case path == "/api/session" && r.Method == "POST":
		var body struct {
			Location struct{ Directory string }
			Model    map[string]string
			Agent    string
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Location.Directory == "" {
			w.WriteHeader(400)
			return
		}
		id := "ses_" + newID()
		s := &openCodeFixtureSession{id: id, cost: USD(0), done: make(chan struct{})}
		close(s.done)
		f.mu.Lock()
		f.sessions[id] = s
		f.mu.Unlock()
		writeOpenCodeFixtureSession(id, 0)
		reply(map[string]any{"data": map[string]any{"id": id, "cost": 0}})
	case path == "/api/session" && r.Method == "GET":
		f.mu.Lock()
		children := []any{}
		for _, s := range f.sessions {
			if s.parentID != "" && s.parentID == r.URL.Query().Get("parentID") {
				children = append(children, map[string]any{"id": s.id, "cost": s.cost})
			}
		}
		f.mu.Unlock()
		reply(map[string]any{"data": children, "cursor": map[string]any{}})
	case path == "/api/agent":
		reply(map[string]any{"data": []any{map[string]any{"id": "build"}}})
	case path == "/api/model":
		reply(map[string]any{"data": []any{map[string]any{"id": "model", "providerID": "test", "variants": []any{}}}})
	case strings.HasPrefix(path, "/api/experimental/mcp/"):
		if os.Getenv("FIXTURE_NO_MCP") == "1" {
			w.WriteHeader(404)
			return
		}
		if r.Method == "PUT" {
			var body struct {
				Config struct {
					URL     string
					Headers map[string]string
				}
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.mu.Lock()
			f.registrations[path] = true
			f.endpoint = body.Config.URL
			f.token = strings.TrimPrefix(body.Config.Headers["Authorization"], "Bearer ")
			for _, s := range f.sessions {
				if s.endpoint == "" {
					s.endpoint = f.endpoint
					s.token = f.token
					break
				}
			}
			f.mu.Unlock()
		}
		if r.Method == "DELETE" {
			f.mu.Lock()
			delete(f.registrations, path)
			f.mu.Unlock()
		}
		w.WriteHeader(204)
	default:
		parts := strings.Split(strings.Trim(path, "/"), "/")
		var id, operation string
		if len(parts) >= 3 && parts[0] == "api" && parts[1] == "session" {
			id = parts[2]
			if len(parts) > 3 {
				operation = parts[3]
			}
		}
		if len(parts) >= 5 && parts[1] == "experimental" && parts[2] == "session" {
			id, operation = parts[3], parts[4]
		}
		f.mu.Lock()
		s := f.sessions[id]
		f.mu.Unlock()
		if s == nil {
			w.WriteHeader(404)
			return
		}
		switch operation {
		case "":
			f.mu.Lock()
			defer f.mu.Unlock()
			if r.Method == "DELETE" {
				delete(f.sessions, id)
				w.WriteHeader(204)
				return
			}
			reply(map[string]any{"data": map[string]any{"id": id, "cost": s.cost, "parentID": s.parentID}})
		case "prompt":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if capture := os.Getenv("FIXTURE_CONTENT_CAPTURE"); capture != "" {
				file, _ := os.OpenFile(capture, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
				data, _ := json.Marshal(body)
				_ = json.NewEncoder(file).Encode(contentCapture{Blocks: data})
				file.Close()
			}
			prompt, _ := body["text"].(string)
			promptID, _ := body["id"].(string)
			f.mu.Lock()
			s.turns++
			turn := s.turns
			s.done = make(chan struct{})
			s.finishing = false
			s.prompt = prompt
			s.promptID = promptID
			f.mu.Unlock()
			writeOpenCodeFixtureSession(id, turn)
			if prompt == "uncertain-submit" {
				connection, _, _ := w.(http.Hijacker).Hijack()
				connection.Close()
				return
			}
			reply(map[string]any{"data": map[string]any{"id": promptID, "type": "user"}})
			go f.run(r.Context(), s, prompt, promptID, turn)
		case "wait":
			f.mu.Lock()
			done := s.done
			f.mu.Unlock()
			select {
			case <-done:
				w.WriteHeader(204)
			case <-r.Context().Done():
			}
		case "interrupt":
			f.mu.Lock()
			ignore := s.prompt == "ignore-cancel"
			f.mu.Unlock()
			reply(map[string]bool{"interrupted": true})
			if !ignore {
				f.finish(s, "session.execution.interrupted")
			}
		case "permission":
			var body struct{ Decision string }
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.mu.Lock()
			ch := f.permissions[id]
			f.mu.Unlock()
			if ch != nil {
				ch <- body.Decision
			}
			w.WriteHeader(204)
		case "form":
			var body struct{ Answer map[string]any }
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.mu.Lock()
			ch := f.permissions[id]
			f.mu.Unlock()
			if ch != nil {
				if r.Method == "DELETE" {
					ch <- "cancelled"
				} else {
					value := body.Answer["language"]
					if value == nil {
						value = body.Answer["q0"]
					}
					switch answer := value.(type) {
					case string:
						ch <- answer
					case []any:
						ch <- fmt.Sprint(answer)
					}
				}
			}
			w.WriteHeader(204)
		case "instructions":
			w.WriteHeader(204)
		default:
			w.WriteHeader(404)
		}
	}
}
func (f *openCodeFixture) finish(s *openCodeFixtureSession, kind string) {
	f.finishData(s, kind, map[string]any{})
}
func (f *openCodeFixture) finishData(s *openCodeFixtureSession, kind string, data map[string]any) {
	f.mu.Lock()
	select {
	case <-s.done:
		f.mu.Unlock()
		return
	default:
	}
	if s.finishing {
		f.mu.Unlock()
		return
	}
	s.finishing = true
	f.mu.Unlock()
	f.event(kind, s.id, data)
	f.mu.Lock()
	close(s.done)
	f.mu.Unlock()
}
func (f *openCodeFixture) run(_ context.Context, s *openCodeFixtureSession, prompt, promptID string, turn int) {
	id := s.id
	f.event("session.execution.started", id, map[string]any{})
	f.event("session.inbox.delivered", id, map[string]any{"inboxID": promptID})
	f.event("session.instructions.updated", id, map[string]any{"delta": map[string]any{}})
	f.event("session.instructions.updated", "ses_foreign", map[string]any{"delta": map[string]any{"entry": "removed"}})
	if prompt == "auth-error" {
		f.finishData(s, "session.execution.failed", map[string]any{"error": map[string]any{"type": "provider.auth", "message": "secret-provider-error"}})
		return
	}
	f.mu.Lock()
	endpoint, token := s.endpoint, s.token
	f.mu.Unlock()
	text := openCodeFixturePrompt(prompt, endpoint, token, id)
	interactionSession := id
	if prompt == "child-approval" || prompt == "child-question" {
		interactionSession = "ses_" + newID()
		child := &openCodeFixtureSession{id: interactionSession, parentID: id, cost: USD(0), done: make(chan struct{})}
		close(child.done)
		f.mu.Lock()
		f.sessions[interactionSession] = child
		f.mu.Unlock()
		// Deliberately omit session.created: descendants can predate the turn.
	}
	if prompt == "approval" || prompt == "child-approval" {
		ch := make(chan string, 1)
		f.mu.Lock()
		f.permissions[interactionSession] = ch
		f.mu.Unlock()
		f.event("permission.asked", interactionSession, map[string]any{"id": "per_fixture", "action": "read", "resources": []string{"fixture"}})
		text = <-ch
	}
	if prompt == "native-question" || prompt == "native-multi-question" || prompt == "child-question" {
		ch := make(chan string, 1)
		f.mu.Lock()
		f.permissions[interactionSession] = ch
		f.mu.Unlock()
		kind := "string"
		if prompt == "native-multi-question" {
			kind = "multiselect"
		}
		// Pinned built-in question.toField omits required and always permits custom.
		f.event("form.created", interactionSession, map[string]any{"form": map[string]any{"id": "frm_native", "sessionID": interactionSession, "title": "Questions", "fields": []any{map[string]any{"key": "q0", "type": kind, "title": "Language?", "description": "Which language?", "custom": true, "options": []any{map[string]any{"value": "Go", "label": "Go", "description": "Use Go"}}}}}})
		text = <-ch
	}
	f.event("session.text.delta", "ses_child", map[string]any{"assistantMessageID": "msg_child", "ordinal": 0, "delta": "secret-child"})
	f.event("session.reasoning.delta", id, map[string]any{"delta": "secret-thinking"})
	f.event("session.tool.success", id, map[string]any{"id": "private-call", "content": []any{map[string]any{"text": "secret-tool"}}})
	f.mu.Lock()
	s.cost = nil
	if prompt != "no-cost" {
		s.cost = USD(float64(turn) * .01)
	}
	cost := s.cost
	f.mu.Unlock()
	f.event("session.usage.updated", id, map[string]any{"cost": cost, "tokens": map[string]any{"input": 999999}})
	answer := id + ":" + strconv.Itoa(turn) + ":" + text
	if prompt == "out-of-order" {
		f.event("session.text.delta", id, map[string]any{"assistantMessageID": "msg_" + strconv.Itoa(turn), "ordinal": 1, "delta": "second"})
		answer = "first"
	}
	f.event("session.text.delta", id, map[string]any{"assistantMessageID": "msg_" + strconv.Itoa(turn), "ordinal": 0, "delta": answer})
	if prompt == "wait" || prompt == "ignore-cancel" {
		return
	}
	f.event("session.text.ended", id, map[string]any{"assistantMessageID": "msg_" + strconv.Itoa(turn), "ordinal": 0, "text": answer})
	f.event("session.step.ended", id, map[string]any{"assistantMessageID": "msg_" + strconv.Itoa(turn), "tokens": map[string]any{"input": 100, "output": 20, "reasoning": 5, "cache": map[string]int{"read": 10, "write": 0}}, "cost": .01})
	if prompt == "fail-after-usage" {
		f.finishData(s, "session.execution.failed", map[string]any{"error": map[string]any{"type": "provider.transport", "message": "secret-provider-failure"}})
		return
	}
	if prompt == "disconnect" {
		f.event("fixture.disconnect", id, map[string]any{})
		return
	}
	f.finish(s, "session.execution.succeeded")
}

func openCodeFixturePrompt(prompt, endpoint, token, session string) string {
	if prompt != "tool" && prompt != "input" && prompt != "invalid-tool" {
		return fixturePrompt(prompt, endpoint, token, func(any) {})
	}
	name, args := "add", json.RawMessage(`{"a":20,"b":22}`)
	if prompt == "input" {
		name = "request_input"
		args = json.RawMessage(`{"question":"Which language?"}`)
	}
	if prompt == "invalid-tool" {
		args = json.RawMessage(`{"a":"bad","b":22}`)
	}
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": name, "arguments": args, "_meta": map[string]string{"ai.opencode/sessionID": session}}})
	request, _ := http.NewRequest("POST", endpoint, strings.NewReader(string(body)))
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "MCP failed"
	}
	defer response.Body.Close()
	var result struct {
		Result struct {
			Content []struct{ Text string }
			IsError bool
		}
	}
	_ = json.NewDecoder(response.Body).Decode(&result)
	if result.Result.IsError {
		return "tool-error"
	}
	if len(result.Result.Content) > 0 {
		return result.Result.Content[0].Text
	}
	return "empty MCP result"
}
