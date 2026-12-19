package agents

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// OpenCodeServer selects an explicitly caller-managed OpenCode 2.5.1 server.
// Empty Endpoint starts a private server. Password authenticates every HTTP/SSE
// request as the native username "opencode". Remote endpoints require HTTPS.
// The caller owns the server, configuration, credentials and working directory.
type OpenCodeServer struct {
	Endpoint, Password string
	// ForwardTools exposes the authenticated local Go MCP endpoint to a remote
	// server, e.g. through a caller-managed reverse tunnel. The returned URL must
	// use HTTPS or literal loopback HTTP. Cleanup follows this agent's lifetime.
	ForwardTools func(context.Context, string) (string, func(), error)
}

type openCodeHTTP struct {
	base              string
	password          string
	client            *http.Client
	conn              *connection
	mu                sync.Mutex
	body              io.ReadCloser
	cwd, session, mcp string
	hasChildren       bool
	borrowed          bool
	idleInteractions  chan struct{}
	idleWorkers       sync.WaitGroup
}

func validateOpenCodeServer(config OpenCodeServer) error {
	if config.Endpoint == "" {
		if config.Password != "" || config.ForwardTools != nil {
			return typed(ErrOwnershipConflict, "OpenCode server options require an endpoint")
		}
		return nil
	}
	u, err := url.Parse(config.Endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" {
		return typed(ErrUnsupportedFeature, "invalid OpenCode server endpoint")
	}
	if !openCodeLoopback(u.Hostname()) && u.Scheme != "https" {
		return typed(ErrUnsupportedFeature, "remote OpenCode endpoints require HTTPS")
	}
	if config.Password == "" {
		return typed(ErrAuthenticationRequired, "OpenCode endpoint requires an explicit password")
	}
	return nil
}
func openCodeLoopback(host string) bool { ip := net.ParseIP(host); return ip != nil && ip.IsLoopback() }

func (h *openCodeHTTP) do(ctx context.Context, method, path string, payload any) (*http.Response, error) {
	var input io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, typed(ErrProtocolFailure, "cannot encode OpenCode request")
		}
		input = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, h.base+path, input)
	if err != nil {
		return nil, typed(ErrProtocolFailure, "invalid OpenCode request")
	}
	req.SetBasicAuth("opencode", h.password)
	req.Header.Set("Content-Type", "application/json")
	if path == "/api/event" {
		req.Header.Set("Accept", "text/event-stream")
	}
	res, err := h.client.Do(req)
	if err != nil {
		return nil, typed(ErrConversationLost, "OpenCode request uncertain; start a new agent explicitly")
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		if res.StatusCode == 404 || res.StatusCode == 409 {
			body, readErr := io.ReadAll(io.LimitReader(res.Body, int64(h.conn.maximum)+1))
			if readErr == nil && len(body) <= h.conn.maximum && openCodeInteractionSettled(method, path, res.StatusCode, body) {
				res.Body.Close()
				res.Body = io.NopCloser(strings.NewReader(""))
				return res, nil
			}
		}
		res.Body.Close()
		if res.StatusCode == 401 {
			return nil, typed(ErrAuthenticationRequired, "OpenCode server authentication failed")
		}
		return nil, typed(ErrProtocolFailure, "OpenCode API request failed; conversation cannot continue")
	}
	return res, nil
}

func openCodeInteractionSettled(method, path string, status int, body []byte) bool {
	u, err := url.Parse(path)
	if err != nil {
		return false
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) < 5 || parts[0] != "api" || parts[1] != "session" {
		return false
	}
	var native struct {
		Tag       string  `json:"_tag"`
		ID        string  `json:"id"`
		RequestID string  `json:"requestID"`
		Message   *string `json:"message"`
	}
	if json.Unmarshal(body, &native) != nil || native.Message == nil {
		return false
	}
	if method == "POST" && len(parts) == 6 && parts[3] == "permission" && parts[5] == "reply" {
		return status == 404 && native.Tag == "PermissionNotFoundError" && native.RequestID == parts[4]
	}
	if parts[3] == "form" && ((method == "DELETE" && len(parts) == 5) || (method == "POST" && len(parts) == 6 && parts[5] == "reply")) {
		return native.ID == parts[4] && ((status == 404 && native.Tag == "FormNotFoundError") || (status == 409 && native.Tag == "FormAlreadySettledError"))
	}
	return false
}
func (h *openCodeHTTP) request(ctx context.Context, method, path string, payload, result any) error {
	if h.conn.ctx.Err() != nil {
		return h.conn.failure()
	}
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(h.conn.ctx, cancel)
	defer stop()
	return h.requestDetached(requestCtx, method, path, payload, result)
}

// Only bounded ownership cleanup may issue requests after connection loss.
func (h *openCodeHTTP) requestDetached(ctx context.Context, method, path string, payload, result any) error {
	res, err := h.do(ctx, method, path, payload)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, int64(h.conn.maximum)+1))
	if err != nil || len(data) > h.conn.maximum {
		return typed(ErrProtocolFailure, "invalid or oversized OpenCode response")
	}
	if result != nil && json.Unmarshal(data, result) != nil {
		return typed(ErrProtocolFailure, "malformed OpenCode response")
	}
	return nil
}

func (r *SDKRuntime) openOpenCodeConnection(ctx context.Context, executable string, env []string, config AgentConfig) (_ *connection, _ *openCodeHTTP, err error) {
	c := newConnection(false, r.MaxEventBytes, nil)
	stopStartup := context.AfterFunc(ctx, c.cancel)
	defer stopStartup()
	h := &openCodeHTTP{borrowed: r.OpenCodeServer.Endpoint != "", base: strings.TrimRight(r.OpenCodeServer.Endpoint, "/"), password: r.OpenCodeServer.Password, conn: c, client: &http.Client{Transport: &http.Transport{Proxy: nil, IdleConnTimeout: 30 * time.Second}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	h.idleInteractions = make(chan struct{}, 64)
	defer func() {
		if err != nil {
			if c.cmd != nil && c.cmd.Process == nil {
				c.cmd = nil
			}
			c.close()
		}
	}()
	// Until the event reader starts, the initialization goroutine owns done/events.
	readerStarted := false
	defer func() {
		if !readerStarted {
			close(c.events)
			close(c.done)
		}
	}()
	c.httpClose = func() {
		h.mu.Lock()
		if h.body != nil {
			h.body.Close()
		}
		session := h.session
		h.mu.Unlock()
		h.idleWorkers.Wait()
		if h.borrowed && session != "" {
			// Closing an SSE socket does not stop a caller-managed execution.
			// Attempt interruption of only this controller's owned session;
			// failure keeps the conversation uncertain and is never replayed.
			stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = h.requestDetached(stopCtx, "POST", "/api/session/"+url.PathEscape(session)+"/interrupt", nil, nil)
			cancel()
		}
		h.client.CloseIdleConnections()
	}
	if h.base == "" {
		h.password = newID() + newID()
		c.cmd = exec.Command(executable, "serve", "--stdio", "--hostname", "127.0.0.1", "--port", "0")
		c.cmd.Env = mergeEnv(env, []string{"OPENCODE_PASSWORD=" + h.password, "OPENCODE_SERVER_PASSWORD=" + h.password})
		c.cmd.Dir = config.Directory
		c.cmd.Stderr = io.Discard
		if config.workspaceLease != nil {
			c.cmd.ExtraFiles = append(c.cmd.ExtraFiles, config.workspaceLease)
		}
		configureProcess(c.cmd)
		c.stdin, err = c.cmd.StdinPipe()
		if err != nil {
			return nil, nil, err
		}
		stdout, e := c.cmd.StdoutPipe()
		if e != nil {
			return nil, nil, e
		}
		c.stdout = stdout
		if err = c.cmd.Start(); err != nil {
			c.cmd = nil
			return nil, nil, typed(ErrUnavailable, "OpenCode server could not start")
		}
		go func() { _ = c.cmd.Wait(); close(c.exited) }()
		ready := make(chan string, 1)
		go func() {
			scan := bufio.NewScanner(stdout)
			scan.Buffer(make([]byte, 4096), 64<<10)
			for scan.Scan() {
				var v struct {
					URL string `json:"url"`
				}
				if json.Unmarshal(scan.Bytes(), &v) == nil && v.URL != "" {
					ready <- v.URL
					go func() { _, _ = io.Copy(io.Discard, stdout) }()
					return
				}
			}
			ready <- ""
		}()
		select {
		case h.base = <-ready:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
		u, e := url.Parse(h.base)
		if e != nil || u.Scheme != "http" || !openCodeLoopback(u.Hostname()) || u.Port() == "" || u.Path != "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, nil, typed(ErrProtocolFailure, "invalid OpenCode server readiness address")
		}
	}
	var info struct {
		Version string `json:"version"`
	}
	if err = h.request(ctx, "GET", "/api/info", nil, &info); err != nil {
		return nil, nil, err
	}
	if info.Version != bindings()[OpenCode].Version {
		return nil, nil, typed(ErrProtocolFailure, "unsupported OpenCode native API version")
	}
	var res *http.Response
	res, err = h.do(c.ctx, "GET", "/api/event", nil)
	if err != nil {
		return nil, nil, err
	}
	if !strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
		res.Body.Close()
		return nil, nil, typed(ErrProtocolFailure, "OpenCode event stream unavailable")
	}
	h.mu.Lock()
	h.body = res.Body
	h.mu.Unlock()
	connected := make(chan error, 1)
	readerStarted = true
	go h.readEvents(res.Body, connected)
	select {
	case err = <-connected:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		return nil, nil, err
	}
	return c, h, nil
}

func (h *openCodeHTTP) readEvents(body io.ReadCloser, ready chan<- error) {
	c := h.conn
	defer close(c.done)
	defer close(c.events)
	defer body.Close()
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 4096), c.maximum)
	var data strings.Builder
	connected := false
	fail := func() {
		err := typed(ErrConversationLost, "OpenCode event stream disconnected; start a new agent explicitly")
		if !connected {
			ready <- err
		}
		c.fail(err)
	}
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if data.Len() == 0 {
				continue
			}
			var e struct {
				ID, Type string
				Data     json.RawMessage
			}
			if json.Unmarshal([]byte(data.String()), &e) != nil || e.Type == "" {
				fail()
				return
			}
			data.Reset()
			if !connected {
				if e.Type != "server.connected" {
					fail()
					return
				}
				connected = true
				ready <- nil
				continue
			}
			select {
			case c.events <- wireFrame{Method: e.Type, Params: e.Data}:
			case <-c.ctx.Done():
				return
			default:
				c.fail(typed(ErrBackpressure, "OpenCode event backlog exceeded"))
				return
			}
		} else if strings.HasPrefix(line, "data:") {
			v := strings.TrimPrefix(line, "data:")
			v = strings.TrimPrefix(v, " ")
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			if data.Len()+len(v) > c.maximum {
				fail()
				return
			}
			data.WriteString(v)
		}
	}
	if c.ctx.Err() == nil {
		fail()
	}
}

func (n *nativeAgent) initOpenCode(ctx context.Context) error {
	h := n.openCode
	cwd, err := workingDirectory(n.config)
	if err != nil {
		return err
	}
	h.cwd = cwd
	payload := map[string]any{"location": map[string]string{"directory": cwd}}
	if agent := nativeString(n.config.Native, "agent"); agent != "" {
		payload["agent"] = agent
	}
	if n.config.Model != "" {
		model, err := openCodeModel(n.config.Model)
		if err != nil {
			return err
		}
		payload["model"] = model
	}
	var session struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err = h.request(ctx, "POST", "/api/session", payload, &session); err != nil {
		return err
	}
	if !strings.HasPrefix(session.Data.ID, "ses") || !privateNativeKey(session.Data.ID) {
		return typed(ErrProtocolFailure, "invalid OpenCode session identity")
	}
	n.conversation = session.Data.ID
	h.mu.Lock()
	h.session = session.Data.ID
	h.mu.Unlock()
	prior := n.cleanup
	n.cleanup = func() {
		defer h.client.CloseIdleConnections()
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// Only resources created by this controller are removed. The server is closed
		// separately by connection ownership, never by an API shutdown request.
		_ = h.requestDetached(cleanupCtx, "DELETE", "/api/session/"+url.PathEscape(h.session), nil, nil)
		if h.mcp != "" {
			_ = h.requestDetached(cleanupCtx, "DELETE", "/api/experimental/mcp/"+h.mcp+"?location[directory]="+url.QueryEscape(h.cwd), nil, nil)
		}
		if prior != nil {
			prior()
		}
	}
	locationQuery := "?location[directory]=" + url.QueryEscape(cwd)
	if n.config.Model != "" {
		selected, _ := openCodeModel(n.config.Model)
		var catalog struct {
			Data []struct {
				ID, ProviderID string
				Variants       []struct{ ID string }
			} `json:"data"`
		}
		if err = h.request(ctx, "GET", "/api/model"+locationQuery, nil, &catalog); err != nil {
			return err
		}
		found := false
		for _, model := range catalog.Data {
			if model.ID == selected["id"] && model.ProviderID == selected["providerID"] {
				found = selected["variant"] == ""
				for _, variant := range model.Variants {
					found = found || variant.ID == selected["variant"]
				}
			}
		}
		if !found {
			return typed(ErrModelUnavailable, "requested OpenCode model is absent from its native catalog")
		}
	}
	if agent := nativeString(n.config.Native, "agent"); agent != "" {
		var catalog struct {
			Data []struct{ ID string } `json:"data"`
		}
		if err = h.request(ctx, "GET", "/api/agent"+locationQuery, nil, &catalog); err != nil {
			return err
		}
		found := false
		for _, entry := range catalog.Data {
			found = found || entry.ID == agent
		}
		if !found {
			return typed(ErrModelUnavailable, "requested OpenCode agent is absent from its native catalog")
		}
	}
	if n.config.Instructions != "" && n.executable == "" {
		if err = h.request(ctx, "PUT", "/api/experimental/session/"+url.PathEscape(n.conversation)+"/instructions/entries/universal", map[string]any{"value": n.config.Instructions}, nil); err != nil {
			return err
		}
	}
	if len(n.tools.tools()) > 0 {
		toolsURL := n.tools.url
		u, _ := url.Parse(h.base)
		if server := n.openCodeServer; server.ForwardTools != nil {
			forwarded, release, e := server.ForwardTools(ctx, n.tools.url)
			previous := n.cleanup
			n.cleanup = func() {
				previous()
				if release != nil {
					release()
				}
			}
			if e != nil {
				return typed(ErrUnavailable, "OpenCode tool forwarding failed")
			}
			target, e := url.Parse(forwarded)
			if e != nil || target.Hostname() == "" || target.User != nil || target.RawQuery != "" || target.ForceQuery || target.Fragment != "" || (target.Scheme != "https" && (target.Scheme != "http" || !openCodeLoopback(target.Hostname()))) {
				return typed(ErrUnsupportedFeature, "invalid forwarded OpenCode tool URL")
			}
			toolsURL = forwarded
		} else if !openCodeLoopback(u.Hostname()) {
			return typed(ErrUnsupportedFeature, "remote OpenCode Go MCP requires ForwardTools")
		}

		h.mcp = "universal_" + newID()
		if err = h.request(ctx, "PUT", "/api/experimental/mcp/"+h.mcp+"?location[directory]="+url.QueryEscape(cwd), map[string]any{"config": map[string]any{"type": "remote", "url": toolsURL, "headers": map[string]string{"Authorization": "Bearer " + n.tools.token}, "oauth": false}}, nil); err != nil {
			return err
		}
	}
	n.promptImages, n.promptResources = true, true
	yes := true
	n.observeCapability(FeatureImages, &yes, "pinned PromptInput.files data URI schema; model acceptance unknown")
	n.observeCapability(FeatureResources, &yes, "pinned PromptInput.text/files schema")
	n.observeCapability(FeatureHTTPTools, &yes, "pinned experimental.mcp.add remote config")
	n.openCodeCost = USD(0)
	return nil
}
func openCodeModel(value string) (map[string]string, error) {
	provider, rest, ok := strings.Cut(value, "/")
	id, variant, hasVariant := strings.Cut(rest, "#")
	if !ok || provider == "" || id == "" || strings.Contains(provider, "#") || (hasVariant && (variant == "" || strings.Contains(variant, "#"))) {
		return nil, typed(ErrModelUnavailable, "invalid OpenCode model reference")
	}
	model := map[string]string{"providerID": provider, "id": id}
	if hasVariant {
		model["variant"] = variant
	}
	return model, nil
}

func openCodePrompt(input []map[string]any) map[string]any {
	var text strings.Builder
	files := []map[string]string{}
	for _, block := range input {
		switch block["type"] {
		case "text":
			text.WriteString(block["text"].(string))
		case "image":
			files = append(files, map[string]string{"uri": "data:" + block["mimeType"].(string) + ";base64," + block["data"].(string)})
		case "resource":
			r := block["resource"].(map[string]any)
			if t, ok := r["text"].(string); ok {
				text.WriteString(t)
			} else {
				files = append(files, map[string]string{"uri": "data:" + r["mimeType"].(string) + ";base64," + r["blob"].(string)})
			}
		}
	}
	result := map[string]any{"id": "msg_" + newID(), "text": text.String()}
	if len(files) > 0 {
		result["files"] = files
	}
	return result
}

func (h *openCodeHTTP) refreshChildCoverage(ctx context.Context) error {
	if h.childrenKnown() {
		return nil
	}
	var page struct {
		Data   []json.RawMessage     `json:"data"`
		Cursor struct{ Next string } `json:"cursor"`
	}
	if err := h.request(ctx, "GET", "/api/session?parentID="+url.QueryEscape(h.session)+"&limit=1", nil, &page); err != nil {
		return err
	}
	// A continuation without rows is incomplete coverage too. Either shape
	// conservatively forbids a parent-only partial cost snapshot.
	if len(page.Data) != 0 || page.Cursor.Next != "" {
		h.noteChildren()
	}
	return nil
}

func (h *openCodeHTTP) childrenKnown() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hasChildren
}
func (h *openCodeHTTP) noteChildren() {
	h.mu.Lock()
	h.hasChildren = true
	h.mu.Unlock()
}

// nativeCost reproduces the pinned client's recursive cost composition. Native
// session.cost excludes descendants. Every page/child is visited once; a missing,
// invalid or unbounded tree makes the whole snapshot unknown.
func (h *openCodeHTTP) nativeCost(ctx context.Context) (*float64, error) {
	var root struct {
		Data struct {
			Cost *float64 `json:"cost"`
		} `json:"data"`
	}
	if err := h.request(ctx, "GET", "/api/session/"+url.PathEscape(h.session), nil, &root); err != nil {
		return nil, err
	}
	total := root.Data.Cost
	if total == nil || !finite(*total) || *total < 0 {
		return nil, nil
	}
	value := *total
	type child struct {
		ID   string   `json:"id"`
		Cost *float64 `json:"cost"`
	}
	type listing struct {
		children []child
		valid    bool
		err      error
	}
	var reads atomic.Int32
	fetch := func(ctx context.Context, parent string) listing {
		result := listing{valid: true}
		cursor := ""
		pages := map[string]bool{}
		for {
			if reads.Add(1) > 4096 {
				return listing{}
			}
			path := "/api/session?parentID=" + url.QueryEscape(parent) + "&limit=100"
			if cursor != "" {
				path = "/api/session?cursor=" + url.QueryEscape(cursor) + "&limit=100"
			}
			var page struct {
				Data   []child `json:"data"`
				Cursor struct {
					Next string `json:"next"`
				} `json:"cursor"`
			}
			if err := h.request(ctx, "GET", path, nil, &page); err != nil {
				return listing{err: err}
			}
			if len(result.children)+len(page.Data) > 1024 {
				return listing{}
			}
			result.children = append(result.children, page.Data...)
			cursor = page.Cursor.Next
			if cursor == "" {
				return result
			}
			if pages[cursor] || len(pages) >= 1024 {
				return listing{}
			}
			pages[cursor] = true
		}
	}
	seen := map[string]bool{h.session: true}
	queue := []string{h.session}
	workCtx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	for len(queue) > 0 {
		// Match pinned native sibling traversal concurrency without changing
		// page/session bounds or counting a descendant more than once.
		count := min(4, len(queue))
		results := make(chan listing, count)
		for _, parent := range queue[:count] {
			workers.Add(1)
			go func(parent string) { defer workers.Done(); results <- fetch(workCtx, parent) }(parent)
		}
		queue = queue[count:]
		for i := 0; i < count; i++ {
			result := <-results
			if result.err != nil {
				return nil, result.err
			}
			if !result.valid {
				return nil, nil
			}
			if len(result.children) > 0 {
				h.noteChildren()
			}
			for _, child := range result.children {
				if !privateNativeKey(child.ID) || seen[child.ID] || len(seen) >= 1024 || child.Cost == nil || !finite(*child.Cost) || *child.Cost < 0 {
					return nil, nil
				}
				seen[child.ID] = true
				queue = append(queue, child.ID)
				value += *child.Cost
			}
		}
	}
	if !finite(value) {
		return nil, nil
	}
	return USD(value), nil
}

// The pinned native MCP client injects this session provenance outside model
// arguments. A borrowed server's owner is trusted; other sessions cannot borrow
// this agent's active Go handlers merely because MCP catalogs are location-wide.
func (h *openCodeHTTP) ownsSession(ctx context.Context, id string) bool {
	if ctx.Err() != nil || h.conn.ctx.Err() != nil {
		return false
	}
	h.mu.Lock()
	root := h.session
	h.mu.Unlock()
	if root == "" {
		return false
	}
	seen := map[string]bool{}
	for id != "" && len(seen) < 128 {
		if id == root {
			return true
		}
		if !strings.HasPrefix(id, "ses") || !privateNativeKey(id) || seen[id] {
			return false
		}
		seen[id] = true
		var info struct {
			Data struct {
				ParentID string `json:"parentID"`
			} `json:"data"`
		}
		if h.request(ctx, "GET", "/api/session/"+url.PathEscape(id), nil, &info) != nil {
			return false
		}
		id = info.Data.ParentID
	}
	return false
}
