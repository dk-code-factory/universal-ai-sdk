package agents

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ClaudeBridgeProtocol identifies this repository's wrapper, not an Anthropic
// network server. The wrapped application remains pinned Claude Code 2.1.337.
const ClaudeBridgeProtocol = "universal-claude-stream-v1"

// ClaudeServer selects a caller-managed ClaudeService. Empty Endpoint uses an
// SDK-owned authenticated loopback service. Credentials and native state belong
// to the service runtime; client Env is never sent over the network.
type ClaudeServer struct {
	Endpoint    string
	BearerToken string
	// ForwardTools makes the authenticated Go MCP URL reachable from the service.
	// Required for tools on a remote host. Its cleanup belongs to this agent.
	ForwardTools func(context.Context, string) (string, func(), error)
}

type claudeBridgeStart struct {
	Protocol     string      `json:"protocol"`
	Config       AgentConfig `json:"config"`
	Billing      BillingMode `json:"billing"`
	ToolsURL     string      `json:"toolsURL,omitempty"`
	ToolsToken   string      `json:"toolsToken,omitempty"`
	Source       string      `json:"source,omitempty"`
	Conversation string      `json:"conversation,omitempty"`
}

type claudeBridgeReady struct {
	Protocol string    `json:"protocol"`
	Version  string    `json:"version"`
	ID       string    `json:"id"`
	Error    ErrorKind `json:"error,omitempty"`
}

type claudeBridgeSession struct {
	ws           *websocket.Conn
	done         chan struct{}
	stop         func()
	conversation string // observed native main-conversation identity
}

// ClaudeService is the repository-owned HTTP/WebSocket wrapper around the
// official CLI SDK stream-json interface. One authenticated connection owns one
// fresh native process. It has no reconnect/resume facility. Close must be called
// before the hosting process exits; http.Server.Shutdown alone does not close
// upgraded connections. Runtime and configuration are immutable during use.
type ClaudeService struct {
	// MaxInputBytes optionally bounds each authenticated client message,
	// including startup. Nonpositive values preserve the existing unbounded
	// native stdin input contract. This is independent of MaxEventBytes, which
	// bounds native output; admitted content can expand during JSON encoding.
	// Configure before serving and do not mutate during use.
	MaxInputBytes int64
	runtime       *SDKRuntime
	token         string
	maximum       int
	mu            sync.Mutex
	closed        bool
	sessions      map[string]*claudeBridgeSession
	// Owned local services reuse startup's already verified runtime and lease.
	launch func(context.Context, claudeBridgeStart) (*connection, error)
}

// NewClaudeService packages the bridge as an http.Handler. Mount it at the root
// of a dedicated private server; authenticate every route, including readiness.
// The bearer grants native code execution with this runtime's OS authority.
// maxConversations is a positive finite admission limit, not a turn queue.
func NewClaudeService(runtime *SDKRuntime, bearerToken string, maxConversations int) (*ClaudeService, error) {
	if runtime == nil || len(bearerToken) < 32 || strings.ContainsAny(bearerToken, "\r\n") || maxConversations < 1 {
		return nil, typed(ErrUnsupportedFeature, "Claude service requires a runtime, a private token of at least 32 bytes and a positive conversation limit")
	}
	return &ClaudeService{runtime: runtime, token: bearerToken, maximum: maxConversations, sessions: make(map[string]*claudeBridgeSession)}, nil
}

func (s *ClaudeService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method == "GET" && r.URL.Path == "/v1/ready" {
		s.mu.Lock()
		closed := s.closed
		s.mu.Unlock()
		if closed {
			http.Error(w, "closed", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(claudeBridgeReady{Protocol: ClaudeBridgeProtocol, Version: bindings()[Claude].Version})
		return
	}
	if r.Method == "DELETE" && strings.HasPrefix(r.URL.Path, "/v1/conversations/") {
		id := strings.TrimPrefix(r.URL.Path, "/v1/conversations/")
		s.mu.Lock()
		session := s.sessions[id]
		s.mu.Unlock()
		if session != nil {
			s.mu.Lock()
			stop := session.stop
			ws := session.ws
			s.mu.Unlock()
			if ws != nil {
				_ = ws.Close()
			}
			if stop != nil {
				go stop()
			}
			select {
			case <-session.done:
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != "GET" || r.URL.Path != "/v1/conversations" || r.URL.RawQuery != "" {
		http.NotFound(w, r)
		return
	}
	if !contains(websocket.Subprotocols(r), ClaudeBridgeProtocol) {
		http.Error(w, "unsupported bridge protocol", http.StatusUpgradeRequired)
		return
	}
	// Reserve admission before upgrade, including slow or failed handshakes.
	id := newID()
	sessionContext, cancelSession := context.WithCancel(r.Context())
	defer cancelSession()
	session := &claudeBridgeSession{done: make(chan struct{}), stop: cancelSession}
	s.mu.Lock()
	if s.closed || len(s.sessions) >= s.maximum {
		s.mu.Unlock()
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	s.sessions[id] = session
	s.mu.Unlock()
	defer func() { s.mu.Lock(); delete(s.sessions, id); close(session.done); s.mu.Unlock() }()
	upgrader := websocket.Upgrader{Subprotocols: []string{ClaudeBridgeProtocol}, HandshakeTimeout: 5 * time.Second}
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	s.mu.Lock()
	session.ws = ws
	closed := s.closed
	s.mu.Unlock()
	defer ws.Close()
	if closed {
		return
	}
	maximum := s.runtime.MaxEventBytes
	if maximum <= 0 {
		maximum = 16 << 20
	}
	ws.SetReadLimit(s.MaxInputBytes)
	_ = ws.SetReadDeadline(time.Now().Add(30 * time.Second))
	kind, data, err := ws.ReadMessage()
	var start claudeBridgeStart
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err != nil || kind != websocket.TextMessage || !json.Valid(data) || decoder.Decode(&start) != nil || start.Protocol != ClaudeBridgeProtocol || start.Config.Provider != Claude {
		return
	}
	if start.Billing == "" || start.Billing == UnknownBilling {
		start.Billing = Subscription
	}
	start.Config.Billing = start.Billing
	if err = validateNative(start.Config); err != nil {
		claudeBridgeStartFailure(ws, err)
		return
	}
	if start.Source != "" && s.launch == nil {
		s.mu.Lock()
		owned := false
		for _, active := range s.sessions {
			if active.conversation == start.Source {
				owned = true
				break
			}
		}
		s.mu.Unlock()
		if !owned || start.Conversation == "" {
			return
		}
	} else if start.Source == "" && start.Conversation != "" {
		return
	}
	startup, cancel := context.WithTimeout(sessionContext, 30*time.Second)
	defer cancel()
	var process *connection
	if s.launch != nil {
		process, err = s.launch(startup, start)
	} else {
		process, err = s.launchNative(startup, start)
	}
	if err != nil {
		claudeBridgeStartFailure(ws, err)
		return
	}
	s.mu.Lock()
	session.stop = func() { cancelSession(); process.close() }
	closed = s.closed
	s.mu.Unlock()
	// The readiness envelope is the sole write before the forwarding reader.
	_ = ws.SetWriteDeadline(time.Now().Add(30 * time.Second))
	readyErr := ws.WriteJSON(claudeBridgeReady{Protocol: ClaudeBridgeProtocol, Version: bindings()[Claude].Version, ID: id})
	// The raw forwarding reader owns done; process.close joins it after killing
	// the complete process group. No parsed frame or callback runs on the server.
	go func() {
		defer close(process.done)
		defer ws.Close()
		scanner := bufio.NewScanner(process.stdout)
		scanner.Buffer(make([]byte, min(64<<10, maximum)), maximum)
		for scanner.Scan() {
			frame := scanner.Bytes()
			var identity struct {
				Type    string  `json:"type"`
				Subtype string  `json:"subtype"`
				Session string  `json:"session_id"`
				Parent  *string `json:"parent_tool_use_id"`
			}
			if json.Unmarshal(frame, &identity) != nil {
				_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseProtocolError, "invalid native frame"), time.Now().Add(time.Second))
				return
			}
			if identity.Type == "system" && identity.Subtype == "init" && identity.Parent == nil {
				s.mu.Lock()
				if session.conversation == "" {
					session.conversation = identity.Session
				}
				s.mu.Unlock()
			}
			_ = ws.SetWriteDeadline(time.Now().Add(30 * time.Second))
			if ws.WriteMessage(websocket.TextMessage, frame) != nil {
				return
			}
		}
		if scanner.Err() != nil {
			_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseProtocolError, "native read failed or frame exceeded limit"), time.Now().Add(time.Second))
		}
	}()
	if readyErr != nil || closed {
		process.close()
		return
	}
	// Keep the sole socket reader independent of native stdin backpressure.
	// A full bounded backlog fails the conversation instead of preventing that
	// reader from observing disconnect. The writer preserves frame order.
	inputs := make(chan []byte, 256)
	inputDone := make(chan struct{})
	go func() {
		defer close(inputDone)
		defer ws.Close()
		for {
			select {
			case frame := <-inputs:
				if _, err := process.stdin.Write(frame); err != nil {
					return
				}
			case <-process.ctx.Done():
				return
			}
		}
	}()
	defer func() {
		// Closing stdin and killing the group unblocks an in-flight pipe write.
		// Join both forwarding directions before releasing the admission slot.
		process.close()
		<-inputDone
	}()
	_ = ws.SetReadDeadline(time.Time{})
	for {
		kind, frame, err := ws.ReadMessage()
		if err != nil || kind != websocket.TextMessage || !json.Valid(frame) {
			return
		}
		// A frame is a single JSON value; never permit newline injection into the
		// native line protocol. Marshal RawMessage compacts formatting.
		compact, err := json.Marshal(json.RawMessage(frame))
		if err != nil {
			return
		}
		select {
		case inputs <- append(compact, '\n'):
		default:
			_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "native input backlog exceeded"), time.Now().Add(time.Second))
			return
		}
	}

}

func claudeBridgeStartFailure(ws *websocket.Conn, err error) {
	kind := ErrUnavailable
	var failure *Error
	if errors.As(err, &failure) {
		kind = failure.Kind
	}
	_ = ws.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_ = ws.WriteJSON(claudeBridgeReady{Protocol: ClaudeBridgeProtocol, Version: bindings()[Claude].Version, Error: kind})
}

func (s *ClaudeService) launchNative(ctx context.Context, start claudeBridgeStart) (*connection, error) {
	env, err := s.runtime.environment(Claude, start.Billing)
	if err != nil {
		return nil, err
	}
	if err = billingConflict(Claude, start.Billing, env); err != nil {
		return nil, err
	}
	executable, err := s.runtime.executable(ctx, Claude, env)
	if err != nil {
		return nil, err
	}
	if err = nativeAuthStatus(ctx, executable, Claude, env, start.Billing); err != nil {
		return nil, err
	}
	return launchClaudeBridge(executable, env, start, s.runtime.MaxEventBytes)
}

func launchClaudeBridge(executable string, env []string, start claudeBridgeStart, maximum int, leases ...*os.File) (*connection, error) {
	tools := &toolEndpoint{url: start.ToolsURL, token: start.ToolsToken}
	if start.ToolsURL != "" {
		if err := validateClaudeToolsURL(start.ToolsURL); err != nil || start.ToolsToken == "" {
			return nil, typed(ErrUnsupportedFeature, "invalid Claude bridge MCP endpoint")
		}
		// arguments only needs the existence of registered tools here. Native
		// discovery fetches the real catalog from the authenticated client URL.
		tools.config.Tools = []Tool{{Name: "bridge"}}
	}
	n := &nativeAgent{config: start.Config, tools: tools}
	args := n.arguments(env)
	if start.Source != "" {
		args = append(args, "--resume", start.Source, "--fork-session", "--session-id", start.Conversation)
	}
	return openNativeProcess(executable, args, env, start.Config.Directory, false, maximum, nil, leases...)
}

// Close seals admission, terminates every owned conversation and joins physical
// process cleanup. A context timeout is an uncertain shutdown, never settlement.
func (s *ClaudeService) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	sessions := make([]*claudeBridgeSession, 0, len(s.sessions))
	for _, session := range s.sessions {
		sessions = append(sessions, session)
		if session.ws != nil {
			_ = session.ws.Close()
		}
	}
	s.mu.Unlock()
	for _, session := range sessions {
		s.mu.Lock()
		stop := session.stop
		s.mu.Unlock()
		if stop != nil {
			go stop()
		}
		select {
		case <-session.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// Avoid retaining protocol bodies or native diagnostics in transport errors.
func claudeBridgeHTTPClient() *http.Client {
	return &http.Client{Transport: &http.Transport{Proxy: nil}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Timeout: 35 * time.Second}
}

var _ http.Handler = (*ClaudeService)(nil)
