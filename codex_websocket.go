package agents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// CodexServer connects each agent to a caller-managed, pinned Codex app-server.
// The caller owns its credentials, state, process and network access. An empty
// Endpoint selects a separate SDK-owned authenticated loopback server per agent.
// Configure this before use; do not mutate it while agents are alive.
type CodexServer struct {
	Endpoint string
	// BearerToken authenticates the WebSocket upgrade, independently of model
	// billing credentials. Remote endpoints require wss and a nonempty token.
	BearerToken string
	// ForwardTools optionally exposes the SDK's authenticated HTTP MCP endpoint
	// to a caller-managed server (for example through an SSH reverse tunnel).
	// Return its URL as seen by Codex and an optional cleanup function. Cleanup
	// runs on failed startup or agent close. No model/transport credentials are
	// passed to this hook. The URL must use HTTPS or a literal loopback HTTP host.
	ForwardTools func(context.Context, string) (string, func(), error)
}

func (r *SDKRuntime) borrowedCodex() bool { return r.CodexServer.Endpoint != "" }

func validateCodexServer(server CodexServer) error {
	if server.Endpoint == "" {
		if server.BearerToken != "" {
			return typed(ErrOwnershipConflict, "Codex bearer token requires a caller-managed endpoint")
		}
		return nil
	}
	u, err := url.Parse(server.Endpoint)
	if err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return typed(ErrUnsupportedFeature, "Codex endpoint must be a ws or wss URL without credentials, query or fragment")
	}
	ip := net.ParseIP(u.Hostname())
	loopback := ip != nil && ip.IsLoopback()
	// Resolve no hostnames for cleartext authorization: a DNS change must never
	// turn an accepted local endpoint into a remote plaintext credential sink.
	if !loopback && (u.Scheme != "wss" || server.BearerToken == "") {
		return typed(ErrUnsupportedFeature, "remote Codex endpoints require wss and a bearer token; use a literal loopback address for local ws")
	}
	if strings.ContainsAny(server.BearerToken, "\r\n") {
		return typed(ErrUnsupportedFeature, "invalid Codex bearer token")
	}
	return nil
}

// Only the initial connection to our newly spawned server is retried. Once a
// connection exists, no initialization, turn or callback is ever replayed.
func (r *SDKRuntime) openCodexConnection(ctx context.Context, executable string, env []string, cwd string, handler func(context.Context, wireFrame) (any, error), leases ...*os.File) (*connection, error) {
	if err := validateCodexServer(r.CodexServer); err != nil {
		return nil, err
	}
	server := r.CodexServer
	var command *exec.Cmd
	exited := make(chan struct{})
	if !r.borrowedCodex() {
		server.Endpoint = "ws://127.0.0.1:0"
		server.BearerToken = newID() + newID()
		digest := sha256.Sum256([]byte(server.BearerToken))
		command = exec.Command(executable, "app-server", "--listen", server.Endpoint, "--ws-auth", "capability-token", "--ws-token-sha256", hex.EncodeToString(digest[:]))
		command.Env, command.Dir = mergeEnv(env, []string{"NO_COLOR=1"}), cwd
		listener := &codexListenerAddress{ready: make(chan string, 1)}
		command.Stdout, command.Stderr = io.Discard, listener
		for _, lease := range leases {
			if lease != nil {
				command.ExtraFiles = append(command.ExtraFiles, lease)
			}
		}
		configureProcess(command)
		if err := command.Start(); err != nil {
			return nil, typed(ErrUnavailable, "start Codex WebSocket server failed")
		}
		go func() { _ = command.Wait(); close(exited) }()
		select {
		case server.Endpoint = <-listener.ready:
		case <-ctx.Done():
			killProcess(command)
			<-exited
			return nil, ctx.Err()
		case <-exited:
			killProcess(command)
			return nil, typed(ErrUnavailable, "Codex server exited before announcing its listener")
		}
	}
	cleanup := func() {
		if command != nil {
			terminateProcess(command)
			killProcess(command)
			<-exited
		}
	}
	headers := http.Header{}
	if server.BearerToken != "" {
		headers.Set("Authorization", "Bearer "+server.BearerToken)
	}
	// Avoid environment proxy settings for private credentials and loopback peers.
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	var stopHandshake func() bool
	dialer.NetDialContext = func(dialCtx context.Context, network, address string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(dialCtx, network, address)
		if err == nil {
			stopHandshake = context.AfterFunc(ctx, func() { _ = conn.Close() })
		}
		return conn, err
	}
	for {
		if err := ctx.Err(); err != nil {
			cleanup()
			return nil, err
		}
		if command != nil {
			select {
			case <-exited:
				cleanup()
				return nil, typed(ErrUnavailable, "Codex server exited before readiness")
			default:
			}
		}
		stopHandshake = nil
		ws, response, err := dialer.DialContext(ctx, server.Endpoint, headers)
		if stopHandshake != nil {
			stopHandshake()
		}
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		contextErr := ctx.Err()
		if deadline, ok := ctx.Deadline(); contextErr == nil && ok && !time.Now().Before(deadline) {
			contextErr = context.DeadlineExceeded
		}
		if contextErr != nil {
			if ws != nil {
				_ = ws.Close()
			}
			cleanup()
			return nil, contextErr
		}
		if err == nil {
			c := newConnection(true, r.MaxEventBytes, handler)
			c.omitJSONRPC = true
			c.ws, c.cmd, c.exited = ws, command, exited
			ws.SetReadLimit(int64(c.maximum))
			go c.readFrames(func() ([]byte, error) {
				kind, data, err := ws.ReadMessage()
				if err != nil {
					return nil, typed(ErrConversationLost, "Codex WebSocket disconnected or frame exceeded limit; submitted work is not replayed")
				}
				if kind != websocket.TextMessage {
					return nil, typed(ErrProtocolFailure, "Codex requires WebSocket text messages")
				}
				return data, nil
			})
			return c, nil
		}
		// Authentication, protocol and HTTP failures are terminal even at startup.
		if command == nil || response != nil {
			cleanup()
			return nil, typed(ErrUnavailable, "Codex WebSocket connection failed; check endpoint, TLS and transport authentication")
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			cleanup()
			return nil, ctx.Err()
		case <-exited:
			timer.Stop()
			cleanup()
			return nil, typed(ErrUnavailable, "Codex server exited before readiness")
		case <-timer.C:
		}
	}
}

// The pinned binary announces its port-zero listener on stderr. Retain only a
// validated loopback URL, never provider diagnostics. The buffer is strictly
// bounded and abandoned after the startup banner (also on oversized lines).
type codexListenerAddress struct {
	ready    chan string
	line     []byte
	finished bool
}

func (w *codexListenerAddress) Write(p []byte) (int, error) {
	for _, b := range p {
		if w.finished {
			break
		}
		if len(w.line) >= 4096 {
			w.line = nil
			w.finished = true
			break
		}
		if b != '\n' {
			w.line = append(w.line, b)
			continue
		}
		line := strings.TrimSpace(string(w.line))
		w.line = nil
		const prefix = "listening on: ws://127.0.0.1:"
		if strings.HasPrefix(line, prefix) {
			port, err := strconv.Atoi(strings.TrimPrefix(line, prefix))
			if err == nil && port > 0 && port <= 65535 {
				w.ready <- "ws://127.0.0.1:" + strconv.Itoa(port)
				w.finished = true
			}
		}
	}
	return len(p), nil
}

func (n *nativeAgent) forwardCodexTools(ctx context.Context, server CodexServer) error {
	n.codexToolsURL = n.tools.url
	if server.ForwardTools == nil || len(n.tools.tools()) == 0 {
		return nil
	}
	if !n.borrowedCodex {
		return typed(ErrOwnershipConflict, "Codex tool forwarding requires a caller-managed endpoint")
	}
	forwarded, cleanup, err := server.ForwardTools(ctx, n.tools.url)
	n.cleanup = cleanup
	if err != nil {
		return typed(ErrUnavailable, "Codex tool forwarding failed")
	}
	u, err := url.Parse(forwarded)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return typed(ErrUnsupportedFeature, "invalid forwarded Codex tool URL")
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "https" && (u.Scheme != "http" || ip == nil || !ip.IsLoopback()) {
		return typed(ErrUnsupportedFeature, "forwarded Codex tools require HTTPS or loopback HTTP")
	}
	n.codexToolsURL = forwarded
	return nil
}
