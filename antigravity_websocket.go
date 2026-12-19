package agents

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

func validateAntigravityServer(server AntigravityServer) error {
	if server.Endpoint == "" {
		if server.BearerToken != "" || server.ForwardTools != nil {
			return typed(ErrOwnershipConflict, "Antigravity bridge options require a caller-managed endpoint")
		}
		return nil
	}
	u, err := url.Parse(server.Endpoint)
	if err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Hostname() == "" || u.Path != "/v1/conversations" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return typed(ErrUnsupportedFeature, "Antigravity endpoint must be a ws or wss /v1/conversations URL without credentials, query or fragment")
	}
	ip := net.ParseIP(u.Hostname())
	if (ip == nil || !ip.IsLoopback()) && u.Scheme != "wss" {
		return typed(ErrUnsupportedFeature, "remote Antigravity bridges require wss; local ws requires a literal loopback address")
	}
	if len(server.BearerToken) < 32 || strings.ContainsAny(server.BearerToken, "\r\n") {
		return typed(ErrUnsupportedFeature, "Antigravity bridge requires a private bearer token of at least 32 bytes")
	}
	return nil
}

func validateAntigravityToolsURL(address string) error {
	u, err := url.Parse(address)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return typed(ErrUnsupportedFeature, "invalid forwarded Antigravity tool URL")
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "https" && (u.Scheme != "http" || ip == nil || !ip.IsLoopback()) {
		return typed(ErrUnsupportedFeature, "forwarded Antigravity tools require HTTPS or loopback HTTP")
	}
	return nil
}

func (r *SDKRuntime) openAntigravityConnection(ctx context.Context, n *nativeAgent, executable string, env []string, billing BillingMode, leases ...*os.File) (_ *connection, err error) {
	server := r.AntigravityServer
	var service *AntigravityService
	var listener net.Listener
	var host *http.Server
	owned := server.Endpoint == ""
	cleanup := func() error {
		if service != nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			err := service.Close(closeCtx)
			cancel()
			_ = host.Close()
			return err
		}
		return nil
	}
	defer func() {
		if err != nil {
			cleanup()
			if ctx.Err() != nil {
				err = ctx.Err()
			}
		}
	}()
	if owned {
		server.BearerToken = newID() + newID()
		service, err = NewAntigravityService(r, server.BearerToken, 1)
		if err != nil {
			return nil, err
		}
		service.launch = func(_ context.Context, start antigravityBridgeStart) (*connection, error) {
			return launchAntigravityBridge(executable, env, start, r.MaxEventBytes, leases...)
		}
		// Bind before dialing: readiness never depends on parsing CLI logs or
		// retrying requests that might already have created native work.
		listener, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			service = nil
			return nil, typed(ErrUnavailable, "Antigravity bridge listener unavailable")
		}
		host = &http.Server{Handler: service, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = host.Serve(listener) }()
		server.Endpoint = "ws://" + listener.Addr().String() + "/v1/conversations"
	}
	toolsURL := ""
	if len(n.tools.tools()) > 0 {
		toolsURL = n.tools.url
		u, _ := url.Parse(server.Endpoint)
		ip := net.ParseIP(u.Hostname())
		if !owned && (ip == nil || !ip.IsLoopback()) && server.ForwardTools == nil {
			return nil, typed(ErrUnsupportedFeature, "remote Antigravity bridge tools require ForwardTools")
		}
		if server.ForwardTools != nil {
			var release func()
			toolsURL, release, err = server.ForwardTools(ctx, toolsURL)
			n.cleanup = release
			if err != nil {
				return nil, typed(ErrUnavailable, "Antigravity tool forwarding failed")
			}
		}
		if err = validateAntigravityToolsURL(toolsURL); err != nil {
			return nil, err
		}
	}
	headers := http.Header{"Authorization": []string{"Bearer " + server.BearerToken}}
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second, Subprotocols: []string{AntigravityBridgeProtocol}}
	var stopHandshake func() bool
	dialer.NetDialContext = func(dialContext context.Context, network, address string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(dialContext, network, address)
		if err == nil {
			stopHandshake = context.AfterFunc(ctx, func() { _ = conn.Close() })
		}
		return conn, err
	}
	ws, response, dialErr := dialer.DialContext(ctx, server.Endpoint, headers)
	if stopHandshake != nil {
		stopHandshake()
	}
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if ctx.Err() != nil {
		if ws != nil {
			_ = ws.Close()
		}
		return nil, ctx.Err()
	}
	if dialErr != nil {
		return nil, typed(ErrUnavailable, "Antigravity bridge connection failed; check endpoint, TLS and transport authentication")
	}
	stop := context.AfterFunc(ctx, func() { _ = ws.Close() })
	defer stop()
	keep := false
	defer func() {
		if !keep {
			_ = ws.Close()
		}
	}()
	if ws.Subprotocol() != AntigravityBridgeProtocol {
		return nil, typed(ErrProtocolFailure, "Antigravity bridge protocol mismatch")
	}
	// The small bridge readiness envelope is independent of the caller's
	// native output frame bound, which is installed after the envelope.
	ws.SetReadLimit(64 << 10)
	_ = ws.SetWriteDeadline(time.Now().Add(30 * time.Second))
	start := antigravityBridgeStart{Protocol: AntigravityBridgeProtocol, Config: copyConfig(n.config), Billing: billing}
	// Handlers and tool definitions stay in Go; only endpoint credentials cross
	// this trusted transport. Native discovers its catalog using MCP.
	start.Config.Tools = nil
	if ws.WriteJSON(start) != nil {
		return nil, typed(ErrProtocolFailure, "Antigravity bridge startup write failed")
	}
	_ = ws.SetReadDeadline(time.Now().Add(30 * time.Second))
	kind, data, readErr := ws.ReadMessage()
	var ready antigravityBridgeReady
	if readErr != nil || kind != websocket.TextMessage || json.Unmarshal(data, &ready) != nil || ready.Protocol != AntigravityBridgeProtocol || ready.Version != bindings()[Antigravity].Version {
		return nil, typed(ErrProtocolFailure, "Antigravity bridge did not confirm the pinned protocol and fresh process")
	}
	if ready.Error != "" {
		return nil, typed(ready.Error, "Antigravity bridge startup failed; inspect the native application on the server")
	}
	if !privateNativeKey(ready.ID) {
		return nil, typed(ErrProtocolFailure, "Antigravity bridge did not confirm a fresh process handle")
	}
	_ = ws.SetReadDeadline(time.Time{})
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if ready.Directory == "" || (billing == API && ready.AuthMethod != "gemini-api-key" && ready.AuthMethod != "agent-platform") || (billing != API && ready.AuthMethod != "") {
		return nil, typed(ErrProtocolFailure, "Antigravity bridge did not confirm server authentication and workspace")
	}
	n.antigravityDirectory = ready.Directory
	n.antigravityAuthMethod = ready.AuthMethod
	n.antigravityToolsURL = toolsURL
	c := newConnection(true, r.MaxEventBytes, n.callback)
	c.ws = ws
	ws.SetReadLimit(int64(c.maximum))
	shutdownContext, cancelShutdown := context.WithCancel(context.Background())
	c.cancelClose = cancelShutdown
	base, _ := url.Parse(server.Endpoint)
	if base.Scheme == "wss" {
		base.Scheme = "https"
	} else {
		base.Scheme = "http"
	}
	base.Path = "/v1/conversations/" + ready.ID
	c.httpClose = func() {
		// Disconnect first. The service socket reader remains independent of
		// native stdin writes and joins both forwarding directions on disconnect.
		_ = ws.Close()
		defer cancelShutdown()
		// DELETE acknowledges physical process cleanup. Failure still poisons the
		// local conversation; it never licenses replay or successful settlement.
		closeCtx, cancel := context.WithTimeout(shutdownContext, 35*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(closeCtx, "DELETE", base.String(), nil)
		req.Header.Set("Authorization", "Bearer "+server.BearerToken)
		client := antigravityBridgeHTTPClient()
		res, e := client.Do(req)
		confirmed := e == nil && res.StatusCode == http.StatusNoContent
		if e == nil {
			_ = res.Body.Close()
		}
		client.CloseIdleConnections()
		cleanupErr := cleanup()
		if owned {
			confirmed = cleanupErr == nil
		} else if cleanupErr != nil {
			confirmed = false
		}
		if !confirmed {
			c.mu.Lock()
			c.shutdownErr = typed(ErrConversationLost, "Antigravity bridge did not confirm native process shutdown")
			c.mu.Unlock()
		}
	}
	go c.readFrames(func() ([]byte, error) {
		kind, frame, err := ws.ReadMessage()
		if err != nil {
			var closed *websocket.CloseError
			if errors.Is(err, websocket.ErrReadLimit) || (errors.As(err, &closed) && (closed.Code == websocket.CloseProtocolError || closed.Code == websocket.CloseMessageTooBig || closed.Code == websocket.CloseInvalidFramePayloadData)) {
				return nil, typed(ErrProtocolFailure, "Antigravity bridge reported an invalid native frame or frame limit failure")
			}
			return nil, typed(ErrConversationLost, "Antigravity bridge disconnected or frame exceeded limit; submitted work is not replayed")
		}
		if kind != websocket.TextMessage {
			return nil, typed(ErrProtocolFailure, "Antigravity bridge requires WebSocket text messages")
		}
		return frame, nil
	})
	keep = true
	return c, nil
}
