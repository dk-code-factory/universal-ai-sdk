package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// SDKRuntime controls pinned, unmodified native harnesses. Directory contains
// verified executables and persistent provider state. It is not an OS sandbox.
// Configure Env before use and do not mutate the runtime while agents are alive.
type SDKRuntime struct {
	Directory         string
	Env               []string
	MaxEventBytes     int
	CodexServer       CodexServer
	OpenCodeServer    OpenCodeServer
	ClaudeServer      ClaudeServer
	AntigravityServer AntigravityServer
	mu                sync.Mutex
	agents            map[string]*nativeAgent
	initializing      map[string]*nativeStartup
}

type nativeAgent struct {
	exportMu              sync.Mutex
	executable            string
	executionEnv          []string
	executionClosed       bool
	nativeHistoryDirty    func()
	borrowedCodex         bool
	openCode              *openCodeHTTP
	openCodeServer        OpenCodeServer
	codexToolsURL         string
	antigravityAuthMethod string
	antigravityDirectory  string
	antigravityToolsURL   string
	config                AgentConfig
	conn                  *connection
	tools                 *toolEndpoint
	conversation, model   string
	failed                bool
	openCodeCost          *float64
	cleanup               func()
	// Immutable content transport support from initialization or pinned native schemas.
	promptImages, promptResources bool
	gate                          sync.Mutex
	questions                     questionState
	capabilities                  capabilityCache
	router                        *nativeRouter
}

func mergeEnv(layers ...[]string) []string {
	values := map[string]string{}
	var order []string
	for _, layer := range layers {
		for _, v := range layer {
			k, x, ok := strings.Cut(v, "=")
			if ok {
				if _, exists := values[k]; !exists {
					order = append(order, k)
				}
				values[k] = x
			}
		}
	}
	result := make([]string, 0, len(order))
	for _, k := range order {
		result = append(result, k+"="+values[k])
	}
	return result
}
func envValue(env []string, key string) string {
	for i := len(env) - 1; i >= 0; i-- {
		if strings.HasPrefix(env[i], key+"=") {
			return strings.TrimPrefix(env[i], key+"=")
		}
	}
	return ""
}
func (r *SDKRuntime) environment(p Provider, billing BillingMode) ([]string, error) {
	if _, ok := bindings()[p]; !ok {
		return nil, typed(ErrUnsupportedFeature, "unsupported native provider")
	}
	if r.Directory == "" {
		return nil, typed(ErrUnavailable, "SDKRuntime.Directory is required; call InstallRuntime explicitly")
	}
	root, err := filepath.Abs(r.Directory)
	if err != nil {
		return nil, err
	}
	marker, err := os.ReadFile(filepath.Join(root, ".universal-runtime"))
	if err != nil || string(marker) != runtimeMarker {
		return nil, typed(ErrUnavailable, "prepare/install a private native runtime before use")
	}
	state := filepath.Join(root, "state", string(p))
	if billing == API {
		state = filepath.Join(state, "api")
	}
	if err := os.MkdirAll(state, 0700); err != nil {
		return nil, err
	}
	env := mergeEnv(os.Environ(), r.Env)
	for _, key := range []string{"CODEX_HOME", "CLAUDE_CONFIG_DIR", "ANTIGRAVITY_APP_DATA_DIR"} {
		if envValue(r.Env, key) != "" {
			return nil, typed(ErrOwnershipConflict, fmt.Sprintf("%s conflicts with private runtime state; set SDKRuntime.Directory", key))
		}
	}
	fixed := []string{"CODEX_HOME=" + filepath.Join(root, "state", "codex"), "CLAUDE_CONFIG_DIR=" + filepath.Join(root, "state", "claude"), "ANTIGRAVITY_APP_DATA_DIR=" + filepath.Join(root, "state", "antigravity"), "DISABLE_AUTOUPDATER=1", "AGY_CLI_DISABLE_AUTO_UPDATE=1"}
	switch p {
	case Codex:
		fixed = append(fixed, "CODEX_HOME="+state)
	case Claude:
		fixed = append(fixed, "CLAUDE_CONFIG_DIR="+state)
	case Antigravity:
		fixed = append(fixed, "ANTIGRAVITY_APP_DATA_DIR="+state)
	case OpenCode:
		for _, key := range []string{"OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_TEST_HOME", "OPENCODE_DB"} {
			if envValue(env, key) != "" {
				return nil, typed(ErrOwnershipConflict, "OpenCode configuration environment conflicts with private runtime state; use project configuration and AgentConfig fields")
			}
		}
		fixed = append(fixed, "XDG_DATA_HOME="+filepath.Join(state, "data"), "XDG_CONFIG_HOME="+filepath.Join(state, "config"), "XDG_CACHE_HOME="+filepath.Join(state, "cache"), "XDG_STATE_HOME="+filepath.Join(state, "state"), "OPENCODE_CONFIG_DIR="+filepath.Join(state, "config", "opencode"), "OPENCODE_DISABLE_AUTOUPDATE=1")
	}
	return mergeEnv(env, fixed), nil
}
func billingConflict(p Provider, billing BillingMode, env []string) error {
	keys := map[Provider][]string{Codex: {"OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN"}, Claude: {"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX", "CLAUDE_CODE_USE_FOUNDRY"}, Antigravity: {"GEMINI_API_KEY", "GOOGLE_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_GENAI_USE_VERTEXAI"}}
	hasAPI := false
	for _, key := range keys[p] {
		if v := envValue(env, key); v != "" && v != "0" && v != "false" {
			hasAPI = true
		}
	}
	if billing == Subscription && hasAPI {
		return typed(ErrOwnershipConflict, "subscription billing conflicts with API/provider authentication in the environment; remove it explicitly or select API billing")
	}
	if billing == API && !hasAPI {
		return typed(ErrAuthenticationRequired, "API billing requires explicit API/provider credentials in SDKRuntime.Env")
	}
	if billing == API && p == Claude && envValue(env, "CLAUDE_CODE_OAUTH_TOKEN") != "" {
		return typed(ErrOwnershipConflict, "API billing conflicts with CLAUDE_CODE_OAUTH_TOKEN")
	}
	return nil
}
func (r *SDKRuntime) executable(ctx context.Context, p Provider, env []string) (string, error) {
	b, ok := bindings()[p]
	if !ok {
		return "", typed(ErrUnsupportedFeature, "unknown native provider")
	}
	a, err := platformArtifact(b, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		return "", err
	}
	root, err := filepath.Abs(r.Directory)
	if err != nil {
		return "", err
	}
	path := filepath.Join(root, "providers", string(p), b.Version, b.Executable)
	if err := verifyInstalled(ctx, path, b, a, env); err != nil {
		return "", err
	}
	return path, nil
}

type nativeStartup struct {
	finalExport *nativeAgent // Published only during failed-startup final archive cleanup.
	cancel      context.CancelFunc
	done        chan struct{}
}

func (r *SDKRuntime) Start(ctx context.Context, request Request) error {
	return r.startAgent(ctx, request, "")
}

func (r *SDKRuntime) startAgent(ctx context.Context, request Request, source string) (err error) {
	defer func() { err = nativeFailure(request.Agent.Provider, "start", err) }()
	if request.AgentID == "" {
		return typed(ErrUnsupportedFeature, "logical AgentID is required")
	}
	output, err := compileOutputSchema(request.Agent.OutputSchema)
	if err != nil {
		return outputSchemaConfigurationError(request.Agent.Provider)
	}
	if output != nil {
		request.Agent.OutputSchema = output.document
	}
	if err := validateNativeOptions(request.Agent); err != nil {
		return err
	}
	if ctx == nil {
		return typed(ErrUnavailable, "initialization context is required")
	}
	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pending := &nativeStartup{cancel: cancel, done: make(chan struct{})}
	r.mu.Lock()
	if r.agents == nil {
		r.agents = make(map[string]*nativeAgent)
	}
	if r.initializing == nil {
		r.initializing = make(map[string]*nativeStartup)
	}
	if r.agents[request.AgentID] != nil || r.initializing[request.AgentID] != nil {
		r.mu.Unlock()
		return typed(ErrOwnershipConflict, "agent already initialized")
	}
	r.initializing[request.AgentID] = pending
	r.mu.Unlock()
	defer func() { r.mu.Lock(); delete(r.initializing, request.AgentID); close(pending.done); r.mu.Unlock() }()
	ctx = startup
	billing := request.Agent.Billing
	if (billing == UnknownBilling || billing == "") && request.Agent.Provider != OpenCode {
		billing = Subscription
	}
	borrowed := (request.Agent.Provider == Codex && r.borrowedCodex()) || (request.Agent.Provider == OpenCode && r.OpenCodeServer.Endpoint != "") || (request.Agent.Provider == Claude && r.ClaudeServer.Endpoint != "") || (request.Agent.Provider == Antigravity && r.AntigravityServer.Endpoint != "")
	if request.Agent.Provider == OpenCode {
		if err := validateOpenCodeServer(r.OpenCodeServer); err != nil {
			return err
		}
	}
	var env []string
	var executable string
	if request.Agent.Provider == Codex {
		if err := validateCodexServer(r.CodexServer); err != nil {
			return err
		}
	}
	if request.Agent.Provider == Claude {
		if err := validateClaudeServer(r.ClaudeServer); err != nil {
			return err
		}
	}
	if request.Agent.Provider == Antigravity {
		if err := validateAntigravityServer(r.AntigravityServer); err != nil {
			return err
		}
	}
	if !borrowed {
		env, err = r.environment(request.Agent.Provider, billing)
		if err != nil {
			return err
		}
		if err := billingConflict(request.Agent.Provider, billing, env); err != nil {
			return err
		}
		executable, err = r.executable(ctx, request.Agent.Provider, env)
		if err != nil {
			return err
		}
	}
	if (request.Agent.Provider == Claude && !borrowed) || (request.Agent.Provider == Antigravity && billing != API && !borrowed) {
		if err := nativeAuthStatus(ctx, executable, request.Agent.Provider, env, billing); err != nil {
			return err
		}
	}
	endpoint, err := openTools(request.Agent)
	if err != nil {
		return err
	}
	n := &nativeAgent{config: copyConfig(request.Agent), tools: endpoint, model: request.Agent.Model, borrowedCodex: borrowed && request.Agent.Provider == Codex, openCodeServer: r.OpenCodeServer}
	defer func() {
		if err != nil && n.cleanup != nil {
			// A failed model selection can already own native history. Offer a
			// final archive while that execution database still exists, using
			// a fresh deadline even if startup itself was cancelled.
			if closeLog, ok := ctx.Value(sessionLogCloseKey{}).(func(context.Context) error); ok {
				if n.config.Provider == OpenCode && n.conversation != "" {
					r.mu.Lock()
					pending.finalExport = n
					r.mu.Unlock()
					if n.nativeHistoryDirty != nil {
						n.nativeHistoryDirty()
					}
				}
				finalCtx, finalCancel := context.WithTimeout(context.Background(), 30*time.Second)
				_ = closeLog(finalCtx)
				finalCancel()
			}
			n.exportMu.Lock()
			n.executionClosed = true
			n.cleanup()
			n.exportMu.Unlock()
		}
	}()
	if request.Agent.Provider == Codex {
		if err := n.forwardCodexTools(ctx, r.CodexServer); err != nil {
			endpoint.close()
			return err
		}
	}
	if request.Agent.Provider == OpenCode && !borrowed {
		env, n.cleanup, err = prepareOpenCodeExecution(ctx, executable, env, n.config)
		if err != nil {
			endpoint.close()
			return err
		}
	}
	n.executable, n.executionEnv = executable, env
	n.nativeHistoryDirty, _ = ctx.Value(sessionLogDirtyKey{}).(func())
	n.capabilities.snapshot, _ = ReviewedCapabilities(request.Agent.Provider)
	args := n.arguments(env)
	if source != "" && request.Agent.Provider == Claude {
		id := newID()
		n.conversation = id[:8] + "-" + id[8:12] + "-4" + id[13:16] + "-a" + id[17:20] + "-" + id[20:]
		args = append(args, "--resume", source, "--fork-session", "--session-id", n.conversation)
	}
	if request.Agent.Provider == Codex {
		n.conn, err = r.openCodexConnection(startup, executable, env, request.Agent.Directory, n.callback, request.Agent.workspaceLease)
	} else if request.Agent.Provider == Claude {
		n.conn, err = r.openClaudeConnection(startup, n, executable, env, billing, source, request.Agent.workspaceLease)
	} else if request.Agent.Provider == Antigravity {
		n.conn, err = r.openAntigravityConnection(startup, n, executable, env, billing, request.Agent.workspaceLease)
	} else if request.Agent.Provider == OpenCode {
		n.conn, n.openCode, err = r.openOpenCodeConnection(startup, executable, env, request.Agent)
	} else {
		n.conn, err = openConnection(executable, args, env, request.Agent.Directory, request.Agent.Provider != Claude, r.MaxEventBytes, n.callback, request.Agent.workspaceLease)
	}
	if err != nil {
		endpoint.close()
		return err
	}
	n.router = newNativeRouter(n, request.AgentID)
	endpoint.mu.Lock()
	endpoint.native = n.router
	endpoint.mu.Unlock()
	stop := context.AfterFunc(startup, func() { _ = n.conn.closeContext(startup) })
	switch request.Agent.Provider {
	case Codex:
		err = n.initializeCodex(startup, env, billing, source)
	case Claude:
		err = n.initializeClaude(startup, source != "")
	case Antigravity:
		err = n.initAntigravity(startup, env, billing)
	case OpenCode:
		err = n.initOpenCode(startup)
	}
	stop()
	if startup.Err() != nil {
		err = startup.Err()
	}
	if err != nil {
		_ = n.conn.closeContext(startup)
		endpoint.close()
		return err
	}
	n.router.setRoot(n.conversation)
	if request.Agent.Provider == Codex || request.Agent.Provider == OpenCode {
		available := true
		n.observeCapability(FeatureInterrupt, &available, "initialized pinned native cancellation and terminal settlement contract")
	}
	if source != "" || request.Agent.Provider == Codex {
		available := true
		n.observeCapability(FeatureFork, &available, "initialized pinned native history-fork contract")
	}
	n.capabilityState("initialized")
	r.mu.Lock()
	if startup.Err() != nil {
		r.mu.Unlock()
		_ = n.conn.closeContext(startup)
		endpoint.close()
		return startup.Err()
	}
	r.agents[request.AgentID] = n
	r.mu.Unlock()
	return nil
}
func (r *SDKRuntime) Run(ctx context.Context, request Request, emit func(Event)) (Response, error) {
	r.mu.Lock()
	n := r.agents[request.AgentID]
	r.mu.Unlock()
	if n == nil {
		return Response{}, &Error{Kind: ErrUnavailable, Operation: "run"}
	}
	n.gate.Lock()
	var turnScope *nativeTurnScope
	// Publish completion after cleanup and releasing the native serialization gate.
	defer func() {
		if turnScope != nil {
			close(turnScope.runDone)
		}
	}()
	defer n.gate.Unlock()
	if n.failed {
		return Response{}, &Error{Kind: ErrConversationLost, Provider: n.config.Provider, Operation: "run"}
	}
	if ctx.Err() != nil {
		return Response{}, nativeFailure(n.config.Provider, "run", ctx.Err())
	}
	var content []ContentBlock
	if request.Content != nil {
		if request.Prompt != "" {
			return Response{}, ErrInvalidContent
		}
		var err error
		content, err = snapshotContent(ctx, n.config.Directory, request.Content)
		if err != nil {
			return Response{}, err
		}
		if err := n.checkContent(content); err != nil {
			return Response{}, err
		}
	}
	input, cleanup, err := n.nativeInput(ctx, request.Prompt, content)
	if err != nil {
		return Response{}, err
	}
	defer cleanup()
	if emit == nil {
		emit = func(Event) {}
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Opted-in native content uses asynchronous per-turn delivery. Active HTTP
	// tool callbacks remain synchronous; lifetime observations use the separate
	// instance observer. A failed content delivery poisons this native instance
	// below, so queued turns cannot create more workers.
	nativeEmit := func(Event) {}
	var delivery *streamDelivery
	if n.config.StreamOutput {
		delivery = newStreamDelivery(runCtx, cancel, emit)
		nativeEmit = delivery.send
	}
	callbackCtx, cancelCallbacks := context.WithCancel(runCtx)
	defer cancelCallbacks()
	turnScope, err = n.router.begin(request)
	if err != nil {
		return Response{}, nativeFailure(n.config.Provider, "run", err)
	}
	defer n.router.end(turnScope)
	n.router.mu.Lock()
	turnScope.cancel = cancel
	n.router.mu.Unlock()
	n.tools.begin(callbackCtx, emit)
	n.conn.beginMessageCallbacks(callbackCtx)
	defer func() { n.conn.endMessageCallbacks(callbackCtx); n.tools.end() }()
	stop := context.AfterFunc(runCtx, func() { _ = n.conn.closeContext(runCtx) })
	defer stop()
	var response Response
	err = nil
	switch n.config.Provider {
	case Codex:
		response, err = n.runCodex(runCtx, input.([]map[string]any), nativeEmit, turnScope)
	case Claude:
		response, err = n.runClaude(runCtx, input, nativeEmit, turnScope)
	case Antigravity:
		response, err = n.runAntigravity(runCtx, input.([]map[string]any), nativeEmit, turnScope)
	case OpenCode:
		response, err = n.runOpenCode(runCtx, input.([]map[string]any), nativeEmit, turnScope)
	}
	// A native result ends the interaction window even while output delivery
	// drains. Late user handlers cannot answer a later message.
	cancelCallbacks()
	n.tools.end()
	if delivery != nil {
		// Native failure must also release completion from a blocked callback.
		if err != nil && err != errSettledInterrupt {
			cancel()
		}
		if deliveryErr := delivery.finish(); deliveryErr != nil {
			err = errors.Join(err, deliveryErr)
		}
	}
	if ctx.Err() != nil {
		err = errors.Join(err, ctx.Err())
	}
	err, reusableInterrupt := n.interruptSettlement(runCtx, turnScope, err)
	if err != nil && !reusableInterrupt {
		n.failed = true
		n.capabilityState("lost")
		err = errors.Join(err, n.conn.closeContext(runCtx))
	}
	if err == nil && n.conversation != "" && n.config.Provider == Claude {
		available := true
		n.observeCapability(FeatureFork, &available, "successful native result with persisted source session identity")
	}
	n.router.mu.Lock()
	turnScope.reusable = (err == nil || reusableInterrupt) && ctx.Err() == nil && n.conn.ctx.Err() == nil
	n.router.mu.Unlock()
	return response, nativeFailure(n.config.Provider, "run", err)
}
func (r *SDKRuntime) CloseAgent(ctx context.Context, id string) error {
	_, err := r.CloseAgentWithNativeChildren(ctx, id)
	return err
}

// CloseAgentWithNativeChildren closes the owned instance and hands its final
// recovery view directly to the caller, without retaining a closed-agent registry
// or waiting for observer/user callbacks. A timeout returns a lost partial view.
func (r *SDKRuntime) CloseAgentWithNativeChildren(ctx context.Context, id string) (NativeChildSnapshot, error) {
	r.mu.Lock()
	n := r.agents[id]
	pending := r.initializing[id]
	if pending != nil {
		pending.cancel()
	}
	if pending == nil {
		delete(r.agents, id)
	}
	r.mu.Unlock()
	if pending != nil {
		select {
		case <-pending.done:
		case <-ctx.Done():
			return lostChildSnapshot(NativeChildSnapshot{}, ctx.Err()), ctx.Err()
		}
		return r.CloseAgentWithNativeChildren(ctx, id)
	}
	if n == nil {
		return NativeChildSnapshot{}, nil
	}
	n.exportMu.Lock()
	defer n.exportMu.Unlock()
	n.executionClosed = true
	n.tools.close()
	closeErr := n.conn.closeContext(ctx)
	if n.cleanup != nil {
		n.cleanup()
	}
	if shutdownErr := closeErr; shutdownErr != nil {
		var snapshot NativeChildSnapshot
		if n.router != nil {
			snapshot = n.router.snapshot()
		}
		return lostChildSnapshot(snapshot, shutdownErr), nativeFailure(n.config.Provider, "close", shutdownErr)
	}
	if n.router == nil {
		return NativeChildSnapshot{}, nil
	}
	select {
	case <-n.router.done:
		return n.router.snapshot(), nil
	case <-ctx.Done():
		return lostChildSnapshot(n.router.snapshot(), ctx.Err()), ctx.Err()
	}
}

func nativeAuthStatus(ctx context.Context, path string, p Provider, env []string, billing BillingMode) error {
	if p == OpenCode {
		return openCodeAuthStatus(ctx, path, env)
	}
	if p == Antigravity && billing == Subscription {
		if err := checkKeyringContext(ctx, env); err != nil {
			return err
		}
	}
	args := []string{"auth", "status", "--json"}
	if p == Antigravity {
		args = []string{"login", "--status"}
	}
	statusCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(statusCtx, path, args...)
	cmd.Env = env
	cmd.Stderr = io.Discard
	output, err := cmd.Output()
	// A canceled probe never establishes authentication state, even if the
	// native process wrote a valid status before it was interrupted.
	if statusCtx.Err() != nil {
		return statusCtx.Err()
	}
	if p == Claude {
		// Pinned auth status exits 0 when logged in and 1 when logged out.
		// Other process failures cannot establish authentication from stdout.
		exitCode := 0
		if err != nil {
			var exited *exec.ExitError
			if !errors.As(err, &exited) || exited.ExitCode() != 1 {
				return typed(ErrUnavailable, "native login status unavailable; inspect the native application locally")
			}
			exitCode = 1
		}
		var status struct {
			LoggedIn   *bool  `json:"loggedIn"`
			AuthMethod string `json:"authMethod"`
		}
		if json.Unmarshal(output, &status) != nil || status.LoggedIn == nil {
			if err != nil {
				return typed(ErrUnavailable, "native login status unavailable; inspect the native application locally")
			}
			return typed(ErrProtocolFailure, "invalid native authentication status")
		}
		if !*status.LoggedIn && exitCode == 1 {
			return typed(ErrAuthenticationRequired, "Claude login unavailable or expired; run SDKRuntime.Login or explicitly provision CLAUDE_CODE_OAUTH_TOKEN")
		}
		if err != nil {
			return typed(ErrUnavailable, "native login status unavailable; inspect the native application locally")
		}
		if !*status.LoggedIn {
			return typed(ErrProtocolFailure, "native authentication status and exit code disagree")
		}
		if billing == Subscription && (status.AuthMethod == "api_key" || status.AuthMethod == "apiKey") {
			return typed(ErrOwnershipConflict, "cached API authentication conflicts with subscription billing")
		}
	} else if err != nil {
		return typed(ErrUnavailable, "native login status unavailable; inspect the native application locally")
	}
	return nil
}
func checkKeyring(env []string) error { return checkKeyringContext(context.Background(), env) }
func checkKeyringContext(ctx context.Context, env []string) error {
	if envValue(env, "DBUS_SESSION_BUS_ADDRESS") == "" {
		return typed(ErrUnavailable, "Antigravity subscription login requires a Linux D-Bus session and an unlocked Secret Service keyring; start dbus-run-session and gnome-keyring or KWallet; see https://antigravity.google/docs/cli/troubleshooting/")
	}
	// Probe service availability without reading any secrets.
	if _, err := exec.LookPath("dbus-send"); err != nil {
		return typed(ErrUnavailable, "install dbus-send and a Secret Service keyring for Antigravity subscription authentication")
	}
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, "dbus-send", "--session", "--print-reply", "--dest=org.freedesktop.DBus", "/org/freedesktop/DBus", "org.freedesktop.DBus.NameHasOwner", "string:org.freedesktop.secrets")
	cmd.Env = env
	output, err := cmd.Output()
	if probeCtx.Err() != nil {
		return probeCtx.Err()
	}
	if err != nil || !strings.Contains(string(output), "boolean true") {
		return typed(ErrUnavailable, "Linux Secret Service keyring is unavailable; start and unlock gnome-keyring or KWallet in this D-Bus session")
	}
	return nil
}

type LoginMode string

const (
	LoginAutomatic LoginMode = "automatic"
	LoginHeadless  LoginMode = "headless"
)

type LoginOptions struct {
	Mode LoginMode
	// Native browser URLs and interactive prompts are written only to these
	// explicit streams (default terminal). They are never emitted as SDK events.
	// Cancellation bounds Login's wait but does not close caller-owned streams.
	// A custom reader must support cancellation or be closed by its owner to
	// release an input-copy goroutine blocked inside Read.
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
}

// Login reuses valid native subscription credentials, otherwise delegates sign-in
// to the pinned provider application. It never extracts or returns credentials.
func (r *SDKRuntime) Login(ctx context.Context, p Provider, options LoginOptions) (err error) {
	defer func() { err = nativeFailure(p, "login", err) }()
	if options.Mode == "" {
		options.Mode = LoginAutomatic
	}
	if options.Mode != LoginAutomatic && options.Mode != LoginHeadless {
		return typed(ErrUnsupportedFeature, "unsupported login mode")
	}
	billing := Subscription
	if p == OpenCode {
		billing = UnknownBilling
	}
	if p == Codex && r.borrowedCodex() {
		probe, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		n := &nativeAgent{borrowedCodex: true, config: AgentConfig{Provider: Codex}}
		n.conn, err = r.openCodexConnection(probe, "", nil, "", nil)
		if err != nil {
			return err
		}
		defer n.conn.close()
		stop := context.AfterFunc(probe, n.conn.close)
		defer stop()
		return n.codexAccount(probe, nil, Subscription)
	}
	env, err := r.environment(p, billing)
	if err != nil {
		return err
	}
	if err := billingConflict(p, Subscription, env); err != nil {
		return err
	}
	path, err := r.executable(ctx, p, env)
	if err != nil {
		return err
	}
	if p != Codex {
		if err := nativeAuthStatus(ctx, path, p, env, Subscription); err == nil {
			return nil
		} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
	} else {
		n := &nativeAgent{config: AgentConfig{Provider: Codex}}
		probe, cancel := context.WithTimeout(ctx, 15*time.Second)
		n.conn, err = r.openCodexConnection(probe, path, env, "", nil)
		if err != nil {
			cancel()
			return err
		}
		stop := context.AfterFunc(probe, n.conn.close)
		err = n.codexAccount(probe, env, Subscription)
		stop()
		cancel()
		n.conn.close()
		if err == nil {
			return nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
	}
	if p == Antigravity {
		if err := checkKeyringContext(ctx, env); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var args []string
	switch p {
	case Codex:
		args = []string{"login"}
		if options.Mode == LoginHeadless {
			args = append(args, "--device-auth")
		}
	case Claude:
		if options.Mode == LoginHeadless {
			return typed(ErrUnsupportedFeature, "Claude 2.1.337 has no device-auth login command; run native setup-token on an interactive machine and explicitly provision CLAUDE_CODE_OAUTH_TOKEN, then call Login again")
		}
		args = []string{"auth", "login", "--claudeai"}
	case Antigravity:
		args = []string{"login"}
		if options.Mode == LoginHeadless {
			args = append(args, "--no-browser")
		}
	case OpenCode:
		if options.Mode == LoginHeadless {
			return typed(ErrUnsupportedFeature, "OpenCode headless login requires a preconfigured native integration; run auth login --standalone in the private runtime environment")
		}
		args = []string{"auth", "login", "--standalone"}
	default:
		return typed(ErrUnsupportedFeature, "unsupported provider")
	}
	cmd := exec.CommandContext(ctx, path, args...)
	configureProcess(cmd)
	cmd.Cancel = func() error { killProcess(cmd); return nil }
	cmd.WaitDelay = time.Second
	cmd.Env = env
	input := options.Stdin
	if input == nil {
		input = os.Stdin
	}
	var terminalInput *os.File
	if file, ok := input.(*os.File); ok {
		terminalInput, err = loginTerminalInput(file)
		if err != nil {
			return typed(ErrNativeFailure, "could not open native terminal input")
		}
		if terminalInput == nil {
			cmd.Stdin = file
		} else {
			input = terminalInput
			defer terminalInput.Close()
		}
	}
	var inputPipe io.WriteCloser
	if cmd.Stdin == nil {
		// Relay terminal input in the foreground parent: the native child's
		// separate process group would otherwise stop on SIGTTIN. Own custom
		// reader copies too, so Cmd.Wait never waits for a caller's Read.
		inputPipe, err = cmd.StdinPipe()
		if err != nil {
			return typed(ErrNativeFailure, "could not open native login input")
		}
		defer inputPipe.Close()
	}
	cmd.Stdout = options.Stdout
	if cmd.Stdout == nil {
		cmd.Stdout = os.Stdout
	}
	cmd.Stderr = options.Stderr
	if cmd.Stderr == nil {
		cmd.Stderr = os.Stderr
	}
	if err := cmd.Start(); err != nil {
		return errors.Join(typed(ErrNativeFailure, "native login failed; inspect the native terminal output"), ctx.Err())
	}
	if inputPipe != nil {
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = io.Copy(inputPipe, input)
			_ = inputPipe.Close()
		}()
		if terminalInput != nil {
			defer func() {
				_ = inputPipe.Close()
				_ = terminalInput.Close()
				<-done
			}()
		}
	}
	if err := cmd.Wait(); err != nil {
		return errors.Join(typed(ErrNativeFailure, "native login failed; inspect the native terminal output"), ctx.Err())
	}
	if p != Codex {
		return nativeAuthStatus(ctx, path, p, env, Subscription)
	}
	return nil
}
