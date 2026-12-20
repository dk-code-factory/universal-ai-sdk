package agents

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/dkropachev/universal-ai-sdk/internal/schema"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/santhosh-tekuri/jsonschema/v6/kind"
)

func compileTool(tool Tool) (*jsonschema.Schema, error) {
	data, err := json.Marshal(tool.InputSchema)
	if err != nil {
		return nil, err
	}
	return compileToolJSON(data)
}

func compileToolJSON(data []byte) (*jsonschema.Schema, error) {
	compiled, _, err := schema.Compile(data, "urn:tool", errors.New("tool schemas must use local references"))
	return compiled, err
}
func checkToolSchema(tool Tool) error { _, err := compileTool(tool); return err }

// Only schema-owned names and constraints may reach model diagnostics. Never use
// ValidationError.Error(): it can include submitted values (including secrets).
type toolInputError struct{ message string }

func (e *toolInputError) Error() string { return e.message }

func inputValidationError(schema *jsonschema.Schema, err error) error {
	message := "tool arguments do not match input schema; check required fields, types and bounds"
	var root *jsonschema.ValidationError
	if !errors.As(err, &root) {
		return &toolInputError{message}
	}
	var visit func(*jsonschema.ValidationError) bool
	visit = func(issue *jsonschema.ValidationError) bool {
		for _, cause := range issue.Causes {
			if visit(cause) {
				return true
			}
		}
		if len(issue.InstanceLocation) != 1 {
			return false
		}
		field := issue.InstanceLocation[0]
		if _, ok := schema.Properties[field]; !ok || len(field) > 64 {
			return false
		}
		var constraint string
		switch k := issue.ErrorKind.(type) {
		case *kind.Maximum:
			constraint = "must be <= " + k.Want.RatString()
		case *kind.Minimum:
			constraint = "must be >= " + k.Want.RatString()
		case *kind.Type:
			constraint = "must have type " + strings.Join(k.Want, " or ")
		default:
			return false
		}
		if len(constraint) > 160 {
			return false
		}
		message = fmt.Sprintf("invalid tool arguments: %q %s; correct the arguments and retry", field, constraint)
		return true
	}
	visit(root)
	return &toolInputError{message}
}

func toolFailure(err error) (string, string) {
	if errors.Is(err, ErrCollaborationOrigin) {
		return ErrCollaborationOrigin.Error(), "unsupported_origin"
	}
	var inputErr *toolInputError
	if errors.As(err, &inputErr) {
		return inputErr.Error(), "invalid_arguments"
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrQuestionCanceled) {
		return "tool call canceled", "canceled"
	}
	return "tool call failed; check handler and arguments", "handler_error"
}

func validateToolInput(tool Tool, input json.RawMessage) error {
	schema, err := compileTool(tool)
	if err != nil {
		return err
	}
	return validatePreparedToolInput(schema, input)
}

func validatePreparedToolInput(schema *jsonschema.Schema, input json.RawMessage) error {
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(input))
	if err != nil {
		return &toolInputError{"tool arguments must be one JSON value"}
	}
	if err = schema.Validate(value); err != nil {
		return inputValidationError(schema, err)
	}
	return nil
}

// preparedToolRegistry belongs to one endpoint. Definitions and validators are
// captured together before serving requests and remain read-only thereafter.
type preparedToolRegistry struct {
	ordered []Tool
	byName  map[string]preparedTool
}

type preparedTool struct {
	definition Tool
	validator  *jsonschema.Schema
}

func prepareToolRegistry(config AgentConfig) (*preparedToolRegistry, error) {
	registry := &preparedToolRegistry{byName: make(map[string]preparedTool)}
	for _, tool := range toolDefinitions(config) {
		data, err := json.Marshal(tool.InputSchema)
		if err != nil {
			return nil, err
		}
		validator, document, err := schema.Compile(data, "urn:tool", errors.New("tool schemas must use local references"))
		if err != nil {
			return nil, fmt.Errorf("tool %s: %w", tool.Name, err)
		}
		tool.InputSchema = document.(map[string]any)
		registry.ordered = append(registry.ordered, tool)
		// Retain first-match behavior for direct endpoint callers. Public agent
		// configuration rejects duplicate and reserved names before startup.
		if _, exists := registry.byName[tool.Name]; !exists {
			registry.byName[tool.Name] = preparedTool{tool, validator}
		}
	}
	return registry, nil
}

type toolEndpoint struct {
	registry   *preparedToolRegistry
	server     *http.Server
	listener   net.Listener
	token, url string
	config     AgentConfig
	mu         sync.Mutex
	active     context.Context
	cancel     context.CancelFunc
	emit       func(Event)
	native     *nativeRouter
}

func openTools(config AgentConfig) (*toolEndpoint, error) {
	registry, err := prepareToolRegistry(config)
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	e := &toolEndpoint{listener: listener, config: config, registry: registry, token: newID() + newID()}
	e.url = "http://" + listener.Addr().String() + "/mcp"
	e.server = &http.Server{Handler: e, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	go func() { _ = e.server.Serve(listener) }()
	return e, nil
}
func (e *toolEndpoint) begin(ctx context.Context, emit func(Event)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.active, e.cancel = context.WithCancel(ctx)
	e.emit = emit
}
func (e *toolEndpoint) end() {
	e.mu.Lock()
	if e.cancel != nil {
		e.cancel()
	}
	e.active = nil
	e.emit = nil
	e.mu.Unlock()
}
func (e *toolEndpoint) close() { e.end(); _ = e.server.Close() }
func (e *toolEndpoint) current(parent context.Context) (context.Context, context.CancelFunc, func(Event), error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if parent.Err() != nil {
		return nil, nil, nil, parent.Err()
	}
	if parent.Value(idleCallbackKey{}) == true || e.active == nil || e.active.Err() != nil {
		return nil, nil, nil, errors.New("no active message")
	}
	ctx, cancel := context.WithCancel(e.active)
	stop := context.AfterFunc(parent, cancel)
	return ctx, func() { stop(); cancel() }, e.emit, nil
}
func (e *toolEndpoint) tools() []Tool {
	if e.registry != nil {
		return e.registry.ordered
	}
	// Bridge placeholders do not serve or invoke tools.
	return toolDefinitions(e.config)
}

func toolDefinitions(config AgentConfig) []Tool {
	tools := append([]Tool(nil), config.Tools...)
	if config.OnInput != nil {
		tools = append(tools, Tool{Name: "request_input", Description: "Ask the user a question and wait for an answer.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"question": map[string]any{"type": "string", "minLength": 1}}, "required": []string{"question"}, "additionalProperties": false}})
	}
	if config.OnQuestion != nil {
		tools = append(tools, questionTool())
	}
	return tools
}
func (e *toolEndpoint) invoke(ctx context.Context, name string, input json.RawMessage) (value any, err error) {
	defer func() {
		if recover() != nil {
			value = nil
			err = errors.New("Go tool handler panicked")
		}
	}()
	prepared, ok := e.registry.byName[name]
	if ok {
		tool := prepared.definition
		if err = validatePreparedToolInput(prepared.validator, input); err != nil {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if name == "request_questions" && e.config.OnQuestion != nil {
			var args struct {
				Questions []Question `json:"questions"`
			}
			if questionJSON(input, &args) != nil {
				return nil, ErrQuestionInvalid
			}
			return e.question(ctx, QuestionRequest{Provider: e.config.Provider, Questions: args.Questions})
		}
		if name == "request_input" && e.config.OnInput != nil {
			var args struct {
				Question string `json:"question"`
			}
			_ = json.Unmarshal(input, &args)
			text, err := e.config.OnInput(ctx, args.Question)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return text, err
		}
		return tool.Execute(ctx, input)
	}
	return nil, fmt.Errorf("unknown registered tool %q", name)
}
func (e *toolEndpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/mcp" {
		http.NotFound(w, r)
		return
	}
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+e.token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	// Loopback bearer authentication also binds the expected HTTP authority.
	if r.Host != e.listener.Addr().String() || r.Header.Get("Origin") != "" {
		http.Error(w, "invalid authority", http.StatusForbidden)
		return
	}
	if r.Method == http.MethodDelete {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	data, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "invalid request", 400)
		return
	}
	var req wireFrame
	if json.Unmarshal(data, &req) != nil || req.JSONRPC != "2.0" || req.Method == "" {
		http.Error(w, "invalid JSON-RPC request", 400)
		return
	}
	if len(req.ID) == 0 {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	if !validRPCID(req.ID) {
		http.Error(w, "invalid request identifier", http.StatusBadRequest)
		return
	}
	var value any
	var rpcErr *rpcError
	switch req.Method {
	case "initialize":
		value = map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{"tools": map[string]any{}}, "serverInfo": map[string]any{"name": "universal-ai-sdk", "version": "2"}}
	case "ping":
		value = map[string]any{}
	case "tools/list":
		specs := []map[string]any{}
		for _, tool := range e.tools() {
			specs = append(specs, map[string]any{"name": tool.Name, "description": tool.Description, "inputSchema": tool.InputSchema})
		}
		value = map[string]any{"tools": specs}
	case "tools/call":
		var call struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
			Meta      json.RawMessage `json:"_meta"`
		}
		if json.Unmarshal(req.Params, &call) != nil || call.Name == "" {
			rpcErr = &rpcError{Code: -32602, Message: "invalid tool call"}
			break
		}
		ctx, cancel, emit, err := e.externalCurrent(r.Context(), call.Name, call.Meta)
		if err == nil {
			ctx = externalToolContext(ctx)
		}
		callID, toolName := newID(), "unknown"
		if tool, ok := e.registry.byName[call.Name]; ok {
			toolName = tool.definition.Name
			// Provenance remains unsupported between turns too; do not
			// turn an unknown collaboration origin into a generic failure.
			if err != nil && tool.definition.CollaborationBinding != nil {
				err = ErrCollaborationOrigin
			}
		}
		// Correlation IDs are generated here; client IDs and arguments may contain
		// credentials. Both accepted and schema-rejected attempts are observable.
		observe := func(eventType, status, message string) {
			if emit != nil {
				data, _ := json.Marshal(map[string]string{"callId": callID, "name": toolName, "status": status, "error": message})
				emit(Event{Type: eventType, Data: data})
			}
		}
		var output any
		if err == nil {
			observe("tool.call", "started", "")
			output, err = e.invoke(ctx, call.Name, call.Arguments)
			cancel()
		}
		text := "tool handler failed"
		if err == nil {
			if str, ok := output.(string); ok {
				text = str
			} else {
				var b []byte
				b, err = json.Marshal(output)
				text = string(b)
			}
		}
		status := "succeeded"
		if err != nil {
			text, status = toolFailure(err)
			observe("tool.result", status, text)
		} else {
			observe("tool.result", status, "")
		}
		value = map[string]any{"content": []map[string]any{{"type": "text", "text": text}}, "isError": err != nil}
	default:
		rpcErr = &rpcError{Code: -32601, Message: "unsupported MCP method"}
	}
	reply := map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": value}
	if rpcErr != nil {
		delete(reply, "result")
		reply["error"] = rpcErr
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(reply)
}

func (e *toolEndpoint) approval(parent context.Context, kind, tool string, details json.RawMessage) (bool, error) {
	ctx, cancel, emit, err := e.current(parent)
	if err != nil {
		return false, err
	}
	defer cancel()
	if emit != nil {
		emit(Event{Type: "approval.request"})
	}
	if e.config.OnApproval == nil {
		return false, nil
	}
	decision, err := e.config.OnApproval(ctx, ApprovalRequest{Provider: e.config.Provider, Kind: kind, Tool: tool, Details: append(json.RawMessage(nil), details...)})
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if decision != AllowOnce && decision != Deny && err == nil {
		return false, errors.New("invalid approval decision")
	}
	return decision == AllowOnce && err == nil, err
}
