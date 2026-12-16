package agents

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Native ambient instructions append to the coding agent's system prompt.
// Keep their bytes out of environment substitution and project configuration.
func prepareOpenCode(env []string, config AgentConfig) ([]string, func(), error) {
	cleanup := func() {}
	settings := map[string]any{"update": "disable", "share": "disabled", "automations": false}
	if config.Instructions != "" {
		root := filepath.Dir(envValue(env, "OPENCODE_CONFIG_DIR"))
		if err := os.MkdirAll(root, 0700); err != nil {
			return nil, cleanup, err
		}
		dir, err := os.MkdirTemp(root, "instructions-")
		if err != nil {
			return nil, cleanup, err
		}
		cleanup = func() { _ = os.RemoveAll(dir) }
		path := filepath.Join(dir, "instructions.txt")
		if err := os.WriteFile(path, []byte(config.Instructions), 0600); err != nil {
			cleanup()
			return nil, func() {}, err
		}
		settings["instructions"] = []string{path}
	}
	data, _ := json.Marshal(settings)
	return mergeEnv(env, []string{"OPENCODE_CONFIG_CONTENT=" + string(data)}), cleanup, nil
}

// auth list returns connection metadata, never credential values. The native
// standalone flag avoids attaching login probes to a user's background server.
func openCodeAuthStatus(ctx context.Context, path string, env []string) error {
	probe, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probe, path, "auth", "list", "--format", "json", "--standalone")
	cmd.Env, cmd.Stderr = env, io.Discard
	output, err := cmd.Output()
	if probe.Err() != nil {
		return probe.Err()
	}
	if err != nil {
		return typed(ErrUnavailable, "OpenCode authentication metadata unavailable; inspect the native application locally")
	}
	var integrations []struct {
		Connections []struct {
			Type   string          `json:"type"`
			Status json.RawMessage `json:"status"`
		} `json:"connections"`
	}
	if json.Unmarshal(output, &integrations) != nil {
		return typed(ErrProtocolFailure, "invalid OpenCode authentication metadata")
	}
	for _, integration := range integrations {
		for _, connection := range integration.Connections {
			if (connection.Type == "credential" || connection.Type == "env") && (len(connection.Status) == 0 || string(connection.Status) == "null") {
				return nil
			}
		}
	}
	return typed(ErrAuthenticationRequired, "configure an OpenCode native integration in the private runtime environment")
}

func (n *nativeAgent) initOpenCode(ctx context.Context) error {
	var init struct {
		ProtocolVersion int `json:"protocolVersion"`
		AgentInfo       struct {
			Version string `json:"version"`
		} `json:"agentInfo"`
		AgentCapabilities struct {
			Prompt struct {
				Image, EmbeddedContext *bool
			} `json:"promptCapabilities"`
			MCP struct {
				HTTP *bool `json:"http"`
			} `json:"mcpCapabilities"`
		} `json:"agentCapabilities"`
	}
	if err := n.conn.call(ctx, "initialize", map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{}, "clientInfo": map[string]any{"name": "universal-ai-sdk", "version": "2"}}, &init); err != nil {
		return err
	}
	if init.ProtocolVersion != 1 || init.AgentInfo.Version != bindings()[OpenCode].Version {
		return typed(ErrProtocolFailure, "unsupported OpenCode ACP binding")
	}
	n.promptImages = advertisedTrue(init.AgentCapabilities.Prompt.Image)
	n.promptResources = advertisedTrue(init.AgentCapabilities.Prompt.EmbeddedContext)
	n.observeCapability(FeatureImages, init.AgentCapabilities.Prompt.Image, "initialize.agentCapabilities.promptCapabilities.image")
	n.observeCapability(FeatureResources, init.AgentCapabilities.Prompt.EmbeddedContext, "initialize.agentCapabilities.promptCapabilities.embeddedContext")
	n.observeCapability(FeatureHTTPTools, init.AgentCapabilities.MCP.HTTP, "initialize.agentCapabilities.mcpCapabilities.http")
	cwd, err := workingDirectory(n.config)
	if err != nil {
		return err
	}
	servers := []any{}
	if len(n.tools.tools()) > 0 {
		if !advertisedTrue(init.AgentCapabilities.MCP.HTTP) {
			return typed(ErrUnavailable, "OpenCode does not advertise HTTP MCP support")
		}
		servers = append(servers, map[string]any{"type": "http", "name": "universal", "url": n.tools.url, "headers": []map[string]any{{"name": "Authorization", "value": "Bearer " + n.tools.token}}})
	}
	var session struct {
		SessionID     string `json:"sessionId"`
		ConfigOptions []struct {
			ID           string `json:"id"`
			CurrentValue string `json:"currentValue"`
			Options      []struct {
				Value string `json:"value"`
			} `json:"options"`
		} `json:"configOptions"`
	}
	if err := n.conn.call(ctx, "session/new", map[string]any{"cwd": cwd, "mcpServers": servers}, &session); err != nil {
		return err
	}
	if !privateNativeKey(session.SessionID) {
		return typed(ErrProtocolFailure, "OpenCode session response has no valid identifier")
	}
	n.conversation = session.SessionID
	for _, selection := range []struct{ id, value string }{{"model", n.config.Model}, {"mode", nativeString(n.config.Native, "agent")}} {
		if selection.value == "" {
			continue
		}
		found := false
		for _, option := range session.ConfigOptions {
			if option.ID == selection.id {
				for _, value := range option.Options {
					found = found || value.Value == selection.value
				}
			}
		}
		if !found {
			return typed(ErrModelUnavailable, "requested OpenCode model or agent is absent from its advertised catalog")
		}
		if err := n.conn.call(ctx, "session/set_config_option", map[string]any{"sessionId": n.conversation, "configId": selection.id, "value": selection.value}, nil); err != nil {
			return err
		}
	}
	n.openCodeCost = USD(0)
	return nil
}

func nativeString(options map[string]any, key string) string {
	value, _ := options[key].(string)
	return value
}

func (n *nativeAgent) runOpenCode(ctx context.Context, input []map[string]any, emit func(Event), scope *nativeTurnScope) (response Response, err error) {
	var answer strings.Builder
	var cost *float64
	defer func() {
		response.Text = answer.String()
		if response.Accounting == nil {
			response.Accounting = &NativeAccounting{Provider: OpenCode, Model: n.model}
		}
		response.Accounting.ReportedUSD = subtract(cost, n.openCodeCost)
		// Missing snapshots break the baseline rather than charging a later task
		// for this task's unknown usage. Native cost already includes children.
		n.openCodeCost = cost
	}()
	type result struct {
		StopReason string          `json:"stopReason"`
		Usage      json.RawMessage `json:"usage"`
	}
	type completed struct {
		value result
		err   error
	}
	done := make(chan completed, 1)
	go func() {
		var value result
		err := n.conn.callStarted(ctx, "session/prompt", map[string]any{"sessionId": n.conversation, "prompt": input}, &value, func() error {
			// A cancel notification must follow its prompt on the wire.
			return n.router.bindTurn(scope, newID())
		})
		if syncErr := n.router.synchronize(ctx); err == nil {
			err = syncErr
		}
		done <- completed{value, err}
	}()
	output := newNativeOutput(emit)
	type operationState struct{ kind, status string }
	operations := make(map[string]operationState)
	consume := func(f wireFrame) error {
		if f.Method != "session/update" {
			return nil
		}
		var p struct {
			SessionID string `json:"sessionId"`
			Update    struct {
				Kind    string `json:"sessionUpdate"`
				Content struct {
					Type, Text string
				} `json:"content"`
				Cost *struct {
					Amount   *float64 `json:"amount"`
					Currency string   `json:"currency"`
				} `json:"cost"`
			} `json:"update"`
		}
		// Tool content is an array rather than a message block. Decode only
		// after selecting the update kind so it cannot become answer content.
		var header struct {
			SessionID string `json:"sessionId"`
			Update    struct {
				Kind string                     `json:"sessionUpdate"`
				Meta map[string]json.RawMessage `json:"_meta"`
			} `json:"update"`
		}
		if json.Unmarshal(f.Params, &header) != nil {
			return typed(ErrProtocolFailure, "malformed OpenCode ACP update")
		}
		if header.SessionID != n.conversation {
			return nil
		}
		if _, child := header.Update.Meta["opencode/child-session"]; child {
			return nil
		}
		if header.Update.Kind == "tool_call" || header.Update.Kind == "tool_call_update" {
			if !n.config.StreamOutput {
				return nil
			}
			var tool struct {
				Update struct {
					ID     string  `json:"toolCallId"`
					Kind   string  `json:"kind"`
					Status *string `json:"status"`
				} `json:"update"`
			}
			if json.Unmarshal(f.Params, &tool) != nil {
				return typed(ErrProtocolFailure, "malformed OpenCode tool update")
			}
			if tool.Update.ID != "" {
				state := operations[tool.Update.ID]
				if tool.Update.Kind != "" || state.kind == "" {
					state.kind = acpProgressKind(tool.Update.Kind)
				}
				if tool.Update.Status != nil {
					state.status = progressStatus(*tool.Update.Status)
				} else if state.status == "" {
					state.status = "unknown"
				}
				operations[tool.Update.ID] = state
				output.progress(tool.Update.ID, state.kind, state.status)
			}
			return nil
		}
		if header.Update.Kind != "agent_message_chunk" && header.Update.Kind != "usage_update" {
			return nil
		}
		if json.Unmarshal(f.Params, &p) != nil {
			return typed(ErrProtocolFailure, "malformed OpenCode ACP content")
		}
		if p.Update.Kind == "agent_message_chunk" && p.Update.Content.Type == "text" {
			answer.WriteString(p.Update.Content.Text)
			if n.config.StreamOutput {
				output.output(EventOutputDelta, "answer", 0, p.Update.Content.Text, "")
			}
		}
		if p.Update.Kind == "usage_update" {
			cost = nil
			if p.Update.Cost != nil && p.Update.Cost.Currency == "USD" && p.Update.Cost.Amount != nil && finite(*p.Update.Cost.Amount) && *p.Update.Cost.Amount >= 0 {
				cost = p.Update.Cost.Amount
			}
		}
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return response, ctx.Err()
		case f, ok := <-scope.events:
			if !ok {
				return response, n.conn.failure()
			}
			if err := consume(f); err != nil {
				return response, err
			}
		case ended := <-done:
			for count := len(scope.events); count > 0; count-- {
				f, ok := <-scope.events
				if !ok {
					return response, n.conn.failure()
				}
				if err := consume(f); err != nil {
					return response, err
				}
			}
			response.Usage = ended.value.Usage
			response.Accounting = &NativeAccounting{Provider: OpenCode, Model: n.model, Usage: ended.value.Usage}
			if ended.err != nil {
				return response, ended.err
			}
			switch ended.value.StopReason {
			case "cancelled":
				n.terminalInterrupt(scope, InterruptInterrupted)
				return response, errSettledInterrupt
			case "end_turn":
				n.terminalInterrupt(scope, InterruptCompleted)
			default:
				return response, errors.New("OpenCode prompt did not complete normally")
			}
			if n.config.StreamOutput {
				output.output(EventOutputMessage, "answer", 0, answer.String(), "")
			}
			return response, nil
		}
	}
}
