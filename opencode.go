package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

// Native ambient instructions append to the coding agent's system prompt.
// Keep their bytes out of environment substitution and project configuration.
func prepareOpenCode(env []string, config AgentConfig) ([]string, func(), error) {
	cleanup := func() {}
	settings := map[string]any{"update": "disable", "share": "disabled", "automations": false}
	if config.Instructions != "" {
		root := filepath.Dir(envValue(env, "XDG_STATE_HOME"))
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
	var output bytes.Buffer
	err := openCodeCommand(probe, path, []string{"auth", "list", "--format", "json", "--standalone"}, env, "", nil, &output)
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
	if json.Unmarshal(output.Bytes(), &integrations) != nil {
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

func nativeString(options map[string]any, key string) string {
	value, _ := options[key].(string)
	return value
}
