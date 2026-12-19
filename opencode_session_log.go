package agents

import (
	"bytes"
	"context"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// One-shot native commands own their process groups, including standalone
// servers. Neither stdout errors nor stderr are retained as diagnostics.
func openCodeCommand(ctx context.Context, executable string, args, env []string, directory string, input io.Reader, output io.Writer) error {
	cmd := exec.CommandContext(ctx, executable, args...)
	cmd.Env, cmd.Dir, cmd.Stdin, cmd.Stdout, cmd.Stderr = env, directory, input, output, io.Discard
	configureProcess(cmd)
	cmd.Cancel = func() error { killProcess(cmd); return nil }
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		return typed(ErrUnavailable, "OpenCode command could not start")
	}
	err := cmd.Wait()
	killProcess(cmd) // Also reap descendants left by a successfully exited CLI.
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return typed(ErrUnavailable, "OpenCode command failed; inspect the native application locally")
	}
	return nil
}

// Configuration and login remain persistent. Conversation databases, cache,
// native logs and transient state belong to this one disposable execution.
// Native export/import transfers credentials only in memory, never a file.
func prepareOpenCodeExecution(ctx context.Context, executable string, env []string, config AgentConfig) ([]string, func(), error) {
	root := filepath.Dir(envValue(env, "XDG_DATA_HOME"))
	owned := filepath.Join(root, "executions")
	if err := os.MkdirAll(owned, 0700); err != nil {
		return nil, nil, err
	}
	dir, err := os.MkdirTemp(owned, "agent-")
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	prepared := false
	defer func() {
		if !prepared {
			cleanup()
		}
	}()
	isolated := mergeEnv(env, []string{"XDG_DATA_HOME=" + filepath.Join(dir, "data"), "XDG_CACHE_HOME=" + filepath.Join(dir, "cache"), "XDG_STATE_HOME=" + filepath.Join(dir, "state"), "OPENCODE_DB=" + filepath.Join(dir, "opencode.db")})
	var credentials bytes.Buffer
	defer func() { clear(credentials.Bytes()) }()
	if err = openCodeCommand(ctx, executable, []string{"auth", "export", "--standalone"}, env, config.Directory, nil, &credentials); err != nil {
		return nil, nil, err
	}
	if err = openCodeCommand(ctx, executable, []string{"auth", "import", "--standalone"}, isolated, config.Directory, bytes.NewReader(credentials.Bytes()), io.Discard); err != nil {
		return nil, nil, err
	}
	// Keep ambient instruction files inside execution ownership as well.
	isolated, instructionsCleanup, err := prepareOpenCode(isolated, config)
	if err != nil {
		return nil, nil, err
	}
	prepared = true
	return isolated, func() { instructionsCleanup(); cleanup() }, nil
}

// NativeSessionExporter performs only capability lookup here; the logical agent
// need not have started yet. Its native session identifier never crosses this API.
func (r *SDKRuntime) NativeSessionExporter(agentID string, provider Provider) (NativeSessionExporter, error) {
	if provider != OpenCode {
		return nil, typed(ErrUnsupportedFeature, "native session export is not reviewed for this provider")
	}
	return func(ctx context.Context, writer io.Writer) error {
		r.mu.Lock()
		n := r.agents[agentID]
		if n == nil && r.initializing[agentID] != nil {
			n = r.initializing[agentID].finalExport
		}
		if n == nil || n.config.Provider != OpenCode {
			r.mu.Unlock()
			return typed(ErrUnavailable, "native session is not initialized")
		}
		r.mu.Unlock()
		// Close and export serialize on execution ownership, without blocking the
		// runtime registry or another agent while this command runs.
		n.exportMu.Lock()
		defer n.exportMu.Unlock()
		if n.executionClosed {
			return typed(ErrUnavailable, "native execution is closed")
		}
		if !privateNativeKey(n.conversation) || strings.HasPrefix(n.conversation, "-") {
			return typed(ErrProtocolFailure, "invalid owned native session")
		}
		if n.executable == "" {
			res, err := n.openCode.do(ctx, "GET", "/api/experimental/session/"+url.PathEscape(n.conversation)+"/export", nil)
			if err != nil {
				return err
			}
			defer res.Body.Close()
			_, err = io.Copy(writer, res.Body)
			return err
		}
		return openCodeCommand(ctx, n.executable, []string{"session", "export", n.conversation, "--standalone"}, n.executionEnv, n.config.Directory, nil, writer)
	}, nil
}

var _ BackendNativeSessionExporter = (*SDKRuntime)(nil)
