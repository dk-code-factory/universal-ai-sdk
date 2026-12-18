package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Test subprocesses model only reviewed commands, with isolated on-disk fixture
// state. No credential or archive test contacts a provider or consumes quota.
func openCodeSessionFixtureCommand() bool {
	if contains(os.Args, "auth") && contains(os.Args, "export") {
		if os.Getenv("FIXTURE_AUTH_EXPORT_FAIL") == "1" {
			fmt.Fprintln(os.Stderr, "secret-auth-export-error")
			os.Exit(2)
		}
		fmt.Println(`[{"id":"fixture","integrationID":"test","active":true,"value":"secret-fixture-credential"}]`)
		return true
	}
	if contains(os.Args, "auth") && contains(os.Args, "import") {
		data, err := io.ReadAll(os.Stdin)
		if err != nil || !strings.Contains(string(data), "secret-fixture-credential") || !filepath.IsAbs(os.Getenv("OPENCODE_DB")) {
			os.Exit(3)
		}
		if os.Getenv("FIXTURE_AUTH_IMPORT_FAIL") == "1" {
			fmt.Fprintln(os.Stderr, "secret-auth-import-error")
			os.Exit(2)
		}
		if err = os.WriteFile(os.Getenv("OPENCODE_DB"), []byte("secret-fixture-credential-store"), 0600); err != nil {
			os.Exit(3)
		}
		return true
	}
	if contains(os.Args, "session") && contains(os.Args, "export") {
		if !contains(os.Args, "--standalone") {
			os.Exit(3)
		}
		path := os.Getenv("OPENCODE_DB")
		if path == "" || path == ":memory:" {
			os.Exit(3)
		}
		data, err := os.ReadFile(path + ".fixture-session")
		if err != nil {
			os.Exit(3)
		}
		var archive struct {
			SessionID string `json:"sessionId"`
		}
		if json.Unmarshal(data, &archive) != nil || !contains(os.Args, archive.SessionID) {
			os.Exit(3)
		}
		if os.Getenv("FIXTURE_SESSION_EXPORT_WAIT") == "1" {
			time.Sleep(time.Minute)
		}
		if os.Getenv("FIXTURE_SESSION_EXPORT_FAIL") == "1" {
			fmt.Print(`{"incomplete":`)
			fmt.Fprintln(os.Stderr, "secret-native-export-error")
			os.Exit(2)
		}
		_, _ = os.Stdout.Write(data)
		return true
	}
	return false
}
func writeOpenCodeFixtureSession(id string, turns int) {
	path := os.Getenv("OPENCODE_DB")
	if path == "" {
		return
	}
	data, _ := json.Marshal(map[string]any{"sessionId": id, "turns": turns})
	if os.WriteFile(path+".fixture-session", data, 0600) != nil {
		os.Exit(3)
	}
}

func TestOpenCodeSessionLogExportAndIsolation(t *testing.T) {
	t.Parallel()
	r := fixtureRuntime(t, OpenCode)
	persistent := filepath.Join(r.Directory, "state/opencode/data/opencode")
	if err := os.MkdirAll(persistent, 0700); err != nil {
		t.Fatal(err)
	}
	history := filepath.Join(persistent, "opencode.db")
	if err := os.WriteFile(history, []byte("persistent-history-must-survive"), 0600); err != nil {
		t.Fatal(err)
	}
	m, _ := testSessionLogManager(t, FileSessionLogOptions{SessionLogFileOptions: SessionLogFileOptions{Formats: SessionLogSDK | SessionLogNative}})
	o, err := New(Options{Backend: r, SessionLogManager: m, Agents: map[string]AgentConfig{"a": {Provider: OpenCode, Model: "test/model", StreamOutput: true, Instructions: "private ambient instructions"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	r.mu.Lock()
	nativeA, nativeB := r.agents[a.c.id], r.agents[b.c.id]
	r.mu.Unlock()
	pathA, pathB := envValue(nativeA.executionEnv, "OPENCODE_DB"), envValue(nativeB.executionEnv, "OPENCODE_DB")
	if pathA == pathB || pathA == ":memory:" || !strings.Contains(pathA, "/executions/agent-") || envValue(nativeA.executionEnv, "OPENCODE_CONFIG_DIR") != filepath.Join(r.Directory, "state/opencode/config/opencode") {
		t.Fatal("execution and login configuration not separated", pathA, pathB)
	}
	result, err := o.Run(ctx, "a", "hello") // Independent wrapper is also logged.
	if err != nil || result.Text == "" {
		t.Fatal(result, err)
	}
	h, err := a.Message(ctx, "hello")
	if err != nil {
		t.Fatal(err)
	}
	answer, err := h.Wait(ctx)
	if err != nil || answer.Cost.ReportedUSD == nil {
		t.Fatal(answer, err)
	}
	log := a.c.log.log.(*fileSessionLog)
	if err = log.Sync(ctx); err != nil {
		t.Fatal("export beside active ACP", err)
	}
	select {
	case <-nativeA.conn.exited:
		t.Fatal("archive export closed ACP")
	default:
	}
	archivePath := filepath.Join(m.options.Root, o.runID, "a", a.c.id+".native.json")
	data, err := os.ReadFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"turns":1`) || strings.Contains(string(data), "credential") {
		t.Fatal("not a session-only archive", string(data))
	}
	h, err = a.Message(ctx, "hello again")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Dir(pathA)); !os.IsNotExist(err) {
		t.Fatal("owned execution storage survived close", err)
	}
	if _, err = os.Stat(pathB); err != nil {
		t.Fatal("closing one agent removed another execution", err)
	}
	data, err = os.ReadFile(archivePath)
	if err != nil || !strings.Contains(string(data), `"turns":2`) {
		t.Fatal("final archive lost before execution cleanup", string(data), err)
	}
	sdkPath := filepath.Join(m.options.Root, o.runID, "a", a.c.id+".sdk.jsonl")
	data, err = os.ReadFile(sdkPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"secret-fixture-credential", "secret-thinking", "secret-projected-child", "secret-child", "private ambient instructions"} {
		if strings.Contains(string(data), secret) {
			t.Fatal("SDK log retained excluded native payload", secret)
		}
	}
	if err = o.Close(); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(history)
	if err != nil || string(data) != "persistent-history-must-survive" {
		t.Fatal("persistent history changed", string(data), err)
	}
	entries, err := os.ReadDir(filepath.Join(r.Directory, "state/opencode/executions"))
	if err != nil || len(entries) != 0 {
		t.Fatal("execution directories leaked", entries, err)
	}
}

func TestOpenCodeSessionLogFailureAndCancellationCleanup(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"success", "startup", "model", "auth-export", "import", "export", "cancel", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var reports atomic.Int32
			extra := []string{}
			switch mode {
			case "startup":
				extra = append(extra, "FIXTURE_BAD_VERSION=1")
			case "auth-export":
				extra = append(extra, "FIXTURE_AUTH_EXPORT_FAIL=1")
			case "import":
				extra = append(extra, "FIXTURE_AUTH_IMPORT_FAIL=1")
			case "export":
				extra = append(extra, "FIXTURE_SESSION_EXPORT_FAIL=1")
			}
			r := fixtureRuntime(t, OpenCode, extra...)
			m, _ := testSessionLogManager(t, FileSessionLogOptions{SessionLogFileOptions: SessionLogFileOptions{Formats: SessionLogSDK | SessionLogNative}, OnError: func(_ SessionLogMetadata, err error) {
				reports.Add(1)
				if strings.Contains(err.Error(), "secret") {
					t.Error("export failure leaked stderr")
				}
			}})
			model := ""
			if mode == "model" {
				model = "missing/model"
			}
			output := make(chan struct{}, 1)
			o, err := New(Options{Backend: r, SessionLogManager: m, Agents: map[string]AgentConfig{"a": {Provider: OpenCode, StreamOutput: true, Model: model}}, OnEvent: func(e Event) {
				if e.Type == EventOutputDelta {
					select {
					case output <- struct{}{}:
					default:
					}
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer o.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			a, err := o.Start(ctx, "a")
			if mode == "startup" || mode == "import" || mode == "model" || mode == "auth-export" {
				if err == nil {
					t.Fatal("startup failure accepted")
				}
				if mode == "model" {
					paths, _ := filepath.Glob(filepath.Join(m.options.Root, o.runID, "a", "*.native.json"))
					if len(paths) != 1 {
						t.Fatal("no failed-startup archive")
					}
					data, err := os.ReadFile(paths[0])
					if err != nil || !strings.Contains(string(data), `"turns":0`) {
						t.Fatal("partial native history removed before final archive", string(data), err)
					}
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				prompt := "hello"
				if mode == "cancel" || mode == "timeout" {
					prompt = "wait"
				}
				turnCtx, cancelTurn := context.WithCancel(ctx)
				if mode == "timeout" {
					cancelTurn()
					turnCtx, cancelTurn = context.WithTimeout(ctx, 2*time.Second)
				}
				defer cancelTurn()
				task, err := a.Message(turnCtx, prompt)
				if err != nil {
					t.Fatal(err)
				}
				if mode == "cancel" {
					select {
					case <-output:
						cancelTurn()
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
				result, err := task.Wait(ctx)
				if mode == "cancel" || mode == "timeout" {
					if err == nil {
						t.Fatal("canceled task succeeded")
					}
				} else if err != nil || result.Text == "" || result.Cost.ReportedUSD == nil {
					t.Fatal("logging changed result", result, err)
				}
				closeErr := a.Close()
				if (closeErr != nil) != (mode == "export") {
					t.Fatal("close export outcome", closeErr)
				}
				if mode == "export" {
					if reports.Load() != 1 {
						t.Fatal("export failure not reported")
					}
				} else {
					archive, err := os.ReadFile(filepath.Join(m.options.Root, o.runID, "a", a.c.id+".native.json"))
					if err != nil || !strings.Contains(string(archive), `"turns":1`) {
						t.Fatal("no final snapshot", string(archive), err)
					}
				}
			}
			if entries, err := os.ReadDir(filepath.Join(r.Directory, "state/opencode/executions")); err != nil || len(entries) != 0 {
				t.Fatal("failed or canceled execution leaked", entries, err)
			}
			r.mu.Lock()
			agents, pending := len(r.agents), len(r.initializing)
			r.mu.Unlock()
			if agents != 0 || pending != 0 {
				t.Fatal("owned process registry leaked", agents, pending)
			}
		})
	}
}

func TestOpenCodeNativeExportTimeoutDoesNotLoseConversation(t *testing.T) {
	t.Parallel()
	r := fixtureRuntime(t, OpenCode, "FIXTURE_SESSION_EXPORT_WAIT=1")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	config := AgentConfig{Provider: OpenCode}
	if err := r.Start(ctx, Request{AgentID: "owned", Agent: config}); err != nil {
		t.Fatal(err)
	}
	defer r.CloseAgent(context.Background(), "owned")
	exporter, err := r.NativeSessionExporter("owned", OpenCode)
	if err != nil {
		t.Fatal(err)
	}
	exportCtx, cancelExport := context.WithTimeout(ctx, 30*time.Millisecond)
	err = exporter(exportCtx, io.Discard)
	cancelExport()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("export ignored deadline", err)
	}
	response, err := r.Run(ctx, Request{AgentID: "owned", Agent: config, Prompt: "hello"}, nil)
	if err != nil || response.Text == "" {
		t.Fatal("archive timeout lost native conversation", response, err)
	}
	if err = r.CloseAgent(ctx, "owned"); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(r.Directory, "state/opencode/executions"))
	if err != nil || len(entries) != 0 {
		t.Fatal("export subprocess retained execution state", err)
	}
}

func TestOpenCodeSessionLogIdleHistoryUpdates(t *testing.T) {
	t.Parallel()
	var exports atomic.Int32
	manager, clock := testSessionLogManager(t, FileSessionLogOptions{SessionLogFileOptions: SessionLogFileOptions{Formats: SessionLogNative}})
	log := openTestSessionLog(t, manager, "idle", func(_ context.Context, w io.Writer) error {
		exports.Add(1)
		_, err := io.WriteString(w, `{"snapshot":true}`)
		return err
	})
	router := &nativeRouter{n: &nativeAgent{config: AgentConfig{Provider: OpenCode}, nativeHistoryDirty: log.NativeHistoryDirty}, root: "owned-session"}
	router.route(wireFrame{Method: "session/update", Params: json.RawMessage(`{"sessionId":"other-session","update":{"sessionUpdate":"agent_message_chunk"}}`)})
	clock.advance(time.Minute)
	if exports.Load() != 0 {
		t.Fatal("unowned history triggered export")
	}
	router.route(wireFrame{Method: "session/update", Params: json.RawMessage(`{"sessionId":"owned-session","update":{"sessionUpdate":"usage_update"}}`)})
	clock.advance(time.Minute)
	if exports.Load() != 1 || router.active != nil {
		t.Fatal("idle owned history was not exported", exports.Load())
	}
	clock.advance(time.Minute)
	if exports.Load() != 1 {
		t.Fatal("idle session repeated export")
	}
}
