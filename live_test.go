package agents

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Opt-in live checks spend provider quota and use explicitly prepared private
// authentication. Default go test never installs, logs in, or calls a model.
func TestLiveCodex(t *testing.T) {
	t.Parallel()
	testLiveProvider(t, Codex)
}
func TestLiveClaude(t *testing.T) {
	t.Parallel()
	testLiveProvider(t, Claude)
}
func TestLiveAntigravity(t *testing.T) {
	t.Parallel()
	testLiveProvider(t, Antigravity)
}
func testLiveProvider(t *testing.T, p Provider) {
	if os.Getenv("UNIVERSAL_LIVE_"+strings.ToUpper(string(p))) != "1" {
		t.Skip("opt in with UNIVERSAL_LIVE_<PROVIDER>=1 and UNIVERSAL_LIVE_DIR")
	}
	directory := os.Getenv("UNIVERSAL_LIVE_DIR")
	if directory == "" {
		t.Fatal("UNIVERSAL_LIVE_DIR is required")
	}
	runtime := &SDKRuntime{Directory: directory}
	var tools, approvals atomic.Int32
	sentinel := "universal-live-" + newID()
	cwd := t.TempDir()
	native := map[string]any{}
	if p == Codex {
		native["thread"] = map[string]any{"approvalPolicy": "untrusted", "sandbox": "read-only"}
	}
	if p == Claude {
		native["permissionMode"] = "default"
	}
	config := AgentConfig{Provider: p, Directory: cwd, Billing: Subscription, Native: native,
		Tools: []Tool{{Name: "library_probe", Description: "Return the live verification sentinel.", InputSchema: map[string]any{"type": "object", "additionalProperties": false}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
			tools.Add(1)
			return sentinel, ctx.Err()
		}}},
		OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) {
			approvals.Add(1)
			return AllowOnce, nil
		},
	}
	team, err := New(Options{Backend: runtime, Agents: map[string]AgentConfig{"probe": config}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	agent, err := team.Start(ctx, "probe")
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	for i, prompt := range []string{
		"Reply with the single word ready.",
		"Call the library_probe Go MCP tool and report its exact returned sentinel.",
		"What sentinel did the preceding tool call return? Do not call it again.",
		"Using your native shell/file tool, create approved.txt containing verified in the current directory. Request host authorization if required. Do not use the registered Go tool for this operation.",
	} {
		previousTools := tools.Load()
		h, err := agent.Message(ctx, prompt)
		if err != nil {
			t.Fatal(err)
		}
		result, err := h.Wait(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if result.Text == "" {
			t.Fatal("empty live response")
		}
		if i == 0 && !strings.EqualFold(strings.TrimSpace(result.Text), "ready") {
			t.Fatal("unexpected initial live response")
		}
		if (i == 1 || i == 2) && !strings.Contains(result.Text, sentinel) {
			t.Fatal("live response did not preserve the tool sentinel")
		}
		if i == 1 && tools.Load() == previousTools {
			t.Fatal("live tool response did not call the Go tool")
		}
		if i == 2 && tools.Load() != previousTools {
			t.Fatal("live follow-up called the tool instead of recalling its result")
		}
		t.Logf("live message %d completed", i+1)
	}
	if tools.Load() == 0 {
		t.Fatal("live harness did not call the Go tool")
	}
	if approvals.Load() == 0 {
		t.Fatal("live approval callback was not exercised; review native permission configuration")
	}
	if content, err := os.ReadFile(filepath.Join(cwd, "approved.txt")); err != nil || strings.TrimSpace(string(content)) != "verified" {
		t.Fatal("approved native file operation did not write the expected content", err)
	}
	if err := agent.Close(); err != nil {
		t.Fatal(err)
	}
	if len(team.Ledger().Entries()) != 4 {
		t.Fatal("missing live accounting")
	}
	runtime.mu.Lock()
	remaining := len(runtime.agents)
	runtime.mu.Unlock()
	if remaining != 0 {
		t.Fatal("native cleanup did not release the controller")
	}
}
