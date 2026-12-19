package agents

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestOpenCodeFIFOAndProviderConcurrency(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}, 2), make(chan struct{}, 2)
	r := fixtureRuntime(t, OpenCode)
	config := AgentConfig{Provider: OpenCode, Tools: []Tool{{Name: "add", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-release:
			return 42, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}}}
	team, ctx := workloadTeam(t, Options{Backend: r, Concurrency: 2, ProviderConcurrency: map[Provider]int{OpenCode: 1}, Agents: map[string]AgentConfig{"a": config}})
	a, b := workloadAgent(t, team, ctx, "a"), workloadAgent(t, team, ctx, "a")
	defer runtime.KeepAlive(a)
	defer runtime.KeepAlive(b)
	first := workloadMessage(t, a, ctx, "tool")
	workloadReceive(t, ctx, entered)
	second := workloadMessage(t, a, ctx, "second")
	third := workloadMessage(t, a, ctx, "third")
	other := workloadMessage(t, b, ctx, "tool")
	workloadEventually(t, ctx, func() bool { s := team.Status(); return s.Running+s.Queued == 4 })
	if s := team.Status(); s.Running != 1 || s.Queued != 3 || s.Providers[OpenCode].Running != 1 {
		t.Fatal("provider capacity was not shared across native instances", s)
	}
	select {
	case <-entered:
		t.Fatal("second native instance bypassed provider capacity")
	default:
	}
	release <- struct{}{}
	if _, err := first.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	workloadReceive(t, ctx, entered)
	release <- struct{}{}
	for _, check := range []struct {
		handle *TaskHandle
		text   string
	}{{second, ":2:second"}, {third, ":3:third"}, {other, ":1:42"}} {
		result, err := check.handle.Wait(ctx)
		if err != nil || !strings.Contains(result.Text, check.text) || result.Provider != OpenCode {
			t.Fatal("native FIFO or independent conversation changed", result, err)
		}
	}
	if len(team.Ledger().Entries()) != 4 || len(a.Results()) != 3 || len(b.Results()) != 1 {
		t.Fatal("accepted work lost its terminal outcome")
	}
}

func TestOpenCodeActiveCancellationAccountingAndExplicitRecovery(t *testing.T) {
	t.Parallel()
	for _, shutdown := range []bool{false, true} {
		name := "context"
		if shutdown {
			name = "shutdown"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := fixtureRuntime(t, OpenCode)
			output := make(chan struct{}, 1)
			team, ctx := workloadTeam(t, Options{Backend: r, Agents: map[string]AgentConfig{"a": {Provider: OpenCode, StreamOutput: true}}, OnEvent: func(e Event) {
				if e.Type == EventOutputDelta {
					select {
					case output <- struct{}{}:
					default:
					}
				}
			}})
			a := workloadAgent(t, team, ctx, "a")
			defer runtime.KeepAlive(a)
			activeCtx, stop := context.WithCancel(ctx)
			defer stop()
			active := workloadMessage(t, a, activeCtx, "wait")
			// The subprocess sends its native cost before this answer delta.
			workloadReceive(t, ctx, output)
			queued := workloadMessage(t, a, ctx, "must-not-run")
			if shutdown {
				closed := make(chan error, 1)
				go func() { closed <- a.Close() }()
				if err := workloadReceive(t, ctx, closed); err != nil {
					t.Fatal(err)
				}
			} else {
				stop()
			}
			partial, err := active.Wait(ctx)
			if err == nil || !strings.Contains(partial.Text, ":1:wait") || partial.Cost.ReportedUSD == nil || *partial.Cost.ReportedUSD != .01 || partial.Cost.EstimatedUSD != nil || partial.Cost.ChargedUSD != nil || partial.Cost.Billing != UnknownBilling {
				t.Fatal("canceled native work lost partial accounting or fabricated cost", partial, err)
			}
			blocked, err := queued.Wait(ctx)
			if err == nil || blocked.Text != "" || blocked.Cost.ReportedUSD != nil {
				t.Fatal("pending work was replayed or charged", blocked, err)
			}
			if !shutdown && !errors.Is(err, ErrConversationLost) {
				t.Fatal("uncertain conversation did not fail explicitly", err)
			}
			// Recovery requires an explicitly created, independently owned agent.
			fresh := workloadAgent(t, team, ctx, "a")
			defer runtime.KeepAlive(fresh)
			recovered, err := workloadMessage(t, fresh, ctx, "fresh").Wait(ctx)
			if err != nil || !strings.Contains(recovered.Text, ":1:fresh") || recovered.AgentID == partial.AgentID || recovered.Provider != OpenCode {
				t.Fatal("explicit recovery failed or substituted a provider", recovered, err)
			}
			ids := make(map[string]bool)
			for _, row := range team.Ledger().Entries() {
				if row.TaskID == "" || ids[row.TaskID] || row.Provider != OpenCode {
					t.Fatal("accepted task identity changed", row)
				}
				ids[row.TaskID] = true
			}
			if len(ids) != 3 || len(a.Results()) != 2 {
				t.Fatal("cancellation/recovery duplicated or lost an outcome", ids, a.Results())
			}
		})
	}
}

func TestOpenCodeToolAuthenticationInputAndApprovalDenial(t *testing.T) {
	t.Parallel()
	r := fixtureRuntime(t, OpenCode)
	var calls atomic.Int32
	team, ctx := workloadTeam(t, Options{Backend: r, Agents: map[string]AgentConfig{"a": {Provider: OpenCode, OnInput: func(context.Context, string) (string, error) { return "Go", nil }, Tools: []Tool{{Name: "add", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { calls.Add(1); return 42, nil }}}}}})
	a := workloadAgent(t, team, ctx, "a")
	defer runtime.KeepAlive(a)
	n := r.agents[a.c.id]
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, n.tools.url, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"add","arguments":{}}}`))
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized || calls.Load() != 0 {
		t.Fatal("unauthenticated Go tool executed", response.StatusCode, calls.Load())
	}
	for _, check := range []struct{ prompt, want string }{{"tool", "42"}, {"input", "Go"}, {"approval", "reject"}} {
		result, err := workloadMessage(t, a, ctx, check.prompt).Wait(ctx)
		if err != nil || !strings.Contains(result.Text, check.want) || strings.Contains(result.Text, "always") {
			t.Fatal("native tool/input/denial contract changed", result, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatal("native tool registration lost authenticated access", calls.Load())
	}
}

// A separate unknown/decreasing snapshot breaks the baseline; a later task must
// not absorb unaccounted previous work. Native USD already includes children.
func TestOpenCodeNativeCostResetAndChildCoverage(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := fixtureRuntime(t, OpenCode)
	cleanupFixtureAgent(t, r, "a")
	request := Request{AgentID: "a", TaskID: "task", Agent: AgentConfig{Provider: OpenCode, Model: "test/model"}, Prompt: "hello"}
	if err := r.Start(ctx, request); err != nil {
		t.Fatal(err)
	}
	// The fixture's first snapshot is .01. Simulate an earlier .02 native
	// cumulative baseline, as after a native reset within the same session.
	r.agents["a"].openCodeCost = USD(.02)
	response, err := r.Run(ctx, request, nil)
	if err != nil || response.Accounting.ReportedUSD != nil {
		t.Fatal("decreasing cumulative cost became a charge", response, err)
	}
	response, err = r.Run(ctx, request, nil)
	cost := estimate(response.Accounting, nil, false, request.Agent, PriceBook{OpenCode: {"test/model": {Input: 1, Output: 2}}})
	if err != nil || cost.ReportedUSD == nil || *cost.ReportedUSD != .01 || cost.EstimatedUSD != nil || cost.KnownEstimatedUSD == 0 || cost.ChargedUSD != nil || !contains(cost.Notes, "child_and_tool_usage_unreported") {
		t.Fatal("native child coverage or unknown costs fabricated", cost, err)
	}
}
