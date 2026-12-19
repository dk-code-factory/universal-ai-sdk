package agents

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func openCodeNativeFixture() {
	if openCodeSessionFixtureCommand() {
		return
	}
	if contains(os.Args, "--version") {
		fmt.Println(bindings()[OpenCode].VersionOutput)
		return
	}
	if contains(os.Args, "auth") {
		if os.Getenv("FIXTURE_AUTH") == "expired" {
			fmt.Println(`[]`)
		} else {
			fmt.Println(`[{"connections":[{"type":"credential","method":"oauth"}]}]`)
		}
		return
	}
	dec, enc := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	send := func(v any) {
		if enc.Encode(v) != nil {
			os.Exit(2)
		}
	}
	session := fmt.Sprintf("opencode-%d", os.Getpid())
	var endpoint, token string
	var pending json.RawMessage
	var ignoreCancel bool
	turns := 0
	update := func(kind string, value map[string]any) {
		value["sessionUpdate"] = kind
		send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": session, "update": value}})
	}
	finish := func(id json.RawMessage, reason string) {
		send(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": reason, "usage": map[string]any{"inputTokens": 100, "outputTokens": 20, "thoughtTokens": 5, "cachedReadTokens": 10}}})
	}
	for {
		var f wireFrame
		if dec.Decode(&f) != nil {
			return
		}
		reply := func(value any) { send(map[string]any{"jsonrpc": "2.0", "id": f.ID, "result": value}) }
		switch f.Method {
		case "initialize":
			version := bindings()[OpenCode].Version
			if os.Getenv("FIXTURE_BAD_VERSION") == "1" {
				version = "0.0.0"
			}
			reply(map[string]any{"protocolVersion": 1, "agentInfo": map[string]any{"version": version}, "agentCapabilities": map[string]any{"promptCapabilities": map[string]any{"image": true, "embeddedContext": true}, "mcpCapabilities": map[string]any{"http": os.Getenv("FIXTURE_NO_MCP") != "1"}}})
		case "session/new":
			writeOpenCodeFixtureSession(session, turns)
			var p struct {
				CWD        string `json:"cwd"`
				MCPServers []struct {
					URL     string                         `json:"url"`
					Headers []struct{ Name, Value string } `json:"headers"`
				} `json:"mcpServers"`
			}
			if json.Unmarshal(f.Params, &p) != nil || !filepath.IsAbs(p.CWD) {
				os.Exit(3)
			}
			if len(p.MCPServers) > 0 {
				endpoint = p.MCPServers[0].URL
				for _, h := range p.MCPServers[0].Headers {
					if h.Name == "Authorization" {
						token = strings.TrimPrefix(h.Value, "Bearer ")
					}
				}
			}
			options := []any{}
			for _, selection := range []struct{ id, value string }{{"model", "test/model"}, {"mode", "build"}} {
				options = append(options, map[string]any{"id": selection.id, "currentValue": selection.value, "options": []any{map[string]any{"value": selection.value}}})
			}
			reply(map[string]any{"sessionId": session, "configOptions": options})
		case "session/set_config_option":
			reply(map[string]any{})
		case "session/prompt":
			turns++
			writeOpenCodeFixtureSession(session, turns)
			var p struct {
				Prompt json.RawMessage `json:"prompt"`
			}
			_ = json.Unmarshal(f.Params, &p)
			prompt := fixtureContentText(OpenCode, p.Prompt)
			if prompt == "auth-error" {
				send(map[string]any{"jsonrpc": "2.0", "id": f.ID, "error": map[string]any{"code": -32000, "message": "secret-credential"}})
				continue
			}
			text := fixturePrompt(prompt, endpoint, token, send)
			if prompt == "approval" {
				send(map[string]any{"jsonrpc": "2.0", "id": "approval", "method": "session/request_permission", "params": map[string]any{"sessionId": session, "toolCall": map[string]any{"toolCallId": "private-call", "content": []any{}}, "options": []any{map[string]any{"optionId": "once", "kind": "allow_once"}, map[string]any{"optionId": "always", "kind": "allow_always"}, map[string]any{"optionId": "reject", "kind": "reject_once"}}}})
				var answer wireFrame
				if dec.Decode(&answer) != nil {
					return
				}
				text = string(answer.Result)
			}
			// Child/diagnostic content and array-valued tool content stay separate.
			send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": "other", "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "secret-child"}}}})
			update("agent_message_chunk", map[string]any{"_meta": map[string]any{"opencode/child-session": map[string]any{"id": "child", "parentID": session, "depth": 1}}, "content": map[string]any{"type": "text", "text": "secret-projected-child"}})
			update("tool_call", map[string]any{"toolCallId": "private-call", "kind": "read", "status": "completed", "content": []any{}})
			update("agent_thought_chunk", map[string]any{"content": map[string]any{"type": "text", "text": "secret-thinking"}})
			if prompt != "no-cost" {
				update("usage_update", map[string]any{"used": 999999, "size": 1000000, "cost": map[string]any{"amount": float64(turns) * .01, "currency": "USD"}})
			}
			// A delivered answer delta now also proves the preceding native cost
			// snapshot was consumed, allowing deterministic cancellation checks.
			update("agent_message_chunk", map[string]any{"content": map[string]any{"type": "text", "text": fmt.Sprintf("%s:%d:%s", session, turns, text)}})
			if prompt == "wait" || prompt == "ignore-cancel" {
				pending, ignoreCancel = f.ID, prompt == "ignore-cancel"
				continue
			}
			if prompt == "fail-after-usage" {
				send(map[string]any{"jsonrpc": "2.0", "id": f.ID, "error": map[string]any{"code": -32603, "message": "secret-provider-error"}})
				continue
			}
			finish(f.ID, "end_turn")
		case "session/cancel":
			if pending != nil && !ignoreCancel {
				finish(pending, "cancelled")
				pending = nil
			}
		}
	}
}

func TestOpenCodeContentAdmissionAndSnapshots(t *testing.T) {
	t.Parallel()
	ctx, cancel := contentTestContext(t)
	path := filepath.Join(t.TempDir(), "capture")
	r, config := contentFixtureRuntime(t, OpenCode, "FIXTURE_CONTENT_CAPTURE="+path)
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": config}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, team.Close)
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(a)
	text := ContentBlock{Type: ContentText, Text: "content-fixture"}
	image := ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: testContentPNG(t)}}
	document := ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:document", MediaType: "text/plain", Data: []byte("snapshot text")}}
	pdf := ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:pdf", MediaType: "application/pdf", Data: []byte("%PDF-A")}}
	conflicting := ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "data:application/pdf;base64,JVBERi1C", MediaType: "application/pdf", Data: []byte("%PDF-A")}}
	for _, blocks := range [][]ContentBlock{{text, conflicting}, {text, image, text}, {pdf, document}, {image, document}} {
		if _, err := a.MessageContent(ctx, blocks...); !errors.Is(err, ErrUnsupportedContent) {
			t.Fatal("unsupported content admitted", err)
		}
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("rejected content reached native prompt", err)
	}
	work, err := a.MessageContent(ctx, text, document, image, pdf)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := work.Wait(ctx); err != nil || !strings.Contains(result.Text, "content-fixture") {
		t.Fatal(result, err)
	}
	captures := readContentCaptures(t, path)
	var wire []struct {
		Type, Data string
		Resource   struct{ URI, Text, Blob string }
	}
	if len(captures) != 1 || json.Unmarshal(captures[0].Blocks, &wire) != nil || len(wire) != 4 || wire[1].Resource.Text != "snapshot text" || wire[2].Data != base64.StdEncoding.EncodeToString(image.Image.Data) || wire[3].Resource.URI != "urn:pdf" || wire[3].Resource.Blob != "JVBERi1B" {
		t.Fatal("accepted snapshots changed", captures)
	}
}

func TestOpenCodeTurnsDoNotConsumeChildOrigins(t *testing.T) {
	t.Parallel()
	router := &nativeRouter{n: &nativeAgent{config: AgentConfig{Provider: OpenCode}}, origins: make(map[string]nativeOrigin)}
	for i := 0; i <= nativeOriginLimit; i++ {
		scope, err := router.begin(Request{TaskID: newID()})
		if err != nil {
			t.Fatal(err)
		}
		turn := newID()
		if err := router.bindTurn(scope, turn); err != nil || scope.turn != turn {
			t.Fatal("ordinary turn lost interrupt marker", err)
		}
		if len(router.origins) != 0 {
			t.Fatal("ordinary turns retained child origins", len(router.origins))
		}
		router.end(scope)
	}
}

func TestOpenCodeCollaborationWithoutChildObservation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	input := make(chan Work, 1)
	h, err := newPreparedCollaboration(ctx, collaborationOptions{CollaborationOptions: CollaborationOptions{Work: input, MaxWork: nativeOriginLimit + 2, EventCapacity: 8 * (nativeOriginLimit + 1)}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = collabClose(t, h) })
	tools, err := h.Tools("p", testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return "ok", nil }))
	if err != nil {
		t.Fatal(err)
	}
	r := fixtureRuntime(t, OpenCode)
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": {Provider: OpenCode, Tools: tools}}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, team.Close)
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(a)
	h.mu.Lock()
	err = h.startLocked()
	h.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p", a); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= nativeOriginLimit; i++ {
		select {
		case input <- Work{ID: fmt.Sprint(i), Assignee: "p", Goal: "hello"}:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if admission := collabReceive(t, h.Admissions()); !admission.Admitted {
			t.Fatal("ordinary work rejected", i, admission)
		}
		if outcome := collabReceive(t, h.Outcomes()); outcome.Outcome.Err != nil {
			t.Fatal("ordinary work failed", i, outcome)
		}
	}
	close(input)
	collabDone(t, h.Done())
	if snapshot, err := a.NativeChildren(); err != nil || snapshot.Support != SupportUnsupported {
		t.Fatal("unsupported child capability changed", snapshot, err)
	}
}

func TestOpenCodeCheckpointAccounting(t *testing.T) {
	t.Parallel()
	team, h, input := nativeJournalFixture(t, false, fixtureRuntime(t, OpenCode), nil, false, OpenCode)
	input <- Work{ID: "opencode-work", Assignee: "p", Goal: "hello"}
	if admission := collabReceive(t, h.Admissions()); !admission.Admitted {
		t.Fatal(admission)
	}
	outcome := collabReceive(t, h.Outcomes())
	if outcome.Outcome.Err != nil || outcome.Outcome.Result.Cost.Provider != OpenCode {
		t.Fatal("journaled native work failed", outcome)
	}
	close(input)
	collabDone(t, h.Done())
	found := false
	for _, row := range nativeObservations(t, h) {
		if row.Money != nil {
			found = true
			if row.Money.Provider != string(OpenCode) || row.Money.TaskID != outcome.Outcome.Result.TaskID {
				t.Fatal("native spending identity changed", row.Money)
			}
		}
	}
	if !found || len(team.Ledger().Entries()) != 1 {
		t.Fatal("journal or ledger lost accounting", found)
	}
}

func TestOpenCodeLifecycleToolsAndAccounting(t *testing.T) {
	t.Parallel()
	r := fixtureRuntime(t, OpenCode)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var calls atomic.Int64
	var mu sync.Mutex
	var events []Event
	config := AgentConfig{Provider: OpenCode, Model: "test/model", Instructions: "Keep {env:SECRET} literal.", StreamOutput: true, Native: map[string]any{"agent": "build"}, Tools: []Tool{{Name: "add", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "number"}, "b": map[string]any{"type": "number"}}, "required": []string{"a", "b"}}, Execute: func(context.Context, json.RawMessage) (any, error) { calls.Add(1); return 42, nil }}}, OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) { return AllowOnce, nil }}
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": config}, OnEvent: func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() }})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	n := r.agents[a.c.id]
	settings := object([]byte(envValue(n.conn.cmd.Env, "OPENCODE_CONFIG_CONTENT")))
	var instructions []string
	_ = json.Unmarshal(settings["instructions"], &instructions)
	data, err := os.ReadFile(instructions[0])
	if err != nil || string(data) != config.Instructions {
		t.Fatal("instructions changed", err)
	}
	for i, prompt := range []string{"hello", "tool", "invalid-tool", "approval"} {
		work, err := a.Message(ctx, prompt)
		if err != nil {
			t.Fatal(err)
		}
		result, err := work.Wait(ctx)
		if err != nil || !strings.Contains(result.Text, fmt.Sprintf(":%d:", i+1)) || result.Cost.ReportedUSD == nil || *result.Cost.ReportedUSD < .00999 || *result.Cost.ReportedUSD > .01001 || result.Cost.EstimatedUSD != nil || result.Cost.Billing != UnknownBilling {
			t.Fatal("bad outcome/accounting", result, err)
		}
		if len(result.Cost.Models) != 1 || *result.Cost.Models[0].Input != 100 || *result.Cost.Models[0].Output != 25 || *result.Cost.Models[0].CacheRead != 10 {
			t.Fatal("context occupancy/reasoning miscounted", result.Cost)
		}
		if prompt == "approval" && (!strings.Contains(result.Text, "once") || strings.Contains(result.Text, "always")) {
			t.Fatal("permission was not allow-once", result.Text)
		}
	}
	if calls.Load() != 1 {
		t.Fatal("invalid tool input reached handler", calls.Load())
	}
	if n.conversation == r.agents[b.c.id].conversation {
		t.Fatal("instances share a conversation")
	}
	mu.Lock()
	toolCalls := make(map[string]bool)
	statuses := make(map[string]bool)
	approvals := 0
	for _, e := range events {
		if strings.Contains(string(e.Data), "secret-") || strings.Contains(string(e.Data), "private-call") {
			t.Error("private native content leaked", e)
		}
		if e.Type == "tool.call" || e.Type == "tool.result" {
			var data map[string]string
			if json.Unmarshal(e.Data, &data) != nil || data["callId"] == "" {
				t.Error("tool event lost its host identity", e)
			}
			if e.Type == "tool.call" {
				toolCalls[data["callId"]] = true
			} else {
				if !toolCalls[data["callId"]] {
					t.Error("tool result has no call event", e)
				}
				statuses[data["status"]] = true
			}
		}
		if e.Type == "approval.request" {
			approvals++
		}
	}
	if len(toolCalls) != 2 || !statuses["succeeded"] || !statuses["invalid_arguments"] || approvals != 1 {
		t.Error("tool/approval lifecycle events incomplete", toolCalls, statuses, approvals)
	}
	mu.Unlock()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(instructions[0]); !os.IsNotExist(err) {
		t.Fatal("instruction file survived close", err)
	}
}

func TestOpenCodeInterruptionAndQueuedCancellation(t *testing.T) {
	t.Parallel()
	r := fixtureRuntime(t, OpenCode)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	team, err := New(Options{Backend: r, Concurrency: 1, QueueCapacity: 1, ProviderConcurrency: map[Provider]int{OpenCode: 1}, Agents: map[string]AgentConfig{"a": {Provider: OpenCode}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(a)
	first, err := a.Message(ctx, "wait")
	if err != nil {
		t.Fatal(err)
	}
	waitNativeInterrupt(t, r.agents[a.c.id], false)
	queuedCtx, stop := context.WithCancel(ctx)
	queued, err := a.Message(queuedCtx, "must-not-run")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Message(ctx, "overflow"); !errors.Is(err, ErrQueueFull) {
		t.Fatal("queue limit not enforced", err)
	}
	stop()
	receipt, err := a.Interrupt(ctx)
	if err != nil || !receipt.Reusable || receipt.State != InterruptInterrupted {
		t.Fatal(receipt, err)
	}
	if _, err := first.Wait(ctx); !errors.Is(err, ErrInterrupted) {
		t.Fatal(err)
	}
	if _, err := queued.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	work, err := a.Message(ctx, "followup")
	if err != nil {
		t.Fatal(err)
	}
	result, err := work.Wait(ctx)
	if err != nil || !strings.Contains(result.Text, ":2:followup") || len(team.Ledger().Entries()) != 3 {
		t.Fatal("unexpected replay or missing accounting", result, err)
	}
}

func TestOpenCodeRejectsUnsupportedBeforeSetup(t *testing.T) {
	t.Parallel()
	for _, config := range []AgentConfig{
		{Provider: OpenCode, OutputSchema: countOutputSchema()},
		{Provider: OpenCode, Billing: API},
		{Provider: OpenCode, Billing: Subscription},
		{Provider: OpenCode, Native: map[string]any{"permissionMode": "bypass"}},
	} {
		if _, err := New(Options{Backend: &SDKRuntime{}, Agents: map[string]AgentConfig{"a": config}}); !errors.Is(err, ErrUnsupportedFeature) {
			t.Fatal("constructor accepted unsupported capability", config, err)
		} else if config.OutputSchema != nil && !errors.Is(err, ErrUnsupportedOutputSchema) {
			t.Fatal("constructor lost specific unsupported-schema error", err)
		}
		if err := (&SDKRuntime{}).Start(context.Background(), Request{AgentID: "a", Agent: config}); !errors.Is(err, ErrUnsupportedFeature) {
			t.Fatal("direct runtime reached setup", config, err)
		} else if config.OutputSchema != nil && !errors.Is(err, ErrUnsupportedOutputSchema) {
			t.Fatal("runtime lost specific unsupported-schema error", err)
		}
	}
	s, err := ReviewedCapabilities(OpenCode)
	if err != nil || s.Lookup(FeatureStructuredOutput).Support != SupportUnsupported || s.Lookup(FeatureInterrupt).Support != SupportSupported || s.Lookup(FeatureNativeChildren).Support != SupportUnsupported {
		t.Fatal(s, err)
	}
}

func TestOpenCodeFailurePreservesPartialAndPoisonsConversation(t *testing.T) {
	t.Parallel()
	for _, prompt := range []string{"fail-after-usage", "auth-error"} {
		t.Run(prompt, func(t *testing.T) {
			t.Parallel()
			r := fixtureRuntime(t, OpenCode)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			request := Request{AgentID: "a", TaskID: "task", Agent: AgentConfig{Provider: OpenCode}}
			cleanupFixtureAgent(t, r, "a")
			if err := r.Start(ctx, request); err != nil {
				t.Fatal(err)
			}
			request.Prompt = prompt
			response, err := r.Run(ctx, request, nil)
			if err == nil || strings.Contains(err.Error(), "secret-") {
				t.Fatal(response, err)
			}
			if prompt == "auth-error" && !errors.Is(err, ErrAuthenticationRequired) {
				t.Fatal("authentication error lost", err)
			}
			if prompt == "fail-after-usage" && (!strings.Contains(response.Text, prompt) || response.Accounting.ReportedUSD == nil) {
				t.Fatal("available partial result lost", response)
			}
			if _, err := r.Run(ctx, request, nil); !errors.Is(err, ErrConversationLost) {
				t.Fatal("uncertain work replayed", err)
			}
		})
	}
}

func TestOpenCodeHardCancellationAndUncertainInterruption(t *testing.T) {
	t.Parallel()
	for _, hard := range []bool{false, true} {
		t.Run(fmt.Sprint(hard), func(t *testing.T) {
			t.Parallel()
			r := fixtureRuntime(t, OpenCode)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			request := Request{AgentID: "a", TaskID: "task", Agent: AgentConfig{Provider: OpenCode}, Prompt: "ignore-cancel"}
			cleanupFixtureAgent(t, r, "a")
			if err := r.Start(ctx, request); err != nil {
				t.Fatal(err)
			}
			work, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { _, err := r.Run(work, request, nil); done <- err }()
			waitNativeInterrupt(t, r.agents["a"], false)
			if hard {
				stop()
			} else {
				control, end := context.WithTimeout(ctx, 30*time.Millisecond)
				defer end()
				receipt, err := r.Interrupt(control, InterruptRequest{AgentID: "a", TaskID: "task"})
				if err == nil || receipt.Reusable || receipt.State != InterruptUncertain {
					t.Fatal("notification alone established settlement", receipt, err)
				}
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("uncertain turn succeeded")
				}
			case <-ctx.Done():
				t.Fatal("cancellation did not finish")
			}
			if _, err := r.Run(ctx, request, nil); !errors.Is(err, ErrConversationLost) {
				t.Fatal("uncertain conversation reused", err)
			}
		})
	}
}

func TestOpenCodeCostGapAndNegotiation(t *testing.T) {
	t.Parallel()
	r := fixtureRuntime(t, OpenCode)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	request := Request{AgentID: "a", TaskID: "task", Agent: AgentConfig{Provider: OpenCode, Model: "test/model"}}
	cleanupFixtureAgent(t, r, "a")
	if err := r.Start(ctx, request); err != nil {
		t.Fatal(err)
	}
	for i, prompt := range []string{"hello", "no-cost", "after-gap", "known-again"} {
		request.Prompt = prompt
		response, err := r.Run(ctx, request, nil)
		if err != nil {
			t.Fatal(err)
		}
		known := response.Accounting.ReportedUSD != nil
		if known != (i == 0 || i == 3) {
			t.Fatal("unknown gap charged to later task", i, response.Accounting)
		}
	}
	for _, extra := range []string{"FIXTURE_BAD_VERSION=1", "FIXTURE_NO_MCP=1"} {
		r := fixtureRuntime(t, OpenCode, extra)
		cleanupFixtureAgent(t, r, "bad")
		config := AgentConfig{Provider: OpenCode, Tools: []Tool{{Name: "a", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { return nil, nil }}}}
		if err := r.Start(ctx, Request{AgentID: "bad", Agent: config}); err == nil {
			t.Fatal("unsupported binding/capability accepted", extra)
		}
	}
	if err := r.Login(ctx, OpenCode, LoginOptions{Mode: LoginHeadless}); err != nil {
		t.Fatal("cached native metadata did not permit headless reuse", err)
	}
	for _, key := range []string{"OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG", "OPENCODE_TEST_HOME", "OPENCODE_DB"} {
		conflict := &SDKRuntime{Directory: r.Directory, Env: append(append([]string(nil), r.Env...), key+"=foreign")}
		if _, err := conflict.environment(OpenCode, UnknownBilling); !errors.Is(err, ErrOwnershipConflict) {
			t.Fatal("private state override accepted", key, err)
		}
	}
}

// Explicit opt-in: this test sends model work using already-provisioned native
// credentials. Installation and login are always separate caller operations.
func TestOpenCodeLiveSmoke(t *testing.T) {
	t.Parallel()
	if os.Getenv("UNIVERSAL_OPENCODE_LIVE") != "1" {
		t.Skip("set UNIVERSAL_OPENCODE_LIVE=1 and UNIVERSAL_OPENCODE_RUNTIME to run pinned live smoke")
	}
	directory := os.Getenv("UNIVERSAL_OPENCODE_RUNTIME")
	if directory == "" {
		t.Fatal("UNIVERSAL_OPENCODE_RUNTIME is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := &SDKRuntime{Directory: directory}
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": {Provider: OpenCode, Model: os.Getenv("UNIVERSAL_OPENCODE_MODEL"), Instructions: "Reply in text. Do not modify files or run commands."}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(a)
	for _, prompt := range []string{"Remember the word orchid. Reply orchid.", "What word did I ask you to remember?"} {
		work, err := a.Message(ctx, prompt)
		if err != nil {
			t.Fatal(err)
		}
		result, err := work.Wait(ctx)
		if err != nil || !strings.Contains(strings.ToLower(result.Text), "orchid") {
			t.Fatal("live conversation failed", err)
		}
	}
}
