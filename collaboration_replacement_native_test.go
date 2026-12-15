package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestReplacementNativeParent7To10Child3To500(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	release := filepath.Join(t.TempDir(), "child-release")
	input := make(chan Work, 2)
	h, err := NewCollaboration(ctx, CollaborationOptions{Work: input, EventCapacity: 1024, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	var team *Orchestrator
	var old, candidate *Agent
	t.Cleanup(func() {
		cancel()
		_ = os.WriteFile(release, nil, 0600)
		_ = h.Close()
		if team != nil {
			closeChildTeam(t, team, cancel)
		}
		runtime.KeepAlive(old)
		runtime.KeepAlive(candidate)
	})
	events := make(chan Event, 128)
	childCalls := make(chan NativeToolExecution, 2)
	tools, err := h.Tools("a", RoomOperations()...)
	if err != nil {
		t.Fatal(err)
	}
	tools = append(tools, Tool{Name: "child_tool", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
		info, ok := NativeToolContext(ctx)
		if !ok || info.OriginKnown || info.TaskID != "" || info.WorkID != "" {
			return nil, errors.New("child fabricated host authority")
		}
		childCalls <- info
		return "ok", nil
	}})
	backend := fixtureRuntime(t, Claude, "FIXTURE_CHILD_RELEASE="+release, "FIXTURE_CHILD_WHOLE_USD=1", "FIXTURE_CHILD_LARGE_USAGE=1")
	team, err = New(Options{Backend: backend, Concurrency: 1, Prices: testPrices(), Agents: map[string]AgentConfig{"same": {Provider: Claude, Model: "test", Tools: tools}}, OnEvent: func(e Event) {
		select {
		case events <- e:
		case <-ctx.Done():
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	old, err = team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	candidate, err = team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	if err = h.Attach("a", old); err != nil {
		t.Fatal(err)
	}
	if err = h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	input <- Work{ID: "original-parent", Assignee: "a", Goal: "native-children"}
	if a := collabReceive(t, h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	first := collabReceive(t, h.Outcomes())
	if first.Outcome.Err != nil || first.Outcome.Result.Cost.ReportedUSD == nil || *first.Outcome.Result.Cost.ReportedUSD != 7 {
		t.Fatal(first)
	}
	if err = os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	child := receiveChild(t, ctx, events, func(c NativeChild) bool { return c.Usage.TotalTokens != nil && *c.Usage.TotalTokens == 3 })
	if child.TaskID != first.Outcome.Result.TaskID || child.WorkID != "original-parent" || child.AgentID != old.c.id {
		t.Fatal(child)
	}
	select {
	case <-childCalls:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	request := replacementRequest(t, h, "native-replace")
	rec, err := h.RequestReplacement(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, h, rec)
	committed := replacementAwait(t, h, "native-replace", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !committed.Applied {
		t.Fatal(committed)
	}
	// The borrowed old conversation remains the native child observation owner.
	// A caller-authorized followup on that detached instance preserves its actual
	// cumulative accounting baseline; no text/native context is replayed to candidate.
	followup, err := old.Message(ctx, "native-children-followup")
	if err != nil {
		t.Fatal(err)
	}
	second, err := followup.Wait(ctx)
	if err != nil || second.Cost.ReportedUSD == nil || *second.Cost.ReportedUSD != 3 {
		t.Fatal(second, err)
	}
	terminal := receiveChild(t, ctx, events, func(c NativeChild) bool {
		return c.Terminal && c.Usage.TotalTokens != nil && *c.Usage.TotalTokens == 500
	})
	if terminal.TaskID != first.Outcome.Result.TaskID || terminal.TaskID == second.TaskID || terminal.WorkID != "original-parent" || terminal.AgentID != old.c.id {
		t.Fatal(terminal)
	}
	children, err := old.NativeChildren()
	if err != nil || children.Complete || len(children.Children) != 1 || children.Children[0].Accounting != NativeChildParentAggregate {
		t.Fatal(children, err)
	}
	sum := team.Ledger().SummaryFor(SpendingFilter{AgentID: old.c.id})
	if sum.Tasks != 2 || sum.ReportedUSD == nil || *sum.ReportedUSD != 10 {
		t.Fatal("child observations charged independently", sum)
	}
	if len(team.Ledger().Entries()) != 2 || len(candidate.Results()) != 0 {
		t.Fatal("replacement invented native task or ledger row")
	}
}
