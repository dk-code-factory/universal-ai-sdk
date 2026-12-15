package agents

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestReplacementLegacyPartialUnknownAndActualDomainContinuity(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	input := make(chan Work, 2)
	h, err := NewCollaboration(ctx, CollaborationOptions{Work: input, EventCapacity: 1024, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var team *Orchestrator
	t.Cleanup(func() {
		cancel()
		select {
		case <-release:
		default:
			close(release)
		}
		_ = h.Close()
		if team != nil {
			_ = team.Close()
		}
	})
	tools, err := h.Tools("a", RoomOperations()...)
	if err != nil {
		t.Fatal(err)
	}
	limit := SpendingLimit{LimitUSD: 3, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: ReserveUnknownCost}
	team, err = New(Options{Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		if r.WorkID == "old-partial" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return Response{Text: "real partial", Structured: json.RawMessage(`{"old":true}`), Accounting: &NativeAccounting{Provider: Codex, Model: "test", Usage: json.RawMessage(`{"input_tokens":100,"cached_input_tokens":0,"cache_write_input_tokens":0}`)}}, errors.New("native partial failure")
		}
		return Response{Text: "fresh result", Structured: json.RawMessage(`{"fresh":true}`), Accounting: &NativeAccounting{Provider: Codex, Model: "test", Usage: testAccounting().Usage, ReportedUSD: USD(2)}}, nil
	}), Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: tools, OutputSchema: map[string]any{"type": "object"}}}, Prices: testPrices(), SpendingLimits: &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"same": limit}}})
	if err != nil {
		t.Fatal(err)
	}
	old, err := team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	if err = h.Attach("a", old); err != nil {
		t.Fatal(err)
	}
	if err = h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	input <- Work{ID: "old-partial", Assignee: "a", Goal: "original work"}
	if r := collabReceive(t, h.Admissions()); !r.Admitted {
		t.Fatal(r)
	}
	waitOwnershipSignal(t, entered)
	request := replacementRequest(t, h, "partial")
	if len(request.Assignments) != 1 {
		t.Fatal("legacy work omitted", request)
	}
	record, err := h.RequestReplacement(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, h, record)
	r := replacementAwait(t, h, "partial", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !r.Applied {
		t.Fatal(r)
	}
	if h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
		t.Fatal("accepted old native execution fabricated settlement")
	}
	close(release)
	first := collabReceive(t, h.Outcomes())
	if first.AgentID != old.c.id || first.Outcome.Err == nil || first.Outcome.Result.Text != "real partial" || string(first.Outcome.Result.Structured) != `{"old":true}` || first.Outcome.Result.Cost.ReportedUSD != nil || first.Outcome.Result.Cost.EstimatedUSD != nil || first.Outcome.Result.Cost.KnownEstimatedUSD <= 0 {
		t.Fatal(first)
	}
	input <- Work{ID: "fresh-partial", Assignee: "a", Goal: "new explicit work"}
	if a := collabReceive(t, h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	second := collabReceive(t, h.Outcomes())
	if second.AgentID != candidate.c.id || second.Outcome.Err != nil {
		t.Fatal(second)
	}
	rows := team.Ledger().Entries()
	if len(rows) != 2 || rows[0].TaskID != first.Outcome.Result.TaskID || rows[0].AgentID != old.c.id || rows[0].WorkID != "old-partial" || rows[1].AgentID != candidate.c.id || rows[1].WorkID != "fresh-partial" || rows[0].RunID != team.RunID() || rows[1].RunID != team.RunID() {
		t.Fatal(rows)
	}
	total := team.Ledger().Summary("same")
	if total.Tasks != 2 || total.ReportedUSD != nil || total.KnownReportedUSD != 2 || total.UnknownReportedTasks != 1 || total.EstimatedUSD != nil || total.KnownEstimatedUSD < first.Outcome.Result.Cost.KnownEstimatedUSD {
		t.Fatal(total)
	}
	budget, err := team.SpendingEligibility("same")
	if err != nil || budget.Run.KnownSpentUSD != 2 || budget.Run.UnknownTasks != 1 || budget.Run.RetainedUSD != 1 || budget.NamedAgent.KnownSpentUSD != 2 || budget.NamedAgent.RetainedUSD != 1 || budget.Run.AvailableUSD != 0 {
		t.Fatal(budget, err)
	}
	// A separate caller Orchestrator remains a distinct financial/capacity domain.
	separate, err := New(Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return budgetReported(1), nil }), Agents: map[string]AgentConfig{"same": {Provider: Codex}}, SpendingLimits: &SpendingLimits{Run: &limit}})
	if err != nil {
		t.Fatal(err)
	}
	defer separate.Close()
	eligibility, err := separate.SpendingEligibility("same")
	if err != nil || eligibility.RunID == team.RunID() || eligibility.Run.KnownSpentUSD != 0 || eligibility.Run.AvailableUSD != 3 || !eligibility.Eligible {
		t.Fatal(eligibility, err)
	}
	if len(separate.Ledger().Entries()) != 0 || len(team.Ledger().Entries()) != 2 {
		t.Fatal("advisory query wrote finance")
	}
}
