package collab_test

import (
	"errors"
	"testing"

	agents "github.com/dkropachev/universal-ai-sdk"
)

func conformanceBoundaryFinance(t *testing.T, factory conformanceFactory) {
	f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.SameNames = true
		s.Common.Coordinator.Decisions = nil
	})
	limit := agents.SpendingLimit{LimitUSD: 3, ReservationUSD: 1, Valuation: agents.ReportedValuation, UnknownCost: agents.ReserveUnknownCost}
	other, e := agents.New(agents.Options{Backend: f.backend, Concurrency: 1, SpendingLimits: &agents.SpendingLimits{Run: &limit, Agents: map[string]agents.SpendingLimit{"same": limit}}, Agents: map[string]agents.AgentConfig{"same": {Provider: agents.Codex, OutputSchema: agents.CoordinatorOutputSchema()}}})
	if e != nil {
		t.Fatal(e)
	}
	f.teams = append(f.teams, other)
	supervisor, e := other.Start(f.ctx, "same")
	if e != nil {
		t.Fatal(e)
	}
	f.owners = append(f.owners, supervisor)
	if e = f.pattern.Core().AttachSupervisor("coordinator", supervisor, agents.SupervisorOptions{}); e != nil {
		t.Fatal(e)
	}
	eligibility, e := f.pattern.Core().SpendingEligibility(agents.CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"})
	if e != nil || eligibility.AgentID != supervisor.Status().AgentID || eligibility.Spending.RunID != other.RunID() || eligibility.Spending.RunID == f.teams[0].RunID() || eligibility.Spending.Agent != "same" {
		t.Fatal(eligibility, e)
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "financial-domain", "a"))
	turns := conformanceTurns(t, f, "financial-domain", conformanceAliases(factory, "a")...)
	if b, ok := turns["b"]; ok {
		conformanceNative(t, f, b)
		conformanceNativeSettled(t, f, "financial-domain", "b")
	}
	conformanceBoundarySupervisorPropose(t, f, turns["a"], "separate")
	turn := conformanceReceive(t, f.ctx, f.turns)
	if turn.call.AgentID != eligibility.AgentID || turn.call.Participant != "coordinator" {
		t.Fatal(turn.call)
	}
	conformanceBoundarySupervisorFinish(t, f, turn, conformanceBoundarySupervisorResponse(turn), nil)
	out := conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults())
	if out.Err != nil || out.Decision == nil || !out.Decision.Applied {
		t.Fatal(out)
	}
	conformanceNative(t, f, turns["a"])
	conformanceNativeSettled(t, f, "financial-domain", conformanceAliases(factory, "a")...)
	conformanceAccept(t, f, "financial-domain")
	conformanceTerminal(t, f, "financial-domain", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, conformanceInitialCount(factory)+1)
	summary := other.Ledger().SummaryFor(agents.SpendingFilter{RunID: other.RunID(), Agent: "same"})
	if summary.Tasks != 1 || summary.ReportedUSD == nil || *summary.ReportedUSD != .125 || len(other.Ledger().Entries()) != 1 {
		t.Fatal("separate owner charge", summary)
	}
	for _, team := range f.teams[:len(f.teams)-1] {
		for _, row := range team.Ledger().Entries() {
			if row.Participant == "coordinator" || row.RunID == other.RunID() {
				t.Fatal("charge crossed financial owner", row)
			}
		}
	}
}

func conformanceBoundaryNamedFinance(t *testing.T, factory conformanceFactory) {
	var f *conformanceFixture
	queued := make(chan agents.Event, 2)
	gateReady := make(chan struct{})
	// The accepted queue observer waits only on this scenario's finite context.
	// Both distinct controllers must accept before either reserves the name budget.
	f = conformanceNew(t, factory, func(s *conformanceSettings, o *agents.Options) {
		s.SameNames = true
		limit := agents.SpendingLimit{LimitUSD: 1, ReservationUSD: 1, Valuation: agents.ReportedValuation, UnknownCost: agents.DenyUnknownCost}
		o.SpendingLimits = &agents.SpendingLimits{Agents: map[string]agents.SpendingLimit{"same": limit}}
		o.OnEvent = func(e agents.Event) {
			if e.Type == "task.queued" {
				select {
				case queued <- e:
				case <-f.ctx.Done():
					return
				}
				select {
				case <-gateReady:
				case <-f.ctx.Done():
				}
			}
		}
	})
	// Cancellation always releases blocked observers, including fatal paths.
	conformanceAdmit(t, f, conformanceWork("named", "a", "b"))
	first, second := conformanceReceive(t, f.ctx, queued), conformanceReceive(t, f.ctx, queued)
	if first.AgentID == second.AgentID || first.TaskID == second.TaskID {
		t.Fatal(first, second)
	}
	close(gateReady)
	runs := 1
	if factory.Prebound {
		runs = 2
	}
	for i := 0; i < runs; i++ {
		turn := conformanceReceive(t, f.ctx, f.turns)
		conformanceFinish(t, f, turn, agents.Response{Text: "actual named charge", Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.25)}}, nil)
	}
	conformanceNativeSettled(t, f, "named", "a", "b")
	state := conformanceState(t, f, "named")
	denied := 0
	for _, a := range state.Assignments {
		if a.Outcome != nil && errors.Is(a.Outcome.Err, agents.ErrBudgetExhausted) {
			denied++
		}
	}
	if denied != 2-runs || len(f.backend.Calls()) != runs {
		t.Fatal("name budget did not follow actual owner domain", denied, runs, f.backend.Calls())
	}
	conformanceAccept(t, f, "named")
	conformanceTerminal(t, f, "named", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2)
	for _, team := range f.teams {
		summary := team.Ledger().SummaryFor(agents.SpendingFilter{RunID: team.RunID(), Agent: "same"})
		want := 2
		if factory.Prebound {
			want = 1
		}
		if summary.Tasks != want || summary.ReportedUSD == nil || *summary.ReportedUSD != .25 {
			t.Fatal("same-name financial grouping", summary)
		}
	}
}
