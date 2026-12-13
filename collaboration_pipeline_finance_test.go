package agents

import (
	"context"
	"runtime"
	"sort"
	"testing"
	"time"
)

// This fixture installs financial/observer options before creating any Agent.
// Borrowed owners and bounded cleanup are retained even after a fatal assertion.
func pipelineTeamFixture(t *testing.T, g PipelineGraph, teamOptions Options) (*assignedFixture, chan PipelineWork) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	f := &assignedFixture{cancel: cancel, control: make(chan CollaborationControl, 4)}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			if f.h != nil {
				f.h.Close()
			}
			if f.team != nil {
				f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("pipeline financial fixture cleanup deadline")
		}
		runtime.KeepAlive(f.agents)
	})
	graph, err := CompilePipelineGraph(g)
	if err != nil {
		t.Fatal(err)
	}
	input := make(chan PipelineWork, 4)
	f.h, err = NewCollaboration(ctx, CollaborationOptions{Pipeline: &CollaborationPipelineOptions{Graph: graph, Work: input}, AssignedWork: &AssignedWorkOptions{StatusPolicy: pipelinePolicy}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, Control: f.control, EventCapacity: 512})
	if err != nil {
		t.Fatal(err)
	}
	bridge := mustBridge(t, RoomOperations()...)
	teamOptions.Agents = map[string]AgentConfig{"same": {Provider: Codex, Model: "test", Tools: []Tool{bridge.Tool()}}}
	f.team, err = New(teamOptions)
	if err != nil {
		t.Fatal(err)
	}
	required := map[string]bool{}
	for _, s := range g.Stages {
		required[s.Participant] = true
	}
	aliases := make([]string, 0, len(required))
	for alias := range required {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	for _, alias := range aliases {
		a, err := f.team.Start(ctx, "same")
		if err != nil {
			t.Fatal(err)
		}
		f.agents = append(f.agents, a)
		if err = bridge.Bind(f.h, alias, a); err != nil {
			t.Fatal(err)
		}
		if err = f.h.Attach(alias, a); err != nil {
			t.Fatal(err)
		}
	}
	return f, input
}

func TestPipelineRuntimeSoleSpendingOwnerAndSameNamedInstances(t *testing.T) {
	limit := SpendingLimit{LimitUSD: 1, ReservationUSD: .25, Valuation: ReportedValuation, UnknownCost: DenyUnknownCost}
	f, input := pipelineTeamFixture(t, pipelineLinearFixture(false), Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		return Response{Text: "result", Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(.25)}}, nil
	}), SpendingLimits: &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"same": limit}}, Prices: testPrices()})
	pipelineSubmit(t, f, input, "money")
	close(input)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(out)
	}
	e, err := f.team.SpendingEligibility("same")
	if err != nil || e.Run.SpentUSD == nil || *e.Run.SpentUSD != .5 || e.NamedAgent.SpentUSD == nil || *e.NamedAgent.SpentUSD != .5 || e.Run.ReservedUSD != 0 || e.NamedAgent.ReservedUSD != 0 {
		t.Fatal(e, err)
	}
	rows := f.team.Ledger().Entries()
	if rows[0].AgentID == rows[1].AgentID || rows[0].WorkID != "money" || rows[1].WorkID != "money" {
		t.Fatal(rows)
	}
}

func TestPipelineRuntimeNativeChildObservationsDoNotCreateTasksOrCharges(t *testing.T) {
	backend := newChildBackend()
	f, input := pipelineTeamFixture(t, pipelineLinearFixture(true), Options{Backend: backend, Prices: testPrices()})
	pipelineSubmit(t, f, input, "children")
	out := collabReceive(t, f.h.AssignedOutcomes())
	a := f.agents[0]
	tokens := 500.0
	child := NativeChild{AgentID: a.Status().AgentID, ChildID: "actual-observed-child", State: NativeChildRunning, Accounting: NativeChildIndependent, Usage: NativeChildUsage{Scope: "run", TotalTokens: &tokens}, TaskID: out.Work.Assignments[0].TaskID, Correlation: Correlation{CollaborationID: f.h.id, WorkID: "children", Participant: "a"}, OriginKnown: true}
	backend.push(child.AgentID, child)
	backend.push(child.AgentID, child)
	collabEventually(t, func() bool { s, err := a.NativeChildren(); return err == nil && len(s.Children) == 1 })
	if len(f.team.Ledger().Entries()) != 2 || backend.calls.Load() != 2 {
		t.Fatal("observer invented task or charge")
	}
	if err := f.h.Detach("a"); err != nil {
		t.Fatal(err)
	}
	close(input)
	collabDone(t, f.h.Done())
	if a.Status().Closed || backend.closed.Load() != 0 {
		t.Fatal("pipeline adopted borrowed child owner")
	}
	child.State = NativeChildCompleted
	child.Terminal = true
	backend.push(child.AgentID, child)
	snapshot, err := a.NativeChildren()
	if err != nil || len(snapshot.Children) != 1 || snapshot.Children[0].TaskID != out.Work.Assignments[0].TaskID {
		t.Fatal(snapshot, err)
	}
}
