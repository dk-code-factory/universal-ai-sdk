package collab_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

func conformanceHostAuthority(t *testing.T, factory conformanceFactory) {
	var f *conformanceFixture
	var effectGate *collabfixture.Barrier
	original := factory.Operations
	factory.Operations = func() []agents.CollaborationOperation {
		return append(original(), agents.CollaborationOperation{Name: "held", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
			return nil, effectGate.Arrive(f.ctx)
		}})
	}
	f = conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.Common.AssignedWork.StatusPolicy = func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
			_ = f.pattern.Snapshot()
			for _, a := range f.owners {
				_ = a.Status()
				_ = a.Results()
			}
			d := agents.WorkStatusDecision{Revision: w.Revision}
			if r.Host && r.Proposal.Key == "accept" {
				d.Status = agents.WorkCompleted
			}
			return d, nil
		}
	})
	effectGate = conformanceBarrier(f)
	conformanceAdmit(t, f, conformanceWork("authority", "a", "b"))
	a, b := conformanceReceive(t, f.ctx, f.turns), conformanceReceive(t, f.ctx, f.turns)
	for i, turn := range []conformanceTurn{a, b} {
		receipt := conformanceReport(t, f, turn, string(rune('a'+i)), "completion")
		if receipt.Decision.Status != "" {
			t.Fatal("model receipt leaked host authority", receipt)
		}
		result := conformanceStatusResult(t, f)
		if result.State != "unchanged" || result.Err != nil {
			t.Fatal("host refusal", result)
		}
	}
	w := conformanceState(t, f, "authority")
	if len(conformanceOrdinaryReports(f, w)) != 2 || w.Status != agents.WorkPending || conformanceOrdinaryReports(f, w)[0].AgentID == conformanceOrdinaryReports(f, w)[1].AgentID || conformanceOrdinaryReports(f, w)[0].Proposal.Content != conformanceOrdinaryReports(f, w)[1].Proposal.Content {
		t.Fatal("reports conflated with aggregate", w)
	}
	retained := w.Reports
	// An ordinary scoped-to-Run callback is a real physical obligation. It may
	// outlast logical cancellation, but remains bounded by this scenario's context.
	reply := make(chan conformanceReply, 1)
	a.commands <- conformanceCommand{operation: "held", input: map[string]any{}, reply: reply}
	if e := effectGate.Wait(f.ctx); e != nil {
		t.Fatal(e)
	}
	conformanceNative(t, f, b)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		for _, a := range conformanceFind(s, "authority").Assignments {
			if a.AgentID == b.call.AgentID {
				return a.Outcome != nil
			}
		}
		return false
	})
	conformanceAccept(t, f, "authority")
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		return conformanceFind(s, "authority").Status == agents.WorkCompleted
	})
	w = conformanceState(t, f, "authority")
	if w.Settled || !reflect.DeepEqual(w.Reports[:2], retained) {
		t.Fatal("logical completion erased physical evidence", w)
	}
	select {
	case <-f.pattern.Done():
		t.Fatal("Done before callback return")
	default:
	}
	// Idempotent release is also registered in cancellation-first owner cleanup.
	effectGate.Release()
	conformanceReceive(t, f.ctx, reply)
	conformanceTerminal(t, f, "authority", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2)
}

func conformanceConcurrencyOne(t *testing.T, factory conformanceFactory) {
	f := conformanceNew(t, factory, func(_ *conformanceSettings, o *agents.Options) {
		o.Concurrency = 1
		o.ProviderConcurrency = map[agents.Provider]int{agents.Codex: 1}
	})
	conformanceAdmit(t, f, conformanceBaseWork(factory, "one-slot", "a"))
	var source conformanceTurn
	for i := 0; i < conformanceInitialCount(factory); i++ {
		turn := conformanceReceive(t, f.ctx, f.turns)
		if turn.call.WorkID != "one-slot" {
			t.Fatal(turn.call)
		}
		if turn.call.Participant == "a" {
			source = turn
			value, e := conformancePropose(t, f, source, "route", "review")
			if e != nil || value.(agents.PeerToolResult).Receipt == nil {
				t.Fatal("immediate receipt", value, e)
			}
		}
		conformanceNative(t, f, turn)
	}
	request := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
	conformanceNativeSettled(t, f, "one-slot", conformanceAliases(factory, "a")...)
	conformanceObserve(t, f, func(agents.CollaborationSnapshot) bool { return f.teams[0].Status().Running == 0 })
	if conformanceState(t, f, "one-slot").Status != agents.WorkPending {
		t.Fatal("pending route assumed success")
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "unrelated", "b"))
	for i := 0; i < conformanceInitialCount(factory); i++ {
		independent := conformanceReceive(t, f.ctx, f.turns)
		if independent.call.WorkID != "unrelated" {
			t.Fatal(independent.call)
		}
		conformanceNative(t, f, independent)
	}
	conformanceNativeSettled(t, f, "unrelated", conformanceAliases(factory, "b")...)
	conformanceAccept(t, f, "unrelated")
	conformanceTerminal(t, f, "unrelated", agents.WorkCompleted)
	d := conformanceDecision(request, "approve", "accept")
	d.Revision = f.pattern.Snapshot().Coordinator.Revision
	f.decisions <- d
	if r := conformanceDecisionResult(t, f, d.ID); !r.Applied || r.Err != nil {
		t.Fatal(r)
	}
	recipient := conformanceReceive(t, f.ctx, f.turns)
	if recipient.call.WorkID != "one-slot" || recipient.call.Participant != "b" || recipient.call.AgentID == source.call.AgentID {
		t.Fatal("approved exact recipient", recipient.call)
	}
	conformanceNative(t, f, recipient)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return s.Peers.Routes[0].State == "completed" })
	route := f.pattern.Snapshot().Peers.Routes[0]
	if route.Proposal.AgentID != source.call.AgentID || route.Proposal.TaskID != source.call.TaskID || len(route.Deliveries) != 1 || route.Deliveries[0].SenderTaskID != source.call.TaskID || route.Deliveries[0].TaskID != recipient.call.TaskID {
		t.Fatal("route attribution", route)
	}
	conformanceAccept(t, f, "one-slot")
	conformanceTerminal(t, f, "one-slot", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2*conformanceInitialCount(factory)+1)
	t.Run("supervisor", func(t *testing.T) {
		t.Parallel()
		conformanceSupervisor(t, factory)
	})
}

func conformanceSupervisor(t *testing.T, factory conformanceFactory) {
	for _, concurrency := range []int{1, 2} {
		t.Run(fmt.Sprint("native_slots_", concurrency), func(t *testing.T) {
			t.Parallel()

			if factory.Pipeline && concurrency == 1 {
				conformancePipelineSupervisorOne(t, factory)
				return
			}
			f := conformanceNew(t, factory, func(s *conformanceSettings, o *agents.Options) {
				s.Supervisor = true
				s.Common.Coordinator.Decisions = nil
				o.Concurrency = concurrency
				o.ProviderConcurrency = map[agents.Provider]int{agents.Codex: concurrency}
			})
			team := f.teams[0]
			supervisor := f.supervisor
			if e := f.pattern.Core().AttachSupervisor("coordinator", supervisor, agents.SupervisorOptions{AllowStatusSuggestions: true}); e != nil {
				t.Fatal(e)
			}
			conformanceAdmit(t, f, conformanceBaseWork(factory, "suggestion", "a"))
			var source, call conformanceTurn
			remaining := conformanceInitialCount(factory)
			if concurrency == 1 {
				for remaining > 0 {
					turn := conformanceReceive(t, f.ctx, f.turns)
					if turn.call.Participant == "coordinator" {
						call = turn
						break
					}
					if turn.call.Participant == "a" {
						source = turn
						_, e := conformancePropose(t, f, source, "request", "review")
						if e != nil {
							t.Fatal(e)
						}
					}
					if turn.call.WorkID != "suggestion" || turn.call.Participant == "coordinator" {
						t.Fatal("initial pair", turn.call)
					}
					conformanceNative(t, f, turn)
					remaining--
				}
				settled := conformanceAliases(factory, "a")
				if remaining > 0 {
					settled = settled[:1]
				}
				conformanceNativeSettled(t, f, "suggestion", settled...)
			} else {
				initial := conformanceTurns(t, f, "suggestion", conformanceAliases(factory, "a")...)
				source = initial["a"]
				if companion, ok := initial["b"]; ok {
					conformanceNative(t, f, companion)
					conformanceNativeSettled(t, f, "suggestion", "b")
				}
				_, e := conformancePropose(t, f, source, "request", "review")
				if e != nil {
					t.Fatal(e)
				}
			}
			if call.call.TaskID == "" {
				call = conformanceReceive(t, f.ctx, f.turns)
			}
			if call.call.Participant != "coordinator" || call.call.WorkID != "suggestion" {
				t.Fatal("supervisor attribution", call.call)
			}
			if concurrency == 1 {
				w := conformanceState(t, f, "suggestion")
				f.proposals <- agents.WorkStatusProposal{WorkID: "suggestion", Key: "host-progress", Kind: "progress", Content: "new exact host evidence", Revision: w.Revision}
				if r := conformanceStatusResult(t, f); r.Err != nil {
					t.Fatal(r)
				}
			}
			req := call.supervisor.Request
			response := agents.SupervisorResponse{Version: 1, RequestID: req.ID, RootID: req.RootID, ParentID: req.ParentID, ProposalID: req.Proposal.ProposalID, WorkID: req.Proposal.WorkID, Attempt: req.Attempt, Deadline: req.Deadline, RootDeadline: req.RootDeadline, Revision: req.Revision, Decision: agents.SupervisorDecision{ID: "supervisor-stop", Kind: "stop"}, Status: &agents.SupervisorStatusSuggestion{Key: "suggested", Kind: "completion", Content: "done", Revision: call.supervisor.Status.Revision}}
			data, e := json.Marshal(response)
			if e != nil {
				t.Fatal(e)
			}
			conformanceFinish(t, f, call, agents.Response{Structured: data, Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.5)}}, nil)
			result := conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults())
			if result.Decision == nil || !result.Decision.Applied || result.Status == nil || len(result.Turns) != 1 {
				t.Fatal("supervisor did not use actual C3", result)
			}
			if concurrency == 1 {
				if !errors.Is(result.Status.Err, agents.ErrWorkStatusStale) {
					t.Fatal("old supervisor revision was not rejected", result)
				}
				// The supervisor may win the sole slot before the queued companion.
				if remaining > 0 {
					conformanceNative(t, f, conformanceTurns(t, f, "suggestion", "b")["b"])
				}
				conformanceNativeSettled(t, f, "suggestion", conformanceAliases(factory, "a")...)
			} else {
				policy := conformanceStatusResult(t, f)
				if policy.State != "unchanged" || policy.Err != nil {
					t.Fatal("supervisor bypassed host refusal", policy)
				}
				w := conformanceState(t, f, "suggestion")
				if len(conformanceOrdinaryReports(f, w)) != 1 || !conformanceOrdinaryReports(f, w)[0].Supervisor || conformanceOrdinaryReports(f, w)[0].AgentID != call.call.AgentID || w.Status != agents.WorkPending {
					t.Fatal(w)
				}
				conformanceNative(t, f, source)
			}
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				return conformanceFind(s, "suggestion").Assignments[0].Outcome != nil
			})
			if conformanceState(t, f, "suggestion").Status != agents.WorkPending {
				t.Fatal("StopDiscussion assumed W1 authority")
			}
			conformanceAccept(t, f, "suggestion")
			conformanceTerminal(t, f, "suggestion", agents.WorkCompleted)
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, conformanceInitialCount(factory)+1)
			summary := team.Ledger().SummaryFor(agents.SpendingFilter{RunID: team.RunID(), Agent: "supervisor"})
			if summary.Tasks != 1 || summary.ReportedUSD == nil || *summary.ReportedUSD != .5 {
				t.Fatal("supervisor own finance", summary)
			}
		})
	}
}

func conformanceStale(t *testing.T, factory conformanceFactory) {
	for _, change := range []string{"group", "grant", "policy", "cancel"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, nil)
			conformanceAdmit(t, f, conformanceBaseWork(factory, "stale", "a"))
			initial := conformanceTurns(t, f, "stale", conformanceAliases(factory, "a")...)
			source := initial["a"]
			if companion, ok := initial["b"]; ok {
				conformanceNative(t, f, companion)
				conformanceNativeSettled(t, f, "stale", "b")
			}
			proposal := map[string]any{"action": "propose", "key": "old", "content": "review", "group": "reviewers"}
			if factory.Pair != nil {
				delete(proposal, "group")
				proposal["recipients"] = []string{"b"}
			}
			var e error
			if factory.Pair != nil {
				_, e = conformancePropose(t, f, source, "old", "review")
			} else {
				_, e = conformanceInvoke(t, f, source, "peer", proposal)
			}
			if e != nil {
				t.Fatal(e)
			}
			request := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
			switch change {
			case "group":
				e = f.pattern.Core().SetPeerGroup("reviewers", "a")
			case "grant":
				e = f.pattern.Core().SetToolGrants("b", "work")
			case "policy":
				e = f.pattern.Core().SetParticipantPolicy(agents.ParticipantOptions{})
			case "cancel":
				f.input.Control <- agents.CollaborationControl{CancelWorkID: "stale"}
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return conformanceFind(s, "stale").CancellationRequested })
			}
			if e != nil {
				t.Fatal(e)
			}
			d := conformanceDecision(request, "stale-decision", "accept")
			f.decisions <- d
			r := conformanceDecisionResult(t, f, d.ID)
			if r.Applied || r.Err == nil {
				t.Fatal("stale authority committed", r)
			}
			if change != "cancel" {
				conformanceNative(t, f, source)
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					return conformanceFind(s, "stale").Assignments[0].Outcome != nil
				})
				f.input.Control <- agents.CollaborationControl{CancelWorkID: "stale"}
			}
			conformanceTerminal(t, f, "stale", agents.WorkCancelled)
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, conformanceInitialCount(factory))
			conformanceNoTurn(t, f)
		})
	}

	t.Run("delayed_host_policy", func(t *testing.T) {
		t.Parallel()

		var f *conformanceFixture
		var gate *collabfixture.Barrier
		f = conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
			s.Common.AssignedWork.StatusPolicy = func(ctx context.Context, _ agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
				waitctx, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				if e := gate.Arrive(waitctx); e != nil {
					return agents.WorkStatusDecision{}, e
				}
				_ = f.pattern.Snapshot()
				return agents.WorkStatusDecision{Revision: w.Revision, Status: agents.WorkCompleted}, nil
			}
		})
		gate = conformanceBarrier(f)
		conformanceAdmit(t, f, conformanceBaseWork(factory, "stale-policy", "a"))
		initial := conformanceTurns(t, f, "stale-policy", conformanceAliases(factory, "a")...)
		source := initial["a"]
		if companion, ok := initial["b"]; ok {
			conformanceNative(t, f, companion)
			conformanceNativeSettled(t, f, "stale-policy", "b")
		}
		conformanceReport(t, f, source, "attempt", "completion")
		if e := gate.Wait(f.ctx); e != nil {
			t.Fatal(e)
		}
		if e := f.pattern.Core().SetPeerGroup("reviewers", "a"); e != nil {
			t.Fatal(e)
		}
		gate.Release()
		result := conformanceStatusResult(t, f)
		conformanceError(t, result.Err, agents.ErrWorkStatusStale)
		if result.State != "rejected" || conformanceState(t, f, "stale-policy").Status != agents.WorkPending {
			t.Fatal("late callback committed stale host status", result)
		}
		conformanceNative(t, f, source)
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
			return conformanceFind(s, "stale-policy").Assignments[0].Outcome != nil
		})
		f.input.Control <- agents.CollaborationControl{CancelWorkID: "stale-policy"}
		conformanceTerminal(t, f, "stale-policy", agents.WorkCancelled)
		f.input.Seal()
		conformanceWait(t, f.ctx, f.pattern.Done())
		conformanceLedger(t, f, conformanceInitialCount(factory))
	})
}

func conformanceVisibility(t *testing.T, factory conformanceFactory) {
	t.Run("interleaved", func(t *testing.T) {
		t.Parallel()
		conformanceInterleavedStream(t, factory)
	})
	f := conformanceNew(t, factory, nil)
	conformanceAdmit(t, f, conformanceBaseWork(factory, "view", "a"))
	initial := conformanceTurns(t, f, "view", conformanceAliases(factory, "a")...)
	source := initial["a"]
	if companion, ok := initial["b"]; ok {
		conformanceNative(t, f, companion)
		conformanceNativeSettled(t, f, "view", "b")
	}
	effects := agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "b", Values: map[string]string{"secret": "host evidence"}}}}
	_, e := conformanceInvoke(t, f, source, "coordinate", map[string]any{"action": "state", "key": "metadata", "effects": effects})
	if e != nil {
		t.Fatal(e)
	}
	request := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
	d := conformanceDecision(request, "metadata-update", "update")
	d.Effects = effects
	f.decisions <- d
	if r := conformanceDecisionResult(t, f, d.ID); !r.Applied {
		t.Fatal(r)
	}
	out, e := conformanceInvoke(t, f, source, "participant", map[string]any{"action": "discover"})
	if e != nil {
		t.Fatal(e)
	}
	view := out.(agents.ParticipantView)
	for _, metadata := range view.Metadata {
		if _, ok := metadata.Values["secret"]; ok {
			t.Fatal("host-only metadata leaked", view)
		}
	}
	coordinator, e := f.pattern.Core().CoordinatorView()
	if e != nil {
		t.Fatal(e)
	}
	for _, metadata := range coordinator.Metadata {
		if _, ok := metadata.Values["secret"]; ok {
			t.Fatal("coordinator received host-only metadata")
		}
	}
	if f.pattern.Snapshot().Coordinator.Metadata[0].Values["secret"] != "host evidence" {
		t.Fatal("privileged host evidence absent")
	}
	// Host denial of requested installed-operation access is not model authority.
	access := agents.CoordinatorEffects{Grants: []agents.CoordinatorGrant{{Participant: "a", Operations: []string{"work"}}}}
	_, e = conformanceInvoke(t, f, source, "coordinate", map[string]any{"action": "state", "key": "grant", "effects": access})
	if e != nil {
		t.Fatal(e)
	}
	request = conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
	d = conformanceDecision(request, "denied-grant", "update")
	d.Effects = access
	f.decisions <- d
	r := conformanceDecisionResult(t, f, d.ID)
	if r.Applied || !errors.Is(r.Err, agents.ErrCoordinatorGrant) {
		t.Fatal("grant bypassed Go policy", r)
	}
	// Streaming records use independently assembled consumer state, keyed by the
	// actual public task identity. They never serve as a work status update.
	for _, event := range []struct{ kind, text string }{{agents.EventOutputDelta, "hel"}, {agents.EventOutputDelta, "lo"}, {agents.EventOutputMessage, "replacement"}} {
		raw, _ := json.Marshal(agents.OutputEvent{MessageID: "message", BlockIndex: 0, Text: event.text})
		reply := make(chan conformanceReply, 1)
		source.commands <- conformanceCommand{event: &agents.Event{Type: event.kind, Data: raw}, reply: reply}
		conformanceReceive(t, f.ctx, reply)
	}
	state := ""
	expected := []struct{ kind, text, state string }{
		{agents.EventOutputDelta, "hel", "hel"},
		{agents.EventOutputDelta, "lo", "hello"},
		{agents.EventOutputMessage, "replacement", "replacement"},
	}
	seen := 0
	for seen < len(expected) {
		event := conformanceReceive(t, f.ctx, f.pattern.Events())
		if event.Type != agents.EventOutputDelta && event.Type != agents.EventOutputMessage {
			continue
		}
		if event.AgentID != source.call.AgentID || event.TaskID != source.call.TaskID || event.WorkID != "view" || event.CollaborationID != f.pattern.ID() {
			t.Fatal("stream attribution", event)
		}
		var block agents.OutputEvent
		if e := json.Unmarshal(event.Data, &block); e != nil {
			t.Fatal(e)
		}
		if block.MessageID != "message" || block.BlockIndex != 0 {
			t.Fatal(block)
		}
		if event.Type == agents.EventOutputDelta {
			state += block.Text
		} else {
			state = block.Text
		}
		want := expected[seen]
		if event.Type != want.kind || block.Text != want.text || state != want.state {
			t.Fatal("stream step", seen, "event", event.Type, "text", block.Text, "state", state, "want", want)
		}
		seen++
	}
	if state != "replacement" || conformanceState(t, f, "view").Status != agents.WorkPending || len(conformanceOrdinaryReports(f, conformanceState(t, f, "view"))) != 0 {
		t.Fatal("stream became explicit update/status", state)
	}
	conformanceNative(t, f, source)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		return conformanceFind(s, "view").Assignments[0].Outcome != nil
	})
	if conformanceState(t, f, "view").Assignments[0].Outcome.Result.Text != "native answer" {
		t.Fatal("stream replaced final result")
	}
	conformanceAccept(t, f, "view")
	conformanceTerminal(t, f, "view", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, conformanceInitialCount(factory))
}

func conformanceInterleavedStream(t *testing.T, factory conformanceFactory) {
	f := conformanceNew(t, factory, nil)
	conformanceAdmit(t, f, conformanceBaseWork(factory, "stream-one", "a"))
	first := conformanceTurns(t, f, "stream-one", conformanceAliases(factory, "a")...)
	if b, ok := first["b"]; ok {
		conformanceNative(t, f, b)
		conformanceNativeSettled(t, f, "stream-one", "b")
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "stream-two", "b"))
	second := conformanceTurns(t, f, "stream-two", "b")
	streams := []conformanceTurn{first["a"], second["b"]}
	for _, step := range []struct{ kind, text string }{{agents.EventOutputDelta, "hel"}, {agents.EventOutputDelta, "lo"}, {agents.EventOutputMessage, "replacement"}} {
		for _, turn := range streams {
			data, _ := json.Marshal(agents.OutputEvent{MessageID: "same-message", BlockIndex: 0, Text: step.text})
			reply := make(chan conformanceReply, 1)
			turn.commands <- conformanceCommand{event: &agents.Event{Type: step.kind, Data: data}, reply: reply}
			conformanceReceive(t, f.ctx, reply)
		}
	}
	states := map[string]string{}
	steps := map[string]int{}
	seen := 0
	for seen < 6 {
		event := conformanceReceive(t, f.ctx, f.pattern.Events())
		if event.Type != agents.EventOutputDelta && event.Type != agents.EventOutputMessage {
			continue
		}
		var source conformanceTurn
		for _, turn := range streams {
			if turn.call.WorkID == event.WorkID {
				source = turn
			}
		}
		if source.call.TaskID == "" || event.TaskID != source.call.TaskID || event.AgentID != source.call.AgentID || event.CollaborationID != f.pattern.ID() {
			t.Fatal("cross-work stream", event)
		}
		var block agents.OutputEvent
		if e := json.Unmarshal(event.Data, &block); e != nil {
			t.Fatal(e)
		}
		if block.MessageID != "same-message" || block.BlockIndex != 0 {
			t.Fatal(block)
		}
		index := steps[event.WorkID]
		if index >= 3 {
			t.Fatal("extra output", event)
		}
		wantKind := agents.EventOutputDelta
		wantText := []string{"hel", "lo", "replacement"}[index]
		wantState := []string{"hel", "hello", "replacement"}[index]
		if index == 2 {
			wantKind = agents.EventOutputMessage
		}
		if event.Type == agents.EventOutputDelta {
			states[event.WorkID] += block.Text
		} else {
			states[event.WorkID] = block.Text
		}
		if event.Type != wantKind || block.Text != wantText || states[event.WorkID] != wantState {
			t.Fatal("interleaved stream step", event.WorkID, index, block, states)
		}
		steps[event.WorkID]++
		seen++
	}
	for _, id := range []string{"stream-one", "stream-two"} {
		w := conformanceState(t, f, id)
		if w.Status != agents.WorkPending || len(conformanceOrdinaryReports(f, w)) != 0 || steps[id] != 3 {
			t.Fatal("stream changed work authority", w)
		}
	}
	conformanceNative(t, f, first["a"])
	conformanceNativeSettled(t, f, "stream-one", "a")
	if factory.Pair != nil {
		a := conformanceTurns(t, f, "stream-two", "a")["a"]
		conformanceNative(t, f, a)
	}
	conformanceNative(t, f, second["b"])
	conformanceNativeSettled(t, f, "stream-two", conformanceAliases(factory, "b")...)
	for _, id := range []string{"stream-one", "stream-two"} {
		for _, assignment := range conformanceState(t, f, id).Assignments {
			if assignment.Outcome == nil || assignment.Outcome.Result.Text != "native answer" {
				t.Fatal("stream replaced native result", assignment)
			}
		}
		conformanceAccept(t, f, id)
		conformanceTerminal(t, f, id, agents.WorkCompleted)
	}
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2*conformanceInitialCount(factory))
}
