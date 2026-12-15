package collab_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

func conformanceDelivery(t *testing.T, factory conformanceFactory) {
	t.Run("same_participant_overlap", func(t *testing.T) {
		t.Parallel()
		conformanceSameParticipant(t, factory)
	})
	for _, mode := range []agents.WorkDeliveryMode{agents.WorkDeliveryFIFO, agents.WorkDeliveryOverlap} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				active := 2
				if mode == agents.WorkDeliveryFIFO {
					active = 1
				}
				s.Common.Delivery = &agents.WorkDeliveryOptions{Mode: mode, MaxActive: active}
			})
			conformanceAdmit(t, f, conformanceBaseWork(factory, "first", "a"))
			first := conformanceTurns(t, f, "first", conformanceAliases(factory, "a")...)
			if b, ok := first["b"]; ok {
				conformanceNative(t, f, b)
				conformanceNativeSettled(t, f, "first", "b")
			}
			conformanceAdmit(t, f, conformanceBaseWork(factory, "second", "b"))
			snapshot := f.pattern.Snapshot()
			if snapshot.Delivery.Work[0].AdmissionSequence >= snapshot.Delivery.Work[1].AdmissionSequence {
				t.Fatal("SDK admission order", snapshot.Delivery)
			}
			var second map[string]conformanceTurn
			if mode == agents.WorkDeliveryOverlap {
				second = conformanceTurns(t, f, "second", "b")
				if f.teams[0].Status().Running != 2 {
					t.Fatal("simultaneous distinct instances", f.teams[0].Status())
				}
			} else {
				if snapshot.Delivery.Pending != 1 || snapshot.Delivery.Work[1].ActivationSequence != 0 {
					t.Fatal("early FIFO activation", snapshot.Delivery)
				}
				conformanceNoTurn(t, f)
			}
			conformanceNative(t, f, first["a"])
			conformanceNativeSettled(t, f, "first", conformanceAliases(factory, "a")...)
			if mode == agents.WorkDeliveryFIFO {
				snapshot = f.pattern.Snapshot()
				if snapshot.Delivery.Work[0].Settled || snapshot.Delivery.Work[1].ActivationSequence != 0 {
					t.Fatal("native released host token", snapshot.Delivery)
				}
			} else if factory.Pair != nil {
				second["a"] = conformanceTurns(t, f, "second", "a")["a"]
			}
			conformanceAccept(t, f, "first")
			conformanceTerminal(t, f, "first", agents.WorkCompleted)
			if mode == agents.WorkDeliveryFIFO {
				second = conformanceTurns(t, f, "second", conformanceAliases(factory, "b")...)
			}
			for _, alias := range conformanceAliases(factory, "b") {
				conformanceNative(t, f, second[alias])
			}
			conformanceNativeSettled(t, f, "second", conformanceAliases(factory, "b")...)
			conformanceAccept(t, f, "second")
			conformanceTerminal(t, f, "second", agents.WorkCompleted)
			conformanceAdmit(t, f, conformanceBaseWork(factory, "third", "a"))
			third := conformanceTurns(t, f, "third", conformanceAliases(factory, "a")...)
			if third["a"].call.AgentID != first["a"].call.AgentID || third["a"].call.TaskID == first["a"].call.TaskID {
				t.Fatal("successive identity", third)
			}
			for _, alias := range conformanceAliases(factory, "a") {
				conformanceNative(t, f, third[alias])
			}
			conformanceNativeSettled(t, f, "third", conformanceAliases(factory, "a")...)
			conformanceAccept(t, f, "third")
			conformanceTerminal(t, f, "third", agents.WorkCompleted)
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, 3*conformanceInitialCount(factory))
			for _, w := range f.pattern.Snapshot().Delivery.Work {
				if !w.Settled || w.Phase != "settled" || w.ActivationSequence == 0 || len(w.Announcements) != conformanceInitialCount(factory) {
					t.Fatal("delivery phases", w)
				}
				for _, a := range w.Announcements {
					if !a.Accepted || a.TaskID == "" {
						t.Fatal(a)
					}
				}
			}
		})
	}
}

func conformanceLiveness(t *testing.T, factory conformanceFactory) {
	f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.Common.WorkLiveness = &agents.WorkLivenessOptions{Clock: s.Common.Limits.Clock, InactivityInterval: time.Second, ResponseTimeout: 10 * time.Second, MaxPings: 2}
	})
	aliases := conformanceAliases(factory, "a")
	conformanceAdmit(t, f, conformanceBaseWork(factory, "live", "a"))
	initial := conformanceTurns(t, f, "live", aliases...)
	lookup := func(s agents.CollaborationSnapshot, alias string) agents.WorkLivenessState {
		for _, r := range s.WorkLiveness {
			if r.WorkID == "live" && r.Participant == alias {
				return r
			}
		}
		return agents.WorkLivenessState{}
	}
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		if len(s.WorkLiveness) != len(aliases) {
			return false
		}
		for _, alias := range aliases {
			if !lookup(s, alias).Armed {
				return false
			}
		}
		return true
	})
	before := f.pattern.Snapshot()
	reply := make(chan conformanceReply, 1)
	initial["a"].commands <- conformanceCommand{event: &agents.Event{Type: agents.EventOutputDelta, Data: []byte(`{"messageId":"m","blockIndex":0,"text":"still thinking"}`)}, reply: reply}
	conformanceReceive(t, f.ctx, reply)
	for _, alias := range aliases {
		old, got := lookup(before, alias), lookup(f.pattern.Snapshot(), alias)
		if old.UpdateSequence != got.UpdateSequence || got.LastReportID != "" || !old.NextDeadline.Equal(got.NextDeadline) {
			t.Fatal("output reset liveness", got)
		}
		conformanceNative(t, f, initial[alias])
	}
	conformanceNativeSettled(t, f, "live", aliases...)
	if e := f.clock.Advance(time.Second); e != nil {
		t.Fatal(e)
	}
	pings := conformanceTurns(t, f, "live", aliases...)
	for _, alias := range aliases {
		ping := pings[alias]
		source := initial[alias]
		if ping.call.AgentID != source.call.AgentID || ping.call.TaskID == source.call.TaskID {
			t.Fatal("ping identity", ping.call)
		}
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return lookup(s, alias).PhysicalOutstanding })
		report := conformanceReport(t, f, ping, "explicit-update-"+alias, "progress")
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return lookup(s, alias).LastReportID == report.ReportID })
		live := lookup(f.pattern.Snapshot(), alias)
		if !live.PhysicalOutstanding || live.LogicalOutstanding || live.PingsIssued != 1 || live.UpdateSequence != lookup(before, alias).UpdateSequence+1 {
			t.Fatal("logical reset erased physical", live)
		}
	}
	if e := f.clock.Advance(time.Second); e != nil {
		t.Fatal(e)
	}
	for _, alias := range aliases {
		for _, ping := range lookup(f.pattern.Snapshot(), alias).Pings {
			if ping.Physical && ping.TaskID != pings[alias].call.TaskID {
				t.Fatal("second physical ping", ping)
			}
		}
	}
	conformanceNoTurn(t, f)
	for _, alias := range aliases {
		conformanceNative(t, f, pings[alias])
	}
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		for _, alias := range aliases {
			if lookup(s, alias).Pings[0].Physical {
				return false
			}
		}
		return true
	})
	next := conformanceTurns(t, f, "live", aliases...)
	for _, alias := range aliases {
		if next[alias].call.TaskID == pings[alias].call.TaskID {
			t.Fatal("ping task reused")
		}
		conformanceNative(t, f, next[alias])
	}
	f.input.Control <- agents.CollaborationControl{CancelWorkID: "live"}
	conformanceTerminal(t, f, "live", agents.WorkCancelled)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 3*conformanceInitialCount(factory))
}

func conformanceOwnership(t *testing.T, factory conformanceFactory) {
	t.Run("scoped_effect", func(t *testing.T) {
		t.Parallel()
		conformanceScopedEffect(t, factory)
	})
	t.Run("dependencies", func(t *testing.T) {
		t.Parallel()

		f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
			s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
		})
		conformanceAdmit(t, f, conformanceBaseWork(factory, "prerequisite", "a"))
		initial := conformanceTurns(t, f, "prerequisite", conformanceAliases(factory, "a")...)
		source := initial["a"]
		if companion, ok := initial["b"]; ok {
			conformanceNative(t, f, companion)
			conformanceNativeSettled(t, f, "prerequisite", "b")
		}
		dependent := conformanceBaseWork(factory, "dependent", "b")
		dependent.Dependencies = []agents.WorkDependency{{Prerequisite: "prerequisite"}}
		conformanceAdmit(t, f, dependent)
		conformanceNoTurn(t, f)
		// A cycle is rejected at admission and creates neither task nor ledger row.
		cycle := conformanceBaseWork(factory, "cycle", "b")
		cycle.Dependencies = []agents.WorkDependency{{Prerequisite: "cycle"}}
		a := conformanceSubmit(t, f, cycle)
		if a.Admitted || !errors.Is(a.Err, agents.ErrWorkDependency) {
			t.Fatal("invalid graph admitted", a)
		}
		conformanceNative(t, f, source)
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
			return conformanceFind(s, "prerequisite").Assignments[0].Outcome != nil
		})
		conformanceNoTurn(t, f)
		conformanceAccept(t, f, "prerequisite")
		conformanceTerminal(t, f, "prerequisite", agents.WorkCompleted)
		nexts := conformanceTurns(t, f, "dependent", conformanceAliases(factory, "b")...)
		next := nexts["b"]
		if companion, ok := nexts["a"]; ok {
			conformanceNative(t, f, companion)
			conformanceNativeSettled(t, f, "dependent", "a")
		}
		if next.call.WorkID != "dependent" {
			t.Fatal(next.call)
		}
		conformanceNative(t, f, next)
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
			return conformanceFind(s, "dependent").Assignments[0].Outcome != nil
		})
		conformanceAccept(t, f, "dependent")
		conformanceTerminal(t, f, "dependent", agents.WorkCompleted)
		f.input.Seal()
		conformanceWait(t, f.ctx, f.pattern.Done())
		conformanceLedger(t, f, 2*conformanceInitialCount(factory))
	})
	t.Run("claims_fences", func(t *testing.T) {
		t.Parallel()

		if factory.Pair != nil {
			conformanceConnectionEpochs(t, factory)
			return
		}
		f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
			s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
		})
		work := conformanceWork("claim")
		work.Assignments = []agents.WorkAssignment{{Claimable: true, Candidates: []string{"a", "b"}, Responsibility: "single owner"}}
		conformanceAdmit(t, f, work)
		before := conformanceState(t, f, "claim")
		revision := f.pattern.Snapshot().WorkOwnership.Revision
		results := make(chan agents.WorkTransactionResult, 2)
		for _, alias := range []string{"a", "b"} {
			go func(alias string) {
				r, _ := f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "claim-" + alias, Revision: revision, Ownership: []agents.WorkOwnershipChange{{WorkID: "claim", AssignmentID: before.Assignments[0].AssignmentID, Revision: before.Revision, Epoch: before.Assignments[0].Epoch, Kind: "claim", Participant: alias}}})
				results <- r
			}(alias)
		}
		wins := 0
		var winning agents.WorkTransactionResult
		for i := 0; i < 2; i++ {
			r := conformanceReceive(t, f.ctx, results)
			if r.Applied {
				wins++
				winning = r
			} else if !errors.Is(r.Err, agents.ErrWorkOwnership) {
				t.Fatal(r)
			}
		}
		if wins != 1 {
			t.Fatal("claim had multiple owners", wins)
		}
		old := conformanceReceive(t, f.ctx, f.turns)
		current := conformanceState(t, f, "claim")
		if current.Assignments[0].Epoch != 2 || current.Assignments[0].AgentID != old.call.AgentID {
			t.Fatal(current)
		}
		// Same retry returns the original SDK receipt, never an extra native task.
		retry, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, winning.Transaction)
		if e != nil || !retry.Applied || retry.ID != winning.ID {
			t.Fatal(retry, e)
		}
		alias := "a"
		if old.call.Participant == alias {
			alias = "b"
		}
		change := agents.WorkOwnershipChange{WorkID: "claim", AssignmentID: current.Assignments[0].AssignmentID, Revision: current.Revision, Epoch: current.Assignments[0].Epoch, Kind: "reassign", Participant: alias, Content: "fresh explicit work"}
		r, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "move", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
		if e != nil || !r.Applied {
			t.Fatal(r, e)
		}
		if len(f.pattern.Snapshot().WorkOwnership.Fences) != 1 || f.pattern.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
			t.Fatal("reassignment invented old physical settlement")
		}
		conformanceFinish(t, f, old, agents.Response{Text: "old immutable partial", Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.125)}}, nil)
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
			return len(s.WorkOwnership.Fences) == 1 && s.WorkOwnership.Fences[0].PhysicalSettled
		})
		state := f.pattern.Snapshot()
		fence := state.WorkOwnership.Fences[0]
		if fence.Reconciled || len(fence.TaskIDs) != 1 || fence.TaskIDs[0] != old.call.TaskID || fence.AgentID != old.call.AgentID {
			t.Fatal("old physical task lost", fence)
		}
		conformanceNoTurn(t, f)
		current = conformanceState(t, f, "claim")
		change.Revision = current.Revision
		change.Epoch = current.Assignments[0].Epoch
		change.Kind = "continue"
		_, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "unresolved", Revision: state.WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
		conformanceError(t, e, agents.ErrWorkUnresolved)
		r, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "reconcile", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Reconciliations: []agents.WorkReconciliation{{WorkID: "claim", FenceID: fence.ID, Revision: current.Revision, FenceRevision: fence.Revision, Outcome: "abandoned", Reason: "host reconciled exact old task"}}})
		if e != nil || !r.Applied {
			t.Fatal(r, e)
		}
		current = conformanceState(t, f, "claim")
		change.Revision = current.Revision
		change.Epoch = current.Assignments[0].Epoch
		r, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "continue", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
		if e != nil || !r.Applied {
			t.Fatal(r, e)
		}
		next := conformanceReceive(t, f.ctx, f.turns)
		if next.call.AgentID == old.call.AgentID || next.call.Participant != alias || next.call.TaskID == old.call.TaskID {
			t.Fatal("continuation retargeted old task", next.call)
		}
		conformanceNative(t, f, next)
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
			return conformanceFind(s, "claim").Assignments[0].Outcome != nil
		})
		conformanceAccept(t, f, "claim")
		out := conformanceTerminal(t, f, "claim", agents.WorkCompleted)
		retained := false
		for _, h := range out.Work.History {
			if h.TaskID == old.call.TaskID && h.Epoch == 2 && h.Outcome != nil && h.Outcome.Result.Text == "old immutable partial" {
				retained = true
			}
		}
		if !retained || !out.Work.Deadline.Equal(before.Deadline) {
			t.Fatal("epoch reset history/lifetime", out)
		}
		f.input.Seal()
		conformanceWait(t, f.ctx, f.pattern.Done())
		conformanceLedger(t, f, 2)
	})
}

// A genuine Run invokes the public scoped wrapper. The external callback's
// uncertainty is retained independently from both native and semantic status.
func conformanceScopedEffect(t *testing.T, factory conformanceFactory) {
	var f *conformanceFixture
	var gate *collabfixture.Barrier
	var effects atomic.Int32
	original := factory.Operations
	factory.Operations = func() []agents.CollaborationOperation {
		op, e := agents.ScopedCollaborationOperation(agents.CollaborationOperation{Name: "write", InputSchema: map[string]any{"type": "object", "additionalProperties": false}, Execute: func(ctx context.Context, _ agents.CollaborationInvocation, _ json.RawMessage) (any, error) {
			return agents.RunCollaborationEffect(ctx, "one-resource-write", func(context.Context) (string, error) {
				effects.Add(1)
				if e := gate.Arrive(f.ctx); e != nil {
					return "unresolved", e
				}
				return "unresolved", errors.New("uncertain external reply")
			})
		}}, agents.HostAccessScope{Resource: "document:one", Action: "write"})
		if e != nil {
			panic(e)
		}
		return append(original(), op)
	}
	f = conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
		s.Common.Coordinator.ValidateGrants = func(context.Context, agents.CoordinatorRequest, agents.CoordinatorDecision) error { return nil }
	})
	gate = conformanceBarrier(f)
	conformanceAdmit(t, f, conformanceBaseWork(factory, "effect", "a"))
	initial := conformanceTurns(t, f, "effect", conformanceAliases(factory, "a")...)
	old := initial["a"]
	if companion, ok := initial["b"]; ok {
		conformanceNative(t, f, companion)
		conformanceNativeSettled(t, f, "effect", "b")
	}
	_, e := conformanceInvoke(t, f, old, "coordinate", map[string]any{"action": "state", "key": "scope", "effects": agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"request": "write"}}}}})
	if e != nil {
		t.Fatal(e)
	}
	request := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
	decision := conformanceDecision(request, "scope-approved", "update")
	decision.Effects = agents.CoordinatorEffects{Access: []agents.HostAccessRequest{{Participant: "a", Operation: "write", Resource: "document:one", Actions: []string{"write"}, ExpiresAt: f.clock.Now().Add(time.Minute)}}}
	f.decisions <- decision
	if r := conformanceDecisionResult(t, f, decision.ID); !r.Applied {
		t.Fatal(r)
	}
	reply := make(chan conformanceReply, 1)
	old.commands <- conformanceCommand{operation: "write", input: map[string]any{}, reply: reply}
	if e := gate.Wait(f.ctx); e != nil {
		t.Fatal(e)
	}
	before := conformanceState(t, f, "effect")
	a := before.Assignments[0]
	target := "b"
	if factory.Pair != nil {
		target = "a"
	}
	change := agents.WorkOwnershipChange{WorkID: "effect", AssignmentID: a.AssignmentID, Revision: before.Revision, Epoch: a.Epoch, Kind: "reassign", Participant: target, Content: "explicit fresh instruction"}
	result, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "retire-effect", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
	if e != nil || !result.Applied {
		t.Fatal(result, e)
	}
	state := f.pattern.Snapshot()
	if len(state.WorkOwnership.Effects) != 1 || state.WorkOwnership.Effects[0].Settled || len(state.WorkOwnership.Fences) != 1 || state.WorkOwnership.Fences[0].PhysicalSettled || len(state.WorkOwnership.Fences[0].EffectIDs) != 1 {
		t.Fatal("retirement erased actual effect", state.WorkOwnership)
	}
	effect := state.WorkOwnership.Effects[0]
	fence := state.WorkOwnership.Fences[0]
	if effect.TaskID != old.call.TaskID || effect.AgentID != old.call.AgentID || effect.Epoch != a.Epoch || fence.EffectIDs[0] != effect.ID {
		t.Fatal("effect identity changed", state.WorkOwnership)
	}
	current := conformanceState(t, f, "effect")
	result, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "reconcile-effect", Revision: state.WorkOwnership.Revision, Reconciliations: []agents.WorkReconciliation{{WorkID: "effect", FenceID: fence.ID, Revision: current.Revision, FenceRevision: fence.Revision, Outcome: "abandoned", Reason: "host fenced external resource"}}})
	if e != nil || !result.Applied {
		t.Fatal(result, e)
	}
	current = conformanceState(t, f, "effect")
	change.Kind = "continue"
	change.Revision = current.Revision
	change.Epoch = current.Assignments[0].Epoch
	_, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "still-physical", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
	conformanceError(t, e, agents.ErrWorkUnresolved)
	conformanceNoTurn(t, f)
	gate.Release()
	if r := conformanceReceive(t, f.ctx, reply); r.err == nil {
		t.Fatal("uncertain effect error lost")
	}
	conformanceFinish(t, f, old, agents.Response{Text: "retained old partial"}, nil)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return s.WorkOwnership.Fences[0].PhysicalSettled })
	current = conformanceState(t, f, "effect")
	change.Revision = current.Revision
	change.Epoch = current.Assignments[0].Epoch
	result, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "fresh-continuation", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
	if e != nil || !result.Applied {
		t.Fatal(result, e)
	}
	next := conformanceReceive(t, f.ctx, f.turns)
	if next.call.Participant != target || next.call.TaskID == old.call.TaskID || effects.Load() != 1 {
		t.Fatal("implicit effect replay", next.call, effects.Load())
	}
	conformanceNative(t, f, next)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		return conformanceFind(s, "effect").Assignments[0].Outcome != nil
	})
	conformanceAccept(t, f, "effect")
	conformanceTerminal(t, f, "effect", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, conformanceInitialCount(factory)+1)
	final := f.pattern.Snapshot().WorkOwnership
	if !final.Effects[0].Settled || final.Effects[0].State != "unresolved" || effects.Load() != 1 {
		t.Fatal("uncertainty or external callback history lost", final)
	}
}

func conformanceSameParticipant(t *testing.T, factory conformanceFactory) {
	f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.Common.Delivery = &agents.WorkDeliveryOptions{Mode: agents.WorkDeliveryOverlap, MaxActive: 2}
	})
	conformanceAdmit(t, f, conformanceBaseWork(factory, "overlap-one", "a"))
	initial := conformanceTurns(t, f, "overlap-one", conformanceAliases(factory, "a")...)
	first := initial["a"]
	if b, ok := initial["b"]; ok {
		conformanceNative(t, f, b)
		conformanceNativeSettled(t, f, "overlap-one", "b")
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "overlap-two", "a"))
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return len(s.Delivery.Work) == 2 && s.Delivery.Active == 2 })
	if factory.Pair != nil {
		b := conformanceTurns(t, f, "overlap-two", "b")["b"]
		conformanceNative(t, f, b)
		conformanceNativeSettled(t, f, "overlap-two", "b")
	}
	conformanceNoTurn(t, f)
	conformanceReport(t, f, first, "same-text", "progress")
	conformanceStatusResult(t, f)
	conformanceNative(t, f, first)
	second := conformanceReceive(t, f.ctx, f.turns)
	if second.call.AgentID != first.call.AgentID || second.call.WorkID == first.call.WorkID || second.call.TaskID == first.call.TaskID {
		t.Fatal("overlap attribution", first.call, second.call)
	}
	conformanceReport(t, f, second, "same-text", "progress")
	conformanceStatusResult(t, f)
	conformanceNative(t, f, second)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		return conformanceFind(s, "overlap-one").Assignments[0].Outcome != nil && conformanceFind(s, "overlap-two").Assignments[0].Outcome != nil
	})
	if factory.Pipeline {
		// Both roots share the same borrowed instances and room authority read
		// set. Their independent automatic stage policy callbacks must return
		// before the final exact-revision host decision for either root.
		for _, id := range []string{"overlap-one", "overlap-two"} {
			for _, alias := range []string{"a", "b"} {
				conformanceNativeSettled(t, f, id, alias)
			}
		}
	}
	for _, id := range []string{"overlap-one", "overlap-two"} {
		w := conformanceState(t, f, id)
		if len(conformanceOrdinaryReports(f, w)) != 1 || conformanceOrdinaryReports(f, w)[0].WorkID != id || conformanceOrdinaryReports(f, w)[0].TaskID != w.Assignments[0].TaskID {
			t.Fatal("report crossed overlapping work", w)
		}
		conformanceAccept(t, f, id)
		conformanceTerminal(t, f, id, agents.WorkCompleted)
	}
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2*conformanceInitialCount(factory))
}
