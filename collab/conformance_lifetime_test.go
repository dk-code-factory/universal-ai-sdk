package collab_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

func conformanceReadiness(t *testing.T, factory conformanceFactory) {
	t.Run("prepared_instance", func(t *testing.T) {
		t.Parallel()
		conformancePreparation(t, factory)
	})
	for _, missing := range []string{"member", "policy", "coordinator", "grant", "counterfeit"} {
		t.Run(missing, func(t *testing.T) {
			t.Parallel()

			if factory.Pipeline && missing == "policy" {
				conformancePipelineMissingPolicy(t, factory)
				return
			}
			selected := factory
			if missing == "counterfeit" {
				selected.Operations = func() []agents.CollaborationOperation {
					ops := factory.Operations()
					for i := range ops {
						if ops[i].Name == "work" {
							ops[i].Execute = func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }
						}
					}
					return ops
				}
			}
			f := conformanceNew(t, selected, func(s *conformanceSettings, _ *agents.Options) {
				if missing == "policy" {
					s.Common.AssignedWork.StatusPolicy = nil
				}
				if missing == "coordinator" {
					s.Common.Coordinator = nil
				}
			})
			if missing == "member" {
				if e := f.pattern.Detach("b"); e != nil {
					t.Fatal(e)
				}
			}
			if missing == "grant" {
				if e := f.pattern.Core().SetToolGrants("b", "peer"); e != nil {
					t.Fatal(e)
				}
			}
			if f.pattern.Snapshot().Room.Ready {
				t.Fatal("unready profile reported ready")
			}
			a := conformanceSubmit(t, f, conformanceBaseWork(factory, "unready", "a"))
			want := agents.ErrRoomNotReady
			if factory.Pair != nil && (missing == "member" || missing == "grant") {
				want = agents.ErrCollaborationTools
			}
			if missing == "policy" {
				want = agents.ErrWorkStatusPolicy
			}
			if missing == "counterfeit" {
				want = agents.ErrCollaborationTools
			}
			conformanceError(t, a.Err, want)
			if a.Admitted {
				t.Fatal(a)
			}
			// Even the advanced original core input cannot erase the immutable profile.
			if len(f.backend.Calls()) != 0 || len(f.teams[0].Ledger().Entries()) != 0 || len(f.pattern.Snapshot().AssignedWork) != 0 {
				t.Fatal("unready admission created task or accounting")
			}
		})
	}
	f := conformanceNew(t, factory, nil)
	before, e := f.pattern.Tools("a", factory.Operations()...)
	if e != nil {
		t.Fatal(e)
	}
	definitions := func(tools []agents.Tool) []byte { data, _ := json.Marshal(tools); return data }
	first := definitions(before)
	if e := f.pattern.Core().SetToolGrants("a", "work"); e != nil {
		t.Fatal(e)
	}
	after, e := f.pattern.Tools("a", factory.Operations()...)
	if e != nil {
		t.Fatal(e)
	}
	if !reflect.DeepEqual(first, definitions(after)) {
		t.Fatal("grant changed prepared schemas")
	}
	var grants []string
	for _, op := range factory.Operations() {
		grants = append(grants, op.Name)
	}
	if e := f.pattern.Core().SetToolGrants("a", grants...); e != nil {
		t.Fatal(e)
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "ready", "a"))
	initial := conformanceTurns(t, f, "ready", conformanceAliases(factory, "a")...)
	turn := initial["a"]
	if companion, ok := initial["b"]; ok {
		conformanceNative(t, f, companion)
		conformanceNativeSettled(t, f, "ready", "b")
	}
	conformanceReport(t, f, turn, "proposal", "completion")
	conformanceNative(t, f, turn)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		return conformanceFind(s, "ready").Assignments[0].Outcome != nil
	})
	conformanceAccept(t, f, "ready")
	conformanceTerminal(t, f, "ready", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, conformanceInitialCount(factory))
}

func conformanceIdentity(t *testing.T, factory conformanceFactory) {
	f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.SameNames = true })
	if e := f.pattern.Attach("a", f.members["b"]); e == nil {
		t.Fatal("duplicate alias accepted")
	}
	if e := f.pattern.Attach("other", f.members["a"]); e == nil {
		t.Fatal("same instance accepted twice")
	}
	// An independently constructed actual facade cannot borrow this instance.
	rivalSettings := conformanceSettings{Members: []string{"a"}, MaxAdmittedWork: 1, MaxElapsed: time.Hour}
	if factory.Pipeline {
		// The companion API requires an explicit construction-time policy even
		// for this idle rival, which admits no work and grants no status.
		rivalSettings.PipelinePolicy = conformancePipelineNoStatus
	}
	rival, _, e := factory.New(f.ctx, rivalSettings)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		f.cancel()
		closed := make(chan struct{})
		go func() { _ = rival.Close(); close(closed) }()
		conformanceWait(t, conformanceCleanupContext(t), closed)
	})
	if e := rival.Attach("a", f.members["a"]); !errors.Is(e, agents.ErrAgentLeased) && !errors.Is(e, agents.ErrCollaborationTools) {
		t.Fatal("competing lease", e)
	}
	for _, a := range f.owners {
		_, e := a.Message(f.ctx, "unrelated")
		conformanceError(t, e, agents.ErrAgentLeased)
		_, e = a.MessageContent(f.ctx, agents.ContentBlock{Type: "text", Text: "unrelated"})
		conformanceError(t, e, agents.ErrAgentLeased)
	}
	conformanceAdmit(t, f, conformanceWork("identities", "a", "b"))
	a, b := conformanceReceive(t, f.ctx, f.turns), conformanceReceive(t, f.ctx, f.turns)
	if a.call.AgentID == b.call.AgentID || a.call.TaskID == b.call.TaskID || a.call.Participant == b.call.Participant {
		t.Fatal("identity collision", a.call, b.call)
	}
	for _, turn := range []conformanceTurn{a, b} {
		_, e := conformanceInvoke(t, f, turn, "peer", map[string]any{"action": "propose", "key": "forged", "content": "spoof", "recipients": []string{"b"}, "sender": "b", "agentId": b.call.AgentID, "workId": "foreign"})
		if e == nil {
			t.Fatal("forged sender accepted")
		}
		conformanceNative(t, f, turn)
	}
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		w := conformanceFind(s, "identities")
		return w.Assignments[0].Outcome != nil && w.Assignments[1].Outcome != nil
	})
	conformanceAccept(t, f, "identities")
	o := conformanceTerminal(t, f, "identities", agents.WorkCompleted)
	for _, turn := range []conformanceTurn{a, b} {
		found := false
		for _, assignment := range o.Work.Assignments {
			if assignment.TaskID == turn.call.TaskID {
				found = assignment.AgentID == turn.call.AgentID && assignment.Participant == turn.call.Participant && assignment.Outcome.Result.WorkID == turn.call.WorkID
			}
		}
		if !found {
			t.Fatal("assignment changed exact task authority", o)
		}
	}
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2)
	for _, team := range f.teams {
		for _, row := range team.Ledger().Entries() {
			if row.Agent != "same" {
				t.Fatal("duplicate configured display name not exercised", row)
			}
		}
	}
}
func conformanceCleanupContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func conformanceOwnershipEnd(t *testing.T, factory conformanceFactory) {
	for _, action := range []string{"cancel", "external", "stop", "close"} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, nil)
			conformanceAdmit(t, f, conformanceBaseWork(factory, "end", "a"))
			initial := conformanceTurns(t, f, "end", conformanceAliases(factory, "a")...)
			turn := initial["a"]
			if companion, ok := initial["b"]; ok {
				conformanceNative(t, f, companion)
				conformanceNativeSettled(t, f, "end", "b")
			}
			before := f.pattern.Snapshot()
			conformanceError(t, f.pattern.Detach("a"), agents.ErrAgentBusy)
			after := f.pattern.Snapshot()
			if !reflect.DeepEqual(before.Participants, after.Participants) || !conformanceFind(after, "end").Deadline.Equal(conformanceFind(before, "end").Deadline) {
				t.Fatal("busy detach mutated ownership/deadline")
			}
			switch action {
			case "cancel":
				f.input.Control <- agents.CollaborationControl{CancelWorkID: "end"}
			case "external":
				closed := make(chan error, 1)
				go func() { closed <- f.members["a"].Close() }()
				if e := conformanceReceive(t, f.ctx, closed); e != nil {
					t.Fatal(e)
				}
			case "stop":
				_ = f.pattern.Stop()
			case "close":
				closed := make(chan error, 1)
				go func() { closed <- f.pattern.Close() }()
				if e := conformanceReceive(t, f.ctx, closed); e != nil {
					t.Fatal(e)
				}
			}
			o := conformanceTerminal(t, f, "end", agents.WorkCancelled)
			if o.Work.Assignments[0].TaskID != turn.call.TaskID || o.Work.Assignments[0].Outcome.Result.Text != "incurred partial" {
				t.Fatal("lost accepted partial", o)
			}
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, conformanceInitialCount(factory))
			want := 0
			if action == "external" {
				want = 1
			}
			if f.backend.closeCount() != want {
				t.Fatal("pattern closed borrowed agents", f.backend.closeCount())
			}
		})
	}
	// Clean drain releases the lease without closing the original conversation.
	f := conformanceNew(t, factory, nil)
	conformanceAdmit(t, f, conformanceBaseWork(factory, "clean", "a"))
	initial := conformanceTurns(t, f, "clean", conformanceAliases(factory, "a")...)
	turn := initial["a"]
	if companion, ok := initial["b"]; ok {
		conformanceNative(t, f, companion)
		conformanceNativeSettled(t, f, "clean", "b")
	}
	conformanceNative(t, f, turn)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		return conformanceFind(s, "clean").Assignments[0].Outcome != nil
	})
	conformanceAccept(t, f, "clean")
	conformanceTerminal(t, f, "clean", agents.WorkCompleted)
	if e := f.pattern.Detach("a"); e != nil {
		t.Fatal(e)
	}
	task, e := f.members["a"].Message(f.ctx, "reuse")
	if e != nil {
		t.Fatal(e)
	}
	reuse := conformanceReceive(t, f.ctx, f.turns)
	if reuse.call.AgentID != turn.call.AgentID || reuse.call.CollaborationID != "" {
		t.Fatal("clean reuse changed owner", reuse.call)
	}
	conformanceNative(t, f, reuse)
	if _, e = task.Wait(f.ctx); e != nil {
		t.Fatal(e)
	}
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	if f.backend.closeCount() != 0 {
		t.Fatal("clean pattern closed borrowed agent")
	}
}

func conformanceInputOutput(t *testing.T, factory conformanceFactory) {
	for _, output := range []string{"events", "admissions", "outcomes", "coordinator", "requests"} {
		t.Run(output, func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				switch output {
				case "events":
					s.Common.EventCapacity = 1
				case "admissions":
					s.Common.AdmissionCapacity = 1
				case "outcomes":
					s.Common.OutcomeCapacity = 1
				case "coordinator":
					s.Common.Coordinator.ResultCapacity = 1
				case "requests":
					s.Common.Coordinator.RequestCapacity = 1
				}
			})
			if output == "events" {
				if e := f.input.Send(f.ctx, conformanceBaseWork(factory, "overflow", "a")); e != nil {
					t.Fatal(e)
				}
			} else if output == "admissions" {
				for _, id := range []string{"one", "two", "three"} {
					if e := f.input.Send(f.ctx, conformanceBaseWork(factory, id, "a")); e != nil {
						t.Fatal(e)
					}
				}
			} else {
				count := 2
				if output == "coordinator" || output == "requests" {
					count = 1
				}
				for i := 0; i < count; i++ {
					id := string(rune('a' + i))
					conformanceAdmit(t, f, conformanceBaseWork(factory, id, "a"))
					initial := conformanceTurns(t, f, id, conformanceAliases(factory, "a")...)
					turn := initial["a"]
					if companion, ok := initial["b"]; ok {
						conformanceNative(t, f, companion)
						conformanceNativeSettled(t, f, id, "b")
					}
					if output == "requests" {
						for i, key := range []string{"first", "second"} {
							var e error
							if factory.Pair != nil {
								_, e = conformanceInvoke(t, f, turn, "coordinate", map[string]any{"action": "state", "key": key, "effects": agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"review": key}}}}})
							} else {
								_, e = conformanceInvoke(t, f, turn, "peer", map[string]any{"action": "propose", "key": key, "content": "review", "recipients": []string{"b"}})
							}
							if i == 0 && e != nil {
								t.Fatal(e)
							}
							if i == 1 && !errors.Is(e, agents.ErrCollaborationOverflow) {
								t.Fatal("unread request output failed to overflow", e)
							}
						}
						break
					}
					if output == "coordinator" {
						for _, key := range []string{"first", "second"} {
							var e error
							if factory.Pair != nil {
								_, e = conformanceInvoke(t, f, turn, "coordinate", map[string]any{"action": "state", "key": key, "effects": agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"review": key}}}}})
							} else {
								_, e = conformanceInvoke(t, f, turn, "peer", map[string]any{"action": "propose", "key": key, "content": "review", "recipients": []string{"b"}})
							}
							if e != nil {
								t.Fatal(e)
							}
							r := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
							f.decisions <- conformanceDecision(r, key, "reject")
							conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
								return len(s.Coordinator.Decisions) >= map[string]int{"first": 1, "second": 2}[key]
							})
						}
						break
					}
					conformanceNative(t, f, turn)
					conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return conformanceFind(s, id).Assignments[0].Outcome != nil })
					conformanceAccept(t, f, id)
					conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return conformanceFind(s, id).Settled })
				}
			}
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceError(t, f.pattern.Err(), agents.ErrCollaborationOverflow)
			s := f.pattern.Snapshot()
			if !s.Done || len(s.AssignedWork) == 0 {
				t.Fatal("no recoverable terminal work", s)
			}
			ids := map[string]bool{}
			for _, w := range s.AssignedWork {
				if ids[w.WorkID] || !w.Settled || w.Status == agents.WorkPending || w.Status == agents.WorkInProgress {
					t.Fatal("missing/duplicate retained terminal", w)
				}
				ids[w.WorkID] = true
			}
			// SDK never closes these caller inputs; they remain writable after Done.
			if e := f.input.Send(f.ctx, conformanceBaseWork(factory, "caller-owned", "a")); e != nil {
				t.Fatal(e)
			}
			f.input.Control <- agents.CollaborationControl{CancelWorkID: "none"}
			close(f.input.Control)
			f.input.Seal()
			conformanceDrainClosed(t, "admissions", f.pattern.Admissions())
			conformanceDrainClosed(t, "outcomes", f.pattern.Outcomes())
			conformanceDrainClosed(t, "events", f.pattern.Events())
		})
	}
	if factory.Bounded {
		t.Run("count_seal", func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.MaxAdmittedWork = 1 })
			conformanceAdmit(t, f, conformanceBaseWork(factory, "count", "a"))
			for _, id := range []string{"extra1", "extra2"} {
				if e := f.input.Send(f.ctx, conformanceBaseWork(factory, id, "a")); e != nil {
					t.Fatal(e)
				}
			}
			turns := conformanceTurns(t, f, "count", conformanceAliases(factory, "a")...)
			for _, alias := range conformanceAliases(factory, "a") {
				conformanceNative(t, f, turns[alias])
			}
			conformanceNativeSettled(t, f, "count", conformanceAliases(factory, "a")...)
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				return conformanceFind(s, "count").Assignments[0].Outcome != nil
			})
			conformanceAccept(t, f, "count")
			conformanceTerminal(t, f, "count", agents.WorkCompleted)
			conformanceWait(t, f.ctx, f.pattern.Done())
			if f.input.Buffered() != 2 || f.pattern.Snapshot().Room.StopReason != "max_admitted_work" {
				t.Fatal("count consumed unadmitted caller input", f.pattern.Snapshot())
			}
		})
	}

	t.Run("nil_input_closed_control", func(t *testing.T) {
		t.Parallel()

		f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.NilWork = true; s.MaxElapsed = time.Minute })
		close(f.input.Control)
		if factory.Bounded {
			deadline := f.pattern.Snapshot().Room.Deadline
			if e := f.clock.Advance(deadline.Sub(f.clock.Now())); e != nil {
				t.Fatal(e)
			}
		} else {
			if e := f.pattern.Stop(); e != nil {
				t.Fatal(e)
			}
		}
		conformanceWait(t, f.ctx, f.pattern.Done())
		if len(f.backend.Calls()) != 0 || len(f.pattern.Snapshot().AssignedWork) != 0 {
			t.Fatal("nil work/closed control generated work")
		}
	})
	if factory.Bounded {
		t.Run("rejected_only_original_deadline", func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.MaxAdmittedWork = 1; s.MaxElapsed = time.Minute })
			var rejected agents.AssignedWorkAdmission
			if factory.Pipeline {
				rejected = conformancePipelineSubmit(t, f, agents.PipelineWork{ID: "rejected"})
			} else {
				rejected = conformanceSubmit(t, f, conformanceWork("rejected", "missing"))
			}
			if rejected.Admitted || rejected.Err == nil {
				t.Fatal(rejected)
			}
			before := f.pattern.Snapshot().Room
			if before.AcceptedWork != 0 || before.IntakeSealed {
				t.Fatal("rejection consumed admission cap", before)
			}
			if e := f.clock.Advance(before.Deadline.Sub(f.clock.Now())); e != nil {
				t.Fatal(e)
			}
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceError(t, f.pattern.Err(), context.DeadlineExceeded)
			if len(f.backend.Calls()) != 0 {
				t.Fatal("rejected-only input invoked native code")
			}
		})
	}
}

func conformanceResources(t *testing.T, factory conformanceFactory) {
	t.Run("configuration_bounds", func(t *testing.T) {
		t.Parallel()
		conformanceConfigurationBounds(t, factory)
	})
	for _, kind := range []string{"attempt", "lifetime"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				s.Common.Limits.MaxNativeAttempts = conformanceInitialCount(factory)
				s.Common.WorkTimeout = time.Minute
			})
			conformanceAdmit(t, f, conformanceBaseWork(factory, "limited", "a"))
			initial := conformanceTurns(t, f, "limited", conformanceAliases(factory, "a")...)
			turn := initial["a"]
			if companion, ok := initial["b"]; ok {
				conformanceNative(t, f, companion)
				conformanceNativeSettled(t, f, "limited", "b")
			}
			if kind == "attempt" {
				_, e := conformancePropose(t, f, turn, "more", "followup")
				if e != nil {
					t.Fatal(e)
				}
				r := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
				f.decisions <- conformanceDecision(r, "approve", "accept")
				conformanceDecisionResult(t, f, "approve")
				conformanceNative(t, f, turn)
			} else {
				deadline := conformanceState(t, f, "limited").Deadline
				if e := f.clock.Advance(deadline.Sub(f.clock.Now())); e != nil {
					t.Fatal(e)
				}
			}
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return conformanceFind(s, "limited").Settled })
			o := conformanceTerminal(t, f, "limited", agents.WorkCancelled)
			var limit *agents.CollaborationLimitError
			if !errors.As(o.Work.Err, &limit) {
				t.Fatal("missing typed exhaustion", o)
			}
			want := agents.CollaborationNativeAttempts
			if kind == "lifetime" {
				want = agents.CollaborationWorkLifetime
			}
			if limit.Kind != want || limit.WorkID != "limited" || limit.CollaborationID != f.pattern.ID() {
				t.Fatal("wrong limit domain", limit)
			}
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, conformanceInitialCount(factory))
		})
	}
	// Rejected work cannot consume the finite admission cap or a native attempt.
	f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.Common.MaxWork = 1; s.MaxAdmittedWork = 1 })
	if a := conformanceSubmit(t, f, conformanceWork("bad", "absent")); a.Admitted || a.Err == nil {
		t.Fatal(a)
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "good", "a"))
	initial := conformanceTurns(t, f, "good", conformanceAliases(factory, "a")...)
	turn := initial["a"]
	if companion, ok := initial["b"]; ok {
		conformanceNative(t, f, companion)
		conformanceNativeSettled(t, f, "good", "b")
	}
	conformanceNative(t, f, turn)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		return conformanceFind(s, "good").Assignments[0].Outcome != nil
	})
	conformanceAccept(t, f, "good")
	conformanceTerminal(t, f, "good", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, conformanceInitialCount(factory))
	if factory.Bounded {
		f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.MaxElapsed = time.Minute })
		deadline := f.pattern.Snapshot().Room.Deadline
		if e := f.clock.Advance(deadline.Sub(f.clock.Now())); e != nil {
			t.Fatal(e)
		}
		conformanceWait(t, f.ctx, f.pattern.Done())
		conformanceError(t, f.pattern.Err(), context.DeadlineExceeded)
		if len(f.backend.Calls()) != 0 {
			t.Fatal("nil intake invoked native backend")
		}
	}
}

func conformancePartial(t *testing.T, factory conformanceFactory) {
	t.Run("financial_admission", func(t *testing.T) {
		t.Parallel()
		conformanceSpendingDenial(t, factory)
	})
	for _, failure := range []bool{false, true} {
		t.Run(map[bool]string{false: "partial_unknown", true: "failed_known"}[failure], func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				s.ParticipantSchema = map[string]any{"type": "object", "properties": map[string]any{"partial": map[string]any{"type": "boolean"}}, "required": []string{"partial"}, "additionalProperties": false}
			})
			conformanceAdmit(t, f, conformanceBaseWork(factory, "partial", "a"))
			initial := conformanceTurns(t, f, "partial", conformanceAliases(factory, "a")...)
			turn := initial["a"]
			if companion, ok := initial["b"]; ok {
				conformanceNative(t, f, companion)
				conformanceNativeSettled(t, f, "partial", "b")
			}
			response := agents.Response{Text: "partial evidence", Structured: json.RawMessage(`{"partial":true}`)}
			var err error
			if failure {
				err = errors.New("explicit synthetic failure")
				response.Accounting = &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.25)}
			}
			conformanceFinish(t, f, turn, response, err)
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				return conformanceFind(s, "partial").Assignments[0].Outcome != nil
			})
			w := conformanceState(t, f, "partial")
			if w.Assignments[0].Outcome.Result.Text != "partial evidence" || string(w.Assignments[0].Outcome.Result.Structured) != `{"partial":true}` || w.Status != agents.WorkPending {
				t.Fatal("partial/native response acquired status", w)
			}
			f.input.Control <- agents.CollaborationControl{CancelWorkID: "partial"}
			o := conformanceTerminal(t, f, "partial", agents.WorkCancelled)
			if o.Work.Assignments[0].Outcome.Err == nil && failure {
				t.Fatal("lost native failure")
			}
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, conformanceInitialCount(factory))
			summary := f.teams[0].Ledger().SummaryFor(agents.SpendingFilter{RunID: f.teams[0].RunID(), Correlation: agents.Correlation{CollaborationID: f.pattern.ID(), WorkID: "partial", Participant: "a"}, AgentID: turn.call.AgentID})
			if summary.Tasks != 1 || summary.EstimatedUSD != nil || summary.UnknownTasks != 1 {
				t.Fatal("unknown monetary total became zero", summary)
			}
			if failure {
				if summary.ReportedUSD == nil || *summary.ReportedUSD != .25 {
					t.Fatal(summary)
				}
			} else if summary.ReportedUSD != nil || summary.UnknownReportedTasks != 1 {
				t.Fatal(summary)
			}
		})
	}
}

func conformanceRaces(t *testing.T, factory conformanceFactory) {
	// Use an actual late host callback, not a precomputed terminal state.
	var current *conformanceFixture
	var hold *conformancePolicyHold
	hold = &conformancePolicyHold{entered: make(chan struct{}, 1), release: make(chan struct{})}
	current = conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.Common.AssignedWork.StatusPolicy = func(ctx context.Context, _ agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
			hold.entered <- struct{}{}
			select {
			case <-hold.release:
			case <-ctx.Done():
			}
			return agents.WorkStatusDecision{Revision: w.Revision, Status: agents.WorkCompleted}, nil
		}
	})
	t.Cleanup(func() { current.cancel(); hold.once.Do(func() { close(hold.release) }) })
	conformanceAdmit(t, current, conformanceBaseWork(factory, "race", "a"))
	initial := conformanceTurns(t, current, "race", conformanceAliases(factory, "a")...)
	turn := initial["a"]
	if companion, ok := initial["b"]; ok {
		conformanceNative(t, current, companion)
		conformanceNativeSettled(t, current, "race", "b")
	}
	conformanceReport(t, current, turn, "completion", "completion")
	conformanceReceive(t, current.ctx, hold.entered)
	var wg sync.WaitGroup
	for _, action := range []func(){func() { current.input.Control <- agents.CollaborationControl{CancelWorkID: "race"} }, func() { _ = current.pattern.Stop() }, func() { hold.once.Do(func() { close(hold.release) }) }, func() {
		select {
		case turn.commands <- conformanceCommand{finish: true, response: agents.Response{Text: "native answer"}}:
		case <-current.ctx.Done():
		}
	}} {
		wg.Add(1)
		go func(fn func()) { defer wg.Done(); fn() }(action)
	}
	joined := make(chan struct{})
	go func() { wg.Wait(); close(joined) }()
	conformanceWait(t, current.ctx, joined)
	o := conformanceReceive(t, current.ctx, current.pattern.Outcomes())
	if !o.Work.Settled || (o.Work.Status != agents.WorkCompleted && o.Work.Status != agents.WorkCancelled) {
		t.Fatal(o)
	}
	conformanceWait(t, current.ctx, current.pattern.Done())
	conformanceLedger(t, current, conformanceInitialCount(factory))
	if len(current.pattern.Snapshot().AssignedWork) != 1 {
		t.Fatal("terminal race duplicated work")
	}
	if extra := conformanceDrainClosed(t, "race outcomes", current.pattern.Outcomes()); extra != 0 {
		t.Fatal("duplicate outcome", extra)
	}
	if e := current.pattern.Close(); e != nil {
		t.Fatal(e)
	}
}

type conformancePolicyHold struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func conformancePreparation(t *testing.T, factory conformanceFactory) {
	for _, state := range []string{"unprepared", "busy", "closed"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, nil)
			if e := f.pattern.Detach("b"); e != nil {
				t.Fatal(e)
			}
			var tools []agents.Tool
			var bridge *agents.CollaborationBridge
			var e error
			if state != "unprepared" {
				if factory.Prebound {
					tools, e = f.pattern.Tools("b", factory.Operations()...)
				} else {
					bridge, e = agents.NewCollaborationBridge(factory.Operations()...)
					if e == nil {
						tools = []agents.Tool{bridge.Tool()}
					}
				}
				if e != nil {
					t.Fatal(e)
				}
			}
			team, e := agents.New(agents.Options{Backend: f.backend, Agents: map[string]agents.AgentConfig{"candidate": {Provider: agents.Codex, Tools: tools}}})
			if e != nil {
				t.Fatal(e)
			}
			f.teams = append(f.teams, team)
			a, e := team.Start(f.ctx, "candidate")
			if e != nil {
				t.Fatal(e)
			}
			f.owners = append(f.owners, a)
			if state != "unprepared" && !factory.Prebound {
				if e = f.pattern.Bind(bridge, "b", a); e != nil {
					t.Fatal(e)
				}
			}
			var task *agents.TaskHandle
			var turn conformanceTurn
			if state == "busy" {
				task, e = a.Message(f.ctx, "outside collaboration")
				if e != nil {
					t.Fatal(e)
				}
				turn = conformanceReceive(t, f.ctx, f.turns)
			}
			if state == "closed" {
				if e = a.Close(); e != nil {
					t.Fatal(e)
				}
			}
			e = f.pattern.Attach("b", a)
			want := agents.ErrCollaborationTools
			if state == "busy" {
				want = agents.ErrAgentBusy
			}
			if state == "closed" {
				want = agents.ErrClosed
			}
			conformanceError(t, e, want)
			admission := conformanceSubmit(t, f, conformanceBaseWork(factory, "unready-candidate", "a"))
			wantAdmission := agents.ErrRoomNotReady
			if factory.Pair != nil {
				wantAdmission = agents.ErrCollaborationTools
			}
			if admission.Admitted || !errors.Is(admission.Err, wantAdmission) {
				t.Fatal("candidate bypassed required attachment", admission)
			}
			if state == "busy" {
				conformanceNative(t, f, turn)
				if _, e = task.Wait(f.ctx); e != nil {
					t.Fatal(e)
				}
			}
			for _, team := range f.teams {
				for _, row := range team.Ledger().Entries() {
					if row.CollaborationID == f.pattern.ID() {
						t.Fatal("failed readiness generated task", row)
					}
				}
			}
		})
	}
}

func conformanceConfigurationBounds(t *testing.T, factory conformanceFactory) {
	variants := []struct {
		name   string
		change func(*conformanceSettings)
	}{
		{"negative_pending", func(s *conformanceSettings) { s.Common.MaxPending = -1 }},
		{"negative_history", func(s *conformanceSettings) { s.Common.MaxWork = -1 }},
		{"negative_outputs", func(s *conformanceSettings) { s.Common.EventCapacity = -1 }},
		{"negative_attempts", func(s *conformanceSettings) { s.Common.Limits = &agents.CollaborationLimits{MaxNativeAttempts: -1} }},
		{"negative_repair", func(s *conformanceSettings) { s.Common.Limits = &agents.CollaborationLimits{MaxRepairsPerRoot: -1} }},
		{"negative_bytes", func(s *conformanceSettings) { s.Common.Delivery = &agents.WorkDeliveryOptions{MaxIntentBytes: -1} }},
		{"fifo_multiple_active", func(s *conformanceSettings) {
			s.Common.Delivery = &agents.WorkDeliveryOptions{Mode: agents.WorkDeliveryFIFO, MaxActive: 2}
		}},
	}
	if factory.Bounded {
		variants = append(variants, struct {
			name   string
			change func(*conformanceSettings)
		}{"zero_run_count", func(s *conformanceSettings) { s.MaxAdmittedWork = 0 }}, struct {
			name   string
			change func(*conformanceSettings)
		}{"zero_elapsed", func(s *conformanceSettings) { s.MaxElapsed = 0 }})
	}
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			s := conformanceSettings{Members: []string{"a", "b"}, MaxAdmittedWork: 1, MaxElapsed: time.Second}
			if factory.Pipeline {
				s.PipelinePolicy = conformancePipelineNoStatus
			}
			v.change(&s)
			handle, _, e := factory.New(ctx, s)
			// Retain every actual partial handle before any assertion can abort.
			// Cancellation releases the constructor lifetime; Close has its own
			// finite join deadline, independent of that cancelled context.
			t.Cleanup(func() {
				cancel()
				if handle == nil {
					return
				}
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 4*time.Second)
				defer cleanupCancel()
				closed := make(chan struct{})
				go func() { _ = handle.Close(); close(closed) }()
				conformanceWait(t, cleanupCtx, closed)
			})
			if e == nil {
				t.Fatal("invalid finite configuration accepted")
			}
		})
	}
	f := conformanceNew(t, factory, nil)
	limits := f.pattern.Snapshot().Limits
	if limits == nil || limits.Effective.MaxNativeAttempts != 64 || limits.Effective.MaxTotalNativeAttempts != 4096 || limits.Effective.MaxClaimRecords != 8192 || limits.Accepted != 0 || limits.Reserved != 0 || limits.InFlight != 0 {
		t.Fatal("actual normalized W5 defaults", limits)
	}
	original := conformanceBaseWork(factory, "widened", "a")
	original.Limits.MaxNativeAttempts = 65
	admission := conformanceSubmit(t, f, original)
	if admission.Admitted || admission.Err == nil || admission.Err.Error() != "work limits cannot widen collaboration limits" || len(f.backend.Calls()) != 0 {
		t.Fatal("work widened effective lifetime bound", admission)
	}
}

func conformanceSpendingDenial(t *testing.T, factory conformanceFactory) {
	t.Run("before_acceptance", func(t *testing.T) {
		t.Parallel()

		f := conformanceNew(t, factory, func(_ *conformanceSettings, o *agents.Options) {
			o.SpendingLimits = &agents.SpendingLimits{Run: &agents.SpendingLimit{LimitUSD: 0, ReservationUSD: 1, Valuation: agents.ReportedValuation, UnknownCost: agents.DenyUnknownCost}}
		})
		a := conformanceSubmit(t, f, conformanceBaseWork(factory, "denied", "a"))
		if a.Admitted || !errors.Is(a.Err, agents.ErrBudgetExhausted) || len(f.backend.Calls()) != 0 || len(f.teams[0].Ledger().Entries()) != 0 || f.pattern.Snapshot().Limits.Accepted != 0 {
			t.Fatal("denied submission created accepted task/charge", a)
		}
	})
	t.Run("after_acceptance", func(t *testing.T) {
		t.Parallel()

		var f *conformanceFixture
		var gate *collabfixture.Barrier
		queued := make(chan agents.Event, 2)
		f = conformanceNew(t, factory, func(_ *conformanceSettings, o *agents.Options) {
			o.SpendingLimits = &agents.SpendingLimits{Run: &agents.SpendingLimit{LimitUSD: 1, ReservationUSD: 1, Valuation: agents.ReportedValuation, UnknownCost: agents.DenyUnknownCost}}
			o.OnEvent = func(e agents.Event) {
				if e.Type == "task.queued" && e.WorkID == "contenders" {
					queued <- e
					_ = gate.Arrive(f.ctx)
				}
			}
		})
		gate = conformanceBarrier(f)
		conformanceAdmit(t, f, conformanceWork("contenders", "a", "b"))
		a, b := conformanceReceive(t, f.ctx, queued), conformanceReceive(t, f.ctx, queued)
		if a.TaskID == b.TaskID || a.AgentID == b.AgentID {
			t.Fatal("acceptance identity", a, b)
		}
		eligibility, e := f.pattern.Core().SpendingEligibility(agents.CollaborationEligibilityRequest{Participant: "a", WorkID: "contenders"})
		if e != nil || !eligibility.Spending.Eligible || eligibility.Spending.Run.ReservedUSD != 0 {
			t.Fatal("query reserved money", eligibility, e)
		}
		gate.Release()
		turn := conformanceReceive(t, f.ctx, f.turns)
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
			for _, a := range conformanceFind(s, "contenders").Assignments {
				if a.Outcome != nil && errors.Is(a.Outcome.Err, agents.ErrBudgetExhausted) {
					return true
				}
			}
			return false
		})
		eligibility, e = f.pattern.Core().SpendingEligibility(agents.CollaborationEligibilityRequest{Participant: turn.call.Participant, WorkID: "contenders"})
		if e != nil || eligibility.Spending.Run.ReservedUSD != 1 {
			t.Fatal("missing actual reservation", eligibility, e)
		}
		conformanceFinish(t, f, turn, agents.Response{Text: "incurred", Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.25)}}, nil)
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
			w := conformanceFind(s, "contenders")
			return w.Assignments[0].Outcome != nil && w.Assignments[1].Outcome != nil
		})
		conformanceAccept(t, f, "contenders")
		conformanceTerminal(t, f, "contenders", agents.WorkCompleted)
		f.input.Seal()
		conformanceWait(t, f.ctx, f.pattern.Done())
		conformanceLedger(t, f, 2)
		if len(f.backend.Calls()) != 1 {
			t.Fatal("accepted financial denial invoked backend")
		}
		eligibility, e = f.pattern.Core().SpendingEligibility(agents.CollaborationEligibilityRequest{Participant: turn.call.Participant})
		if e == nil && eligibility.Spending.Run.ReservedUSD != 0 {
			t.Fatal("financial reservation survived physical settlement", eligibility)
		}
	})
}
