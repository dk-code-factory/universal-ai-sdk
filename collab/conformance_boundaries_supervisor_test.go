package collab_test

import (
	"encoding/json"
	"errors"
	"testing"

	agents "github.com/dkropachev/universal-ai-sdk"
)

func conformanceBoundarySupervisorStart(t *testing.T, factory conformanceFactory, options agents.SupervisorOptions) (*conformanceFixture, map[string]conformanceTurn, conformanceTurn) {
	t.Helper()
	f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.Supervisor = true
		s.Common.Coordinator.Decisions = nil
	})
	if e := f.pattern.Core().AttachSupervisor("coordinator", f.supervisor, options); e != nil {
		t.Fatal(e)
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "supervised", "a"))
	turns := conformanceTurns(t, f, "supervised", conformanceAliases(factory, "a")...)
	if b, ok := turns["b"]; ok {
		conformanceNative(t, f, b)
		conformanceNativeSettled(t, f, "supervised", "b")
	}
	conformanceBoundarySupervisorPropose(t, f, turns["a"], "first")
	return f, turns, conformanceReceive(t, f.ctx, f.turns)
}
func conformanceBoundarySupervisorPropose(t *testing.T, f *conformanceFixture, source conformanceTurn, key string) {
	t.Helper()
	_, e := conformanceInvoke(t, f, source, "coordinate", map[string]any{"action": "state", "key": key, "effects": agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"request": key}}}}})
	if e != nil {
		t.Fatal(e)
	}
}
func conformanceBoundarySupervisorResponse(turn conformanceTurn) agents.SupervisorResponse {
	r := turn.supervisor.Request
	return agents.SupervisorResponse{Version: 1, RequestID: r.ID, RootID: r.RootID, ParentID: r.ParentID, ProposalID: r.Proposal.ProposalID, WorkID: r.Proposal.WorkID, Attempt: r.Attempt, Deadline: r.Deadline, RootDeadline: r.RootDeadline, Revision: r.Revision, Decision: agents.SupervisorDecision{ID: "decision-" + r.ID, Kind: "reject"}}
}
func conformanceBoundarySupervisorFinish(t *testing.T, f *conformanceFixture, turn conformanceTurn, response agents.SupervisorResponse, err error) {
	t.Helper()
	data, e := json.Marshal(response)
	if e != nil {
		t.Fatal(e)
	}
	conformanceFinish(t, f, turn, agents.Response{Text: "actual partial", Structured: data, Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.125)}}, err)
}
func conformanceBoundarySupervisor(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"malformed", "text", "envelope", "semantic", "failed_valid", "failed_invalid", "cancel", "external_close", "root_cap", "response_cap"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			options := agents.SupervisorOptions{}
			if mode == "root_cap" {
				options.MaxTurnsPerRoot = 1
			}
			if mode == "response_cap" {
				options.MaxResponseBytes = 1
			}
			f, turns, first := conformanceBoundarySupervisorStart(t, factory, options)
			if first.call.Participant != "coordinator" || first.call.AgentID == turns["a"].call.AgentID {
				t.Fatal("role attribution", first.call)
			}
			_, leaseError := f.supervisor.Message(f.ctx, "unrelated caller submission")
			conformanceError(t, leaseError, agents.ErrAgentLeased)
			response := conformanceBoundarySupervisorResponse(first)
			failure := errors.New("actual native partial failure")
			accepted := conformanceInitialCount(factory) + 1
			switch mode {
			case "cancel":
				f.input.Control <- agents.CollaborationControl{CancelWorkID: "supervised"}
			case "external_close":
				closed := make(chan error, 1)
				go func() { closed <- f.supervisor.Close() }()
				if e := conformanceReceive(t, f.ctx, closed); e != nil {
					t.Fatal(e)
				}
			case "failed_valid":
				conformanceBoundarySupervisorFinish(t, f, first, response, failure)
			case "failed_invalid":
				conformanceFinish(t, f, first, agents.Response{Text: "actual partial", Structured: json.RawMessage(`{"bad"`), Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.125)}}, failure)
			default:
				data, _ := json.Marshal(response)
				switch mode {
				case "malformed", "root_cap":
					data = []byte(`{"bad"`)
				case "text":
					data = nil
				case "envelope":
					response.RequestID = "other"
					data, _ = json.Marshal(response)
				case "semantic":
					response.Decision.Kind = "completed"
					data, _ = json.Marshal(response)
				}
				conformanceFinish(t, f, first, agents.Response{Text: "actual partial", Structured: data, Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.125)}}, nil)
				if mode != "root_cap" {
					repair := conformanceReceive(t, f.ctx, f.turns)
					accepted++
					if repair.call.AgentID != first.call.AgentID || repair.call.TaskID == first.call.TaskID || repair.supervisor.Repair != 1 || repair.supervisor.Request.ID != first.supervisor.Request.ID || repair.supervisor.Request.RootDeadline != first.supervisor.Request.RootDeadline || repair.supervisor.Request.Revision != first.supervisor.Request.Revision || len(f.pattern.Snapshot().Coordinator.Decisions) != 0 {
						t.Fatal("repair changed original authority", repair)
					}
					conformanceBoundarySupervisorFinish(t, f, repair, conformanceBoundarySupervisorResponse(repair), nil)
				}
			}
			out := conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults())
			successful := mode == "malformed" || mode == "text" || mode == "envelope" || mode == "semantic"
			if successful {
				if out.Err != nil || out.Decision == nil || !out.Decision.Applied || out.Decision.Err != nil || len(out.Turns) != 2 {
					t.Fatal(out)
				}
			} else {
				if out.Err == nil || out.Decision != nil || len(f.pattern.Snapshot().Coordinator.Decisions) != 0 {
					t.Fatal("invalid/native-failed output gained authority", out)
				}
				if mode == "failed_valid" || mode == "failed_invalid" {
					if !errors.Is(out.Err, failure) || len(out.Turns) != 1 || out.Turns[0].Outcome.Result.Text != "actual partial" {
						t.Fatal("lost real partial", out)
					}
				}
			}
			if mode == "cancel" || mode == "external_close" {
				if len(out.Turns) != 1 || out.Turns[0].Outcome.Result.Text != "incurred partial" {
					t.Fatal("cancel lost actual partial", out)
				}
			}
			conformanceNoTurn(t, f)
			if mode == "cancel" || mode == "external_close" {
				conformanceTerminal(t, f, "supervised", agents.WorkCancelled)
				f.input.Seal()
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceLedger(t, f, accepted)
			} else {
				conformanceNative(t, f, turns["a"])
				conformanceNativeSettled(t, f, "supervised", conformanceAliases(factory, "a")...)
				conformanceAccept(t, f, "supervised")
				conformanceTerminal(t, f, "supervised", agents.WorkCompleted)
				f.input.Seal()
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceLedger(t, f, accepted)
			}
			rows := 0
			for _, row := range f.teams[0].Ledger().Entries() {
				if row.Participant == "coordinator" {
					rows++
					if row.AgentID != first.call.AgentID || row.WorkID != "supervised" {
						t.Fatal(row)
					}
					if mode != "cancel" && mode != "external_close" && (row.ReportedUSD == nil || *row.ReportedUSD != .125) {
						t.Fatal("partial supervisor charge", row)
					}
				}
			}
			if mode == "cancel" || mode == "external_close" {
				summary := f.teams[0].Ledger().SummaryFor(agents.SpendingFilter{RunID: f.teams[0].RunID(), AgentID: first.call.AgentID})
				if summary.Tasks != 1 || summary.ReportedUSD != nil || summary.EstimatedUSD != nil || summary.UnknownReportedTasks != 1 {
					t.Fatal("unknown canceled finance became zero", summary)
				}
			}
			if rows != accepted-conformanceInitialCount(factory) {
				t.Fatal("supervisor charged per actual task", rows)
			}
		})
	}
}

func conformanceBoundarySupervisorBounds(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"prompt", "pending", "requests", "turns", "output"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			options := agents.SupervisorOptions{}
			switch mode {
			case "prompt":
				options.MaxPromptBytes = 1
			case "pending":
				options.MaxPending = 1
			case "requests":
				options.MaxRequests = 1
			case "turns":
				options.MaxTurns = 1
			case "output":
				options.ResultCapacity = 1
			}
			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				s.Supervisor = true
				s.Common.Coordinator.Decisions = nil
			})
			if e := f.pattern.Core().AttachSupervisor("coordinator", f.supervisor, options); e != nil {
				t.Fatal(e)
			}
			conformanceAdmit(t, f, conformanceBaseWork(factory, "supervised", "a"))
			turns := conformanceTurns(t, f, "supervised", conformanceAliases(factory, "a")...)
			if b, ok := turns["b"]; ok {
				conformanceNative(t, f, b)
				conformanceNativeSettled(t, f, "supervised", "b")
			}
			conformanceBoundarySupervisorPropose(t, f, turns["a"], "first")
			if mode == "prompt" {
				out := conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults())
				if !errors.Is(out.Err, agents.ErrCollaborationOverflow) || len(out.Turns) != 0 || out.Decision != nil {
					t.Fatal(out)
				}
				conformanceBoundaryCancel(t, f, "supervised", conformanceInitialCount(factory))
				return
			}
			first := conformanceReceive(t, f.ctx, f.turns)
			if mode != "pending" {
				conformanceBoundarySupervisorFinish(t, f, first, conformanceBoundarySupervisorResponse(first), nil)
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					return len(s.Supervisor.Records) == 1 && s.Supervisor.Records[0].State == "decided"
				})
				if mode != "output" {
					out := conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults())
					if out.Err != nil {
						t.Fatal(out)
					}
				}
			}
			_, e := conformanceInvoke(t, f, turns["a"], "coordinate", map[string]any{"action": "state", "key": "second", "effects": agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"request": "second"}}}}})
			if mode == "pending" || mode == "requests" {
				conformanceError(t, e, agents.ErrCollaborationOverflow)
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceError(t, f.pattern.Err(), agents.ErrCollaborationOverflow)
				conformanceLedger(t, f, conformanceInitialCount(factory)+1)
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			if mode == "turns" {
				out := conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults())
				if !errors.Is(out.Err, agents.ErrWorkLimit) || len(out.Turns) != 0 || out.Decision != nil {
					t.Fatal(out)
				}
				conformanceBoundaryCancel(t, f, "supervised", conformanceInitialCount(factory)+1)
				return
			}
			second := conformanceReceive(t, f.ctx, f.turns)
			conformanceBoundarySupervisorFinish(t, f, second, conformanceBoundarySupervisorResponse(second), nil)
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceError(t, f.pattern.Err(), agents.ErrCollaborationOverflow)
			if len(f.pattern.Snapshot().Supervisor.Records) != 2 {
				t.Fatal("overflow lost recoverable supervisor result")
			}
			conformanceLedger(t, f, conformanceInitialCount(factory)+2)
		})
	}
}
