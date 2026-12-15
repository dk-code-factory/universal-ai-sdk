package collab_test

import (
	"context"
	"encoding/json"
	"errors"
	agents "github.com/dkropachev/universal-ai-sdk"
	"testing"
	"time"
)

func conformanceReplacementContinuity(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"partial_unknown", "same_domain", "separate_domain", "count_continuity", "original_deadline", "physical_ping", "retired_status_policy"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			var f *conformanceFixture
			entered, release := make(chan struct{}, 1), make(chan struct{})
			f = conformanceNew(t, factory, func(s *conformanceSettings, o *agents.Options) {
				s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
				if mode == "count_continuity" {
					s.Common.Limits.MaxNativeAttempts = conformanceInitialCount(factory)
				}
				if mode == "physical_ping" {
					s.Common.WorkLiveness = &agents.WorkLivenessOptions{Clock: s.Common.Limits.Clock, InactivityInterval: time.Second, ResponseTimeout: time.Second, HandlerTimeout: time.Second, MaxPings: 1}
				}
				if mode == "retired_status_policy" {
					s.Common.AssignedWork.StatusPolicy = func(ctx context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
						if r.Proposal.Key == "held" {
							entered <- struct{}{}
							select {
							case <-release:
							case <-f.ctx.Done():
								return agents.WorkStatusDecision{}, f.ctx.Err()
							}
							return agents.WorkStatusDecision{Revision: w.Revision, Status: agents.WorkCompleted}, nil
						}
						return agents.WorkStatusDecision{Revision: w.Revision}, nil
					}
				}
				if mode == "same_domain" {
					limit := agents.SpendingLimit{LimitUSD: 2, ReservationUSD: 1, Valuation: agents.ReportedValuation, UnknownCost: agents.ReserveUnknownCost}
					o.SpendingLimits = &agents.SpendingLimits{Run: &limit}
				}
			})
			defer close(release)
			core := f.pattern.Core()
			var candidate *agents.Agent
			var candidateTeam *agents.Orchestrator
			var err error
			if mode == "same_domain" {
				candidateTeam = f.teams[0]
				name := "same"
				if factory.Prebound {
					name = "a"
				}
				candidate, err = candidateTeam.Start(f.ctx, name)
				if err != nil {
					t.Fatal(err)
				}
				f.owners = append(f.owners, candidate)
				if !factory.Prebound {
					if err = f.pattern.Bind(f.bridge, "a", candidate); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				bridge, e := agents.NewCollaborationBridge(factory.Operations()...)
				if e != nil {
					t.Fatal(e)
				}
				tools := []agents.Tool{bridge.Tool()}
				if factory.Prebound {
					tools, err = f.pattern.Tools("a", factory.Operations()...)
					if err != nil {
						t.Fatal(err)
					}
				}
				candidateTeam, err = agents.New(agents.Options{Backend: f.backend, Agents: map[string]agents.AgentConfig{"same": {Provider: agents.Codex, Tools: tools}}})
				if err != nil {
					t.Fatal(err)
				}
				f.teams = append(f.teams, candidateTeam)
				candidate, err = candidateTeam.Start(f.ctx, "same")
				if err != nil {
					t.Fatal(err)
				}
				f.owners = append(f.owners, candidate)
				if !factory.Prebound {
					if err = f.pattern.Bind(bridge, "a", candidate); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err = core.EnableReplacements(agents.ReplacementOptions{Factory: func(context.Context, agents.ReplacementPreparation) (*agents.Agent, error) { return candidate, nil }, Validate: func(context.Context, agents.ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			work := conformanceBaseWork(factory, "continuity", "a")
			if mode == "original_deadline" {
				work.Limits.Timeout = 5 * time.Second
			}
			conformanceAdmit(t, f, work)
			turns := conformanceTurns(t, f, "continuity", conformanceAliases(factory, "a")...)
			old := turns["a"]
			finishKnown := func(turn conformanceTurn) {
				conformanceFinish(t, f, turn, agents.Response{Text: "actual cost", Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.25)}}, nil)
			}
			if other, ok := turns["b"]; ok {
				finishKnown(other)
				conformanceNativeSettled(t, f, "continuity", "b")
			}
			if mode == "physical_ping" {
				finishKnown(old)
				conformanceNativeSettled(t, f, "continuity", "a")
				if err = f.clock.Advance(time.Second); err != nil {
					t.Fatal(err)
				}
				pings := conformanceTurns(t, f, "continuity", conformanceAliases(factory, "a")...)
				old = pings["a"]
				if other, ok := pings["b"]; ok {
					finishKnown(other)
				}
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					for _, r := range s.WorkLiveness {
						if r.Participant == "b" && r.PhysicalOutstanding {
							return false
						}
					}
					return true
				})
			}
			if mode == "retired_status_policy" {
				conformanceReport(t, f, old, "held", "completion")
				conformanceReceive(t, f.ctx, entered)
			}
			before := conformanceState(t, f, "continuity")
			if mode == "original_deadline" {
				if err = f.clock.Advance(4 * time.Second); err != nil {
					t.Fatal(err)
				}
			}
			request, err := core.ReplacementView("a")
			if err != nil {
				t.Fatal(err)
			}
			request.ID = "continuity"
			request.Profile = "chosen"
			request.Reason = "original owners stay authoritative"
			if _, err = core.RequestReplacement(context.Background(), request); err != nil {
				t.Fatal(err)
			}
			q := conformanceReceive(t, f.ctx, core.CoordinatorRequests())
			d := conformanceDecision(q, "continuity-approval", "replace")
			f.decisions <- d
			if result := conformanceDecisionResult(t, f, d.ID); !result.Applied {
				t.Fatal(result)
			}
			if mode == "physical_ping" {
				snapshot := core.Snapshot()
				oldPings, newUnarmed := 0, false
				for _, r := range snapshot.WorkLiveness {
					if r.Participant == "a" {
						if r.AgentID == old.call.AgentID {
							oldPings += r.PingsIssued
							if !r.PhysicalOutstanding || !r.Retired {
								t.Fatal(r)
							}
						} else {
							newUnarmed = !r.Armed && r.PingsIssued == 0
						}
					}
				}
				if oldPings != 1 || !newUnarmed || snapshot.WorkOwnership.Fences[0].PhysicalSettled {
					t.Fatal(snapshot.WorkLiveness)
				}
			}
			if mode == "partial_unknown" {
				conformanceFinish(t, f, old, agents.Response{Text: "incurred partial", Structured: json.RawMessage(`{"partial":true}`)}, errors.New("partial native failure"))
			} else {
				finishKnown(old)
			}
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				return conformanceFind(s, "continuity").History[0].Outcome != nil
			})
			if mode == "retired_status_policy" {
				if core.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
					t.Fatal("native terminal falsely settled old policy")
				}
				release <- struct{}{}
			}
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return s.WorkOwnership.Fences[0].PhysicalSettled })
			after := conformanceState(t, f, "continuity")
			if after.Deadline != before.Deadline || after.Status != agents.WorkPending {
				t.Fatal("replacement reset deadline/status", after)
			}
			if mode == "partial_unknown" {
				historical := after.History[0].Outcome.Result
				if historical.TaskID != old.call.TaskID || historical.AgentID != old.call.AgentID || historical.Cost.ReportedUSD != nil || historical.Text != "incurred partial" {
					t.Fatal(historical)
				}
				sum := f.teams[0].Ledger().SummaryFor(agents.SpendingFilter{AgentID: old.call.AgentID, Correlation: agents.Correlation{WorkID: "continuity"}})
				if sum.Tasks != 1 || sum.ReportedUSD != nil || sum.UnknownReportedTasks != 1 {
					t.Fatal(sum)
				}
			}
			if mode == "original_deadline" {
				if err = f.clock.Advance(time.Second); err != nil {
					t.Fatal(err)
				}
				out := conformanceTerminal(t, f, "continuity", agents.WorkCancelled)
				if out.Work.Deadline != before.Deadline || len(candidate.Results()) != 0 {
					t.Fatal(out)
				}
				return
			}
			snapshot := core.Snapshot()
			fence := snapshot.WorkOwnership.Fences[0]
			reconciliation := agents.WorkTransaction{ID: "reconcile", Revision: snapshot.WorkOwnership.Revision, Reconciliations: []agents.WorkReconciliation{{WorkID: "continuity", FenceID: fence.ID, Revision: after.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "exact host disposition"}}}
			if r, e := core.ApplyWorkTransaction(f.ctx, reconciliation); e != nil || !r.Applied {
				t.Fatal(r, e)
			}
			after = conformanceState(t, f, "continuity")
			a := conformanceAssignment(after, "a")
			continuation := agents.WorkTransaction{ID: "fresh", Revision: core.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{{WorkID: "continuity", AssignmentID: a.AssignmentID, Revision: after.Revision, Epoch: a.Epoch, Participant: "a", Kind: "continue", Content: "fresh explicit continuation"}}}
			if r, e := core.ApplyWorkTransaction(f.ctx, continuation); e != nil || !r.Applied {
				t.Fatal(r, e)
			}
			if mode == "count_continuity" {
				out := conformanceTerminal(t, f, "continuity", agents.WorkCancelled)
				if !errors.Is(out.Work.Err, agents.ErrCollaborationLimit) || len(candidate.Results()) != 0 {
					t.Fatal(out)
				}
				return
			}
			fresh := conformanceReceive(t, f.ctx, f.turns)
			if fresh.call.AgentID != candidate.Status().AgentID || fresh.call.TaskID == old.call.TaskID {
				t.Fatal(fresh.call)
			}
			finishKnown(fresh)
			conformanceNativeSettled(t, f, "continuity", "a")
			if mode == "same_domain" || mode == "separate_domain" {
				freshRows := candidateTeam.Ledger().Entries()
				found := false
				for _, r := range freshRows {
					if r.TaskID == fresh.call.TaskID {
						found = true
						if r.AgentID != candidate.Status().AgentID || r.RunID != candidateTeam.RunID() {
							t.Fatal(r)
						}
					}
				}
				if !found {
					t.Fatal("missing actual successor ledger row")
				}
				if (candidateTeam.RunID() == f.teams[0].RunID()) != (mode == "same_domain") {
					t.Fatal("financial domain changed")
				}
				beforeQuery := len(freshRows)
				if _, err = core.SpendingEligibility(agents.CollaborationEligibilityRequest{Participant: "a", WorkID: "continuity"}); err != nil {
					t.Fatal(err)
				}
				if len(candidateTeam.Ledger().Entries()) != beforeQuery {
					t.Fatal("advisory query wrote money")
				}
			}
			expected := conformanceInitialCount(factory) + 1
			if mode == "physical_ping" {
				expected += conformanceInitialCount(factory)
			}
			conformanceLedger(t, f, expected)
		})
	}
}
