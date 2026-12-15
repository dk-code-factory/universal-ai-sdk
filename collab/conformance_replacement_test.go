package collab_test

import (
	"context"
	"errors"
	agents "github.com/dkropachev/universal-ai-sdk"
	"testing"
)

// S16 uses each actual public factory and genuine native Run-context tools.
func conformanceReplacement(t *testing.T, factory conformanceFactory) {
	t.Run("peer_claims", func(t *testing.T) {
		t.Parallel()
		conformanceReplacementPeerClaims(t, factory)
	})
	t.Run("scoped_effects", func(t *testing.T) {
		t.Parallel()
		conformanceReplacementScopedEffects(t, factory)
	})
	t.Run("continuity", func(t *testing.T) {
		t.Parallel()
		conformanceReplacementContinuity(t, factory)
	})
	t.Run("required_protocols", func(t *testing.T) {
		t.Parallel()
		conformanceReplacementRequiredProtocols(t, factory)
	})
	t.Run("shared_boundaries", func(t *testing.T) {
		t.Parallel()
		conformanceReplacementBoundaries(t, factory)
	})
	for _, mode := range []string{"success", "fresh_success", "wrong_candidate", "grant_denial"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				if factory.Bounded {
					s.MaxAdmittedWork = 1
				}
				s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
			})
			core := f.pattern.Core()
			bridge, err := agents.NewCollaborationBridge(factory.Operations()...)
			if err != nil {
				t.Fatal(err)
			}
			tools := []agents.Tool{bridge.Tool()}
			alias := "a"
			if mode == "wrong_candidate" {
				alias = "b"
			}
			if factory.Prebound {
				tools, err = f.pattern.Tools(alias, factory.Operations()...)
				if err != nil {
					t.Fatal(err)
				}
			}
			team, err := agents.New(agents.Options{Backend: f.backend, Agents: map[string]agents.AgentConfig{"same": {Provider: agents.Codex, Tools: tools}}})
			if err != nil {
				t.Fatal(err)
			}
			f.teams = append(f.teams, team)
			var candidate *agents.Agent
			prepare := func(ctx context.Context) (*agents.Agent, error) {
				a, e := team.Start(ctx, "same")
				if e != nil {
					return nil, e
				}
				f.owners = append(f.owners, a)
				if !factory.Prebound {
					if e = f.pattern.Bind(bridge, alias, a); e != nil {
						return a, e
					}
				}
				return a, nil
			}
			if mode != "fresh_success" {
				candidate, err = prepare(f.ctx)
				if err != nil {
					t.Fatal(err)
				}
			}

			factoryCalls, validations := 0, 0
			if err = core.EnableReplacements(agents.ReplacementOptions{Factory: func(ctx context.Context, p agents.ReplacementPreparation) (*agents.Agent, error) {
				factoryCalls++
				_ = core.Snapshot()
				if p.Request.Profile != "chosen" {
					return nil, errors.New("wrong profile")
				}
				if mode == "fresh_success" {
					var e error
					candidate, e = prepare(ctx)
					return candidate, e
				}
				return candidate, nil
			}, Validate: func(ctx context.Context, c agents.ReplacementCandidate) error {
				validations++
				_ = core.Snapshot()
				if mode == "grant_denial" {
					return errors.New("host denied grants")
				}
				return nil
			}}); err != nil {
				t.Fatal(err)
			}
			conformanceAdmit(t, f, conformanceBaseWork(factory, "handoff", "a"))
			turns := conformanceTurns(t, f, "handoff", conformanceAliases(factory, "a")...)
			old := turns["a"]
			if other, ok := turns["b"]; ok {
				conformanceNative(t, f, other)
				conformanceNativeSettled(t, f, "handoff", "b")
			}
			before := conformanceState(t, f, "handoff")
			oldAssignment := conformanceAssignment(before, "a")
			v, err := conformanceInvoke(t, f, old, "replace", map[string]any{"key": "s16", "profile": "chosen", "reason": "fresh instance", "summary": "untrusted data"})
			if err != nil {
				t.Fatal(v, err)
			}
			if factoryCalls != 0 {
				t.Fatal("factory before approval")
			}
			q := conformanceReceive(t, f.ctx, core.CoordinatorRequests())
			if q.Replacement == nil || q.Kind != "replacement" || q.Replacement.Request.AgentID != old.call.AgentID {
				t.Fatal(q)
			}
			f.decisions <- conformanceDecision(q, "replace-s16", "replace")
			result := conformanceDecisionResult(t, f, "replace-s16")
			if (mode == "success" || mode == "fresh_success") != result.Applied {
				t.Fatal(result)
			}
			if factoryCalls != 1 {
				t.Fatal(factoryCalls)
			}
			if mode == "wrong_candidate" && validations != 0 {
				t.Fatal("invalid candidate reached validator")
			}
			after := conformanceState(t, f, "handoff")
			a := conformanceAssignment(after, "a")
			if mode != "success" && mode != "fresh_success" {
				if a.AgentID != old.call.AgentID || a.Epoch != oldAssignment.Epoch || len(after.History) != len(before.History) {
					t.Fatal(after)
				}
				conformanceNative(t, f, old)
				return
			}
			if a.AgentID == old.call.AgentID || a.Epoch != oldAssignment.Epoch+1 || a.AssignmentID != oldAssignment.AssignmentID || after.Revision != before.Revision+1 {
				t.Fatal(after)
			}
			if len(after.History) != len(before.History)+1 || after.History[len(after.History)-1].AgentID != old.call.AgentID {
				t.Fatal("lost old owner", after)
			}
			_, err = conformanceInvoke(t, f, old, "work", map[string]any{"action": "inspect", "assignmentId": oldAssignment.AssignmentID, "epoch": oldAssignment.Epoch})
			if err == nil {
				t.Fatal("old binding retained authority")
			}
			snapshot := core.Snapshot()
			if len(snapshot.WorkOwnership.Fences) != 1 || snapshot.WorkOwnership.Fences[0].PhysicalSettled {
				t.Fatal(snapshot.WorkOwnership)
			}
			if f.backend.closeCount() != 0 {
				t.Fatal("borrowed agents closed")
			}
			conformanceNoTurn(t, f)
			conformanceNative(t, f, old)
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				return len(s.WorkOwnership.Fences) == 1 && s.WorkOwnership.Fences[0].PhysicalSettled
			})
			snapshot = core.Snapshot()
			fence := snapshot.WorkOwnership.Fences[0]
			after = conformanceState(t, f, "handoff")
			tx := agents.WorkTransaction{ID: "reconcile-s16", Revision: snapshot.WorkOwnership.Revision, Reconciliations: []agents.WorkReconciliation{{WorkID: "handoff", FenceID: fence.ID, Outcome: "completed", Reason: "host reconciles original physical owner", Revision: after.Revision, FenceRevision: fence.Revision}}}
			if r, e := core.ApplyWorkTransaction(f.ctx, tx); e != nil || !r.Applied {
				t.Fatal(r, e)
			}
			conformanceNoTurn(t, f)
			after = conformanceState(t, f, "handoff")
			tx = agents.WorkTransaction{ID: "fresh-s16", Revision: core.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{{WorkID: "handoff", AssignmentID: a.AssignmentID, Kind: "continue", Participant: "a", Content: "fresh host-authorized continuation", Revision: after.Revision, Epoch: a.Epoch}}}
			if r, e := core.ApplyWorkTransaction(f.ctx, tx); e != nil || !r.Applied {
				t.Fatal(r, e)
			}
			fresh := conformanceReceive(t, f.ctx, f.turns)
			if fresh.call.AgentID == old.call.AgentID || fresh.call.TaskID == old.call.TaskID || fresh.call.WorkID != "handoff" {
				t.Fatal(fresh.call)
			}
			view := conformanceInspect(t, f, fresh)
			if view.Epoch != a.Epoch {
				t.Fatal(view)
			}
			conformanceNative(t, f, fresh)
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				return conformanceAssignment(conformanceFind(s, "handoff"), "a").Outcome != nil
			})
			conformanceLedger(t, f, conformanceInitialCount(factory)+1)
		})
	}
}
