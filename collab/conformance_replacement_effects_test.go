package collab_test

import (
	"context"
	"encoding/json"
	"errors"
	agents "github.com/dkropachev/universal-ai-sdk"
	"testing"
	"time"
)

func conformanceReplacementAgent(t *testing.T, f *conformanceFixture, alias string, ops []agents.CollaborationOperation) *agents.Agent {
	t.Helper()
	bridge, err := agents.NewCollaborationBridge(ops...)
	if err != nil {
		t.Fatal(err)
	}
	tools := []agents.Tool{bridge.Tool()}
	if f.factory.Prebound {
		tools, err = f.pattern.Tools(alias, ops...)
		if err != nil {
			t.Fatal(err)
		}
	}
	team, err := agents.New(agents.Options{Backend: f.backend, Agents: map[string]agents.AgentConfig{"candidate": {Provider: agents.Codex, Tools: tools}}})
	if err != nil {
		t.Fatal(err)
	}
	f.teams = append(f.teams, team)
	candidate, err := team.Start(f.ctx, "candidate")
	if err != nil {
		t.Fatal(err)
	}
	f.owners = append(f.owners, candidate)
	if !f.factory.Prebound {
		if err = f.pattern.Bind(bridge, alias, candidate); err != nil {
			t.Fatal(err)
		}
	}
	return candidate
}
func conformanceReplacementCommit(t *testing.T, f *conformanceFixture, alias, key string) {
	t.Helper()
	core := f.pattern.Core()
	req, err := core.ReplacementView(alias)
	if err != nil {
		t.Fatal(err)
	}
	req.ID = key
	req.Profile = "chosen"
	req.Reason = "host approved exact old obligations"
	if _, err = core.RequestReplacement(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	q := conformanceReceive(t, f.ctx, core.CoordinatorRequests())
	d := conformanceDecision(q, "approve-"+key, "replace")
	f.decisions <- d
	if out := conformanceDecisionResult(t, f, d.ID); !out.Applied {
		t.Fatal(out)
	}
}
func conformanceReplacementPeerClaims(t *testing.T, factory conformanceFactory) {
	for _, claimed := range []bool{false, true} {
		t.Run(map[bool]string{false: "unclaimed", true: "claimed"}[claimed], func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
			})
			core := f.pattern.Core()
			candidate := conformanceReplacementAgent(t, f, "b", factory.Operations())
			if err := core.EnableReplacements(agents.ReplacementOptions{Factory: func(context.Context, agents.ReplacementPreparation) (*agents.Agent, error) { return candidate, nil }, Validate: func(context.Context, agents.ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			work := conformanceBaseWork(factory, "peer-claim", "a")
			if factory.Pair == nil {
				work = conformanceWork("peer-claim", "a", "b")
			}
			conformanceAdmit(t, f, work)
			turns := conformanceTurns(t, f, "peer-claim", "a", "b")
			if _, err := conformancePropose(t, f, turns["a"], "route", "old physical recipient"); err != nil {
				t.Fatal(err)
			}
			q := conformanceReceive(t, f.ctx, core.CoordinatorRequests())
			d := conformanceDecision(q, "route-approved", "accept")
			f.decisions <- d
			if result := conformanceDecisionResult(t, f, d.ID); !result.Applied {
				t.Fatal(result)
			}
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				return len(s.Peers.Routes) > 0 && len(s.Peers.Routes[0].Deliveries) > 0 && s.Peers.Routes[0].Deliveries[0].State == "waiting"
			})
			if claimed {
				value, err := conformanceInvoke(t, f, turns["b"], "peer", map[string]any{"action": "receive"})
				if err != nil || len(value.(agents.PeerToolResult).Deliveries) != 1 {
					t.Fatal(value, err)
				}
			}
			old := core.Snapshot().Peers.Routes[0].Deliveries[0]
			conformanceReplacementCommit(t, f, "b", "recipient")
			now := core.Snapshot().Peers.Routes[0].Deliveries[0]
			if now.ID != old.ID || now.AgentID != old.AgentID || now.AssignmentID != old.AssignmentID || now.Epoch != old.Epoch || now.Content != old.Content || now.AgentID == candidate.Status().AgentID {
				t.Fatal(old, now)
			}
			if claimed {
				if now.State != "delivered" || now.TaskID != old.TaskID {
					t.Fatal(now)
				}
			} else if now.State != "invalidated" || now.TaskID != "" {
				t.Fatal(now)
			}
			if _, err := conformanceInvoke(t, f, turns["b"], "peer", map[string]any{"action": "receive"}); err == nil {
				t.Fatal("stale recipient claimed successor inbox")
			}
			conformanceNative(t, f, turns["a"])
			conformanceNative(t, f, turns["b"])
			f.input.Control <- agents.CollaborationControl{CancelWorkID: "peer-claim"}
			conformanceTerminal(t, f, "peer-claim", agents.WorkCancelled)
			conformanceLedger(t, f, 2)
			if len(candidate.Results()) != 0 || len(f.backend.Calls()) != 2 {
				t.Fatal("H1 replayed claimed/unclaimed peer route")
			}
		})
	}
}

func conformanceReplacementScopedEffects(t *testing.T, factory conformanceFactory) {
	var f *conformanceFixture
	entered := make(chan struct{})
	done := make(chan error, 1)
	var waitEffect func()
	op, err := agents.ScopedCollaborationOperation(agents.CollaborationOperation{Name: "write", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ agents.CollaborationInvocation, _ json.RawMessage) (any, error) {
		go func() {
			_, e := agents.RunCollaborationEffect(ctx, "original-external-key", func(context.Context) (string, error) {
				close(entered)
				waitEffect()
				return "uncertain", errors.New("uncertain actual effect reply")
			})
			done <- e
		}()
		select {
		case <-entered:
			return "started", nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}, agents.HostAccessScope{Resource: "document:one", Action: "write"})
	if err != nil {
		t.Fatal(err)
	}
	originalOps := factory.Operations
	factory.Operations = func() []agents.CollaborationOperation { return append(originalOps(), op) }
	f = conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
		s.Common.Coordinator.ValidateGrants = func(context.Context, agents.CoordinatorRequest, agents.CoordinatorDecision) error { return nil }
	})
	gate := conformanceBarrier(f)
	waitEffect = func() { _ = gate.Arrive(f.ctx) }
	core := f.pattern.Core()
	candidate := conformanceReplacementAgent(t, f, "a", factory.Operations())
	if err = core.EnableReplacements(agents.ReplacementOptions{Factory: func(context.Context, agents.ReplacementPreparation) (*agents.Agent, error) { return candidate, nil }, Validate: func(context.Context, agents.ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "effect", "a"))
	turns := conformanceTurns(t, f, "effect", conformanceAliases(factory, "a")...)
	if other, ok := turns["b"]; ok {
		conformanceNative(t, f, other)
		conformanceNativeSettled(t, f, "effect", "b")
	}
	if _, err = conformanceInvoke(t, f, turns["a"], "coordinate", map[string]any{"action": "state", "key": "scope", "effects": agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"request": "write"}}}}}); err != nil {
		t.Fatal(err)
	}
	q := conformanceReceive(t, f.ctx, core.CoordinatorRequests())
	d := conformanceDecision(q, "scope-approved", "update")
	d.Effects = agents.CoordinatorEffects{Access: []agents.HostAccessRequest{{Participant: "a", Operation: "write", Resource: "document:one", Actions: []string{"write"}, ExpiresAt: f.clock.Now().Add(time.Second)}}}
	f.decisions <- d
	if result := conformanceDecisionResult(t, f, d.ID); !result.Applied {
		t.Fatal(result)
	}
	if _, err = conformanceInvoke(t, f, turns["a"], "write", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if err = gate.Wait(f.ctx); err != nil {
		t.Fatal(err)
	}
	conformanceReplacementCommit(t, f, "a", "effect-owner")
	if len(core.Snapshot().WorkOwnership.Effects) != 1 || core.Snapshot().WorkOwnership.Effects[0].Settled {
		t.Fatal(core.Snapshot().WorkOwnership)
	}
	conformanceNative(t, f, turns["a"])
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		return conformanceFind(s, "effect").History[0].Outcome != nil
	})
	snapshot := core.Snapshot()
	fence := snapshot.WorkOwnership.Fences[0]
	work := conformanceFind(snapshot, "effect")
	tx := agents.WorkTransaction{ID: "effect-disposition", Revision: snapshot.WorkOwnership.Revision, Reconciliations: []agents.WorkReconciliation{{WorkID: "effect", FenceID: fence.ID, Revision: work.Revision, FenceRevision: fence.Revision, Outcome: "abandoned", Reason: "host abandons continuation while external result remains unresolved"}}}
	if result, e := core.ApplyWorkTransaction(f.ctx, tx); e != nil || !result.Applied {
		t.Fatal(result, e)
	}
	if core.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
		t.Fatal("host reconciliation falsely settled actual effect")
	}
	gate.Release()
	conformanceReceive(t, f.ctx, done)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return s.WorkOwnership.Fences[0].PhysicalSettled })
	conformanceNoTurn(t, f)
	conformanceLedger(t, f, conformanceInitialCount(factory))
	if len(candidate.Results()) != 0 || len(core.Snapshot().WorkOwnership.Effects) != 1 {
		t.Fatal("effect replayed or changed monetary owner")
	}
}
