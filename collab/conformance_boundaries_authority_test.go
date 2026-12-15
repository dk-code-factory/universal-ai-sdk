package collab_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

func conformanceBoundaryAuthority(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"denied", "grant", "membership", "assignment", "cancel", "committed_retry"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			var f *conformanceFixture
			var gate *collabfixture.Barrier
			denied := errors.New("private authorization refused")
			f = conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				s.Common.Coordinator.ValidateGrants = func(_ context.Context, r agents.CoordinatorRequest, d agents.CoordinatorDecision) error {
					_ = f.pattern.Snapshot()
					for _, a := range f.owners {
						_ = a.Status()
						_ = a.Results()
					}
					if r.Proposal.AgentID == "" || len(d.Effects.Metadata) != 1 || len(d.Effects.Grants) != 1 {
						return errors.New("incomplete copied transaction")
					}
					if e := gate.Arrive(f.ctx); e != nil {
						return e
					}
					if mode == "denied" {
						return denied
					}
					return nil
				}
				if mode == "assignment" {
					s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
				}
			})
			gate = conformanceBarrier(f)
			conformanceAdmit(t, f, conformanceBaseWork(factory, "atomic", "a"))
			turns := conformanceTurns(t, f, "atomic", conformanceAliases(factory, "a")...)
			source := turns["a"]
			if b, ok := turns["b"]; ok {
				conformanceNative(t, f, b)
				conformanceNativeSettled(t, f, "atomic", "b")
			}
			operations := []string{}
			for _, o := range factory.Operations() {
				operations = append(operations, o.Name)
			}
			effects := agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"atomic": "private committed evidence"}}}, Grants: []agents.CoordinatorGrant{{Participant: "a", Operations: operations}}}
			r := conformanceBoundaryState(t, f, source, "authorization", effects)
			d := conformanceDecision(r, "atomic-decision", "update")
			d.Revision = f.pattern.Snapshot().Coordinator.Revision
			d.Effects = effects
			f.decisions <- d
			if e := gate.Wait(f.ctx); e != nil {
				t.Fatal(e)
			}
			switch mode {
			case "grant":
				if e := f.pattern.Core().SetToolGrants("b", "work"); e != nil {
					t.Fatal(e)
				}
			case "membership":
				closed := make(chan error, 1)
				go func() { closed <- f.members["b"].Close() }()
				if e := conformanceReceive(t, f.ctx, closed); e != nil {
					t.Fatal(e)
				}
			case "assignment":
				w := conformanceState(t, f, "atomic")
				var a agents.WorkAssignmentSnapshot
				for _, v := range w.Assignments {
					if v.Participant == "a" {
						a = v
					}
				}
				result, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "retire-source", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{{WorkID: "atomic", AssignmentID: a.AssignmentID, Revision: w.Revision, Epoch: a.Epoch, Kind: "reassign", Participant: "a", Content: "explicit successor, no replay"}}})
				if e != nil || !result.Applied {
					t.Fatal(result, e)
				}
			case "cancel":
				f.input.Control <- agents.CollaborationControl{CancelWorkID: "atomic"}
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					return conformanceFind(s, "atomic").Status == agents.WorkCancelled
				})
			}
			gate.Release()
			result := conformanceDecisionResult(t, f, d.ID)
			if mode == "committed_retry" {
				if !result.Applied || result.Err != nil {
					t.Fatal(result)
				}
				snapshot := f.pattern.Snapshot()
				f.decisions <- d
				retry := conformanceDecisionResult(t, f, d.ID)
				if !reflect.DeepEqual(result, retry) || !reflect.DeepEqual(snapshot.Coordinator.Metadata, f.pattern.Snapshot().Coordinator.Metadata) || len(f.pattern.Snapshot().Coordinator.Decisions) != 1 {
					t.Fatal("retry repeated transaction", result, retry)
				}
				changed := d
				changed.Effects = agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"atomic": "changed"}}}}
				f.decisions <- changed
				conflict := conformanceDecisionResult(t, f, d.ID)
				if conflict.Applied || !errors.Is(conflict.Err, agents.ErrPeerConflict) {
					t.Fatal(conflict)
				}
				conformanceNative(t, f, source)
				conformanceNativeSettled(t, f, "atomic", "a")
				conformanceAccept(t, f, "atomic")
				conformanceTerminal(t, f, "atomic", agents.WorkCompleted)
				f.input.Seal()
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceLedger(t, f, conformanceInitialCount(factory))
			} else {
				if result.Applied || result.Err == nil || len(f.pattern.Snapshot().Coordinator.Metadata) != 0 {
					t.Fatal("invalid whole decision partially committed", result, f.pattern.Snapshot())
				}
				if mode == "denied" {
					conformanceError(t, result.Err, agents.ErrParticipantPolicy)
					if !errors.Is(f.pattern.Snapshot().Coordinator.Decisions[0].Err, denied) || strings.Contains(result.Err.Error(), denied.Error()) {
						t.Fatal("private host denial was lost or projected", result)
					}
				}
				conformanceBoundaryCancel(t, f, "atomic", conformanceInitialCount(factory))
			}
		})
	}
}

func conformanceBoundaryVisibility(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"uses", "expiry", "policy"} {
		t.Run("self_update_"+mode, func(t *testing.T) {
			t.Parallel()

			policy := agents.ParticipantOptions{MetadataVisibility: map[string]agents.ParticipantVisibility{"status": {Self: true}}, SelfUpdates: map[string]agents.RestrictedSelfUpdatePolicy{"a": {Keys: []string{"status"}, AllowDelete: true, MaxValueBytes: 16, MaxUses: 2, MaxLifetime: time.Second}}}
			f, turns := conformanceBoundaryStart(t, factory, "self", func(s *conformanceSettings, _ *agents.Options) { s.Common.Participants = &policy })
			source := turns["a"]
			patch := agents.CoordinatorEffects{Patches: []agents.ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "working"}}}}
			call := func(key, permit string, revision agents.CoordinatorRevision, effects agents.CoordinatorEffects) (any, error) {
				return conformanceInvoke(t, f, source, "participant", map[string]any{"action": "self_update", "key": key, "permit": permit, "revision": revision, "effects": effects})
			}
			_, e := call("forged", "made-up", f.pattern.Snapshot().Coordinator.Revision, patch)
			conformanceError(t, e, agents.ErrParticipantPolicy)
			auth := agents.CoordinatorEffects{SelfUpdates: []agents.SelfUpdateAuthorization{{Participant: "a", Keys: []string{"status"}, AllowDelete: true, MaxUses: 2, ExpiresAt: f.clock.Now().Add(time.Second)}}}
			r := conformanceBoundaryParticipant(t, f, source, "delegate", auth)
			if result := conformanceBoundaryUpdate(t, f, r, "delegate", auth); !result.Applied || result.Err != nil {
				t.Fatal(result)
			}
			discover := func(turn conformanceTurn) agents.ParticipantView {
				out, e := conformanceInvoke(t, f, turn, "participant", map[string]any{"action": "discover"})
				if e != nil {
					t.Fatal(e)
				}
				return out.(agents.ParticipantView)
			}
			own := discover(source)
			if len(own.SelfUpdates) != 1 || own.SelfUpdates[0].AgentID != source.call.AgentID || own.SelfUpdates[0].WorkID != "self" {
				t.Fatal(own)
			}
			permit := own.SelfUpdates[0]
			switch mode {
			case "expiry":
				if e := f.clock.Advance(2 * time.Second); e != nil {
					t.Fatal(e)
				}
			case "policy":
				if e := f.pattern.Core().SetParticipantPolicy(policy); e != nil {
					t.Fatal(e)
				}
			case "uses":
				oversized := agents.CoordinatorEffects{Patches: []agents.ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "this value exceeds sixteen bytes"}}}}
				_, e := call("oversize", permit.ID, f.pattern.Snapshot().Coordinator.Revision, oversized)
				conformanceError(t, e, agents.ErrParticipantPolicy)
				mixed := agents.CoordinatorEffects{Patches: []agents.ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "working", "admin": "true"}}}}
				_, e = call("mixed", permit.ID, f.pattern.Snapshot().Coordinator.Revision, mixed)
				conformanceError(t, e, agents.ErrParticipantPolicy)
				if len(f.pattern.Snapshot().Coordinator.Metadata) != 0 {
					t.Fatal("mixed update partially committed")
				}
				revision := f.pattern.Snapshot().Coordinator.Revision
				first, e := call("first", permit.ID, revision, patch)
				if e != nil {
					t.Fatal(e)
				}
				retry, e := call("first", permit.ID, revision, patch)
				if e != nil || !reflect.DeepEqual(first, retry) {
					t.Fatal(first, retry, e)
				}
				_, e = call("first", "changed-permit", revision, patch)
				conformanceError(t, e, agents.ErrPeerConflict)
				other := agents.CoordinatorEffects{Patches: []agents.ParticipantPatch{{Participant: "b", Set: map[string]string{"status": "forged"}}}}
				_, e = call("other", permit.ID, f.pattern.Snapshot().Coordinator.Revision, other)
				conformanceError(t, e, agents.ErrParticipantPolicy)
				own = discover(source)
				if own.SelfUpdates[0].Remaining != 1 {
					t.Fatal("retry consumed capability", own)
				}
				coordinator, e := f.pattern.Core().CoordinatorView()
				if e != nil {
					t.Fatal(e)
				}
				raw, _ := json.Marshal(coordinator)
				if strings.Contains(string(raw), "working") {
					t.Fatal("self-only metadata leaked", coordinator)
				}
				deletion := agents.CoordinatorEffects{Patches: []agents.ParticipantPatch{{Participant: "a", Delete: []string{"status"}}}}
				if _, e := call("delete", permit.ID, f.pattern.Snapshot().Coordinator.Revision, deletion); e != nil {
					t.Fatal(e)
				}
			}
			_, e = call("unavailable", permit.ID, f.pattern.Snapshot().Coordinator.Revision, patch)
			conformanceError(t, e, agents.ErrParticipantPolicy)
			conformanceBoundaryComplete(t, f, "self", turns, conformanceInitialCount(factory))
		})
	}
	for _, mode := range []string{"metadata_only", "valid", "replacement", "wrong_resource", "expiry", "grant"} {
		t.Run("host_access_"+mode, func(t *testing.T) {
			t.Parallel()

			var f *conformanceFixture
			var gate *collabfixture.Barrier
			var effects atomic.Int32
			operation, e := agents.ScopedCollaborationOperation(agents.CollaborationOperation{Name: "vault", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ agents.CollaborationInvocation, _ json.RawMessage) (any, error) {
				if e := gate.Arrive(f.ctx); e != nil {
					return nil, e
				}
				if e := agents.CheckCollaborationAccess(ctx); e != nil {
					return nil, e
				}
				effects.Add(1)
				return "read", nil
			}}, agents.HostAccessScope{Resource: "document:one", Action: "read"})
			if e != nil {
				t.Fatal(e)
			}
			selected := factory
			original := factory.Operations
			selected.Operations = func() []agents.CollaborationOperation { return append(original(), operation) }
			f = conformanceNew(t, selected, func(s *conformanceSettings, _ *agents.Options) {
				s.Common.Coordinator.ValidateGrants = func(context.Context, agents.CoordinatorRequest, agents.CoordinatorDecision) error { return nil }
				s.Common.Participants = &agents.ParticipantOptions{}
			})
			gate = conformanceBarrier(f)
			conformanceAdmit(t, f, conformanceBaseWork(factory, "scope", "a"))
			turns := conformanceTurns(t, f, "scope", conformanceAliases(factory, "a")...)
			source := turns["a"]
			_, e = conformanceInvoke(t, f, source, "vault", map[string]any{})
			conformanceError(t, e, agents.ErrHostAccess)
			request := agents.HostAccessRequest{Participant: "a", Operation: "vault", Resource: "document:one", Actions: []string{"read"}, ExpiresAt: f.clock.Now().Add(time.Second)}
			if mode == "replacement" {
				request.Operation = "uninstalled"
			}
			if mode == "wrong_resource" {
				request.Resource = "document:two"
			}
			change := agents.CoordinatorEffects{Access: []agents.HostAccessRequest{request}, Patches: []agents.ParticipantPatch{{Participant: "a", Set: map[string]string{"grant": "read:document:one"}}}}
			if mode == "metadata_only" {
				change.Access = nil
			}
			r := conformanceBoundaryParticipant(t, f, source, "grant", change)
			result := conformanceBoundaryUpdate(t, f, r, "grant", change)
			if mode == "metadata_only" {
				if !result.Applied || result.Err != nil || len(f.pattern.Snapshot().ParticipantPolicy.Grants) != 0 || len(f.pattern.Snapshot().Coordinator.Metadata) != 1 {
					t.Fatal("grant-shaped data changed authority", result)
				}
				_, e := conformanceInvoke(t, f, source, "vault", map[string]any{})
				conformanceError(t, e, agents.ErrHostAccess)
				if effects.Load() != 0 {
					t.Fatal("metadata authorized side effect")
				}
				conformanceBoundaryComplete(t, f, "scope", turns, conformanceInitialCount(factory))
				return
			}
			if mode == "replacement" || mode == "wrong_resource" {
				if result.Applied || result.Err == nil || len(f.pattern.Snapshot().ParticipantPolicy.Grants) != 0 || len(f.pattern.Snapshot().Coordinator.Metadata) != 0 {
					t.Fatal("invalid scope partially committed", result)
				}
				if mode == "replacement" {
					conformanceError(t, result.Err, agents.ErrReplacementRequired)
				}
			} else {
				if !result.Applied || result.Err != nil {
					t.Fatal(result)
				}
				own, e := conformanceInvoke(t, f, source, "participant", map[string]any{"action": "discover"})
				if e != nil {
					t.Fatal(e)
				}
				grants := own.(agents.ParticipantView).Grants
				if len(grants) != 1 || grants[0].AgentID != source.call.AgentID || grants[0].WorkID != "scope" || grants[0].Operation != "vault" || grants[0].Resource != "document:one" {
					t.Fatal(grants)
				}
				reply := make(chan conformanceReply, 1)
				source.commands <- conformanceCommand{operation: "vault", input: map[string]any{}, reply: reply}
				if e := gate.Wait(f.ctx); e != nil {
					t.Fatal(e)
				}
				if mode == "expiry" {
					if e := f.clock.Advance(2 * time.Second); e != nil {
						t.Fatal(e)
					}
				}
				// Keep the actual fixed catalog while revoking only vault.
				if mode == "grant" {
					operations := []string{}
					for _, operation := range factory.Operations() {
						operations = append(operations, operation.Name)
					}
					if e := f.pattern.Core().SetToolGrants("a", operations...); e != nil {
						t.Fatal(e)
					}
				}
				gate.Release()
				out := conformanceReceive(t, f.ctx, reply)
				if mode == "valid" {
					if out.err != nil || out.value != "read" || effects.Load() != 1 {
						t.Fatal("typed scope did not authorize real operation", out, effects.Load())
					}
					if e := f.pattern.Core().RevokeHostAccess(grants[0].ID); e != nil {
						t.Fatal(e)
					}
					_, e := conformanceInvoke(t, f, source, "vault", map[string]any{})
					conformanceError(t, e, agents.ErrHostAccess)
				} else if out.err == nil || effects.Load() != 0 {
					t.Fatal("late side effect bypassed current scope", out, effects.Load())
				}
			}
			conformanceBoundaryComplete(t, f, "scope", turns, conformanceInitialCount(factory))
		})
	}
}
