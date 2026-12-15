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
)

// Each scenario constructs the selected public pattern; the owner assertions are
// made against its real core, ports and actual Run-context backend.
func conformanceReplacementBoundaries(t *testing.T, factory conformanceFactory) {
	modes := []string{"reject", "malformed", "stale_revision", "unapproved_expiry", "nil_candidate", "factory_error", "candidate_error", "factory_cancel_late", "factory_expire_late", "validator_cancel_late", "validator_expire_late", "validator_denied", "stale_groups", "stale_grants", "stale_work_policy", "stale_coordinator_policy", "cancel_work", "close_decisions", "close_factory_late", "candidate_close", "material_bounds", "exact_retry", "all_live_overlap"}
	for _, mode := range modes {
		t.Run("boundaries_"+mode, func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
			})
			core := f.pattern.Core()
			bridge, err := agents.NewCollaborationBridge(factory.Operations()...)
			if err != nil {
				t.Fatal(err)
			}
			tools := []agents.Tool{bridge.Tool()}
			if factory.Prebound {
				tools, err = f.pattern.Tools("a", factory.Operations()...)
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
			if !factory.Prebound {
				if err = f.pattern.Bind(bridge, "a", candidate); err != nil {
					t.Fatal(err)
				}
			}
			gate := conformanceBarrier(f)
			var calls, validations atomic.Int32
			holdFactory := strings.HasPrefix(mode, "factory_") && (strings.HasSuffix(mode, "late")) || mode == "close_factory_late"
			holdValidator := strings.HasPrefix(mode, "stale_") && mode != "stale_revision" || strings.HasPrefix(mode, "validator_") && mode != "validator_denied" || mode == "cancel_work" || mode == "close_decisions" || mode == "candidate_close"
			options := agents.ReplacementOptions{Timeout: time.Second, Factory: func(ctx context.Context, p agents.ReplacementPreparation) (*agents.Agent, error) {
				calls.Add(1)
				_ = core.Snapshot()
				_ = candidate.Status()
				_ = candidate.Results()
				if holdFactory {
					if e := gate.Arrive(f.ctx); e != nil {
						return candidate, e
					}
				}
				switch mode {
				case "nil_candidate":
					return nil, nil
				case "factory_error":
					return nil, errors.New("factory refused")
				case "candidate_error":
					return candidate, errors.New("caller retains prepared candidate")
				}
				return candidate, nil
			}, Validate: func(ctx context.Context, c agents.ReplacementCandidate) error {
				validations.Add(1)
				_ = core.Snapshot()
				_ = c.Agent.Status()
				_ = c.Agent.Results()
				if holdValidator {
					if e := gate.Arrive(f.ctx); e != nil {
						return e
					}
				}
				if mode == "validator_denied" {
					return errors.New("actual grants denied")
				}
				return nil
			}}
			if err = core.EnableReplacements(options); err != nil {
				t.Fatal(err)
			}
			conformanceAdmit(t, f, conformanceBaseWork(factory, "original", "a"))
			turns := conformanceTurns(t, f, "original", conformanceAliases(factory, "a")...)
			if b, ok := turns["b"]; ok {
				conformanceNative(t, f, b)
				conformanceNativeSettled(t, f, "original", "b")
			}
			if mode == "all_live_overlap" {
				for _, id := range []string{"overlap2", "overlap3"} {
					conformanceAdmit(t, f, conformanceBaseWork(factory, id, "a"))
				}
			}
			if mode == "all_live_overlap" {
				if factory.Pair != nil || factory.Pipeline {
					for _, id := range []string{"overlap2", "overlap3"} {
						other := conformanceReceive(t, f.ctx, f.turns)
						if other.call.Participant != "b" || other.call.WorkID != id {
							t.Fatal(other.call)
						}
						conformanceNative(t, f, other)
						conformanceNativeSettled(t, f, id, "b")
					}
				}
			}
			before := core.Snapshot()
			req, err := core.ReplacementView("a")
			if err != nil {
				t.Fatal(err)
			}
			req.ID = "boundary"
			req.Profile = "chosen"
			req.Reason = "explicit host request"
			req.Material.Summary = "untrusted evidence"
			if mode == "material_bounds" {
				invalid := req
				invalid.Material.Summary = strings.Repeat("x", 65<<10)
				if _, err = core.RequestReplacement(context.Background(), invalid); !errors.Is(err, agents.ErrReplacement) {
					t.Fatal(err)
				}
				if calls.Load() != 0 || len(core.ReplacementSnapshot()) != 0 {
					t.Fatal("invalid material reached factory")
				}
				return
			}
			caller, cancel := context.WithCancel(context.Background())
			defer cancel()
			record, err := core.RequestReplacement(caller, req)
			if err != nil {
				t.Fatal(err)
			}
			q := conformanceReceive(t, f.ctx, core.CoordinatorRequests())
			if calls.Load() != 0 {
				t.Fatal("factory before host approval")
			}
			if mode == "exact_retry" {
				retry, e := core.RequestReplacement(caller, req)
				if e != nil || !reflect.DeepEqual(record, retry) {
					t.Fatal(record, retry, e)
				}
				changed := req
				changed.Material.Summary = "changed"
				if _, e = core.RequestReplacement(caller, changed); !errors.Is(e, agents.ErrPeerConflict) {
					t.Fatal(e)
				}
			}
			d := conformanceDecision(q, "boundary-approval", "replace")
			switch mode {
			case "reject":
				d.Kind = "reject"
			case "malformed":
				d.WorkID = "unapproved-extra-work"
			case "stale_revision":
				d.Revision.State++
			case "unapproved_expiry":
				if err = f.clock.Advance(time.Second); err != nil {
					t.Fatal(err)
				}
				conformanceReplacementRow(t, f, "boundary", func(r agents.ReplacementRecord) bool { return r.State == "expired" })
			}
			f.decisions <- d
			if holdFactory || holdValidator {
				if err = gate.Wait(f.ctx); err != nil {
					t.Fatal(err)
				}
				switch mode {
				case "factory_cancel_late", "validator_cancel_late":
					cancel()
				case "factory_expire_late", "validator_expire_late":
					if err = f.clock.Advance(time.Second); err != nil {
						t.Fatal(err)
					}
				case "stale_groups":
					err = core.SetPeerGroup("changed", "b")
				case "stale_grants":
					err = core.SetToolGrants("b", "work")
				case "stale_work_policy":
					err = core.InvalidateWorkOwnershipPolicy()
				case "stale_coordinator_policy":
					err = core.InvalidateCoordinatorPolicy()
				case "cancel_work":
					f.input.Control <- agents.CollaborationControl{CancelWorkID: "original"}
					conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
						return conformanceFind(s, "original").Status == agents.WorkCancelled
					})
				case "close_decisions":
					close(f.decisions)
				case "close_factory_late":
					if err = f.pattern.Stop(); err != nil {
						t.Fatal(err)
					}
				case "candidate_close":
					err = candidate.Close()
				}
				if err != nil {
					t.Fatal(err)
				}
				if mode == "close_decisions" || mode == "close_factory_late" || strings.Contains(mode, "cancel_late") || strings.Contains(mode, "expire_late") {
					conformanceReplacementRow(t, f, "boundary", func(r agents.ReplacementRecord) bool { return r.State == "cancelled" || r.State == "expired" })
					select {
					case <-f.pattern.Done():
						t.Fatal("Done abandoned actual callback")
					default:
					}
				}
				gate.Release()
			}
			result := conformanceDecisionResult(t, f, d.ID)
			success := mode == "exact_retry" || mode == "all_live_overlap"
			if result.Applied != (success || mode == "reject") {
				t.Fatal(mode, result)
			}
			if mode == "reject" || mode == "malformed" || mode == "stale_revision" || mode == "unapproved_expiry" {
				if calls.Load() != 0 {
					t.Fatal("invalid approval invoked factory")
				}
				return
			}
			row := conformanceReplacementRow(t, f, "boundary", func(r agents.ReplacementRecord) bool { return r.FactoryReturned })
			if calls.Load() != 1 {
				t.Fatal(calls.Load())
			}
			if mode == "nil_candidate" || mode == "factory_error" || mode == "candidate_error" {
				if validations.Load() != 0 {
					t.Fatal("invalid factory return reached validator")
				}
			}
			if mode == "candidate_error" || strings.HasSuffix(mode, "late") {
				actual, _ := core.ReplacementAgent("boundary")
				if actual != candidate {
					t.Fatal("late/error candidate lost")
				}
			}
			if !success {
				for _, p := range core.Snapshot().Participants {
					if p.Participant == "a" && p.AgentID != turns["a"].call.AgentID {
						t.Fatal("failed transfer changed current owner", row)
					}
				}
			} else {
				snapshot := core.Snapshot()
				for _, oldWork := range before.AssignedWork {
					old := conformanceAssignment(oldWork, "a")
					now := conformanceAssignment(conformanceFind(snapshot, oldWork.WorkID), "a")
					if now.AgentID != candidate.Status().AgentID || now.AssignmentID != old.AssignmentID || now.Epoch != old.Epoch+1 || now.TaskID != "" {
						t.Fatal("all-live transfer lost exact ownership", oldWork, now)
					}
				}
				if len(snapshot.WorkOwnership.Fences) != len(before.AssignedWork) {
					t.Fatal(snapshot.WorkOwnership)
				}
				for _, call := range f.backend.Calls() {
					if call.AgentID == candidate.Status().AgentID {
						t.Fatal("replacement replayed native work")
					}
				}
			}
			if mode != "candidate_close" && f.backend.closeCount() != 0 {
				t.Fatal("SDK closed borrowed candidate/source")
			}
		})
	}
}

func conformanceReplacementRow(t *testing.T, f *conformanceFixture, id string, match func(agents.ReplacementRecord) bool) agents.ReplacementRecord {
	t.Helper()
	var found agents.ReplacementRecord
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		for _, r := range s.Replacements {
			if r.Preparation.Request.ID == id && match(r) {
				found = r
				return true
			}
		}
		return false
	})
	return found
}

func conformanceReplacementRequiredProtocols(t *testing.T, factory conformanceFactory) {
	for _, live := range []bool{false, true} {
		for _, mode := range []string{"missing_peer", "counterfeit_peer", "wrong_schema", "denied_grant", "approved_extra"} {
			name := mode + "_idle"
			if live {
				name = mode + "_live"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
					s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
				})
				core := f.pattern.Core()
				ops := factory.Operations()
				var catalog []agents.CollaborationOperation
				for _, op := range ops {
					if op.Name == "peer" {
						switch mode {
						case "missing_peer":
							continue
						case "counterfeit_peer":
							op.Execute = func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
								return "counterfeit", nil
							}
						case "wrong_schema":
							op.InputSchema = map[string]any{"type": "object", "additionalProperties": true}
						}
					}
					catalog = append(catalog, op)
				}
				if mode == "approved_extra" {
					catalog = append(catalog, agents.CollaborationOperation{Name: "extra", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
						return "extra", nil
					}})
				}
				bridge, err := agents.NewCollaborationBridge(catalog...)
				if err != nil {
					t.Fatal(err)
				}
				tools := []agents.Tool{bridge.Tool()}
				if factory.Prebound {
					tools, err = f.pattern.Tools("a", catalog...)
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
				if !factory.Prebound {
					if err = f.pattern.Bind(bridge, "a", candidate); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "denied_grant" {
					// Prepare real reduced grants through the public idle lease API, then restore
					// the source before admission. Both generic and prebound definitions survive.
					if err = f.pattern.Detach("a"); err != nil {
						t.Fatal(err)
					}
					if err = f.pattern.Attach("a", candidate); err != nil {
						t.Fatal(err)
					}
					var granted []string
					for _, op := range catalog {
						if op.Name != "peer" {
							granted = append(granted, op.Name)
						}
					}
					if err = core.SetToolGrants("a", granted...); err != nil {
						t.Fatal(err)
					}
					if err = f.pattern.Detach("a"); err != nil {
						t.Fatal(err)
					}
					if err = f.pattern.Attach("a", f.members["a"]); err != nil {
						t.Fatal(err)
					}
				}
				var validations atomic.Int32
				if err = core.EnableReplacements(agents.ReplacementOptions{Factory: func(context.Context, agents.ReplacementPreparation) (*agents.Agent, error) { return candidate, nil }, Validate: func(context.Context, agents.ReplacementCandidate) error { validations.Add(1); return nil }}); err != nil {
					t.Fatal(err)
				}
				if live {
					conformanceAdmit(t, f, conformanceBaseWork(factory, "required", "a"))
					turns := conformanceTurns(t, f, "required", conformanceAliases(factory, "a")...)
					if other, ok := turns["b"]; ok {
						conformanceNative(t, f, other)
						conformanceNativeSettled(t, f, "required", "b")
					}
				}
				req, err := core.ReplacementView("a")
				if err != nil {
					t.Fatal(err)
				}
				req.ID = "required"
				req.Profile = "candidate"
				req.Reason = "required protocol contract"
				if _, err = core.RequestReplacement(context.Background(), req); err != nil {
					t.Fatal(err)
				}
				q := conformanceReceive(t, f.ctx, core.CoordinatorRequests())
				d := conformanceDecision(q, "required-approval", "replace")
				f.decisions <- d
				result := conformanceDecisionResult(t, f, d.ID)
				if mode == "approved_extra" {
					if !result.Applied || validations.Load() != 1 || !core.Snapshot().Room.Ready {
						t.Fatal(result, validations.Load(), core.Snapshot().Room)
					}
				} else {
					if result.Applied || validations.Load() != 0 || core.Snapshot().Participants[0].AgentID != f.members["a"].Status().AgentID {
						t.Fatal(result, validations.Load())
					}
				}
			})
		}
	}
}
