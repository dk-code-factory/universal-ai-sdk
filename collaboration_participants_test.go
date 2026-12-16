package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type participantFixture struct {
	*coordinatorFixture
	clock *coordinatorFakeClock
}

func newParticipantFixture(t *testing.T, prebound bool, policy ParticipantOptions, adjust func(*CoordinatorOptions), operations ...CollaborationOperation) *participantFixture {
	t.Helper()
	return newParticipantFixtureBackend(t, prebound, policy, adjust, nil, operations...)
}
func newParticipantFixtureBackend(t *testing.T, prebound bool, policy ParticipantOptions, adjust func(*CoordinatorOptions), backend func(chan<- collaborationToolSession) Backend, operations ...CollaborationOperation) *participantFixture {
	return newParticipantJournalFixture(t, prebound, policy, adjust, backend, nil, operations...)
}
func newParticipantJournalFixture(t *testing.T, prebound bool, policy ParticipantOptions, adjust func(*CoordinatorOptions), backend func(chan<- collaborationToolSession) Backend, journal *CheckpointJournalOptions, operations ...CollaborationOperation) *participantFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	c := &coordinatorFixture{peerFixture: &peerFixture{work: make(chan Work, 16), control: make(chan CollaborationControl, 16), sessions: make(chan collaborationToolSession, 32), cancel: cancel}, decisions: make(chan CoordinatorDecision, 64)}
	clock := newCoordinatorClock()
	co := CoordinatorOptions{Decisions: c.decisions, Clock: clock, Timeout: 5 * time.Second, ResultCapacity: 256, RequestCapacity: 128}
	if adjust != nil {
		adjust(&co)
	}
	f := &participantFixture{coordinatorFixture: c, clock: clock}
	var err error
	f.h, err = newCollaboration(ctx, collaborationOptions{Journal: journal, CollaborationOptions: CollaborationOptions{Work: f.work, Control: f.control, EventCapacity: 2048, OutcomeCapacity: 64, WorkTimeout: 12 * time.Second, Peers: &PeerOptions{Timeout: 10 * time.Second, ReceiptCapacity: 256}, Coordinator: &co, Participants: &policy}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			_ = f.h.Close()
			if f.team != nil {
				_ = f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("participant cleanup timed out")
		}
		runtime.KeepAlive(f.agents)
	})
	catalog := append([]CollaborationOperation{CollaborationPeerOperation(), CollaborationCoordinatorOperation(), CollaborationParticipantOperation()}, operations...)
	f.bridge = mustBridge(t, catalog...)
	configs := map[string]AgentConfig{}
	for _, alias := range []string{"a", "b", "c"} {
		tools := []Tool{f.bridge.Tool()}
		if prebound {
			tools, err = f.h.Tools(alias, catalog...)
			if err != nil {
				t.Fatal(err)
			}
		}
		configs[alias] = AgentConfig{Provider: Codex, Tools: tools}
	}
	if backend == nil {
		backend = toolSessionBackend
	}
	f.team, err = New(Options{Backend: backend(f.sessions), Concurrency: 3, Agents: configs, Prices: testPrices()})
	if err != nil {
		t.Fatal(err)
	}
	for _, alias := range []string{"a", "b", "c"} {
		a, err := f.team.Start(ctx, alias)
		if err != nil {
			t.Fatal(err)
		}
		f.agents = append(f.agents, a)
		if !prebound {
			if err = f.bridge.Bind(f.h, alias, a); err != nil {
				t.Fatal(err)
			}
		}
		if err = f.h.Attach(alias, a); err != nil {
			t.Fatal(err)
		}
	}
	return f
}
func participantExecute(s collaborationToolSession, input any) (any, error) {
	raw, _ := json.Marshal(input)
	for _, tool := range s.request.Agent.Tools {
		if tool.Name == "collaboration" {
			raw, _ = json.Marshal(map[string]any{"operation": "participant", "input": input})
			return tool.Execute(s.ctx, raw)
		}
		if tool.Name == "collaboration_participant" {
			return tool.Execute(s.ctx, raw)
		}
	}
	return nil, errors.New("participant operation missing")
}
func participantDiscover(t *testing.T, s collaborationToolSession) ParticipantView {
	t.Helper()
	out, err := participantExecute(s, map[string]any{"action": "discover"})
	if err != nil {
		t.Fatal(err)
	}
	return out.(ParticipantView)
}
func participantPropose(t *testing.T, f *participantFixture, s collaborationToolSession, key string, e CoordinatorEffects) CoordinatorRequest {
	t.Helper()
	_, err := participantExecute(s, map[string]any{"action": "propose", "key": key, "revision": f.h.Snapshot().Coordinator.Revision, "effects": e})
	if err != nil {
		t.Fatal(err)
	}
	view := collabReceive(t, f.h.CoordinatorRequests())
	for _, r := range f.h.Snapshot().Coordinator.Records {
		if r.Request.ID == view.ID {
			return r.Request
		}
	}
	t.Fatal("missing original request")
	return CoordinatorRequest{}
}
func participantApply(t *testing.T, f *participantFixture, r CoordinatorRequest, id string) CoordinatorResult {
	t.Helper()
	d := coordinatorDecisionFor(r, id, "update")
	d.Effects = r.Effects
	f.decisions <- d
	return coordinatorResultFor(t, f.h, id)
}
func participantMetadata(v []CoordinatorMetadata, alias, key string) string {
	for _, m := range v {
		if m.Participant == alias {
			return m.Values[key]
		}
	}
	return ""
}
func assertNoParticipantText(t *testing.T, v any, hidden ...string) {
	t.Helper()
	raw, _ := json.Marshal(v)
	for _, s := range hidden {
		if strings.Contains(string(raw), s) {
			t.Fatalf("hidden %q in %s", s, raw)
		}
	}
}
func scopedTestOperation(t *testing.T, execute func(context.Context, CollaborationInvocation, json.RawMessage) (any, error)) CollaborationOperation {
	t.Helper()
	op, err := ScopedCollaborationOperation(CollaborationOperation{Name: "read", Description: "Read approved host resource", InputSchema: map[string]any{"type": "object", "additionalProperties": false}, Execute: execute}, HostAccessScope{Resource: "document:one", Action: "read"})
	if err != nil {
		t.Fatal(err)
	}
	return op
}
func executeRead(s collaborationToolSession) (any, error) {
	for _, tool := range s.request.Agent.Tools {
		if tool.Name == "collaboration" {
			return tool.Execute(s.ctx, json.RawMessage(`{"operation":"read","input":{}}`))
		}
		if tool.Name == "collaboration_read" {
			return tool.Execute(s.ctx, json.RawMessage(`{}`))
		}
	}
	return nil, ErrUnsupportedFeature
}
func accessEffect(f *participantFixture, target, operation, resource string) CoordinatorEffects {
	return CoordinatorEffects{Access: []HostAccessRequest{{Participant: target, Operation: operation, Resource: resource, Actions: []string{"read"}, ExpiresAt: f.clock.Now().Add(time.Second)}}}
}

func TestParticipantVisibilityAndAtomicConcurrentPatches(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			policy := ParticipantOptions{MetadataVisibility: map[string]ParticipantVisibility{"public": {Participants: true, Coordinator: true}, "mine": {Self: true}, "team": {Groups: []string{"reviewers"}}, "coordinator": {Coordinator: true}}, GroupVisibility: map[string]ParticipantVisibility{"reviewers": {Coordinator: true, Aliases: []string{"b"}}}}
			f := newParticipantFixture(t, prebound, policy, nil)
			a := f.start(t, "work-a", "a")
			b := f.start(t, "work-b", "b")
			effects := CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"public": "visible", "mine": "self-secret", "team": "team-secret", "coordinator": "coordinator-only", "hidden-key": "hidden-value"}}}, Groups: []CoordinatorGroup{{Name: "reviewers", Participants: []string{"b"}}}}
			_, err := participantExecute(a, map[string]any{"action": "propose", "key": "initial", "revision": f.h.Snapshot().Coordinator.Revision, "effects": effects})
			if err != nil {
				t.Fatal(err)
			}
			requestView := collabReceive(t, f.h.CoordinatorRequests())
			assertNoParticipantText(t, requestView, "self-secret", "team-secret", "hidden-key", "hidden-value")
			if !requestView.Redacted {
				t.Fatal("missing redaction marker")
			}
			var r CoordinatorRequest
			for _, record := range f.h.Snapshot().Coordinator.Records {
				if record.Request.ID == requestView.ID {
					r = record.Request
				}
			}
			applied := participantApply(t, f, r, "initial")
			if !applied.Applied {
				t.Fatal(applied.Err)
			}
			assertNoParticipantText(t, applied, "self-secret", "team-secret", "hidden-key", "hidden-value")
			own := participantDiscover(t, a)
			other := participantDiscover(t, b)
			coord, err := f.h.CoordinatorView()
			if err != nil {
				t.Fatal(err)
			}
			if participantMetadata(own.Metadata, "a", "mine") != "self-secret" || participantMetadata(other.Metadata, "a", "team") != "team-secret" || participantMetadata(coord.Metadata, "a", "coordinator") != "coordinator-only" {
				t.Fatal("visibility selectors not honored")
			}
			assertNoParticipantText(t, own, "team-secret", "coordinator-only", "hidden-key", "hidden-value")
			assertNoParticipantText(t, other, "self-secret", "coordinator-only", "hidden-key", "hidden-value")
			if len(own.Groups) != 0 || len(other.Groups) != 1 || len(coord.Groups) != 1 {
				t.Fatal("group visibility", own.Groups, other.Groups, coord.Groups)
			}
			if participantMetadata(f.h.Snapshot().Coordinator.Metadata, "a", "hidden-key") != "hidden-value" {
				t.Fatal("host audit lost hidden metadata")
			}
			other.Metadata[0].Values["team"] = "changed"
			if participantMetadata(participantDiscover(t, b).Metadata, "a", "team") != "team-secret" {
				t.Fatal("view aliases state")
			}
			// Both requests use the same explicit revision; one commit makes the other stale.
			rev := f.h.Snapshot().Coordinator.Revision
			errs := make(chan error, 2)
			for i := 0; i < 2; i++ {
				go func(i int) {
					_, err := participantExecute(a, map[string]any{"action": "propose", "key": fmt.Sprint("concurrent", i), "revision": rev, "effects": CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"public": fmt.Sprint(i)}}}}})
					errs <- err
				}(i)
			}
			joinCtx, joinCancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer joinCancel()
			if err := participantProducerJoin(joinCtx, errs, 2); err != nil {
				f.cancel() // Reach bounded cleanup even if a producer is stuck in SDK code.
				t.Fatal(err)
			}
			v1 := collabReceive(t, f.h.CoordinatorRequests())
			v2 := collabReceive(t, f.h.CoordinatorRequests())
			raw := map[string]CoordinatorRequest{}
			for _, record := range f.h.Snapshot().Coordinator.Records {
				raw[record.Request.ID] = record.Request
			}
			if result := participantApply(t, f, raw[v1.ID], "patch-one"); !result.Applied {
				t.Fatal(result.Err)
			}
			if result := participantApply(t, f, raw[v2.ID], "patch-two"); result.Applied || !errors.Is(result.Err, ErrCoordinatorDecision) {
				t.Fatal("stale patch applied", result)
			}
			// B owns a completed record captured while its group can see A's secret.
			history := participantPropose(t, f, b, "group-history", CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "b", Set: map[string]string{"public": "b-history"}}}})
			if result := participantApply(t, f, history, "group-history"); !result.Applied {
				t.Fatal(result.Err)
			}
			historicalRecord := func(view ParticipantView) CoordinatorRecord {
				t.Helper()
				for _, record := range view.Records {
					if record.Request.ID == history.ID {
						if record.Request.Proposal.Participant != "b" || record.State != "update" {
							t.Fatal("wrong historical record", record)
						}
						return record
					}
				}
				t.Fatal("B's retained history is missing")
				return CoordinatorRecord{}
			}
			visibleHistory := historicalRecord(participantDiscover(t, b))
			if participantMetadata(visibleHistory.Request.Metadata, "a", "team") != "team-secret" {
				t.Fatal("group never exposed secret in B's historical request")
			}
			// Removing current membership reprojects that same retained request.
			group := participantPropose(t, f, a, "remove", CoordinatorEffects{Groups: []CoordinatorGroup{{Name: "reviewers"}}})
			if result := participantApply(t, f, group, "remove"); !result.Applied {
				t.Fatal(result.Err)
			}
			revoked := participantDiscover(t, b)
			redactedHistory := historicalRecord(revoked)
			if participantMetadata(redactedHistory.Request.Metadata, "a", "team") != "" {
				t.Fatal("revoked membership retained historical secret")
			}
			assertNoParticipantText(t, revoked, "team-secret")
			var hostHistory *CoordinatorRecord
			for _, record := range f.h.Snapshot().Coordinator.Records {
				if record.Request.ID == history.ID {
					copy := record
					hostHistory = &copy
				}
			}
			if hostHistory == nil || participantMetadata(hostHistory.Request.Metadata, "a", "team") != "team-secret" {
				t.Fatal("host lost original historical secret")
			}
			policy.MetadataVisibility["public"] = ParticipantVisibility{}
			if err = f.h.SetParticipantPolicy(policy); err != nil {
				t.Fatal(err)
			}
			after := participantDiscover(t, a)
			if participantMetadata(after.Metadata, "a", "public") != "" {
				t.Fatal("revoked visibility retained")
			}
			for _, record := range after.Records {
				if participantMetadata(record.Request.Metadata, "a", "public") != "" {
					t.Fatal("historical visibility retained")
				}
			}
		})
	}
}

func TestParticipantRestrictedSelfUpdateBoundaries(t *testing.T) {
	t.Parallel()

	f := newParticipantFixture(t, false, ParticipantOptions{MetadataVisibility: map[string]ParticipantVisibility{"status": {Self: true}}, SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"a": {Keys: []string{"status"}, AllowDelete: true, MaxValueBytes: 16, MaxUses: 2, MaxLifetime: time.Second}}}, nil)
	a := f.start(t, "self", "a")
	call := func(key, permit string, e CoordinatorEffects) (any, error) {
		return participantExecute(a, map[string]any{"action": "self_update", "key": key, "permit": permit, "revision": f.h.Snapshot().Coordinator.Revision, "effects": e})
	}
	patch := CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "working"}}}}
	if _, err := call("no-permit", "forged", patch); !errors.Is(err, ErrParticipantPolicy) {
		t.Fatal(err)
	}
	auth := participantPropose(t, f, a, "delegate", CoordinatorEffects{SelfUpdates: []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"status"}, AllowDelete: true, MaxUses: 2, ExpiresAt: f.clock.Now().Add(time.Second)}}})
	if result := participantApply(t, f, auth, "delegate"); !result.Applied {
		t.Fatal(result.Err)
	}
	permit := participantDiscover(t, a).SelfUpdates[0]
	for name, extra := range map[string]CoordinatorEffects{
		"dependencies": {Dependencies: []WorkDependency{{Dependent: "other", Prerequisite: "self"}}},
		"ownership":    {Ownership: []WorkOwnershipChange{{WorkID: "self", AssignmentID: "assignment", Kind: "claim", Participant: "a", Content: "fresh", Revision: 1, Epoch: 1}}},
	} {
		extra.Patches = patch.Patches
		if _, err := call(name, permit.ID, extra); !errors.Is(err, ErrParticipantPolicy) {
			t.Fatalf("self-update admitted %s outside its metadata permit: %v", name, err)
		}
	}
	bad := CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "working", "admin": "true"}}}}
	if _, err := call("mixed", permit.ID, bad); !errors.Is(err, ErrParticipantPolicy) {
		t.Fatal("mixed allowed", err)
	}
	if len(f.h.Snapshot().Coordinator.Metadata) != 0 {
		t.Fatal("unauthorized mixed update partially applied")
	}
	first, err := call("first", permit.ID, patch)
	if err != nil {
		t.Fatal(err)
	}
	// Exact retry after revision change retains the receipt and consumes no permit use.
	retry, err := call("first", permit.ID, patch)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first.(PeerToolResult).Receipt, retry.(PeerToolResult).Receipt) || first.(PeerToolResult).Receipt.State != "updated" {
		t.Fatal("self-update retry receipt changed", first, retry)
	}
	if _, err := call("first", "different-permit", patch); !errors.Is(err, ErrPeerConflict) {
		t.Fatal("changed permit retry did not conflict", err)
	}
	view := participantDiscover(t, a)
	if view.SelfUpdates[0].Remaining != 1 || participantMetadata(view.Metadata, "a", "status") != "working" {
		t.Fatal(view)
	}
	if _, err := call("other", permit.ID, CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "b", Set: map[string]string{"status": "forged"}}}}); !errors.Is(err, ErrParticipantPolicy) {
		t.Fatal(err)
	}
	if _, err := call("delete", permit.ID, CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Delete: []string{"status"}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := call("exhausted", permit.ID, patch); !errors.Is(err, ErrParticipantPolicy) {
		t.Fatal(err)
	}
	if participantMetadata(f.h.Snapshot().Coordinator.Metadata, "a", "status") != "" {
		t.Fatal("delete failed")
	}
	// A coordinator cannot delegate a key outside the host envelope.
	tooWide := participantPropose(t, f, a, "wide", CoordinatorEffects{SelfUpdates: []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"admin"}, MaxUses: 1, ExpiresAt: f.clock.Now().Add(time.Second)}}})
	if result := participantApply(t, f, tooWide, "wide"); result.Applied {
		t.Fatal("coordinator widened policy")
	}
}

func TestParticipantScopedHostEnforcementAndRevocation(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int32
			var f *participantFixture
			op := scopedTestOperation(t, func(ctx context.Context, _ CollaborationInvocation, _ json.RawMessage) (any, error) {
				if err := CheckCollaborationAccess(ctx); err != nil {
					return nil, err
				}
				calls.Add(1)
				return "read", nil
			})
			f = newParticipantFixture(t, prebound, ParticipantOptions{}, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
					_ = f.h.Snapshot()
					if _, err := f.h.CoordinatorView(); err != nil {
						return err
					}
					return ctx.Err()
				}
			}, op)
			a := f.start(t, "scope", "a")
			schemaBefore := participantRelevantSchemas(t, a.request.Agent.Tools, prebound)
			if _, err := executeRead(a); !errors.Is(err, ErrHostAccess) || calls.Load() != 0 {
				t.Fatal("ungranted operation executed", err, calls.Load())
			}
			// Host-approved grant-shaped metadata is data, even after it commits.
			forged := map[string]string{"role": "admin", "admin": "true", "grant": "read:document:one", "permission": "*"}
			metadataOnly := participantPropose(t, f, a, "metadata-only", CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: forged}}})
			if result := participantApply(t, f, metadataOnly, "metadata-only"); !result.Applied {
				t.Fatal("metadata-only patch did not commit", result.Err)
			}
			committed := f.h.Snapshot()
			for key, value := range forged {
				if participantMetadata(committed.Coordinator.Metadata, "a", key) != value {
					t.Fatal("grant-shaped metadata missing after approval", key)
				}
			}
			if len(committed.ParticipantPolicy.Grants) != 0 {
				t.Fatal("metadata-only transaction created a typed access grant")
			}
			if _, err := executeRead(a); !errors.Is(err, ErrHostAccess) || calls.Load() != 0 {
				t.Fatal("committed grant metadata authorized scoped operation", err, calls.Load())
			}
			// A separately approved typed grant authorizes the same actual operation.
			r := participantPropose(t, f, a, "scope", accessEffect(f, "a", "read", "document:one"))
			if result := participantApply(t, f, r, "scope"); !result.Applied {
				t.Fatal(result.Err)
			}
			if out, err := executeRead(a); err != nil || out != "read" || calls.Load() != 1 {
				t.Fatal(out, err, calls.Load())
			}
			b := f.start(t, "other-work", "b")
			if _, err := executeRead(b); !errors.Is(err, ErrHostAccess) {
				t.Fatal("scope crossed instance/work", err)
			}
			grant := participantDiscover(t, a).Grants[0]
			if err := f.h.RevokeHostAccess(grant.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := executeRead(a); !errors.Is(err, ErrHostAccess) || calls.Load() != 1 {
				t.Fatal("revoked grant used", err)
			}
			if err := participantSchemaChange(schemaBefore, currentParticipantSchemas(t, f.agents[0], prebound)); err != nil {
				t.Fatal(err)
			}
			if err := f.h.SetParticipantPolicy(ParticipantOptions{MetadataVisibility: map[string]ParticipantVisibility{"status": {Participants: true}}}); err != nil {
				t.Fatal(err)
			}
			finishPeerSession(a)
			collabReceive(t, f.h.Outcomes())
			next := f.start(t, "scope-after-policy", "a")
			if err := participantSchemaChange(schemaBefore, participantRelevantSchemas(t, next.request.Agent.Tools, prebound)); err != nil {
				t.Fatal(err)
			}
			if err := CheckCollaborationAccess(context.Background()); !errors.Is(err, ErrHostAccess) {
				t.Fatal("forged context", err)
			}
		})
	}
}

func TestParticipantGrantDenialExpiryStaleAndReplacement(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"denied", "missing", "expired", "stale", "replacement", "wrong-resource", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			entered := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			op := scopedTestOperation(t, func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return "bad", nil })
			f := newParticipantFixture(t, false, ParticipantOptions{}, func(o *CoordinatorOptions) {
				if mode != "missing" {
					o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
						entered <- struct{}{}
						if mode == "denied" {
							return errors.New("private-host-denial-secret")
						}
						if mode == "expired" || mode == "stale" {
							select {
							case <-release:
							case <-ctx.Done():
								return ctx.Err()
							}
						}
						if mode == "cancel" {
							<-ctx.Done()
							return ctx.Err()
						}
						return nil
					}
				}
			}, op)
			a := f.start(t, "failure", "a")
			e := accessEffect(f, "a", "read", "document:one")
			e.Patches = []ParticipantPatch{{Participant: "a", Set: map[string]string{"admin": "forged-grant-metadata"}}}
			if mode == "replacement" {
				e.Access[0].Operation = "uninstalled"
			}
			if mode == "wrong-resource" {
				e.Access[0].Resource = "document:two"
			}
			r := participantPropose(t, f, a, "request", e)
			d := coordinatorDecisionFor(r, "failure", "update")
			d.Effects = e
			f.decisions <- d
			if mode == "expired" || mode == "stale" || mode == "cancel" {
				collabReceive(t, entered)
				if mode == "expired" {
					f.clock.advance(2*time.Second, false)
				} else if mode == "stale" {
					if err := f.h.InvalidateCoordinatorPolicy(); err != nil {
						t.Fatal(err)
					}
				} else {
					f.control <- CollaborationControl{CancelWorkID: "failure"}
				}
				once.Do(func() { close(release) })
			}
			result := coordinatorResultFor(t, f.h, "failure")
			if result.Applied {
				t.Fatal("invalid scope applied", result)
			}
			assertNoParticipantText(t, result, "private-host-denial-secret", "forged-grant-metadata")
			snap := f.h.Snapshot()
			if len(snap.ParticipantPolicy.Grants) != 0 || len(snap.Coordinator.Metadata) != 0 {
				t.Fatal("failed grant partially committed", snap)
			}
			if mode == "replacement" && !errors.Is(result.Err, ErrReplacementRequired) {
				t.Fatal(result.Err)
			}
			if _, err := executeRead(a); err == nil {
				t.Fatal("denied operation executed")
			}
		})
	}
}

func TestParticipantGrantExpiryAndDelayedSideEffectBoundary(t *testing.T) {
	t.Parallel()

	entered := make(chan context.Context, 1)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	var effects atomic.Int32
	op := scopedTestOperation(t, func(ctx context.Context, _ CollaborationInvocation, _ json.RawMessage) (any, error) {
		entered <- ctx
		select {
		case <-release:
		case <-ctx.Done():
		}
		if err := CheckCollaborationAccess(ctx); err != nil {
			return nil, err
		}
		effects.Add(1)
		return "effect", nil
	})
	f := newParticipantFixture(t, false, ParticipantOptions{}, func(o *CoordinatorOptions) {
		o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
	}, op)
	a := f.start(t, "expiry", "a")
	r := participantPropose(t, f, a, "scope", accessEffect(f, "a", "read", "document:one"))
	if result := participantApply(t, f, r, "scope"); !result.Applied {
		t.Fatal(result.Err)
	}
	finished := make(chan error, 1)
	go func() { _, err := executeRead(a); finished <- err }()
	callback := collabReceive(t, entered)
	f.clock.Advance(2 * time.Second)
	select {
	case <-callback.Done():
	case <-time.After(time.Second):
		t.Fatal("expiry did not cancel callback")
	}
	once.Do(func() { close(release) })
	if err := collabReceive(t, finished); err == nil || effects.Load() != 0 {
		t.Fatal("expired side effect", err, effects.Load())
	}
	if _, err := executeRead(a); !errors.Is(err, ErrHostAccess) {
		t.Fatal(err)
	}
	if row := f.h.Snapshot().ParticipantPolicy.Grants[0]; row.State != "expired" {
		t.Fatal(row)
	}
}

func TestParticipantPermitExpiryPolicyRevocationAndHistoryBounds(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"expiry", "policy", "grant", "close", "history", "view"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			policy := ParticipantOptions{SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"a": {Keys: []string{"status"}, MaxUses: 3, MaxValueBytes: 16, MaxLifetime: time.Second}}}
			if mode == "history" {
				policy.MaxHistory = 2
			}
			if mode == "view" {
				policy.MaxViewBytes = 64
			}
			f := newParticipantFixture(t, false, policy, nil)
			a := f.start(t, "bounded", "a")
			if mode == "view" {
				if _, err := participantExecute(a, map[string]any{"action": "discover"}); !errors.Is(err, ErrWorkLimit) {
					t.Fatal(err)
				}
				return
			}
			r := participantPropose(t, f, a, "delegate", CoordinatorEffects{SelfUpdates: []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"status"}, MaxUses: 3, ExpiresAt: f.clock.Now().Add(time.Second)}}})
			if result := participantApply(t, f, r, "delegate"); !result.Applied {
				t.Fatal(result.Err)
			}
			permit := f.h.Snapshot().ParticipantPolicy.SelfUpdates[0]
			switch mode {
			case "expiry":
				f.clock.advance(2*time.Second, false)
			case "policy":
				if err := f.h.SetParticipantPolicy(policy); err != nil {
					t.Fatal(err)
				}
			case "grant":
				if err := f.h.SetToolGrants("a", "participant"); err != nil {
					t.Fatal(err)
				}
			case "close":
				f.cancel()
			}
			_, err := participantExecute(a, map[string]any{"action": "self_update", "key": "use", "permit": permit.ID, "revision": f.h.Snapshot().Coordinator.Revision, "effects": CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "bad"}}}}})
			if err == nil {
				t.Fatal("expired/revoked or unrecordable permit applied")
			}
			if len(f.h.Snapshot().Coordinator.Metadata) != 0 {
				t.Fatal("unauthorized update applied")
			}
			if mode == "history" {
				select {
				case <-f.h.Done():
				case <-time.After(time.Second):
					t.Fatal("history overflow did not terminate")
				}
				if !errors.Is(f.h.Err(), ErrCollaborationOverflow) {
					t.Fatal(f.h.Err())
				}
				snap := f.h.Snapshot()
				if len(snap.ParticipantPolicy.History) != 2 || snap.ParticipantPolicy.SelfUpdates[0].State == "active" {
					t.Fatal(snap.ParticipantPolicy)
				}
			}
		})
	}
}

func TestParticipantStrictInputsAndExactNativeOrigin(t *testing.T) {
	t.Parallel()

	f := newParticipantFixture(t, false, ParticipantOptions{}, nil)
	a := f.start(t, "origin", "a")
	var tool Tool
	for _, candidate := range a.request.Agent.Tools {
		if candidate.Name == "collaboration" {
			tool = candidate
		}
	}
	for _, input := range []json.RawMessage{
		json.RawMessage(`{"action":"discover","action":"propose"}`),
		json.RawMessage(`{"action":"discover","sender":"b"}`),
		json.RawMessage(`{"action":"discover","effects":{"patches":[{"participant":"a","set":{"key":"one","key":"two"}}]}}`),
	} {
		raw, _ := json.Marshal(struct {
			Operation string          `json:"operation"`
			Input     json.RawMessage `json:"input"`
		}{"participant", input})
		if _, err := tool.Execute(a.ctx, raw); err == nil {
			t.Fatal("ambiguous/spoofed input accepted", string(raw))
		}
	}
	if _, err := tool.Execute(externalToolContext(a.ctx), json.RawMessage(`{"operation":"participant","input":{"action":"discover"}}`)); !errors.Is(err, ErrCollaborationOrigin) {
		t.Fatal("external native origin accepted", err)
	}
	finishPeerSession(a)
	collabReceive(t, f.h.Outcomes())
	next := f.start(t, "new-work", "a")
	if _, err := participantExecute(a, map[string]any{"action": "discover"}); err == nil {
		t.Fatal("old task context discovered current state")
	}
	if _, err := participantExecute(next, map[string]any{"action": "discover"}); err != nil {
		t.Fatal(err)
	}
}

func TestParticipantApprovedGroupRoutingAndHiddenHistory(t *testing.T) {
	t.Parallel()

	f := newParticipantFixture(t, false, ParticipantOptions{GroupVisibility: map[string]ParticipantVisibility{"team": {Self: true}}}, nil)
	a := f.start(t, "group-a", "a")
	b := f.start(t, "group-b", "b")
	group := participantPropose(t, f, a, "group", CoordinatorEffects{Groups: []CoordinatorGroup{{Name: "team", Participants: []string{"b"}}}})
	if result := participantApply(t, f, group, "group"); !result.Applied {
		t.Fatal(result.Err)
	}
	if _, err := peerCall(t, a, map[string]any{"action": "propose", "key": "route", "group": "team", "content": "payload"}); err != nil {
		t.Fatal(err)
	}
	view := collabReceive(t, f.h.CoordinatorRequests())
	if view.Proposal.Group != "" || len(view.Proposal.Candidates) != 0 {
		t.Fatal("hidden group exposed", view)
	}
	var req CoordinatorRequest
	for _, r := range f.h.Snapshot().Coordinator.Records {
		if r.Request.ID == view.ID {
			req = r.Request
		}
	}
	// An intervening approved membership change invalidates the delayed route.
	changed := participantPropose(t, f, a, "change", CoordinatorEffects{Groups: []CoordinatorGroup{{Name: "team", Participants: []string{"c"}}}})
	if result := participantApply(t, f, changed, "change"); !result.Applied {
		t.Fatal(result.Err)
	}
	f.decisions <- coordinatorDecisionFor(req, "stale-route", "accept")
	if result := coordinatorResultFor(t, f.h, "stale-route"); result.Applied || len(result.Decision.Recipients) != 0 {
		t.Fatal("stale or hidden route exposed", result)
	}
	// Participant discovery omits hidden group members from decision history.
	// Privileged host Snapshot intentionally retains the original full record.
	own := participantDiscover(t, a)
	for _, r := range own.Records {
		for _, d := range r.Decisions {
			if d.Decision.ID == "stale-route" && len(d.Decision.Recipients) != 0 {
				t.Fatal(d)
			}
		}
	}
	if len(participantDiscover(t, b).Groups) != 0 {
		t.Fatal("hidden group visible")
	}
}

// Host error hooks must not run while the SDK holds its state owner. A raw host
// error remains in privileged audit, while model-facing projections stay safe.
type participantReentrantError struct {
	h        *Collaboration
	observed chan<- struct{}
}

func (e participantReentrantError) Error() string { return "private error details" }
func (e participantReentrantError) Is(error) bool {
	_ = e.h.Snapshot()
	select {
	case e.observed <- struct{}{}:
	default:
	}
	return false
}
func TestParticipantHostErrorMethodsStayOutsideLocks(t *testing.T) {
	t.Parallel()

	observed := make(chan struct{}, 1)
	var f *participantFixture
	op := scopedTestOperation(t, func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })
	f = newParticipantFixture(t, false, ParticipantOptions{}, func(o *CoordinatorOptions) {
		o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
			return participantReentrantError{h: f.h, observed: observed}
		}
	}, op)
	a := f.start(t, "host-error", "a")
	r := participantPropose(t, f, a, "request", accessEffect(f, "a", "read", "document:one"))
	result := participantApply(t, f, r, "deny")
	if result.Applied || !errors.Is(result.Err, ErrParticipantPolicy) {
		t.Fatal(result)
	}
	collabReceive(t, observed)
	assertNoParticipantText(t, result, "private error details")
	assertNoParticipantText(t, participantDiscover(t, a), "private error details")
}

func TestParticipantScopedGrantAndRoutingCommitTogether(t *testing.T) {
	t.Parallel()

	op := scopedTestOperation(t, func(ctx context.Context, _ CollaborationInvocation, _ json.RawMessage) (any, error) {
		if err := CheckCollaborationAccess(ctx); err != nil {
			return nil, err
		}
		return "approved", nil
	})
	f := newParticipantFixture(t, false, ParticipantOptions{}, func(o *CoordinatorOptions) {
		o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
	}, op)
	a := f.start(t, "route-and-grant", "a")
	peerPropose(t, a, "with-scope", "b")
	req := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(req, "route-and-grant", "accept")
	d.Effects = accessEffect(f, "b", "read", "document:one")
	d.Effects.Patches = []ParticipantPatch{{Participant: "b", Set: map[string]string{"role": "reader"}}}
	f.decisions <- d
	if result := coordinatorResultFor(t, f.h, d.ID); !result.Applied {
		t.Fatal(result.Err)
	}
	b := collabReceive(t, f.sessions)
	if b.request.Correlation.WorkID != "route-and-grant" {
		t.Fatal(b.request.Correlation)
	}
	if out, err := executeRead(b); err != nil || out != "approved" {
		t.Fatal(out, err)
	}
	if participantMetadata(f.h.Snapshot().Coordinator.Metadata, "b", "role") != "reader" {
		t.Fatal("atomic metadata missing")
	}
	finishPeerSession(b)
	finishPeerSession(a)
}

func participantProducerJoin(ctx context.Context, results <-chan error, count int) error {
	for i := 0; i < count; i++ {
		select {
		case err := <-results:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
func participantRelevantSchemas(t *testing.T, tools []Tool, prebound bool) map[string]map[string]any {
	t.Helper()
	names := []string{"collaboration"}
	if prebound {
		names = []string{"collaboration_participant", "collaboration_read"}
	}
	out := make(map[string]map[string]any)
	for _, name := range names {
		for _, tool := range tools {
			if tool.Name == name {
				out[name] = clone(tool.InputSchema)
			}
		}
		if out[name] == nil {
			t.Fatalf("relevant advertised schema %s missing", name)
		}
	}
	return out
}
func currentParticipantSchemas(t *testing.T, agent *Agent, prebound bool) map[string]map[string]any {
	t.Helper()
	agent.c.mu.Lock()
	config := copyConfig(agent.c.config)
	agent.c.mu.Unlock()
	return participantRelevantSchemas(t, config.Tools, prebound)
}
func participantSchemaChange(before, after map[string]map[string]any) error {
	if !reflect.DeepEqual(before, after) {
		return errors.New("current relevant advertised schemas changed")
	}
	return nil
}
func TestParticipantSchemaAssertionDetectsCurrentMutation(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			op := scopedTestOperation(t, func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })
			f := newParticipantFixture(t, prebound, ParticipantOptions{}, nil, op)
			old := f.start(t, "schema-before", "a")
			before := participantRelevantSchemas(t, old.request.Agent.Tools, prebound)
			finishPeerSession(old)
			collabReceive(t, f.h.Outcomes())
			name := "collaboration"
			if prebound {
				name = "collaboration_participant"
			}
			c := f.agents[0].c
			index := -1
			var original map[string]any
			c.mu.Lock()
			for i, tool := range c.config.Tools {
				if tool.Name == name {
					index = i
					original = clone(tool.InputSchema)
					c.config.Tools[i].InputSchema["description"] = "controlled current-schema mutation"
					break
				}
			}
			c.mu.Unlock()
			if index < 0 {
				t.Fatal("relevant current tool missing")
			}
			t.Cleanup(func() { c.mu.Lock(); c.config.Tools[index].InputSchema = original; c.mu.Unlock() })
			next := f.start(t, "schema-after", "a")
			// The detached old request deliberately remains unchanged: it cannot
			// detect the mutation. Current state and a later advertised request can.
			if err := participantSchemaChange(before, participantRelevantSchemas(t, old.request.Agent.Tools, prebound)); err != nil {
				t.Fatal("old request unexpectedly aliases controller", err)
			}
			if err := participantSchemaChange(before, currentParticipantSchemas(t, f.agents[0], prebound)); err == nil {
				t.Fatal("current schema assertion missed controlled mutation")
			}
			if err := participantSchemaChange(before, participantRelevantSchemas(t, next.request.Agent.Tools, prebound)); err == nil {
				t.Fatal("new task schema assertion missed controlled mutation")
			}
		})
	}
}
func TestParticipantProducerJoinIsBounded(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	results := make(chan error, 2)
	if err := participantProducerJoin(ctx, results, 2); !errors.Is(err, context.Canceled) {
		t.Fatal("missing bounded cancellation", err)
	}
}
