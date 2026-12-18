package agents

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func capabilityRow(t *testing.T, h *Collaboration, id string) checkpointGrantRecord {
	t.Helper()
	_, rows, _ := runtimeJournalState(t, h)
	for _, row := range rows {
		if row.Grant != nil && row.Grant.ID == id {
			return *row.Grant
		}
	}
	t.Fatal("missing original capability", id)
	return checkpointGrantRecord{}
}
func capabilityFixture(t *testing.T, content *CheckpointContentPolicy) *participantFixture {
	t.Helper()
	policy := ParticipantOptions{SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"a": {Keys: []string{"status"}, AllowDelete: true, MaxUses: 2, MaxValueBytes: 32, MaxLifetime: time.Second}}}
	journal := &CheckpointJournalOptions{}
	if content != nil {
		journal.Content.Policy = *content
	}
	f := newParticipantJournalFixture(t, false, policy, func(o *CoordinatorOptions) {
		o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
	}, nil, journal, scopedTestOperation(t, func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
		return "private callback output", nil
	}))
	return f
}
func TestCheckpointCapabilityLifecycleAndPrivacy(t *testing.T) {
	t.Parallel()
	for _, content := range []*CheckpointContentPolicy{nil, {Categories: []string{"metadata"}, MetadataKeys: []string{"status"}}} {
		t.Run(map[bool]string{true: "off", false: "allowlist"}[content == nil], func(t *testing.T) {
			f := capabilityFixture(t, content)
			a := f.start(t, "lifecycle", "a")
			coordinatorFinishOnCleanup(t, a)
			expires := f.clock.Now().Add(time.Second)
			effects := CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "approved status", "private": "metadata sentinel"}}}, Groups: []CoordinatorGroup{{Name: "team", Participants: []string{"a", "b"}}}, Access: accessEffect(f, "a", "read", "document:one").Access, SelfUpdates: []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"status"}, AllowDelete: true, MaxUses: 2, ExpiresAt: expires}}}
			req := participantPropose(t, f, a, "grant", effects)
			result := participantApply(t, f, req, "grant-decision")
			journalFailIf(t, !result.Applied, result)
			snapshot := f.h.Snapshot().ParticipantPolicy
			grant, permit := snapshot.Grants[0], snapshot.SelfUpdates[0]
			g, p := capabilityRow(t, f.h, grant.ID), capabilityRow(t, f.h, permit.ID)
			journalFailIf(t, g.RequestID != req.ID || g.PolicyRevision != snapshot.Revision || g.GrantRevision != req.Proposal.GrantRevision || g.LeaseRevision != req.Proposal.MembershipRevision || p.Remaining != 2 || !p.AllowDelete || p.ID != permit.ID, g, p)
			journalError(t, func() error { _, err := executeRead(a); return err }(), nil)
			journalFailIf(t, capabilityRow(t, f.h, grant.ID).Uses != 1, "access admission missing")
			call := func(key string, patch ParticipantPatch) {
				t.Helper()
				_, err := participantExecute(a, map[string]any{"action": "self_update", "key": key, "permit": permit.ID, "revision": f.h.Snapshot().Coordinator.Revision, "effects": CoordinatorEffects{Patches: []ParticipantPatch{patch}}})
				journalError(t, err, nil)
				collabReceive(t, f.h.CoordinatorRequests())
			}
			call("first", ParticipantPatch{Participant: "a", Set: map[string]string{"status": "new status"}})
			p = capabilityRow(t, f.h, permit.ID)
			journalFailIf(t, p.Remaining != 1 || p.Uses != 1 || p.State != "active", p)
			call("delete", ParticipantPatch{Participant: "a", Delete: []string{"status"}})
			p = capabilityRow(t, f.h, permit.ID)
			journalFailIf(t, p.Remaining != 0 || p.Uses != 2 || p.State != "exhausted", p)
			journalError(t, f.h.RevokeHostAccess(grant.ID), nil)
			journalFailIf(t, capabilityRow(t, f.h, grant.ID).State != "revoked", "revoke missing")
			// Fresh expiry uses the injected owner clock, never a recreated timer.
			req = participantPropose(t, f, a, "renew", accessEffect(f, "a", "read", "document:one"))
			result = participantApply(t, f, req, "renew-decision")
			journalFailIf(t, !result.Applied, result)
			grants := f.h.Snapshot().ParticipantPolicy.Grants
			last := grants[len(grants)-1]
			f.clock.Advance(2 * time.Second)
			collabEventually(t, func() bool { return capabilityRow(t, f.h, last.ID).State == "expired" })
			state, rows, _ := runtimeJournalState(t, f.h)
			correlated := 0
			for _, record := range state.Records {
				if record.CapabilityDecisionID == "grant-decision" {
					correlated++
				}
			}
			journalFailIf(t, correlated != 4, "coordinator cut did not correlate metadata/group/access/permit", correlated)
			raw := documentJSON(t, nativeDocument(t, f.h))
			journalFailIf(t, strings.Contains(string(raw), "metadata sentinel") || strings.Contains(string(raw), "private callback output"), "content leaked")
			journalFailIf(t, content == nil && strings.Contains(string(raw), "approved status"), "content-off leaked")
			// Mutating a copied descriptor cannot change the owner or retained evidence.
			for i := range rows {
				if rows[i].Grant != nil && len(rows[i].Grant.Keys) > 0 {
					rows[i].Grant.Keys[0] = "changed"
				}
			}
			journalFailIf(t, capabilityRow(t, f.h, permit.ID).Keys[0] != "status", "copy alias")
			ownerDocumentValid(t, f.h)
			capturedCheckpoint(t, f.h)
		})
	}
}
func TestCheckpointCapabilityDirectOwnershipAndRejectedCut(t *testing.T) {
	t.Parallel()
	f := capabilityFixture(t, nil)
	a := f.start(t, "direct", "a")
	coordinatorFinishOnCleanup(t, a)
	req := participantPropose(t, f, a, "issue", accessEffect(f, "a", "read", "document:one"))
	result := participantApply(t, f, req, "issue")
	journalFailIf(t, !result.Applied, result)
	grant := f.h.Snapshot().ParticipantPolicy.Grants[0]
	id := f.agents[0].c.id
	before := capabilityRow(t, f.h, id)
	journalError(t, f.h.SetToolGrants("a", "peer", "coordinate", "participant", "read"), nil)
	after := capabilityRow(t, f.h, id)
	journalFailIf(t, after.GrantRevision != before.GrantRevision+1 || after.LeaseRevision != before.LeaseRevision || after.WorkID != "" || after.RequestID != "" || capabilityRow(t, f.h, grant.ID).State != "revoked", before, after)
	req = participantPropose(t, f, a, "atomic", CoordinatorEffects{Groups: []CoordinatorGroup{{Name: "never", Participants: []string{"b"}}, {Name: "second", Participants: []string{"c"}}}})
	// Force late bounded journal failure after a staged valid group; original
	// grant/metadata/group containers and journal must all retain their old cuts.
	func() {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		original := f.h.journal.snapshot.Options.MaxEntries
		defer func() { f.h.journal.snapshot.Options.MaxEntries = original }()
		f.h.journal.snapshot.Options.MaxEntries = f.h.journal.snapshot.Used.Entries + f.h.journal.snapshot.Reserved.Entries + 2
		state, rows, err := f.h.journal.read()
		journalError(t, err, nil)
		d := coordinatorDecisionFor(req, "bounded", "update")
		d.Effects = req.Effects
		record := f.h.coordinator.byID[req.ID]
		err = f.h.coordinatorCommitLocked(record, d)
		journalFailIf(t, err == nil, "unbounded detached cut accepted")
		next, nextRows, readErr := f.h.journal.read()
		journalError(t, readErr, nil)
		journalFailIf(t, !reflect.DeepEqual(state, next) || !reflect.DeepEqual(rows, nextRows) || f.h.peers.groups["never"] != nil || f.h.peers.groups["second"] != nil, "failed preflight published")

	}()
	journalError(t, f.h.SetToolGrants("a", "invalid"), ErrCollaborationTools)
	ownerDocumentValid(t, f.h)
}
func TestCheckpointCapabilityBatchAbortAndReservationIsolation(t *testing.T) {
	t.Parallel()
	h := newRuntimeJournalTest(t, CollaborationOptions{}, &CheckpointJournalOptions{})
	before, rows, _ := runtimeJournalState(t, h)
	b, err := h.journal.beginBatch()
	journalError(t, err, nil)
	defer b.abort()
	_, err = b.draft.reserve("temporary", checkpointJournalBudget{Entries: 1, Bytes: 1024}, checkpointJournalBudget{Entries: 1, Bytes: 1024})
	journalError(t, err, nil)
	b.abort()
	after, next, _ := runtimeJournalState(t, h)
	journalFailIf(t, !reflect.DeepEqual(before, after) || !reflect.DeepEqual(rows, next), "abort changed original")
	b, err = h.journal.beginBatch()
	journalError(t, err, nil)
	defer b.abort()
	done := make(chan error, 1)
	contended := make(chan bool, 1)
	go func() {
		locked := h.journal.mu.TryLock()
		if locked {
			h.journal.mu.Unlock()
		}
		contended <- !locked
		id, e := h.journal.reserve("concurrent", checkpointJournalBudget{Entries: 1, Bytes: 1024}, checkpointJournalBudget{Entries: 1, Bytes: 1024})
		if e == nil {
			e = h.journal.cancel(id)
		}
		done <- e
	}()
	journalFailIf(t, !collabReceive(t, contended), "reservation mutex available during detached cut")
	b.commit()
	journalError(t, collabReceive(t, done), nil)
	final, finalRows, _ := runtimeJournalState(t, h)
	journalFailIf(t, !reflect.DeepEqual(after, final) || !reflect.DeepEqual(next, finalRows), "concurrent reservation was lost or retained")
	journalFailIf(t, !errors.Is(h.context.Err(), nil), "owner stopped")
}
func TestCheckpointCapabilityHostRejectionPolicyRevokeAndPermitExpiry(t *testing.T) {
	t.Parallel()
	f := capabilityFixture(t, nil)
	a := f.start(t, "policy", "a")
	coordinatorFinishOnCleanup(t, a)
	f.h.mu.Lock()
	f.h.coordinator.options.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
		return errors.New("host rejection sentinel")
	}
	f.h.mu.Unlock()
	effects := accessEffect(f, "a", "read", "document:one")
	effects.Patches = []ParticipantPatch{{Participant: "a", Set: map[string]string{"private": "rejected metadata sentinel"}}}
	req := participantPropose(t, f, a, "reject", effects)
	result := participantApply(t, f, req, "rejected")
	journalFailIf(t, result.Applied || result.Err == nil, "host rejection applied")
	_, rows, _ := runtimeJournalState(t, f.h)
	for _, row := range rows {
		journalFailIf(t, row.Grant != nil && row.Grant.RequestID == req.ID, "rejected grant retained")
	}
	raw := documentJSON(t, nativeDocument(t, f.h))
	journalFailIf(t, strings.Contains(string(raw), "rejected metadata sentinel") || strings.Contains(string(raw), "host rejection sentinel"), "rejected content leaked")
	f.h.mu.Lock()
	f.h.coordinator.options.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
	f.h.mu.Unlock()
	effects = accessEffect(f, "a", "read", "document:one")
	effects.SelfUpdates = []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"status"}, MaxUses: 1, ExpiresAt: f.clock.Now().Add(time.Second)}}
	req = participantPropose(t, f, a, "issued", effects)
	result = participantApply(t, f, req, "issued")
	journalFailIf(t, !result.Applied, result)
	snapshot := f.h.Snapshot().ParticipantPolicy
	f.h.mu.Lock()
	policy := f.h.participantPolicyLocked().options
	f.h.mu.Unlock()
	journalError(t, f.h.SetParticipantPolicy(policy), nil)
	journalFailIf(t, capabilityRow(t, f.h, snapshot.Grants[0].ID).State != "revoked" || capabilityRow(t, f.h, snapshot.SelfUpdates[0].ID).State != "revoked", "policy revocation missing")
	req = participantPropose(t, f, a, "expires", CoordinatorEffects{SelfUpdates: effects.SelfUpdates})
	result = participantApply(t, f, req, "expires")
	journalFailIf(t, !result.Applied, result)
	permits := f.h.Snapshot().ParticipantPolicy.SelfUpdates
	last := permits[len(permits)-1]
	f.clock.Advance(2 * time.Second)
	collabEventually(t, func() bool { return capabilityRow(t, f.h, last.ID).State == "expired" })
	ownerDocumentValid(t, f.h)
}
func TestCheckpointCapabilityCoordinatorReassignmentSharesCut(t *testing.T) {
	t.Parallel()
	input := make(chan AssignedWork, 1)
	clock := newCoordinatorClock()
	f := newPipelineAssignedFixture(t, false, 2, collaborationOptions{Journal: &CheckpointJournalOptions{}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: clock, Decisions: make(chan CoordinatorDecision), ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }}, Participants: &ParticipantOptions{SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"a": {Keys: []string{"status"}, MaxUses: 1, MaxValueBytes: 32, MaxLifetime: time.Second}}}}}, pipelineOwnershipOptions)
	input <- AssignedWork{ID: "reassignment", Goal: "bounded", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "old"}, {Participant: "b", Responsibility: "coordinator source"}}}
	journalFailIf(t, !collabReceive(t, f.h.AssignedAdmissions()).Admitted, "admission failed")
	first, second := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
	a, b := first, second
	if a.request.Participant != "a" {
		a, b = b, a
	}
	coordinatorFinishOnCleanup(t, a)
	coordinatorFinishOnCleanup(t, b)
	_, err := assignedTool(t, a, "coordinate", map[string]any{"action": "state", "key": "permit", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"status": "request"}}}}})
	journalError(t, err, nil)
	req := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(req, "permit", "update")
	d.Effects = CoordinatorEffects{SelfUpdates: []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"status"}, MaxUses: 1, ExpiresAt: clock.Now().Add(time.Second)}}}
	f.h.coordinatorDecision(d)
	journalFailIf(t, !coordinatorResultFor(t, f.h, "permit").Applied, "permit rejected")
	permit := f.h.Snapshot().ParticipantPolicy.SelfUpdates[0]
	_, err = assignedTool(t, a, "peer", map[string]any{"action": "propose", "key": "old-source", "recipients": []string{"b"}, "content": "old source"})
	journalError(t, err, nil)
	pending := collabReceive(t, f.h.CoordinatorRequests())
	_, err = assignedTool(t, b, "peer", map[string]any{"action": "propose", "key": "old-recipient", "recipients": []string{"a"}, "content": "old recipient"})
	journalError(t, err, nil)
	approved := collabReceive(t, f.h.CoordinatorRequests())
	deliveryDecision := coordinatorDecisionFor(approved, "old-recipient", "accept")
	f.h.coordinatorDecision(deliveryDecision)
	journalFailIf(t, !coordinatorResultFor(t, f.h, deliveryDecision.ID).Applied, "recipient approval failed")
	collabEventually(t, func() bool { return len(deliveryFacts(t, f.h)) == 2 })
	_, err = assignedTool(t, b, "coordinate", map[string]any{"action": "state", "key": "retire", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"status": "reassign"}}}}})
	journalError(t, err, nil)
	req = collabReceive(t, f.h.CoordinatorRequests())
	d = coordinatorDecisionFor(req, "retire", "update")
	d.Effects = CoordinatorEffects{Ownership: []WorkOwnershipChange{ownershipChange(findOwnershipWork(t, f.h, "reassignment"), "reassign", "supervisor")}}
	f.h.coordinatorDecision(d)
	result := coordinatorResultFor(t, f.h, "retire")
	journalFailIf(t, !result.Applied, result)
	journalFailIf(t, capabilityRow(t, f.h, permit.ID).State != "reassigned", "retirement missing")
	facts := deliveryFacts(t, f.h)
	journalFailIf(t, len(facts) != 3 || facts[2].Phase != "invalidated" || facts[2].Delivery.Recipient != facts[0].Delivery.Recipient, "retired delivery changed identity", facts)
	f.h.mu.Lock()
	closed := f.h.coordinator.byID[pending.ID].checkpoint.terminal
	f.h.mu.Unlock()
	journalFailIf(t, !closed, "retired source request remained open")
	state, _, _ := runtimeJournalState(t, f.h)
	found := false
	for _, record := range state.Records {
		for _, change := range record.Changes {
			if change.After.Grant != nil && change.After.Grant.ID == permit.ID && change.After.Grant.State == "reassigned" {
				found = record.CapabilityDecisionID == d.ID && record.Terminal
			}
		}
	}
	journalFailIf(t, !found, "retirement escaped prepared coordinator cut")
	ownerDocumentValid(t, f.h)
}
func TestCheckpointCapabilityNoopMetadataReleasesCapacity(t *testing.T) {
	t.Parallel()
	h, _, agent := ownerJournalFixture(t, CollaborationOptions{Work: make(chan Work), Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}}, &CheckpointJournalOptions{}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	journalError(t, h.Detach("p"), nil)
	before, _, _ := runtimeJournalState(t, h)
	for range 3 {
		journalError(t, h.Attach("p", agent), nil)
		journalError(t, h.Detach("p"), nil)
	}
	after, _, _ := runtimeJournalState(t, h)
	journalFailIf(t, before.Reserved != after.Reserved || before.ValidationReserved != after.ValidationReserved, "no-op metadata retained capacity", before, after)
	for _, r := range after.Reservations {
		journalFailIf(t, r.Kind == "capability" && r.Consumed.Entries == 0, "unused capability reservation retained", r)
	}
	ownerDocumentValid(t, h)
}
func TestCheckpointCapabilityRestoredOperationsProtectCombinedTerminal(t *testing.T) {
	t.Parallel()
	operations := make([]CollaborationOperation, 64)
	names := make([]string, 64)
	for i := range operations {
		names[i] = strings.Repeat("x", 46) + string(rune('a'+i/26)) + string(rune('a'+i%26))
		operations[i] = CollaborationOperation{Name: names[i], InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }}
	}
	bridge := mustBridge(t, operations...)
	_, agent := ownerAgent(t, Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), Agents: map[string]AgentConfig{"a": {Provider: Codex, Tools: []Tool{bridge.Tool()}}}}, "a")
	ordinary, err := NewCollaboration(context.Background(), CollaborationOptions{Work: make(chan Work)})
	journalError(t, err, nil)
	t.Cleanup(func() { _ = collabClose(t, ordinary) })
	journalError(t, bridge.Bind(ordinary, "p", agent), nil)
	journalError(t, ordinary.Attach("p", agent), nil)
	journalError(t, ordinary.SetToolGrants("p"), nil)
	journalError(t, ordinary.Detach("p"), nil)
	h := newRuntimeJournalTest(t, CollaborationOptions{Work: make(chan Work)}, &CheckpointJournalOptions{MaxRecordBytes: 16 << 10})
	journalError(t, bridge.Bind(h, "p", agent), nil)
	journalError(t, h.Attach("p", agent), nil)
	before, rows, _ := runtimeJournalState(t, h)
	beforeGrant := capabilityRow(t, h, agent.c.id)
	journalError(t, h.SetToolGrants("p", names...), errCheckpointLimit)
	after, next, _ := runtimeJournalState(t, h)
	journalFailIf(t, !reflect.DeepEqual(before, after) || !reflect.DeepEqual(rows, next) || !reflect.DeepEqual(beforeGrant, capabilityRow(t, h, agent.c.id)), "oversized restoration partially published")
	journalError(t, h.Detach("p"), nil)
	journalFailIf(t, capabilityRow(t, h, agent.c.id).State != "revoked" || h.Err() != nil, "protected retirement failed", h.Err())
	_, retired, _ := runtimeJournalState(t, h)
	for _, row := range retired {
		if row.Participant != nil {
			journalFailIf(t, row.Participant.Current || !row.Participant.Retired, "membership remained current")
		}
	}
	ownerDocumentValid(t, h)
}
func TestCheckpointCapabilityFullTableNoopRetirement(t *testing.T) {
	t.Parallel()
	for name, updates := range map[string][]map[string]string{"never": nil, "empty": {{}}, "present": {{"status": "approved"}}, "deleted": {{"status": "approved"}, {}}, "reattach": {{}}} {
		t.Run(name, func(t *testing.T) {
			h, _, agent := ownerJournalFixture(t, CollaborationOptions{Work: make(chan Work), Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}}, &CheckpointJournalOptions{MaxReservations: map[string]uint64{"never": 3}[name], Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"status"}}}}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
			if name == "reattach" {
				h.mu.Lock()
				err := h.checkpointMetadataLocked("p", nil, 0)
				h.mu.Unlock()
				journalError(t, err, nil)
				journalError(t, h.Detach("p"), nil)
				journalError(t, h.Attach("p", agent), nil)
			}
			func() {
				h.mu.Lock()
				defer h.mu.Unlock()
				for i, values := range updates {
					h.coordinator.revision = uint64(i)
					journalError(t, h.checkpointMetadataLocked("p", values, h.coordinator.revision), nil)
					h.coordinator.metadata["p"] = values
				}
				h.journal.snapshot.Options.MaxReservations = uint64(len(h.journal.reservations))
				if len(updates) != 0 {
					journalError(t, h.checkpointMetadataLocked("p", updates[len(updates)-1], h.coordinator.revision), nil)
				}
			}()
			before, _, _ := runtimeJournalState(t, h)
			journalError(t, h.Detach("p"), nil)
			after, rows, _ := runtimeJournalState(t, h)
			journalFailIf(t, h.Err() != nil || capabilityRow(t, h, agent.c.id).State != "revoked" || len(after.Reservations) != len(before.Reservations), "accepted lease retirement failed", h.Err())
			journalFailIf(t, before.Reserved.Entries-after.Reserved.Entries != uint64(1+min(1, len(updates))), "metadata terminal did not settle")
			raw, err := json.Marshal(rows)
			journalError(t, err, nil)
			journalFailIf(t, len(updates) != 0 && !strings.Contains(string(raw), `"category":"metadata","state":"absent"`), "metadata retirement missing")
			ownerDocumentValid(t, h)
		})
	}
}
func TestCheckpointCapabilityConfiguredGroupsBindAtomically(t *testing.T) {
	t.Parallel()
	for _, reject := range []bool{false, true} {
		t.Run(map[bool]string{false: "retained", true: "rejected"}[reject], func(t *testing.T) {
			groups := []PeerGroup{{Name: "both", Participants: []string{"a", "b"}}}
			for i := range 15 {
				groups = append(groups, PeerGroup{Name: strings.Repeat("g", 46) + string(rune('a'+i)), Participants: []string{"b"}})
			}
			h := newRuntimeJournalTest(t, CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: make(chan AssignedWork)}, Room: &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}, {Participant: "b"}}, Groups: groups}}, &CheckpointJournalOptions{})
			assertGroups := func(want int) {
				t.Helper()
				_, rows, _ := runtimeJournalState(t, h)
				n := 0
				for _, row := range rows {
					if row.Group != nil {
						n++
						journalFailIf(t, row.Group.Revision != uint64(len(groups)) || !reflect.DeepEqual(row.Group.Participants, h.peers.groups[row.ID]), "installed group changed", row)
					}
				}
				journalFailIf(t, n != want || h.peers.groupRevision != uint64(len(groups)), "group coverage/revision", n)
				ownerDocumentValid(t, h)
			}
			assertGroups(0) // Unbound configured aliases cannot be ordinary group references.
			attach := func(alias string) *Agent {
				bridge := mustBridge(t, RoomOperations()...)
				_, a := ownerAgent(t, Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), Agents: map[string]AgentConfig{"a": {Provider: Codex, Tools: []Tool{bridge.Tool()}}}}, "a")
				journalError(t, bridge.Bind(h, alias, a), nil)
				return a
			}
			a, b := attach("a"), attach("b")
			journalError(t, h.Attach("a", a), nil)
			assertGroups(0)
			if reject {
				before, rows, _ := runtimeJournalState(t, h)
				func() {
					h.journal.mu.Lock()
					limit, sequence := h.journal.snapshot.Options.MaxRecordBytes, h.journal.next
					h.journal.snapshot.Options.MaxRecordBytes = 8 << 10
					h.journal.mu.Unlock()
					defer func() {
						h.journal.mu.Lock()
						h.journal.snapshot.Options.MaxRecordBytes = limit
						h.journal.mu.Unlock()
					}()
					journalError(t, h.Attach("b", b), errCheckpointLimit)
					h.journal.mu.Lock()
					reserved := h.journal.next == sequence+1
					h.journal.mu.Unlock()
					journalFailIf(t, !reserved, "failure did not reach staged binding")
				}()
				after, next, _ := runtimeJournalState(t, h)
				journalFailIf(t, !reflect.DeepEqual(before, after) || !reflect.DeepEqual(rows, next) || b.c.lease != nil, "rejected binding published a partial cut")
			}
			journalError(t, h.Attach("b", b), nil)
			assertGroups(len(groups))
			final, _, _ := runtimeJournalState(t, h)
			last := final.Records[len(final.Records)-1]
			journalFailIf(t, last.Kind != "membership" || len(last.Changes) != 2+len(groups), "groups escaped binding cut", last)
		})
	}
}
