package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func authorityIdentities(t *testing.T, source *Checkpoint) []CheckpointPolicyRequirement {
	t.Helper()
	// Checkpoint construction already validates this immutable history. Setup
	// only needs its policy identities; the public recovery path validates again.
	d, err := checkpointDecodeDocumentData(source.candidate.envelope.Payload, checkpointReadLimits{})
	journalError(t, err, nil)
	var identities []CheckpointPolicyRequirement
	for _, row := range d.Records {
		if p := row.Policy; p != nil && p.Configuration != nil {
			for _, q := range p.Configuration.Requirements {
				identities = append(identities, CheckpointPolicyRequirement{q.Kind, q.HostID, q.Version})
			}
		}
	}
	return identities
}

// Source passes actual store/read/preparation; candidates have real immutable
// Tools and started controllers. No candidate is attached to the paused core.
func authorityReserve(t *testing.T, source *Checkpoint) (*CheckpointReservation, *atomic.Int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	p := new(CheckpointPreparation)
	pr := preparationRequest(t, source)
	pr.Policies = authorityIdentities(t, source)
	h, receipt, err := p.Prepare(ctx, pr)
	journalError(t, err, nil)
	t.Cleanup(func() { collabClose(t, h) })
	d, err := checkpointDecodeDocument(source.candidate.envelope.Payload, checkpointReadLimits{})
	journalError(t, err, nil)
	calls := new(atomic.Int32)
	req := CheckpointReservationRequest{ID: "authority", Preparation: receipt}
	approve := func(context.Context, CheckpointReservationView) error { calls.Add(1); return nil }
	req.ValidateRecovery, req.ValidateGrants, req.ValidateProfile = approve, approve, approve
	for _, row := range d.Records {
		p := row.Participant
		if p == nil || !p.Current || p.Retired {
			continue
		}
		var operations []CollaborationOperation
		for _, name := range p.Operations {
			op := CollaborationOperation{Name: name, InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
				calls.Add(1000)
				return nil, errors.New("stored operation executed")
			}}
			if name == "read" {
				op, err = ScopedCollaborationOperation(op, HostAccessScope{Resource: "document:current", Action: "read"})
				journalError(t, err, nil)
			}
			operations = append(operations, op)
		}
		tools, err := h.Tools(p.Participant, operations...)
		journalError(t, err, nil)
		config := AgentConfig{Provider: Codex, Tools: tools, Model: "supervisor-label-grants-nothing"}
		if p.Role == "supervisor" {
			config.OutputSchema = CoordinatorOutputSchema()
		}
		team, err := New(Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
			calls.Add(10000)
			return Response{}, errors.New("implicit native execution")
		}), Agents: map[string]AgentConfig{"same": config}})
		journalError(t, err, nil)
		t.Cleanup(func() { _ = team.Close() })
		agent, err := team.Start(ctx, "same")
		journalError(t, err, nil)
		req.Bindings = append(req.Bindings, CheckpointBinding{p.Participant, p.AgentID, agent})
	}
	r, err := p.ReserveCandidates(ctx, req)
	journalError(t, err, nil)
	t.Cleanup(func() { _ = r.Close() })
	journalError(t, r.Wait(ctx), nil)
	return r, calls
}

func authoritySnapshot(t *testing.T, r *CheckpointReservation, options collaborationOptions, policies []CheckpointPolicyRequirement) (checkpointAuthorityPlan, checkpointAuthorityEvidence) {
	t.Helper()
	p, err := r.stageAuthority(context.Background(), options, policies)
	journalError(t, err, nil)
	v, err := p.snapshot()
	journalError(t, err, nil)
	return p, v
}

func TestCheckpointAuthorityCurrentImplementationsAndTerminalInterpretation(t *testing.T) {
	t.Parallel()
	d := reservationDocument(t, 1, false)
	policy := CheckpointPolicyRequirement{Kind: "status_policy", HostID: "host-status", Version: "v1"}
	configuration := checkpointOwnerConfiguration{Version: 1, Requirements: []checkpointSemanticRequirement{{Kind: policy.Kind, Identity: "known", HostID: policy.HostID, Version: policy.Version, NeedsRebind: true}}}
	historyAppend(t, &d, recipeRow(configuration))
	r, calls := authorityReserve(t, preparationSource(t, d))
	var policies atomic.Int32
	o := collaborationOptions{CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{StatusPolicy: func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
		policies.Add(1)
		return WorkStatusDecision{}, errors.New("historical status replay")
	}}}}
	p, v := authoritySnapshot(t, r, o, []CheckpointPolicyRequirement{policy})
	_, err := p.view(participantAudience{alias: v.Fresh[0].Participant, agentID: v.Fresh[0].AgentID})
	journalError(t, err, ErrUnsupportedFeature)
	if len(v.Configuration.Requirements) != 1 || len(v.Fresh) != 1 || len(v.Fresh[0].Operations) != 1 || calls.Load() != 3 || policies.Load() != 0 {
		t.Fatal("current implementation/validation attribution", v.Configuration, v.Fresh, calls.Load(), policies.Load())
	}
	for _, kind := range []string{"missing-id", "wrong-id", "wrong-version", "absent-implementation"} {
		t.Run(kind, func(t *testing.T) {
			ids, current := []CheckpointPolicyRequirement{policy}, o
			switch kind {
			case "missing-id":
				ids = nil
			case "wrong-id":
				ids[0].HostID = "different"
			case "wrong-version":
				ids[0].Version = "v2"
			case "absent-implementation":
				current = collaborationOptions{}
			}
			_, err := r.stageAuthority(context.Background(), current, ids)
			journalError(t, err, ErrCheckpointUnsupported)
		})
	}
	// Unknown identities fail in public preparation, before a stage or commit.
	configuration.Requirements[0].Identity, configuration.Requirements[0].HostID, configuration.Requirements[0].Version = "unknown", "", ""
	historyAppend(t, &d, recipeRow(configuration))
	req := preparationRequest(t, preparationSource(t, d))
	req.Policies = []CheckpointPolicyRequirement{policy}
	_, _, err = new(CheckpointPreparation).Prepare(context.Background(), req)
	journalError(t, err, ErrCheckpointUnsupported)
	before := documentJSON(t, v)
	v.Fresh[0].Operations[0].Granted = false
	again, err := p.snapshot()
	journalError(t, err, nil)
	if !bytes.Equal(before, documentJSON(t, again)) || policies.Load() != 0 || calls.Load() != 3 {
		t.Fatal("plan mutation or repeated callback")
	}
	assertPreparedCore(t, r.owner.core)
	journalError(t, r.Close(), nil)
	_, err = r.stageAuthority(context.Background(), o, []CheckpointPolicyRequirement{policy})
	if err == nil {
		t.Fatal("released reservation staged")
	}
}

func TestCheckpointAuthorityConsumerRolesAndStaleCandidate(t *testing.T) {
	t.Parallel()
	for _, supervisor := range []bool{false, true} {
		t.Run(map[bool]string{false: "code", true: "supervisor"}[supervisor], func(t *testing.T) {
			f := newReservationFixture(t, false, supervisor)
			r, err := f.p.ReserveCandidates(context.Background(), f.req)
			journalError(t, err, nil)
			t.Cleanup(func() { _ = r.Close() })
			journalError(t, r.Wait(context.Background()), nil)
			o := collaborationOptions{CollaborationOptions: recipeOptions()}
			if !supervisor {
				o.Coordinator.Decisions = make(chan CoordinatorDecision)
			}
			_, v := authoritySnapshot(t, r, o, nil)
			roles := 0
			for _, f := range v.Fresh {
				if f.Role == "supervisor" {
					roles++
					if len(f.Operations) != 0 {
						t.Fatal("supervisor acquired participant tools")
					}
				}
			}
			if (roles == 1) != supervisor {
				t.Fatal(v.Fresh)
			}
			if supervisor {
				o.Coordinator.Decisions = make(chan CoordinatorDecision)
			} else {
				o.Coordinator.Decisions = nil
			}
			_, err = r.stageAuthority(context.Background(), o, nil)
			journalError(t, err, ErrCheckpointUnsupported)
			if supervisor {
				o.Coordinator.Decisions = nil
			} else {
				o.Coordinator.Decisions = make(chan CoordinatorDecision)
			}
			c := f.req.Bindings[0].Agent.c
			c.mu.Lock()
			c.collaborationTools.grantRevision++
			c.mu.Unlock()
			_, err = r.stageAuthority(context.Background(), o, nil)
			journalError(t, err, ErrCheckpointConflict)
		})
	}
}

func TestCheckpointAuthorityActualGrantsVisibilityAndContentOff(t *testing.T) {
	t.Parallel()
	for _, included := range []bool{false, true} {
		t.Run(map[bool]string{false: "off", true: "included"}[included], func(t *testing.T) {
			identity := CheckpointPolicyRequirement{Kind: "grant_validator", HostID: "host-grants", Version: "v1"}
			journal := &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{identity}}
			if included {
				journal.Content.Policy = CheckpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"private", "public"}}
			}
			policy := ParticipantOptions{SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"a": {Keys: []string{"public"}, MaxUses: 1, MaxValueBytes: 32, MaxLifetime: time.Second}}}
			f := newParticipantJournalFixture(t, false, policy, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
			}, nil, journal, scopedTestOperation(t, func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }))
			s := f.start(t, "authority", "a")
			coordinatorFinishOnCleanup(t, s)
			effects := accessEffect(f, "a", "read", "document:one")
			effects.Patches = []ParticipantPatch{{Participant: "a", Set: map[string]string{"public": "VISIBLE_SENTINEL", "private": "HOST_ONLY_SENTINEL"}}}
			effects.Groups = []CoordinatorGroup{{Name: "old-group", Participants: []string{"a", "b"}}}
			effects.SelfUpdates = []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"public"}, MaxUses: 1, ExpiresAt: f.clock.Now().Add(time.Second)}}
			request := participantPropose(t, f, s, "grant", effects)
			result := participantApply(t, f, request, "grant-decision")
			journalFailIf(t, !result.Applied, result)
			source := capturedCheckpoint(t, f.h)
			r, calls := authorityReserve(t, source)
			var callbacks atomic.Int32
			o := collaborationOptions{CollaborationOptions: recipeOptions()}
			o.Coordinator.Decisions = make(chan CoordinatorDecision)
			o.Coordinator.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
				callbacks.Add(1)
				return errors.New("replay")
			}
			o.Participants.MetadataVisibility = map[string]ParticipantVisibility{"public": {Participants: true}}
			o.Participants.GroupVisibility = map[string]ParticipantVisibility{"old-group": {Coordinator: true}}
			p, v := authoritySnapshot(t, r, o, []CheckpointPolicyRequirement{identity})
			withoutC5 := o
			withoutC5.Participants = nil
			_, err := r.stageAuthority(context.Background(), withoutC5, []CheckpointPolicyRequirement{identity})
			journalError(t, err, ErrCheckpointUnsupported)
			if len(v.Revoked) < 5 || calls.Load() != 3 || callbacks.Load() != 0 {
				t.Fatal("old capabilities survived or callbacks replayed", v.Revoked, calls.Load(), callbacks.Load())
			}
			var audience participantAudience
			foundScope := false
			for _, current := range v.Fresh {
				if current.Participant == "a" {
					audience = participantAudience{alias: "a", agentID: current.AgentID}
				}
				for _, operation := range current.Operations {
					if operation.Name == "read" {
						foundScope = true
						if operation.Scope == nil || operation.Scope.Resource != "document:current" || operation.Scope.Action != "read" || !operation.Granted || !checkpointDigestValid(operation.SchemaDigest) {
							t.Fatal("old scope authorized current tools", operation)
						}
					}
				}
			}
			view, err := p.view(audience)
			journalError(t, err, nil)
			encoded := string(documentJSON(t, view))
			if !foundScope || len(view.Groups) != 0 || strings.Contains(encoded, "HOST_ONLY_SENTINEL") || strings.Contains(encoded, "document:one") || strings.Contains(encoded, "supervisor-label") || strings.Contains(encoded, "VISIBLE_SENTINEL") != included || len(view.Metadata) != 1 || !included && view.Metadata[0].Values.State != "omitted" {
				t.Fatal("current audience projection", encoded, foundScope)
			}
			_, err = p.view(participantAudience{alias: "a", agentID: "old-or-model-selected"})
			journalError(t, err, ErrParticipantPolicy)
			coordinator, err := p.view(participantAudience{coordinator: true})
			journalError(t, err, nil)
			if len(coordinator.Groups) != 1 || coordinator.Groups[0].Name != "old-group" {
				t.Fatal("current coordinator visibility", coordinator)
			}
			if !bytes.Equal(documentJSON(t, v.Source), source.candidate.envelope.Payload) {
				t.Fatal("source/history changed")
			}
			if !included && (strings.Contains(p.data, "VISIBLE_SENTINEL") || strings.Contains(p.data, "HOST_ONLY_SENTINEL")) {
				t.Fatal("omission became genuine content")
			}
		})
	}
}

func TestCheckpointAuthorityActualExactDeliveryRecipients(t *testing.T) {
	t.Parallel()
	for _, claimed := range []bool{false, true} {
		t.Run(map[bool]string{false: "unclaimed", true: "dispatching"}[claimed], func(t *testing.T) {
			input := make(chan AssignedWork, 1)
			var f *assignedFixture
			hold, cancelHold := context.WithCancel(context.Background())
			backend := backendFunc(func(ctx context.Context, request Request, emit func(Event)) (Response, error) {
				if strings.Contains(request.Prompt, "private message") {
					ctx = hold
				}
				return toolSessionBackend(f.sessions).Run(ctx, request, emit)
			})
			f = newPipelineAssignedFixture(t, true, 2, collaborationOptions{Journal: &CheckpointJournalOptions{MaxBytes: 2 << 20, MaxRecordBytes: 16 << 10, MaxValidationBytes: 4 << 30, PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}}}, CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}}}, nil, backend)
			t.Cleanup(cancelHold)
			f.input = input
			sessions := f.start(t, "delivery", false)
			for _, session := range sessions {
				coordinatorFinishOnCleanup(t, session)
			}
			d := deliveryDecision(t, f, sessions, "approve")
			f.h.mu.Lock()
			d.Revision = f.h.peerRevisionLocked()
			f.h.peerDecisionLocked(d)
			f.h.mu.Unlock()
			collabEventually(t, func() bool { return len(deliveryFacts(t, f.h)) == 2 })
			if claimed {
				finishPeerSession(sessions["b"])
				s := collabReceive(t, f.sessions)
				coordinatorFinishOnCleanup(t, s)
				collabEventually(t, func() bool { return len(deliveryFacts(t, f.h)) == 3 })
			}
			source := capturedCheckpoint(t, f.h)
			r, calls := authorityReserve(t, source)
			_, v := authoritySnapshot(t, r, collaborationOptions{CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{StatusPolicy: rejectWorkPolicy}}}, authorityIdentities(t, source))
			want := "superseded"
			if claimed {
				want = "unresolved"
			}
			if len(v.Routes) != 1 || v.Routes[0].Disposition != want || calls.Load() != 3 {
				t.Fatal("delivery classification", v.Routes, calls.Load())
			}
			original := v.Routes[0].Delivery.Recipient
			if original.AgentID != f.agents[1].c.id || original.AssignmentID == "" || original.Epoch == 0 {
				t.Fatal("old recipient retargeted", original)
			}
			for _, fresh := range v.Fresh {
				if fresh.Participant == original.Participant && fresh.AgentID == original.AgentID {
					t.Fatal("fresh instance reused old identity")
				}
			}
		})
	}
}

func TestCheckpointAuthorityActualBuiltinsAndOmittedSchema(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"room", "connection", "review", "pipeline"} {
		t.Run(kind, func(t *testing.T) {
			o := collaborationOptions{CollaborationOptions: recipeOptions(), Journal: &CheckpointJournalOptions{}}
			o.Coordinator.Decisions = make(chan CoordinatorDecision)
			switch kind {
			case "room":
				o.Room = &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}}}
			case "connection", "review":
				o.Connection = &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}}
				if kind == "review" {
					zero := 0
					o.Connection.ReviewRevise = &ReviewReviseOptions{Author: "a", Reviewer: "b", MaxRevisions: &zero}
					o.Journal.PolicyRequirements = []CheckpointPolicyRequirement{{Kind: "review_revise", HostID: "review", Version: "v1"}}
				}
			case "pipeline":
				j := &CheckpointJournalOptions{}
				for _, kind := range []string{"pipeline_branch", "pipeline_join", "pipeline_status", "pipeline_transform"} {
					j.PolicyRequirements = append(j.PolicyRequirements, CheckpointPolicyRequirement{Kind: kind, HostID: kind, Version: "v1"})
				}
				o = recipePipelineOptions(recipePipeline(t, true), j)
				o.Coordinator.Decisions = make(chan CoordinatorDecision)
			}
			h, _ := recipePrepared(t, o)
			h.mu.Lock()
			err := h.startLocked()
			h.mu.Unlock()
			journalError(t, err, nil)
			source := capturedCheckpoint(t, h)
			r, calls := authorityReserve(t, source)
			p, v := authoritySnapshot(t, r, o, authorityIdentities(t, source))
			if v.Recipes == nil || calls.Load() != 3 || strings.Contains(p.data, "responsibility a") {
				t.Fatal("actual installed descriptor or omission lost", v.Recipes, calls.Load())
			}
			current := o
			current.Room, current.Connection, current.Pipeline, current.Journal = nil, nil, nil, nil
			_, err = r.stageAuthority(context.Background(), current, nil)
			journalError(t, err, ErrCheckpointUnsupported)
		})
	}
	if _, err := (checkpointAuthorityPlan{}).snapshot(); err == nil {
		t.Fatal("zero plan accepted")
	}
}

func TestCheckpointAuthorityPendingCoordinatorAndSupervisorStayData(t *testing.T) {
	t.Parallel()
	t.Run("coordinator", func(t *testing.T) {
		f := newParticipantJournalFixture(t, false, ParticipantOptions{}, nil, nil, &CheckpointJournalOptions{})
		s := f.start(t, "pending", "a")
		coordinatorFinishOnCleanup(t, s)
		request := participantPropose(t, f, s, "pending", CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"secret": "URI_OR_PAYLOAD_SENTINEL"}}}})
		source := capturedCheckpoint(t, f.h)
		r, calls := authorityReserve(t, source)
		p, v := authoritySnapshot(t, r, collaborationOptions{CollaborationOptions: f.h.options}, nil)
		found := false
		for _, record := range v.Source.Journal.Records {
			found = found || record.Coordinator != nil && record.Coordinator.Request.ID == request.ID && record.Coordinator.Phase == "admitted"
		}
		if !found || strings.Contains(p.data, "URI_OR_PAYLOAD_SENTINEL") || calls.Load() != 3 {
			t.Fatal("pending request executed or content disclosed", found, calls.Load())
		}
		_, err := r.stageAuthority(context.Background(), collaborationOptions{}, nil)
		journalError(t, err, ErrCheckpointUnsupported)
		assertPreparedCore(t, r.owner.core)
	})
	t.Run("supervisor", func(t *testing.T) {
		f := supervisorJournalFixture(t, SupervisorOptions{}, nil)
		s := f.start(t, "pending")
		peerPropose(t, s, "proposal", "b")
		finishPeerSession(s)
		call := collabReceive(t, f.calls)
		source := capturedCheckpoint(t, f.h)
		r, calls := authorityReserve(t, source)
		_, v := authoritySnapshot(t, r, collaborationOptions{CollaborationOptions: f.h.options}, nil)
		found := false
		for _, record := range v.Source.Journal.Records {
			found = found || record.Supervisor != nil && record.Supervisor.RequestID == call.request.Request.ID && record.Supervisor.Phase == "turn" && !record.Supervisor.SchedulingDone
		}
		if !found || calls.Load() != 3 {
			t.Fatal("pending original supervisor lost/replayed", found, calls.Load())
		}
		assertPreparedCore(t, r.owner.core)
	})
}

func TestCheckpointAuthorityOmittedRetryEvidenceAndBounds(t *testing.T) {
	t.Parallel()
	d := historyFixture(t, true)
	d.Features = checkpointRoleFeatures()
	for i := range d.Journal.Records {
		for _, c := range d.Journal.Records[i].Changes {
			if p := c.After.Participant; p != nil {
				p.Role, p.CatalogVersion, p.Operations = "participant", 1, []string{"report"}
			}
		}
	}
	proposal := checkpointFixture("proposal")
	proposal.ID = "proposal-a"
	proposal.Proposal.AssignmentID, proposal.Proposal.Epoch = "slot-a", 1
	historyAppend(t, &d, proposal)
	r, calls := authorityReserve(t, preparationSource(t, d))
	p, v := authoritySnapshot(t, r, collaborationOptions{}, nil)
	found := false
	for _, row := range v.Source.Records {
		if row.Proposal != nil {
			found = row.Proposal.RetryContent == "omitted_requires_reconciliation" && row.Proposal.Content.State == "absent"
		}
	}
	if !found || calls.Load() != 3 {
		t.Fatal("retry omission supplied authority", v.Source.Records, calls.Load())
	}
	if _, err := checkpointCopyData(v, 1); !errors.Is(err, ErrCheckpointLimit) {
		t.Fatal("stage copy budget ignored", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := r.stageAuthority(ctx, collaborationOptions{}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled stage accepted", err)
	}
	v.Source.Records = nil
	again, err := p.snapshot()
	journalError(t, err, nil)
	if len(again.Source.Records) == 0 {
		t.Fatal("caller discarded original retry evidence")
	}
}

func TestCheckpointAuthorityPendingFactoryWithUnknownSemanticsFailsBeforeCommit(t *testing.T) {
	t.Parallel()
	identities := []CheckpointPolicyRequirement{{Kind: "ownership_validator", HostID: "ownership", Version: "v1"}, {Kind: "status_policy", HostID: "status", Version: "v1"}}
	input := make(chan AssignedWork, 8)
	options := collaborationOptions{Journal: &CheckpointJournalOptions{MaxValidationBytes: 4 << 30, PolicyRequirements: identities}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}, Participants: &ParticipantOptions{}}}
	ownershipOptions(&options.CollaborationOptions)
	f := newPipelineAssignedFixture(t, true, 1, options, nil)
	f.input = input
	baseline := preparationRequest(t, capturedCheckpoint(t, f.h))
	baseline.Policies = identities
	prepared, _, err := new(CheckpointPreparation).Prepare(context.Background(), baseline)
	journalError(t, err, nil)
	t.Cleanup(func() { collabClose(t, prepared) })
	entered, release := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	t.Cleanup(func() {
		if once.CompareAndSwap(false, true) {
			close(release)
		}
	})
	var calls atomic.Int32
	journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
		calls.Add(1)
		close(entered)
		<-release
		return nil, errors.New("original factory return")
	}, Validate: func(context.Context, ReplacementCandidate) error { calls.Add(1000); return nil }}), nil)
	admitOwnershipWork(t, f, ownershipWork("original", "a"))
	s := collabReceive(t, f.sessions)
	coordinatorFinishOnCleanup(t, s)
	request := replacementRequest(t, f.h, "factory")
	receipt, err := f.h.RequestReplacement(context.Background(), request)
	journalError(t, err, nil)
	replacementApprove(t, f.h, receipt)
	collabDone(t, entered)
	source := capturedCheckpoint(t, f.h)
	d, err := checkpointDecodeDocument(source.candidate.envelope.Payload, checkpointReadLimits{})
	journalError(t, err, nil)
	found := false
	for _, record := range d.Journal.Records {
		found = found || record.ReplacementPreparation != nil
	}
	unknown := 0
	for _, row := range d.Records {
		if policy := row.Policy; policy != nil && policy.Configuration != nil {
			for _, requirement := range policy.Configuration.Requirements {
				if requirement.Identity == "unknown" {
					if !checkpointOneOf(requirement.Kind, "replacement_factory", "replacement_validator") {
						t.Fatal("unrelated unknown semantics mask H1 rejection", requirement)
					}
					unknown++
				}
			}
		}
	}
	pr := preparationRequest(t, source)
	pr.Policies = identities
	_, _, err = new(CheckpointPreparation).Prepare(context.Background(), pr)
	journalError(t, err, ErrCheckpointUnsupported)
	if !found || unknown != 2 || calls.Load() != 1 {
		t.Fatal("unknown factory semantics authorized replay", found, unknown, calls.Load())
	}
}
