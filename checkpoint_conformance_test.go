package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Inspect only bytes returned by the public capture/read APIs. The private DTO
// gives these assertions field names without bypassing public validation.
func checkpointPublicDocument(t *testing.T, c *Checkpoint) checkpointStateDocument {
	t.Helper()
	read, err := ReadCheckpoint(bytes.NewReader(c.Bytes()), CheckpointReadLimits{})
	journalError(t, err, nil)
	journalFailIf(t, read.ArtifactDigest() != c.ArtifactDigest(), "read changed artifact")
	var d checkpointStateDocument
	journalError(t, json.Unmarshal(read.Payload(), &d), nil)
	return d
}

func checkpointPublicTransactionRows(d checkpointStateDocument) map[string]checkpointStateRecord {
	rows := map[string]checkpointStateRecord{}
	for _, r := range d.Records {
		switch r.Kind {
		case "metadata", "group", "grant", "participant", "decision", "delivery":
			rows[r.Kind+":"+r.ID] = r
		}
	}
	return rows
}

func checkpointPublicDecision(t *testing.T, d checkpointStateDocument, id string) checkpointCoordinatorDecision {
	t.Helper()
	for _, r := range d.Journal.Records {
		if r.CoordinatorDecision != nil && r.CoordinatorDecision.DecisionID == id {
			return *r.CoordinatorDecision
		}
	}
	t.Fatal("missing public decision", id)
	return checkpointCoordinatorDecision{}
}

func TestCheckpointConformanceAtomicCoordinator(t *testing.T) {
	t.Parallel()
	for _, prebound := range []bool{false, true} {
		for _, reject := range []bool{false, true} {
			t.Run(map[bool]string{false: "generic/", true: "prebound/"}[prebound]+map[bool]string{false: "accepted", true: "rejected"}[reject], func(t *testing.T) {
				entered, release := make(chan error, 1), make(chan struct{})
				var once sync.Once
				var calls atomic.Int32
				var h *Collaboration
				f := coordinatorJournalFixture(t, prebound, func(o *CoordinatorOptions) {
					// Capturing and validating both held snapshots is part of this
					// atomicity check; allow race-instrumented parallel execution.
					o.Timeout = 10 * time.Second
					o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, d CoordinatorDecision) error {
						calls.Add(1)
						c, err := h.CaptureCheckpoint(ctx)
						if err == nil {
							_, err = ReadCheckpoint(bytes.NewReader(c.Bytes()), CheckpointReadLimits{})
						}
						select {
						case entered <- err:
						case <-ctx.Done():
							return ctx.Err()
						}
						select {
						case <-release:
						case <-ctx.Done():
							return ctx.Err()
						}
						d.Effects.Metadata[0].Values["role"] = "validator-copy"
						if reject {
							return errors.New("HOST_VALIDATOR_SECRET")
						}
						return nil
					}
				}, &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: []string{"role"}}}})
				h = f.h
				t.Cleanup(func() { once.Do(func() { close(release) }) })
				s := f.start(t, "public-atomic", "a")
				coordinatorFinishOnCleanup(t, s)
				peerPropose(t, s, "proposal", "b")
				q := collabReceive(t, h.CoordinatorRequests())
				d := coordinatorDecisionFor(q, "public-decision", "accept")
				d.Reason = "DECISION_REASON_SECRET"
				d.Effects = CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"role": "reviewer", "private": "METADATA_SECRET"}}}, Groups: []CoordinatorGroup{{Name: "approved", Participants: []string{"a", "b"}}}, Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}, Membership: []CoordinatorMembership{{Participant: "c", Detach: true}}}
				before := capturedCheckpoint(t, h)
				old := checkpointPublicDocument(t, before)
				f.decisions <- d
				journalError(t, collabReceive(t, entered), nil)
				held := checkpointPublicDocument(t, capturedCheckpoint(t, h))
				journalFailIf(t, !reflect.DeepEqual(checkpointPublicTransactionRows(old), checkpointPublicTransactionRows(held)), "partial transaction during validation")
				for _, r := range held.Journal.Records {
					journalFailIf(t, r.CoordinatorDecision != nil, "decision published before validator returned")
					journalFailIf(t, r.PeerDecision != nil, "routing published before validator returned")
				}
				once.Do(func() { close(release) })
				result := coordinatorResultFor(t, h, d.ID)
				journalFailIf(t, result.Applied == reject || (result.Err != nil) != reject, result)
				c := capturedCheckpoint(t, h)
				after := checkpointPublicDocument(t, c)
				fact := checkpointPublicDecision(t, after, d.ID)
				expected := checkpointProjectRevision(q.Revision)
				journalFailIf(t, fact.Expected != expected || fact.Observed != expected || fact.Applied == reject, "decision read set", fact)
				if reject {
					journalFailIf(t, fact.Disposition != "rejected" || fact.Resulting != expected || len(fact.Effects) != 0 || len(fact.Recipients) != 0 || !reflect.DeepEqual(checkpointPublicTransactionRows(old), checkpointPublicTransactionRows(after)), "rejection changed owners", fact)
				} else {
					journalFailIf(t, fact.Disposition != "applied" || fact.Resulting == expected || len(fact.Effects) < 4 || len(fact.Recipients) != 1 || fact.Recipients[0].AgentID != q.Proposal.Candidates[0].AgentID, "accepted cut", fact)
					journalFailIf(t, fact.Resulting != checkpointProjectRevision(h.Snapshot().Coordinator.Revision), "wrong resulting read set")
					kinds := map[string]bool{}
					for _, ref := range fact.Effects {
						found := false
						for _, r := range after.Journal.Records {
							for _, change := range r.Changes {
								if row := change.After; row != nil && row.Kind == ref.Kind && row.ID == ref.ID && row.Version == ref.Version {
									found, kinds[ref.Kind] = true, true
								}
							}
						}
						journalFailIf(t, !found, "missing exact effect reference", ref)
					}
					for _, kind := range []string{"metadata", "group", "grant", "participant"} {
						journalFailIf(t, !kinds[kind], "missing owner in accepted cut", kind)
					}
					metadata, group, grant, retired, routing := false, false, false, false, false
					for _, row := range after.Records {
						if row.Metadata != nil && row.Metadata.Participant == "a" {
							metadata = bytes.Contains(scalarJSON(t, row.Metadata.Values), []byte("reviewer"))
						}
						group = group || row.Group != nil && row.Group.Name == "approved" && reflect.DeepEqual(row.Group.Participants, []string{"a", "b"})
						grant = grant || row.Grant != nil && row.Grant.Participant == "b" && reflect.DeepEqual(row.Grant.Operations, []string{"peer"})
						retired = retired || row.Participant != nil && row.Participant.Participant == "c" && row.Participant.Retired && !row.Participant.Current
					}
					for _, r := range after.Journal.Records {
						if route := r.PeerDecision; route != nil && route.ID == d.ID {
							routing = route.ProposalID == q.Proposal.ProposalID && reflect.DeepEqual(route.Recipients, fact.Recipients) && route.Expected == expected && len(route.DeliveryIDs) == 1
						}
					}
					journalFailIf(t, !metadata || !group || !grant || !retired || !routing, "incomplete all-new cut", metadata, group, grant, retired, routing)
				}
				for _, secret := range []string{"HOST_VALIDATOR_SECRET", "DECISION_REASON_SECRET", "METADATA_SECRET", "validator-copy"} {
					journalFailIf(t, bytes.Contains(c.Bytes(), []byte(secret)), "private text retained", secret)
				}
				// Public outputs and validator inputs are independent of this artifact.
				result.Decision.Effects.Metadata[0].Values["role"] = "result-copy"
				baseline, digest := c.Bytes(), c.ArtifactDigest()
				for range 3 {
					read := checkpointPublicDocument(t, c)
					read.Records[0].ID = "mutated-copy"
					payload, raw, header := c.Payload(), c.Bytes(), c.Header()
					payload[0], raw[0], header.RequiredFeatures[0] = 'x', 'x', "changed"
					header.Content.Categories[0] = "changed"
					header.Content.MetadataKeys[0] = "changed"
				}
				journalFailIf(t, !bytes.Equal(c.Bytes(), baseline) || c.ArtifactDigest() != digest || calls.Load() != 1 || !reflect.DeepEqual(checkpointPublicDocument(t, c), after), "readback mutated artifact or invoked validator")
				journalFailIf(t, !reflect.DeepEqual(checkpointPublicDocument(t, before), old), "later decision changed older artifact")
			})
		}
	}
}

func TestCheckpointConformanceMetadataAllowlist(t *testing.T) {
	t.Parallel()
	for _, prebound := range []bool{false, true} {
		for _, mode := range []string{"off", "empty", "allowlist"} {
			t.Run(map[bool]string{false: "generic/", true: "prebound/"}[prebound]+mode, func(t *testing.T) {
				journal := &CheckpointJournalOptions{}
				if mode != "off" {
					journal.Content.Policy.Categories = []string{"metadata"}
				}
				if mode == "allowlist" {
					journal.Content.Policy.MetadataKeys = []string{"allowed"}
				}
				f := newParticipantJournalFixture(t, prebound, ParticipantOptions{}, func(o *CoordinatorOptions) {
					o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
				}, nil, journal)
				s := f.start(t, "metadata-content", "a")
				coordinatorFinishOnCleanup(t, s)
				effects := CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"allowed": "METADATA_ALLOWED_SENTINEL", "blocked": "METADATA_BLOCKED_SENTINEL"}}}}
				q := participantPropose(t, f, s, "metadata", effects)
				journalFailIf(t, !participantApply(t, f, q, "metadata-decision").Applied, "metadata not applied")
				c := capturedCheckpoint(t, f.h)
				d := checkpointPublicDocument(t, c)
				journalFailIf(t, bytes.Contains(c.Bytes(), []byte("METADATA_BLOCKED_SENTINEL")) || bytes.Contains(c.Bytes(), []byte("METADATA_ALLOWED_SENTINEL")) != (mode == "allowlist"), "metadata policy ignored")
				found := false
				for _, r := range d.Records {
					if r.Metadata != nil && r.Metadata.Participant == "a" {
						v := r.Metadata.Values
						if mode == "off" {
							journalFailIf(t, v.State != "omitted" || len(v.Metadata) != 0, "content-off metadata", v)
						} else {
							want := 0
							if mode == "allowlist" {
								want = 1
							}
							journalFailIf(t, v.State != "included" || !v.FieldsOmitted || len(v.Metadata) != want, "metadata field selection", v)
						}
						found = true
					}
				}
				journalFailIf(t, !found, "metadata owner omitted")
				effects.Patches[0].Set["allowed"] = "caller-copy"
				journalFailIf(t, !reflect.DeepEqual(checkpointPublicDocument(t, c), d), "caller changed retained metadata")
			})
		}
	}
}

func TestCheckpointConformanceGrantAuthority(t *testing.T) {
	t.Parallel()
	for _, prebound := range []bool{false, true} {
		t.Run(map[bool]string{false: "generic", true: "prebound"}[prebound], func(t *testing.T) {
			var policies, tools, models atomic.Int32
			f := newParticipantJournalFixture(t, prebound, ParticipantOptions{}, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { policies.Add(1); return nil }
			}, func(ch chan<- collaborationToolSession) Backend {
				backend := toolSessionBackend(ch)
				return backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
					models.Add(1)
					return backend.Run(ctx, r, emit)
				})
			}, &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"handoff", "metadata", "reports", "work_messages"}}}}, scopedTestOperation(t, func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
				tools.Add(1)
				return "PRIVATE_TOOL_RETURN", nil
			}))
			s := f.start(t, "authority", "a")
			coordinatorFinishOnCleanup(t, s)
			q := participantPropose(t, f, s, "grant", accessEffect(f, "a", "read", "document:one"))
			journalFailIf(t, !participantApply(t, f, q, "grant-decision").Applied, "grant not applied")
			_, err := executeRead(s)
			journalError(t, err, nil)
			c := capturedCheckpoint(t, f.h)
			d := checkpointPublicDocument(t, c)
			grant := f.h.Snapshot().ParticipantPolicy.Grants[0]
			found := false
			for _, r := range d.Records {
				if g := r.Grant; g != nil && g.ID == grant.ID {
					found = g.State == "active" && g.NeedsRebind && g.Uses == 1 && g.AgentID == grant.AgentID && g.RequestID == q.ID
				}
			}
			journalFailIf(t, !found, "missing inert original grant")
			journalError(t, f.h.RevokeHostAccess(grant.ID), nil)
			before := f.h.Snapshot()
			policyCalls, toolCalls, modelCalls := policies.Load(), tools.Load(), models.Load()
			for range 3 {
				decoded := checkpointPublicDocument(t, c)
				journalFailIf(t, !reflect.DeepEqual(decoded, d), "read changed historical authority")
			}
			journalFailIf(t, policies.Load() != policyCalls || tools.Load() != toolCalls || models.Load() != modelCalls || !reflect.DeepEqual(f.h.Snapshot().ParticipantPolicy, before.ParticipantPolicy), "readback executed or restored authority")
			_, err = executeRead(s)
			journalError(t, err, ErrHostAccess)
			journalFailIf(t, tools.Load() != 1 || bytes.Contains(c.Bytes(), []byte("PRIVATE_TOOL_RETURN")), "read restored access or saved private callback output")
		})
	}
}

func TestCheckpointConformanceReportContent(t *testing.T) {
	t.Parallel()
	for _, category := range []string{"off", "reports", "work_messages"} {
		t.Run(category, func(t *testing.T) {
			var calls atomic.Int32
			var categories []string
			if category != "off" {
				categories = []string{category}
			}
			f, input := statusFixture(t, categories, func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
				calls.Add(1)
				return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted, Reason: "STATUS_REASON_SENTINEL"}, errors.New("PRIVATE_STATUS_ERROR")
			})
			sessions := statusStart(t, f, input, "content")
			for _, s := range sessions {
				coordinatorFinishOnCleanup(t, s)
			}
			f.h.hostWorkProposal(WorkStatusProposal{WorkID: "content", Key: "report", Kind: "completion", Content: "REPORT_SENTINEL", Revision: roomStatus(t, f, "content").Revision})
			journalFailIf(t, collabReceive(t, f.h.WorkStatusResults()).State != "rejected", "host error accepted")
			c := capturedCheckpoint(t, f.h)
			d := checkpointPublicDocument(t, c)
			for sentinel, enabled := range map[string]bool{"REPORT_SENTINEL": category == "reports", "shared goal": category == "work_messages", "STATUS_REASON_SENTINEL": category == "work_messages", "PRIVATE_STATUS_ERROR": false} {
				journalFailIf(t, bytes.Contains(c.Bytes(), []byte(sentinel)) != enabled, "wrong content policy", sentinel, category)
			}
			for range 3 {
				journalFailIf(t, !reflect.DeepEqual(checkpointPublicDocument(t, c), d), "report changed on read")
			}
			journalFailIf(t, calls.Load() != 1, "read invoked status policy")
		})
	}
}

func TestCheckpointConformanceHandoffContent(t *testing.T) {
	t.Parallel()
	for _, content := range []bool{false, true} {
		t.Run(map[bool]string{false: "off", true: "handoff"}[content], func(t *testing.T) {
			f := checkpointReplacementFixture(t, content)
			candidate := replacementCandidate(t, f, "a", true)
			var factories, validators atomic.Int32
			journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { factories.Add(1); return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { validators.Add(1); return nil }}), nil)
			req := replacementRequest(t, f.h, "content-handoff")
			req.Material = HandoffMaterial{Summary: "HANDOFF_SUMMARY_SENTINEL", Artifacts: []HandoffArtifact{{ID: "artifact", Reference: "https://invalid.test/HANDOFF_REFERENCE_SENTINEL"}}}
			rec, err := f.h.RequestReplacement(context.Background(), req)
			journalError(t, err, nil)
			replacementApprove(t, f.h, rec)
			result := replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			journalFailIf(t, !result.Applied, result)
			c := capturedCheckpoint(t, f.h)
			d := checkpointPublicDocument(t, c)
			for _, sentinel := range []string{"HANDOFF_SUMMARY_SENTINEL", "HANDOFF_REFERENCE_SENTINEL"} {
				journalFailIf(t, bytes.Contains(c.Bytes(), []byte(sentinel)) != content, "wrong handoff policy", sentinel)
			}
			journalFailIf(t, bytes.Contains(c.Bytes(), []byte(rec.Preparation.Digest)), "private digest retained")
			before := f.h.ReplacementSnapshot()
			for range 3 {
				journalFailIf(t, !reflect.DeepEqual(checkpointPublicDocument(t, c), d), "handoff changed on read")
			}
			journalFailIf(t, factories.Load() != 1 || validators.Load() != 1 || !reflect.DeepEqual(before, f.h.ReplacementSnapshot()), "readback reran replacement")
		})
	}
}

func TestCheckpointConformancePrivateNativeState(t *testing.T) {
	t.Parallel()
	for _, content := range []bool{false, true} {
		t.Run(map[bool]string{false: "off", true: "all"}[content], func(t *testing.T) {
			var categories []string
			if content {
				categories = []string{"handoff", "metadata", "reports", "work_messages"}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			input := make(chan Work, 1)
			h, err := NewCheckpointCollaboration(ctx, CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Work: input}, Journal: &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: categories}}}})
			journalError(t, err, nil)
			t.Cleanup(func() { _ = h.Close() })
			var models, callbacks atomic.Int32
			op := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
				callbacks.Add(1)
				return "NATIVE_CALLBACK_SENTINEL", nil
			})
			op.Description = "NATIVE_TOOL_DESCRIPTION_SENTINEL"
			tools, err := h.Tools("p", op)
			journalError(t, err, nil)
			directory := t.TempDir()
			team, err := New(Options{Backend: backendFunc(func(_ context.Context, request Request, _ func(Event)) (Response, error) {
				if request.Agent.Instructions != "NATIVE_INSTRUCTIONS_SENTINEL" || request.Agent.Native["resume_id"] != "NATIVE_RESUME_SENTINEL" || request.Agent.Native["api_key"] != "NATIVE_CREDENTIAL_SENTINEL" {
					t.Error("private native configuration not installed")
				}
				models.Add(1)
				return Response{Text: "PUBLIC_MODEL_RESULT", Accounting: testAccounting()}, nil
			}), Agents: map[string]AgentConfig{"native": {Provider: Codex, Instructions: "NATIVE_INSTRUCTIONS_SENTINEL", Directory: directory, Native: map[string]any{"resume_id": "NATIVE_RESUME_SENTINEL", "api_key": "NATIVE_CREDENTIAL_SENTINEL"}, Tools: tools, OnInput: func(context.Context, string) (string, error) { callbacks.Add(1); return "NATIVE_INPUT_SENTINEL", nil }}}, Prices: testPrices()})
			journalError(t, err, nil)
			t.Cleanup(func() { _ = team.Close() })
			a, err := team.Start(ctx, "native")
			journalError(t, err, nil)
			journalError(t, h.Attach("p", a), nil)
			input <- Work{ID: "native-privacy", Assignee: "p", Goal: "PUBLIC_WORK_GOAL"}
			journalFailIf(t, !collabReceive(t, h.Admissions()).Admitted, "native privacy admission")
			journalError(t, collabReceive(t, h.Outcomes()).Outcome.Err, nil)
			close(input)
			collabDone(t, h.Done())
			c := capturedCheckpoint(t, h)
			for _, secret := range []string{"NATIVE_INSTRUCTIONS_SENTINEL", "NATIVE_RESUME_SENTINEL", "NATIVE_CREDENTIAL_SENTINEL", "NATIVE_TOOL_DESCRIPTION_SENTINEL", "NATIVE_CALLBACK_SENTINEL", "NATIVE_INPUT_SENTINEL", directory} {
				journalFailIf(t, bytes.Contains(c.Bytes(), []byte(secret)), "native private state retained", secret)
			}
			journalFailIf(t, bytes.Contains(c.Bytes(), []byte("PUBLIC_WORK_GOAL")) != content || bytes.Contains(c.Bytes(), []byte("PUBLIC_MODEL_RESULT")) != content, "explicit content missing")
			for range 3 {
				checkpointPublicDocument(t, c)
			}
			journalFailIf(t, models.Load() != 1 || callbacks.Load() != 0 || len(team.Ledger().Entries()) != 1, "readback executed native code")
		})
	}
}
