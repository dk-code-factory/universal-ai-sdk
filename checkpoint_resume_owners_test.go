package agents

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckpointResumeMetadataOmissions(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, keys := range [][]string{nil, {"allowed"}} {
			t.Run(map[bool]string{false: "tools", true: "bridge"}[generic]+"/"+string(rune('0'+len(keys))), func(t *testing.T) {
				journal := &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "grant_validator", HostID: "grants", Version: "v1"}}, Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"metadata"}, MetadataKeys: keys}}}
				f := newParticipantJournalFixture(t, !generic, ParticipantOptions{}, func(o *CoordinatorOptions) {
					o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
				}, nil, journal)
				session := f.start(t, "metadata", "a")
				q := participantPropose(t, f, session, "patch", CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"allowed": "retained", "hidden": "omitted"}}}})
				journalFailIf(t, !participantApply(t, f, q, "decision").Applied, "source metadata not applied")
				source := capturedCheckpoint(t, f.h)
				var original checkpointContentValue
				for _, row := range checkpointPublicDocument(t, source).Records {
					if row.Metadata != nil && row.Metadata.Participant == "a" {
						original = row.Metadata.Values
					}
				}
				journalFailIf(t, !original.FieldsOmitted, "source did not retain omission")
				var policies atomic.Int32
				current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision), ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
					policies.Add(1)
					return errors.New("replayed grant policy")
				}}, Participants: &ParticipantOptions{}}}
				r, request, calls := resumeCandidates(t, source, current, generic)
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					collabClose(t, f.h)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err := r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				for _, row := range checkpointPublicDocument(t, capturedCheckpoint(t, h)).Records {
					if row.Metadata != nil && row.Metadata.Participant == "a" {
						journalFailIf(t, !reflect.DeepEqual(row.Metadata.Values, original), "metadata omission became empty", row.Metadata.Values)
					}
				}
				view, err := h.CoordinatorView()
				journalError(t, err, nil)
				journalFailIf(t, participantMetadata(view.Metadata, "a", "allowed") != "", "historical metadata bypassed current visibility")
				// Exercise the ordinary metadata producer with a fresh exact-key
				// patch. Deleting every known field cannot erase unknown fields.
				for _, values := range []map[string]string{{"allowed": "fresh"}, {}} {
					h.mu.Lock()
					err = h.checkpointCapabilityBatchLocked(func(s *Collaboration) error {
						return s.checkpointMetadataLocked("a", values, h.coordinator.revision+1)
					})
					if err == nil {
						h.coordinator.metadata["a"] = values
						h.coordinator.revision++
					}
					h.mu.Unlock()
					journalError(t, err, nil)
					for _, row := range checkpointPublicDocument(t, capturedCheckpoint(t, h)).Records {
						if row.Metadata != nil && row.Metadata.Participant == "a" {
							journalFailIf(t, row.Metadata.Values.State != "included" || !row.Metadata.Values.FieldsOmitted, "fresh patch fabricated complete metadata", row.Metadata.Values)
						}
					}
				}
				collabClose(t, h)
				journalFailIf(t, calls.Load() != 3 || policies.Load() != 0, "metadata recovery replayed policy")
			})
		}
	}
}

func TestCheckpointResumePublicReplacementConfiguration(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	replacements := ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
		calls.Add(1)
		return nil, errors.New("unexpected factory")
	}, Validate: func(context.Context, ReplacementCandidate) error { calls.Add(1); return nil }}
	options := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}}, Journal: &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "replacement_factory", HostID: "factory", Version: "v1"}, {Kind: "replacement_validator", HostID: "validator", Version: "v1"}}}}
	old, err := NewCheckpointCollaborationWithReplacements(context.Background(), options, replacements)
	journalError(t, err, nil)
	t.Cleanup(func() { collabClose(t, old) })
	pr := preparationRequest(t, capturedCheckpoint(t, old))
	pr.Policies = options.Journal.PolicyRequirements
	configuration := NewCheckpointRecoveryConfiguration(options, SupervisorOptions{})
	configured := configuration.WithReplacements(replacements)
	journalFailIf(t, configured.id == configuration.id || configuration.options.Replacements != nil, "sealed configuration mutated")
	prepared, _, err := new(CheckpointPreparation).PrepareRecovery(context.Background(), pr, configured)
	journalError(t, err, nil)
	collabClose(t, prepared)
	for _, field := range []string{"factory", "validator", "capacity"} {
		invalid := replacements
		switch field {
		case "factory":
			invalid.Factory = nil
		case "validator":
			invalid.Validate = nil
		case "capacity":
			invalid.MaxRequests = -1
		}
		_, err := NewCheckpointCollaborationWithReplacements(context.Background(), options, invalid)
		journalFailIf(t, err == nil, "invalid constructor callbacks or bounds accepted", field)
	}
	journalFailIf(t, calls.Load() != 0, "configuration executed replacement callbacks")
}

func TestCheckpointResumeActualMultiAssigneeReportsTimersAndCounts(t *testing.T) {
	t.Parallel()
	for _, mode := range []struct {
		name             string
		generic, replace bool
	}{{"tools", false, false}, {"bridge", true, false}, {"replaced_tools", false, true}, {"replaced_bridge", true, true}} {
		t.Run(mode.name, func(t *testing.T) {
			clock := manualClockForTest(t, time.Now())
			input := make(chan AssignedWork, 2)
			identities := []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}, {Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}
			o := collaborationOptions{Journal: &CheckpointJournalOptions{PolicyRequirements: identities, Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"reports", "work_messages"}}}}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: clock, Decisions: make(chan CoordinatorDecision)}, Participants: &ParticipantOptions{}, Delivery: &WorkDeliveryOptions{MaxActive: 1}, WorkLiveness: &WorkLivenessOptions{Clock: clock}, Limits: &CollaborationLimits{Clock: clock}}}
			ownershipOptions(&o.CollaborationOptions)
			o.Journal.Content.Reports.MaxBytes = 4096
			o.Journal.Content.WorkMessages.MaxBytes = 2048
			var candidate *Agent
			var factories, validators atomic.Int32
			if mode.replace {
				o.Replacements = &ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
					factories.Add(1)
					return candidate, nil
				}, Validate: func(context.Context, ReplacementCandidate) error { validators.Add(1); return nil }}
				o.Journal.PolicyRequirements = append(o.Journal.PolicyRequirements, CheckpointPolicyRequirement{Kind: "replacement_factory", HostID: "factory", Version: "v1"}, CheckpointPolicyRequirement{Kind: "replacement_validator", HostID: "replacement-validator", Version: "v1"})
			}
			f := newPipelineAssignedFixture(t, true, 2, o, nil)
			f.input = input
			if mode.replace {
				candidate = replacementCandidate(t, f, "a", true)
			}
			work := assignedInput("multi", false)
			work.Assignments[1].Supervisor = true
			input <- work
			journalFailIf(t, !collabReceive(t, f.h.AssignedAdmissions()).Admitted, "multi admission rejected")
			sessions := map[string]collaborationToolSession{}
			for range 2 {
				select {
				case s := <-f.sessions:
					sessions[s.request.Participant] = s
				case <-time.After(3 * time.Second):
					t.Fatal("source did not execute both assignments", f.h.Snapshot())
				}
			}
			_, err := assignedReport(t, sessions["a"], "progress", "original-report")
			journalError(t, err, nil)
			collabReceive(t, f.h.WorkStatusResults())
			if mode.replace {
				record, err := f.h.RequestReplacement(context.Background(), replacementRequest(t, f.h, "replace-a"))
				journalError(t, err, nil)
				replacementApprove(t, f.h, record)
				result := replacementAwait(t, f.h, "replace-a", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
				journalFailIf(t, !result.Applied, "source replacement failed", result)
				assertNoOwnershipSession(t, f)
			}
			input <- assignedInput("pending", false)
			journalFailIf(t, !collabReceive(t, f.h.AssignedAdmissions()).Admitted, "pending admission rejected")
			source := capturedCheckpoint(t, f.h)
			original := f.h.Snapshot()
			var policies atomic.Int32
			current := o.CollaborationOptions
			current.Work, current.Control = nil, nil
			assigned := *current.AssignedWork
			assigned.Work, assigned.Proposals = nil, nil
			assigned.StatusPolicy = func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
				policies.Add(1)
				return WorkStatusDecision{}, errors.New("replayed status")
			}
			current.AssignedWork = &assigned
			ownership := *current.WorkOwnership
			ownership.Validate = func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error {
				policies.Add(1000)
				return errors.New("replayed ownership")
			}
			current.WorkOwnership = &ownership
			var replacements *ReplacementOptions
			if mode.replace {
				replacements = &ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
					policies.Add(10000)
					return nil, errors.New("replayed factory")
				}, Validate: func(context.Context, ReplacementCandidate) error {
					policies.Add(100000)
					return errors.New("replayed validator")
				}}
			}
			r, request, calls := resumeCandidates(t, source, CheckpointCollaborationOptions{CollaborationOptions: current}, mode.generic, replacements)
			observed := resumeObserveAtomicSnapshot(t, r.owner.core, 3, 2)
			request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				collabClose(t, f.h)
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
			})
			_, err = r.Resume(context.Background(), request)
			journalError(t, err, nil)
			observed()
			h := r.owner.core
			s := h.Snapshot()
			journalFailIf(t, len(s.Participants) != 3 || len(s.AssignedWork) != 2 || len(s.Recovery.BlockedWork) != 2 || len(s.WorkLiveness) != len(original.WorkLiveness) || s.Limits.Accepted != original.Limits.Accepted || s.Limits.InFlight != original.Limits.InFlight, "original owner import incomplete", s)
			journalFailIf(t, len(s.AssignedWork[0].Reports) != 1 || len(s.AssignedWork[0].Results) != 1 || s.AssignedWork[0].Reports[0].ID != original.AssignedWork[0].Reports[0].ID, "report history lost", s.AssignedWork[0])
			if mode.replace {
				journalFailIf(t, len(s.Replacements) != 1 || s.Replacements[0].Preparation.RequestID != original.Replacements[0].Preparation.RequestID || s.Replacements[0].CandidateAgentID != original.Replacements[0].CandidateAgentID || !s.Replacements[0].Applied, "replacement owner history lost", s.Replacements)
				_, err := h.RequestReplacement(context.Background(), original.Replacements[0].Preparation.Request)
				journalError(t, err, ErrWorkUnresolved)
				_, err = h.ReplacementAgent(original.Replacements[0].Preparation.Request.ID)
				journalError(t, err, ErrWorkUnresolved)
			}
			for i, work := range s.AssignedWork {
				journalFailIf(t, len(work.History) != len(original.AssignedWork[i].History), "retired slots lost", work)
				for j, a := range work.Assignments {
					old := original.AssignedWork[i].Assignments[j]
					journalFailIf(t, a.AssignmentID != old.AssignmentID || a.AgentID != old.AgentID || a.Epoch != old.Epoch || a.Supervisor != old.Supervisor || !a.ContinuationBlocked, "original slot retargeted", a)
				}
			}
			for _, timer := range s.WorkLiveness {
				journalFailIf(t, timer.Armed || !timer.Retired || timer.LogicalOutstanding, "historical timer armed", timer)
			}
			workFence := false
			for i, fence := range s.WorkOwnership.Fences {
				for _, work := range s.AssignedWork {
					if work.WorkID != fence.WorkID {
						continue
					}
					workFence = workFence || fence.AssignmentID == ""
					_, err := h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: fmt.Sprint("historical-reconcile-", i), Revision: h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: work.WorkID, FenceID: fence.ID, Revision: work.Revision, FenceRevision: fence.Revision, Outcome: "abandoned", Reason: "ordinary reconciliation cannot dispose imported history"}}})
					journalError(t, err, ErrWorkOwnership)
				}
			}
			journalFailIf(t, !workFence || policies.Load() != 0, "historical fence reached current validator")
			capturedCheckpoint(t, h)
			collabClose(t, h)
			journalFailIf(t, calls.Load() != 3 || policies.Load() != 0, "historical execution replayed", calls.Load(), policies.Load())
			journalFailIf(t, mode.replace && (factories.Load() != 1 || validators.Load() != 1), "original replacement callbacks replayed")
		})
	}
}

func TestCheckpointResumeCoordinatorHistory(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, state := range []string{"pending", "accept", "revise"} {
			t.Run(fmt.Sprint(generic, "/", state), func(t *testing.T) {
				f := coordinatorJournalFixture(t, !generic, nil, &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"work_messages"}}}})
				session := f.start(t, "history", "a")
				coordinatorFinishOnCleanup(t, session)
				peerPropose(t, session, "original", "b")
				q := collabReceive(t, f.h.CoordinatorRequests())
				d := coordinatorDecisionFor(q, "original-decision", state)
				if state != "pending" {
					if state == "revise" {
						d.Guidance = "original guidance"
					}
					f.decisions <- d
					journalFailIf(t, !coordinatorResultFor(t, f.h, d.ID).Applied, "source decision rejected")
					if state == "accept" {
						finishPeerSession(session)
						fallback := collabReceive(t, f.sessions)
						finishPeerSession(fallback)
						collabEventually(t, func() bool { return f.h.Snapshot().Peers.Routes[0].State == "completed" })
					} else {
						collabEventually(t, func() bool { return len(deliveryFacts(t, f.h)) >= 2 })
					}
				}
				source := capturedCheckpoint(t, f.h)
				original := f.h.Snapshot()
				options := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}}}
				r, request, calls := resumeCandidates(t, source, options, generic)
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					collabClose(t, f.h)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err := r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				snapshot := h.Snapshot()
				journalFailIf(t, len(snapshot.Coordinator.Records) != 1 || len(snapshot.Peers.Routes) != 1, "canonical coordination history missing", snapshot.Coordinator, snapshot.Peers)
				restored := snapshot.Coordinator.Records[0]
				journalFailIf(t, restored.Request.ID != q.ID || restored.Request.RootID != q.RootID || restored.Request.Proposal.AgentID != q.Proposal.AgentID || restored.Request.Proposal.TaskID != q.Proposal.TaskID || restored.Request.Revision != q.Revision || !restored.Request.Deadline.Equal(q.Deadline) || restored.State != original.Coordinator.Records[0].State, "original request identity/state changed", restored)
				journalFailIf(t, len(restored.Decisions) != len(original.Coordinator.Records[0].Decisions) || snapshot.Peers.Routes[0].State != original.Peers.Routes[0].State || len(snapshot.Peers.Routes[0].Deliveries) != len(original.Peers.Routes[0].Deliveries), "decision or delivery history lost")
				for i, delivery := range snapshot.Peers.Routes[0].Deliveries {
					old := original.Peers.Routes[0].Deliveries[i]
					journalFailIf(t, delivery.ID != old.ID || delivery.AgentID != old.AgentID || delivery.TaskID != old.TaskID || delivery.State != old.State || delivery.SenderTaskID != old.SenderTaskID || delivery.Content != old.Content, "original delivery changed", delivery, old)
				}
				select {
				case output := <-h.CoordinatorResults():
					t.Fatal("historical result replayed", output)
				default:
				}
				retry := d
				retry.Kind = "accept"
				h.coordinatorDecision(retry)
				result := collabReceive(t, h.CoordinatorResults())
				journalFailIf(t, result.Applied || !errors.Is(result.Err, ErrWorkUnresolved), "old request regained authority", result)
				journalFailIf(t, len(h.Snapshot().Coordinator.Records[0].Decisions) != len(restored.Decisions), "rejection rewrote historical request")
				capturedCheckpoint(t, h)
				collabClose(t, h)
				journalFailIf(t, calls.Load() != 3, "coordination history replayed execution", calls.Load())
			})
		}
	}
}

func TestCheckpointResumePeerDeliveryAndLostEvidence(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, mode := range []string{"waiting", "delivered", "dispatching", "lost_evidence"} {
			t.Run(fmt.Sprint(generic, "/", mode), func(t *testing.T) {
				input := make(chan AssignedWork, 1)
				options := CollaborationOptions{Peers: &PeerOptions{}, AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}}
				journal := &CheckpointJournalOptions{MaxBytes: 2 << 20, MaxRecordBytes: 16 << 10, MaxValidationBytes: 4 << 30, PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}}, Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"work_messages"}}}}
				f := newPipelineAssignedFixture(t, true, 2, collaborationOptions{CollaborationOptions: options, Journal: journal}, nil)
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
				if mode == "delivered" {
					_, err := assignedTool(t, sessions["b"], "peer", map[string]any{"action": "receive"})
					journalError(t, err, nil)
				} else if mode == "dispatching" {
					finishPeerSession(sessions["b"])
					fallback := collabReceive(t, f.sessions)
					coordinatorFinishOnCleanup(t, fallback)
				}
				source := capturedCheckpoint(t, f.h)
				original := f.h.Snapshot().Peers.Routes[0]
				if mode == "lost_evidence" {
					output, err := assignedTool(t, sessions["b"], "peer", map[string]any{"action": "receive"})
					journalError(t, err, nil)
					journalFailIf(t, len(output.(PeerToolResult).Deliveries) != 1, "post-cut delivery did not occur")
					journalFailIf(t, deliveryFacts(t, f.h)[2].Phase != "delivered", "post-cut effect was not observed in old runtime")
				}
				var policies atomic.Int32
				current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, AssignedWork: &AssignedWorkOptions{StatusPolicy: func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
					policies.Add(1)
					return WorkStatusDecision{}, errors.New("replayed status policy")
				}}}}
				r, request, calls := resumeCandidates(t, source, current, generic)
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					collabClose(t, f.h)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err := r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				snapshot := h.Snapshot()
				journalFailIf(t, len(snapshot.Peers.Routes) != 1 || len(snapshot.Peers.Decisions) != 1 || len(snapshot.Peers.Routes[0].Deliveries) != 1, "canonical peer owners lost", snapshot.Peers)
				restored := snapshot.Peers.Routes[0]
				journalFailIf(t, restored.Proposal.ProposalID != original.Proposal.ProposalID || restored.Proposal.AgentID != original.Proposal.AgentID || restored.Proposal.TaskID != original.Proposal.TaskID || restored.Proposal.Content != original.Proposal.Content || restored.State != original.State, "original routing changed", restored, original)
				got, want := restored.Deliveries[0], original.Deliveries[0]
				journalFailIf(t, got.ID != want.ID || got.TaskID != want.TaskID || got.AgentID != want.AgentID || got.AssignmentID != want.AssignmentID || got.Epoch != want.Epoch || got.SenderAssignmentID != want.SenderAssignmentID || got.SenderEpoch != want.SenderEpoch || got.State != want.State || got.Mode != want.Mode || got.Content != want.Content, "original delivery changed", got, want)
				if mode == "lost_evidence" {
					journalFailIf(t, got.State != "waiting", "lost post-cut result invented settlement")
				}
				capturedCheckpoint(t, h)
				h.mu.Lock()
				h.peerDecisionLocked(d) // Identical historical retry emits nothing.
				retry := d
				retry.ID += "-new"
				h.peerDecisionLocked(retry)
				h.mu.Unlock()
				result := collabReceive(t, h.PeerReceipts())
				journalFailIf(t, !errors.Is(result.Err, ErrWorkUnresolved) || result.State != "decision_rejected", "old peer authority restored", result)
				journalFailIf(t, len(h.Snapshot().Peers.Routes[0].Decisions) != len(restored.Decisions), "historical route changed on rejection")
				collabClose(t, h)
				journalFailIf(t, calls.Load() != 3 || policies.Load() != 0, "delivery or policy replayed", calls.Load(), policies.Load())
			})
		}
	}
}

func TestCheckpointResumeNarrowedWorkLimits(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, expired := range []bool{false, true} {
			t.Run(fmt.Sprint(generic, "/expired=", expired), func(t *testing.T) {
				clock := manualClockForTest(t, manualClockTestTime)
				entered, finish, backend := ownerBlockedBackend(nil)
				f := newExecutionLimitFixture(t, backend, func(o *CollaborationOptions, _ *Options) {
					o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 5, MaxTotalNativeAttempts: 10, MaxClaimRecords: 12, MaxRepairsPerRoot: 4, WorkTimeout: 10 * time.Second, CoordinationTimeout: 6 * time.Second}
					o.Delivery = &WorkDeliveryOptions{MaxActive: 1}
				}, !generic, &CheckpointJournalOptions{})
				t.Cleanup(finish)
				journalFailIf(t, !f.admit(t, "original").Admitted, "source admission rejected")
				collabReceive(t, entered)
				f.h.mu.Lock()
				w := f.h.byID["original"]
				reserved := &collaborationIntentRequest{context: w.context, work: w, intent: collaborationNativeIntent{kind: "repair", lease: w.lease, correlation: w.row.Correlation}}
				err := f.h.prepareNativeLimitLocked(reserved)
				if err == nil {
					err = f.h.limits.recordRepairLocked("original", "root", "repair", "participant", manualClockTestTime.Add(8*time.Second), clock.Now())
				}
				f.h.mu.Unlock()
				journalError(t, err, nil)
				journalFailIf(t, !f.admit(t, "pending").Admitted, "source pending admission rejected")
				original := f.h.Snapshot().Limits
				source := capturedCheckpoint(t, f.h)
				fresh := make(chan Work, 1)
				current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Work: fresh, Delivery: &WorkDeliveryOptions{MaxActive: 1}, Limits: &CollaborationLimits{Clock: clock, MaxNativeAttempts: 3, MaxTotalNativeAttempts: 8, MaxClaimRecords: 8, MaxRepairsPerRoot: 2, WorkTimeout: 4 * time.Second, CoordinationTimeout: 2 * time.Second}}}
				r, request, calls := resumeCandidates(t, source, current, generic)
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					_ = f.h.Stop()
					finish()
					collabClose(t, f.h)
					if expired {
						journalError(t, clock.Advance(11*time.Second), nil)
					}
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err = r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				snapshot := h.Snapshot()
				limits := snapshot.Limits
				journalFailIf(t, limits.Accepted != original.Accepted || limits.Reserved != original.Reserved || limits.InFlight != original.InFlight || len(limits.Work) != 2 || len(snapshot.Recovery.BlockedWork) != 2, "original counts reset", limits)
				for _, work := range limits.Work {
					journalFailIf(t, work.Effective.MaxNativeAttempts != 3 || work.Effective.MaxTotalNativeAttempts != 8 || work.Effective.MaxClaimRecords != 8 || work.Effective.MaxRepairsPerRoot != 2 || work.Effective.WorkTimeout != 4*time.Second || work.Effective.CoordinationTimeout != 2*time.Second || !work.Deadline.Equal(manualClockTestTime.Add(4*time.Second)), "current work limits were not installed", work)
					for _, attempt := range work.Attempts {
						journalFailIf(t, attempt.Deadline.After(work.Deadline), "claim deadline widened", attempt)
					}
					for _, root := range work.Roots {
						journalFailIf(t, !root.Deadline.Equal(manualClockTestTime.Add(4*time.Second)) || len(root.Repairs) != 1, "root deadline restarted or history reset", root)
					}
				}
				journalFailIf(t, limits.Work[0].Attempts[1].TaskID != "" || limits.Work[0].Attempts[1].State != "reserved", "unaccepted original attempt invented settlement")
				recaptured := capturedCheckpoint(t, h)
				_, err = checkpointStageHistory(recaptured.Payload(), checkpointReadLimits{})
				journalError(t, err, nil)
				read := checkpointPublicDocument(t, recaptured)
				_, staged := lifetimeStaged(t, read, clock.Now(), checkpointRecoveryBounds{})
				journalFailIf(t, staged.Counts.Work[0].Effective.MaxNativeAttempts != 3 || !reflect.DeepEqual(snapshot.Recovery.Source.Payload(), source.Payload()), "recapture lost narrowed limits or changed original source")
				for index, observation := range read.Journal.Records {
					if observation.Recovery == nil {
						continue
					}
					journalError(t, checkpointValidateRecovery(observation, read.Journal.Records[:index]), nil)
					forgedOrigin, err := checkpointCopyData(observation, 1<<20)
					journalError(t, err, nil)
					for _, change := range forgedOrigin.Changes {
						if change.After.Work != nil {
							change.After.Work.State = "failed"
							break
						}
					}
					journalError(t, checkpointValidateRecovery(forgedOrigin, read.Journal.Records[:index]), ErrCheckpointInvalid)
					for _, change := range observation.Changes {
						if change.After.Limit == nil {
							continue
						}
						journalError(t, checkpointLifetimeHistory(change), ErrCheckpointInvalid)
						journalError(t, checkpointLifetimeHistory(change, true), nil)
						for _, mutation := range []string{"widen", "reset", "task", "root"} {
							if change.After.Limit.Lifetime.Work[0].WorkID != "original" {
								continue
							}
							copied, err := checkpointCopyData(*change.After, 1<<20)
							journalError(t, err, nil)
							forged := change
							forged.After = &copied
							v := forged.After.Limit.Lifetime
							switch mutation {
							case "widen":
								v.Effective.MaxNativeAttempts = 6
							case "reset":
								v.Accepted = 0
							case "task":
								v.Work[0].Attempts[0].TaskID = "retargeted"
							case "root":
								v.Work[0].Roots[0].Repairs = nil
							}
							journalError(t, checkpointLifetimeHistory(forged, true), ErrCheckpointInvalid, mutation)
						}
					}
				}
				fresh <- Work{ID: "fresh", Assignee: "worker", Goal: "fresh intake"}
				journalFailIf(t, !collabReceive(t, h.Admissions()).Admitted, "fresh intake failed after narrowing")
				limits = h.Snapshot().Limits
				journalFailIf(t, len(limits.Work) != 3 || !limits.Work[2].Deadline.Equal(clock.Now().Add(4*time.Second)) || !limits.Work[0].Deadline.Equal(manualClockTestTime.Add(4*time.Second)), "fresh intake reset the original deadline", limits)
				capturedCheckpoint(t, h)
				collabClose(t, h)
				journalFailIf(t, calls.Load() != 3 || len(f.team.Ledger().Entries()) != 1, "historical native work or accounting replayed", calls.Load())
			})
		}
	}
}

func TestCheckpointResumeNarrowedTerminalWorkKeepsOutcome(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint(generic), func(t *testing.T) {
			clock := manualClockForTest(t, manualClockTestTime)
			f := newExecutionLimitFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				return Response{Text: "original answer"}, nil
			}), func(o *CollaborationOptions, _ *Options) {
				o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 5, WorkTimeout: 10 * time.Second}
			}, !generic, &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"reports"}}}})
			journalFailIf(t, !f.admit(t, "completed").Admitted, "source admission rejected")
			original := collabReceive(t, f.h.Outcomes())
			collabEventually(t, func() bool { return f.h.Snapshot().Limits.Work[0].Retired })
			source := capturedCheckpoint(t, f.h)
			current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Limits: &CollaborationLimits{Clock: clock, MaxNativeAttempts: 3, MaxTotalNativeAttempts: 8, MaxClaimRecords: 8, MaxRepairsPerRoot: 2, WorkTimeout: 4 * time.Second, CoordinationTimeout: 2 * time.Second}}}
			r, request, calls := resumeCandidates(t, source, current, generic)
			request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				collabClose(t, f.h)
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
			})
			_, err := r.Resume(context.Background(), request)
			journalError(t, err, nil)
			h := r.owner.core
			snapshot := h.Snapshot()
			journalFailIf(t, snapshot.Limits.Work[0].Effective.MaxNativeAttempts != 3 || snapshot.Limits.Accepted != 1 || !snapshot.Limits.Work[0].Retired || !snapshot.Limits.Work[0].Deadline.Equal(manualClockTestTime.Add(4*time.Second)), "terminal limits changed usage or retirement", snapshot.Limits)
			journalFailIf(t, snapshot.Work[0].Outcome == nil || snapshot.Work[0].Outcome.Outcome.Result.TaskID != original.Outcome.Result.TaskID || snapshot.Work[0].Outcome.Outcome.Result.Text != original.Outcome.Result.Text || snapshot.Work[0].Outcome.Outcome.Result.Cost.RunID != original.Outcome.Result.Cost.RunID, "terminal outcome changed", snapshot.Work[0].Outcome, original.Outcome)
			capturedCheckpoint(t, h)
			collabClose(t, h)
			journalFailIf(t, calls.Load() != 3 || len(f.team.Ledger().Entries()) != 1, "terminal import replayed work or accounting")
		})
	}
}

func TestCheckpointResumeNarrowedLegacyDeadlineDoesNotRepeat(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint(generic), func(t *testing.T) {
			entered, finish, backend := ownerBlockedBackend(nil)
			_, agent := collaborationFixture(t, backend)
			input := make(chan Work, 1)
			old := newRuntimeJournalTest(t, CollaborationOptions{Work: input, WorkTimeout: 10 * time.Second}, &CheckpointJournalOptions{})
			t.Cleanup(finish)
			attachTest(t, old, "a", agent)
			input <- Work{ID: "legacy", Assignee: "a", Goal: "original"}
			collabReceive(t, entered)
			source := capturedCheckpoint(t, old)
			var expected checkpointTimestamp
			for _, row := range checkpointPublicDocument(t, source).Records {
				if row.Work != nil {
					expected, _ = checkpointTime(checkpointStampTime(row.Work.Deadline).Add(-6 * time.Second))
				}
			}
			for round := range 2 {
				options := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{WorkTimeout: 4 * time.Second}}
				if round != 0 {
					options.WorkOwnership = &WorkOwnershipOptions{}
				}
				r, request, calls := resumeCandidates(t, source, options, generic)
				previous := old
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					_ = previous.Stop()
					finish()
					collabClose(t, previous)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err := r.Resume(context.Background(), request)
				journalError(t, err, nil)
				old = r.owner.core
				source = capturedCheckpoint(t, old)
				for _, row := range checkpointPublicDocument(t, source).Records {
					if row.Work != nil {
						journalFailIf(t, row.Work.Deadline != expected || row.Work.TimeoutNanoseconds != int64(4*time.Second), "legacy narrowing repeated or its basis was lost", row.Work)
					}
				}
				journalFailIf(t, calls.Load() != 3, "legacy import replayed work")
			}
			collabClose(t, old)
		})
	}
}

func TestCheckpointResumePendingPurePeerHistory(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, mode := range []string{"pending", "rejected", "lost_evidence"} {
			t.Run(fmt.Sprint(generic, "/", mode), func(t *testing.T) {
				input := make(chan AssignedWork, 1)
				options := CollaborationOptions{Peers: &PeerOptions{MaxPending: 1}, AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}}
				journal := &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}}, Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"work_messages"}}}}
				f := newPipelineAssignedFixture(t, !generic, 2, collaborationOptions{CollaborationOptions: options, Journal: journal}, nil)
				f.input = input
				sessions := f.start(t, "pending-peer", false)
				for _, session := range sessions {
					coordinatorFinishOnCleanup(t, session)
				}
				_, err := assignedTool(t, sessions["a"], "peer", map[string]any{"action": "propose", "key": "pending", "recipients": []string{"b"}, "content": "original pending message"})
				journalError(t, err, nil)
				proposal := collabReceive(t, f.h.PeerProposals())
				decide := func(kind string) {
					f.h.mu.Lock()
					decision := PeerDecision{ID: "old-decision", WorkID: proposal.WorkID, ProposalID: proposal.ProposalID, Kind: kind, Revision: f.h.peerRevisionLocked()}
					if kind == "approve" {
						decision.Recipients = []string{"b"}
					}
					f.h.peerDecisionLocked(decision)
					f.h.mu.Unlock()
					result := collabReceive(t, f.h.PeerReceipts())
					journalError(t, result.Err, nil)
				}
				if mode == "rejected" {
					decide("reject")
				}
				original := f.h.Snapshot().Peers.Routes[0]
				f.h.mu.Lock()
				route := f.h.peers.byID[proposal.ProposalID]
				owner := route.checkpoint
				route.checkpoint = nil
				f.h.mu.Unlock()
				_, err = f.h.CaptureCheckpoint(context.Background())
				f.h.mu.Lock()
				route.checkpoint = owner
				f.h.mu.Unlock()
				journalFailIf(t, !errors.Is(err, ErrCheckpointUnsupported), "capture certified a missing original proposal owner", err)
				source := capturedCheckpoint(t, f.h)
				if mode == "lost_evidence" {
					decide("approve")
					collabEventually(t, func() bool {
						routes := f.h.Snapshot().Peers.Routes
						return len(routes[0].Deliveries) == 1 && routes[0].Deliveries[0].State == "waiting"
					})
					output, err := assignedTool(t, sessions["b"], "peer", map[string]any{"action": "receive"})
					journalError(t, err, nil)
					journalFailIf(t, len(output.(PeerToolResult).Deliveries) != 1, "post-cut delivery did not occur")
				}
				older := documentCodec(t, checkpointReadLimits{})
				older.schema.features = checkpointTimeFeatures()
				_, err = older.decode(bytes.NewReader(source.Bytes()))
				journalFailIf(t, !errors.Is(err, ErrCheckpointUnsupported), "old reader did not reject explicit recovery feature", err)
				var policies atomic.Int32
				current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, AssignedWork: &AssignedWorkOptions{StatusPolicy: func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
					policies.Add(1)
					return WorkStatusDecision{}, errors.New("replayed status policy")
				}}}}
				r, request, calls := resumeCandidates(t, source, current, generic)
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					collabClose(t, f.h)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				receipt, err := r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				snapshot := h.Snapshot()
				journalFailIf(t, len(snapshot.Peers.Routes) != 1 || snapshot.Peers.Routes[0].Proposal.ProposalID != proposal.ProposalID, "original pending peer owner disappeared", snapshot.Peers)
				got := snapshot.Peers.Routes[0]
				journalFailIf(t, !reflect.DeepEqual(got.Proposal, original.Proposal) || got.State != original.State || len(got.Deliveries) != 0, "original pending identity or state changed", got, original)
				wantPending := 1
				if mode == "rejected" {
					wantPending = 0
				}
				journalFailIf(t, h.peers.pending != wantPending || h.peers.historicalPending != wantPending || h.peers.options.MaxPending != 1, "original pending quota reset")
				retry, err := r.Resume(context.Background(), request)
				journalError(t, err, nil)
				journalFailIf(t, !reflect.DeepEqual(receipt, retry), "pending import retry changed receipt")
				ledger := len(f.team.Ledger().Entries())
				capturedCheckpoint(t, h)
				collabClose(t, h)
				journalFailIf(t, len(f.team.Ledger().Entries()) != ledger || policies.Load() != 0, "pending import changed accounting or ran a policy")
				preparedOutputClosed(t, h.PeerProposals())
				preparedOutputClosed(t, h.PeerReceipts())
				journalFailIf(t, calls.Load() != 3, "pending proposal replayed native, operation, or validation", calls.Load())
			})
		}
	}
}

func TestCheckpointPeerProposalReservesTerminalBeforeOutput(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint(generic), func(t *testing.T) {
			input := make(chan AssignedWork, 1)
			o := collaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}}, Journal: &CheckpointJournalOptions{MaxRecordBytes: 8192, Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"work_messages"}}, WorkMessages: CheckpointContentBounds{MaxBytes: 6000}}}}
			f := newPipelineAssignedFixture(t, !generic, 2, o, nil)
			f.input = input
			sessions := f.start(t, "bounded-proposal", false)
			for _, session := range sessions {
				coordinatorFinishOnCleanup(t, session)
			}
			_, err := assignedTool(t, sessions["a"], "peer", map[string]any{"action": "propose", "key": "oversized", "recipients": []string{"b"}, "content": strings.Repeat("x", 5000)})
			journalFailIf(t, !errors.Is(err, ErrCheckpointLimit), "admitted proposal without room for original terminal update", err)
			journalFailIf(t, len(f.h.Snapshot().Peers.Routes) != 0, "failed admission retained route")
			select {
			case <-f.h.PeerProposals():
				t.Fatal("failed admission emitted proposal")
			default:
			}
			capturedCheckpoint(t, f.h)
		})
	}
}

func TestCheckpointResumeHistoricalControlAndTerminalError(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"legacy", "assigned", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			var old *Collaboration
			var finish func()
			options := CollaborationOptions{}
			if mode == "legacy" {
				entered, release, backend := ownerBlockedBackend(nil)
				_, a := collaborationFixture(t, backend)
				input := make(chan Work, 1)
				old = newRuntimeJournalTest(t, CollaborationOptions{Work: input}, &CheckpointJournalOptions{})
				attachTest(t, old, "a", a)
				t.Cleanup(release)
				finish = release
				input <- Work{ID: "old", Assignee: "a", Goal: "old"}
				collabReceive(t, entered)
			} else {
				input := make(chan AssignedWork, 1)
				options.AssignedWork = &AssignedWorkOptions{StatusPolicy: rejectWorkPolicy}
				sourceOptions := options
				sourceOptions.AssignedWork = &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}
				f := newPipelineAssignedFixture(t, true, 2, collaborationOptions{CollaborationOptions: sourceOptions, Journal: &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}}}}, nil)
				f.input, old = input, f.h
				for _, s := range f.start(t, "old", false) {
					coordinatorFinishOnCleanup(t, s)
				}
				finish = func() {}
				if mode == "cancelled" {
					f.control <- CollaborationControl{CancelWorkID: "old"}
					collabReceive(t, old.AssignedOutcomes())
				}
			}
			source := capturedCheckpoint(t, old)
			control := make(chan CollaborationControl)
			options.Control = control
			r, request, _ := resumeCandidates(t, source, CheckpointCollaborationOptions{CollaborationOptions: options}, false)
			request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				_ = old.Stop()
				finish()
				collabClose(t, old)
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
			})
			_, err := r.Resume(context.Background(), request)
			journalError(t, err, nil)
			h := r.owner.core
			before := h.Snapshot()
			if mode == "cancelled" {
				for _, row := range checkpointPublicDocument(t, source).Records {
					if row.Work != nil {
						journalFailIf(t, before.AssignedWork[0].Err == nil || checkpointClassifyError(before.AssignedWork[0].Err) != row.Work.Error, "terminal error classification was lost")
					}
				}
			}
			for _, id := range []string{"old", "barrier"} {
				select {
				case control <- CollaborationControl{CancelWorkID: id}:
				case <-time.After(time.Second):
					t.Fatal("control intake stopped", h.Err())
				}
			}
			after := h.Snapshot()
			journalFailIf(t, after.Err != nil || len(after.Recovery.BlockedWork) != len(before.Recovery.BlockedWork) || !reflect.DeepEqual(before.AssignedWork, after.AssignedWork) || !reflect.DeepEqual(before.Work, after.Work), "ordinary control changed blocked history", after.Err)
			capturedCheckpoint(t, h)
		})
	}
}
