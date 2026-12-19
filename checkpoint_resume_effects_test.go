package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Retain the actual pre-effect durable cut, let the old owner perform its
// external mutation, then deliberately recover without its later evidence.
func TestCheckpointResumeCallbackEvidenceLoss(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, kind := range []string{"status", "factory", "validator", "grant", "ownership"} {
			t.Run(fmt.Sprint(generic, "/", kind), func(t *testing.T) {
				entered, wait := make(chan struct{}), make(chan struct{})
				var once sync.Once
				finish := func() { once.Do(func() { close(wait) }) }
				var effects, replay atomic.Int32
				held := func() { close(entered); <-wait; effects.Add(1) }
				input := make(chan AssignedWork, 1)
				decisions := make(chan CoordinatorDecision, 8)
				o := collaborationOptions{Journal: &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}, {Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Decisions: decisions}, Participants: &ParticipantOptions{}}}
				ownershipOptions(&o.CollaborationOptions)
				var candidate *Agent
				if kind == "status" {
					o.AssignedWork.StatusPolicy = func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
						held()
						return WorkStatusDecision{Revision: s.Revision}, nil
					}
				} else if kind == "ownership" {
					o.WorkOwnership.Validate = func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { held(); return nil }
				} else if kind == "grant" {
					o.Coordinator.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { held(); return nil }
					o.Journal.PolicyRequirements = append(o.Journal.PolicyRequirements, CheckpointPolicyRequirement{Kind: "grant_validator", HostID: "grant", Version: "v1"})
				} else {
					o.Replacements = &ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
						if kind == "factory" {
							held()
						}
						return candidate, nil
					}, Validate: func(context.Context, ReplacementCandidate) error {
						if kind == "validator" {
							held()
						}
						return nil
					}}
					o.Journal.PolicyRequirements = append(o.Journal.PolicyRequirements, CheckpointPolicyRequirement{Kind: "replacement_factory", HostID: "factory", Version: "v1"}, CheckpointPolicyRequirement{Kind: "replacement_validator", HostID: "validator", Version: "v1"})
				}
				f := newPipelineAssignedFixture(t, !generic, 2, o, nil)
				f.input = input
				t.Cleanup(finish)
				sessions := f.start(t, "effect", false)
				for _, s := range sessions {
					coordinatorFinishOnCleanup(t, s)
				}
				decisionID := ""
				ownershipDone := make(chan error, 1)
				switch kind {
				case "status":
					_, err := assignedReport(t, sessions["a"], "progress", "held-status")
					journalError(t, err, nil)
				case "ownership":
					tx := WorkTransaction{ID: "ownership-effect", Revision: f.h.Snapshot().WorkOwnership.Revision, Dependencies: []WorkDependency{{Dependent: "future", Prerequisite: "effect"}}}
					go func() {
						result, err := f.h.ApplyWorkTransaction(context.Background(), tx)
						if err == nil && !result.Applied {
							err = errors.New("post-cut ownership was not applied")
						}
						ownershipDone <- err
					}()
				case "grant":
					peerPropose(t, sessions["a"], "grant", "b")
					q := collabReceive(t, f.h.CoordinatorRequests())
					d := coordinatorDecisionFor(q, "grant-effect", "accept")
					d.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer", "coordinate", "participant", "work"}}}
					decisionID = d.ID
					decisions <- d
				default:
					candidate = replacementCandidate(t, f, "a", !generic)
					record, err := f.h.RequestReplacement(context.Background(), replacementRequest(t, f.h, "held-replacement"))
					journalError(t, err, nil)
					replacementApprove(t, f.h, record)
				}
				collabDone(t, entered)
				source := capturedCheckpoint(t, f.h)
				finish()
				switch kind {
				case "status":
					collabReceive(t, f.h.WorkStatusResults())
				case "ownership":
					journalError(t, collabReceive(t, ownershipDone), nil)
				case "grant":
					journalFailIf(t, !coordinatorResultFor(t, f.h, decisionID).Applied, "post-cut grant was not applied")
				default:
					journalFailIf(t, !replacementAwait(t, f.h, "held-replacement", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil }).Applied, "post-cut replacement was not applied")
				}
				journalFailIf(t, effects.Load() != 1, "post-cut callback did not mutate external state")
				trap := func() error { replay.Add(1); return errors.New("historical callback replay") }
				current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, Participants: &ParticipantOptions{}, AssignedWork: &AssignedWorkOptions{StatusPolicy: func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
					return WorkStatusDecision{}, trap()
				}}, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return trap() }}}}
				if kind == "grant" {
					current.Coordinator.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return trap() }
				}
				var replacements *ReplacementOptions
				if o.Replacements != nil {
					replacements = &ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return nil, trap() }, Validate: func(context.Context, ReplacementCandidate) error { return trap() }}
				}
				r, request, calls := resumeCandidates(t, source, current, generic, replacements)
				ledger := 0
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					collabClose(t, f.h)
					ledger = len(f.team.Ledger().Entries())
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err := r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				journalFailIf(t, len(h.Snapshot().Recovery.BlockedWork) != 1, "old work became runnable")
				journalFailIf(t, !reflect.DeepEqual(h.Snapshot().Recovery.Source.Payload(), source.Payload()), "lost original cut")
				capturedCheckpoint(t, h)
				collabClose(t, h)
				journalFailIf(t, replay.Load() != 0 || calls.Load() != 3 || effects.Load() != 1 || len(f.team.Ledger().Entries()) != ledger, "old callback/native/accounting replayed", replay.Load(), calls.Load())
				preparedOutputClosed(t, h.CoordinatorRequests())
				preparedOutputClosed(t, h.CoordinatorResults())
				preparedOutputClosed(t, h.WorkStatusResults())
			})
		}
	}
}

func TestCheckpointResumeWrappedEffectEvidenceLoss(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint(generic), func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			finish := func() { once.Do(func() { close(release) }) }
			var effects, replay atomic.Int32
			journal := CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}, {Kind: "ownership_validator", HostID: "ownership", Version: "v1"}, {Kind: "grant_validator", HostID: "grant", Version: "v1"}}}
			f := checkpointEffectFixture(t, func(context.Context) (string, error) {
				close(entered)
				<-release
				effects.Add(1)
				return "actual external result", nil
			}, journal)
			t.Cleanup(finish)
			admitOwnershipWork(t, f, ownershipWork("effect", "a"))
			session := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, session)
			checkpointEffectGrant(t, f, session)
			returned := make(chan error, 1)
			go func() { _, err := checkpointEffectCall(session); returned <- err }()
			select {
			case <-entered:
			case err := <-returned:
				t.Fatal("wrapped effect admission", err)
			case <-time.After(3 * time.Second):
				t.Fatal("wrapped effect did not enter")
			}
			source := capturedCheckpoint(t, f.h)
			original := f.h.Snapshot().WorkOwnership.Effects
			journalFailIf(t, len(original) != 1 || original[0].Settled, "source did not capture running wrapped effect")
			original[0].Key = "" // D1 never captures the wrapper's private idempotency key.
			finish()
			journalError(t, collabReceive(t, returned), nil)
			journalFailIf(t, effects.Load() != 1 || !f.h.Snapshot().WorkOwnership.Effects[0].Settled, "real post-cut effect did not settle")
			finishPeerSession(session)
			trap := func() error { replay.Add(1); return errors.New("wrapped history policy replay") }
			current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision), ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return trap() }}, Participants: &ParticipantOptions{}, AssignedWork: &AssignedWorkOptions{StatusPolicy: func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
				return WorkStatusDecision{}, trap()
			}}, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return trap() }}}}
			r, request, calls := resumeCandidates(t, source, current, generic)
			ledger := 0
			request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				collabClose(t, f.h)
				ledger = len(f.team.Ledger().Entries())
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
			})
			_, err := r.Resume(context.Background(), request)
			journalError(t, err, nil)
			h := r.owner.core
			journalFailIf(t, !reflect.DeepEqual(h.Snapshot().WorkOwnership.Effects, original), "old-cut effect evidence changed", h.Snapshot().WorkOwnership.Effects)
			capturedCheckpoint(t, h)
			collabClose(t, h)
			journalFailIf(t, effects.Load() != 1 || replay.Load() != 0 || calls.Load() != 3 || len(f.team.Ledger().Entries()) != ledger, "wrapped effect/native/accounting replayed")
			preparedOutputClosed(t, h.CoordinatorResults())
		})
	}
}

func TestCheckpointResumeNarrowedEffectHistory(t *testing.T) {
	t.Parallel()
	f := checkpointEffectFixture(t, func(ctx context.Context) (string, error) {
		for i := 0; i < 10; i++ {
			if _, err := RunCollaborationEffect(ctx, fmt.Sprint("distinct-effect-", i), func(context.Context) (string, error) { return "completed", nil }); err != nil {
				return "failed", err
			}
		}
		return "completed", nil
	}, CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}, {Kind: "ownership_validator", HostID: "ownership", Version: "v1"}, {Kind: "grant_validator", HostID: "grant", Version: "v1"}}})
	admitOwnershipWork(t, f, ownershipWork("effects", "a"))
	session := collabReceive(t, f.sessions)
	coordinatorFinishOnCleanup(t, session)
	checkpointEffectGrant(t, f, session)
	_, err := checkpointEffectCall(session)
	journalError(t, err, nil)
	source := capturedCheckpoint(t, f.h)
	journalFailIf(t, len(f.h.Snapshot().WorkOwnership.Effects) != 11, "actual distinct effects missing")
	finishPeerSession(session)
	current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision), ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }}, Participants: &ParticipantOptions{}, AssignedWork: &AssignedWorkOptions{StatusPolicy: rejectWorkPolicy}, WorkOwnership: &WorkOwnershipOptions{MaxHistory: 8, Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}}}
	r, request, _ := resumeCandidates(t, source, current, false)
	request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
		collabClose(t, f.h)
		return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
	})
	_, err = r.Resume(context.Background(), request)
	journalError(t, err, ErrWorkLimit)
	journalFailIf(t, len(r.owner.core.Snapshot().Work) != 0, "over-limit effects published")
}

func TestCheckpointResumeLivenessEvidenceLoss(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		for _, handler := range []bool{false, true} {
			t.Run(fmt.Sprint(generic, "/handler=", handler), func(t *testing.T) {
				entered, wait := make(chan struct{}), make(chan struct{})
				var once sync.Once
				finish := func() { once.Do(func() { close(wait) }) }
				var effects, replay atomic.Int32
				f, clock := checkpointTimerFixture(t, !generic, func(o *collaborationOptions) {
					o.Journal.PolicyRequirements = []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}, {Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}
					if handler {
						o.WorkLiveness.Handler = func(context.Context, WorkEscalation) error { close(entered); <-wait; effects.Add(1); return nil }
						o.Journal.PolicyRequirements = append(o.Journal.PolicyRequirements, CheckpointPolicyRequirement{Kind: "liveness_handler", HostID: "handler", Version: "v1"})
					}
				})
				t.Cleanup(finish)
				initial := checkpointTimerStart(t, f, "timer-effect")
				checkpointTimerInitialDone(t, f, initial)
				var ping collaborationToolSession
				if handler {
					livenessTick(f.h, clock, 100*time.Millisecond)
					ping = collabReceive(t, f.sessions)
					coordinatorFinishOnCleanup(t, ping)
					livenessTick(f.h, clock, 50*time.Millisecond)
					collabDone(t, entered)
					collabEventually(t, func() bool { return livenessRow(t, f.h, "timer-effect", "a").Pings[0].Accepted })
				}
				originalPings := livenessRow(t, f.h, "timer-effect", "a").Pings
				source := capturedCheckpoint(t, f.h)
				if handler {
					finish()
					collabEventually(t, func() bool { return checkpointHandlers(t, f.h)[0].Physical.Settled })
				} else {
					livenessTick(f.h, clock, 100*time.Millisecond)
					ping = collabReceive(t, f.sessions) // Actual post-cut native reminder reached Backend.
					coordinatorFinishOnCleanup(t, ping)
					_, err := assignedReport(t, ping, "progress", "post-cut-reminder-effect")
					journalError(t, err, nil)
					collabReceive(t, f.h.WorkStatusResults())
					effects.Add(1)
				}
				_ = f.h.Stop()
				finishPeerSession(ping)
				collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
				current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: clock, Decisions: make(chan CoordinatorDecision)}, Participants: &ParticipantOptions{}, AssignedWork: &AssignedWorkOptions{StatusPolicy: func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
					replay.Add(1)
					return WorkStatusDecision{}, errors.New("replayed status")
				}}, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { replay.Add(1); return nil }}, WorkLiveness: livenessOptions(clock)}}
				if handler {
					current.WorkLiveness.Handler = func(context.Context, WorkEscalation) error { replay.Add(1); return nil }
				}
				r, request, calls := resumeCandidates(t, source, current, generic)
				request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					collabClose(t, f.h)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err := r.Resume(context.Background(), request)
				journalError(t, err, nil)
				h := r.owner.core
				journalFailIf(t, !h.Snapshot().WorkLiveness[0].Retired, "import rearmed old timer")
				if handler {
					got, original := h.Snapshot().WorkLiveness[0].Pings[0], originalPings[0]
					journalFailIf(t, !got.Accepted || got.TaskID != original.TaskID || got.Correlation != original.Correlation || got.AgentID != original.AgentID || got.AssignmentID != original.AssignmentID || got.AnnouncementTaskID != original.AnnouncementTaskID || got.Epoch != original.Epoch || got.State != original.State, "known ping attribution or acceptance was lost", got, original)
				}
				livenessTick(h, clock, time.Second)
				capturedCheckpoint(t, h)
				collabClose(t, h)
				journalFailIf(t, effects.Load() != 1 || replay.Load() != 0 || calls.Load() != 3, "liveness effect replayed")
				preparedOutputClosed(t, h.WorkPingReceipts())
				preparedOutputClosed(t, h.WorkEscalations())
			})
		}
	}
}
