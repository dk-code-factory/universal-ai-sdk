package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func continuationFixture(t *testing.T, generic, assigned bool, validate func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error, backend Backend, adjust ...func(*CollaborationOptions)) (*Collaboration, *Orchestrator, *atomic.Int32, *atomic.Int32) {
	return continuationFixtureCut(t, generic, assigned, validate, backend, nil, adjust...)
}

func continuationFixtureCut(t *testing.T, generic, assigned bool, validate func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error, backend Backend, cut func(*Collaboration), adjust ...func(*CollaborationOptions)) (*Collaboration, *Orchestrator, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	t.Cleanup(finish)
	effects := new(atomic.Int32)
	var first sync.Once
	oldBackend := backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
		first.Do(func() { close(entered) })
		select {
		case <-release:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		effects.Add(1)
		return Response{Text: "old result", Accounting: testAccounting()}, nil
	})
	identities := []CheckpointPolicyRequirement{{Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}
	o := CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}}
	for _, f := range adjust {
		f(&o)
	}
	if o.WorkLiveness != nil && o.WorkLiveness.Handler != nil {
		identities = append(identities, CheckpointPolicyRequirement{Kind: "liveness_handler", HostID: "handler", Version: "v1"})
	}
	var old *Collaboration
	var oldTeam *Orchestrator
	if assigned {
		input := make(chan AssignedWork, 1)
		o.AssignedWork = &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}
		identities = append(identities, CheckpointPolicyRequirement{Kind: "status_policy", HostID: "status", Version: "v1"})
		f := newPipelineAssignedFixture(t, true, 1, collaborationOptions{Journal: &CheckpointJournalOptions{PolicyRequirements: identities}, CollaborationOptions: o}, nil, oldBackend)
		old, oldTeam = f.h, f.team
		input <- AssignedWork{ID: "original", Goal: "secret old goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "secret old responsibility"}}}
		collabReceive(t, old.AssignedAdmissions())
	} else {
		input := make(chan Work, 1)
		o.Work = input
		old = newRuntimeJournalTest(t, o, &CheckpointJournalOptions{PolicyRequirements: identities})
		var agent *Agent
		oldTeam, agent = collaborationFixture(t, oldBackend)
		attachTest(t, old, "a", agent)
		input <- Work{ID: "original", Assignee: "a", Goal: "secret old goal"}
	}
	collabDone(t, entered)
	if cut != nil {
		cut(old)
	}
	source := capturedCheckpoint(t, old)
	finish()
	collabEventually(t, func() bool { return len(oldTeam.Ledger().Entries()) >= 1 })
	current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{Validate: validate}}}
	if assigned {
		current.AssignedWork = &AssignedWorkOptions{StatusPolicy: rejectWorkPolicy}
	}
	for _, f := range adjust {
		f(&current.CollaborationOptions)
	}
	r, req, callbacks := resumeCandidatesBackend(t, source, current, generic, backend)
	req.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
		collabClose(t, old)
		return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
	})
	_, err := r.Resume(context.Background(), req)
	journalError(t, err, nil)
	return r.owner.core, oldTeam, callbacks, effects
}

func continuationTransaction(t *testing.T, h *Collaboration, id string) WorkTransaction {
	t.Helper()
	s := h.Snapshot()
	for _, a := range s.WorkOwnership.Owners {
		if a.WorkID == "original" && !a.Retired {
			return WorkTransaction{ID: id, Revision: s.WorkOwnership.Revision, Continuation: &CheckpointContinuation{Incarnation: s.Recovery.Incarnation, WorkID: a.WorkID, AssignmentID: a.AssignmentID, Participant: a.Participant, Content: "new deliberate instruction", Epoch: a.Epoch, Revision: a.Revision}}
		}
	}
	t.Fatal("missing imported responsibility")
	return WorkTransaction{}
}

func TestCheckpointContinuationExplicitFreshOnce(t *testing.T) {
	t.Parallel()

	for _, generic := range []bool{false, true} {
		for _, assigned := range []bool{false, true} {
			t.Run(strings.Join([]string{map[bool]string{false: "tools", true: "bridge"}[generic], map[bool]string{false: "legacy", true: "assigned"}[assigned]}, "/"), func(t *testing.T) {
				requests := make(chan Request, 2)
				var validations atomic.Int32
				h, original, callbacks, effects := continuationFixture(t, generic, assigned, func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { validations.Add(1); return nil }, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
					requests <- r
					return Response{Text: "fresh answer"}, nil // Unknown accounting stays unknown.
				}))
				d := dispositionTransaction(t, h, "settle")
				_, err := h.ApplyWorkTransaction(context.Background(), d)
				journalError(t, err, nil)
				select {
				case <-requests:
					t.Fatal("disposition replayed old work")
				default:
				}
				tx := continuationTransaction(t, h, "fresh-intent")
				before := h.Snapshot().WorkOwnership.Fences
				result, err := h.ApplyWorkTransaction(context.Background(), tx)
				journalError(t, err, nil)
				var r Request
				select {
				case r = <-requests:
				case outcome := <-h.Outcomes():
					t.Fatalf("fresh task rejected: %+v; err=%v delivery=%+v", outcome, h.Err(), h.Snapshot().Delivery)
				case <-time.After(collabTestWait):
					t.Fatalf("fresh task stalled: err=%v delivery=%+v executions=%+v", h.Err(), h.Snapshot().Delivery, h.Snapshot().WorkOwnership.Executions)
				}
				journalFailIf(t, r.WorkID != "original" || strings.Contains(r.Prompt, "secret old") || !strings.Contains(r.Prompt, "new deliberate instruction"), "old prompt reused", r)
				team := h.leases["a"].agent.c.team
				collabEventually(t, func() bool { return len(team.Ledger().Entries()) == 1 })
				retry, err := h.ApplyWorkTransaction(context.Background(), tx)
				journalError(t, err, nil)
				journalFailIf(t, retry.ID != result.ID || validations.Load() != 2 || len(original.Ledger().Entries()) != 1 || callbacks.Load() != 3 || effects.Load() != 1, "retry repeated work or accounting")
				entries := team.Ledger().Entries()
				journalFailIf(t, entries[0].TaskID != r.TaskID || entries[0].AgentID != r.AgentID || entries[0].EstimatedUSD != nil, "fresh task attribution or unknown cost changed", entries)
				s := h.Snapshot()
				journalFailIf(t, !reflect.DeepEqual(before, s.WorkOwnership.Fences) || len(s.Recovery.BlockedWork) != 0, "old evidence changed or work stayed blocked")
				if assigned {
					collabEventually(t, func() bool { return findOwnershipWork(t, h, "original").Assignments[0].Outcome != nil })
				} else {
					collabReceive(t, h.Outcomes())
				}
				cut := capturedCheckpoint(t, h)
				doc, err := checkpointDecodeDocument(cut.Payload(), checkpointReadLimits{})
				journalError(t, err, nil)
				found := false
				for _, record := range doc.Journal.Records {
					if n := record.Native; n != nil && n.IntentID == tx.ID && n.Physical.TaskID == r.TaskID {
						found = true
					}
				}
				journalFailIf(t, !found, "fresh intent lost its task binding")
				stale := continuationTransaction(t, h, "second-intent")
				_, err = h.ApplyWorkTransaction(context.Background(), stale)
				journalError(t, err, ErrWorkOwnership)
			})
		}
	}
}

func TestCheckpointContinuationPreacceptRejections(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"unresolved", "partial", "keep_unresolved", "abandon", "incarnation", "epoch", "revision", "empty", "changed_retry", "policy"} {
		t.Run(name, func(t *testing.T) {
			var calls, validations atomic.Int32
			h, _, _, _ := continuationFixture(t, false, false, func(_ context.Context, tx WorkTransaction, _ WorkOwnershipSnapshot) error {
				validations.Add(1)
				if name == "policy" && tx.Continuation != nil {
					return ErrHostAccess
				}
				return nil
			}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { calls.Add(1); return Response{}, nil }))
			d := dispositionTransaction(t, h, "disposition")
			if name == "partial" {
				d.Dispositions = d.Dispositions[:1]
			}
			if name == "keep_unresolved" || name == "abandon" {
				d.Dispositions[0].Outcome = name
			}
			if name != "unresolved" {
				_, err := h.ApplyWorkTransaction(context.Background(), d)
				journalError(t, err, nil)
			}
			tx := continuationTransaction(t, h, "fresh")
			switch name {
			case "incarnation":
				tx.Continuation.Incarnation = "stale"
			case "epoch":
				tx.Continuation.Epoch++
			case "revision":
				tx.Continuation.Revision++
			case "empty":
				tx.Continuation.Content = ""
			case "changed_retry":
				tx.ID = "disposition"
			}
			before := h.Snapshot().WorkOwnership.Owners
			_, err := h.ApplyWorkTransaction(context.Background(), tx)
			journalFailIf(t, err == nil || calls.Load() != 0 || !reflect.DeepEqual(before, h.Snapshot().WorkOwnership.Owners), "rejected intent ran or changed ownership", err)
			if name == "policy" {
				journalFailIf(t, !errors.Is(err, ErrHostAccess) || validations.Load() != 2, "policy rejection bypassed", err)
			}
		})
	}
}

func TestCheckpointContinuationTerminalAndOriginalLimits(t *testing.T) {
	t.Parallel()

	h, _, calls := dispositionFixture(t, false, nil, true)
	tx := continuationTransaction(t, h, "terminal")
	_, err := h.ApplyWorkTransaction(context.Background(), tx)
	journalError(t, err, ErrWorkOwnership)
	journalFailIf(t, calls.Load() != 3, "terminal work ran again")
	for _, maxAttempts := range []int{1, 2} {
		t.Run(map[int]string{1: "exhausted", 2: "remaining"}[maxAttempts], func(t *testing.T) {
			var runs atomic.Int32
			h, old, _, effects := continuationFixture(t, false, false, func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				runs.Add(1)
				return Response{Accounting: partialLimitAccounting()}, errors.New("partial fresh failure")
			}), func(o *CollaborationOptions) {
				o.Limits = &CollaborationLimits{MaxNativeAttempts: maxAttempts, MaxTotalNativeAttempts: maxAttempts}
			})
			before := h.Snapshot().Limits
			_, err := h.ApplyWorkTransaction(context.Background(), dispositionTransaction(t, h, "resolved"))
			journalError(t, err, nil)
			_, err = h.ApplyWorkTransaction(context.Background(), continuationTransaction(t, h, "intent"))
			journalError(t, err, nil)
			out := collabReceive(t, h.Outcomes())
			after := h.Snapshot().Limits
			want := uint64(maxAttempts)
			journalFailIf(t, after.Accepted != want || after.Work[0].Deadline != before.Work[0].Deadline || after.InFlight != before.InFlight || effects.Load() != 1 || len(old.Ledger().Entries()) != 1, "original count/deadline/evidence changed", before, after)
			team := h.leases["a"].agent.c.team
			journalFailIf(t, runs.Load() != int32(maxAttempts-1) || len(team.Ledger().Entries()) != maxAttempts-1, "preaccept/accepted ledger semantics changed", runs.Load(), team.Ledger().Entries())
			if maxAttempts == 1 {
				journalError(t, out.Outcome.Err, ErrCollaborationLimit)
			} else {
				journalFailIf(t, out.Outcome.Result.Cost.EstimatedUSD != nil || out.Outcome.Result.Cost.KnownEstimatedUSD <= 0 || out.Outcome.Err == nil, "partial unknown cost fabricated")
			}
			capturedCheckpoint(t, h)
		})
	}
}

func TestCheckpointContinuationPolicyRaceHasNoNativePermit(t *testing.T) {
	t.Parallel()

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	t.Cleanup(finish)
	var runs atomic.Int32
	h, _, _, _ := continuationFixture(t, false, false, func(ctx context.Context, tx WorkTransaction, _ WorkOwnershipSnapshot) error {
		if tx.Continuation != nil {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { runs.Add(1); return Response{}, nil }))
	_, err := h.ApplyWorkTransaction(context.Background(), dispositionTransaction(t, h, "settled"))
	journalError(t, err, nil)
	tx := continuationTransaction(t, h, "fresh")
	done := make(chan error, 1)
	go func() { _, err := h.ApplyWorkTransaction(context.Background(), tx); done <- err }()
	collabDone(t, entered)
	s := h.Snapshot()
	journalFailIf(t, s.Delivery.OutstandingIntents != 0 || runs.Load() != 0, "policy wait acquired native work")
	journalError(t, h.InvalidateWorkOwnershipPolicy(), nil)
	finish()
	journalError(t, collabReceive(t, done), ErrWorkOwnership)
	journalFailIf(t, runs.Load() != 0, "stale validation ran a fresh task")
}

func TestCheckpointContinuationOriginalFIFOAndFailure(t *testing.T) {
	t.Parallel()

	for _, mode := range []WorkDeliveryMode{WorkDeliveryFIFO, WorkDeliveryOverlap} {
		t.Run(string(mode), func(t *testing.T) {
			input := make(chan Work, 1)
			requests := make(chan Request, 2)
			release := make(chan struct{})
			var once sync.Once
			finish := func() { once.Do(func() { close(release) }) }
			h, _, _, _ := continuationFixture(t, false, false, func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				requests <- r
				if r.WorkID == "original" {
					select {
					case <-release:
					case <-ctx.Done():
						return Response{}, ctx.Err()
					}
					return Response{Accounting: partialLimitAccounting()}, errors.New("original fresh failure")
				}
				return Response{Text: "new work"}, nil
			}), func(o *CollaborationOptions) {
				o.Work = input
				o.Delivery = &WorkDeliveryOptions{Mode: mode, MaxActive: 2}
				if mode == WorkDeliveryFIFO {
					o.Delivery.MaxActive = 1
				}
			})
			t.Cleanup(finish)
			enqueue := func() {
				input <- Work{ID: "newer", Assignee: "a", Goal: "independent new work"}
				journalFailIf(t, !collabReceive(t, h.Admissions()).Admitted, "newer work rejected")
			}
			if mode == WorkDeliveryFIFO {
				enqueue()
			}
			_, err := h.ApplyWorkTransaction(context.Background(), dispositionTransaction(t, h, "resolved"))
			journalError(t, err, nil)
			_, err = h.ApplyWorkTransaction(context.Background(), continuationTransaction(t, h, "fresh"))
			journalError(t, err, nil)
			first := collabReceive(t, requests)
			journalFailIf(t, first.WorkID != "original", "did not use original oldest eligible order", first.WorkID)
			if mode == WorkDeliveryOverlap {
				enqueue()
				collabEventually(t, func() bool { return h.Snapshot().Delivery.Active == 2 })
			}
			select {
			case unexpected := <-requests:
				t.Fatal("instance overlapped unsettled original", unexpected)
			default:
			}
			finish()
			journalFailIf(t, collabReceive(t, h.Outcomes()).WorkID != "original", "fresh failure lost outcome")
			second := collabReceive(t, requests)
			journalFailIf(t, second.WorkID != "newer" || second.AgentID != first.AgentID || second.TaskID == first.TaskID, "successor changed identity", second)
			journalFailIf(t, collabReceive(t, h.Outcomes()).WorkID != "newer", "dispatcher failed to advance after failure")
			capturedCheckpoint(t, h)
		})
	}
}

func TestCheckpointContinuationPipelineFreshInputsAndEpochs(t *testing.T) {
	t.Parallel()

	for _, generic := range []bool{false, true} {
		t.Run(map[bool]string{false: "tools", true: "bridge"}[generic], func(t *testing.T) {
			policy := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
				if generic && r.Host {
					return rejectPipelinePolicy(ctx, r, s)
				}
				return pipelinePolicy(ctx, r, s)
			}
			f, input := pipelineFixture(t, pipelineLinearFixture(true), !generic, policy, func(o *collaborationOptions) {
				pipelineOwnershipOptions(o)
				o.Journal = &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "pipeline_status", HostID: "status", Version: "v1"}, {Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}}
			})
			pipelineSubmit(t, f, input, "original")
			first := collabReceive(t, f.sessions)
			finishPeerSession(first)
			last := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, last)
			var source *Checkpoint
			if generic {
				finishPeerSession(last)
				collabEventually(t, func() bool {
					f.h.mu.Lock()
					defer f.h.mu.Unlock()
					r := f.h.byID["original"].assigned.reports[workReportKey("host", 0, "pipeline-final")]
					return r != nil && r.result.State != ""
				})
				source = capturedCheckpoint(t, f.h)
			} else {
				source = capturedCheckpoint(t, f.h)
				finishPeerSession(last)
				collabReceive(t, f.h.AssignedOutcomes())
			}
			requests := make(chan Request, 2)
			r, req, _ := resumeCandidatesBackend(t, source, CheckpointCollaborationOptions{Pipeline: &CollaborationPipelineOptions{Graph: f.h.pipeline.Graph, StatusPolicy: pipelinePolicy}, CollaborationOptions: CollaborationOptions{Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}}}, generic, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
				requests <- r
				return Response{Text: "fresh output", Accounting: testAccounting()}, nil
			}))
			req.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				collabClose(t, f.h)
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
			})
			_, err := r.Resume(context.Background(), req)
			journalError(t, err, nil)
			h := r.owner.core
			_, err = h.ApplyWorkTransaction(context.Background(), dispositionTransaction(t, h, "resolved"))
			journalError(t, err, nil)
			original := h.Snapshot().WorkOwnership.Owners
			for i, old := range original {
				if old.Retired {
					continue
				}
				var target WorkOwnershipSlot
				for _, a := range h.Snapshot().WorkOwnership.Owners {
					if a.AssignmentID == old.AssignmentID && !a.Retired {
						target = a
					}
				}
				tx := WorkTransaction{ID: fmt.Sprintf("fresh-%d", i), Revision: h.Snapshot().WorkOwnership.Revision, Continuation: &CheckpointContinuation{Incarnation: h.Snapshot().Recovery.Incarnation, WorkID: "original", AssignmentID: target.AssignmentID, Epoch: target.Epoch, Revision: target.Revision, Participant: target.Participant, Content: "explicit new pipeline instruction"}}
				if i == 0 {
					_, err = h.ApplyWorkTransaction(context.Background(), tx)
					journalError(t, err, ErrPipeline)
					tx.ID += "-with-input"
				}
				tx.Continuation.PipelineInput = &PipelineValue{Kind: PipelineText, Text: "fresh typed root"}
				_, err = h.ApplyWorkTransaction(context.Background(), tx)
				journalError(t, err, nil)
				if i == 0 {
					select {
					case <-requests:
						t.Fatal("incomplete fresh slot set ran native work")
					default:
					}
				}
			}
			for i := 0; i < 2; i++ {
				r := collabReceive(t, requests)
				journalFailIf(t, strings.Contains(r.Prompt, "root value") || strings.Contains(r.Prompt, "typed graph") || !strings.Contains(r.Prompt, "explicit new pipeline instruction"), "saved pipeline input reused", r.Prompt)
			}
			out := collabReceive(t, h.AssignedOutcomes())
			journalFailIf(t, out.Work.Status != WorkCompleted || len(out.Work.History) != 2 || len(f.team.Ledger().Entries()) != 2, "pipeline lost history or final policy", out)
			collabEventually(t, func() bool { return h.Snapshot().Delivery.Active == 0 })
			capturedCheckpoint(t, h)
		})
	}
}

func TestCheckpointContinuationActualParentChildFinancialDomain(t *testing.T) {
	t.Parallel()

	for _, denyFresh := range []bool{false, true} {
		for _, withLimits := range []bool{false, true} {
			t.Run(fmt.Sprintf("limits=%t/denied=%t", withLimits, denyFresh), func(t *testing.T) {
				limitOptions := func() *CollaborationLimits {
					if withLimits {
						return &CollaborationLimits{}
					}
					return nil
				}
				ctx, cancel := context.WithTimeout(context.Background(), collabTestWait)
				t.Cleanup(cancel)
				input := make(chan Work, 2)
				validate := func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }
				old := newRuntimeJournalTest(t, CollaborationOptions{Work: input, Limits: limitOptions(), WorkOwnership: &WorkOwnershipOptions{Validate: validate}}, &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}})
				bridge := mustBridge(t, CollaborationWorkOperation())
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				finish := func() { once.Do(func() { close(release) }) }
				t.Cleanup(finish)
				var effects atomic.Int32
				backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
					usd := float64(1)
					if r.Prompt == "parent-seven" {
						close(entered)
						select {
						case <-release:
						case <-ctx.Done():
							return Response{}, ctx.Err()
						}
						usd = 7
					}
					effects.Add(1)
					return Response{Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(usd)}}, nil
				})
				limit := func(usd float64) SpendingLimit {
					return SpendingLimit{LimitUSD: usd, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: DenyUnknownCost}
				}
				run := limit(10)
				cfg := AgentConfig{Provider: Codex, Tools: []Tool{bridge.Tool()}}
				team, err := New(Options{Backend: backend, Concurrency: 1, Agents: map[string]AgentConfig{"parent": cfg, "child": cfg}, SpendingLimits: &SpendingLimits{Run: &run, Agents: map[string]SpendingLimit{"parent": limit(7), "child": limit(500)}}})
				journalError(t, err, nil)
				t.Cleanup(func() { _ = team.Close() })
				parent, err := team.Start(context.Background(), "parent")
				journalError(t, err, nil)
				journalError(t, bridge.Bind(old, "worker", parent), nil)
				journalError(t, old.Attach("worker", parent), nil)
				input <- Work{ID: "original", Assignee: "worker", Goal: "parent-seven"}
				collabReceive(t, old.Admissions())
				collabDone(t, entered)
				source := capturedCheckpoint(t, old)
				finish()
				collabReceive(t, old.Outcomes())
				collabClose(t, old)
				freshInput := make(chan Work, 2)
				options := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Work: freshInput, Limits: limitOptions(), WorkOwnership: &WorkOwnershipOptions{Validate: validate}}}
				configuration := NewCheckpointRecoveryConfiguration(options, SupervisorOptions{})
				p := new(CheckpointPreparation)
				pr := preparationRequest(t, source)
				pr.Policies = authorityIdentities(t, source)
				h, prepared, err := p.PrepareRecovery(context.Background(), pr, configuration)
				journalError(t, err, nil)
				t.Cleanup(func() { collabClose(t, h) })
				child, err := team.Start(context.Background(), "child")
				journalError(t, err, nil)
				journalError(t, bridge.Bind(h, "worker", child), nil)
				approve := func(context.Context, CheckpointReservationView) error { return nil }
				bindings := []CheckpointBinding{{Participant: "worker", SourceAgentID: parent.Status().AgentID, Agent: child}}
				reservation, err := p.ReserveCandidates(context.Background(), CheckpointReservationRequest{ID: "candidates", Preparation: prepared, Bindings: bindings, ValidateRecovery: approve, ValidateGrants: approve, ValidateProfile: approve})
				journalError(t, err, nil)
				t.Cleanup(func() { _ = reservation.Close() })
				journalError(t, reservation.Wait(ctx), nil)
				_, err = reservation.Resume(context.Background(), CheckpointResumeRequest{ID: "resume", Preparation: prepared, Bindings: bindings, Policies: pr.Policies, Configuration: configuration, Authority: NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})})
				journalError(t, err, nil)
				_, err = h.ApplyWorkTransaction(context.Background(), dispositionTransaction(t, h, "settled"))
				journalError(t, err, nil)
				runNew := func(count int) {
					for i := 0; i < count; i++ {
						workID := fmt.Sprint("child-", i)
						freshInput <- Work{ID: workID, Assignee: "worker", Goal: "new child instruction"}
						journalFailIf(t, !collabReceive(t, h.Admissions()).Admitted, "child rejected remaining run allowance")
						journalError(t, collabReceive(t, h.Outcomes()).Outcome.Err, nil)
						// Logical completion can precede physical delivery settlement.
						t.Logf("waiting for delivery settlement for %s", workID)
						collabEventually(t, func() bool {
							for _, delivery := range h.Snapshot().Delivery.Work {
								if delivery.WorkID == workID {
									return delivery.Settled
								}
							}
							return false
						})
					}
				}
				if denyFresh {
					runNew(3)
				}
				_, err = h.ApplyWorkTransaction(context.Background(), continuationTransaction(t, h, "fresh-child"))
				journalError(t, err, nil)
				out := collabReceive(t, h.Outcomes())
				wantLedger := 4
				if denyFresh {
					journalError(t, out.Outcome.Err, ErrBudgetExhausted)
					if !withLimits {
						wantLedger++
					}
					journalFailIf(t, (out.Outcome.Result.TaskID == "") != withLimits, "fresh accepted/preaccept denial identity changed", out)
				} else {
					journalError(t, out.Outcome.Err, nil)
					runNew(2)
				}
				view, err := h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"})
				journalError(t, err, nil)
				journalFailIf(t, view.Spending.RunID != team.RunID() || view.Spending.Run.KnownSpentUSD != 10 || view.Spending.NamedAgent.KnownSpentUSD != 3 || view.Spending.NamedAgent.LimitUSD != 500 || effects.Load() != 4 || len(team.Ledger().Entries()) != wantLedger, "parent7/child3 did not share original total10", view)
				separate, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"child": {Provider: Codex}}, SpendingLimits: &SpendingLimits{Run: &run, Agents: map[string]SpendingLimit{"child": limit(500)}}})
				journalError(t, err, nil)
				t.Cleanup(func() { _ = separate.Close() })
				agent, err := separate.Start(context.Background(), "child")
				journalError(t, err, nil)
				task, err := agent.Message(ctx, "new separate run")
				journalError(t, err, nil)
				_, err = task.Wait(ctx)
				journalError(t, err, nil)
				journalFailIf(t, separate.RunID() == team.RunID() || len(separate.Ledger().Entries()) != 1 || len(team.Ledger().Entries()) != wantLedger, "same-name separate domain merged")
			})
		}
	}
}

func TestCheckpointContinuationLivenessHistory(t *testing.T) {
	t.Parallel()

	clock, entered, running := newCoordinatorClock(), make(chan struct{}), make(chan struct{}, 1)
	source := true
	h, _, _, _ := continuationFixtureCut(t, false, true, func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }, backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
		running <- struct{}{}
		<-ctx.Done()
		return Response{}, ctx.Err()
	}), func(old *Collaboration) {
		livenessTick(old, clock, 100*time.Millisecond)
		collabEventually(t, func() bool { old.mu.Lock(); defer old.mu.Unlock(); return old.liveness.rows[0].row.PingsIssued == 1 })
		livenessTick(old, clock, 50*time.Millisecond)
		collabDone(t, entered)
	}, func(o *CollaborationOptions) {
		o.WorkLiveness = livenessOptions(clock)
		if source {
			o.WorkLiveness.Handler = func(ctx context.Context, _ WorkEscalation) error { close(entered); <-ctx.Done(); return ctx.Err() }
			source = false
		} else {
			o.WorkLiveness.Handler = func(context.Context, WorkEscalation) error { return nil }
		}
	})
	_, err := h.ApplyWorkTransaction(context.Background(), dispositionTransaction(t, h, "resolved"))
	journalError(t, err, nil)
	_, err = h.ApplyWorkTransaction(context.Background(), continuationTransaction(t, h, "fresh"))
	journalError(t, err, nil)
	collabReceive(t, running)
	h.mu.Lock()
	old, next := h.liveness.rows[0], h.liveness.rows[len(h.liveness.rows)-1]
	pings, escalations, _, _ := h.liveness.slotLifetimeLocked(next)
	valid := next.row.Deadline.Equal(old.row.Deadline) && !next.row.Deadline.IsZero() && pings == old.row.PingsIssued && escalations == old.row.EscalationsIssued
	h.mu.Unlock()
	journalFailIf(t, !valid, "original timer deadline/count domain lost")
	capturedCheckpoint(t, h)
}
