package agents

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"
)

func resumeCandidates(t *testing.T, source *Checkpoint, options CheckpointCollaborationOptions, generic bool, replacements ...*ReplacementOptions) (*CheckpointReservation, CheckpointResumeRequest, *atomic.Int32) {
	t.Helper()
	return resumeCandidatesBackend(t, source, options, generic, nil, replacements...)
}

func resumeCandidatesBackend(t *testing.T, source *Checkpoint, options CheckpointCollaborationOptions, generic bool, backend Backend, replacements ...*ReplacementOptions) (*CheckpointReservation, CheckpointResumeRequest, *atomic.Int32) {
	return resumeCandidatesConfigured(t, source, options, generic, backend, nil, replacements...)
}

func resumeCandidatesConfigured(t *testing.T, source *Checkpoint, options CheckpointCollaborationOptions, generic bool, backend Backend, configure func(*Options), replacements ...*ReplacementOptions) (*CheckpointReservation, CheckpointResumeRequest, *atomic.Int32) {
	return resumeCandidatesPrepared(t, source, options, generic, backend, configure, nil, replacements...)
}

func resumeCandidatesPrepared(t *testing.T, source *Checkpoint, options CheckpointCollaborationOptions, generic bool, backend Backend, configure func(*Options), prepare func(*CheckpointPreparationRequest), replacements ...*ReplacementOptions) (*CheckpointReservation, CheckpointResumeRequest, *atomic.Int32) {
	t.Helper()
	p := new(CheckpointPreparation)
	configuration := NewCheckpointRecoveryConfiguration(options, SupervisorOptions{})
	if len(replacements) != 0 && replacements[0] != nil {
		configuration = configuration.WithReplacements(*replacements[0])
	}
	pr := CheckpointPreparationRequest{ID: "prepared-a", Source: source}
	if prepare == nil {
		pr = preparationRequest(t, source)
	} else {
		prepare(&pr)
	}
	pr.Policies = authorityIdentities(t, source)

	h, receipt, err := p.PrepareRecovery(context.Background(), pr, configuration)
	journalError(t, err, nil)
	t.Cleanup(func() { collabClose(t, h) })
	calls := new(atomic.Int32)
	approve := func(context.Context, CheckpointReservationView) error { calls.Add(1); return nil }
	req := CheckpointReservationRequest{ID: "resume-candidates", Timeout: 5 * time.Minute, Preparation: receipt, ValidateRecovery: approve, ValidateGrants: approve, ValidateProfile: approve}
	// Read participant declarations from the already validated immutable source;
	// PrepareRecovery above retains the public whole-history validation.
	d, err := checkpointDecodeDocumentData(source.Payload(), checkpointReadLimits{})
	journalError(t, err, nil)
	for _, row := range d.Records {
		v := row.Participant
		if v == nil || !v.Current || v.Retired {
			continue
		}
		var ops []CollaborationOperation
		for _, name := range v.Operations {
			if name == "work" {
				ops = append(ops, CollaborationWorkOperation())
				continue
			}
			ops = append(ops, CollaborationOperation{Name: name, InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
				calls.Add(1000)
				return nil, errors.New("replayed operation")
			}})
		}
		bridge := mustBridge(t, ops...)
		tools := []Tool{bridge.Tool()}
		if !generic {
			tools, err = h.Tools(v.Participant, ops...)
			journalError(t, err, nil)
		}
		config := AgentConfig{Provider: Codex, Tools: tools}
		if v.Role == "supervisor" {
			config.OutputSchema = CoordinatorOutputSchema()
		}
		runner := backend
		if runner == nil {
			runner = backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				calls.Add(10000)
				return Response{}, errors.New("replayed native work")
			})
		}
		teamOptions := Options{Agents: map[string]AgentConfig{"same": config}, Backend: runner, Prices: testPrices()}
		if configure != nil {
			configure(&teamOptions)
		}
		team, err := New(teamOptions)
		journalError(t, err, nil)
		t.Cleanup(func() { _ = team.Close() })
		agent, err := team.Start(context.Background(), "same")
		journalError(t, err, nil)
		if generic {
			journalError(t, bridge.Bind(h, v.Participant, agent), nil)
		}
		req.Bindings = append(req.Bindings, CheckpointBinding{v.Participant, v.AgentID, agent})
	}
	r, err := p.ReserveCandidates(context.Background(), req)
	journalError(t, err, nil)
	reservation := weak.Make(r)
	t.Cleanup(func() {
		if r := reservation.Value(); r != nil {
			_ = r.Close()
		}
	})
	journalError(t, r.Wait(context.Background()), nil)
	return r, CheckpointResumeRequest{ID: "resume", Preparation: receipt, Bindings: req.Bindings, Policies: pr.Policies, Configuration: configuration}, calls
}

func TestCheckpointResumeSupervisorPreparedOutputAndBounds(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(map[bool]string{false: "tools", true: "bridge"}[generic], func(t *testing.T) {
			f := supervisorJournalFixture(t, SupervisorOptions{MaxRequests: 7, MaxTurns: 9, ResultCapacity: 11}, nil)
			session := f.start(t, "supervised")
			peerPropose(t, session, "proposal", "b")
			finishPeerSession(session)
			call := collabReceive(t, f.calls) // Original supervisor turn is physically running at the cut.
			source := capturedCheckpoint(t, f.h)
			// The old supervisor really finishes and applies a C3 decision after
			// the retained cut. Recovery deliberately loses that later evidence.
			supervisorSend(call, supervisorReplyFor(call, "reject"))
			oldResult := collabReceive(t, f.h.SupervisorResults())
			journalFailIf(t, oldResult.Decision == nil || !oldResult.Decision.Applied || len(oldResult.Turns) != 1, "post-cut supervisor decision did not occur", oldResult)
			options := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}}}
			r, request, calls := resumeCandidates(t, source, options, generic)
			h := r.owner.core
			output := h.SupervisorResults()
			journalFailIf(t, output == nil, "prepared supervisor output is missing")
			request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				collabClose(t, f.h)
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
			})
			_, err := r.Resume(context.Background(), request)
			journalError(t, err, nil)
			journalFailIf(t, output != h.SupervisorResults() || h.supervisor.options.MaxRequests != 7 || h.supervisor.options.MaxTurns != 9 || cap(output) != 11, "supervisor output identity or inherited bounds changed")
			journalFailIf(t, len(h.Snapshot().Supervisor.Records) != 1 || h.supervisor.turns != 1, "supervisor history or turn budget reset")
			originalRequest := h.supervisor.records[0]
			journalFailIf(t, originalRequest.source == nil || originalRequest.source != h.coordinator.byID[originalRequest.record.RequestID] || originalRequest.request.Request.Proposal.TaskID == "" || originalRequest.record.ProposalID != originalRequest.source.row.Request.Proposal.ProposalID, "supervisor lost its original C3 request")
			capturedCheckpoint(t, h)
			collabClose(t, h)
			journalFailIf(t, calls.Load() != 3, "supervisor replay", calls.Load())
			preparedOutputClosed(t, output)
		})
	}
}

func TestCheckpointResumeDetachedSupervisorHistory(t *testing.T) {
	t.Parallel()
	for _, closed := range []bool{false, true} {
		f := supervisorJournalFixture(t, SupervisorOptions{MaxRequests: 7, MaxTurns: 9, ResultCapacity: 11}, nil)
		session := f.start(t, "detached")
		peerPropose(t, session, "proposal", "b")
		finishPeerSession(session)
		call := collabReceive(t, f.calls)
		supervisorSend(call, supervisorReplyFor(call, "reject"))
		result := collabReceive(t, f.h.SupervisorResults())
		journalFailIf(t, result.Decision == nil || !result.Decision.Applied, "source decision missing")
		original := f.h.Snapshot().Supervisor
		if closed {
			collabClose(t, f.h)
		} else {
			journalError(t, f.h.DetachSupervisor(), nil)
		}
		source := capturedCheckpoint(t, f.h)
		current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}}}
		r, request, calls := resumeCandidates(t, source, current, closed)
		h := r.owner.core
		output := h.SupervisorResults()
		journalFailIf(t, h.Snapshot().Supervisor != nil, "prepared core exposed imported supervisor history")
		request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
			collabClose(t, f.h)
			return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
		})
		_, err := r.Resume(context.Background(), request)
		journalError(t, err, nil)
		snapshot := h.Snapshot().Supervisor
		journalFailIf(t, snapshot == nil || snapshot.Attached || snapshot.AgentID != original.AgentID || snapshot.Epoch != original.Epoch || len(snapshot.Records) != 1 || snapshot.Records[0].RequestID != result.RequestID || h.supervisor.lease != nil || h.supervisor.turns != 1 || h.supervisor.options.MaxTurns != 9 || output != h.SupervisorResults() || cap(output) != 11, "detached supervisor history or bounds changed", snapshot)
		capturedCheckpoint(t, h)
		collabClose(t, h)
		preparedOutputClosed(t, output)
		journalFailIf(t, calls.Load() != 3, "historical supervisor replay")
	}
}

func TestCheckpointResumeOldCutAfterRealPostCutEffect(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(map[bool]string{false: "tools", true: "bridge"}[generic], func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			finish := func() { once.Do(func() { close(release) }) }
			var runs, effects atomic.Int32
			team, agent := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				if runs.Add(1) == 1 {
					close(entered)
					<-release
				} else {
					effects.Add(1) // Real external mutation after the retained source cut.
				}
				return Response{Text: "done"}, nil
			}))
			input := make(chan Work, 2)
			old := newRuntimeJournalTest(t, CollaborationOptions{Work: input, Delivery: &WorkDeliveryOptions{MaxActive: 1}}, &CheckpointJournalOptions{})
			t.Cleanup(finish)
			attachTest(t, old, "alice", agent)
			input <- Work{ID: "held", Assignee: "alice", Goal: "held"}
			collabDone(t, entered)
			input <- Work{ID: "effect", Assignee: "alice", Goal: "post-cut effect"}
			for range 2 {
				journalFailIf(t, !collabReceive(t, old.Admissions()).Admitted, "source admission rejected")
			}
			collabEventually(t, func() bool { return old.Snapshot().Delivery.Pending == 1 })
			source := capturedCheckpoint(t, old)
			finish()
			for range 2 {
				collabReceive(t, old.Outcomes())
			}
			journalFailIf(t, runs.Load() != 2 || effects.Load() != 1, "post-cut action did not occur")
			ledger := len(team.Ledger().Entries())
			r, request, calls := resumeCandidates(t, source, CheckpointCollaborationOptions{}, generic)
			request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				collabClose(t, old)
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
			})
			_, err := r.Resume(context.Background(), request)
			journalError(t, err, nil)
			h := r.owner.core
			s := h.Snapshot()
			journalFailIf(t, s.Recovery == nil || len(s.Recovery.BlockedWork) != 2 || len(s.Work) != 2, "unfinished history was not blocked", s)
			originalOwners := append([]*ownershipFence(nil), h.ownership.fences...)
			for range 2 {
				nextSource := capturedCheckpoint(t, h)
				next, nextRequest, nextCalls := resumeCandidates(t, nextSource, CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{}}}, generic)
				previous := h
				nextRequest.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
					collabClose(t, previous)
					return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
				})
				_, err = next.Resume(context.Background(), nextRequest)
				journalError(t, err, nil)
				h = next.owner.core
				for _, original := range originalOwners {
					retained := physicalFence(t, h.ownership, original.historical.Source.Kind, original.historical.Source.ID)
					journalFailIf(t, !reflect.DeepEqual(retained.row, original.row) || !reflect.DeepEqual(retained.historical, original.historical), "repeated recovery changed original physical uncertainty or identity", original.historical.Source)
				}
				journalFailIf(t, nextCalls.Load() != 3 || len(h.Snapshot().Recovery.BlockedWork) != 2, "repeated recovery replayed or unblocked history")
			}
			capturedCheckpoint(t, h)
			collabClose(t, h)
			journalFailIf(t, calls.Load() != 3 || runs.Load() != 2 || effects.Load() != 1 || len(team.Ledger().Entries()) != ledger, "old-cut replay", calls.Load())
			select {
			case _, ok := <-h.Outcomes():
				if ok {
					t.Fatal("old-cut outcome replayed")
				}
			default:
			}
		})
	}
}

func TestCheckpointResumeActualCompletedAndExactRetry(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(map[bool]string{false: "tools", true: "bridge"}[generic], func(t *testing.T) {
			var original atomic.Int32
			_, agent := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				original.Add(1)
				return Response{Text: "done"}, nil
			}))
			input := make(chan Work, 1)
			old := newRuntimeJournalTest(t, CollaborationOptions{Work: input}, &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"reports", "work_messages"}}}})
			attachTest(t, old, "alice", agent)
			input <- Work{ID: "original-completed", Assignee: "alice", Goal: "original"}
			collabReceive(t, old.Outcomes())
			collabEventually(t, func() bool { return old.Snapshot().Delivery.Active == 0 })
			source := capturedCheckpoint(t, old)
			fresh := make(chan Work, 2)
			r, request, calls := resumeCandidates(t, source, CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Work: fresh}}, generic)
			var authorized, released atomic.Int32
			request.Authority = NewCheckpointRecoveryAuthority(func(_ context.Context, v CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				authorized.Add(1)
				collabClose(t, old)
				select {
				case <-old.Done():
				default:
					return CheckpointRecoveryExclusion{}, errors.New("old runtime not excluded")
				}
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() { released.Add(1) }}, nil
			})
			receipt, err := r.Resume(context.Background(), request)
			journalError(t, err, nil)
			h := r.owner.core
			s := h.Snapshot()
			journalFailIf(t, s.Closed || s.Recovery == nil || len(s.Participants) != 1 || len(s.Work) != 1 || s.Work[0].State != "completed" || len(s.Recovery.BlockedWork) != 0, "partial import", s)
			journalFailIf(t, s.Work[0].Outcome == nil || s.Work[0].Outcome.Outcome.Result.Text != "done" || s.Work[0].Outcome.Outcome.Result.AgentID != agent.Status().AgentID, "terminal evidence lost", s.Work[0])
			again, err := r.Resume(context.Background(), request)
			journalError(t, err, nil)
			journalFailIf(t, receipt != again || authorized.Load() != 1 || calls.Load() != 3 || original.Load() != 1, "retry replay", authorized.Load(), calls.Load())
			changed := request
			changed.NativeResume = true
			_, err = r.Resume(context.Background(), changed)
			journalError(t, err, ErrCheckpointConflict)
			changed = request
			changed.Configuration = NewCheckpointRecoveryConfiguration(CheckpointCollaborationOptions{}, SupervisorOptions{})
			_, err = r.Resume(context.Background(), changed)
			journalError(t, err, ErrCheckpointConflict)
			capturedCheckpoint(t, h)
			select {
			case <-h.Outcomes():
				t.Fatal("historical outcome replayed")
			default:
			}
			fresh <- Work{ID: "original-completed", Assignee: "alice", Goal: "duplicate"}
			journalFailIf(t, collabReceive(t, h.Admissions()).Admitted, "imported work identity was reused")
			fresh <- Work{ID: "new-work", Assignee: "alice", Goal: "new intake after Resume"}
			journalFailIf(t, !collabReceive(t, h.Admissions()).Admitted, "new ordinary intake rejected")
			out := collabReceive(t, h.Outcomes())
			journalFailIf(t, out.WorkID != "new-work" || out.AgentID != request.Bindings[0].Agent.Status().AgentID || calls.Load() != 10003 || original.Load() != 1, "new work did not use only its rebound owner", out, calls.Load())
			collabEventually(t, func() bool { return h.Snapshot().Delivery.Active == 0 })
			next, nextRequest, nextCalls := resumeCandidates(t, capturedCheckpoint(t, h), CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{}}}, generic)
			nextRequest.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				collabClose(t, h)
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
			})
			_, err = next.Resume(context.Background(), nextRequest)
			journalError(t, err, nil)
			nextSnapshot := next.owner.core.Snapshot()
			journalFailIf(t, len(nextSnapshot.Work) != 2 || nextSnapshot.Work[0].Outcome == nil || nextSnapshot.Work[0].Outcome.Outcome.Result.AgentID != agent.Status().AgentID || nextSnapshot.Work[1].AgentID != out.AgentID || nextCalls.Load() != 3, "new incarnation lost original or intervening work", nextSnapshot)
			capturedCheckpoint(t, next.owner.core)
			collabClose(t, h)
			collabEventually(t, func() bool { return released.Load() == 1 })
			for _, b := range request.Bindings {
				journalFailIf(t, b.Agent.Status().Closed, "borrowed agent closed")
			}
		})
	}
}

func TestCheckpointResumeAuthorizationFailureReleasesOnlyOwnedReservations(t *testing.T) {
	t.Parallel()
	_, agent := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		return Response{}, errors.New("unexpected source native work")
	}))
	old := newRuntimeJournalTest(t, CollaborationOptions{}, &CheckpointJournalOptions{})
	attachTest(t, old, "alice", agent)
	r, request, calls := resumeCandidates(t, capturedCheckpoint(t, old), CheckpointCollaborationOptions{}, false)
	var authorized, released atomic.Int32
	want := errors.New("exclusion acquisition failed")
	request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
		authorized.Add(1)
		return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() { released.Add(1) }}, want
	})
	for range 2 {
		_, err := r.Resume(context.Background(), request)
		journalError(t, err, want)
	}
	h := r.owner.core
	s := h.Snapshot()
	h.mu.Lock()
	paused := h.prepared && !h.accepting
	h.mu.Unlock()
	journalFailIf(t, !paused || len(s.Participants) != 0 || len(s.Work) != 0 || s.Recovery != nil || authorized.Load() != 1 || released.Load() != 1 || calls.Load() != 3, "failed import changed paused core", s)
	for _, b := range request.Bindings {
		c := b.Agent.c
		c.mu.Lock()
		reserved := c.forkReserved || c.lease != nil || c.membership != nil
		c.mu.Unlock()
		journalFailIf(t, reserved || b.Agent.Status().Closed, "borrowed candidate retained or closed")
	}
	journalFailIf(t, len(old.Snapshot().Participants) != 1 || agent.Status().Closed, "source runtime changed on rejected authorization")
}
