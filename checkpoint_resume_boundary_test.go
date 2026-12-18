package agents

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckpointResumeConcurrentExactRetryAndChangedPayloads(t *testing.T) {
	t.Parallel()
	old := newRuntimeJournalTest(t, CollaborationOptions{}, &CheckpointJournalOptions{})
	_, agent := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		return Response{}, errors.New("unexpected native work")
	}))
	attachTest(t, old, "a", agent)
	r, request, calls := resumeCandidates(t, capturedCheckpoint(t, old), CheckpointCollaborationOptions{}, false)
	other := new(CheckpointPreparation)
	otherCore, otherReceipt, err := other.PrepareRecovery(context.Background(), preparationRequest(t, capturedCheckpoint(t, old)), request.Configuration)
	journalError(t, err, nil)
	t.Cleanup(func() { collabClose(t, otherCore) })
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	t.Cleanup(finish)
	var authorized atomic.Int32
	request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
		authorized.Add(1)
		collabClose(t, old)
		close(entered)
		<-release
		return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
	})
	type result struct {
		receipt CheckpointResumeReceipt
		err     error
	}
	results := make(chan result, 8)
	for range cap(results) {
		go func() {
			receipt, err := r.Resume(context.Background(), request)
			results <- result{receipt, err}
		}()
	}
	collabDone(t, entered)
	for _, mode := range []string{"source", "binding", "policy", "native"} {
		changed := request
		switch mode {
		case "source":
			changed.Preparation = otherReceipt
		case "binding":
			changed.Bindings = append([]CheckpointBinding(nil), request.Bindings...)
			changed.Bindings[0].SourceAgentID += "-changed"
		case "policy":
			changed.Policies = []CheckpointPolicyRequirement{{Kind: "ownership_validator", HostID: "changed", Version: "v1"}}
		case "native":
			changed.NativeResume = true
		}
		_, err := r.Resume(context.Background(), changed)
		journalError(t, err, ErrCheckpointConflict, mode)
	}
	finish()
	first := collabReceive(t, results)
	journalError(t, first.err, nil)
	for range cap(results) - 1 {
		next := collabReceive(t, results)
		journalError(t, next.err, nil)
		journalFailIf(t, first.receipt != next.receipt, "concurrent retry receipt changed")
	}
	journalFailIf(t, authorized.Load() != 1 || calls.Load() != 3, "concurrent retry reran callbacks", authorized.Load(), calls.Load())
}

func TestCheckpointResumeFinalCancellationClosureAndReadset(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"cancel", "candidate_close", "readset", "capacity", "exclusion_expired"} {
		t.Run(mode, func(t *testing.T) {
			old := newRuntimeJournalTest(t, CollaborationOptions{}, &CheckpointJournalOptions{})
			for _, alias := range []string{"a", "b"} {
				_, agent := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
					return Response{}, errors.New("unexpected source execution")
				}))
				attachTest(t, old, alias, agent)
			}
			r, request, calls := resumeCandidates(t, capturedCheckpoint(t, old), CheckpointCollaborationOptions{}, false)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			exclusion, expire := context.WithCancel(context.Background())
			defer expire()
			var released, authorized atomic.Int32
			h := r.owner.core
			request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				authorized.Add(1)
				switch mode {
				case "cancel":
					cancel()
				case "candidate_close":
					_ = request.Bindings[0].Agent.Close()
				case "readset":
					h.mu.Lock()
					h.callbackRevision++ // A competing owner invalidates the staged read set.
					h.mu.Unlock()
				case "capacity":
					h.mu.Lock()
					h.options.MaxParticipants = 1 // Narrow after staging the complete two-agent cohort.
					h.mu.Unlock()
				case "exclusion_expired":
					expire()
				}
				return CheckpointRecoveryExclusion{Context: exclusion, Release: func() { released.Add(1) }}, nil
			})
			_, err := r.Resume(ctx, request)
			journalFailIf(t, err == nil, "stale final transaction committed", mode)
			s := h.Snapshot()
			journalFailIf(t, !s.Closed || s.Done || len(s.Participants) != 0 || len(s.Work) != 0 || s.Recovery != nil || released.Load() != 1 || authorized.Load() != 1 || calls.Load() != 3, "failed transaction changed core", s)
			for i, b := range request.Bindings {
				c := b.Agent.c
				c.mu.Lock()
				reserved := c.forkReserved || c.lease != nil || c.membership != nil
				c.mu.Unlock()
				journalFailIf(t, reserved || (mode != "candidate_close" || i != 0) && b.Agent.Status().Closed, "failed transaction retained or closed borrowed candidate")
			}
			_, again := r.Resume(context.Background(), request)
			journalFailIf(t, again != err || authorized.Load() != 1, "failed exact retry reauthorized")
		})
	}
}

func resumeObserveAtomicSnapshot(t *testing.T, h *Collaboration, participants, work int) func() {
	t.Helper()
	empty, observed, stop := make(chan struct{}), make(chan struct{}), make(chan struct{})
	invalid := make(chan CollaborationSnapshot, 1)
	t.Cleanup(func() { close(stop) })
	go func() {
		defer close(observed)
		seenEmpty := false
		for {
			select {
			case <-stop:
				return
			default:
			}
			s := h.Snapshot()
			n := len(s.Work) + len(s.AssignedWork)
			if len(s.Participants) == 0 && n == 0 && s.Recovery == nil {
				if !seenEmpty {
					close(empty)
					seenEmpty = true
				}
			} else if len(s.Participants) == participants && n == work && s.Recovery != nil {
				return
			} else {
				invalid <- s
				return
			}
			runtime.Gosched()
		}
	}()
	collabDone(t, empty)
	return func() {
		collabDone(t, observed)
		select {
		case s := <-invalid:
			t.Fatal("partial recovery snapshot", s)
		default:
		}
	}
}

func TestCheckpointResumeStaticPendingCapacity(t *testing.T) {
	t.Parallel()
	f := coordinatorJournalFixture(t, true, nil, &CheckpointJournalOptions{})
	session := f.start(t, "pending", "a")
	coordinatorFinishOnCleanup(t, session)
	for _, key := range []string{"one", "two"} {
		peerPropose(t, session, key, "b")
		collabReceive(t, f.h.CoordinatorRequests())
	}
	current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{Peers: &PeerOptions{MaxPending: 1}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}}}
	r, request, calls := resumeCandidates(t, capturedCheckpoint(t, f.h), current, false)
	var authorizations atomic.Int32
	request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
		authorizations.Add(1)
		return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
	})
	_, err := r.Resume(context.Background(), request)
	journalError(t, err, ErrWorkLimit)
	snapshot := r.owner.core.Snapshot()
	journalFailIf(t, authorizations.Load() != 0 || calls.Load() != 3 || len(snapshot.Participants) != 0 || len(snapshot.Work) != 0 || snapshot.Recovery != nil || !snapshot.Closed, "failed static capacity import changed the prepared core", snapshot)
	for _, binding := range request.Bindings {
		controller := binding.Agent.c
		controller.mu.Lock()
		reserved := controller.forkReserved || controller.lease != nil || controller.membership != nil
		controller.mu.Unlock()
		journalFailIf(t, reserved || binding.Agent.Status().Closed, "failed import retained or closed a borrowed candidate")
	}
}

func TestCheckpointResumeFinalClockRecheck(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"backwards", "elapsed_overflow"} {
		t.Run(mode, func(t *testing.T) {
			start := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)
			clock := manualClockForTest(t, start)
			options := CollaborationOptions{Limits: &CollaborationLimits{Clock: clock}}
			old := newRuntimeJournalTest(t, options, &CheckpointJournalOptions{})
			_, agent := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				return Response{}, errors.New("unexpected execution")
			}))
			attachTest(t, old, "a", agent)
			r, request, calls := resumeCandidates(t, capturedCheckpoint(t, old), CheckpointCollaborationOptions{CollaborationOptions: options}, false)
			var released atomic.Int32
			request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				collabClose(t, old)
				if mode == "backwards" {
					// Inject a backwards host-clock fault after all initial staging.
					clock.state.mu.Lock()
					clock.state.now = start.Add(-time.Second)
					clock.state.mu.Unlock()
				} else {
					// Both public advances are valid; their total exceeds a duration.
					for range 2 {
						journalError(t, clock.Advance(200*365*24*time.Hour), nil)
					}
				}
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() { released.Add(1) }}, nil
			})
			_, err := r.Resume(context.Background(), request)
			want := ErrCheckpointConflict
			if mode == "elapsed_overflow" {
				want = ErrCheckpointInvalid
			}
			journalError(t, err, want)
			snapshot := r.owner.core.Snapshot()
			journalFailIf(t, released.Load() != 1 || calls.Load() != 3 || len(snapshot.Participants) != 0 || len(snapshot.Work) != 0 || snapshot.Recovery != nil || !snapshot.Closed, "clock failure changed the prepared core", snapshot)
			for _, binding := range request.Bindings {
				controller := binding.Agent.c
				controller.mu.Lock()
				reserved := controller.forkReserved || controller.lease != nil || controller.membership != nil
				controller.mu.Unlock()
				journalFailIf(t, reserved || binding.Agent.Status().Closed, "clock failure retained or closed borrowed candidate")
			}
		})
	}
}

func TestCheckpointResumeNarrowedAssignedHistory(t *testing.T) {
	t.Parallel()
	input := make(chan AssignedWork, 1)
	o := collaborationOptions{Journal: &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "status", Version: "v1"}, {Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}}}
	ownershipOptions(&o.CollaborationOptions)
	f := newPipelineAssignedFixture(t, true, 2, o, nil)
	f.input = input
	sessions := f.start(t, "history", false)
	for _, session := range sessions {
		coordinatorFinishOnCleanup(t, session)
	}
	for _, key := range []string{"one", "two"} {
		_, err := assignedReport(t, sessions["a"], "progress", key)
		journalError(t, err, nil)
		collabReceive(t, f.h.WorkStatusResults())
	}
	source := capturedCheckpoint(t, f.h)
	for _, assignments := range []bool{false, true} {
		current := o.CollaborationOptions
		assigned := *current.AssignedWork
		assigned.Work = nil
		if assignments {
			assigned.MaxAssignments = 1
		} else {
			assigned.MaxReports = 1
		}
		current.AssignedWork = &assigned
		r, request, _ := resumeCandidates(t, source, CheckpointCollaborationOptions{CollaborationOptions: current}, false)
		request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
			t.Fatal("over-limit history reached authorization")
			return CheckpointRecoveryExclusion{}, nil
		})
		_, err := r.Resume(context.Background(), request)
		journalError(t, err, ErrWorkLimit)
		snapshot := r.owner.core.Snapshot()
		journalFailIf(t, len(snapshot.Participants) != 0 || len(snapshot.Work) != 0 || snapshot.Recovery != nil, "over-limit history published")
	}
}

func TestCheckpointRecoveryConfigurationRetainsOwningAgent(t *testing.T) {
	t.Parallel()
	_, a := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	registry := map[string]*Agent{"candidate": a}
	c := NewCheckpointRecoveryConfiguration(CheckpointCollaborationOptions{}, SupervisorOptions{Candidates: registry})
	journalFailIf(t, c.supervisor.Candidates["candidate"] != a, "configuration copied an owning Agent wrapper")
	delete(registry, "candidate")
	journalFailIf(t, c.supervisor.Candidates["candidate"] != a, "configuration retained the caller's map")
}

func TestCheckpointResumeExclusionAcquisitionCancellation(t *testing.T) {
	t.Parallel()
	for _, closeCore := range []bool{false, true} {
		t.Run(map[bool]string{false: "reservation", true: "core"}[closeCore], func(t *testing.T) {
			old := newRuntimeJournalTest(t, CollaborationOptions{}, &CheckpointJournalOptions{})
			_, a := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
			attachTest(t, old, "a", a)
			r, request, _ := resumeCandidates(t, capturedCheckpoint(t, old), CheckpointCollaborationOptions{}, false)
			entered := make(chan struct{})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel() // Also bounds cleanup if propagation regresses.
			request.Authority = NewCheckpointRecoveryAuthority(func(ctx context.Context, _ CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				close(entered)
				<-ctx.Done()
				return CheckpointRecoveryExclusion{}, ctx.Err()
			})
			done := make(chan error, 1)
			go func() { _, err := r.Resume(ctx, request); done <- err }()
			collabDone(t, entered)
			if closeCore {
				collabClose(t, r.owner.core)
			} else {
				journalError(t, r.Close(), nil)
			}
			select {
			case err := <-done:
				journalFailIf(t, !errors.Is(err, context.Canceled), "acquisition did not inherit cancellation", err)
			case <-time.After(time.Second):
				t.Fatal("reservation/core cancellation did not reach acquisition")
			}
			for _, b := range request.Bindings {
				journalFailIf(t, b.Agent.Status().Closed, "acquisition cancellation closed borrowed agent")
			}
		})
	}
}

func TestCheckpointResumeAcquisitionContextRemainsLiveUntilShutdown(t *testing.T) {
	t.Parallel()
	old := newRuntimeJournalTest(t, CollaborationOptions{}, &CheckpointJournalOptions{})
	_, a := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	attachTest(t, old, "a", a)
	r, request, _ := resumeCandidates(t, capturedCheckpoint(t, old), CheckpointCollaborationOptions{}, false)
	var acquired context.Context
	released := make(chan struct{})
	request.Authority = NewCheckpointRecoveryAuthority(func(ctx context.Context, _ CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
		collabClose(t, old)
		acquired = ctx
		return CheckpointRecoveryExclusion{Context: ctx, Release: func() { close(released) }}, nil
	})
	_, err := r.Resume(context.Background(), request)
	journalError(t, err, nil)
	journalError(t, acquired.Err(), nil)
	journalError(t, r.owner.core.Err(), nil)
	collabClose(t, r.owner.core)
	collabDone(t, released)
	journalError(t, acquired.Err(), context.Canceled)
}
