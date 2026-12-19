package agents

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func checkpointTimerFixture(t *testing.T, prebound bool, adjust func(*collaborationOptions)) (*assignedFixture, *coordinatorFakeClock) {
	t.Helper()
	return checkpointLivenessFixture(t, prebound, 2, adjust)
}
func checkpointLivenessFixture(t *testing.T, prebound bool, concurrency int, adjust func(*collaborationOptions)) (*assignedFixture, *coordinatorFakeClock) {
	t.Helper()
	input := make(chan AssignedWork, 8)
	clock := newCoordinatorClock()
	opts := collaborationOptions{Journal: &CheckpointJournalOptions{}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: clock}, Participants: &ParticipantOptions{}, WorkLiveness: livenessOptions(clock)}}
	ownershipOptions(&opts.CollaborationOptions)
	f := newPipelineAssignedFixture(t, prebound, concurrency, opts, adjust)
	f.input = input
	return f, clock
}
func checkpointTimerStart(t *testing.T, f *assignedFixture, id string) collaborationToolSession {
	t.Helper()
	w := assignedInput(id, false)
	w.Assignments = w.Assignments[:1]
	f.input <- w
	r := collabReceive(t, f.h.AssignedAdmissions())
	journalFailIf(t, !r.Admitted, r)
	return collabReceive(t, f.sessions)
}
func checkpointTimerRows(t *testing.T, h *Collaboration) []checkpointTimerRecord {
	t.Helper()
	_, rows, _ := runtimeJournalState(t, h)
	var out []checkpointTimerRecord
	for _, r := range rows {
		if r.Timer != nil {
			out = append(out, *r.Timer)
		}
	}
	return out
}
func checkpointTimerInitialDone(t *testing.T, f *assignedFixture, s collaborationToolSession) {
	t.Helper()
	close(s.finish)
	f.h.mu.Lock()
	a := f.h.byID[s.request.WorkID].assigned.assignments[0]
	r := a.initial
	f.h.mu.Unlock()
	collabDone(t, r.done)
	// The assignment observer publishes its outcome after native settlement.
	// Replacement read sets include that publication and its revision change.
	collabEventually(t, func() bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		return a.row.Outcome != nil
	})
}
func TestCheckpointLivenessOriginalUpdateAndPhysical(t *testing.T) {
	t.Parallel()
	for _, prebound := range []bool{false, true} {
		t.Run(map[bool]string{false: "generic", true: "prebound"}[prebound], func(t *testing.T) {
			f, clock := checkpointTimerFixture(t, prebound, nil)
			initial := checkpointTimerStart(t, f, "timer")
			checkpointTimerInitialDone(t, f, initial)
			first := checkpointTimerRows(t, f.h)[0]
			journalFailIf(t, !first.Armed || first.Generation != 1 || !first.Deadline.Present || first.AnnouncementTaskID != initial.request.TaskID, first)
			livenessTick(f.h, clock, 99*time.Millisecond)
			journalFailIf(t, len(checkpointTimerRows(t, f.h)[0].Pings) != 0, "early ping")
			livenessTick(f.h, clock, time.Millisecond)
			ping := collabReceive(t, f.sessions)
			before := checkpointTimerRows(t, f.h)[0]
			livenessReport(t, ping, "progress", "explicit")
			collabReceive(t, f.h.WorkStatusResults())
			after := checkpointTimerRows(t, f.h)[0]
			journalFailIf(t, after.Generation != 2 || after.UpdateSequence != 1 || after.LastReportID == "" || after.Deadline != first.Deadline || after.Logical || !after.Physical || after.Pings[0].Generation != 1 || after.Pings[0].IssuedAt != before.Pings[0].IssuedAt || after.Pings[0].ResponseDeadline != before.Pings[0].ResponseDeadline, first, before, after)
			native := nativeLast(t, f.h)
			journalFailIf(t, native.Liveness == nil || native.Liveness.PingID != after.Pings[0].ID || native.IntentID != after.Pings[0].NativeIntentID || !native.Physical.Accepted || native.Physical.Returned, native)
			checkpointPipelineDocument(t, f.h)
			capturedCheckpoint(t, f.h)
			close(ping.finish)
			collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
			got := checkpointTimerRows(t, f.h)[0]
			journalFailIf(t, got.Pings[0].Physical || got.Pings[0].Logical, got)
			f.control <- CollaborationControl{CancelWorkID: "timer"}
			collabReceive(t, f.h.AssignedOutcomes())
			journalFailIf(t, !checkpointTimerRows(t, f.h)[0].Retired, "timer not retired")
			checkpointPipelineDocument(t, f.h)
			raw := documentJSON(t, nativeDocument(t, f.h))
			journalFailIf(t, bytes.Contains(raw, []byte("explicit update")) || bytes.Contains(raw, []byte("shared goal")), "content off leaked")
			capturedCheckpoint(t, f.h)
		})
	}
}

// Exercise the actual controller/workload boundary while deliberately retaining
// h.mu, so the infrastructure queued callback cannot refresh its W4 receipt.
func TestCheckpointLivenessAcceptedBeforeQueuedAndRejectedPermit(t *testing.T) {
	t.Parallel()
	for _, reject := range []bool{false, true} {
		t.Run(map[bool]string{false: "lagging_receipt", true: "queue_reject"}[reject], func(t *testing.T) {
			f, clock := checkpointTimerFixture(t, false, nil)
			initial := checkpointTimerStart(t, f, "cut")
			if !reject {
				checkpointTimerInitialDone(t, f, initial)
			}
			f.h.mu.Lock()
			locked := true
			defer func() {
				if locked {
					f.h.mu.Unlock()
				}
			}()
			clock.Advance(100 * time.Millisecond)
			p := f.h.liveness.advanceLocked()[0]
			a := p.record.key.assignment
			ctx := context.WithValue(f.h.byID["cut"].assigned.execution, nativeIntentGuardKey{}, &nativeIntentGuard{liveness: p})
			r := &collaborationIntentRequest{context: ctx, work: f.h.byID["cut"], announcement: -1, intent: collaborationNativeIntent{kind: "liveness", ping: p, assignment: a, lease: a.lease, correlation: p.record.row.Correlation}}
			journalError(t, f.h.checkpointNativeIntentLocked(r), nil)
			journalError(t, r.checkpoint.observe("submitting", "", false, nil, nil), nil)
			if reject {
				filler, e := a.lease.agent.c.submitOwned(f.h.byID["cut"].assigned.execution, "queued filler", nil, MessageOptions{Correlation: r.intent.correlation}, f.h, nil)
				journalError(t, e, nil)
				t.Cleanup(func() { a.lease.agent.c.cancelQueued(filler) })
				a.lease.agent.c.team.work.mu.Lock()
				a.lease.agent.c.team.work.queueCapacity = 1
				a.lease.agent.c.team.work.mu.Unlock()
			}
			done := make(chan *TaskHandle, 1)
			errs := make(chan error, 1)
			var task *TaskHandle
			var submitErr error
			go func() {
				task, e := a.lease.agent.c.submitOwned(r.context, "private reminder", nil, MessageOptions{Correlation: r.intent.correlation}, f.h, f.h.nativeIntentEvent(r))
				done <- task
				errs <- e
			}()
			if reject {
				task, submitErr = collabReceive(t, done), collabReceive(t, errs)
			}
			// Journal read avoids h.mu: actual accepted observation precedes queued event.
			if !reject {
				collabEventually(t, func() bool {
					s, _, e := f.h.journal.read()
					if e != nil {
						return false
					}
					for _, v := range s.Records {
						if v.Native != nil && v.Native.IntentID == r.checkpoint.id && v.Native.Physical.Accepted {
							return true
						}
					}
					return false
				})
			}
			journalFailIf(t, !reject && p.record.row.Pings[0].Accepted, "receipt callback escaped owner lock")
			f.h.liveness.retireLocked(p.record, "cancelled")
			f.h.mu.Unlock()
			locked = false
			if !reject {
				task, submitErr = collabReceive(t, done), collabReceive(t, errs)
			}
			e := submitErr
			if reject {
				journalFailIf(t, task != nil || !errors.Is(e, ErrQueueFull) || p.acceptance.Load() != 1, task, e, p.acceptance.Load())
				journalError(t, r.checkpoint.outcome(Result{}, e), nil)
				journalError(t, r.checkpoint.observe("waited", "", false, nil, e), nil)
				f.h.mu.Lock()
				f.h.liveness.pingSettledLocked(p, Result{}, e)
				f.h.mu.Unlock()
			} else {
				journalError(t, e, nil)
				session := collabReceive(t, f.sessions)
				close(session.finish)
				wait, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				result, e := task.Wait(wait)
				journalError(t, r.checkpoint.outcome(result, e), nil)
				journalError(t, r.checkpoint.observe("waited", result.TaskID, false, nil, e), nil)
				f.h.mu.Lock()
				f.h.liveness.pingSettledLocked(p, result, e)
				f.h.mu.Unlock()
			}
			got := checkpointTimerRows(t, f.h)[0]
			journalFailIf(t, !got.Retired || got.Physical || len(got.Pings) != 1, got)
			n := nativeLast(t, f.h)
			journalFailIf(t, n.Liveness == nil || n.Physical.Accepted == reject || !n.Physical.Settled, n)
			if reject {
				// Keep the original native return from superseding the rejected
				// ping's last observation until that observation has been checked.
				close(initial.finish)
			}
			checkpointPipelineDocument(t, f.h)
		})
	}
}

func TestCheckpointLivenessReplacementOriginalLifetime(t *testing.T) {
	t.Parallel()
	for _, overflow := range []bool{false, true} {
		t.Run(map[bool]string{false: "updated", true: "receipt_overflow"}[overflow], func(t *testing.T) {
			f, clock := checkpointTimerFixture(t, true, func(o *collaborationOptions) {
				if overflow {
					o.WorkLiveness.ReceiptCapacity = 2
				}
			})
			candidate := replacementCandidate(t, f, "a", true)
			journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}), nil)
			initial := checkpointTimerStart(t, f, "replace")
			checkpointTimerInitialDone(t, f, initial)
			livenessTick(f.h, clock, 100*time.Millisecond)
			ping := collabReceive(t, f.sessions)
			if !overflow {
				livenessReport(t, ping, "progress", "before-replacement")
				collabReceive(t, f.h.WorkStatusResults())
			}
			before := checkpointTimerRows(t, f.h)[0]
			request := replacementRequest(t, f.h, "timer-replace")
			r, e := f.h.RequestReplacement(context.Background(), request)
			journalError(t, e, nil)
			q := collabReceive(t, f.h.CoordinatorRequests())
			journalFailIf(t, q.Replacement == nil || q.Replacement.Digest != r.Preparation.Digest, q)
			approved := make(chan struct{})
			go func() {
				f.h.coordinatorDecision(CoordinatorDecision{ID: "replace", RequestID: q.ID, ProposalID: q.Proposal.ProposalID, Kind: "replace", Revision: q.Revision})
				close(approved)
			}()
			collabDone(t, approved)
			result := replacementAwait(t, f.h, request.ID, func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			journalFailIf(t, !result.Applied, result)
			if overflow {
				journalFailIf(t, !errors.Is(f.h.Err(), ErrCollaborationOverflow), f.h.Err())
				close(ping.finish)
				collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
				checkpointPipelineDocument(t, f.h)
				return
			}
			rows := checkpointTimerRows(t, f.h)
			journalFailIf(t, len(rows) != 2 || !rows[0].Retired || !rows[0].Physical || rows[1].Epoch != 2 || rows[1].Armed || rows[0].Deadline != rows[1].Deadline || rows[0].Deadline != before.Deadline || rows[0].AgentID == rows[1].AgentID, rows)
			s, _, _ := runtimeJournalState(t, f.h)
			timers := 0
			for _, record := range s.Records {
				if record.ReplacementBatch != nil {
					for _, c := range record.Changes {
						if c.After.Timer != nil {
							timers++
						}
					}
				}
			}
			journalFailIf(t, timers != 2, "timer transition escaped interval", timers)
			checkpointPipelineDocument(t, f.h)
			close(ping.finish)
			collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
			checkpointPipelineDocument(t, f.h)
		})
	}
}

func TestCheckpointLivenessLegacyCloseAndAdmissionRollback(t *testing.T) {
	t.Parallel()
	clock := newCoordinatorClock()
	input := make(chan Work, 2)
	entered, finish, backend := ownerBlockedBackend(nil)
	h, _, _ := ownerJournalFixture(t, CollaborationOptions{Work: input, WorkLiveness: livenessOptions(clock)}, &CheckpointJournalOptions{}, backend)
	t.Cleanup(finish)
	before, _, _ := runtimeJournalState(t, h)
	h.mu.Lock()
	h.journal.mu.Lock()
	limit := h.journal.snapshot.Options.MaxReservations
	h.journal.snapshot.Options.MaxReservations = uint64(len(h.journal.reservations)) + 1
	h.journal.mu.Unlock()
	h.mu.Unlock()
	input <- Work{ID: "provisional", Assignee: "p", Goal: "private"}
	receipt := collabReceive(t, h.Admissions())
	journalFailIf(t, receipt.Admitted, receipt)
	after, _, _ := runtimeJournalState(t, h)
	journalFailIf(t, before.Used != after.Used || before.Reserved != after.Reserved || len(checkpointTimerRows(t, h)) != 0, "provisional timer published")
	h.mu.Lock()
	h.journal.mu.Lock()
	h.journal.snapshot.Options.MaxReservations = limit
	h.journal.mu.Unlock()
	h.mu.Unlock()
	input <- Work{ID: "legacy", Assignee: "p", Goal: "private"}
	receipt = collabReceive(t, h.Admissions())
	journalFailIf(t, !receipt.Admitted, receipt)
	collabDone(t, entered)
	timer := checkpointTimerRows(t, h)[0]
	journalFailIf(t, timer.Epoch != 0 || timer.OriginalEpoch != 1 || timer.AssignmentID != "" || !timer.Armed, timer)
	closed := make(chan struct{})
	go func() { h.Close(); close(closed) }()
	collabEventually(t, func() bool { return checkpointTimerRows(t, h)[0].Retired })
	select {
	case <-closed:
		t.Fatal("close lost actual owner")
	default:
	}
	finish()
	collabDone(t, closed)
	ownerDocumentValid(t, h)
}

func TestCheckpointLivenessProtectedReturnAndHandlerReferences(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var f *assignedFixture
	guarded := make(chan error, 1)
	f, clock := checkpointTimerFixture(t, true, func(o *collaborationOptions) {
		o.WorkLiveness.Handler = func(context.Context, WorkEscalation) error {
			err := checkpointCallbackReenter(f.h, time.Second)
			guarded <- err
			if err != nil {
				return err
			}
			close(entered)
			<-release
			return errors.New("private handler")
		}
	})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	initial := checkpointTimerStart(t, f, "protected")
	checkpointTimerInitialDone(t, f, initial)
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	livenessTick(f.h, clock, 50*time.Millisecond)
	journalError(t, collabReceive(t, guarded), nil)
	collabDone(t, entered)
	first := checkpointTimerRows(t, f.h)[0]
	journalFailIf(t, first.EscalationsIssued != 1 || len(first.Handlers) != 1 || first.Handlers[0].Generation != 1, first)
	livenessReport(t, ping, "progress", "updated-handler")
	collabReceive(t, f.h.WorkStatusResults())
	next := checkpointTimerRows(t, f.h)[0]
	journalFailIf(t, next.Generation != 2 || len(next.Handlers) != 1 || next.Handlers[0] != first.Handlers[0] || !next.Physical, next)
	f.h.mu.Lock()
	f.h.journal.mu.Lock()
	maximum := f.h.journal.snapshot.Options.MaxEntries
	f.h.journal.snapshot.Options.MaxEntries = f.h.journal.snapshot.Used.Entries + f.h.journal.snapshot.Reserved.Entries
	f.h.journal.mu.Unlock()
	r := f.h.liveness.rows[0]
	f.h.liveness.retireLocked(r, "deadline")
	f.h.mu.Unlock()
	close(ping.finish)
	collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
	journalFailIf(t, len(checkpointTimerRows(t, f.h)[0].Handlers) != 1, "ping return lost independent handler ownership")
	once.Do(func() { close(release) })
	collabEventually(t, func() bool {
		rows := checkpointTimerRows(t, f.h)
		return !rows[0].Physical && len(rows[0].Handlers) == 0
	})
	f.h.mu.Lock()
	f.h.journal.mu.Lock()
	f.h.journal.snapshot.Options.MaxEntries = maximum
	f.h.journal.mu.Unlock()
	f.h.mu.Unlock()
	final := checkpointTimerRows(t, f.h)[0]
	journalFailIf(t, !final.Retired || final.Generation != 2 || final.Deadline != first.Deadline, final)
	checkpointPipelineDocument(t, f.h)
}

func TestCheckpointLivenessStrictOriginalBinding(t *testing.T) {
	t.Parallel()
	f, clock := checkpointTimerFixture(t, true, nil)
	initial := checkpointTimerStart(t, f, "strict")
	checkpointTimerInitialDone(t, f, initial)
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	s, _, _ := runtimeJournalState(t, f.h)
	for i, r := range s.Records {
		if r.Native == nil || r.Native.Liveness == nil {
			continue
		}
		for _, mutate := range []func(*checkpointNativeRecord){func(v *checkpointNativeRecord) { v.Liveness = nil }, func(v *checkpointNativeRecord) { v.Liveness.Timer.Version++ }, func(v *checkpointNativeRecord) { v.Liveness.PingID = "different" }, func(v *checkpointNativeRecord) { v.Physical.AgentID = "different" }} {
			copy, e := checkpointCopyData(r, 1<<20)
			journalError(t, e, nil)
			mutate(copy.Native)
			if checkpointValidateNative(copy, s.Records[:i], s.Options.Content, checkpointReadLimits{MaxRecords: 65536}, 128) == nil {
				t.Fatal("rebound ping accepted")
			}
		}
	}
	row := checkpointTimerRows(t, f.h)[0]
	changed := row
	changed.Deadline.Seconds++
	journalFailIf(t, checkpointLivenessCompatible(&row, &changed), "original deadline changed")
	close(ping.finish)
}

func TestCheckpointLivenessClaimAndProtectedValidation(t *testing.T) {
	t.Parallel()
	f, clock := checkpointTimerFixture(t, true, nil)
	w := ownershipWork("claim", "")
	w.Assignments[0].Claimable = true
	w.Assignments[0].Candidates = []string{"a"}
	before := admitOwnershipWork(t, f, w)
	applyOwnership(t, f.h, "claim", ownershipChange(before, "claim", "a"))
	initial := collabReceive(t, f.sessions)
	checkpointTimerInitialDone(t, f, initial)
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	timer := checkpointTimerRows(t, f.h)[0]
	journalFailIf(t, !timer.Armed || !timer.Physical || timer.AnnouncementTaskID != initial.request.TaskID || timer.Epoch != before.Assignments[0].Epoch+1, timer)
	close(ping.finish)
	collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
	f.h.mu.Lock()
	f.h.journal.mu.Lock()
	saved := f.h.journal.snapshot.ValidationUsed
	exhausted := f.h.journal.snapshot.Options.MaxValidationBytes - f.h.journal.snapshot.ValidationReserved
	f.h.journal.snapshot.ValidationUsed = exhausted
	f.h.journal.mu.Unlock()
	f.h.liveness.retireLocked(f.h.liveness.rows[0], "deadline")
	retired := f.h.liveness.rows[0].checkpoint.reservation == ""
	f.h.journal.mu.Lock()
	f.h.journal.snapshot.ValidationUsed -= exhausted - saved
	f.h.journal.mu.Unlock()
	f.h.mu.Unlock()
	journalFailIf(t, !retired || f.h.Err() != nil, retired, f.h.Err())
	checkpointPipelineDocument(t, f.h)
}
