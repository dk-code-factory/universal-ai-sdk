package agents

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func checkpointHandlerFixture(t *testing.T, prebound bool, handler func(context.Context, WorkEscalation) error) (*assignedFixture, *coordinatorFakeClock) {
	t.Helper()
	return checkpointLivenessFixture(t, prebound, 1, func(o *collaborationOptions) { o.WorkLiveness.Handler = handler })
}
func checkpointHandlers(t *testing.T, h *Collaboration) []checkpointStateRecord {
	t.Helper()
	_, rows, _ := runtimeJournalState(t, h)
	var out []checkpointStateRecord
	for _, r := range rows {
		if r.Physical != nil && r.Physical.Handler != nil {
			out = append(out, r)
		}
	}
	return out
}

func TestCheckpointLivenessRetiredHandlerReassignment(t *testing.T) {
	t.Parallel()
	for _, prebound := range []bool{false, true} {
		t.Run(map[bool]string{false: "generic", true: "prebound"}[prebound], func(t *testing.T) {
			entered, cancelled := make(chan struct{}), make(chan struct{})
			f, clock := checkpointTimerFixture(t, prebound, func(o *collaborationOptions) {
				o.WorkLiveness.MaxPings = 1
				o.WorkLiveness.Handler = func(ctx context.Context, _ WorkEscalation) error {
					close(entered)
					<-ctx.Done()
					close(cancelled)
					return ctx.Err()
				}
			})
			initial := checkpointTimerStart(t, f, "retired-handler")
			checkpointTimerInitialDone(t, f, initial)
			livenessTick(f.h, clock, 100*time.Millisecond)
			ping := collabReceive(t, f.sessions)
			collabEventually(t, func() bool {
				row := livenessRow(t, f.h, ping.request.WorkID, ping.request.Participant)
				return len(row.Pings) == 1 && row.Pings[0].Accepted && row.Pings[0].TaskID == ping.request.TaskID
			})
			livenessReport(t, ping, "progress", "new generation")
			collabReceive(t, f.h.WorkStatusResults())
			close(ping.finish)
			collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
			livenessTick(f.h, clock, 100*time.Millisecond)
			collabDone(t, entered)
			journalFailIf(t, checkpointTimerRows(t, f.h)[0].Reason != "ping_limit", "missing initial retirement")
			capturedCheckpoint(t, f.h)
			work := findOwnershipWork(t, f.h, "retired-handler")
			applyOwnership(t, f.h, "move-retired", ownershipChange(work, "reassign", "b"))
			collabDone(t, cancelled)
			collabEventually(t, func() bool { return checkpointHandlers(t, f.h)[0].Physical.Settled })
			journalFailIf(t, findOwnershipWork(t, f.h, work.WorkID).Status.terminal() || checkpointTimerRows(t, f.h)[0].Reason != "ping_limit", "retirement identity changed")
			d := checkpointPublicDocument(t, capturedCheckpoint(t, f.h))
			fences := 0
			for _, row := range d.Records {
				if f := row.Fence; f != nil && f.AssignmentID == work.Assignments[0].AssignmentID && f.Epoch == work.Assignments[0].Epoch {
					fences++
					journalFailIf(t, !f.PhysicalSettled, "handler return left stale fence")
				}
			}
			journalFailIf(t, fences != 1, "missing original settled fence")
		})
	}
}
func TestCheckpointLivenessRetiredPhysicalReassignment(t *testing.T) {
	t.Parallel()
	for _, prebound := range []bool{false, true} {
		t.Run(map[bool]string{false: "generic", true: "prebound"}[prebound], func(t *testing.T) {
			entered := make(chan struct{}, 1)
			f, clock := checkpointTimerFixture(t, prebound, func(o *collaborationOptions) {
				o.WorkLiveness.MaxWorkers, o.WorkLiveness.HandlerTimeout = 1, time.Second
				o.WorkLiveness.Handler = func(ctx context.Context, _ WorkEscalation) error {
					entered <- struct{}{}
					<-ctx.Done()
					return ctx.Err()
				}
			})
			first := checkpointTimerStart(t, f, "held-handler")
			second := assignedInput("physical-retirement", false)
			second.Assignments = second.Assignments[1:]
			f.input <- second
			journalFailIf(t, !collabReceive(t, f.h.AssignedAdmissions()).Admitted, "second admission")
			other := collabReceive(t, f.sessions)
			close(first.finish)
			close(other.finish)
			collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.nativeActive == 0 })
			livenessTick(f.h, clock, 100*time.Millisecond)
			pings := map[string]collaborationToolSession{}
			for range 2 {
				s := collabReceive(t, f.sessions)
				pings[s.request.Participant] = s
			}
			livenessTick(f.h, clock, 50*time.Millisecond)
			collabReceive(t, entered)
			var retired checkpointTimerRecord
			for _, row := range checkpointTimerRows(t, f.h) {
				if row.Reason == "worker_limit" {
					retired = row
				}
			}
			journalFailIf(t, !retired.Retired || !retired.Physical, "missing physical retirement", retired)
			capturedCheckpoint(t, f.h)
			work := findOwnershipWork(t, f.h, "physical-retirement")
			for _, a := range work.Assignments {
				if a.AssignmentID == retired.AssignmentID {
					applyOwnership(t, f.h, "move-physical", WorkOwnershipChange{WorkID: work.WorkID, AssignmentID: a.AssignmentID, Kind: "reassign", Participant: "a", Content: "new owner", Revision: work.Revision, Epoch: a.Epoch})
				}
			}
			capturedCheckpoint(t, f.h)
			close(pings[retired.Participant].finish)
			collabEventually(t, func() bool {
				for _, row := range checkpointTimerRows(t, f.h) {
					if row.AssignmentID == retired.AssignmentID {
						return !row.Physical && row.Reason == "worker_limit"
					}
				}
				return false
			})
			// Timer settlement wakes the collaboration loop, which then publishes
			// the ownership fence. Wait for that journal cut before capturing it.
			collabEventually(t, func() bool {
				_, rows, _ := runtimeJournalState(t, f.h)
				for _, row := range rows {
					if fence := row.Fence; fence != nil && fence.AssignmentID == retired.AssignmentID && fence.Epoch == retired.Epoch {
						return fence.PhysicalSettled
					}
				}
				return false
			})
			capturedCheckpoint(t, f.h)
		})
	}
}
func TestCheckpointLivenessHandlerPhysicalLifecycle(t *testing.T) {
	t.Parallel()
	for _, prebound := range []bool{false, true} {
		for _, mode := range []string{"handled", "error", "timeout", "updated", "cancelled", "close"} {
			t.Run(map[bool]string{false: "generic/", true: "prebound/"}[prebound]+mode, func(t *testing.T) {
				entered, release := make(chan struct{}), make(chan struct{})
				checked := make(chan error, 1)
				var once sync.Once
				var f *assignedFixture
				f, clock := checkpointHandlerFixture(t, prebound, func(context.Context, WorkEscalation) error {
					err := checkpointCallbackReenter(f.h, time.Second)
					checked <- err
					if err != nil {
						return err
					}
					close(entered)
					<-release
					if mode == "error" || mode == "timeout" {
						return errors.New("secret handler failure")
					}
					return nil
				})
				t.Cleanup(func() { once.Do(func() { close(release) }) })
				initial := checkpointTimerStart(t, f, "handler")
				checkpointTimerInitialDone(t, f, initial)
				livenessTick(f.h, clock, 100*time.Millisecond)
				ping := collabReceive(t, f.sessions)
				livenessTick(f.h, clock, 50*time.Millisecond)
				journalError(t, collabReceive(t, checked), nil)
				collabDone(t, entered)
				running := checkpointHandlers(t, f.h)
				journalFailIf(t, len(running) != 1, running)
				p := running[0].Physical
				journalFailIf(t, p.Kind != "handler" || p.Owner != "liveness" || !p.Invoked || p.Returned || p.Settled || p.Handler.State != "running", p)
				timer := checkpointTimerRows(t, f.h)[0]
				journalFailIf(t, len(timer.Handlers) != 1 || timer.Handlers[0].ID != running[0].ID || timer.Handlers[0].Deadline != p.Handler.Deadline || timer.Handlers[0].Generation != p.Generation, timer, p)
				checkpointPipelineDocument(t, f.h)
				capturedCheckpoint(t, f.h)
				var closed chan struct{}
				switch mode {
				case "timeout":
					livenessTick(f.h, clock, 25*time.Millisecond)
				case "updated":
					livenessReport(t, ping, "progress", "new generation")
					collabReceive(t, f.h.WorkStatusResults())
				case "cancelled":
					f.control <- CollaborationControl{CancelWorkID: "handler"}
					collabEventually(t, func() bool { return checkpointTimerRows(t, f.h)[0].Retired })
				case "close":
					closed = make(chan struct{})
					go func() { f.h.Close(); close(closed) }()
					collabEventually(t, func() bool { return checkpointTimerRows(t, f.h)[0].Retired })
				}
				before := checkpointHandlers(t, f.h)[0].Physical
				journalFailIf(t, before.Returned || before.Settled || before.Handler.Timer != p.Handler.Timer, before)
				if mode == "timeout" {
					journalFailIf(t, !before.Handler.TimedOut || before.Handler.State != "timeout", before)
				}
				if mode == "handled" || mode == "error" {
					once.Do(func() { close(release) })
					collabEventually(t, func() bool { return checkpointHandlers(t, f.h)[0].Physical.Settled })
				}
				if mode == "handled" || mode == "error" || mode == "timeout" {
					f.h.mu.Lock()
					f.h.liveness.retireLocked(f.h.liveness.rows[0], "cancelled")
					f.h.mu.Unlock()
				}
				close(ping.finish)
				collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
				if mode == "updated" {
					other := checkpointTimerStart(t, f, "independent")
					checkpointTimerInitialDone(t, f, other)
				}
				f.h.mu.Lock()
				outstanding := f.h.liveness.workWorkersLocked(f.h.byID["handler"])
				f.h.mu.Unlock()
				want := 1
				if mode == "handled" || mode == "error" {
					want = 0
				}
				journalFailIf(t, outstanding != want, "handler physical gate", outstanding)
				if closed != nil {
					select {
					case <-closed:
						t.Fatal("close ignored running handler")
					default:
					}
				}
				capturedCheckpoint(t, f.h)
				once.Do(func() { close(release) })
				collabEventually(t, func() bool { return checkpointHandlers(t, f.h)[0].Physical.Settled })
				after := checkpointHandlers(t, f.h)[0].Physical
				journalFailIf(t, !after.Returned || !after.Invoked || after.Handler.Timer != p.Handler.Timer || after.Handler.Deadline != p.Handler.Deadline, after)
				switch mode {
				case "handled":
					journalFailIf(t, after.Handler.State != "handled" || after.Handler.Late, after)
				case "error":
					journalFailIf(t, after.Handler.State != "failed" || after.Error.Category == "none", after)
				case "timeout":
					journalFailIf(t, after.Handler.State != "timeout" || !after.Handler.Late || after.Error.Category == "none", after)
				default:
					journalFailIf(t, after.Handler.State != "stale" || !after.Handler.Late, after)
				}
				if closed != nil {
					collabDone(t, closed)
				}
				collabEventually(t, func() bool { return len(checkpointTimerRows(t, f.h)[0].Handlers) == 0 })
				journalFailIf(t, f.h.Err() != nil, f.h.Err())
				checkpointPipelineDocument(t, f.h)
				raw := string(documentJSON(t, nativeDocument(t, f.h)))
				journalFailIf(t, strings.Contains(raw, "secret handler failure"), "handler error leaked")
				capturedCheckpoint(t, f.h)
			})
		}
	}
}

func TestCheckpointLivenessHandlerProtectedReturn(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f, clock := checkpointHandlerFixture(t, true, func(context.Context, WorkEscalation) error { close(entered); <-release; return nil })
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	initial := checkpointTimerStart(t, f, "protected-handler")
	checkpointTimerInitialDone(t, f, initial)
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	livenessTick(f.h, clock, 50*time.Millisecond)
	collabDone(t, entered)
	f.control <- CollaborationControl{CancelWorkID: "protected-handler"}
	collabEventually(t, func() bool { return checkpointTimerRows(t, f.h)[0].Retired })
	close(ping.finish)
	collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
	f.h.mu.Lock()
	f.h.journal.mu.Lock()
	saved := f.h.journal.snapshot.ValidationUsed
	injected := f.h.journal.snapshot.Options.MaxValidationBytes - f.h.journal.snapshot.ValidationReserved - saved
	f.h.journal.snapshot.ValidationUsed += injected
	f.h.journal.mu.Unlock()
	f.h.mu.Unlock()
	once.Do(func() { close(release) })
	collabEventually(t, func() bool {
		return checkpointHandlers(t, f.h)[0].Physical.Settled && len(checkpointTimerRows(t, f.h)[0].Handlers) == 0
	})
	f.h.mu.Lock()
	f.h.journal.mu.Lock()
	f.h.journal.snapshot.ValidationUsed -= injected
	f.h.journal.mu.Unlock()
	f.h.mu.Unlock()
	journalFailIf(t, f.h.Err() != nil, f.h.Err())
	checkpointPipelineDocument(t, f.h)
}

func TestCheckpointLivenessHandlerStrictHistory(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f, clock := checkpointHandlerFixture(t, true, func(context.Context, WorkEscalation) error { close(entered); <-release; return nil })
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	initial := checkpointTimerStart(t, f, "strict-handler")
	checkpointTimerInitialDone(t, f, initial)
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	livenessTick(f.h, clock, 50*time.Millisecond)
	collabDone(t, entered)
	close(ping.finish)
	once.Do(func() { close(release) })
	collabEventually(t, func() bool { return checkpointHandlers(t, f.h)[0].Physical.Settled })
	s, _, _ := runtimeJournalState(t, f.h)
	checked := 0
	for i, r := range s.Records {
		if r.Kind != "liveness_handler" {
			continue
		}
		journalError(t, checkpointLivenessHistory(r, s.Records[:i]), nil)
		mutations := []func(*checkpointJournalRecord){
			func(v *checkpointJournalRecord) { v.Changes[0].After.Physical.Handler = nil },
			func(v *checkpointJournalRecord) { v.Changes[0].After.Physical.Handler.Timer.Version++ },
			func(v *checkpointJournalRecord) { v.Changes[0].After.Physical.Handler.Deadline.Seconds++ },
			func(v *checkpointJournalRecord) { v.Changes[0].After.Physical.Handler.Ordinal++ },
			func(v *checkpointJournalRecord) { v.Changes[0].After.Physical.Generation++ },
			func(v *checkpointJournalRecord) { v.Changes[0].After.Physical.Kind = "callback" },
			func(v *checkpointJournalRecord) { v.Changes[0].After.Physical.AgentID = "different" },
			func(v *checkpointJournalRecord) { v.Terminal = !v.Terminal },
		}
		if r.Changes[0].Before != nil {
			mutations = append(mutations, func(v *checkpointJournalRecord) { v.ReservationID = "different" })
		}
		for _, mutate := range mutations {
			copy, err := checkpointCopyData(r, 1<<20)
			journalError(t, err, nil)
			mutate(&copy)
			journalFailIf(t, checkpointLivenessHistory(copy, s.Records[:i]) == nil, "corrupt handler accepted", i)
			checked++
		}
	}
	journalFailIf(t, checked < 25, "missing physical phases", checked)
	checkpointPipelineDocument(t, f.h)
}

func TestCheckpointLivenessHandlerReservationFailureBeforeInvocation(t *testing.T) {
	t.Parallel()
	invoked := make(chan struct{}, 1)
	f, clock := checkpointHandlerFixture(t, true, func(context.Context, WorkEscalation) error { invoked <- struct{}{}; return nil })
	initial := checkpointTimerStart(t, f, "bounded-handler")
	checkpointTimerInitialDone(t, f, initial)
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	f.h.mu.Lock()
	f.h.journal.mu.Lock()
	maximum := f.h.journal.snapshot.Options.MaxReservations
	// One membership reservation and its timer update fit; physical admission does not.
	f.h.journal.snapshot.Options.MaxReservations = uint64(len(f.h.journal.reservations)) + 3
	f.h.journal.mu.Unlock()
	f.h.mu.Unlock()
	livenessTick(f.h, clock, 50*time.Millisecond)
	select {
	case <-invoked:
		t.Fatal("handler invoked without reserved terminal")
	default:
	}
	journalFailIf(t, !errors.Is(f.h.Err(), ErrCheckpointLimit), f.h.Err())
	journalFailIf(t, len(checkpointHandlers(t, f.h)) != 0 || len(checkpointTimerRows(t, f.h)[0].Handlers) != 0, "provisional physical owner published")
	f.h.mu.Lock()
	workers := f.h.liveness.workers
	f.h.journal.mu.Lock()
	f.h.journal.snapshot.Options.MaxReservations = maximum
	f.h.journal.mu.Unlock()
	f.h.mu.Unlock()
	journalFailIf(t, workers != 0, workers)
	close(ping.finish)
}

func TestCheckpointLivenessHandlerRetiredBeforeClaim(t *testing.T) {
	t.Parallel()
	invoked := make(chan struct{}, 1)
	f, clock := checkpointHandlerFixture(t, true, func(context.Context, WorkEscalation) error { invoked <- struct{}{}; return nil })
	initial := checkpointTimerStart(t, f, "retired-handler")
	checkpointTimerInitialDone(t, f, initial)
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	f.h.mu.Lock()
	// Keep the automatic timer loop from claiming the handler between the
	// deadline advance and this test's deliberate retirement.
	clock.Advance(50 * time.Millisecond)
	f.h.advanceLivenessLocked()
	f.h.liveness.retireLocked(f.h.liveness.rows[0], "cancelled")
	f.h.mu.Unlock()
	collabEventually(t, func() bool { rows := checkpointHandlers(t, f.h); return len(rows) == 1 && rows[0].Physical.Settled })
	p := checkpointHandlers(t, f.h)[0].Physical
	journalFailIf(t, p.Invoked || !p.Handler.Late || p.Handler.State != "stale" || p.Effects != "not_started", p)
	select {
	case <-invoked:
		t.Fatal("retired handler invoked")
	default:
	}
	close(ping.finish)
	checkpointPipelineDocument(t, f.h)
}

func TestCheckpointLivenessHandlerFailedObservationStillReturns(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f, clock := checkpointHandlerFixture(t, true, func(context.Context, WorkEscalation) error { close(entered); <-release; return nil })
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	initial := checkpointTimerStart(t, f, "poisoned-handler")
	checkpointTimerInitialDone(t, f, initial)
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	livenessTick(f.h, clock, 50*time.Millisecond)
	collabDone(t, entered)
	f.h.mu.Lock()
	f.h.journal.mu.Lock()
	for e := range f.h.liveness.handlers {
		id := e.checkpointPhysical.owner.reservation
		r := f.h.journal.reservations[id]
		// Exhaust only this observer's normal allowance; its terminal stays held.
		f.h.journal.snapshot.Reserved = checkpointBudgetSubtract(f.h.journal.snapshot.Reserved, r.Normal)
		r.Normal = checkpointJournalBudget{}
		f.h.journal.reservations[id] = r
	}
	f.h.journal.mu.Unlock()
	f.h.mu.Unlock()
	livenessTick(f.h, clock, 25*time.Millisecond)
	journalFailIf(t, !errors.Is(f.h.Err(), ErrCheckpointLimit), f.h.Err())
	once.Do(func() { close(release) })
	collabEventually(t, func() bool {
		return checkpointHandlers(t, f.h)[0].Physical.Settled && len(checkpointTimerRows(t, f.h)[0].Handlers) == 0
	})
	p := checkpointHandlers(t, f.h)[0].Physical
	journalFailIf(t, !p.Handler.Incomplete || !p.Handler.TimedOut || !p.Handler.Late || p.Error.Category != "none", p)
	f.h.mu.Lock()
	f.h.liveness.retireLocked(f.h.liveness.rows[0], "cancelled")
	f.h.mu.Unlock()
	close(ping.finish)
	collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
	err := checkpointValidateDocument(nativeDocument(t, f.h), checkpointReadLimits{MaxBytes: 64 << 20})
	journalFailIf(t, !errors.Is(err, ErrCheckpointInvalid) || !strings.Contains(err.Error(), "handler_incomplete"), err)
}

func TestCheckpointLivenessHandlerDeadlineOrderings(t *testing.T) {
	t.Parallel()
	for _, pending := range []bool{false, true} {
		t.Run(map[bool]string{false: "return_first", true: "pending_timeout"}[pending], func(t *testing.T) {
			entered, release, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once sync.Once
			f, clock := checkpointHandlerFixture(t, true, func(context.Context, WorkEscalation) error { close(entered); <-release; close(exited); return nil })
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			initial := checkpointTimerStart(t, f, "deadline-order")
			checkpointTimerInitialDone(t, f, initial)
			livenessTick(f.h, clock, 100*time.Millisecond)
			ping := collabReceive(t, f.sessions)
			clock.Advance(50 * time.Millisecond)
			f.h.mu.Lock()
			f.h.advanceLivenessLocked()
			if pending {
				clock.Advance(25 * time.Millisecond)
				f.h.advanceLivenessLocked()
			}
			f.h.mu.Unlock()
			collabDone(t, entered)
			if !pending {
				func() {
					f.h.mu.Lock()
					defer f.h.mu.Unlock()
					clock.Advance(25 * time.Millisecond)
					once.Do(func() { close(release) })
					collabDone(t, exited)
					for e := range f.h.liveness.handlers {
						collabDone(t, e.context.Done())
						journalFailIf(t, e.timedOut, "timer processor won return-first cut")
					}
				}()
			} else {
				once.Do(func() { close(release) })
			}
			collabEventually(t, func() bool { return checkpointHandlers(t, f.h)[0].Physical.Settled })
			p := checkpointHandlers(t, f.h)[0].Physical
			journalFailIf(t, !p.Handler.TimedOut || !p.Handler.Late || p.Handler.State != "timeout" || p.Handler.Incomplete || f.h.Err() != nil, p, f.h.Err())
			f.h.mu.Lock()
			f.h.liveness.retireLocked(f.h.liveness.rows[0], "cancelled")
			f.h.mu.Unlock()
			close(ping.finish)
			collabEventually(t, func() bool { return !checkpointTimerRows(t, f.h)[0].Physical })
			checkpointPipelineDocument(t, f.h)
		})
	}
}

func TestCheckpointLivenessHandlerExclusiveReservation(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}, 2), make(chan struct{})
	var once sync.Once
	f, clock := checkpointHandlerFixture(t, true, func(context.Context, WorkEscalation) error { entered <- struct{}{}; <-release; return nil })
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	for _, id := range []string{"first", "second"} {
		initial := checkpointTimerStart(t, f, id)
		checkpointTimerInitialDone(t, f, initial)
	}
	livenessTick(f.h, clock, 100*time.Millisecond)
	ping := collabReceive(t, f.sessions)
	livenessTick(f.h, clock, 50*time.Millisecond)
	collabReceive(t, entered)
	collabReceive(t, entered)
	s, _, _ := runtimeJournalState(t, f.h)
	first := ""
	checked := false
	for i, r := range s.Records {
		if r.Kind != "liveness_handler" || r.Changes[0].Before != nil {
			continue
		}
		if first == "" {
			first = r.ReservationID
			continue
		}
		journalError(t, checkpointLivenessHistory(r, s.Records[:i]), nil)
		r.ReservationID = first
		journalFailIf(t, checkpointLivenessHistory(r, s.Records[:i]) == nil, "shared handler reservation accepted")
		checked = true
	}
	journalFailIf(t, !checked, "missing second admission")
	close(ping.finish)
	once.Do(func() { close(release) })
}

func TestCheckpointLivenessHandlerLegacyWork(t *testing.T) {
	t.Parallel()
	input := make(chan Work, 1)
	clock := newCoordinatorClock()
	entered, finish, backend := ownerBlockedBackend(nil)
	handlerEntered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	options := livenessOptions(clock)
	options.Handler = func(context.Context, WorkEscalation) error { close(handlerEntered); <-release; return nil }
	h, _, _ := ownerJournalFixture(t, CollaborationOptions{Work: input, WorkLiveness: options}, &CheckpointJournalOptions{}, backend)
	t.Cleanup(finish)
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	input <- Work{ID: "legacy-handler", Assignee: "p", Goal: "private"}
	receipt := collabReceive(t, h.Admissions())
	journalFailIf(t, !receipt.Admitted, receipt)
	collabReceive(t, entered)
	livenessTick(h, clock, 100*time.Millisecond)
	livenessTick(h, clock, 50*time.Millisecond)
	collabDone(t, handlerEntered)
	p := checkpointHandlers(t, h)[0].Physical
	timer := checkpointTimerRows(t, h)[0]
	journalFailIf(t, p.AssignmentID != "" || p.Epoch != 0 || timer.Epoch != 0 || timer.OriginalEpoch != 1 || !p.Invoked, p, timer)
	checkpointPipelineDocument(t, h)
	closed := make(chan struct{})
	go func() { h.Close(); close(closed) }()
	collabEventually(t, func() bool { return checkpointTimerRows(t, h)[0].Retired })
	journalFailIf(t, checkpointHandlers(t, h)[0].Physical.Returned, "legacy handler gate lost")
	finish()
	once.Do(func() { close(release) })
	collabDone(t, closed)
	journalFailIf(t, h.Err() != nil, h.Err())
	checkpointPipelineDocument(t, h)
}
