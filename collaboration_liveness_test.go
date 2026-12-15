package agents

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// These exercise the liveness state owner directly. They do not simulate W1
// report admission, W2 native dispatch, controller acceptance or accounting.
// End-to-end hooks and their race tests follow shared-file integration.
type livenessStateFixture struct {
	h     *Collaboration
	l     *collaborationLiveness
	clock *coordinatorFakeClock
	ctx   context.Context
}

func newLivenessStateFixture(t *testing.T, adjust func(*WorkLivenessOptions)) *livenessStateFixture {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h := &Collaboration{context: ctx, id: "collaboration", accepting: true, options: CollaborationOptions{WorkTimeout: 10 * time.Hour}, leases: make(map[string]*collaborationLease), byID: make(map[string]*collaborationWork), wake: make(chan struct{}, 1)}
	clock := newCoordinatorClock()
	o := WorkLivenessOptions{Clock: clock, InactivityInterval: 10 * time.Second, ResponseTimeout: 5 * time.Second, HandlerTimeout: 3 * time.Second, ReceiptCapacity: 128, EscalationCapacity: 128}
	if adjust != nil {
		adjust(&o)
	}
	l, err := newCollaborationLiveness(h, &o)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	f := &livenessStateFixture{h: h, l: l, clock: clock, ctx: ctx}
	t.Cleanup(func() {
		cancel()
		h.mu.Lock()
		l.stopLocked("test_cleanup")
		h.mu.Unlock()
		deadline := time.NewTimer(2 * time.Second)
		defer deadline.Stop()
		for {
			h.mu.Lock()
			n := l.workers
			h.mu.Unlock()
			if n == 0 {
				return
			}
			select {
			case <-h.wake:
			case <-deadline.C:
				t.Error("liveness handler cleanup timed out")
				return
			}
		}
	})
	return f
}
func (f *livenessStateFixture) work(t *testing.T, id, alias, instance string) (*collaborationWork, *assignedAssignment) {
	t.Helper()
	lease := f.h.leases[alias]
	if lease == nil {
		ctx, cancel := context.WithCancel(f.ctx)
		lease = &collaborationLease{context: ctx, cancel: cancel, agent: &Agent{c: &controller{id: instance, collaborationTools: &collaborationToolState{}}}}
		f.h.leases[alias] = lease
	}
	a := &assignedAssignment{lease: lease, row: WorkAssignmentSnapshot{WorkAssignment: WorkAssignment{Participant: alias, Responsibility: "responsibility"}, AssignmentID: id + "-assignment", AgentID: instance, Epoch: 1}}
	r := &assignedWorkRecord{row: AssignedWorkSnapshot{WorkID: id, Status: WorkPending, Revision: 1, Limits: WorkLimits{Timeout: 10 * time.Hour}}, assignments: []*assignedAssignment{a}, context: f.ctx, cancelExecution: func() {}}
	w := &collaborationWork{row: CollaborationWork{Correlation: Correlation{CollaborationID: f.h.id, WorkID: id}}, assigned: r, context: f.ctx, cancel: func() {}}
	f.h.work = append(f.h.work, w)
	f.h.byID[id] = w
	if err := f.l.reserveLocked(w); err != nil {
		t.Fatal(err)
	}
	return w, a
}
func (f *livenessStateFixture) update(w *collaborationWork, a *assignedAssignment, id string) {
	f.l.updatedLocked(w, a, WorkReport{ID: id, Correlation: Correlation{CollaborationID: f.h.id, WorkID: w.row.WorkID, Participant: a.row.Participant}, AssignmentID: a.row.AssignmentID, AgentID: a.row.AgentID, Epoch: a.row.Epoch})
}
func TestLivenessStateAnnouncementThresholdAndNearestTimer(t *testing.T) {
	t.Parallel()

	f := newLivenessStateFixture(t, nil)
	w, a := f.work(t, "work", "p", "instance")
	f.clock.Advance(time.Minute)
	if claims := f.l.advanceLocked(); len(claims) != 0 || f.l.timerChannelLocked() != nil {
		t.Fatal("unannounced assignment aged", claims)
	}
	f.l.announcedLocked(w, a, "initial-task")
	firstTimer := f.l.timerChannelLocked()
	if firstTimer == nil || firstTimer != f.l.timerChannelLocked() || len(f.clock.timers) != 1 {
		t.Fatal("nearest timer was recreated")
	}
	f.clock.Advance(10*time.Second - time.Nanosecond)
	if claims := f.l.advanceLocked(); len(claims) != 0 {
		t.Fatal(claims)
	}
	f.clock.Advance(time.Nanosecond)
	select {
	case <-firstTimer:
	default:
		t.Fatal("timer did not fire at equality")
	}
	f.l.timerFiredLocked()
	claims := f.l.advanceLocked()
	if len(claims) != 1 || !f.l.validPingLocked(claims[0]) {
		t.Fatal(claims)
	}
	for i := 0; i < 20; i++ {
		if got := f.l.advanceLocked(); len(got) != 0 {
			t.Fatal("duplicate ping", got)
		}
	}
	f.l.retireWorkLocked(w, "terminal")
	if f.l.timerChannelLocked() != nil || claims[0].accept() {
		t.Fatal("terminal claim remained live")
	}
	for _, timer := range f.clock.timers {
		if !timer.stopped {
			t.Fatal("timer survived terminal")
		}
	}
}
func TestLivenessStateExactUpdateAndPhysicalSettlement(t *testing.T) {
	t.Parallel()

	f := newLivenessStateFixture(t, nil)
	w, a := f.work(t, "one", "p", "same-instance")
	other, b := f.work(t, "two", "p", "same-instance")
	f.l.announcedLocked(w, a, "one-initial")
	f.l.announcedLocked(other, b, "two-initial")
	f.clock.Advance(10 * time.Second)
	claims := f.l.advanceLocked()
	if len(claims) != 2 {
		t.Fatal(claims)
	}
	first := claims[0]
	if !first.accept() {
		t.Fatal("accept failed")
	}
	f.l.pingQueuedLocked(first, "ping-task")
	f.update(w, a, "valid-report")
	row := f.l.byKey[workLivenessKey{w, a}]
	if row.logical != nil || row.physical != first || row.row.Generation != 2 || f.l.byKey[workLivenessKey{other, b}].row.Generation != 1 {
		t.Fatal(f.l.snapshotLocked())
	}
	// Old accepted prompt/accounting still physically outstanding after reset.
	f.clock.Advance(10 * time.Second)
	if got := f.l.advanceLocked(); len(got) != 0 {
		t.Fatal("physical gate bypassed", got)
	}
	f.l.pingSettledLocked(first, Result{TaskID: "ping-task"}, nil)
	got := f.l.advanceLocked()
	if len(got) != 1 || got[0].record != row || got[0].generation != 2 || row.row.PingsIssued != 2 {
		t.Fatal(got, f.l.snapshotLocked())
	}
	// An old settlement cannot clear the new physical claim.
	f.l.pingSettledLocked(first, Result{}, errors.New("late duplicate"))
	if row.physical != got[0] || row.row.Pings[0].TaskID != "ping-task" {
		t.Fatal(row.row)
	}
}
func TestLivenessStateInvalidUpdateAndUnacceptedClaim(t *testing.T) {
	t.Parallel()

	f := newLivenessStateFixture(t, nil)
	w, a := f.work(t, "work", "p", "instance")
	f.l.announcedLocked(w, a, "initial")
	f.clock.Advance(10 * time.Second)
	p := f.l.advanceLocked()[0]
	valid := WorkReport{ID: "report", Correlation: p.record.row.Correlation, AssignmentID: a.row.AssignmentID, AgentID: a.row.AgentID, Epoch: 1}
	cases := []WorkReport{valid, valid, valid, valid, valid, valid}
	cases[0].Host = true
	cases[1].Supervisor = true
	cases[2].AgentID = "replacement"
	cases[3].Epoch = 2
	cases[4].WorkID = "another-work"
	cases[5].AssignmentID = "another-assignment"
	for _, report := range cases {
		f.l.updatedLocked(w, a, report)
	}
	if p.record.row.Generation != 1 || !f.l.validPingLocked(p) {
		t.Fatal(p.record.row)
	}
	f.l.updatedLocked(w, a, valid)
	f.clock.Advance(time.Second)
	f.l.updatedLocked(w, a, valid)
	if p.record.row.Generation != 2 || p.record.row.UpdateSequence != 1 {
		t.Fatal("duplicate report reset state", p.record.row)
	}
	if p.accept() || f.l.validPingLocked(p) || p.record.physical != p {
		t.Fatal("reset did not invalidate exact pending claim")
	}
	f.l.pingSettledLocked(p, Result{}, ErrWorkStatusStale)
	if p.record.row.Pings[0].State != "suppressed" || p.record.physical != nil {
		t.Fatal(p.record.row)
	}
}
func TestLivenessStateTimeoutNoCatchupAndLifetimeBudgets(t *testing.T) {
	t.Parallel()

	f := newLivenessStateFixture(t, func(o *WorkLivenessOptions) { o.MaxPings = 2 })
	w, a := f.work(t, "work", "p", "instance")
	f.l.announcedLocked(w, a, "initial")
	f.clock.Advance(time.Hour)
	first := f.l.advanceLocked()
	if len(first) != 1 {
		t.Fatal(first)
	}
	f.clock.Advance(time.Hour)
	if got := f.l.advanceLocked(); len(got) != 0 {
		t.Fatal("timeout caused catch-up", got)
	}
	r := first[0].record
	if r.row.EscalationsIssued != 1 || r.logical != nil || r.physical == nil || first[0].accept() {
		t.Fatal(r.row)
	}
	for i := 0; i < 10; i++ {
		if got := f.l.advanceLocked(); len(got) != 0 {
			t.Fatal(got)
		}
	}
	f.l.pingSettledLocked(first[0], Result{}, ErrWorkStatusStale)
	second := f.l.advanceLocked()
	if len(second) != 1 {
		t.Fatal(second)
	}
	f.update(w, a, "report")
	if r.row.PingsIssued != 2 || r.row.EscalationsIssued != 1 {
		t.Fatal("update reset lifetime budget", r.row)
	}
	f.l.pingSettledLocked(second[0], Result{}, ErrWorkStatusStale)
	f.clock.Advance(10 * time.Second)
	if got := f.l.advanceLocked(); len(got) != 0 || !r.row.Retired || r.row.Reason != "ping_limit" || r.row.EscalationsIssued != 2 {
		t.Fatal(got, r.row)
	}
	f.l.advanceLocked()
	if r.row.EscalationsIssued != 2 {
		t.Fatal("duplicate exhaustion escalation")
	}
}
func TestLivenessStateSnapshotCopiesAndClockFailure(t *testing.T) {
	t.Parallel()

	f := newLivenessStateFixture(t, nil)
	w, a := f.work(t, "work", "p", "instance")
	f.l.announcedLocked(w, a, "initial")
	f.clock.Advance(10 * time.Second)
	p := f.l.advanceLocked()[0]
	f.clock.Advance(5 * time.Second)
	f.l.advanceLocked()
	copy := f.l.snapshotLocked()
	copy[0].Pings[0].ID = "changed"
	copy[0].Escalations[0].Pings[0].ID = "changed"
	if p.record.row.Pings[0].ID == "changed" || p.record.row.Escalations[0].Pings[0].ID == "changed" {
		t.Fatal("snapshot aliases history")
	}
	f.clock.advance(-time.Second, false)
	f.l.advanceLocked()
	if f.l.err == nil || !f.h.stopping || f.l.timer != nil {
		t.Fatal("backwards clock was accepted")
	}
}
func TestLivenessStateBoundedHandlerTimeoutAndReentry(t *testing.T) {
	t.Parallel()

	started := make(chan WorkEscalation, 2)
	returned := make(chan struct{}, 2)
	release := make(chan struct{})
	var once sync.Once
	var f *livenessStateFixture
	f = newLivenessStateFixture(t, func(o *WorkLivenessOptions) {
		o.MaxWorkers = 1
		o.Handler = func(ctx context.Context, row WorkEscalation) error {
			f.h.mu.Lock()
			_ = f.l.snapshotLocked()
			f.h.mu.Unlock()
			row.Pings[0].ID = "handler-copy"
			started <- row
			<-ctx.Done()
			select {
			case <-release:
			case <-time.After(time.Second):
			}
			returned <- struct{}{}
			return nil
		}
	})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	w, a := f.work(t, "work", "p", "instance")
	f.l.announcedLocked(w, a, "initial")
	f.clock.Advance(10 * time.Second)
	p := f.l.advanceLocked()[0]
	f.clock.Advance(5 * time.Second)
	f.h.mu.Lock()
	f.l.advanceLocked()
	f.h.mu.Unlock()
	collabReceive(t, started)
	f.clock.Advance(3 * time.Second)
	f.h.mu.Lock()
	f.l.advanceLocked()
	timeoutWorkers, timeoutWorkWorkers := f.l.workers, f.l.workWorkersLocked(w)
	timeoutRows := f.l.snapshotLocked()
	f.update(w, a, "new-report")
	f.l.pingSettledLocked(p, Result{}, nil)
	f.clock.Advance(10 * time.Second)
	f.l.advanceLocked()
	f.clock.Advance(5 * time.Second)
	f.l.advanceLocked()
	workers := f.l.workers
	rows := f.l.snapshotLocked()
	// The replacement escalation is already returned (worker_limit), while the
	// previous generation's handler still owns physical settlement.
	r := f.l.byKey[workLivenessKey{w, a}]
	if r.physical != nil {
		f.l.pingSettledLocked(r.physical, Result{}, nil)
	}
	f.h.liveness = f.l
	f.h.coordinator = &collaborationCoordinator{}
	f.h.ownership = &collaborationOwnership{}
	pipelineSettled := f.h.pipelineSourceSettledLocked(w, a)
	fenceSettled := f.h.fenceSettledLocked(&ownershipFence{work: w, assignment: a})
	f.h.mu.Unlock()
	if pipelineSettled || fenceSettled {
		t.Fatal("replacement escalation hid a draining handler", pipelineSettled, fenceSettled)
	}
	if timeoutWorkers != 1 || timeoutWorkWorkers != 1 || len(timeoutRows) != 1 || len(timeoutRows[0].Escalations) != 1 || len(timeoutRows[0].Pings) != 1 || timeoutRows[0].Escalations[0].State != "timeout" || timeoutRows[0].Pings[0].ID == "handler-copy" {
		t.Fatal("timeout abandoned callback occupancy or aliased input", timeoutWorkers, timeoutWorkWorkers, timeoutRows)
	}
	if workers != 1 || len(rows) != 1 || len(rows[0].Escalations) != 2 || rows[0].Escalations[1].State != "worker_limit" {
		t.Fatal("worker capacity bypassed", workers, rows)
	}
	once.Do(func() { close(release) })
	collabReceive(t, returned)
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		f.h.mu.Lock()
		n := f.l.workers
		f.h.mu.Unlock()
		if n == 0 {
			break
		}
		select {
		case <-f.h.wake:
		case <-deadline.C:
			t.Fatal("handler did not settle")
		}
	}
	if p.record.row.Escalations[0].State != "timeout" {
		t.Fatal("late callback overwrote timeout")
	}
}
func TestLivenessStateOptionsAndBounds(t *testing.T) {
	t.Parallel()

	for _, o := range []WorkLivenessOptions{{MaxPings: -1}, {InactivityInterval: -1}, {HandlerTimeout: -1}, {MaxWorkers: -1}} {
		if _, err := newCollaborationLiveness(nil, &o); err == nil {
			t.Fatal(o)
		}
	}
	f := newLivenessStateFixture(t, func(o *WorkLivenessOptions) { o.MaxHistory = 1 })
	w, a := f.work(t, "work", "p", "instance")
	f.l.announcedLocked(w, a, "initial")
	f.clock.Advance(10 * time.Second)
	f.l.advanceLocked()
	f.clock.Advance(5 * time.Second)
	f.l.advanceLocked()
	if !errors.Is(f.l.err, ErrWorkLimit) || !f.h.stopping {
		t.Fatal("history overflow did not stop owner", f.l.err)
	}
}

func TestLivenessStateExhaustionAndCallbackError(t *testing.T) {
	t.Parallel()

	for _, which := range []string{"generation", "sequence", "escalation"} {
		t.Run(which, func(t *testing.T) {
			t.Parallel()

			f := newLivenessStateFixture(t, func(o *WorkLivenessOptions) { o.MaxEscalations = 1 })
			w, a := f.work(t, "work", "p", "instance")
			f.l.announcedLocked(w, a, "initial")
			r := f.l.byKey[workLivenessKey{w, a}]
			if which == "generation" {
				r.row.Generation = ^uint64(0)
			}
			if which == "sequence" {
				r.row.UpdateSequence = ^uint64(0)
			}
			if which != "escalation" {
				f.update(w, a, "report")
				if !errors.Is(f.l.err, ErrWorkLimit) {
					t.Fatal(f.l.err)
				}
				return
			}
			f.clock.Advance(10 * time.Second)
			p := f.l.advanceLocked()[0]
			f.clock.Advance(5 * time.Second)
			f.l.advanceLocked()
			f.update(w, a, "report")
			f.l.pingSettledLocked(p, Result{}, nil)
			f.clock.Advance(10 * time.Second)
			f.l.advanceLocked()
			f.clock.Advance(5 * time.Second)
			f.l.advanceLocked()
			if !r.row.Retired || r.row.Reason != "escalation_limit" || r.row.EscalationsIssued != 1 {
				t.Fatal(r.row)
			}
		})
	}
	returned := make(chan struct{}, 1)
	f := newLivenessStateFixture(t, func(o *WorkLivenessOptions) {
		o.Handler = func(context.Context, WorkEscalation) error {
			returned <- struct{}{}
			return errors.New("host observation failed")
		}
	})
	w, a := f.work(t, "work", "p", "instance")
	f.l.announcedLocked(w, a, "initial")
	f.clock.Advance(10 * time.Second)
	f.l.advanceLocked()
	f.clock.Advance(5 * time.Second)
	f.h.mu.Lock()
	f.l.advanceLocked()
	f.h.mu.Unlock()
	collabReceive(t, returned)
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		f.h.mu.Lock()
		n := f.l.workers
		if n == 0 {
			row := f.l.snapshotLocked()[0].Escalations[0]
			f.h.mu.Unlock()
			if row.State != "failed" || row.Err == nil {
				t.Fatal(row)
			}
			break
		}
		f.h.mu.Unlock()
		select {
		case <-f.h.wake:
		case <-deadline.C:
			t.Fatal("handler error did not settle")
		}
	}
}
