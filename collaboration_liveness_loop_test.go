package agents

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Unlike livenessTick, this test never advances an engine or timer callback
// directly. Clock.Advance is its only scheduling stimulus after announcement.
func TestWorkLivenessLegacyClockLoopAndNativeBoundary(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	started := make(chan Request, 16)
	release := make(chan struct{})
	var releaseOnce sync.Once
	var running, maximum atomic.Int32
	team, agent := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		n := running.Add(1)
		defer running.Add(-1)
		for old := maximum.Load(); n > old; old = maximum.Load() {
			if maximum.CompareAndSwap(old, n) {
				break
			}
		}
		select {
		case started <- r:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		if r.Prompt == "borrowed reuse" {
			return Response{Text: "reused", Accounting: testAccounting()}, nil
		}
		if r.Prompt == "legacy goal" {
			select {
			case <-release:
				return Response{Text: "legacy answer", Accounting: testAccounting()}, nil
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		}
		// A reminder already accepted during the original-outcome race may exist,
		// but cancellation must settle it rather than fabricate an outcome or hang.
		select {
		case <-ctx.Done():
			return Response{Text: "real reminder partial"}, ctx.Err()
		case <-time.After(2 * time.Second):
			return Response{}, context.DeadlineExceeded
		}
	}))
	defer runtime.KeepAlive(agent)
	work := make(chan Work, 1)
	control := make(chan CollaborationControl, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: work, Control: control, WorkTimeout: time.Minute, WorkLiveness: &WorkLivenessOptions{Clock: clock, InactivityInterval: 100 * time.Millisecond, ResponseTimeout: time.Second, ReceiptCapacity: 16, EscalationCapacity: 16}})
	// Registered after both owners: every Fatal releases the backend first, then
	// existing cleanup cancels the collaboration before bounded Close/release.
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	attachTest(t, h, "p", agent)
	work <- Work{ID: "legacy", Goal: "legacy goal", Assignee: "p"}
	admission := collabReceive(t, h.Admissions())
	if !admission.Admitted {
		t.Fatal(admission)
	}
	original := collabReceive(t, started)
	row := livenessRow(t, h, "legacy", "p")
	if !row.Armed || row.Retired || row.Generation != 1 || row.AgentID != original.AgentID || row.AnnouncementTaskID != original.TaskID || !row.LastUpdate.Equal(clock.Now()) {
		t.Fatal("actual legacy announcement did not arm the exact baseline", row, original)
	}
	// Read-only registration/quiescence acknowledgment: after Backend.Run starts,
	// initial task.queued/activation wakes have all been published. No test signal
	// or private advance can wake the loop at the threshold below.
	collabEventually(t, func() bool {
		clock.mu.Lock()
		defer clock.mu.Unlock()
		armed := false
		for _, timer := range clock.timers {
			if !timer.stopped && timer.at.Equal(row.NextDeadline) {
				armed = true
			}
		}
		return armed && len(h.wake) == 0
	})
	clock.Advance(100*time.Millisecond - time.Nanosecond)
	if before := livenessRow(t, h, "legacy", "p"); before.PingsIssued != 0 || before.LastUpdate != row.LastUpdate {
		t.Fatal("legacy ping before threshold", before)
	}
	select {
	case receipt := <-h.WorkPingReceipts():
		t.Fatal("receipt before threshold", receipt)
	default:
	}
	clock.Advance(time.Nanosecond)
	var receipt WorkPingReceipt
	select {
	case receipt = <-h.WorkPingReceipts():
	case <-time.After(3 * time.Second):
		t.Fatal("timer-select loop did not issue legacy reminder at threshold")
	}
	if receipt.WorkID != "legacy" || receipt.Participant != "p" || receipt.AgentID != original.AgentID || receipt.State != "reserved" || receipt.Accepted || receipt.TaskID != "" {
		t.Fatal(receipt)
	}
	for i := 0; i < 20; i++ {
		clock.Advance(time.Millisecond)
	}
	pending := livenessRow(t, h, "legacy", "p")
	if pending.PingsIssued != 1 || !pending.LogicalOutstanding || !pending.PhysicalOutstanding || pending.Pings[0].Accepted {
		t.Fatal("repeated clock ticks flooded or bypassed the native boundary", pending)
	}
	select {
	case request := <-started:
		t.Fatal("reminder ran during blocked original native turn", request)
	default:
	}
	if maximum.Load() != 1 || running.Load() != 1 {
		t.Fatal("native serialization changed", maximum.Load(), running.Load())
	}
	releaseOnce.Do(func() { close(release) })
	outcome := collabReceive(t, h.Outcomes())
	if outcome.WorkID != "legacy" || outcome.Outcome.Result.TaskID != original.TaskID || outcome.Outcome.Result.Text != "legacy answer" || outcome.Outcome.Err != nil {
		t.Fatal(outcome)
	}
	terminal := livenessRow(t, h, "legacy", "p")
	if !terminal.Retired || terminal.Armed || terminal.Reason != "terminal" || terminal.PingsIssued != 1 {
		t.Fatal("original legacy outcome did not retire monitoring at terminal commit", terminal)
	}
	collabEventually(t, func() bool { return h.Snapshot().Delivery.OutstandingIntents == 0 })
	terminal = livenessRow(t, h, "legacy", "p")
	if terminal.PhysicalOutstanding {
		t.Fatal("actual reminder obligation did not settle", terminal)
	}
	clock.mu.Lock()
	for _, timer := range clock.timers {
		if !timer.stopped {
			clock.mu.Unlock()
			t.Fatal("legacy terminal timer remained active")
		}
	}
	clock.mu.Unlock()
	clock.Advance(10 * time.Second)
	if late := livenessRow(t, h, "legacy", "p"); late.PingsIssued != 1 || !late.Retired {
		t.Fatal("stale legacy timer issued another ping", late)
	}
	if err := h.Detach("p"); err != nil {
		t.Fatal(err)
	}
	close(work)
	collabDone(t, h.Done())
	// Every old native obligation has settled before Done. Any queued request now
	// belongs to the already accepted reminder, never a post-terminal issuance.
	for len(started) > 0 {
		request := collabReceive(t, started)
		if request.WorkID != "legacy" || !terminal.Pings[0].Accepted || request.TaskID != terminal.Pings[0].TaskID {
			t.Fatal("unattributed late native reminder", request, terminal)
		}
	}
	entries := team.Ledger().Entries()
	expected := 1
	if terminal.Pings[0].Accepted {
		expected++
	}
	if len(entries) != expected {
		t.Fatal("timer created fictional native accounting", entries, terminal)
	}
	originalRows := 0
	for _, entry := range entries {
		if entry.WorkID != "legacy" || entry.AgentID != original.AgentID {
			t.Fatal(entry)
		}
		if entry.TaskID == original.TaskID {
			originalRows++
		} else if entry.TaskID != terminal.Pings[0].TaskID {
			t.Fatal("fictional reminder task", entry)
		}
	}
	if originalRows != 1 {
		t.Fatal("original legacy task settled more than once", entries)
	}
	livenessDrainClosed(t, h.WorkPingReceipts())
	livenessDrainClosed(t, h.WorkEscalations())
	control <- CollaborationControl{CancelWorkID: "caller channel remains open"}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	reused, err := agent.Message(ctx, "borrowed reuse")
	if err != nil {
		t.Fatal(err)
	}
	reuseRequest := collabReceive(t, started)
	if reuseRequest.WorkID != "" || reuseRequest.Prompt != "borrowed reuse" || reuseRequest.AgentID != original.AgentID {
		t.Fatal("stale collaboration delivery leaked into borrowed reuse", reuseRequest)
	}
	result, err := reused.Wait(ctx)
	if err != nil || result.Text != "reused" {
		t.Fatal(result, err)
	}
	runtime.KeepAlive(agent)
}

// SDK output closure is a regression assertion too, so a missing close must
// fail locally instead of stranding the test before its cleanup can cancel.
func livenessDrainClosed[T any](t *testing.T, output <-chan T) {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		select {
		case _, ok := <-output:
			if !ok {
				return
			}
		case <-timer.C:
			t.Fatal("liveness output did not close after Done")
		}
	}
}
