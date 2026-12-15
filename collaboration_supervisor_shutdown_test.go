package agents

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestSupervisorShutdownDrainPreservesQueuedRequestCause(t *testing.T) {
	t.Parallel()

	for _, cause := range []string{"deadline", "custom"} {
		for _, shutdown := range []string{"close", "parent-cancel", "external-close"} {
			t.Run(cause+"/"+shutdown, func(t *testing.T) {
				t.Parallel()

				clock := newCoordinatorClock()
				nativeReturning, releaseNative := make(chan struct{}), make(chan struct{})
				f := newSupervisorFixture(t, 2, SupervisorOptions{}, func(o *CollaborationOptions) { o.Coordinator.Clock = clock }, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
					backend := o.Backend
					o.Backend = backendFunc(func(ctx context.Context, request Request, emit func(Event)) (Response, error) {
						response, err := backend.Run(ctx, request, emit)
						if request.Participant == "coordinator" && request.WorkID == "first" {
							// Cancellation has reached the real native task, but its
							// physical return/accounting must still await this gate.
							close(nativeReturning)
							<-releaseNative
						}
						return response, err
					})
				})
				var once sync.Once
				unblock := func() { once.Do(func() { close(releaseNative) }) }
				t.Cleanup(unblock) // Before fixture cancellation/Close, including Fatal.
				firstSource := f.start(t, "first")
				peerPropose(t, firstSource, "first", "c")
				finishPeerSession(firstSource)
				first := collabReceive(t, f.calls)
				_ = collabReceive(t, f.h.CoordinatorRequests())
				parent, cancelSecond := context.WithCancelCause(context.Background())
				t.Cleanup(func() { cancelSecond(context.Canceled) })
				secondWork := Work{ID: "second", Goal: "second", Assignee: "b", Context: parent}
				if cause == "deadline" {
					secondWork.Limits.Timeout = 2 * time.Second
				}
				f.work <- secondWork
				if admission := collabReceive(t, f.h.Admissions()); !admission.Admitted {
					t.Fatal(admission)
				}
				secondSource := collabReceive(t, f.sessions)
				peerPropose(t, secondSource, "second", "c")
				second := collabReceive(t, f.h.CoordinatorRequests())
				finishPeerSession(secondSource)
				want := error(context.DeadlineExceeded)
				if cause == "deadline" {
					clock.Advance(3 * time.Second)
					if !clock.Now().Before(first.request.Request.Deadline) {
						t.Fatal("first native task expired before role shutdown")
					}
				} else {
					want = errors.New("caller withdrew queued work before shutdown")
					cancelSecond(want)
				}
				terminal := collabReceive(t, f.h.CoordinatorResults())
				if terminal.RequestID != second.ID || terminal.Applied || terminal.Err == nil || cause == "deadline" && !errors.Is(terminal.Err, want) {
					t.Fatal("second request cause was not recorded before shutdown", terminal)
				}
				f.h.mu.Lock()
				roleDone := f.h.supervisor.context.Done()
				f.h.mu.Unlock()
				shutdownDone := make(chan error, 1)
				switch shutdown {
				case "close":
					go func() { shutdownDone <- f.h.Close() }()
				case "parent-cancel":
					f.cancel()
					go func() { shutdownDone <- f.h.Close() }()
				case "external-close":
					go func() { shutdownDone <- f.supervisor.Close() }()
				}
				collabDone(t, roleDone)
				collabDone(t, nativeReturning)
				before := f.h.Snapshot().Supervisor.Records
				if len(before) != 2 || before[1].State != "pending" || len(before[1].Turns) != 0 {
					t.Fatal("queued request drained before first physical return", before)
				}
				if tasks := f.supervisor.DetailedStatus().Tasks; len(tasks) != 1 || tasks[0].TaskID != first.native.TaskID {
					t.Fatal("second request entered ordinary native queue", tasks)
				}
				select {
				case <-shutdownDone:
					t.Fatal("shutdown finished before accepted native task returned")
				default:
				}
				unblock()
				_ = collabReceive(t, shutdownDone)
				collabDone(t, f.h.Done())
				one := collabReceive(t, f.h.SupervisorResults())
				two := collabReceive(t, f.h.SupervisorResults())
				if two.RequestID != second.ID || !errors.Is(two.Err, want) {
					t.Fatalf("shutdown drain lost queued %s cause: got %v, want errors.Is(%v)", cause, two.Err, want)
				}
				if two.State != "cancelled" || len(two.Turns) != 0 || two.Decision != nil || two.Response != nil {
					t.Fatal("queued request did not take the shutdown drain", two)
				}
				if one.RequestID != first.request.Request.ID || len(one.Turns) != 1 || one.Turns[0].Outcome.Result.TaskID != first.native.TaskID || one.Turns[0].Outcome.Result.Text != "partial supervisor" {
					t.Fatal("first actual native outcome was not retained", one)
				}
				ledgerTasks := 0
				for _, row := range f.team.Ledger().Entries() {
					if row.Participant == "coordinator" {
						ledgerTasks++
						if row.WorkID != "first" || row.TaskID != first.native.TaskID {
							t.Fatal("drained request created a supervisor ledger row", row)
						}
					}
				}
				if ledgerTasks != 1 || len(f.supervisor.Results()) != 1 {
					t.Fatal("first task accounting was not settled once", ledgerTasks)
				}
				for _, route := range f.h.Snapshot().Peers.Routes {
					if len(route.Deliveries) != 0 {
						t.Fatal("shutdown approved a peer delivery", route)
					}
				}
				retained := f.h.Snapshot().Supervisor.Records[1]
				if retained.State != "cancelled" || !errors.Is(retained.Err, want) || retained.RequestID != two.RequestID {
					t.Fatal("terminal snapshot lost drain recovery", retained)
				}
			})
		}
	}
}
