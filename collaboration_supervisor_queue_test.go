package agents

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSupervisorAdapterQueuedRequestPreservesTerminalCause(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"cancel-work", "original-deadline", "deadline-before-recorder", "custom-cause"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			clock := newCoordinatorClock()
			f := newSupervisorFixture(t, 2, SupervisorOptions{}, func(o *CollaborationOptions) { o.Coordinator.Clock = clock })
			firstSource := f.start(t, "first")
			peerPropose(t, firstSource, "first", "c")
			finishPeerSession(firstSource)
			first := collabReceive(t, f.calls) // This native task gates the adapter.
			if request := collabReceive(t, f.h.CoordinatorRequests()); request.ID != first.request.Request.ID {
				t.Fatal(request)
			}
			workContext, cancelWork := context.WithCancelCause(context.Background())
			t.Cleanup(func() { cancelWork(context.Canceled) })
			work := Work{ID: "second", Goal: "second", Assignee: "b", Context: workContext}
			if mode == "original-deadline" || mode == "deadline-before-recorder" {
				// The second original C3 deadline expires while the first native
				// task remains live. This is not a shorter adapter TurnTimeout.
				work.Limits.Timeout = 2 * time.Second
			}
			f.work <- work
			if admission := collabReceive(t, f.h.Admissions()); !admission.Admitted {
				t.Fatal(admission)
			}
			secondSource := collabReceive(t, f.sessions)
			peerPropose(t, secondSource, "second", "c")
			secondRequest := collabReceive(t, f.h.CoordinatorRequests())
			finishPeerSession(secondSource)
			queued := f.h.Snapshot().Supervisor
			if len(queued.Records) != 2 || queued.Records[1].State != "pending" || len(queued.Records[1].Turns) != 0 || queued.Records[1].RequestID != secondRequest.ID {
				t.Fatal("second request was not waiting in the adapter queue", queued)
			}
			if tasks := f.supervisor.DetailedStatus().Tasks; len(tasks) != 1 || tasks[0].TaskID != first.native.TaskID {
				t.Fatal("adapter-queued request reached the ordinary native queue", tasks)
			}
			want := error(context.Canceled)
			switch mode {
			case "cancel-work":
				f.control <- CollaborationControl{CancelWorkID: "second"}
			case "custom-cause":
				want = errors.New("caller withdrew second work")
				cancelWork(want)
			default:
				want = context.DeadlineExceeded
				if !secondRequest.Deadline.Before(first.request.Request.Deadline) {
					t.Fatal("second original deadline must precede the held request", secondRequest)
				}
				clock.advance(3*time.Second, mode == "original-deadline")
				if !clock.Now().Before(first.request.Request.Deadline) {
					t.Fatal("first task expired instead of remaining gated")
				}
			}
			if mode != "deadline-before-recorder" {
				// Wait for the original C3 terminal receipt before releasing the
				// first task. Expiry cancels the route with a generic Canceled
				// context, so its recorded deadline cause must also be retained.
				terminal := collabReceive(t, f.h.CoordinatorResults())
				if terminal.RequestID != secondRequest.ID || terminal.Applied || terminal.Err == nil {
					t.Fatal(terminal)
				}
				if mode == "original-deadline" && !errors.Is(terminal.Err, context.DeadlineExceeded) {
					t.Fatal("original C3 expiry was not recorded", terminal)
				}
			}
			supervisorSend(first, supervisorReplyFor(first, "reject"))
			one := collabReceive(t, f.h.SupervisorResults())
			two := collabReceive(t, f.h.SupervisorResults())
			if one.RequestID != first.request.Request.ID || one.Err != nil || one.Decision == nil || !one.Decision.Applied || len(one.Turns) != 1 || one.Turns[0].Outcome.Result.TaskID != first.native.TaskID {
				t.Fatal("first task did not settle normally once", one)
			}
			if two.RequestID != secondRequest.ID || !errors.Is(two.Err, want) {
				t.Fatalf("adapter-queued %s lost terminal cause: got %v, want errors.Is(%v)", mode, two.Err, want)
			}
			if len(two.Turns) != 0 || two.Decision != nil || two.Response != nil {
				t.Fatal("terminal queued request invoked or approved a supervisor turn", two)
			}
			if outcomes := f.supervisor.Results(); len(outcomes) != 1 || outcomes[0].Result.TaskID != first.native.TaskID {
				t.Fatal("queued request created an ordinary supervisor task", outcomes)
			}
			ledgerTasks := 0
			for _, row := range f.team.Ledger().Entries() {
				if row.Participant == "coordinator" {
					ledgerTasks++
					if row.WorkID != "first" || row.TaskID != first.native.TaskID {
						t.Fatal("queued request created a supervisor ledger row", row)
					}
				}
			}
			if ledgerTasks != 1 {
				t.Fatal("first task was not accounted once", ledgerTasks)
			}
			for _, route := range f.h.Snapshot().Peers.Routes {
				if len(route.Deliveries) != 0 {
					t.Fatal("terminated queued request approved delivery", route)
				}
			}
			if err := f.h.DetachSupervisor(); err != nil {
				t.Fatal("terminal queued request retained physical obligations", err)
			}
		})
	}
}
