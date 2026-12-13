package agents

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

// Participant and dedicated supervisor tasks compete at the existing financial
// reservation owner after their real controller acceptance. Room count sealing
// neither cancels the accepted supervisor nor turns its suggestion into status.
func TestRoomSpendingConcurrentParticipantsAndSupervisor(t *testing.T) {
	t.Parallel()

	queued, running := make(chan Event, 3), make(chan Request, 2)
	grant := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(grant) }) }
	f := newSupervisorFixture(t, 3, SupervisorOptions{}, func(o *CollaborationOptions) {
		o.Work = nil
		o.AssignedWork = &AssignedWorkOptions{StatusPolicy: acceptWorkPolicy}
		o.Room = &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}, {Participant: "b"}, {Participant: "c"}}, Groups: []PeerGroup{{Name: "reviewers", Participants: []string{"b", "c"}}}, MaxAdmittedWork: 3, MaxElapsed: 8 * time.Second}
		o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryOverlap, MaxActive: 3}
	}, func(f *supervisorFixture, o *Options, _ *SupervisorOptions) {
		run, name := budgetLimit(2, 1), budgetLimit(1, 1)
		o.SpendingLimits = &SpendingLimits{Run: &run, Agents: map[string]SpendingLimit{"same": name, "supervisor": name}}
		o.OnEvent = func(e Event) {
			if e.Type == "task.queued" && (e.WorkID == "contender-b" || e.WorkID == "contender-c" || e.Participant == "coordinator") {
				queued <- e
				select {
				case <-grant:
				case <-time.After(5 * time.Second):
				}
			}
		}
		original := o.Backend
		o.Backend = backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
			if r.WorkID == "contender-b" || r.WorkID == "contender-c" {
				running <- r
				<-ctx.Done()
				return Response{Text: "incurred partial", Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(.25)}}, ctx.Err()
			}
			response, err := original.Run(ctx, r, emit)
			if r.Participant != "coordinator" {
				response.Accounting = &NativeAccounting{Provider: Codex, ReportedUSD: USD(0)}
			}
			return response, err
		})
	})
	t.Cleanup(release)
	f.assigned <- roomOne("supervisor-root")
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	source := collabReceive(t, f.sessions)
	peerPropose(t, source, "root", "b")
	finishPeerSession(source)
	first := collabReceive(t, queued)
	if first.Participant != "coordinator" || first.TaskID == "" {
		t.Fatal(first)
	}
	collabEventually(t, func() bool {
		for _, w := range f.h.Snapshot().AssignedWork {
			if w.WorkID == "supervisor-root" {
				return w.Assignments[0].Outcome != nil
			}
		}
		return false
	})
	for _, alias := range []string{"b", "c"} {
		f.assigned <- AssignedWork{ID: "contender-" + alias, Goal: "compete", Assignments: []WorkAssignment{{Participant: alias, Responsibility: "verify"}}}
		if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
			t.Fatal(a)
		}
	}
	accepted := map[string]Event{first.TaskID: first}
	for i := 0; i < 2; i++ {
		e := collabReceive(t, queued)
		if e.TaskID == "" || accepted[e.TaskID].TaskID != "" {
			t.Fatal(e)
		}
		accepted[e.TaskID] = e
	}
	if s := f.h.Snapshot().Room; s.AcceptedWork != 3 || !s.IntakeSealed {
		t.Fatal(s)
	}
	for _, q := range []CollaborationEligibilityRequest{{Participant: "b"}, {Participant: "c"}, {Participant: "coordinator", Role: "supervisor"}} {
		e, err := f.h.SpendingEligibility(q)
		if err != nil || !e.Spending.Eligible || e.Spending.Run.ReservedUSD != 0 || e.Spending.NamedAgent.ReservedUSD != 0 {
			t.Fatal("query reserved money", e, err)
		}
	}
	release()
	participant := collabReceive(t, running)
	call := collabReceive(t, f.calls)
	collabEventually(t, func() bool {
		for _, w := range f.h.Snapshot().AssignedWork {
			for _, a := range w.Assignments {
				if a.Outcome != nil && errors.Is(a.Outcome.Err, ErrBudgetExhausted) {
					return true
				}
			}
		}
		return false
	})
	e, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: participant.Participant, WorkID: participant.WorkID})
	if err != nil || e.Spending.Run.ReservedUSD != 2 || e.Spending.Run.KnownSpentUSD != 0 {
		t.Fatal("single reservation owner", e, err)
	}
	f.control <- CollaborationControl{CancelWorkID: participant.WorkID}
	partial := collabReceive(t, f.h.AssignedOutcomes())
	if partial.Work.WorkID != participant.WorkID || partial.Work.Assignments[0].Outcome.Result.Text != "incurred partial" {
		t.Fatal(partial)
	}
	data, _ := json.Marshal(supervisorReplyFor(call, "reject"))
	call.reply <- supervisorTestReply{response: Response{Structured: data, Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(1)}}}
	result := collabReceive(t, f.h.SupervisorResults())
	if result.Err != nil || len(result.Turns) != 1 || accepted[result.Turns[0].Outcome.Result.TaskID].TaskID == "" {
		t.Fatal(result)
	}
	collabEventually(t, func() bool { return f.h.Snapshot().Limits.InFlight == 0 })
	for _, w := range f.h.Snapshot().AssignedWork {
		if w.WorkID == "supervisor-root" && w.Status != WorkPending {
			t.Fatal("supervisor assumed W1 authority", w)
		}
	}
	for _, id := range []string{"supervisor-root", "contender-b", "contender-c"} {
		if id != participant.WorkID {
			f.control <- CollaborationControl{CancelWorkID: id}
		}
	}
	for i := 0; i < 2; i++ {
		if o := collabReceive(t, f.h.AssignedOutcomes()); !o.Work.Settled {
			t.Fatal(o)
		}
	}
	collabDone(t, f.h.Done())
	rows := f.team.Ledger().Entries()
	if len(rows) != 4 || f.h.Snapshot().Limits.Accepted != 4 {
		t.Fatal("observation duplicated accounting", rows, f.h.Snapshot().Limits)
	}
	seen := map[string]bool{}
	for _, row := range rows {
		if seen[row.TaskID] || row.RunID != f.team.RunID() || row.CollaborationID != f.h.ID() {
			t.Fatal(row)
		}
		seen[row.TaskID] = true
		if event, ok := accepted[row.TaskID]; ok && (row.AgentID != event.AgentID || row.Agent != event.Agent || row.Participant != event.Participant || row.WorkID != event.WorkID) {
			t.Fatal("source relabeled", row, event)
		}
	}
	summary := f.team.Ledger().SummaryFor(SpendingFilter{RunID: f.team.RunID()})
	if summary.Tasks != 4 || summary.ReportedUSD == nil || *summary.ReportedUSD != 1.25 {
		t.Fatal(summary)
	}
}
