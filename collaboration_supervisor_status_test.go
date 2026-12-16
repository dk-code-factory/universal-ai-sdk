package agents

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
)

func TestSupervisorDuplicateStatusSuggestionRetainsEveryRequestResult(t *testing.T) {
	testSupervisorDuplicateStatusSuggestion(t, nil)
}

func testSupervisorDuplicateStatusSuggestion(t *testing.T, journal *CheckpointJournalOptions) {
	t.Parallel()

	for _, arrival := range []string{"pending", "completed"} {
		t.Run(arrival, func(t *testing.T) {
			t.Parallel()

			reports := make(chan WorkReport, 2)
			release := make(chan struct{})
			var policyCalls atomic.Int32
			f := newSupervisorJournalFixture(t, 2, SupervisorOptions{AllowStatusSuggestions: true}, func(o *CollaborationOptions) {
				o.Work = nil
				o.AssignedWork = &AssignedWorkOptions{StatusPolicy: func(ctx context.Context, report WorkReport, snapshot AssignedWorkSnapshot) (WorkStatusDecision, error) {
					policyCalls.Add(1)
					select {
					case reports <- report:
					case <-ctx.Done():
						return WorkStatusDecision{}, ctx.Err()
					}
					select {
					case <-release:
						return WorkStatusDecision{Revision: snapshot.Revision, Reason: "host retains pending status"}, nil
					case <-ctx.Done():
						return WorkStatusDecision{}, ctx.Err()
					}
				}}
			}, journal)
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock) // Release before fixture cleanup, including Fatal paths.
			f.assigned <- AssignedWork{ID: "duplicate-status", Goal: "goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "author"}}}
			if admission := collabReceive(t, f.h.AssignedAdmissions()); !admission.Admitted {
				t.Fatal(admission)
			}
			source := collabReceive(t, f.sessions)
			peerPropose(t, source, "first", "b")
			first := collabReceive(t, f.calls)
			// Admit the second real C3 request before either response advances
			// W1's revision. The original assignment remains running throughout.
			peerPropose(t, source, "second", "b")
			suggestion := &SupervisorStatusSuggestion{Key: "same-judgment", Kind: "progress", Content: "same claim", Revision: first.request.Status.Revision}
			send := func(call supervisorTestCall) {
				response := supervisorReplyFor(call, "reject")
				// Schema-valid but semantically invalid: C3 rejects the decision
				// without changing room revision; W1 has a separate receipt.
				response.Decision.Recipients = []string{"b"}
				response.Status = suggestion
				supervisorSend(call, response)
			}
			send(first)
			one := collabReceive(t, f.h.SupervisorResults())
			originalReport := collabReceive(t, reports)
			if one.Decision == nil || one.Decision.Applied || one.Status == nil || one.Status.State != "pending" {
				t.Fatal(one)
			}
			second := collabReceive(t, f.calls)
			if first.native.TaskID == second.native.TaskID || first.request.Request.ID == second.request.Request.ID || first.request.Request.Revision != second.request.Request.Revision || first.request.Status.Revision != second.request.Status.Revision {
				t.Fatal("requests did not retain distinct tasks and identical original revisions", first, second)
			}
			var final WorkStatusResult
			if arrival == "completed" {
				unblock()
				final = collabReceive(t, f.h.WorkStatusResults())
			}
			send(second)
			two := collabReceive(t, f.h.SupervisorResults())
			if two.Decision == nil || two.Decision.Applied || two.Status == nil || two.Status.ReportID != one.Status.ReportID || two.Status.ReportID != originalReport.ID {
				t.Fatal("duplicate did not reuse the original report receipt", one, two, originalReport)
			}
			if arrival == "pending" {
				if two.Status.State != "pending" {
					t.Fatal("policy completed before the duplicate receipt", two)
				}
				unblock()
				final = collabReceive(t, f.h.WorkStatusResults())
			} else if two.StatusResult == nil || !reflect.DeepEqual(*two.StatusResult, final) {
				t.Fatal("completed duplicate omitted final status result", two.StatusResult, final)
			}
			if final.State != "unchanged" || final.Err != nil || final.ReportID != originalReport.ID {
				t.Fatal(final)
			}
			snapshot := f.h.Snapshot()
			if len(snapshot.Supervisor.Records) != 2 {
				t.Fatal(snapshot.Supervisor)
			}
			for i, record := range snapshot.Supervisor.Records {
				if record.Status == nil || record.Status.ReportID != final.ReportID || record.StatusResult == nil || !reflect.DeepEqual(*record.StatusResult, final) {
					t.Fatalf("request %d omitted shared final status result: status=%+v final=%+v want=%+v", i, record.Status, record.StatusResult, final)
				}
				if len(record.Turns) != 1 {
					t.Fatal("duplicate suggestion created extra native attempts", record)
				}
			}
			work := snapshot.AssignedWork[0]
			if policyCalls.Load() != 1 || len(work.Reports) != 1 || len(work.Results) != 1 || work.Reports[0].TaskID != first.native.TaskID || !reflect.DeepEqual(work.Reports[0], originalReport) || work.Status != WorkPending {
				t.Fatal("duplicate changed policy invocation, report identity or aggregate status", policyCalls.Load(), work)
			}
			f.h.mu.Lock()
			policies, workers, workWorkers := f.h.supervisor.policies, f.h.assigned.workers, f.h.byID["duplicate-status"].assigned.workers
			f.h.mu.Unlock()
			if policies != 0 || workers != 0 || workWorkers != 0 {
				t.Fatal("duplicate retained policy obligations", policies, workers, workWorkers)
			}
			ledgerTasks := make(map[string]int)
			for _, row := range f.team.Ledger().Entries() {
				if row.Participant == "coordinator" {
					ledgerTasks[row.TaskID]++
				}
			}
			if len(ledgerTasks) != 2 || ledgerTasks[first.native.TaskID] != 1 || ledgerTasks[second.native.TaskID] != 1 {
				t.Fatal("supervisor native turns not accounted once", ledgerTasks)
			}
			if err := f.h.DetachSupervisor(); err != nil {
				t.Fatal("idle role retained after duplicate policy result", err)
			}
			if journal != nil {
				last := make(map[string]checkpointSupervisorRecord)
				for _, fact := range supervisorFacts(t, f.h) {
					last[fact.RequestID] = fact
				}
				for _, id := range []string{one.RequestID, two.RequestID} {
					fact := last[id]
					journalFailIf(t, !fact.SchedulingDone || fact.StatusPending || fact.StatusReportID != final.ReportID || fact.StatusState != final.State, "duplicate lost final observation", fact)
				}
				_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{})
				journalError(t, err, nil)
			}
			finishPeerSession(source)
		})
	}
}
