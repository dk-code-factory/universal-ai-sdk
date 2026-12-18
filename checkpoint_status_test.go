package agents

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func statusFixture(t *testing.T, categories []string, policy func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error)) (*assignedFixture, chan AssignedWork) {
	t.Helper()
	input := make(chan AssignedWork, 4)
	return newPipelineAssignedFixture(t, true, 2, collaborationOptions{Journal: &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: categories}, Reports: CheckpointContentBounds{MaxBytes: 4096}, WorkMessages: CheckpointContentBounds{MaxBytes: 2048}}}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: policy}}}, nil), input
}
func statusFacts(t *testing.T, h *Collaboration) []checkpointStatusPolicyRecord {
	t.Helper()
	snapshot, _, _ := runtimeJournalState(t, h)
	var facts []checkpointStatusPolicyRecord
	for _, r := range snapshot.Records {
		if r.StatusPolicy != nil {
			facts = append(facts, *r.StatusPolicy)
		}
	}
	return facts
}
func statusStart(t *testing.T, f *assignedFixture, input chan AssignedWork, id string) []collaborationToolSession {
	t.Helper()
	input <- assignedInput(id, false)
	a := collabReceive(t, f.h.AssignedAdmissions())
	journalFailIf(t, !a.Admitted, a)
	sessions := []collaborationToolSession{collabReceive(t, f.sessions), collabReceive(t, f.sessions)}
	statusWaitQueued(t, f, id, sessions)
	return sessions
}

// A backend can enter before the queued event updates the collaboration's read
// set. Freeze that startup state before proposing or exhausting journal bounds.
func statusWaitQueued(t *testing.T, f *assignedFixture, id string, sessions []collaborationToolSession) {
	t.Helper()
	collabEventually(t, func() bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		for _, session := range sessions {
			found := false
			for _, assignment := range f.h.byID[id].assigned.assignments {
				if assignment.row.TaskID == session.request.TaskID {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	})
}
func statusFinish(sessions []collaborationToolSession) {
	for _, s := range sessions {
		finishPeerSession(s)
	}
}
func statusPropose(t *testing.T, f *assignedFixture, id, key string) {
	t.Helper()
	f.h.hostWorkProposal(WorkStatusProposal{WorkID: id, Key: key, Kind: "completion", Content: "immutable report " + key, Revision: roomStatus(t, f, id).Revision})
}

type statusCorruption struct {
	name, phase string
	mutate      func(*checkpointJournalRecord, []checkpointStateRecord)
}

func statusCorruptions(t *testing.T, document checkpointStateDocument, stage bool, tests []statusCorruption) {
	t.Helper()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			document, err := checkpointCopyData(document, document.Journal.Options.MaxBytes)
			journalError(t, err, nil)
			var rows []checkpointStateRecord
			for i, r := range document.Journal.Records {
				if v := r.StatusPolicy; v != nil && (!stage || v.Stage != nil) && (v.Phase == test.phase || test.phase == "accepted" && v.Phase == "finalized" && v.Result.State == "committed") {
					test.mutate(&r, rows)
					err = checkpointValidateStatusPolicy(r, document.Journal.Records[:i], document.Content, document.Journal.Options.MaxRecordHistory)
					if err == nil {
						rows, err = checkpointJournalApply(rows, r.Changes, document.Journal.Options.MaxHistory)
						journalError(t, err, nil, "corruption must retain a coherent state cut")
						if !checkpointStatusGraph(r.StatusPolicy, rows, document.Journal.Records[:i]) {
							err = errCheckpointInvalid
						}
					}
					journalError(t, err, errCheckpointInvalid)
					return
				}
				var err error
				rows, err = checkpointJournalApply(rows, r.Changes, document.Journal.Options.MaxHistory)
				journalError(t, err, nil)
			}
			t.Fatal("missing original phase", test.phase)
		})
	}
}
func TestCheckpointStatusRejectHistoryThenUniqueTerminal(t *testing.T) {
	t.Parallel()
	reject := errors.New("private rejection")
	reason := strings.Repeat("\x00", 2048)
	f, input := statusFixture(t, []string{"reports", "work_messages"}, func(_ context.Context, r WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
		if r.Proposal.Key == "reject" {
			return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted, Reason: reason}, reject
		}
		return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted, Reason: reason}, nil
	})
	sessions := statusStart(t, f, input, "reports")
	statusPropose(t, f, "reports", "reject")
	result := collabReceive(t, f.h.WorkStatusResults())
	journalFailIf(t, result.State != "rejected" || result.Err != reject, result)
	s := roomStatus(t, f, "reports")
	journalFailIf(t, s.Status.terminal() || len(s.Reports) != 1, s)
	facts := statusFacts(t, f.h)
	original := facts[0].Report
	journalFailIf(t, facts[len(facts)-1].Phase != "published" || facts[len(facts)-1].Returned.Status != "completed" || facts[len(facts)-1].Result.State != "rejected" || facts[len(facts)-1].Returned.Reason.Text == nil || *facts[len(facts)-1].Returned.Reason.Text != reason, facts)
	// Native completion cannot turn the rejected host proposal into acceptance.
	statusFinish(sessions)
	collabEventually(t, func() bool {
		s := roomStatus(t, f, "reports")
		return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
	})
	journalFailIf(t, roomStatus(t, f, "reports").Status.terminal(), "native output chose status")
	statusPropose(t, f, "reports", "accept")
	outcome := collabReceive(t, f.h.AssignedOutcomes())
	journalFailIf(t, outcome.Work.Status != WorkCompleted || !outcome.Work.Settled, outcome)
	_ = collabReceive(t, f.h.WorkStatusResults())
	collabEventually(t, func() bool { v := ownerWorkRow(t, f.h, "reports"); return v.Settled && v.Publication == "published" })
	terminal := ownerWorkRow(t, f.h, "reports")
	journalFailIf(t, terminal.TerminalID == "" || terminal.Publication != "published" || !terminal.Settled, terminal)
	facts = statusFacts(t, f.h)
	journalFailIf(t, !reflect.DeepEqual(facts[0].Report, original), "report changed")
	accepted := 0
	for _, v := range facts {
		if v.Phase == "finalized" && v.Result.State == "committed" {
			accepted++
			journalFailIf(t, v.Work.TerminalID != terminal.TerminalID, v)
		}
	}
	journalFailIf(t, accepted != 1, accepted)
	ownerDocumentValid(t, f.h)
	document := nativeDocument(t, f.h)
	statusCorruptions(t, document, false, []statusCorruption{
		{"result_revision", "accepted", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Result.Revision++ }},
		{"result_reason", "accepted", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
			r.StatusPolicy.Result.Reason.Text = new(string)
		}},
		{"result_error", "accepted", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
			r.StatusPolicy.Result.Error.Category = "external_error"
		}},
		{"pending_result", "accepted", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Result.State = "pending" }},
		{"rejected_terminal", "accepted", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Result.State = "rejected" }},
		{"second_terminal", "accepted", func(r *checkpointJournalRecord, rows []checkpointStateRecord) {
			before := *r.Changes[0].After.Work
			before.OwnerRevision--
			r.Changes[0].Before.Work = &before
			for i := range rows {
				if rows[i].ID == r.StatusPolicy.Report.WorkID && rows[i].Kind == "work" {
					rows[i].Work = &before
				}
			}
		}},
		{"claim_terminal", "claimed", func(r *checkpointJournalRecord, rows []checkpointStateRecord) {
			for _, work := range []*checkpointWorkRecord{r.Changes[0].Before.Work, r.Changes[0].After.Work} {
				work.State, work.TerminalID, work.TerminalRevision = "completed", "original-terminal", 1
			}
			for i := range rows {
				if rows[i].ID == r.StatusPolicy.Report.WorkID && rows[i].Kind == "work" {
					rows[i].Work = r.Changes[0].Before.Work
				}
			}
		}},
	})
	for i, r := range document.Journal.Records {
		if r.StatusPolicy != nil && r.StatusPolicy.Phase == "invoked" {
			r.ReservationID = "another-policy"
			journalError(t, checkpointValidateStatusPolicy(r, document.Journal.Records[:i], document.Content, document.Journal.Options.MaxRecordHistory), errCheckpointInvalid)
			break
		}
	}
	for i, r := range document.Journal.Reservations {
		if r.Kind == "status_policy" {
			document.Journal.Reservations[i].Kind = "work"
			break
		}
	}
	_, err := checkpointDecodeDocument(documentJSON(t, document), checkpointReadLimits{})
	journalError(t, err, errCheckpointInvalid)
	capturedCheckpoint(t, f.h)
}
func statusHeld(t *testing.T, id string) (*assignedFixture, []collaborationToolSession, func()) {
	t.Helper()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var once sync.Once
	var f *assignedFixture
	f, input := statusFixture(t, []string{"reports", "work_messages"}, func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
		_ = f.h.Snapshot()
		entered <- struct{}{}
		<-release
		return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
	})
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	sessions := statusStart(t, f, input, id)
	statusPropose(t, f, id, id)
	collabReceive(t, entered)
	return f, sessions, unblock
}
func TestCheckpointStatusHeldReentrantReturnAfterTerminal(t *testing.T) {
	t.Parallel()
	f, sessions, unblock := statusHeld(t, "held")
	facts := statusFacts(t, f.h)
	invoked := facts[len(facts)-1]
	journalFailIf(t, invoked.Phase != "invoked" || !invoked.Invoked || invoked.Returned != nil, invoked)
	f.h.mu.Lock()
	f.h.assignedCancelLocked(f.h.byID["held"], context.Canceled)
	f.h.mu.Unlock()
	collabEventually(t, func() bool {
		s := roomStatus(t, f, "held")
		return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
	})
	terminal := ownerWorkRow(t, f.h, "held")
	journalFailIf(t, terminal.State != "cancelled" || terminal.Settled || terminal.Publication != "pending", terminal)
	unblock()
	result := collabReceive(t, f.h.WorkStatusResults())
	journalFailIf(t, result.State != "rejected", result)
	collabReceive(t, f.h.AssignedOutcomes())
	collabEventually(t, func() bool { return ownerWorkRow(t, f.h, "held").Settled })
	settled := ownerWorkRow(t, f.h, "held")
	journalFailIf(t, settled.TerminalID != terminal.TerminalID || !settled.Settled, settled)
	statusFinish(sessions)
	facts = statusFacts(t, f.h)
	journalFailIf(t, facts[2].Phase != "returned" || facts[2].Returned == nil || facts[2].Returned.Status != "completed" || facts[3].Result.State != "rejected", facts)
	ownerDocumentValid(t, f.h)
}
func TestCheckpointStatusUninvokedProtectedReturn(t *testing.T) {
	t.Parallel()
	for _, categories := range [][]string{nil, {"reports"}, {"reports", "work_messages"}} {
		messages := len(categories) == 2
		calls := make(chan struct{}, 1)
		f, input := statusFixture(t, categories, func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
			calls <- struct{}{}
			return WorkStatusDecision{}, nil
		})
		sessions := statusStart(t, f, input, "uninvoked")
		f.h.mu.Lock()
		func() {
			defer f.h.mu.Unlock()
			w, j := f.h.byID["uninvoked"], f.h.journal
			report := WorkReport{Host: true, Proposal: WorkStatusProposal{WorkID: "uninvoked", Key: "bounded", Kind: "completion", Content: "claim", Revision: w.assigned.row.Revision}}
			if len(categories) != 0 {
				maximum := j.snapshot.Options.MaxRecordBytes
				j.snapshot.Options.MaxRecordBytes = 20 << 10
				if !messages {
					j.snapshot.Options.MaxRecordBytes = 11 << 10
				}
				_, err := f.h.admitWorkReportLocked(w, report)
				j.snapshot.Options.MaxRecordBytes = maximum
				journalError(t, err, errCheckpointLimit, "unprotected escaped return admitted", messages)
			}
			_, err := f.h.admitWorkReportLocked(w, report)
			journalError(t, err, nil)
			j.mu.Lock()
			j.snapshot.Options.MaxValidationBytes = j.snapshot.ValidationUsed + j.snapshot.ValidationReserved
			j.mu.Unlock()
		}()
		result := collabReceive(t, f.h.WorkStatusResults())
		journalFailIf(t, result.State != "rejected", result)
		select {
		case <-calls:
			t.Fatal("unprotected callback ran")
		default:
		}
		collabEventually(t, func() bool { facts := statusFacts(t, f.h); return facts[len(facts)-1].Phase == "published" })
		facts := statusFacts(t, f.h)
		returned := false
		for _, v := range facts {
			if v.Phase == "returned" {
				returned = true
				journalFailIf(t, v.Invoked || v.Returned == nil, v)
			}
		}
		journalFailIf(t, !returned || facts[len(facts)-1].Phase != "published" || facts[len(facts)-1].Result.State != "rejected", facts)
		statusCorruptions(t, nativeDocument(t, f.h), false, []statusCorruption{
			{"uninvoked_status", "returned", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
				r.StatusPolicy.Returned.Status = "completed"
			}},
			{"uninvoked_revision", "returned", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Returned.Revision = 1 }},
			{"uninvoked_reason", "returned", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
				r.StatusPolicy.Returned.Reason.State = "omitted"
			}},
			{"uninvoked_stage", "returned", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
				r.StatusPolicy.Returned.Stage.State = "omitted"
			}},
			{"returned_invocation", "returned", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Invoked = true }},
			{"finalized_invocation", "finalized", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Invoked = true }},
			{"published_invocation", "published", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Invoked = true }},
			{"overflow_invocation", "published", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
				r.StatusPolicy.Phase, r.StatusPolicy.Invoked = "overflow", true
			}},
		})
		statusFinish(sessions)
	}
}
func TestCheckpointStatusBlockedResultPublication(t *testing.T) {
	t.Parallel()
	f, sessions, unblock := statusHeld(t, "blocked")
	f.h.mu.Lock()
	for len(f.h.assigned.results) < cap(f.h.assigned.results) {
		f.h.assigned.results <- WorkStatusResult{State: "filler"}
	}
	f.h.mu.Unlock()
	unblock()
	collabEventually(t, func() bool { facts := statusFacts(t, f.h); return facts[len(facts)-1].Phase == "overflow" })
	facts := statusFacts(t, f.h)
	final := facts[len(facts)-1]
	journalFailIf(t, final.Result.State != "committed" || final.Work.State != "completed" || final.Work.Settled || final.Work.Publication != "pending", final)
	statusFinish(sessions)
	collabEventually(t, func() bool { return ownerWorkRow(t, f.h, "blocked").Settled })
	ownerDocumentValid(t, f.h)
}
func TestCheckpointStatusPartialOutcomeOriginalAccounting(t *testing.T) {
	t.Parallel()
	backend := backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		return Response{Text: "genuine partial answer"}, errors.New("private diagnostic")
	})
	input := make(chan Work, 1)
	h, _, _ := ownerJournalFixture(t, CollaborationOptions{Work: input}, &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"reports"}}}}, backend)
	input <- Work{ID: "partial", Assignee: "p", Goal: "test"}
	collabReceive(t, h.Admissions())
	collabReceive(t, h.Outcomes())
	collabEventually(t, func() bool { return ownerWorkRow(t, h, "partial").Settled })
	var money *checkpointMoneyRecord
	for _, n := range nativeObservations(t, h) {
		if n.Money != nil {
			money = n.Money
		}
	}
	last := nativeLast(t, h)
	v := last.Outcome
	journalFailIf(t, v == nil || v.Content.Text == nil || *v.Content.Text != "genuine partial answer" || v.Error.Category != "external_error" || v.AccountingTaskID != last.Physical.TaskID || money == nil || money.RunID != v.AccountingRunID || money.EstimatedUSD != nil || money.Coverage != "unknown", v, money)
	journalFailIf(t, strings.Contains(string(documentJSON(t, nativeDocument(t, h))), "private diagnostic"), "diagnostic persisted")
	ownerDocumentValid(t, h)
	close(input)
	collabDone(t, h.Done())
	for _, field := range []string{"outcome", "receipt", "absent"} {
		t.Run(field, func(t *testing.T) {
			document := nativeDocument(t, h)
			document, err := checkpointCopyData(document, document.Journal.Options.MaxBytes)
			journalError(t, err, nil)
			for i := range document.Journal.Records {
				r := &document.Journal.Records[i]
				if r.Native != nil && r.Native.Outcome != nil {
					switch field {
					case "outcome":
						r.Native.Outcome.Error = checkpointSafeError{Category: "none"}
					case "receipt":
						r.Error = checkpointSafeError{Category: "none"}
					case "absent":
						r.Native.Outcome = nil
					}
				}
			}
			nativeDocumentRecount(t, &document)
			_, err = checkpointDecodeDocument(documentJSON(t, document), checkpointReadLimits{})
			if field == "absent" {
				journalError(t, err, nil)
			} else {
				journalError(t, err, errCheckpointInvalid)
			}
		})
	}
}

func TestCheckpointStatusPipelineReportsKeepOriginalOutput(t *testing.T) {
	t.Parallel()
	graph := pipelineLinearFixture(true)
	graph.Stages[0].ID = strings.Repeat("\x01", 128)
	graph.Edges[0].From = graph.Stages[0].ID
	label := strings.Repeat("\x01", 256)
	bad := &PipelineStageDecision{StageID: label, AssignmentID: label, OutputID: label, Epoch: 1, State: PipelineCancelled}
	f, input := pipelineFixture(t, graph, true, func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
		if r.Host && r.Proposal.Key == "wrong-stage" {
			return PipelineStatusDecision{Revision: s.Revision, Stage: bad}, nil
		}
		return pipelinePolicy(ctx, r, s)
	}, func(o *collaborationOptions) {
		o.Journal = &CheckpointJournalOptions{Content: CheckpointJournalContent{Policy: CheckpointContentPolicy{Categories: []string{"reports"}}, Reports: CheckpointContentBounds{MaxBytes: 8192}}}
	})
	pipelineSubmit(t, f, input, "pipeline-status")
	first := collabReceive(t, f.sessions)
	statusWaitQueued(t, f, "pipeline-status", []collaborationToolSession{first})
	statusPropose(t, f, "pipeline-status", "wrong-stage")
	result := collabReceive(t, f.h.WorkStatusResults())
	journalFailIf(t, result.State != "rejected" || !errors.Is(result.Err, ErrPipeline) || !reflect.DeepEqual(result.Stage, bad), result)
	journalFailIf(t, roomStatus(t, f, "pipeline-status").Status.terminal(), "rejected stage chose status")
	facts := statusFacts(t, f.h)
	last := facts[len(facts)-1]
	journalFailIf(t, last.Phase != "published" || last.Result.StageID != label || last.Result.AssignmentID != label || last.Result.OutputID != label || last.Returned.Stage.State != "included", last)
	close(input)
	finishPeerSession(first)
	finishPeerSession(collabReceive(t, f.sessions))
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	count := 0
	for _, v := range statusFacts(t, f.h) {
		if v.Phase == "finalized" && v.Stage != nil {
			count++
			journalFailIf(t, v.Result.StageID != v.Stage.StageID || v.Result.OutputID != v.Stage.OutputID || v.Result.State != "committed" || !v.Result.Accept || v.Returned.Stage.State != "included" || v.Stage.StageID == graph.Stages[0].ID && !strings.Contains(string(v.Returned.Stage.Structured), `\u0001`), v)
		}
	}
	journalFailIf(t, count != 2, count)
	ownerDocumentValid(t, f.h)
	document := nativeDocument(t, f.h)
	absent, included := checkpointOmission("work_messages", false, true, false), checkpointContentValue{Category: "reports", State: "included", Text: &label}
	statusCorruptions(t, document, true, []statusCorruption{
		{"stage_value_category", "claimed", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Stage.Value = absent }},
		{"reason_category", "returned", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Returned.Reason = included }},
		{"returned_stage_category", "returned", func(r *checkpointJournalRecord, _ []checkpointStateRecord) { r.StatusPolicy.Returned.Stage = absent }},
		{"accepted_result", "accepted", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
			r.StatusPolicy.Result.Accept, r.StatusPolicy.Result.DependencyState = false, "failed"
		}},
		{"supervisor_attribution", "claimed", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
			r.StatusPolicy.Report.Supervisor, r.StatusPolicy.Report.Host, r.StatusPolicy.Report.Participant = true, false, "other"
		}},
		{"participant_attribution", "claimed", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
			r.StatusPolicy.Report.Host, r.StatusPolicy.Report.Participant = false, "other"
		}},
		{"agent_attribution", "claimed", func(r *checkpointJournalRecord, _ []checkpointStateRecord) {
			r.StatusPolicy.Report.AgentID = "other-agent"
		}},
	})
}

func TestCheckpointStatusUnacceptedOriginalIntent(t *testing.T) {
	t.Parallel()
	f, input := pipelineFixture(t, pipelineLinearFixture(false), false, pipelinePolicy, func(o *collaborationOptions) {
		o.Delivery = &WorkDeliveryOptions{MaxActive: 2}
		o.Journal = &CheckpointJournalOptions{}
	})
	pipelineSubmit(t, f, input, "busy")
	first := collabReceive(t, f.sessions)
	pipelineSubmit(t, f, input, "unaccepted")
	var initial, peer *collaborationIntentRequest
	collabEventually(t, func() bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		a := f.h.byID["unaccepted"].assigned.assignments[0]
		initial = a.initial
		return initial != nil && initial.taskID == "" && !initial.finished
	})
	f.h.mu.Lock()
	peer = f.h.enqueueNativeIntentLocked(initial.context, collaborationNativeIntent{kind: "peer", assignment: initial.intent.assignment, lease: initial.intent.lease, correlation: initial.intent.correlation, prompt: "same binding"}, -1)
	f.h.assignedCancelLocked(f.h.byID["unaccepted"], context.Canceled)
	f.h.mu.Unlock()
	outcome := collabReceive(t, f.h.AssignedOutcomes())
	journalFailIf(t, outcome.Work.WorkID != "unaccepted" || !outcome.Work.Settled, outcome)
	f.cancel()
	finishPeerSession(first)
	collabDone(t, f.h.Done())
	found := false
	for _, n := range nativeObservations(t, f.h) {
		if n.IntentID != initial.checkpoint.id || n.Phase != "waited" {
			continue
		}
		found = true
		journalFailIf(t, !n.InitialAssignment || n.Physical.Accepted || n.Physical.TaskID != "" || n.Outcome == nil || n.Outcome.TaskID+n.Outcome.AgentID+n.Outcome.AccountingTaskID+n.Outcome.AccountingRunID != "" || n.Money != nil, n)
	}
	journalFailIf(t, !found || !peer.finished || peer.checkpoint.initialAssignment || peer.checkpoint.id == initial.checkpoint.id, "lost original rejected intent")
	ownerDocumentValid(t, f.h)
}

func TestCheckpointStatusEnvelopeAllocationBound(t *testing.T) {
	t.Parallel()
	j := journalFixture(t, func(o *checkpointJournalOptions) {
		o.MaxRecordBytes = 64 << 10
		o.Content = checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"work_messages"}}, WorkMessages: checkpointContentBounds{MaxBytes: 16 << 20}}
	})
	o := &checkpointStatusObserver{h: &Collaboration{journal: j, assigned: &collaborationAssigned{options: AssignedWorkOptions{MaxTextBytes: 16 << 20}}}}
	// This fixture starts no SDK workers. The harness reports the process-wide
	// allocation counter delta averaged over the measured operations.
	for _, content := range []string{"", strings.Repeat("\x01", 1<<20)} {
		if content != "" {
			o.row.Report.Content = checkpointContentValue{Category: "reports", State: "included", Text: &content}
		}
		allocation := testing.Benchmark(func(b *testing.B) {
			for range b.N {
				if err := o.envelopesFit(checkpointStateRecord{Work: &checkpointWorkRecord{}}); !errors.Is(err, errCheckpointLimit) {
					t.Errorf("envelope benchmark: got %v, want %v", err, errCheckpointLimit)
					b.Fatal(err)
				}
			}
		})
		t.Logf("report bytes=%d allocated bytes/op=%d", len(content), allocation.AllocedBytesPerOp())
		journalFailIf(t, allocation.AllocedBytesPerOp() > 8*int64(j.snapshot.Options.MaxRecordBytes), allocation)
	}
}

func TestCheckpointFailedWorkWritePreservesOwnerProjection(t *testing.T) {
	t.Parallel()
	f, input := statusFixture(t, nil, func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error) {
		return WorkStatusDecision{}, nil
	})
	statusStart(t, f, input, "failed-write")
	f.h.mu.Lock()
	defer f.h.mu.Unlock()
	work := f.h.byID["failed-write"]
	before := f.h.checkpointOwners.works[work].row
	journal := f.h.journal
	journal.mu.Lock()
	maximum, position := journal.snapshot.Options.MaxValidationBytes, journal.snapshot.Position
	journal.snapshot.Options.MaxValidationBytes = journal.snapshot.ValidationUsed + journal.snapshot.ValidationReserved
	journal.mu.Unlock()
	defer func() {
		journal.mu.Lock()
		journal.snapshot.Options.MaxValidationBytes = maximum
		journal.mu.Unlock()
	}()
	f.h.checkpointWorkLocked(work, "cancelled", true, false, "pending", context.Canceled)
	journalError(t, f.h.err, errCheckpointLimit)
	journal.mu.Lock()
	afterPosition := journal.snapshot.Position
	journal.mu.Unlock()
	journalFailIf(t, afterPosition != position, "failed write changed journal position", position, afterPosition)
	journalFailIf(t, !reflect.DeepEqual(before, f.h.checkpointOwners.works[work].row), "failed write advanced owner projection")
}
