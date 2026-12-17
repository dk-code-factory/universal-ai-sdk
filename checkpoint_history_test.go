package agents

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func historyAppend(t *testing.T, d *checkpointStateDocument, rows ...checkpointStateRecord) {
	t.Helper()
	d.Journal.Records[len(d.Journal.Records)-1].Terminal = false
	n := uint64(len(d.Journal.Records))
	r := checkpointJournalRecord{ID: fmt.Sprint("history-", n), TransactionID: fmt.Sprint("transaction-", n), ReservationID: "accepted-action", Owner: "work", Kind: "observation", Mutation: "logical", Disposition: "applied", Sequence: n + 1, Before: d.Position, After: checkpointPosition{Revision: n + 1, JournalSequence: n + 1}, Terminal: true, Error: checkpointSafeError{Category: "none"}}
	for _, row := range rows {
		var before *checkpointStateRecord
		for _, old := range d.Records {
			if old.Kind == row.Kind && old.ID == row.ID {
				copy := old
				before = &copy
				row.Version = old.Version + 1
			}
		}
		copy := row
		r.Changes = append(r.Changes, checkpointJournalChange{Before: before, After: &copy})
	}
	d.Journal.Records = append(d.Journal.Records, r)
	documentRecount(t, d)
}

func historyFixture(t *testing.T, task bool) checkpointStateDocument {
	t.Helper()
	d := documentFixture(t, 2)
	p, w, a := checkpointFixture("participant"), checkpointFixture("work"), checkpointFixture("assignment")
	p.ID, w.ID, a.ID, w.Work.OwnerRevision = "agent-a", "work-a", "slot-a-1", 1
	if task {
		a.Assignment.TaskID = "task-a"
	}
	historyAppend(t, &d, p, w, a)
	return d
}

func historyStage(t *testing.T, d checkpointStateDocument) (checkpointHistoryPlan, checkpointHistoryEvidence) {
	t.Helper()
	p, err := checkpointStageHistory(documentJSON(t, d), checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	v, err := p.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	return p, v
}

func TestCheckpointHistoryPendingWithoutTaskAndCopies(t *testing.T) {
	d := historyFixture(t, false)
	raw := documentJSON(t, d)
	p, err := checkpointStageHistory(raw, checkpointReadLimits{})
	journalError(t, err, nil)
	v, err := p.snapshot()
	journalError(t, err, nil)
	if len(v.Work) != 1 || v.Work[0].Disposition != "blocked" || !slices.Equal(v.Work[0].Missing, []string{"report_not_recorded", "outcome_not_recorded", "accounting_not_recorded", "original_task_id_not_recorded"}) {
		t.Fatal("missing evidence or blocked classification", v.Work)
	}
	if len(v.Missing) != 4 || v.Missing[3].Kind != "original_task_id_not_recorded" || v.Missing[3].Disposition != "blocked" || v.Missing[3].Source != (checkpointReference{"assignment", "slot-a-1", 1}) || v.Missing[3].TaskID != "" {
		t.Fatal("assignment without terminal/task evidence is not explicitly blocked", v.Missing)
	}
	if v.OriginID != d.OriginID || v.CollaborationID != d.CollaborationID || v.Identity != d.Identity || v.Position != d.Position {
		t.Fatal("original source identity lost")
	}
	for _, r := range v.Records {
		if r.Work != nil && r.Work.OwnerRevision != 1 || r.Assignment != nil && (r.Assignment.Epoch != 1 || r.Assignment.AgentID != "agent-a" || r.Assignment.TaskID != "") {
			t.Fatal("owner attribution changed", r)
		}
	}
	want := documentJSON(t, v)
	for i := range raw {
		raw[i] = ' '
	}
	checkpointRecordTestFill(t, reflect.ValueOf(&v.Records[0]).Elem(), true)
	v.Work[0].Disposition, v.Work[0].Missing[0] = "runnable", "changed"
	v.Missing[0].Kind = "changed"
	v.Observations[0].Changes[0].After.ID = "changed"
	again, err := p.snapshot()
	journalError(t, err, nil)
	if !bytes.Equal(documentJSON(t, again), want) {
		t.Fatal("caller mutation changed plan")
	}
	if _, err := (checkpointHistoryPlan{}).snapshot(); err == nil {
		t.Fatal("zero plan accepted")
	}
}

func TestCheckpointHistoryTerminalAndIdentityConflicts(t *testing.T) {
	for _, state := range []string{"completed", "failed", "cancelled"} {
		t.Run(state, func(t *testing.T) {
			d := historyFixture(t, false)
			w := checkpointFixture("work")
			w.ID, w.Work.OwnerRevision, w.Work.State, w.Work.TerminalID, w.Work.TerminalRevision = "work-a", 2, state, "terminal-original", 2
			historyAppend(t, &d, w)
			_, v := historyStage(t, d)
			if v.Work[0].Disposition != "terminal_history" || v.Work[0].Source.Version != 2 {
				t.Fatal(v.Work)
			}
			if v.Missing[0].Disposition != "terminal_history" {
				t.Fatal("terminal assignment evidence became executable", v.Missing)
			}
			for _, mutate := range []func(*checkpointWorkRecord){
				func(w *checkpointWorkRecord) { w.State, w.TerminalID, w.TerminalRevision = "pending", "", 0 },
				func(w *checkpointWorkRecord) { w.TerminalID = "new-terminal" },
				func(w *checkpointWorkRecord) { w.WorkID = "reused-work" },
				func(w *checkpointWorkRecord) { w.Error.Category = "changed" },
			} {
				copy, err := checkpointCopyData(d, 4<<20)
				journalError(t, err, nil)
				bad := *copy.Records[3].Work
				mutate(&bad)
				historyAppend(t, &copy, checkpointStateRecord{Kind: "work", ID: "work-a", Work: &bad})
				if p, err := checkpointStageHistory(documentJSON(t, copy), checkpointReadLimits{}); err == nil || p.data != "" {
					t.Fatal("terminal conflict accepted")
				}
			}
		})
	}
	for _, kind := range []string{"work", "assignment", "participant"} {
		d := historyFixture(t, false)
		for _, old := range d.Records {
			if old.Kind != kind {
				continue
			}
			row, err := checkpointCopyData(old, 1<<20)
			journalError(t, err, nil)
			switch kind {
			case "work":
				row.Work.AdmissionSequence++
			case "assignment":
				row.Assignment.AssignmentID = "new-slot"
			case "participant":
				row.Participant.SourceAgentID, row.Participant.RootAgentID, row.Participant.Depth = "source", "source", 1
			}
			historyAppend(t, &d, row)
			if _, err := checkpointStageHistory(documentJSON(t, d), checkpointReadLimits{}); err == nil {
				t.Fatal("original identity changed", kind)
			}
		}
	}
}

func TestCheckpointHistoryContentOffEmptyAndMoney(t *testing.T) {
	for _, included := range []bool{false, true} {
		d := historyFixture(t, true)
		if included {
			d.Content.Policy.Categories = []string{"reports"}
			d.Journal.Options.Content = d.Content
		}
		report := checkpointFixture("report")
		report.ID = "report-a"
		var err error
		report.Report.Content, err = checkpointProjectText(d.Content, "reports", "", nil, true, true)
		journalError(t, err, nil)
		money := checkpointFixture("money")
		money.ID = "money-a"
		money.Money.WorkID, money.Money.Participant, money.Money.AssignmentID, money.Money.Epoch = "work-a", "alice", "slot-a", 1
		money.Money.Coverage, money.Money.KnownEstimatedUSD = "partial", 0.125
		money.Money.ReportedUSD = USD(0)
		money.Money.Models = []checkpointModelUsage{{Model: "original-model", Input: USD(3)}}
		historyAppend(t, &d, report, money)
		p, v := historyStage(t, d)
		for _, r := range v.Records {
			if r.Report != nil && (!reflect.DeepEqual(*r.Report, *report.Report) || included && r.Report.Content.State != "included" || !included && r.Report.Content.State != "omitted") {
				t.Fatal("empty and omitted report conflated", r.Report)
			}
			if r.Money != nil {
				if !reflect.DeepEqual(r.Money, money.Money) || r.Money.EstimatedUSD != nil || r.Money.ChargedUSD != nil || r.Money.ReportedUSD == nil || *r.Money.ReportedUSD != 0 {
					t.Fatal("partial accounting changed", r.Money)
				}
				*r.Money.Models[0].Input = 99
			}
		}
		if slices.Contains(v.Work[0].Missing, "report_not_recorded") || slices.Contains(v.Work[0].Missing, "accounting_not_recorded") {
			t.Fatal("recorded evidence classified missing", v.Work)
		}
		again, err := p.snapshot()
		journalError(t, err, nil)
		if !strings.Contains(string(documentJSON(t, again)), `"input":3`) {
			t.Fatal("nested money alias")
		}
		// Reports are immutable even when the report's actual content is empty.
		report, err = checkpointCopyData(report, 1<<20)
		journalError(t, err, nil)
		report.Report.Revision++
		historyAppend(t, &d, report)
		if _, err := checkpointStageHistory(documentJSON(t, d), checkpointReadLimits{}); err == nil {
			t.Fatal("historical report changed")
		}
	}
	d := historyFixture(t, true)
	m := checkpointFixture("money")
	m.ID = "money-a"
	historyAppend(t, &d, m)
	_, v := historyStage(t, d)
	for _, r := range v.Records {
		if r.Money != nil && !reflect.DeepEqual(r.Money, m.Money) {
			t.Fatal("unknown nil money changed")
		}
	}
}

func TestCheckpointHistoryStrictReaderAndBounds(t *testing.T) {
	d := historyFixture(t, false)
	raw := documentJSON(t, d)
	for _, bad := range [][]byte{bytes.Replace(raw, []byte(`"schema":1`), []byte(`"schema":1,"schema":1`), 1), bytes.Replace(raw, []byte(`"schema":1`), []byte(`"extra":1,"schema":1`), 1)} {
		if p, err := checkpointStageHistory(bad, checkpointReadLimits{}); err == nil || p.data != "" {
			t.Fatal("non-D1 source accepted")
		}
	}
	// Several simultaneous updates fit the source's current-row/journal ceiling,
	// but exceed the stage's independently cumulative retained-evidence ceiling.
	for range 2 {
		historyAppend(t, &d, d.Records[2:]...)
	}
	raw = documentJSON(t, d)
	if _, err := checkpointDecodeDocument(raw, checkpointReadLimits{MaxRecords: 10}); err != nil {
		t.Fatal("fixture does not isolate staging bound", err)
	}
	if _, err := checkpointStageHistory(raw, checkpointReadLimits{MaxRecords: 10}); err == nil {
		t.Fatal("stage record ceiling ignored")
	}
	if _, err := checkpointStageHistory(raw, checkpointReadLimits{MaxRecords: 12}); err != nil {
		t.Fatal("exact retained-row ceiling rejected", err)
	}
	if _, err := checkpointStageHistory(raw, checkpointReadLimits{MaxBytes: int64(len(raw) - 1)}); err == nil {
		t.Fatal("reader byte ceiling ignored")
	}
}

func TestCheckpointHistoryAssignmentGapsAndRevisionDomains(t *testing.T) {
	d := historyFixture(t, true)
	w, a, m := checkpointFixture("work"), checkpointFixture("assignment"), checkpointFixture("money")
	w.ID, w.Work.OwnerRevision, w.Work.AdmissionRevision = "work-a", 7, 3
	a.ID, a.Assignment.AssignmentID = "slot-b-1", "slot-b"
	m.ID, m.Money.WorkID, m.Money.Participant, m.Money.AssignmentID, m.Money.Epoch = "money-a", "work-a", "alice", "slot-a", 1
	// Admission identity is fixed from first capture, independently of row version.
	d.Journal.Records[2].Changes[1].After.Work.OwnerRevision = 7
	d.Journal.Records[2].Changes[1].After.Work.AdmissionRevision = 3
	documentRecount(t, &d)
	historyAppend(t, &d, a, m)
	_, v := historyStage(t, d)
	found := false
	for _, gap := range v.Missing {
		if gap.Source.ID == "slot-b-1" && gap.Kind == "original_task_id_not_recorded" {
			found = gap.Disposition == "blocked" && gap.TaskID == ""
		}
		if gap.Source.ID == "slot-a-1" && gap.Kind == "accounting_not_recorded" {
			t.Fatal("known task's accounting classified missing")
		}
	}
	if !found || v.Work[0].Source.Version != 1 {
		t.Fatal("per-assignment gap or exact journal version lost", v)
	}
	for _, r := range v.Records {
		if r.Work != nil && (r.Work.OwnerRevision != w.Work.OwnerRevision || r.Work.AdmissionRevision != w.Work.AdmissionRevision || r.Version != 1) {
			t.Fatal("owner/admission revisions conflated with journal version", r)
		}
	}
}

func TestCheckpointHistoryActualOwnersAndInertPreparation(t *testing.T) {
	var calls atomic.Int64
	team, h, input := nativeJournalFixture(t, false, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		calls.Add(1)
		return Response{Text: "original answer"}, errors.New("original native failure")
	}), nil, false, Codex)
	input <- Work{ID: "original-work", Assignee: "p", Goal: "goal"}
	result := collabReceive(t, h.Outcomes())
	close(input)
	collabDone(t, h.Done())
	d := nativeDocument(t, h)
	beforeSpending, beforeCalls := team.Ledger().Entries(), calls.Load()
	p, v := historyStage(t, d)
	var original *checkpointNativeRecord
	var originalMoney *checkpointMoneyRecord
	for _, o := range v.Observations {
		if n := o.Native; n != nil {
			if n.Phase == "waited" {
				original = n
			}
			if n.Money != nil {
				originalMoney = n.Money
			}
		}
	}
	if original == nil || original.Outcome == nil || originalMoney == nil || original.Outcome.TaskID != result.Outcome.Result.TaskID || originalMoney.RunID != result.Outcome.Result.Cost.RunID || original.Outcome.AgentID != result.Outcome.Result.AgentID || originalMoney.EstimatedUSD != nil || originalMoney.Coverage != "unknown" {
		t.Fatal("actual native attribution/uncertainty lost", original)
	}
	if !reflect.DeepEqual(nativeLast(t, h), *original) {
		t.Fatal("actual owner receipt changed")
	}
	// Preserve the real producer's reservation kinds and accounting. The pure
	// fixture recount helper intentionally knows nothing about native owners.
	candidate, err := documentCodec(t, checkpointReadLimits{}).encode(documentHeader(d), documentJSON(t, d))
	journalError(t, err, nil)
	source, err := ReadCheckpoint(bytes.NewReader(candidate.bytes), CheckpointReadLimits{})
	journalError(t, err, nil)
	var preparation CheckpointPreparation
	core, _, err := preparation.Prepare(context.Background(), preparationRequest(t, source))
	journalError(t, err, nil)
	defer collabClose(t, core)
	assertPreparedCore(t, core)
	for range 3 {
		_, err := p.snapshot()
		journalError(t, err, nil)
		historyStage(t, d)
	}
	assertPreparedCore(t, core)
	if calls.Load() != beforeCalls || !reflect.DeepEqual(team.Ledger().Entries(), beforeSpending) {
		t.Fatal("staging replayed native execution or accounting")
	}
	select {
	case x := <-core.Outcomes():
		t.Fatal("staging published output", x)
	default:
	}
	if _, err := h.CaptureCheckpoint(context.Background()); err == nil {
		t.Fatal("history staging opened public capture")
	}
}

func TestCheckpointHistoryActualStatusDoesNotRepublish(t *testing.T) {
	var policyCalls atomic.Int64
	f, input := statusFixture(t, []string{"reports", "work_messages"}, func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
		policyCalls.Add(1)
		return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
	})
	for _, session := range statusStart(t, f, input, "completed") {
		finishPeerSession(session)
	}
	collabEventually(t, func() bool {
		s := roomStatus(t, f, "completed")
		return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
	})
	statusPropose(t, f, "completed", "original-report")
	collabReceive(t, f.h.AssignedOutcomes())
	collabReceive(t, f.h.WorkStatusResults())
	collabEventually(t, func() bool {
		w := ownerWorkRow(t, f.h, "completed")
		return w.Settled && w.Publication == "published"
	})
	d := nativeDocument(t, f.h)
	originalFacts := statusFacts(t, f.h)
	beforeLedger, beforeCalls := f.team.Ledger().Entries(), policyCalls.Load()
	_, v := historyStage(t, d)
	var facts []checkpointStatusPolicyRecord
	for _, o := range v.Observations {
		if o.StatusPolicy != nil {
			facts = append(facts, *o.StatusPolicy)
		}
	}
	if !reflect.DeepEqual(originalFacts, facts) || v.Work[0].Disposition != "terminal_history" || slices.Contains(v.Work[0].Missing, "report_not_recorded") {
		t.Fatal("actual immutable report/result lost", facts, v.Work)
	}
	if policyCalls.Load() != beforeCalls || !reflect.DeepEqual(f.team.Ledger().Entries(), beforeLedger) {
		t.Fatal("stage replayed policy or accounting")
	}
	select {
	case x := <-f.h.AssignedOutcomes():
		t.Fatal("stage republished assigned outcome", x)
	case x := <-f.h.WorkStatusResults():
		t.Fatal("stage republished policy result", x)
	case x := <-f.sessions:
		t.Fatal("stage submitted native work", x)
	default:
	}
}
