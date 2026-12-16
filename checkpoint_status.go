package agents

import (
	"encoding/json"
	"reflect"
	"strings"
	"unicode/utf8"
)

// A policy receipt names the original immutable report. It records physical
// callback return separately from the host's acceptance and output publication.
// It never creates a task, callback permit or additional accounting entry.
type checkpointStatusPolicyRecord struct {
	ReportID      string                  `json:"reportId"`
	Report        checkpointReportRecord  `json:"report"`
	Phase         string                  `json:"phase"`
	Revision      uint64                  `json:"revision"`
	FinalID       string                  `json:"finalId"`
	PublicationID string                  `json:"publicationId"`
	Invoked       bool                    `json:"invoked"`
	Returned      *checkpointStatusReturn `json:"returned,omitempty"`
	Result        *checkpointStatusRecord `json:"result,omitempty"`
	Work          *checkpointWorkRecord   `json:"work,omitempty"`
	Stage         *checkpointStatusStage  `json:"stage,omitempty"`
	Incomplete    bool                    `json:"incomplete,omitempty"`
}
type checkpointStatusStage struct {
	NativeIntentID                  string `json:"nativeIntentId"`
	StageID, AssignmentID, OutputID string
	Epoch                           uint64
	Value                           checkpointContentValue
	Outcome                         checkpointOutcomeRecord
}
type checkpointStatusReturn struct {
	Revision            uint64                 `json:"revision"`
	Status              string                 `json:"status"`
	Reason              checkpointContentValue `json:"reason"`
	Stage               checkpointContentValue `json:"stage"`
	Error, ContextError checkpointSafeError
}
type checkpointStatusObserver struct {
	content     checkpointContentConfiguration
	h           *Collaboration
	reservation string
	row         checkpointStatusPolicyRecord
}

func (o *checkpointStatusObserver) append(j *checkpointJournal, phase string, claim bool, rows ...checkpointStateRecord) error {
	v := o.row
	v.Phase = phase
	id := o.reservation
	if phase == "finalized" {
		id = v.FinalID
	}
	if checkpointOneOf(phase, "published", "overflow") {
		id = v.PublicationID
	}
	terminal := checkpointOneOf(phase, "returned", "finalized", "published", "overflow")
	mutation := "physical"
	if len(rows) > 0 {
		mutation = "mixed"
	}
	if checkpointOneOf(phase, "finalized", "published", "overflow") {
		mutation = "logical"
	}
	safe := checkpointSafeError{Category: "none"}
	if v.Result != nil {
		safe = v.Result.Error
	}
	shadow := &Collaboration{journal: j}
	err := shadow.checkpointRowsLocked(id, checkpointJournalRecord{Owner: "work", Kind: "status_policy", Mutation: mutation, Disposition: "observed", Terminal: terminal, StatusPolicy: &v, Error: safe}, claim, rows...)
	if err == nil {
		o.row = v
	}
	return err
}
func (h *Collaboration) checkpointReportLocked(w *collaborationWork, report WorkReport, stage *PipelineStageReport) (*checkpointStatusObserver, error) {
	if h.journal == nil {
		return nil, nil
	}
	j := h.journal
	if j.snapshot.Options.MaxRecordHistory < 6 {
		return nil, checkpointFailure(errCheckpointLimit, "status_history", nil)
	}
	projected, err := checkpointProjectReport(j.snapshot.Options.Content, report)
	if err != nil {
		return nil, err
	}
	b, err := j.beginBatch()
	if err != nil {
		return nil, err
	}
	defer b.abort()
	shadow := &Collaboration{journal: b.draft}
	size := j.snapshot.Options.MaxRecordBytes
	id, err := b.draft.reserve("status_policy", checkpointJournalBudget{Entries: 2, Bytes: 2 * size, History: 6, Physical: 2}, checkpointJournalBudget{Entries: 1, Bytes: size, History: 3, Physical: 1})
	if err != nil {
		return nil, err
	}
	final, err := shadow.checkpointReserve("status_policy", 1, 1, 3)
	if err != nil {
		return nil, err
	}
	publication, err := shadow.checkpointReserve("status_policy", 1, 1, 1)
	if err != nil {
		return nil, err
	}
	o := &checkpointStatusObserver{content: j.snapshot.Options.Content, h: h, reservation: id, row: checkpointStatusPolicyRecord{ReportID: report.ID, Report: projected, Revision: w.assigned.row.Revision + 1, FinalID: final, PublicationID: publication}}
	if stage != nil {
		value, e := checkpointProjectText(j.snapshot.Options.Content, "reports", stage.Value.Text, stage.Value.Structured, true, true)
		if e != nil {
			return nil, e
		}
		outcome, e := checkpointProjectOutcome(j.snapshot.Options.Content, stage.Outcome)
		if e != nil {
			return nil, e
		}
		o.row.Stage = &checkpointStatusStage{StageID: stage.StageID, AssignmentID: stage.AssignmentID, OutputID: stage.OutputID, Epoch: stage.Epoch, Value: value, Outcome: outcome}
		for _, a := range w.assigned.assignments {
			if a.row.AssignmentID == stage.AssignmentID && a.row.Epoch == stage.Epoch && a.initial != nil && a.initial.checkpoint != nil {
				o.row.Stage.NativeIntentID = a.initial.checkpoint.id
			}
		}
	}
	owner := h.checkpointOwners.works[w]
	v := *owner.row.Work
	v.OwnerRevision = o.row.Revision
	work := owner.row
	work.Work = &v
	// Terminal records must fit even at future counter widths. Caller content is
	// bounded at its projection; return content also has independent opt-in bounds.
	if err = o.envelopesFit(work); err != nil {
		return nil, err
	}
	if err = o.append(b.draft, "claimed", true, work); err != nil {
		return nil, err
	}
	if err = b.draft.accept(final); err == nil {
		err = b.draft.accept(publication)
	}
	if err != nil {
		return nil, err
	}
	b.commit()
	owner.row = work
	h.checkpointOwners.works[w] = owner
	return o, nil
}
func (o *checkpointStatusObserver) invokeLocked() error {
	if o == nil {
		return nil
	}
	o.row.Invoked = true
	err := o.append(o.h.journal, "invoked", false)
	if err != nil {
		o.row.Invoked = false
		o.row.Incomplete = true
		o.h.checkpointFailLocked(err)
	}
	return err
}

// Project the exact return outside SDK locks, before sanitization or timeout
// merging. No error methods or arbitrary serializers are called here.
func (o *checkpointStatusObserver) returned(decision WorkStatusDecision, stage *PipelineStageDecision, cause, contextErr error) error {
	if o == nil {
		return nil
	}
	c := o.content
	reason, err := checkpointProjectText(c, "work_messages", decision.Reason, nil, decision.Reason != "", len(decision.Reason) <= o.h.assigned.options.MaxTextBytes && utf8.ValidString(decision.Reason))
	var raw json.RawMessage
	if _, enabled := c.category("reports"); enabled && stage != nil {
		if checkpointRecordLabel(stage.StageID) && checkpointRecordLabel(stage.AssignmentID) && checkpointRecordLabel(stage.OutputID) && checkpointOneOf(string(stage.State), "succeeded", "failed", "cancelled", "skipped") {
			raw, _ = json.Marshal(stage)
		}
	}
	value, e := checkpointProjectText(c, "reports", "", raw, stage != nil, stage == nil || raw != nil)
	if err == nil {
		err = e
	}
	status := string(decision.Status)
	if !checkpointOneOf(status, "", "in_progress", "completed", "failed", "cancelled") {
		status = "invalid"
	}
	v := &checkpointStatusReturn{decision.Revision, status, reason, value, checkpointClassifyError(cause), checkpointClassifyError(contextErr)}
	if err != nil {
		v.Reason = checkpointOmission("work_messages", decision.Reason != "", false, false)
		v.Stage = checkpointOmission("reports", stage != nil, false, false)
	}
	o.h.mu.Lock()
	defer o.h.mu.Unlock()
	o.row.Returned = v
	o.row.Incomplete = o.row.Incomplete || err != nil
	if e = o.append(o.h.journal, "returned", false); e != nil {
		err = e
	}
	if err != nil {
		o.h.checkpointFailLocked(err)
	}
	return err
}
func (o *checkpointStatusObserver) finalizeLocked(w *collaborationWork, result WorkStatusResult) error {
	if o == nil {
		return nil
	}
	h := o.h
	v, projectionErr := checkpointProjectStatus(h.journal.snapshot.Options.Content, result, checkpointClassifyError(result.Err))
	if projectionErr != nil {
		o.row.Incomplete = true
		result.State = "rejected"
		v = checkpointStatusRecord{WorkID: result.WorkID, ReportID: result.ReportID, State: "rejected", Reason: checkpointOmission("work_messages", result.Decision.Reason != "", false, false), Error: checkpointClassifyError(projectionErr)}
	}
	if result.State == "rejected" && (!checkpointOptionalLabel(v.StageID) || !checkpointOptionalLabel(v.AssignmentID) || !checkpointOptionalLabel(v.OutputID) || !checkpointOneOf(v.DependencyState, "", "succeeded", "failed", "cancelled", "skipped") || v.StageID != "" && (v.AssignmentID == "" || v.OutputID == "" || v.Epoch == 0 || v.Status != "")) {
		v.StageID, v.AssignmentID, v.OutputID, v.DependencyState = "", "", "", ""
		v.Epoch = 0
		v.Accept = false
	}

	owner := h.checkpointOwners.works[w]
	work := *owner.row.Work
	if result.State == "committed" && result.Decision.Status != "" {
		work.State = string(result.Decision.Status)
		work.OwnerRevision = w.assigned.row.Revision + 1
		if result.Decision.Status.terminal() {
			work.TerminalID = newID()
			work.TerminalRevision = work.OwnerRevision
			work.Publication = "pending"
			if result.Decision.Status == WorkCancelled {
				work.CancellationRequested = true
				work.Error = checkpointSafeError{Category: "cancelled", Cancellation: "cancelled"}
			}
		}
	}
	o.row.Result = &v
	o.row.Work = &work
	// Stage acceptance remains scoped to its original output and canonical owner.
	row := owner.row
	row.Work = &work
	if err := o.append(h.journal, "finalized", false, row); err != nil {
		return err
	}
	owner.row = row
	h.checkpointOwners.works[w] = owner
	return projectionErr
}
func (o *checkpointStatusObserver) publishLocked(published bool) {
	if o == nil {
		return
	}
	phase := "overflow"
	if published {
		phase = "published"
	}
	if err := o.append(o.h.journal, phase, false); err != nil {
		o.h.checkpointFailLocked(err)
	}
}
func checkpointValidateStatusPolicy(r checkpointJournalRecord, previous []checkpointJournalRecord, c checkpointContentConfiguration, maxHistory uint64) error {
	v := r.StatusPolicy
	if v == nil {
		if r.Kind == "status_policy" {
			return checkpointFailure(errCheckpointInvalid, "status_payload", nil)
		}
		return nil
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "status_history", nil) }
	resultPhase := checkpointOneOf(v.Phase, "finalized", "published", "overflow")
	returnedPhase := v.Phase == "returned" || resultPhase
	if r.Kind != "status_policy" || r.Owner != "work" || r.Native != nil || r.Callback != nil || r.Coordinator != nil || r.PeerDecision != nil || r.DeliveryEvent != nil || v.Report.Host && v.Report.Supervisor || !checkpointRecordLabel(v.ReportID) || !checkpointRecordLabel(v.Report.Key) || v.Revision != v.Report.Revision+1 || !checkpointRecordLabel(v.FinalID) || !checkpointRecordLabel(v.PublicationID) || v.FinalID == v.PublicationID || r.Terminal != returnedPhase {
		return fail()
	}
	if v.Stage != nil && v.Report.TaskID == "" {
		if !checkpointRecordLabel(v.Stage.NativeIntentID) || !checkpointRecordLabel(v.Report.WorkID) || !checkpointRecordLabel(v.Report.AssignmentID) || !checkpointRecordLabel(v.Report.AgentID) || v.Report.Epoch == 0 || v.Report.Revision == 0 || v.Report.Kind != "completion" || v.Report.Content.Category != "reports" {
			return fail()
		}
		if err := checkpointValidateContent(c, v.Report.Content); err != nil {
			return err
		}
	} else if err := checkpointValidateStateRecord(checkpointStateRecord{Kind: "report", ID: v.ReportID, Version: 1, Report: &v.Report}, c, checkpointReadLimits{}); err != nil {
		return err
	}
	var prior *checkpointStatusPolicyRecord
	var priorReservation string
	count := uint64(0)
	for _, old := range previous {
		if old.ReservationID == r.ReservationID && (old.StatusPolicy == nil || old.StatusPolicy.ReportID != v.ReportID) {
			return fail()
		}
		if p := old.StatusPolicy; p != nil && p.ReportID == v.ReportID {
			prior, priorReservation = p, old.ReservationID
			count++
		}
	}
	if count+1 > maxHistory {
		return fail()
	}
	if r.Mutation != "physical" && !checkpointOneOf(v.Phase, "claimed", "finalized", "published", "overflow") || v.Phase == "invoked" && !v.Invoked || v.Phase == "claimed" && len(r.Changes) != 1 || checkpointOneOf(v.Phase, "invoked", "returned", "published", "overflow") && len(r.Changes) != 0 {
		return fail()
	}
	if (v.Returned != nil) != returnedPhase || (v.Result != nil) != resultPhase || (v.Work != nil) != (v.Result != nil) {
		return fail()
	}
	for _, change := range r.Changes {
		if v.Phase == "finalized" && change.After != nil && change.After.Work != nil && (change.Before == nil || change.Before.Work == nil || v.Result.State == "committed" && v.Result.Status != "" && checkpointOneOf(change.Before.Work.State, "completed", "failed", "cancelled") || (v.Result.State != "committed" || v.Result.Status == "") && !reflect.DeepEqual(change.Before.Work, change.After.Work)) {
			return fail()
		}
		if change.After == nil || !(change.After.Kind == "report" && v.Phase == "claimed" && change.After.ID == v.ReportID || change.After.Kind == "status" && v.Phase == "finalized" && change.After.ID == v.ReportID || change.After.Kind == "work" && checkpointOneOf(v.Phase, "claimed", "finalized") && change.After.ID == v.Report.WorkID) {
			return fail()
		}
	}
	if s := v.Stage; s != nil {
		if !checkpointRecordLabel(s.StageID) || !checkpointRecordLabel(s.OutputID) || s.AssignmentID != v.Report.AssignmentID || s.Epoch != v.Report.Epoch || s.Outcome.TaskID != v.Report.TaskID || s.Value.Category != "reports" {
			return fail()
		}
		if err := checkpointValidateOutcome(s.Outcome, c); err != nil {
			return err
		}
		if err := checkpointValidateContent(c, s.Value); err != nil {
			return err
		}
	}
	if prior == nil {
		if v.Phase != "claimed" || v.Invoked || v.Returned != nil || r.ReservationID == v.FinalID || r.ReservationID == v.PublicationID {
			return fail()
		}
	} else {
		if !reflect.DeepEqual(prior.Report, v.Report) || !reflect.DeepEqual(prior.Stage, v.Stage) || prior.Revision != v.Revision || prior.FinalID != v.FinalID || prior.PublicationID != v.PublicationID || !checkpointOneOf(prior.Phase+"/"+v.Phase, "claimed/invoked", "claimed/returned", "invoked/returned", "returned/finalized", "finalized/published", "finalized/overflow") || v.Invoked != (prior.Invoked || v.Phase == "invoked") {
			return fail()
		}
		if !resultPhase && r.ReservationID != priorReservation {
			return fail()
		}
		if prior.Returned != nil && !reflect.DeepEqual(prior.Returned, v.Returned) || prior.Result != nil && (!reflect.DeepEqual(prior.Result, v.Result) || !reflect.DeepEqual(prior.Work, v.Work)) {
			return fail()
		}
	}
	if x := v.Returned; x != nil {
		if !v.Invoked && (x.Revision != 0 || x.Status != "" || x.Reason.State != "absent" || x.Stage.State != "absent") {
			return fail()
		}
		if !checkpointOneOf(x.Status, "", "invalid", "in_progress", "completed", "failed", "cancelled") || !x.Error.valid() || !x.ContextError.valid() || x.Reason.Category != "work_messages" || x.Stage.Category != "reports" {
			return fail()
		}
		for _, content := range []checkpointContentValue{x.Reason, x.Stage} {
			if err := checkpointValidateContent(c, content); err != nil {
				return err
			}
		}
	}
	if v.Result != nil {
		if v.Result.State == "committed" && (v.Result.Revision != v.Returned.Revision || !reflect.DeepEqual(v.Result.Reason, v.Returned.Reason) || v.Result.Error.Category != "none" || !v.Invoked || v.Returned.Error.Category != "none" || v.Returned.ContextError.Category != "none" || v.Returned.Revision != v.Revision || v.Result.Status != v.Returned.Status || v.Result.StageID != "" && (v.Stage == nil || v.Result.StageID != v.Stage.StageID || v.Result.AssignmentID != v.Stage.AssignmentID || v.Result.OutputID != v.Stage.OutputID || v.Result.Epoch != v.Stage.Epoch)) {
			return fail()
		}
		if v.Result.State == "committed" && v.Returned.Stage.State == "included" {
			var stage PipelineStageDecision
			if json.Unmarshal(v.Returned.Stage.Structured, &stage) != nil || stage != (PipelineStageDecision{StageID: v.Result.StageID, AssignmentID: v.Result.AssignmentID, OutputID: v.Result.OutputID, Epoch: v.Result.Epoch, Accept: v.Result.Accept, State: PipelineDependencyState(v.Result.DependencyState)}) {
				return fail()
			}
		}
		for _, row := range []checkpointStateRecord{{Kind: "status", ID: v.ReportID, Version: 1, Status: v.Result}, {Kind: "work", ID: v.Work.WorkID, Version: 1, Work: v.Work}} {
			if err := checkpointValidateStateRecord(row, c, checkpointReadLimits{}); err != nil {
				return err
			}
		}
		if v.Phase == "finalized" && v.Result.State == "committed" && v.Result.Status != "" && (len(r.Changes) != 1 || r.Changes[0].After.Work == nil || !reflect.DeepEqual(r.Changes[0].After.Work, v.Work)) || !checkpointOneOf(v.Result.State, "committed", "unchanged", "rejected") || r.ReservationID != v.FinalID && v.Phase == "finalized" || r.ReservationID != v.PublicationID && v.Phase != "finalized" || v.Result.WorkID != v.Report.WorkID || v.Result.ReportID != v.ReportID || v.Work.WorkID != v.Report.WorkID || v.Result.State == "committed" && v.Result.Status != "" && (v.Work.State != v.Result.Status || v.Work.OwnerRevision != v.Revision+1) {
			return fail()
		}
	}
	return nil
}

func (o *checkpointStatusObserver) envelopesFit(work checkpointStateRecord) error {
	j := o.h.journal
	c := j.snapshot.Options.Content
	reason := checkpointOmission("work_messages", true, true, false)
	var reasonBytes uint64
	if bounds, on := c.category("work_messages"); on {
		text := ""
		reasonBytes = min(bounds.MaxBytes, uint64(o.h.assigned.options.MaxTextBytes))
		reason = checkpointContentValue{Category: "work_messages", State: "included", Text: &text}
	}
	label := strings.Repeat("\x01", 256)
	stage := checkpointOmission("reports", true, true, false)
	if _, on := c.category("reports"); on {
		text := ""
		raw, _ := json.Marshal(PipelineStageDecision{StageID: label, AssignmentID: label, OutputID: label, Epoch: ^uint64(0), State: PipelineCancelled})
		stage = checkpointContentValue{Category: "reports", State: "included", Text: &text, Structured: raw}
	}
	v := o.row
	v.Incomplete = true
	v.Phase = "returned"
	v.Invoked = true
	v.Returned = &checkpointStatusReturn{^uint64(0), "completed", reason, stage, checkpointSafeError{Category: "external_error"}, checkpointSafeError{Category: "cancelled", Cancellation: "cancelled"}}
	r := checkpointJournalRecord{StatusPolicy: &v, ID: newID(), TransactionID: newID(), ReservationID: "reservation-18446744073709551615", Owner: "work", Kind: "status_policy", Mutation: "physical", Disposition: "observed", Terminal: true, Sequence: ^uint64(0), Before: checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}, Error: checkpointSafeError{Category: "external_error"}}
	r.After = r.Before
	// The final envelope contains the return plus both work images and the
	// accepted result. Its empty reason slots are charged at worst JSON escaping.
	v.Phase = "finalized"
	end := *work.Work
	end.OwnerRevision, end.TerminalRevision = ^uint64(0), ^uint64(0)
	end.State, end.TerminalID, end.Publication = "completed", newID(), "pending"
	end.Error = checkpointSafeError{Category: strings.Repeat("x", 256), Cancellation: "cancelled", Infrastructure: "collaboration_limit"}
	after := work
	after.Work, after.Version = &end, ^uint64(0)
	work.Version = after.Version
	v.Work = &end
	v.Result = &checkpointStatusRecord{WorkID: end.WorkID, ReportID: v.ReportID, State: "committed", Status: "completed", Revision: ^uint64(0), Reason: reason, Error: r.Error, StageID: label, AssignmentID: label, OutputID: label, Epoch: ^uint64(0), DependencyState: "cancelled"}
	r.Changes = []checkpointJournalChange{{Before: &work, After: &after}}
	bounded, err := checkpointCopyData(r, j.snapshot.Options.MaxRecordBytes)
	if err != nil {
		return checkpointFailure(errCheckpointLimit, "status_terminal_bytes", nil)
	}
	raw, err := json.Marshal(bounded)
	if err != nil || uint64(len(raw)) > j.snapshot.Options.MaxRecordBytes || reasonBytes > (j.snapshot.Options.MaxRecordBytes-uint64(len(raw)))/12 {
		return checkpointFailure(errCheckpointLimit, "status_terminal_bytes", nil)
	}
	return nil
}

func checkpointStatusGraph(v *checkpointStatusPolicyRecord, rows []checkpointStateRecord, previous []checkpointJournalRecord) bool {
	if v == nil {
		return true
	}
	work := false
	for _, r := range rows {
		if r.Kind == "work" && r.ID == v.Report.WorkID {
			work = (v.Phase != "claimed" || !checkpointOneOf(r.Work.State, "completed", "failed", "cancelled") && r.Work.OwnerRevision == v.Revision) && (v.Phase != "finalized" || v.Work == nil || reflect.DeepEqual(r.Work, v.Work))
		}
	}
	if !work || v.Phase != "claimed" || v.Report.Host && v.Report.TaskID == "" && v.Stage == nil {
		return work
	}
	if v.Report.Supervisor && !checkpointSupervisorStatus(v, previous) {
		return false
	}
	for _, r := range previous {
		n := r.Native
		if n == nil {
			continue
		}
		owner := checkpointRecipient{n.Physical.Participant, n.Physical.AgentID, n.Physical.AssignmentID, n.Physical.Epoch}
		if n.Supervisor != nil {
			owner = *n.Supervisor
		}
		if v.Report.Host {
			owner.Participant = ""
		}
		if n.Physical.TaskID == v.Report.TaskID && n.Physical.WorkID == v.Report.WorkID && v.Report.Supervisor == (n.Supervisor != nil) && owner == (checkpointRecipient{v.Report.Participant, v.Report.AgentID, v.Report.AssignmentID, v.Report.Epoch}) && (v.Stage == nil || n.IntentID == v.Stage.NativeIntentID && n.InitialAssignment && n.Phase == "waited" && n.Outcome != nil && reflect.DeepEqual(v.Stage.Outcome, *n.Outcome)) && (v.Report.TaskID != "" || n.Phase == "waited" && !n.Physical.Accepted) {
			return true
		}
	}
	return false
}
