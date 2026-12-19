package agents

import (
	"cmp"
	"slices"
)

// Replacement appends a new DTO generation but retains the original W1 slot.
// Recover current slot order and retirement order from actual causal history.
func (h *Collaboration) checkpointRecoveryAssignmentOrder(records []checkpointJournalRecord) {
	type key struct {
		work, assignment string
		epoch            uint64
	}
	current, retired := map[key]int{}, map[key]int{}
	ordinal := 0
	for _, record := range records {
		for _, change := range record.Changes {
			if v := change.After.Assignment; v != nil {
				ordinal++
				k := key{work: v.WorkID, assignment: v.AssignmentID}
				if current[k] == 0 {
					current[k] = ordinal
				}
				k.epoch = v.Epoch
				if v.Retired && retired[k] == 0 {
					retired[k] = ordinal
				}
			}
		}
	}
	for _, w := range h.work {
		order := func(a *assignedAssignment, history bool) int {
			k := key{work: w.row.WorkID, assignment: a.row.AssignmentID}
			if history {
				k.epoch = a.row.Epoch
				return retired[k]
			}
			return current[k]
		}
		if w.assigned != nil {
			slices.SortStableFunc(w.assigned.assignments, func(a, b *assignedAssignment) int { return cmp.Compare(order(a, false), order(b, false)) })
			slices.SortStableFunc(w.assigned.retired, func(a, b *assignedAssignment) int { return cmp.Compare(order(a, true), order(b, true)) })
		} else {
			slices.SortStableFunc(w.legacyRetired, func(a, b *assignedAssignment) int { return cmp.Compare(order(a, true), order(b, true)) })
		}
	}
}

// A restored diagnostic contains only its original closed classification. It
// cannot regain a caller's error implementation or any executable authority.
type checkpointHistoricalError struct{ value checkpointSafeError }

func (e checkpointHistoricalError) Error() string { return e.value.Category }
func checkpointRecoveryError(v checkpointSafeError) error {
	if v.Category == "none" {
		return nil
	}
	return checkpointHistoricalError{v}
}

func checkpointRecoveryMoney(records []checkpointJournalRecord) map[string]*checkpointMoneyRecord {
	money := map[string]*checkpointMoneyRecord{}
	for _, record := range records {
		if native := record.Native; native != nil && native.Money != nil {
			money[native.IntentID] = native.Money
		}
	}
	return money
}

func checkpointRecoveryLegacyTasks(records []checkpointHistoryObservation) map[checkpointTaskBinding]string {
	tasks := map[checkpointTaskBinding]string{}
	for _, record := range records {
		v := record.Native
		if v == nil || !v.Physical.Accepted || v.Physical.TaskID == "" || v.DeliveryID != "" || v.Supervisor != nil || v.Liveness != nil {
			continue
		}
		key := checkpointNativeBinding(v.Physical)
		if prior, found := tasks[key]; !found {
			tasks[key] = v.Physical.TaskID
		} else if prior != v.Physical.TaskID {
			tasks[key] = "" // Multiple candidates cannot identify a primary task.
		}
	}
	return tasks
}

func checkpointRecoveryOutcome(v *checkpointOutcomeRecord, money *checkpointMoneyRecord, correlation Correlation) *Outcome {
	// Nil keeps omitted output distinct from a genuine empty answer. The exact
	// omission and independent accounting remain in Recovery.Source and W3 facts.
	if v == nil || !checkpointOneOf(v.Content.State, "included", "absent") {
		return nil
	}
	o := &Outcome{Result: Result{Correlation: correlation, AgentID: v.AgentID, TaskID: v.TaskID, Text: checkpointRecoveryText(v.Content), Structured: append([]byte(nil), v.Content.Structured...)}, Err: checkpointRecoveryError(v.Error)}
	o.Result.Cost.TaskID, o.Result.Cost.RunID = v.AccountingTaskID, v.AccountingRunID
	if money != nil {
		m := money
		o.Result.Agent, o.Result.Provider = m.Agent, Provider(m.Provider)
		o.Result.Cost = Spending{Correlation: Correlation{CollaborationID: correlation.CollaborationID, WorkID: m.WorkID, Participant: m.Participant}, AgentID: m.AgentID, TaskID: m.TaskID, RunID: m.RunID, Agent: m.Agent, Provider: Provider(m.Provider), Billing: BillingMode(m.Billing), Status: m.Status, EstimatedUSD: m.EstimatedUSD, KnownEstimatedUSD: m.KnownEstimatedUSD, ReportedUSD: m.ReportedUSD, ChargedUSD: m.ChargedUSD}
		if m.StartedAt.Present {
			o.Result.Cost.StartedAt = checkpointStampTime(m.StartedAt)
		}
		if m.FinishedAt.Present {
			o.Result.Cost.FinishedAt = checkpointStampTime(m.FinishedAt)
		}
		for _, u := range m.Models {
			o.Result.Cost.Models = append(o.Result.Cost.Models, ModelUsage{u.Model, u.Input, u.CacheRead, u.CacheWrite, u.Output, u.WebSearchRequests})
		}
	}
	return o
}

func (h *Collaboration) checkpointRecoveryHistory(history checkpointHistoryEvidence) {
	legacyTasks := checkpointRecoveryLegacyTasks(history.Observations)
	money := map[string]*checkpointMoneyRecord{}
	for _, observation := range history.Observations {
		if native := observation.Native; native != nil && native.Money != nil {
			money[native.IntentID] = native.Money
		}
	}
	latestStatus := map[string]*checkpointStatusPolicyRecord{}
	var reportOrder []string
	legacyInitial := map[string]string{}
	for _, observation := range history.Observations {
		if v := observation.StatusPolicy; v != nil {
			if latestStatus[v.ReportID] == nil {
				reportOrder = append(reportOrder, v.ReportID)
			}
			latestStatus[v.ReportID] = v
		}
		v := observation.Native
		if v == nil {
			continue
		}
		w := h.byID[v.Physical.WorkID]
		if w == nil {
			continue
		}
		// Legacy cores without W3 had no assignment row. Their first non-route,
		// non-supervisor, non-ping intent is the original admitted native work.
		legacy := w.assigned == nil && w.legacyOwner == nil && v.Physical.AssignmentID == "" && v.DeliveryID == "" && v.Supervisor == nil && v.Liveness == nil
		if legacy && legacyInitial[w.row.WorkID] == "" {
			legacyInitial[w.row.WorkID] = v.IntentID
			w.row.AgentID, w.row.Participant = v.Physical.AgentID, v.Physical.Participant
		}
		a := checkpointRecoveryAssignment(w, v.Physical.AssignmentID, v.Physical.Epoch)
		// Legacy descriptors may precede acceptance. Restore only unambiguous
		// exact-slot evidence; competing task identities remain in Source.
		if w.assigned == nil && a != nil && a.row.TaskID == "" {
			a.row.TaskID = legacyTasks[checkpointTaskBinding{w.row.WorkID, checkpointRecipient{a.row.Participant, a.row.AgentID, a.row.AssignmentID, a.row.Epoch}}]
		}
		if v.Outcome == nil {
			continue
		}
		o := checkpointRecoveryOutcome(v.Outcome, money[v.IntentID], Correlation{CollaborationID: h.id, WorkID: w.row.WorkID, Participant: v.Physical.Participant})
		if !legacy && (a == nil || a.row.TaskID != v.Outcome.TaskID) || legacy && legacyInitial[w.row.WorkID] != v.IntentID {
			continue
		}
		if a != nil {
			a.row.Outcome = o
		}
		if w.assigned == nil && a == w.legacyOwner && checkpointOneOf(w.row.State, "completed", "failed", "cancelled") && o != nil {
			w.row.Outcome = &WorkOutcome{Correlation: o.Result.Correlation, AgentID: o.Result.AgentID, State: w.row.State, Outcome: *o}
			w.row.AgentID, w.row.Participant = o.Result.AgentID, o.Result.Participant
		}
	}
	records := append([]checkpointStateRecord(nil), history.Records...)
	reports := map[string]bool{}
	for _, row := range records {
		if row.Report != nil {
			reports[row.ID] = true
		}
	}
	for _, id := range reportOrder {
		if !reports[id] {
			records = append(records, checkpointStateRecord{Kind: "report", ID: id, Report: &latestStatus[id].Report})
		}
	}
	for _, row := range records {
		v := row.Report
		if v == nil {
			continue
		}
		w := h.byID[v.WorkID]
		if w == nil || w.assigned == nil {
			continue
		}
		report := WorkReport{ID: row.ID, Proposal: WorkStatusProposal{WorkID: v.WorkID, Key: v.Key, Kind: v.Kind, Content: checkpointRecoveryText(v.Content), Revision: v.Revision}, AssignmentID: v.AssignmentID, AgentID: v.AgentID, TaskID: v.TaskID, Epoch: v.Epoch, Host: v.Host, Supervisor: v.Supervisor}
		if !v.Host {
			report.Correlation = Correlation{CollaborationID: h.id, WorkID: v.WorkID, Participant: v.Participant}
		}
		r := &workReportRecord{report: report}
		if original := latestStatus[row.ID]; original != nil {
			r.checkpoint = &checkpointStatusObserver{content: history.Content, h: h, row: *original}
			if s := original.Result; s != nil {
				r.result = WorkStatusResult{WorkID: s.WorkID, ReportID: s.ReportID, State: s.State, Decision: WorkStatusDecision{Revision: s.Revision, Status: WorkStatus(s.Status), Reason: checkpointRecoveryText(s.Reason)}, Err: checkpointRecoveryError(s.Error)}
				w.assigned.row.Results = append(w.assigned.row.Results, r.result)
			}
		}
		source := report.AssignmentID
		if report.Host {
			source = "host"
		}
		w.assigned.reports[workReportKey(source, report.Epoch, report.Proposal.Key)] = r
		if checkpointOneOf(v.Content.State, "included", "absent") {
			w.assigned.row.Reports = append(w.assigned.row.Reports, report)
		}
	}
}
