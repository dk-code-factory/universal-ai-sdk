package agents

import (
	"encoding/json"
	"reflect"
)

// An attempt-local history plan owns only immutable descriptive bytes. It has no
// core, handles, callbacks, lease/status registry, accounting writer or activation
// operation. A new recovery attempt must stage its own exact source.
type checkpointHistoryPlan struct{ data string }

type checkpointHistoryEvidence struct {
	Identity        checkpointDocumentIdentity
	OriginID        string
	CollaborationID string
	Position        checkpointPosition
	Content         checkpointContentConfiguration
	Records         []checkpointStateRecord
	Observations    []checkpointHistoryObservation
	Work            []checkpointHistoryWork
	Missing         []checkpointHistoryGap
}

// Sequence/ID and exact versioned before/after rows identify original evidence.
// Native and status observations retain outcomes, reports and old attribution;
// none of their publication or accounting fields request another execution.
type checkpointHistoryObservation struct {
	ID           string
	Sequence     uint64
	Changes      []checkpointJournalChange
	Native       *checkpointNativeRecord
	StatusPolicy *checkpointStatusPolicyRecord
}

type checkpointHistoryWork struct {
	Source      checkpointReference
	WorkID      string
	Disposition string // terminal_history or blocked, never runnable/publishable
	Missing     []string
}

// Gaps cite the exact assignment owner row, rather than letting one task's
// report/accounting hide another task's missing evidence in a work aggregate.
type checkpointHistoryGap struct {
	Source      checkpointReference
	WorkID      string
	TaskID      string
	Disposition string
	Kind        string
}

// snapshot returns detached caller-owned data. No mutable owner graph is kept
// behind the plan, and mutating a snapshot cannot change a later read.
func (p checkpointHistoryPlan) snapshot() (checkpointHistoryEvidence, error) {
	var v checkpointHistoryEvidence
	if p.data == "" {
		return v, checkpointFailure(errCheckpointInvalid, "history_plan", nil)
	}
	if err := json.Unmarshal([]byte(p.data), &v); err != nil {
		return checkpointHistoryEvidence{}, checkpointFailure(errCheckpointInvalid, "history_plan", nil)
	}
	return v, nil
}

func checkpointHistoryRow(r checkpointStateRecord) bool {
	return checkpointOneOf(r.Kind, "participant", "work", "assignment", "report", "status", "money") || r.Profile != nil && r.Profile.Kind == "pipeline_output"
}

// Read limits belong to this stage's caller. The strict D1 reader checks shape,
// full causal history and content omissions before any evidence is retained.
// The same byte/record ceilings independently bound the resulting plan, counting
// each retained current row, historical change and native/status observation.
func checkpointStageHistory(raw json.RawMessage, limits checkpointReadLimits) (checkpointHistoryPlan, error) {
	fail := func(err error) (checkpointHistoryPlan, error) { return checkpointHistoryPlan{}, err }
	l, err := limits.normalized()
	if err != nil {
		return fail(err)
	}
	d, err := checkpointDecodeDocument(raw, l)
	if err != nil {
		return fail(err)
	}
	v := checkpointHistoryEvidence{Identity: d.Identity, OriginID: d.OriginID, CollaborationID: d.CollaborationID, Position: d.Position, Content: d.Content}
	var count uint64
	charge := func() bool {
		if count == l.MaxRecords {
			return false
		}
		count++
		return true
	}
	for _, r := range d.Records {
		if checkpointHistoryRow(r) {
			if !charge() {
				return fail(checkpointFailure(errCheckpointLimit, "history_records", nil))
			}
			v.Records = append(v.Records, r)
		}
	}
	// These indexes exist only during pure validation, never as a live registry.
	reports, outcomes, money, missingTask, knownTask := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	tasks := map[string]uint8{} // report=1, native outcome=2, accounting=4
	for _, record := range d.Journal.Records {
		o := checkpointHistoryObservation{ID: record.ID, Sequence: record.Sequence, Native: record.Native, StatusPolicy: record.StatusPolicy}
		for _, c := range record.Changes {
			if !checkpointHistoryRow(*c.After) {
				continue
			}
			if c.Before != nil && !checkpointHistoryIdentity(*c.Before, *c.After) && !(record.Recovery != nil && c.Before.Work != nil && c.After.Work != nil && checkpointRecoveryWorkBounds(*c.Before.Work, *c.After.Work)) {
				return fail(checkpointFailure(errCheckpointConflict, "history_owner_identity", nil))
			}
			if !charge() {
				return fail(checkpointFailure(errCheckpointLimit, "history_records", nil))
			}
			o.Changes = append(o.Changes, c)
			if r := c.After.Report; r != nil {
				reports[r.WorkID] = true
				tasks[r.TaskID] |= 1
			}
			if r := c.After.Money; r != nil {
				money[r.WorkID] = true
				tasks[r.TaskID] |= 4
			}
		}
		if n := o.Native; n != nil {
			if !charge() {
				return fail(checkpointFailure(errCheckpointLimit, "history_records", nil))
			}
			outcomes[n.Physical.WorkID] = outcomes[n.Physical.WorkID] || n.Outcome != nil
			money[n.Physical.WorkID] = money[n.Physical.WorkID] || n.Money != nil
			knownTask[n.Physical.WorkID] = knownTask[n.Physical.WorkID] || n.Physical.TaskID != ""
			if n.Outcome != nil {
				tasks[n.Outcome.TaskID] |= 2
			}
			if n.Money != nil {
				tasks[n.Money.TaskID] |= 4
			}
		}
		if s := o.StatusPolicy; s != nil {
			if !charge() {
				return fail(checkpointFailure(errCheckpointLimit, "history_records", nil))
			}
			reports[s.Report.WorkID] = true
			tasks[s.Report.TaskID] |= 1
		}
		if len(o.Changes) > 0 || o.Native != nil || o.StatusPolicy != nil {
			v.Observations = append(v.Observations, o)
		}
	}
	for _, r := range v.Records {
		if a := r.Assignment; a != nil {
			missingTask[a.WorkID] = missingTask[a.WorkID] || a.TaskID == ""
			knownTask[a.WorkID] = knownTask[a.WorkID] || a.TaskID != ""
		}
	}
	dispositions := map[string]string{}
	for _, r := range v.Records {
		if w := r.Work; w != nil {
			disposition := "blocked"
			if checkpointOneOf(w.State, "completed", "failed", "cancelled") {
				disposition = "terminal_history"
			}
			x := checkpointHistoryWork{Source: checkpointReference{r.Kind, r.ID, r.Version}, WorkID: w.WorkID, Disposition: disposition}
			for _, gap := range []struct {
				present bool
				name    string
			}{{reports[w.WorkID], "report_not_recorded"}, {outcomes[w.WorkID], "outcome_not_recorded"}, {money[w.WorkID], "accounting_not_recorded"}, {knownTask[w.WorkID] && !missingTask[w.WorkID], "original_task_id_not_recorded"}} {
				if !gap.present {
					x.Missing = append(x.Missing, gap.name)
				}
			}
			v.Work = append(v.Work, x)
			dispositions[w.WorkID] = disposition
		}
	}
	for _, r := range v.Records {
		if a := r.Assignment; a != nil {
			disposition := dispositions[a.WorkID]
			for i, kind := range []string{"report_not_recorded", "outcome_not_recorded", "accounting_not_recorded", "original_task_id_not_recorded"} {
				if a.TaskID == "" || i < 3 && tasks[a.TaskID]&(1<<i) == 0 {
					v.Missing = append(v.Missing, checkpointHistoryGap{checkpointReference{r.Kind, r.ID, r.Version}, a.WorkID, a.TaskID, disposition, kind})
				}
			}
		}
	}
	// Selected data is a subset of the already reader-bounded source. Marshal
	// once, then enforce the plan's independent byte ceiling before retaining it.
	data, err := json.Marshal(v)
	if err != nil || int64(len(data)) > l.MaxBytes {
		return fail(checkpointFailure(errCheckpointLimit, "history_bytes", nil))
	}
	return checkpointHistoryPlan{data: string(data)}, nil
}

// Mutable progress never changes original logical identity. Terminal semantic
// compatibility, report/result immutability and known native task attribution
// are additionally enforced by the D1 journal validators.
func checkpointHistoryIdentity(a, b checkpointStateRecord) bool {
	if x, y := a.Work, b.Work; x != nil && y != nil {
		p, q := *x, *y
		if q.OwnerRevision < p.OwnerRevision {
			return false
		}
		p.OwnerRevision, q.OwnerRevision, p.ActivationSequence, q.ActivationSequence = 0, 0, 0, 0
		p.State, q.State, p.Publication, q.Publication = "", "", "", ""
		p.CancellationRequested, q.CancellationRequested, p.Settled, q.Settled = false, false, false, false
		p.TerminalID, q.TerminalID, p.TerminalRevision, q.TerminalRevision = "", "", 0, 0
		p.Error, q.Error = checkpointSafeError{}, checkpointSafeError{}
		return reflect.DeepEqual(p, q)
	}
	if x, y := a.Assignment, b.Assignment; x != nil && y != nil {
		return x.WorkID == y.WorkID && x.AssignmentID == y.AssignmentID && x.Epoch == y.Epoch && x.Participant == y.Participant && x.AgentID == y.AgentID && x.PipelineStageID == y.PipelineStageID && (x.TaskID == "" || x.TaskID == y.TaskID)
	}
	if x, y := a.Participant, b.Participant; x != nil && y != nil {
		return x.Participant == y.Participant && x.AgentID == y.AgentID && x.SourceAgentID == y.SourceAgentID && x.RootAgentID == y.RootAgentID && x.Depth == y.Depth
	}
	if x, y := a.Money, b.Money; x != nil && y != nil {
		return x.WorkID == y.WorkID && x.AssignmentID == y.AssignmentID && x.Participant == y.Participant && x.AgentID == y.AgentID && x.TaskID == y.TaskID && x.RunID == y.RunID && x.Agent == y.Agent && x.Epoch == y.Epoch && x.Provider == y.Provider && x.Billing == y.Billing
	}
	return true
}
