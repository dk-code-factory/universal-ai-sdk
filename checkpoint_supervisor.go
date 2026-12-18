package agents

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
)

func checkpointSupervisorConfiguration(c checkpointOwnerConfiguration, o SupervisorOptions) checkpointOwnerConfiguration {
	c.Capacities = append([]checkpointOwnerCapacity(nil), c.Capacities...)
	c.Timeouts = append([]checkpointOwnerTimeout(nil), c.Timeouts...)
	for i, kind := range []string{"pending", "requests", "turns", "root_turns", "repairs", "prompt_bytes", "response_bytes", "results"} {
		value := []int{o.MaxPending, o.MaxRequests, o.MaxTurns, o.MaxTurnsPerRoot, o.MaxRepairs, o.MaxPromptBytes, o.MaxResponseBytes, o.ResultCapacity}[i]
		found := false
		for j := range c.Capacities {
			if c.Capacities[j].Kind == "supervisor."+kind {
				c.Capacities[j].Value, found = uint64(value), true
			}
		}
		if !found {
			c.Capacities = append(c.Capacities, checkpointOwnerCapacity{"supervisor." + kind, uint64(value)})
		}
	}
	found := false
	for i := range c.Timeouts {
		if c.Timeouts[i].Kind == "supervisor.turn" {
			c.Timeouts[i].Nanoseconds, found = int64(o.TurnTimeout), true
		}
	}
	if !found {
		c.Timeouts = append(c.Timeouts, checkpointOwnerTimeout{"supervisor.turn", int64(o.TurnTimeout)})
	}
	sort.Slice(c.Capacities, func(i, j int) bool { return c.Capacities[i].Kind < c.Capacities[j].Kind })
	sort.Slice(c.Timeouts, func(i, j int) bool { return c.Timeouts[i].Kind < c.Timeouts[j].Kind })
	return c
}

// Membership and its actual supervisor bounds share the same attachment cut.
func (h *Collaboration) checkpointSupervisorConfigurationLocked(o SupervisorOptions) ([]checkpointStateRecord, error) {
	if h.journal == nil {
		return nil, nil
	}
	h.journal.mu.Lock()
	defer h.journal.mu.Unlock()
	for _, row := range h.journal.rows {
		if row.Policy != nil && row.ID == "owner-configuration" && row.Policy.Configuration != nil {
			p := *row.Policy
			c := checkpointSupervisorConfiguration(*p.Configuration, o)
			p.Configuration, row.Policy = &c, &p
			return []checkpointStateRecord{row}, nil
		}
	}
	return nil, checkpointFailure(errCheckpointInvalid, "supervisor_configuration", nil)
}

// Supervisor observations describe the original adapter. Native work, C3 host
// validation and W1 status callbacks retain their own physical/accounting owners.
type checkpointSupervisorRecord struct {
	Incomplete     bool                `json:"incomplete,omitempty"`
	RequestID      string              `json:"requestId"`
	RootID         string              `json:"rootId"`
	WorkID         string              `json:"workId"`
	RoleID         string              `json:"roleId"`
	Participant    string              `json:"participant"`
	AgentID        string              `json:"agentId"`
	Epoch          uint64              `json:"epoch"`
	MaxAttempts    uint64              `json:"maxAttempts"`
	Deadline       checkpointTimestamp `json:"deadline"`
	Phase          string              `json:"phase"`
	State          string              `json:"state"`
	Attempt        uint64              `json:"attempt"`
	NativeIntentID string              `json:"nativeIntentId"`
	DecisionID     string              `json:"decisionId"`
	DecisionKind   string              `json:"decisionKind"`
	Applied        bool                `json:"applied"`
	SchedulingDone bool                `json:"schedulingDone"`
	StatusPending  bool                `json:"statusPending"`
	StatusReportID string              `json:"statusReportId"`
	StatusState    string              `json:"statusState"`
	StatusRevision uint64              `json:"statusRevision"`
	Error          checkpointSafeError `json:"error"`
}
type checkpointSupervisorObserver struct {
	incomplete  bool
	h           *Collaboration
	reservation string
	row         checkpointSupervisorRecord
	nativeID    string
}

func (o *checkpointSupervisorObserver) append(v checkpointSupervisorRecord) error {
	err := o.h.checkpointRowsLocked(o.reservation, checkpointJournalRecord{Owner: "supervisor", Kind: "supervisor", Mutation: "audit", Disposition: "observed", Terminal: v.SchedulingDone && !v.StatusPending, Supervisor: &v, Error: v.Error}, v.Phase == "admitted")
	if err == nil {
		o.row = v
	}
	return err
}
func (h *Collaboration) checkpointSupervisorAdmitLocked(s *collaborationSupervisor, r *supervisorRequest) error {
	if h.journal == nil {
		return nil
	}
	j := h.journal
	n := uint64(s.options.MaxRepairs) + 1
	if j.snapshot.Options.MaxRecordHistory < 8 || n > (j.snapshot.Options.MaxRecordHistory-5)/3 {
		return checkpointFailure(errCheckpointLimit, "supervisor_history", nil)
	}
	stamp, err := checkpointTime(r.deadline)
	if err != nil {
		return err
	}
	v := checkpointSupervisorRecord{RequestID: r.record.RequestID, RootID: r.record.RootID, WorkID: r.record.WorkID, RoleID: s.roleID, Participant: s.alias, AgentID: s.lease.agent.c.id, Epoch: s.lease.revision, MaxAttempts: n, Deadline: stamp, Phase: "admitted", State: "pending", Error: checkpointSafeError{Category: "none"}}
	probe := v
	probe.Incomplete = true
	probe.Phase, probe.State, probe.SchedulingDone = "status_final", "cancelled", true
	probe.Attempt, probe.StatusRevision = ^uint64(0), ^uint64(0)
	probe.NativeIntentID, probe.StatusReportID = newID(), newID()
	// U+0001 requires six JSON bytes in the terminal record.
	probe.DecisionID, probe.DecisionKind = strings.Repeat("\x01", 256), "request_repair"
	probe.StatusState = "committed"
	probe.Error = checkpointSafeError{Category: strings.Repeat("x", 256), Cancellation: "cancelled", Infrastructure: "collaboration_limit"}
	p := checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
	record := checkpointJournalRecord{ID: newID(), TransactionID: newID(), ReservationID: "reservation-18446744073709551615", Sequence: ^uint64(0), Before: p, After: p, Owner: "supervisor", Kind: "supervisor", Mutation: "audit", Disposition: "observed", Terminal: true, Supervisor: &probe, Error: probe.Error}
	if _, err := checkpointCopyData(record, j.snapshot.Options.MaxRecordBytes); err != nil {
		return err
	}
	raw, err := json.Marshal(record)
	if err != nil || uint64(len(raw)) > j.snapshot.Options.MaxRecordBytes {
		return checkpointFailure(errCheckpointLimit, "supervisor_terminal_bytes", nil)
	}
	id, err := h.checkpointReserve("supervisor", 3*n+4, 1, 1)
	if err != nil {
		return err
	}
	o := &checkpointSupervisorObserver{h: h, reservation: id}
	if reflect.DeepEqual(v, o.row) {
		return nil
	}
	if err := o.append(v); err != nil {
		_ = j.cancel(id)
		return err
	}
	r.checkpoint = o
	return nil
}
func (h *Collaboration) checkpointSupervisorLocked(r *supervisorRequest, phase string, cause error) error {
	o := r.checkpoint
	if o == nil {
		return nil
	}
	v := o.row
	v.Phase, v.State, v.SchedulingDone = phase, r.record.State, r.finished
	v.StatusPending = r.record.Status != nil && r.record.Status.State == "pending" && r.record.StatusResult == nil
	if phase == "turn" {
		v.Attempt, v.NativeIntentID = uint64(r.request.Repair), ""
	} else if phase == "returned" || o.row.Phase == "turn" {
		v.NativeIntentID = o.nativeID
	}
	v.Error = checkpointClassifyError(cause)
	if !o.incomplete && r.record.Response != nil {
		v.DecisionID, v.DecisionKind = r.decisionID, r.record.Response.Decision.Kind
	}
	if r.record.Decision != nil {
		v.Applied = r.record.Decision.Applied
	}
	status := r.record.Status
	if r.record.StatusResult != nil {
		status = r.record.StatusResult
	}
	if status != nil {
		v.StatusReportID, v.StatusState, v.StatusRevision = status.ReportID, status.State, status.Decision.Revision
	}
	v.Incomplete = o.incomplete
	if o.incomplete && !(v.SchedulingDone && !v.StatusPending) {
		o.row = v
		return nil
	}
	if reflect.DeepEqual(v, o.row) {
		return nil
	}
	if err := o.append(v); err != nil {
		// Rejected values must not poison the protected terminal observation.
		o.incomplete = true
		h.checkpointFailLocked(err)
		return err
	}
	return nil
}

func checkpointSupervisorPrevious(records []checkpointJournalRecord, id string) *checkpointSupervisorRecord {
	for i := len(records) - 1; i >= 0; i-- {
		if v := records[i].Supervisor; v != nil && v.RequestID == id {
			return v
		}
	}
	return nil
}
func checkpointSupervisorNative(v *checkpointNativeRecord, records []checkpointJournalRecord) bool {
	if v == nil {
		return true
	}
	if v.SupervisorRequestID == "" {
		return v.SupervisorAttempt == 0
	}
	s := checkpointSupervisorPrevious(records, v.SupervisorRequestID)
	p := v.Physical
	role := v.Supervisor
	if s == nil || role == nil || role.AssignmentID != s.RoleID || role.Epoch != s.Epoch || s.SchedulingDone || s.Attempt != v.SupervisorAttempt || s.WorkID != p.WorkID || s.Participant != p.Participant || s.AgentID != p.AgentID || p.AssignmentID != "" || p.Epoch != 0 || v.InitialAssignment || v.DeliveryID != "" {
		return false
	}
	for _, r := range records {
		if n := r.Native; n != nil && n.SupervisorRequestID == v.SupervisorRequestID && n.SupervisorAttempt == v.SupervisorAttempt && n.IntentID != v.IntentID {
			return false
		}
	}
	return s.Phase == "turn"
}
func checkpointSupervisorStatus(v *checkpointStatusPolicyRecord, records []checkpointJournalRecord) bool {
	for _, r := range records {
		n := r.Native
		if n == nil || n.Phase != "waited" || n.SupervisorRequestID == "" || n.Physical.TaskID != v.Report.TaskID {
			continue
		}
		s := checkpointSupervisorPrevious(records, n.SupervisorRequestID)
		if s != nil && s.RoleID == v.Report.AssignmentID && s.Epoch == v.Report.Epoch && s.AgentID == v.Report.AgentID && s.Participant == v.Report.Participant && s.WorkID == v.Report.WorkID {
			return true
		}
	}
	return false
}
func checkpointValidateSupervisor(r checkpointJournalRecord, records []checkpointJournalRecord, maxHistory uint64) error {
	v := r.Supervisor
	if v == nil {
		if r.Kind == "supervisor" {
			return checkpointFailure(errCheckpointInvalid, "supervisor_payload", nil)
		}
		return nil
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "supervisor_history", nil) }
	if r.Kind != "supervisor" || r.Owner != "supervisor" || r.Mutation != "audit" || r.Disposition != "observed" || len(r.Changes)+len(r.References) != 0 || r.RequestID+r.RootID+r.ParentID != "" || r.Attempt != 0 || r.Native != nil || r.Callback != nil || r.Coordinator != nil || r.StatusPolicy != nil || r.PeerDecision != nil || r.DeliveryEvent != nil || r.Terminal != (v.SchedulingDone && !v.StatusPending) || r.Error != v.Error || !v.Error.valid() || !v.Deadline.Present || !v.Deadline.valid() || v.Epoch == 0 || v.MaxAttempts == 0 || v.Attempt >= v.MaxAttempts || !checkpointRecordStrings(reflect.ValueOf(*v)) {
		return fail()
	}
	for _, id := range []string{v.RequestID, v.RootID, v.WorkID, v.RoleID, v.Participant, v.AgentID} {
		if !checkpointRecordLabel(id) {
			return fail()
		}
	}
	if !checkpointOptionalLabel(v.NativeIntentID) || !checkpointOptionalLabel(v.DecisionID) || !checkpointOptionalLabel(v.StatusReportID) || !checkpointOneOf(v.State, "pending", "queued", "submitted", "decided", "failed", "cancelled") || !checkpointOneOf(v.StatusState, "", "pending", "committed", "unchanged", "rejected") {
		return fail()
	}
	if v.Incomplete && !r.Terminal || v.StatusPending != (v.StatusReportID != "" && v.StatusState == "pending") || v.SchedulingDone && !checkpointOneOf(v.State, "decided", "failed", "cancelled") || v.Applied && checkpointOneOf(v.Phase, "admitted", "turn", "returned", "repair", "proposal") {
		return fail()
	}
	prior := checkpointSupervisorPrevious(records, v.RequestID)
	count := uint64(1)
	admitted := false
	for _, old := range records {
		if s := old.Supervisor; s != nil && s.RequestID == v.RequestID {
			count++
			if old.ReservationID != r.ReservationID {
				return fail()
			}
		} else if old.ReservationID == r.ReservationID {
			return fail()
		}
		if c := old.Coordinator; c != nil && c.Phase == "admitted" && c.Request.ID == v.RequestID && c.Request.WorkID == v.WorkID && c.Request.RootID == v.RootID {
			admitted = true
		}
	}
	if !admitted || count > maxHistory || !r.Terminal && count >= maxHistory {
		return fail()
	}
	if prior == nil {
		if v.Phase != "admitted" || v.State != "pending" || v.Attempt != 0 || v.NativeIntentID+v.DecisionID+v.DecisionKind+v.StatusReportID+v.StatusState != "" || v.Applied || v.SchedulingDone || v.StatusPending || v.StatusRevision != 0 || v.Error.Category != "none" {
			return fail()
		}
		return nil
	}
	if v.Incomplete && (!r.Terminal || !checkpointOneOf(v.Phase, "finished", "status_final")) {
		return fail()
	}
	a, b := *prior, *v
	a.Incomplete, b.Incomplete = false, false
	a.Phase, b.Phase, a.State, b.State = "", "", "", ""
	a.Attempt, b.Attempt, a.StatusRevision, b.StatusRevision = 0, 0, 0, 0
	a.NativeIntentID, b.NativeIntentID, a.DecisionID, b.DecisionID, a.DecisionKind, b.DecisionKind = "", "", "", "", "", ""
	a.StatusReportID, b.StatusReportID, a.StatusState, b.StatusState = "", "", "", ""
	a.Applied, b.Applied, a.SchedulingDone, b.SchedulingDone, a.StatusPending, b.StatusPending = false, false, false, false, false, false
	a.Error, b.Error = checkpointSafeError{}, checkpointSafeError{}
	if !reflect.DeepEqual(a, b) || prior.SchedulingDone && !prior.StatusPending || prior.SchedulingDone && !v.SchedulingDone || prior.Applied && !v.Applied || !v.Incomplete && v.Phase != "decision" && v.Applied != prior.Applied || prior.StatusReportID != "" && prior.StatusReportID != v.StatusReportID || prior.DecisionID != "" && (prior.DecisionID != v.DecisionID || prior.DecisionKind != v.DecisionKind) {
		return fail()
	}
	allowed := map[string]string{"admitted": "turn finished", "turn": "returned", "returned": "repair proposal finished", "repair": "turn finished", "proposal": "decision finished", "decision": "status finished", "status": "status_final finished", "status_final": "finished", "finished": "status_final"}
	if !v.Incomplete && (!checkpointOneOf(v.Phase, strings.Fields(allowed[prior.Phase])...) || (v.Phase == "finished") != (!prior.SchedulingDone && v.SchedulingDone) || v.Phase != "turn" && v.Attempt != prior.Attempt || v.Phase == "turn" && (prior.Phase == "admitted" && v.Attempt != 0 || prior.Phase == "repair" && v.Attempt != prior.Attempt+1)) {
		return fail()
	}
	if v.Phase == "proposal" && (!checkpointRecordLabel(v.DecisionID) || !checkpointOneOf(v.DecisionKind, "accept", "redirect", "update", "revise", "request_repair", "reject", "stop")) || v.Applied && v.DecisionID == "" {
		return fail()
	}
	// The original C3 result marks a decision applied exactly when its error is
	// nil. Later status and terminal observations have independent error causes.
	if v.Phase == "decision" && (v.Applied != (v.Error.Category == "none") || v.State != "submitted") {
		return fail()
	}
	if v.Phase == "returned" || v.Incomplete {
		// A genuinely unaccepted turn can have no native observer. Once one
		// exists, only its original physical wait can certify this return.
		found := v.NativeIntentID == ""
		for _, old := range records {
			if n := old.Native; n != nil && n.SupervisorRequestID == v.RequestID && n.SupervisorAttempt == v.Attempt {
				found = n.IntentID == v.NativeIntentID && n.Phase == "waited"
			}
		}
		if !found {
			return fail()
		}
	} else if v.Phase == "turn" && v.NativeIntentID != "" || v.Phase != "turn" && v.NativeIntentID != prior.NativeIntentID {
		return fail()
	}
	if v.Phase == "status_final" && (v.StatusPending || v.StatusReportID == "" || v.StatusState == "pending" || v.StatusState == "") {
		return fail()
	}
	if v.StatusReportID != "" {
		found := false
		for _, old := range records {
			if s := old.StatusPolicy; s != nil && s.ReportID == v.StatusReportID && s.Report.Supervisor && s.Report.AssignmentID == v.RoleID && s.Report.AgentID == v.AgentID && s.Report.Epoch == v.Epoch && s.Report.WorkID == v.WorkID && s.Report.Participant == v.Participant && (v.StatusState == "pending" || s.Result != nil && s.Result.State == v.StatusState && s.Result.Revision == v.StatusRevision) {
				found = true
			}
		}
		if !found {
			return fail()
		}
	}
	return nil
}

func checkpointSupervisorGraph(v *checkpointSupervisorRecord, x *checkpointIdentityIndex) bool {
	if v == nil || v.Phase != "admitted" {
		return true
	}
	p, ok := x.participants[[2]string{v.Participant, v.AgentID}]
	return ok && p.Current && p.Role == "supervisor" && p.LeaseRevision == v.Epoch && x.work(v.WorkID)
}
