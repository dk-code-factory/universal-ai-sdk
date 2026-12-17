package agents

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
)

// These independent streams belong to the original replacement owner. Closing
// the request never certifies that a held host factory or validator returned.
// Catalogs, capabilities, preparation digests and Agent handles are absent.
type checkpointReplacementObservation struct {
	Commit             *checkpointReplacementCommit `json:"commit,omitempty"`
	Request            checkpointReplacementRecord  `json:"request"`
	SourceLease        uint64                       `json:"sourceLease"`
	Phase              string                       `json:"phase"`
	Invoked            bool                         `json:"invoked"`
	DecisionID         string                       `json:"decisionId"`
	CandidateAgentID   string                       `json:"candidateAgentId"`
	ValidationRevision checkpointOwnerRevision      `json:"validationRevision"`
	Result             *checkpointReplacementRecord `json:"result,omitempty"`
	Error              checkpointSafeError          `json:"error"`
}
type checkpointReplacementObserver struct {
	h                 *Collaboration
	reservation, kind string
	row               checkpointReplacementObservation
	terminal          bool
}
type checkpointReplacementOwner struct {
	request, factory, validator *checkpointReplacementObserver
	approved                    *checkpointReplacementRecord
}

func replacementObservationKind(phase string) string {
	switch phase {
	case "admitted", "outcome":
		return "replacement_request"
	case "factory", "factory_returned":
		return "replacement_factory"
	default:
		return "replacement_validator"
	}
}
func replacementObservationTerminal(phase string) bool {
	return checkpointOneOf(phase, "outcome", "factory_returned", "validator_returned")
}
func (o *checkpointReplacementObserver) record(v checkpointReplacementObservation) checkpointJournalRecord {
	mutation := "physical"
	if o.kind == "replacement_request" {
		mutation = "audit"
	}
	return checkpointJournalRecord{Owner: "replacement", Kind: o.kind, Mutation: mutation, Disposition: "observed", Terminal: replacementObservationTerminal(v.Phase), ReplacementPreparation: &v, Error: v.Error}
}
func (o *checkpointReplacementObserver) fits(v checkpointReplacementObservation) error {
	r := o.record(v)
	r.ID, r.TransactionID, r.ReservationID = newID(), newID(), "reservation-18446744073709551615"
	r.Before = checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
	r.After, r.Sequence = r.Before, ^uint64(0)
	raw, err := json.Marshal(r)
	if err != nil || uint64(len(raw)) > o.h.journal.snapshot.Options.MaxRecordBytes {
		return checkpointFailure(errCheckpointLimit, "replacement_terminal_bytes", nil)
	}
	return nil
}
func (o *checkpointReplacementObserver) appendLocked(v checkpointReplacementObservation, claim bool) error {
	if o == nil || o.terminal {
		return nil
	}
	err := o.h.checkpointRowsLocked(o.reservation, o.record(v), claim)
	if err == nil {
		o.row, o.terminal = v, replacementObservationTerminal(v.Phase)
	}
	return err
}
func (h *Collaboration) checkpointReplacementClaimLocked(r *replacementRecord, phase string) (*checkpointReplacementObserver, error) {
	if h.journal == nil {
		return nil, nil
	}
	if h.checkpointOwners.failed {
		return nil, h.err
	}
	if h.journal.snapshot.Options.MaxRecordHistory < 7 {
		return nil, checkpointFailure(errCheckpointLimit, "replacement_history", nil)
	}
	var v checkpointReplacementObservation
	if phase == "admitted" {
		row := r.row
		row.Catalog = nil
		projected, err := checkpointProjectReplacement(h.journal.snapshot.Options.Content, row, checkpointClassifyError(nil), checkpointClassifyError(nil))
		if err != nil {
			return nil, err
		}
		v = checkpointReplacementObservation{Request: projected, SourceLease: r.source.revision, Error: checkpointClassifyError(nil)}
	} else {
		v = r.checkpoint.request.row
		v.DecisionID = r.row.DecisionID
		if phase == "candidate" {
			v.CandidateAgentID = r.row.CandidateAgentID
			v.ValidationRevision = checkpointProjectRevision(h.coordinatorRevisionLocked())
		}
	}
	v.Phase = phase
	v.Invoked = phase == "factory"
	o := &checkpointReplacementObserver{h: h, kind: replacementObservationKind(phase), row: v}
	future := v
	future.Phase = map[string]string{"admitted": "outcome", "factory": "factory_returned", "candidate": "validator_returned"}[phase]
	future.Error = checkpointSafeError{Category: "storage_error", Cancellation: "cancelled", Infrastructure: "collaboration_limit"}
	if phase == "admitted" {
		result := v.Request
		result.State, result.Error = "cancelled", future.Error
		// Future host IDs can require six JSON bytes per valid input byte.
		result.DecisionID = strings.Repeat("\x01", 256)
		result.CandidateAgentID = strings.Repeat("x", 256)
		result.FactoryError = future.Error
		future.Result = &result
		future.DecisionID, future.CandidateAgentID = result.DecisionID, result.CandidateAgentID
	} else if phase == "factory" {
		future.CandidateAgentID = strings.Repeat("x", 256)
	}
	if err := o.fits(future); err != nil {
		return nil, err
	}
	b := h.journal.snapshot.Options.MaxRecordBytes
	n := uint64(1)
	if phase == "candidate" {
		n = 2
	}
	physical := uint64(1)
	if phase == "admitted" {
		physical = 0
	}
	id, err := h.journal.reserve(o.kind, checkpointJournalBudget{n, n * b, n, n * physical}, checkpointJournalBudget{1, b, 1, physical})
	if err != nil {
		return nil, err
	}
	o.reservation = id
	if err = o.appendLocked(v, true); err != nil {
		_ = h.journal.cancel(id)
		return nil, err
	}
	return o, nil
}
func (o *checkpointReplacementObserver) observeLocked(phase, candidate string, cause error) error {
	if o == nil {
		return nil
	}
	v := o.row
	v.Phase, v.Error = phase, checkpointClassifyError(cause)
	if phase == "validator" {
		v.Invoked = true
	}
	if candidate != "" {
		v.CandidateAgentID = candidate
	}
	err := o.appendLocked(v, false)
	if err != nil {
		o.h.checkpointFailLocked(err)
	}
	return err
}
func (h *Collaboration) checkpointReplacementApprovedLocked(r *replacementRecord) error {
	if r.checkpoint == nil {
		return nil
	}
	row := r.row
	row.State, row.Applied, row.Catalog = "committed", true, nil
	v, err := checkpointProjectReplacement(h.journal.snapshot.Options.Content, row, checkpointClassifyError(nil), checkpointClassifyError(row.FactoryErr))
	if err != nil {
		return err
	}
	end := r.checkpoint.request.row
	end.Phase, end.DecisionID, end.CandidateAgentID, end.Result = "outcome", row.DecisionID, row.CandidateAgentID, &v
	if err = r.checkpoint.request.fits(end); err == nil {
		r.checkpoint.approved = &v
	}
	return err
}
func (h *Collaboration) checkpointReplacementOutcomeLocked(r *replacementRecord) {
	if r.checkpoint == nil {
		return
	}
	o := r.checkpoint.request
	row := r.row
	row.Catalog = nil
	v, err := checkpointProjectReplacement(h.journal.snapshot.Options.Content, row, checkpointClassifyError(row.Err), checkpointClassifyError(row.FactoryErr))
	if row.Applied && r.checkpoint.approved != nil {
		v = *r.checkpoint.approved
	}
	if err == nil {
		end := o.row
		end.Phase, end.DecisionID, end.CandidateAgentID, end.Result, end.Error = "outcome", row.DecisionID, row.CandidateAgentID, &v, v.Error
		err = o.appendLocked(end, false)
	}
	if err != nil {
		h.checkpointFailLocked(err)
	}
}

func checkpointValidateReplacementPreparation(r checkpointJournalRecord, previous []checkpointJournalRecord, c checkpointContentConfiguration, l checkpointReadLimits, maxHistory uint64) error {
	v := r.ReplacementPreparation
	if v == nil {
		if checkpointOneOf(r.Kind, "replacement_request", "replacement_factory", "replacement_validator") {
			return checkpointFailure(errCheckpointInvalid, "replacement_payload", nil)
		}
		return nil
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "replacement_history", nil) }
	q := v.Request
	applied := v.Phase == "outcome" && v.Result != nil && v.Result.Applied
	if (v.Commit != nil) != applied || v.Commit != nil && r.ReplacementBatch == nil {
		return fail()
	}
	if r.Owner != "replacement" || r.Kind != replacementObservationKind(v.Phase) || !checkpointOneOf(v.Phase, "admitted", "outcome", "factory", "factory_returned", "candidate", "validator", "validator_returned") || r.Disposition != "observed" || r.Terminal != replacementObservationTerminal(v.Phase) || r.Error != v.Error || !v.Error.valid() || len(r.Changes)+len(r.References) != 0 || r.RequestID+r.RootID+r.ParentID != "" || r.Attempt != 0 || r.Native != nil || r.Callback != nil || r.Coordinator != nil || r.StatusPolicy != nil || r.PeerDecision != nil || r.DeliveryEvent != nil || r.Supervisor != nil || v.SourceLease == 0 || !checkpointOptionalLabel(v.DecisionID) || !checkpointOptionalLabel(v.CandidateAgentID) || !checkpointValidateReplacement(q, l) || !q.Deadline.Present || q.State != "pending" || q.Applied || q.FactoryReturned || q.Validated || q.DecisionID+q.CandidateAgentID != "" || len(q.Operations) != 0 || q.Error.Category != "none" || q.FactoryError.Category != "none" {
		return fail()
	}
	for _, content := range []checkpointContentValue{q.Reason, q.Material} {
		if content.State == "included" {
			return fail()
		}
		if err := checkpointValidateContent(c, content); err != nil {
			return err
		}
	}
	var admitted, factory, validator, prior, outcome *checkpointReplacementObservation
	count := uint64(1)
	for _, old := range previous {
		x := old.ReplacementPreparation
		if x == nil || x.Request.RequestID != q.RequestID {
			if old.ReservationID == r.ReservationID {
				return fail()
			}
			continue
		}
		count++
		if !reflect.DeepEqual(x.Request, q) || x.SourceLease != v.SourceLease {
			return fail()
		}
		if old.Kind == r.Kind {
			prior = x
			if old.ReservationID != r.ReservationID {
				return fail()
			}
		} else if old.ReservationID == r.ReservationID {
			return fail()
		}
		switch x.Phase {
		case "admitted":
			admitted = x
		case "outcome":
			outcome = x
		case "factory_returned":
			factory = x
		case "validator_returned":
			validator = x
		}
	}
	if count > maxHistory || v.Result != nil && v.Phase != "outcome" || (r.Mutation == "audit") != (r.Kind == "replacement_request") || r.Kind != "replacement_request" && r.Mutation != "physical" {
		return fail()
	}
	if v.Phase == "admitted" {
		if admitted != nil || prior != nil || v.Invoked || v.DecisionID+v.CandidateAgentID != "" || v.ValidationRevision != (checkpointOwnerRevision{}) || v.Error.Category != "none" {
			return fail()
		}
		return nil
	}
	if admitted == nil {
		return fail()
	}
	if v.Phase != "outcome" && !checkpointRecordLabel(v.DecisionID) {
		return fail()
	}
	if v.Phase != "outcome" && prior != nil && (prior.DecisionID != v.DecisionID || prior.ValidationRevision != v.ValidationRevision || prior.CandidateAgentID != "" && prior.CandidateAgentID != v.CandidateAgentID) {
		return fail()
	}
	switch v.Phase {
	case "factory":
		if prior != nil || outcome != nil || !v.Invoked || v.CandidateAgentID != "" || v.ValidationRevision != (checkpointOwnerRevision{}) || v.Error.Category != "none" {
			return fail()
		}
	case "factory_returned":
		if prior == nil || prior.Phase != "factory" || !v.Invoked {
			return fail()
		}
	case "candidate":
		if v.Invoked || prior != nil || outcome != nil || factory == nil || factory.Error.Category != "none" || !checkpointRecordLabel(v.CandidateAgentID) || v.CandidateAgentID == q.SourceAgentID || v.CandidateAgentID != factory.CandidateAgentID || v.DecisionID != factory.DecisionID || v.ValidationRevision != q.Revision || v.Error.Category != "none" {
			return fail()
		}
	case "validator":
		if !v.Invoked || prior == nil || prior.Phase != "candidate" || outcome != nil || v.Error.Category != "none" {
			return fail()
		}
	case "validator_returned":
		if prior == nil || !checkpointOneOf(prior.Phase, "candidate", "validator") || v.Invoked != prior.Invoked || !v.Invoked && v.Error.Category == "none" {
			return fail()
		}
	case "outcome":
		result := v.Result
		if v.Invoked || v.ValidationRevision != (checkpointOwnerRevision{}) || prior == nil || prior.Phase != "admitted" || outcome != nil || result == nil || !checkpointValidateReplacement(*result, l) || !checkpointOneOf(result.State, "committed", "rejected", "expired", "cancelled") || result.DecisionID != v.DecisionID || result.CandidateAgentID != v.CandidateAgentID || result.Error != v.Error || result.FactoryReturned != (factory != nil) || result.Validated != (validator != nil && validator.Error.Category == "none") {
			return fail()
		}
		if factory != nil && (result.FactoryError != factory.Error || result.CandidateAgentID != factory.CandidateAgentID || result.DecisionID != factory.DecisionID) {
			return fail()
		}
		identity := *result
		identity.DecisionID, identity.CandidateAgentID, identity.State = q.DecisionID, q.CandidateAgentID, q.State
		identity.Applied, identity.FactoryReturned, identity.Validated = false, false, false
		identity.Reason, identity.Material, identity.Error, identity.FactoryError = q.Reason, q.Material, q.Error, q.FactoryError
		if !reflect.DeepEqual(identity, q) || result.Applied && (validator == nil || validator.Error.Category != "none" || validator.CandidateAgentID != result.CandidateAgentID || validator.DecisionID != result.DecisionID) {
			return fail()
		}
		for _, content := range []checkpointContentValue{result.Reason, result.Material} {
			if !result.Applied && content.State == "included" {
				return fail()
			}
			if err := checkpointValidateContent(c, content); err != nil {
				return err
			}
		}
	}
	return nil
}
func checkpointReplacementPreparationGraph(v *checkpointReplacementObservation, x *checkpointIdentityIndex) bool {
	if v == nil || v.Phase != "admitted" {
		return true
	}
	q := v.Request
	p, ok := x.participants[[2]string{q.Participant, q.SourceAgentID}]
	if !ok || !p.Current || p.LeaseRevision != v.SourceLease {
		return false
	}
	for _, a := range q.Assignments {
		owner, ok := x.assignments[checkpointAssignmentKey{a.WorkID, a.AssignmentID, a.Epoch}]
		if !ok || owner.Retired || owner.Participant != q.Participant || owner.AgentID != q.SourceAgentID || x.works[a.WorkID].OwnerRevision != a.Revision {
			return false
		}
	}
	return true
}

// Enablement is an explicit configuration cut before work admission. Callback
// identities remain unknown; descriptions cannot reinstall callable authority.
func (h *Collaboration) checkpointReplacementConfigurationLocked(o ReplacementOptions) error {
	if h.journal == nil {
		return nil
	}
	h.journal.mu.Lock()
	var row checkpointStateRecord
	for _, v := range h.journal.rows {
		if v.ID == "owner-configuration" && v.Policy != nil {
			row = v
			break
		}
	}
	h.journal.mu.Unlock()
	policy := *row.Policy
	configuration := *policy.Configuration
	configuration.Capacities = append([]checkpointOwnerCapacity(nil), configuration.Capacities...)
	for i, kind := range []string{"requests", "workers", "assignments", "bytes", "artifacts"} {
		value := []int{o.MaxRequests, o.MaxWorkers, o.MaxAssignments, o.MaxBytes, o.MaxArtifacts}[i]
		configuration.Capacities = append(configuration.Capacities, checkpointOwnerCapacity{"replacement." + kind, uint64(value)})
	}
	configuration.Timeouts = append(append([]checkpointOwnerTimeout(nil), configuration.Timeouts...), checkpointOwnerTimeout{"replacement", int64(o.Timeout)})
	configuration.Requirements = append([]checkpointSemanticRequirement(nil), configuration.Requirements...)
	for _, kind := range []string{"replacement_factory", "replacement_validator"} {
		configuration.Requirements = append(configuration.Requirements, checkpointSemanticRequirement{Kind: kind, Identity: "unknown", NeedsRebind: true})
	}
	sort.Slice(configuration.Capacities, func(i, j int) bool { return configuration.Capacities[i].Kind < configuration.Capacities[j].Kind })
	sort.Slice(configuration.Timeouts, func(i, j int) bool { return configuration.Timeouts[i].Kind < configuration.Timeouts[j].Kind })
	sort.Slice(configuration.Requirements, func(i, j int) bool { return configuration.Requirements[i].Kind < configuration.Requirements[j].Kind })
	policy.Configuration = &configuration
	row.Policy = &policy
	id, err := h.checkpointReserve("replacement_configuration", 1, 1, 1)
	if err != nil {
		return err
	}
	if err = h.checkpointCommitLocked(id, "replacement_configuration", true, true, row); err != nil {
		_ = h.journal.cancel(id)
	}
	return err
}
