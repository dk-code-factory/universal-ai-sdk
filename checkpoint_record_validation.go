package agents

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"unicode/utf8"
)

// These pure checks accept individual inert records. They certify neither a
// complete owner cut nor foreign-key, history or runtime-capture coverage.
func checkpointRecordLabel(s string) bool   { return checkpointLabel(s) && !strings.ContainsRune(s, 0) }
func checkpointOptionalLabel(s string) bool { return s == "" || checkpointRecordLabel(s) }
func checkpointRecordReferenceValid(r checkpointReference) bool {
	return checkpointRecordKind(r.Kind) && checkpointRecordLabel(r.ID) && r.Version > 0
}
func checkpointProjectRevision(r CoordinatorRevision) checkpointOwnerRevision {
	return checkpointOwnerRevision{r.State, r.Peer.Membership, r.Peer.Groups, r.Peer.Grants, r.Work}
}

// Copy bounds allocation before JSON traversal. Marshal sees only the closed
// DTO, never runtime values or caller methods. The scanner bounds encoded bytes,
// nesting, values and strings and rejects malformed scalar/structured UTF-8.
func checkpointBoundStateRecord(r checkpointStateRecord, l checkpointReadLimits) error {
	copied, err := checkpointCopyData(r, uint64(l.MaxBytes))
	if err != nil {
		return err
	}
	if !checkpointRecordStrings(reflect.ValueOf(copied)) {
		return checkpointFailure(errCheckpointInvalid, "record_text", nil)
	}
	raw, err := json.Marshal(copied)
	if err != nil {
		return checkpointFailure(errCheckpointInvalid, "record_scalars", nil)
	}
	return checkpointScanJSON(raw, l)
}

// Bounded copy has already limited traversal. Content strings have their own
// policy; identifiers and descriptor strings cannot hide compound-key separators.
func checkpointRecordStrings(v reflect.Value) bool {
	if v.Type() == reflect.TypeOf(checkpointContentValue{}) {
		return true
	}
	switch v.Kind() {
	case reflect.String:
		return utf8.ValidString(v.String()) && !strings.ContainsRune(v.String(), 0)
	case reflect.Pointer:
		return v.IsNil() || checkpointRecordStrings(v.Elem())
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if !checkpointRecordStrings(v.Field(i)) {
				return false
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if !checkpointRecordStrings(v.Index(i)) {
				return false
			}
		}
	}
	return true
}
func checkpointOwnerCounts(values ...uint64) bool {
	for _, v := range values {
		if v > uint64(^uint(0)>>1) {
			return false
		}
	}
	return true
}
func checkpointRevisionValid(r checkpointOwnerRevision) bool {
	return (r.Grants == "" || checkpointDigestValid(r.Grants)) && (r.Work == "" || checkpointDigestValid(r.Work))
}
func checkpointRecipientValid(r checkpointRecipient) bool {
	return checkpointRecordLabel(r.Participant) && checkpointRecordLabel(r.AgentID) && checkpointOptionalLabel(r.AssignmentID) && (r.AssignmentID == "" && r.Epoch == 0 || r.AssignmentID != "" && r.Epoch > 0)
}
func checkpointLabelsAnyOrder(ids []string, max uint64) bool {
	if uint64(len(ids)) > max {
		return false
	}
	seen := make(map[string]bool)
	for _, id := range ids {
		if !checkpointRecordLabel(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

// The caller has already validated the closed variant; keep content in owner order.
func checkpointStateContents(r checkpointStateRecord) []checkpointContentValue {
	switch {
	case r.Policy != nil && r.Policy.Configuration != nil:
		return checkpointRecipeContents(r.Policy.Configuration.Recipes)
	case r.Replacement != nil:
		return []checkpointContentValue{r.Replacement.Reason, r.Replacement.Material}
	case r.Work != nil:
		return []checkpointContentValue{r.Work.Goal}
	case r.Assignment != nil:
		return []checkpointContentValue{r.Assignment.Responsibility, r.Assignment.Content}
	case r.Proposal != nil:
		return []checkpointContentValue{r.Proposal.Content}
	case r.Decision != nil:
		return []checkpointContentValue{r.Decision.Content, r.Decision.Reason, r.Decision.Guidance}
	case r.Delivery != nil:
		return []checkpointContentValue{r.Delivery.Content}
	case r.Metadata != nil:
		return []checkpointContentValue{r.Metadata.Values}
	case r.Report != nil:
		return []checkpointContentValue{r.Report.Content}
	case r.Status != nil:
		return []checkpointContentValue{r.Status.Reason}
	case r.Fence != nil:
		return []checkpointContentValue{r.Fence.Reason}
	case r.Profile != nil:
		return []checkpointContentValue{r.Profile.Value}
	}
	return nil
}
func checkpointValidateStateRecord(r checkpointStateRecord, c checkpointContentConfiguration, l checkpointReadLimits) error {
	if !checkpointRecordKind(r.Kind) || !checkpointRecordLabel(r.ID) || r.Version == 0 {
		return checkpointFailure(errCheckpointInvalid, "record_identity", nil)
	}
	if !checkpointRecordVariantValid(r) {
		return checkpointFailure(errCheckpointInvalid, "record_variant", nil)
	}
	var err error
	l, err = l.normalized()
	if err != nil {
		return err
	}
	c, err = c.normalized()
	if err != nil {
		return err
	}
	if err := checkpointBoundStateRecord(r, l); err != nil {
		return err
	}
	if r.Policy != nil && r.Policy.Configuration != nil {
		if err := checkpointRecipeSchemaContent(c, r.Policy.Configuration.Recipes); err != nil {
			return err
		}
	}
	valid := true
	switch r.Kind {
	case "replacement":
		valid = checkpointValidateReplacement(*r.Replacement, l)
	case "lifecycle":
		v := r.Lifecycle
		valid = checkpointOptionalLabel(v.Incarnation) && checkpointOneOf(v.Intake, "open", "sealed", "closed") && checkpointOneOf(v.Reason, "", "host", "completed", "cancelled", "deadline", "overflow", "limit", "closed", "failed") && v.Error.valid() && (!v.Done || v.Intake != "open")
	case "genesis":
		v := r.Genesis
		valid = checkpointRecordLabel(v.OriginID) && checkpointRecordLabel(v.CollaborationID) && v.MaxPending > 0 && v.MaxWork > 0 && v.MaxParticipants > 0 && v.MaxPending <= v.MaxWork && checkpointOwnerCounts(v.MaxPending, v.MaxWork, v.MaxParticipants, v.MaxActive, v.MaxIntents, v.MaxIntentBytes) && (!v.DeliveryConfigured || v.MaxActive > 0 && v.MaxActive <= v.MaxPending && v.MaxIntents > 0 && v.MaxIntentBytes > 0 && v.DeliveryMode != "" && (v.DeliveryMode != "fifo" || v.MaxActive == 1)) && v.WorkTimeoutNanoseconds > 0 && checkpointOneOf(v.DeliveryMode, "", "overlap", "fifo") && uint64(len(v.RequiredPolicies)) <= l.MaxRecords
		for _, ref := range v.RequiredPolicies {
			valid = valid && ref.Kind == "policy" && checkpointRecordReferenceValid(ref)
		}
	case "participant":
		v := r.Participant
		valid = checkpointOneOf(v.Role, "", "participant", "supervisor") && checkpointOneOf(v.Ancestry, "", "recorded", "external") && checkpointRecordLabel(v.Participant) && checkpointRecordLabel(v.AgentID) && checkpointOptionalLabel(v.SourceAgentID) && checkpointOptionalLabel(v.RootAgentID) && v.Current != v.Retired && checkpointOwnerCounts(v.Depth) && checkpointLabelsAnyOrder(v.Operations, l.MaxRecords)
		if v.Depth == 0 {
			valid = valid && v.SourceAgentID == "" && v.RootAgentID == ""
		} else {
			valid = valid && v.SourceAgentID != "" && v.RootAgentID != "" && v.SourceAgentID != v.AgentID
		}
	case "work":
		v := r.Work
		valid = checkpointRecordLabel(v.WorkID) && checkpointOneOf(v.Mode, "legacy", "assigned", "pipeline") && checkpointOneOf(v.State, "pending", "in_progress", "queued", "running", "completed", "failed", "cancelled") && v.AdmissionSequence > 0 && v.AdmissionRevision > 0 && v.Deadline.valid() && v.TimeoutNanoseconds >= 0 && checkpointOwnerCounts(v.MaxNativeAttempts, v.MaxRepairsPerRoot) && checkpointRevisionValid(v.RoomRevision) && v.Error.valid() && checkpointOneOf(v.Publication, "pending", "published", "overflow", "not_ready") && v.Goal.Category == "work_messages"
		terminal := checkpointOneOf(v.State, "completed", "failed", "cancelled")
		valid = valid && (terminal && checkpointRecordLabel(v.TerminalID) && v.TerminalRevision > 0 || !terminal && v.TerminalID == "" && v.TerminalRevision == 0) && (!v.Settled || terminal)
	case "assignment":
		v := r.Assignment
		valid = checkpointRecordLabel(v.WorkID) && checkpointRecordLabel(v.AssignmentID) && v.Epoch > 0 && checkpointOptionalLabel(v.Participant) && checkpointOptionalLabel(v.AgentID) && checkpointOptionalLabel(v.TaskID) && checkpointOptionalLabel(v.PipelineStageID) && checkpointLabelsAnyOrder(v.Candidates, l.MaxRecords) && v.Responsibility.Category == "work_messages" && v.Content.Category == "work_messages"
		valid = valid && (v.Unowned && v.Participant == "" && v.AgentID == "" && v.TaskID == "" || !v.Unowned && v.Participant != "" && v.AgentID != "")
	case "proposal":
		v := r.Proposal
		valid = checkpointOptionalLabel(v.PipelineTargetStageID) && checkpointRecordLabel(v.ProposalID) && checkpointRecordLabel(v.WorkID) && checkpointRecipientValid(checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}) && checkpointRecordLabel(v.TaskID) && checkpointOptionalLabel(v.Group) && checkpointRevisionValid(v.Revision) && v.CreatedAt.valid() && v.Deadline.valid() && v.Content.Category == "work_messages" && checkpointOneOf(v.RetryContent, "omitted_requires_reconciliation", "retained_requires_rebind") && uint64(len(v.Candidates)) <= l.MaxRecords
		for _, target := range v.Candidates {
			valid = valid && checkpointRecipientValid(target)
		}
		if x := v.Route; x != nil {
			valid = valid && checkpointRecordLabel(x.Key) && x.Membership > 0 && x.Grant > 0 && checkpointLabelsAnyOrder(x.Requested, l.MaxRecords) && checkpointOneOf(x.State, "pending", "completed", "failed", "cancelled", "expired", "rejected") && x.Error.valid() && v.CreatedAt.Present && v.Deadline.Present && (x.State != "pending" || x.Error.Category == "none")
		}
	case "decision":
		v := r.Decision
		valid = checkpointOwnerCounts(v.Attempt) && checkpointRecordLabel(v.RequestID) && checkpointRecordLabel(v.RootID) && checkpointOptionalLabel(v.ParentID) && checkpointOptionalLabel(v.ProposalID) && checkpointOptionalLabel(v.DecisionID) && checkpointOptionalLabel(v.WorkID) && (v.WorkID != "" || v.Kind == "replace" || v.Owner == "coordinator" && v.Kind == "request") && checkpointOneOf(v.Owner, "peer", "coordinator", "ownership") && checkpointOneOf(v.Kind, "request", "approve", "accept", "reject", "redirect", "revise", "update", "stop", "request_repair", "transaction", "replace") && checkpointOneOf(v.State, "pending", "applied", "approved", "decision_rejected", "rejected", "stale", "conflict", "validating", "repairing", "stopped", "completed", "accept", "reject", "redirect", "revise", "update", "stop", "request_repair", "repair", "revised", "repair_requested", "updated", "expired", "failed", "cancelled", "replace", "preparing", "committed") && checkpointRevisionValid(v.Expected) && checkpointRevisionValid(v.Resulting) && v.Deadline.valid() && v.RootDeadline.valid() && v.Error.valid() && v.Content.Category == "work_messages" && v.Reason.Category == "work_messages" && v.Guidance.Category == "work_messages" && checkpointOneOf(v.RetryContent, "omitted_requires_reconciliation", "retained_requires_rebind") && uint64(len(v.Recipients)) <= l.MaxRecords && uint64(len(v.EffectIDs)) <= l.MaxRecords
		switch v.Owner {
		case "peer":
			valid = valid && checkpointOneOf(v.Kind, "request", "approve", "reject", "redirect")
		case "coordinator":
			valid = valid && checkpointOneOf(v.Kind, "request", "accept", "reject", "redirect", "revise", "update", "stop", "request_repair", "replace")
		case "ownership":
			valid = valid && checkpointOneOf(v.Kind, "request", "transaction")
		}
		if v.Applied {
			valid = valid && v.DecisionID != "" && !checkpointOneOf(v.State, "pending", "rejected", "stale", "conflict", "decision_rejected")
		}
		for _, target := range v.Recipients {
			valid = valid && checkpointRecipientValid(target)
		}
		for _, ref := range v.EffectIDs {
			valid = valid && checkpointRecordReferenceValid(ref)
		}
	case "delivery":
		v := r.Delivery
		valid = checkpointRecordLabel(v.WorkID) && checkpointOptionalLabel(v.ProposalID) && checkpointRecordLabel(v.DecisionID) && checkpointOptionalLabel(v.RequestID) && checkpointRecipientValid(v.Sender) && checkpointRecipientValid(v.Recipient) && checkpointOptionalLabel(v.SenderTaskID) && checkpointOptionalLabel(v.TaskID) && checkpointOptionalLabel(v.ObligationID) && checkpointOneOf(v.Mode, "", "tool", "turn") && checkpointOneOf(v.Purpose, "", "repair") && checkpointOneOf(v.State, "approved", "waiting", "delivered", "dispatching", "queued", "running", "completed", "failed", "cancelled", "invalidated") && v.Content.Category == "work_messages"
		if v.Claimed && !v.Settled {
			valid = valid && v.ObligationID != ""
		}
		if v.Mode == "" {
			valid = valid && v.TaskID == "" && checkpointOneOf(v.State, "approved", "waiting", "invalidated", "cancelled")
		}
		if v.Mode == "tool" {
			// This is the existing recipient turn, not another native attempt.
			valid = valid && v.State == "delivered" && v.TaskID != "" && v.Settled
		}
	case "metadata":
		valid = checkpointRecordLabel(r.Metadata.Participant) && r.Metadata.Values.Category == "metadata"
		for _, value := range r.Metadata.Values.Metadata {
			valid = valid && checkpointRecordLabel(value.Key)
		}
	case "group":
		valid = checkpointRecordLabel(r.Group.Name) && checkpointLabelsAnyOrder(r.Group.Participants, l.MaxRecords)
	case "grant":
		v := r.Grant
		valid = checkpointOwnerCounts(v.Remaining, v.Uses) && (checkpointRecordLabel(v.RequestID) && checkpointRecordLabel(v.WorkID) || v.Kind == "operation" && v.ID != "" && v.RequestID == "" && v.WorkID == "") && checkpointOptionalLabel(v.ID) && checkpointLabelsAnyOrder(v.Operations, l.MaxRecords) && checkpointRecordLabel(v.Participant) && checkpointRecordLabel(v.AgentID) && checkpointOneOf(v.Kind, "operation", "host_access", "self_update") && checkpointOneOf(v.State, "requested", "approved", "denied", "active", "revoked", "expired", "consumed", "exhausted", "reassigned") && (v.State != "exhausted" || v.Kind == "self_update" && v.Remaining == 0) && checkpointOptionalLabel(v.Operation) && checkpointOptionalLabel(v.Resource) && checkpointLabelsAnyOrder(v.Actions, l.MaxRecords) && checkpointLabelsAnyOrder(v.Keys, l.MaxRecords) && v.ExpiresAt.valid() && v.NeedsRebind
		valid = valid && (v.State != "active" || v.Kind == "operation" || v.ExpiresAt.Present && (v.Kind == "self_update" && v.Remaining > 0 || v.Kind == "host_access" && checkpointRecordLabel(v.Operation) && checkpointRecordLabel(v.Resource) && len(v.Actions) == 1))
	case "report":
		v := r.Report
		valid = checkpointRecordLabel(v.WorkID) && v.Revision > 0 && checkpointOneOf(v.Kind, "progress", "change", "completion") && v.Content.Category == "reports" && checkpointOptionalLabel(v.AssignmentID) && checkpointOptionalLabel(v.AgentID) && checkpointOptionalLabel(v.Participant) && checkpointOptionalLabel(v.TaskID)
		if v.Host {
			valid = valid && v.Participant == "" && (v.AssignmentID == "" && v.AgentID == "" && v.TaskID == "" && v.Epoch == 0 || v.AssignmentID != "" && v.AgentID != "" && v.TaskID != "" && v.Epoch > 0)
		} else if !v.Supervisor {
			valid = valid && checkpointRecipientValid(checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}) && v.AssignmentID != "" && v.TaskID != ""
		} else {
			valid = valid && v.AgentID != "" && v.Participant != "" && v.TaskID != ""
		}
	case "status":
		v := r.Status
		valid = checkpointRecordLabel(v.WorkID) && checkpointRecordLabel(v.ReportID) && checkpointOneOf(v.State, "pending", "committed", "unchanged", "rejected") && checkpointOneOf(v.Status, "", "in_progress", "completed", "failed", "cancelled") && v.Reason.Category == "work_messages" && v.Error.valid() && checkpointOptionalLabel(v.StageID) && checkpointOptionalLabel(v.AssignmentID) && checkpointOptionalLabel(v.OutputID) && checkpointOneOf(v.DependencyState, "", "succeeded", "failed", "cancelled", "skipped")
		if v.StageID != "" {
			valid = valid && v.AssignmentID != "" && v.OutputID != "" && v.Epoch > 0 && v.Status == ""
		}
	case "physical":
		v := r.Physical
		if !checkpointHandlerValid(v) {
			return checkpointFailure(errCheckpointInvalid, "handler_record", nil)
		}
		valid = v.Accepted == (v.Acceptance == "accepted") && (!v.ProtocolReleased || v.Kind == "callback") && (!v.Invoked || v.InvocationKnown) && checkpointOptionalLabel(v.WorkID) && checkpointOptionalLabel(v.AssignmentID) && checkpointOptionalLabel(v.Participant) && checkpointOptionalLabel(v.AgentID) && checkpointOptionalLabel(v.TaskID) && checkpointOneOf(v.Owner, "delivery", "ownership", "peer", "coordinator", "work", "liveness", "supervisor", "participant_policy", "controller", "accounting", "pipeline") && checkpointOneOf(v.Kind, "native", "delivery", "policy", "validator", "callback", "wrapped_effect", "ping", "handler", "accounting") && checkpointOneOf(v.Phase, "reserved", "pending", "claimed", "submitting", "accepted", "running", "returned", "finalizing", "settled", "rejected", "invalidated") && checkpointOneOf(v.Acceptance, "not_accepted", "unknown", "accepted") && checkpointOneOf(v.Effects, "not_started", "unknown", "unresolved", "settled") && checkpointOneOf(v.Accounting, "not_applicable", "unknown", "pending", "observed") && v.Error.valid()
		if v.AssignmentID != "" {
			valid = valid && v.WorkID != "" && v.Epoch > 0 && v.AgentID != "" && v.Participant != ""
		}
		if v.Accepted {
			valid = valid && v.TaskID != "" && v.Acceptance == "accepted"
		}
		if v.TaskID != "" {
			valid = valid && v.Accepted
		}
		if checkpointOneOf(v.Phase, "claimed", "submitting") {
			valid = valid && v.Acceptance != "not_accepted"
		}
		if v.Settled {
			valid = valid && v.Returned && checkpointOneOf(v.Phase, "settled", "rejected", "invalidated") && v.Accounting != "pending" && v.Accounting != "unknown"
		}
	case "fence":
		v := r.Fence
		valid = (v.OwnershipRevision == 0 || v.OwnerRevision > 0) && checkpointRecordLabel(v.WorkID) && checkpointRecipientValid(checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}) && v.AssignmentID != "" && checkpointLabelsAnyOrder(v.TaskIDs, l.MaxRecords) && checkpointLabelsAnyOrder(v.EffectIDs, l.MaxRecords) && checkpointLabelsAnyOrder(v.ObligationIDs, l.MaxRecords) && v.Reason.Category == "work_messages" && checkpointOneOf(v.Outcome, "", "not_started", "completed", "failed", "abandoned") && v.Reconciled == (v.Outcome != "")
	case "effect":
		v := r.Effect
		valid = checkpointRecordLabel(v.WorkID) && checkpointRecipientValid(checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}) && v.AssignmentID != "" && checkpointRecordLabel(v.TaskID) && checkpointRecordLabel(v.Operation) && checkpointRecordLabel(v.Resource) && checkpointRecordLabel(v.Action) && (v.State == "started" && !v.Settled || checkpointOneOf(v.State, "not_started", "completed", "failed", "unresolved") && v.Settled)
	case "dependency":
		v := r.Dependency
		valid = checkpointRecordLabel(v.Dependent) && checkpointRecordLabel(v.Prerequisite) && v.Dependent != v.Prerequisite && v.Condition > 0 && v.Condition <= uint64(WorkDependencyCompleted|WorkDependencyFailed|WorkDependencyCancelled)
	case "timer":
		v := r.Timer
		valid = checkpointLivenessValid(v, l.MaxRecords) && checkpointRecordLabel(v.WorkID) && checkpointOptionalLabel(v.AssignmentID) && checkpointRecordLabel(v.Participant) && checkpointRecordLabel(v.AgentID) && v.Generation > 0 && checkpointOwnerCounts(v.PingsIssued, v.EscalationsIssued) && (v.AssignmentID == "" && v.Epoch == 0 || v.AssignmentID != "" && v.Epoch > 0) && v.LastUpdate.valid() && v.NextDeadline.valid() && v.Deadline.valid() && checkpointLabelsAnyOrder(v.PingIDs, l.MaxRecords) && checkpointLabelsAnyOrder(v.EscalationIDs, l.MaxRecords) && v.Error.valid() && (!v.Retired || !v.Armed) && (!v.Physical || len(v.PingIDs) > 0 || len(v.EscalationIDs) > 0 || len(v.Pings) > 0)
	case "limit":
		v := r.Limit
		valid = checkpointOptionalLabel(v.WorkID) && checkpointOptionalLabel(v.RootID) && checkpointOneOf(v.Scope, "work", "collaboration", "repair_root") && checkpointOneOf(v.Kind, "native_attempts", "claim_records", "repair_attempts", "work_lifetime", "admission", "activation", "intent_bytes", "intent_count", "lifetime", "observation_failure") && v.Deadline.valid() && checkpointLabelsAnyOrder(v.ClaimIDs, l.MaxRecords) && v.Used <= v.Limit && v.Reserved <= v.Limit-v.Used && (v.InFlight <= v.Used || v.InFlight-v.Used <= v.Reserved)
		if v.Kind == "observation_failure" {
			valid = valid && v.Scope == "collaboration" && v.WorkID == "" && v.RootID == "" && v.Limit == 0 && v.Used == 0 && v.Reserved == 0 && v.InFlight == 0 && !v.Deadline.Present && !v.Retired && v.Exhausted && len(v.ClaimIDs) == 0 && v.Lifetime == nil
		}
		if v.Lifetime != nil || v.Kind == "lifetime" {
			valid = valid && v.Kind == "lifetime" && v.Scope == "collaboration" && v.RootID == "" && v.Limit == 0 && v.Used == 0 && v.Reserved == 0 && v.InFlight == 0 && !v.Deadline.Present && !v.Retired && !v.Exhausted && len(v.ClaimIDs) == 0 && checkpointLifetimeValid(v.Lifetime, l.MaxRecords)
			if valid {
				valid = v.Lifetime.Sharded && v.WorkID == v.Lifetime.Work[0].WorkID && r.ID == checkpointLifetimeID(v.WorkID) || !v.Lifetime.Sharded && v.WorkID == ""
			}
		}
	case "money":
		valid = checkpointValidateMoney(*r.Money, l.MaxRecords)
	case "allowance":
		valid = checkpointValidateAllowance(*r.Allowance)
	case "policy":
		v := r.Policy
		valid = checkpointOneOf(v.Kind, "status_policy", "grant_validator", "ownership_validator", "liveness_handler", "visibility", "self_update", "host_access", "participant_event", "owner_configuration") && checkpointOptionalLabel(v.HostID) && checkpointOneOf(v.State, "required", "requested", "approved", "denied", "active", "revoked", "expired", "consumed") && checkpointOptionalLabel(v.RequestID) && checkpointOptionalLabel(v.WorkID) && checkpointOptionalLabel(v.Participant) && checkpointOptionalLabel(v.AgentID) && v.NeedsRebind && checkpointLabelsAnyOrder(v.Aliases, l.MaxRecords) && checkpointLabelsAnyOrder(v.Groups, l.MaxRecords) && checkpointLabelsAnyOrder(v.Keys, l.MaxRecords)
		if v.Configuration != nil {
			for _, capacity := range v.Configuration.Capacities {
				valid = valid && checkpointOwnerCounts(capacity.Value)
			}
		}
		valid = valid && (v.Kind == "owner_configuration" && v.Configuration != nil && checkpointValidateConfiguration(*v.Configuration) || v.Kind != "owner_configuration" && v.Configuration == nil)
	case "profile":
		v := r.Profile
		valid = checkpointOneOf(v.Kind, "room", "connection", "review_revise", "pipeline_input", "pipeline_output", "pipeline_acceptance", "pipeline_branch", "pipeline_join", "pipeline_seal", "pipeline_skipped", "pipeline_dispatch", "pipeline_terminal") && checkpointOptionalLabel(v.WorkID) && checkpointOptionalLabel(v.StageID) && checkpointOptionalLabel(v.AssignmentID) && checkpointOneOf(v.Phase, "declared", "pending", "committed", "rejected", "sealed", "complete", "cancelled", "failed") && checkpointLabelsAnyOrder(v.Consumed, l.MaxRecords) && checkpointLabelsAnyOrder(v.Selected, l.MaxRecords) && uint64(len(v.SourceIDs)) <= l.MaxRecords && uint64(len(v.Dependencies)) <= l.MaxRecords && v.Value.Category == "reports" && v.Error.valid()
		valid = valid && checkpointPipelineProfileValid(v, l.MaxRecords)
		for _, ref := range v.SourceIDs {
			valid = valid && checkpointRecordReferenceValid(ref)
		}
		for _, d := range v.Dependencies {
			valid = valid && checkpointPipelineDependencyValid(d) && (v.OriginalRevision != 0 && d.EvidenceVersion > 0 && (d.OutputID == "" && d.OutputVersion == 0 || d.OutputID != "" && d.OutputVersion > 0) || v.OriginalRevision == 0 && d.EdgeID != "" && d.EvidenceVersion == 0 && d.OutputVersion == 0)
		}
	}
	if !valid {
		return checkpointFailure(errCheckpointInvalid, "owner_record_fields", nil)
	}
	for _, content := range checkpointStateContents(r) {
		if err := checkpointValidateContent(c, content); err != nil {
			return err
		}
	}
	return nil
}
func checkpointPipelineDependencyValid(v checkpointPipelineDependency) bool {
	return checkpointRecordLabel(v.WorkID) && checkpointRecordLabel(v.StageID) && checkpointOptionalLabel(v.EdgeID) && checkpointRecordLabel(v.AssignmentID) && checkpointOptionalLabel(v.AgentID) && checkpointOptionalLabel(v.TaskID) && checkpointOptionalLabel(v.OutputID) && checkpointRecordLabel(v.EvidenceID) && v.Epoch > 0 && v.GraphRevision > 0 && v.EvidenceRevision > 0 && checkpointOneOf(v.State, "succeeded", "failed", "cancelled", "skipped") && (v.OutputID == "" && v.OutputRevision == 0 || v.OutputID != "" && v.OutputRevision > 0) && (!v.HostAccepted || v.State != "skipped")
}
func checkpointAmountValid(v *float64) bool {
	return v == nil || !math.IsNaN(*v) && !math.IsInf(*v, 0) && *v >= 0
}
func checkpointCounterValid(v *float64) bool {
	return checkpointAmountValid(v) && (v == nil || *v <= 1<<53-1 && math.Trunc(*v) == *v)
}
func checkpointValidateMoney(v checkpointMoneyRecord, max uint64) bool {
	valid := checkpointRecordLabel(v.TaskID) && checkpointRecordLabel(v.RunID) && checkpointRecordLabel(v.AgentID) && checkpointRecordLabel(v.Agent) && checkpointOptionalLabel(v.WorkID) && checkpointOptionalLabel(v.AssignmentID) && checkpointOptionalLabel(v.Participant) && checkpointOneOf(v.Provider, "claude", "codex", "antigravity", "opencode") && checkpointOneOf(v.Billing, "api", "subscription", "unknown") && checkpointOneOf(v.Phase, "accepted", "running", "finalizing", "observed") && checkpointOneOf(v.Status, "pending", "completed", "failed", "cancelled", "budget_denied") && checkpointOneOf(v.Coverage, "unknown", "partial", "complete", "no_model") && checkpointOneOf(v.LedgerPersistence, "unknown", "memory_only", "confirmed", "failed") && checkpointAmountValid(v.EstimatedUSD) && checkpointAmountValid(&v.KnownEstimatedUSD) && checkpointAmountValid(v.ReportedUSD) && checkpointAmountValid(v.ChargedUSD) && v.StartedAt.valid() && v.FinishedAt.valid() && uint64(len(v.Models)) <= max
	if v.EstimatedUSD != nil {
		valid = valid && *v.EstimatedUSD == v.KnownEstimatedUSD
	}
	if (v.Coverage == "complete") != (v.EstimatedUSD != nil && v.Coverage != "no_model") || v.Coverage == "partial" && v.KnownEstimatedUSD == 0 {
		return false
	}
	if v.Coverage == "unknown" {
		valid = valid && v.EstimatedUSD == nil && v.KnownEstimatedUSD == 0
	}
	if v.Coverage == "no_model" {
		valid = valid && v.EstimatedUSD != nil && *v.EstimatedUSD == 0 && v.KnownEstimatedUSD == 0 && len(v.Models) == 0 && (v.ReportedUSD == nil || *v.ReportedUSD == 0)
	}
	seen := make(map[string]bool)
	for _, m := range v.Models {
		valid = valid && checkpointOptionalLabel(m.Model) && !seen[m.Model] && checkpointCounterValid(m.Input) && checkpointCounterValid(m.CacheRead) && checkpointCounterValid(m.CacheWrite) && checkpointCounterValid(m.Output) && checkpointCounterValid(m.WebSearchRequests)
		seen[m.Model] = true
	}
	return valid
}
func checkpointCopyAmount(v *float64) *float64 {
	if v == nil {
		return nil
	}
	out := *v
	return &out
}

// Called on copied original-owner spending evidence, never Ledger.Snapshot or
// Record. Notes, tariff labels/raw native frames and private baselines are absent.
func checkpointProjectSpending(s Spending, phase, coverage, ledger string) (checkpointMoneyRecord, error) {
	out := checkpointMoneyRecord{WorkID: s.WorkID, Participant: s.Participant, AgentID: s.AgentID, TaskID: s.TaskID, RunID: s.RunID, Agent: s.Agent, Provider: string(s.Provider), Billing: string(s.Billing), Phase: phase, Status: s.Status, Coverage: coverage, LedgerPersistence: ledger, EstimatedUSD: checkpointCopyAmount(s.EstimatedUSD), KnownEstimatedUSD: s.KnownEstimatedUSD, ReportedUSD: checkpointCopyAmount(s.ReportedUSD), ChargedUSD: checkpointCopyAmount(s.ChargedUSD)}
	var err error
	out.StartedAt, err = checkpointTime(s.StartedAt)
	if err != nil {
		return checkpointMoneyRecord{}, err
	}
	out.FinishedAt, err = checkpointTime(s.FinishedAt)
	if err != nil {
		return checkpointMoneyRecord{}, err
	}
	if len(s.Models) > 65536 {
		return checkpointMoneyRecord{}, checkpointFailure(errCheckpointLimit, "money_models", nil)
	}
	for _, m := range s.Models {
		out.Models = append(out.Models, checkpointModelUsage{m.Model, checkpointCopyAmount(m.Input), checkpointCopyAmount(m.CacheRead), checkpointCopyAmount(m.CacheWrite), checkpointCopyAmount(m.Output), checkpointCopyAmount(m.WebSearchRequests)})
	}
	if !checkpointValidateMoney(out, 65536) {
		return checkpointMoneyRecord{}, checkpointFailure(errCheckpointInvalid, "money_evidence", nil)
	}
	return out, nil
}
func checkpointProjectAssignment(c checkpointContentConfiguration, workID string, row WorkAssignmentSnapshot, content string) (checkpointAssignmentRecord, error) {
	responsibility, err := checkpointProjectText(c, "work_messages", row.Responsibility, nil, row.Responsibility != "", true)
	if err != nil {
		return checkpointAssignmentRecord{}, err
	}
	instruction, err := checkpointProjectText(c, "work_messages", content, nil, content != "", true)
	if err != nil {
		return checkpointAssignmentRecord{}, err
	}
	if len(row.Candidates) > 65536 {
		return checkpointAssignmentRecord{}, checkpointFailure(errCheckpointLimit, "assignment_candidates", nil)
	}
	return checkpointAssignmentRecord{WorkID: workID, AssignmentID: row.AssignmentID, Participant: row.Participant, AgentID: row.AgentID, TaskID: row.TaskID, PipelineStageID: row.PipelineStageID, Epoch: row.Epoch, Supervisor: row.Supervisor, Unowned: row.Unowned, Retired: row.Retired, ContinuationBlocked: row.ContinuationBlocked, Candidates: append([]string(nil), row.Candidates...), Responsibility: responsibility, Content: instruction}, nil
}
func checkpointProjectReport(c checkpointContentConfiguration, row WorkReport) (checkpointReportRecord, error) {
	content, err := checkpointProjectText(c, "reports", row.Proposal.Content, nil, row.Proposal.Content != "", true)
	if err != nil {
		return checkpointReportRecord{}, err
	}
	return checkpointReportRecord{Key: row.Proposal.Key, WorkID: row.Proposal.WorkID, AssignmentID: row.AssignmentID, AgentID: row.AgentID, Participant: row.Participant, TaskID: row.TaskID, Epoch: row.Epoch, Revision: row.Proposal.Revision, Kind: row.Proposal.Kind, Host: row.Host, Supervisor: row.Supervisor, Content: content}, nil
}
func checkpointProjectFence(c checkpointContentConfiguration, row WorkExecutionFence) (checkpointFenceRecord, error) {
	reason, err := checkpointProjectText(c, "work_messages", row.Reason, nil, row.Reason != "", true)
	if err != nil {
		return checkpointFenceRecord{}, err
	}
	if len(row.TaskIDs) > 65536 || len(row.EffectIDs) > 65536 {
		return checkpointFenceRecord{}, checkpointFailure(errCheckpointLimit, "fence_references", nil)
	}
	return checkpointFenceRecord{OwnerRevision: row.Revision, WorkID: row.WorkID, AssignmentID: row.AssignmentID, Participant: row.Participant, AgentID: row.AgentID, Epoch: row.Epoch, TaskIDs: append([]string(nil), row.TaskIDs...), EffectIDs: append([]string(nil), row.EffectIDs...), PhysicalSettled: row.PhysicalSettled, Reconciled: row.Reconciled, Outcome: row.Outcome, Reason: reason}, nil
}

// Safe errors must be classified outside owner locks. These projections never
// inspect Err/Outcome, invoke callbacks, infer settlement, or allocate work.
func checkpointProjectStatus(c checkpointContentConfiguration, row WorkStatusResult, safe checkpointSafeError) (checkpointStatusRecord, error) {
	reason, err := checkpointProjectText(c, "work_messages", row.Decision.Reason, nil, row.Decision.Reason != "", true)
	if err != nil {
		return checkpointStatusRecord{}, err
	}
	out := checkpointStatusRecord{WorkID: row.WorkID, ReportID: row.ReportID, State: row.State, Status: string(row.Decision.Status), Revision: row.Decision.Revision, Reason: reason, Error: safe}
	if row.Stage != nil {
		out.StageID, out.AssignmentID, out.OutputID = row.Stage.StageID, row.Stage.AssignmentID, row.Stage.OutputID
		out.Epoch, out.Accept, out.DependencyState = row.Stage.Epoch, row.Stage.Accept, string(row.Stage.State)
	}
	return out, nil
}
func checkpointProjectDelivery(c checkpointContentConfiguration, row PeerDelivery, decisionID, requestID, obligationID string, claimed, settled bool) (checkpointDeliveryRecord, error) {
	content, err := checkpointProjectText(c, "work_messages", row.Content, nil, row.Content != "", true)
	if err != nil {
		return checkpointDeliveryRecord{}, err
	}
	return checkpointDeliveryRecord{WorkID: row.WorkID, ProposalID: row.ProposalID, DecisionID: decisionID, RequestID: requestID, Sender: checkpointRecipient{row.Sender, row.SenderAgentID, row.SenderAssignmentID, row.SenderEpoch}, Recipient: checkpointRecipient{row.Participant, row.AgentID, row.AssignmentID, row.Epoch}, SenderTaskID: row.SenderTaskID, TaskID: row.TaskID, ObligationID: obligationID, Mode: row.Mode, Purpose: row.Purpose, State: row.State, Claimed: claimed, Settled: settled, Content: content}, nil
}
func checkpointProjectCoordinatorResult(c checkpointContentConfiguration, request CoordinatorRequest, row CoordinatorResult, safe checkpointSafeError) (checkpointDecisionRecord, error) {
	if request.Attempt < 0 {
		return checkpointDecisionRecord{}, checkpointFailure(errCheckpointInvalid, "decision_attempt", nil)
	}
	content, err := checkpointProjectText(c, "work_messages", row.Decision.Content, nil, row.Decision.Content != "", true)
	if err != nil {
		return checkpointDecisionRecord{}, err
	}
	reason, err := checkpointProjectText(c, "work_messages", row.Decision.Reason, nil, row.Decision.Reason != "", true)
	if err != nil {
		return checkpointDecisionRecord{}, err
	}
	guidance, err := checkpointProjectText(c, "work_messages", row.Decision.Guidance, nil, row.Decision.Guidance != "", true)
	if err != nil {
		return checkpointDecisionRecord{}, err
	}
	deadline, err := checkpointTime(request.Deadline)
	if err != nil {
		return checkpointDecisionRecord{}, err
	}
	rootDeadline, err := checkpointTime(request.RootDeadline)
	if err != nil {
		return checkpointDecisionRecord{}, err
	}
	// Approved recipient SDK instances and effect references must be copied from
	// the actual committed owner plan later; alias-only host input is insufficient.
	return checkpointDecisionRecord{RequestID: row.RequestID, RootID: request.RootID, ParentID: request.ParentID, ProposalID: row.ProposalID, DecisionID: row.Decision.ID, WorkID: row.Decision.WorkID, Owner: "coordinator", Kind: row.Decision.Kind, State: row.State, Attempt: uint64(request.Attempt), Applied: row.Applied, Expected: checkpointProjectRevision(row.Decision.Revision), Deadline: deadline, RootDeadline: rootDeadline, Content: content, Reason: reason, Guidance: guidance, RetryContent: "omitted_requires_reconciliation", Error: safe}, nil
}
func checkpointProjectEffect(row WorkEffectRecord) checkpointEffectRecord {
	return checkpointEffectRecord{WorkID: row.WorkID, AssignmentID: row.AssignmentID, Participant: row.Participant, AgentID: row.AgentID, TaskID: row.TaskID, Epoch: row.Epoch, Operation: row.Operation, Resource: row.Resource, Action: row.Action, State: row.State, Settled: row.Settled}
}
func checkpointProjectGrant(row HostAccessGrant) (checkpointGrantRecord, error) {
	if len(row.Actions) > 65536 {
		return checkpointGrantRecord{}, checkpointFailure(errCheckpointLimit, "grant_actions", nil)
	}
	expires, err := checkpointTime(row.ExpiresAt)
	if err != nil {
		return checkpointGrantRecord{}, err
	}
	return checkpointGrantRecord{RequestID: row.RequestID, Participant: row.Participant, AgentID: row.AgentID, WorkID: row.WorkID, Operation: row.Operation, Resource: row.Resource, Actions: append([]string(nil), row.Actions...), Kind: "host_access", State: row.State, ExpiresAt: expires, NeedsRebind: true}, nil
}
func checkpointValidateAllowance(v checkpointAllowanceRecord) bool {
	if !checkpointRecordLabel(v.RunID) || !checkpointOneOf(v.Scope, "run", "configured_name") || !checkpointOneOf(v.Valuation, "estimated", "reported") || !checkpointOneOf(v.UnknownCost, "deny", "reserve") || v.Scope == "run" && v.Agent != "" || v.Scope == "configured_name" && !checkpointRecordLabel(v.Agent) {
		return false
	}
	for _, n := range []*float64{&v.LimitUSD, &v.ReservationUSD, v.SpentUSD, &v.KnownSpentUSD, &v.ReservedUSD, &v.RetainedUSD, &v.AvailableUSD} {
		if !checkpointAmountValid(n) {
			return false
		}
	}
	if roundDollars(v.ReservationUSD) <= 0 || !checkpointOwnerCounts(v.UnknownTasks) || (v.SpentUSD == nil) != (v.UnknownTasks > 0 || v.AmountsOverflow) || v.AvailableUSD > v.LimitUSD || v.SpentUSD != nil && *v.SpentUSD != v.KnownSpentUSD || v.UnknownTasks > 0 && v.SpentUSD != nil || v.AmountsOverflow && v.SpentUSD != nil {
		return false
	}
	// Outward rounding covers float snapshots of the owner's exact decimal balance.
	low, high := math.Nextafter(roundDollars(v.LimitUSD), math.Inf(-1)), math.Min(math.MaxFloat64, math.Nextafter(roundDollars(v.LimitUSD), math.Inf(1)))
	for _, cost := range []float64{v.KnownSpentUSD, v.ReservedUSD, v.RetainedUSD} {
		low = math.Nextafter(low-math.Nextafter(cost, math.Inf(1)), math.Inf(-1))
		high = math.Min(math.MaxFloat64, math.Nextafter(high-math.Max(0, math.Nextafter(cost, math.Inf(-1))), math.Inf(1)))
	}
	return v.AvailableUSD >= math.Max(0, low) && v.AvailableUSD <= math.Max(0, high) && (!v.AmountsOverflow || v.AvailableUSD == 0)
}
func checkpointProjectAllowance(runID, name, scope string, row SpendingAllowance) (checkpointAllowanceRecord, error) {
	if row.UnknownTasks < 0 {
		return checkpointAllowanceRecord{}, checkpointFailure(errCheckpointInvalid, "spending_allowance", nil)
	}
	out := checkpointAllowanceRecord{RunID: runID, Agent: name, Scope: scope, Valuation: string(row.Valuation), UnknownCost: string(row.UnknownCost), LimitUSD: row.LimitUSD, ReservationUSD: row.ReservationUSD, SpentUSD: checkpointCopyAmount(row.SpentUSD), KnownSpentUSD: row.KnownSpentUSD, ReservedUSD: row.ReservedUSD, RetainedUSD: row.RetainedUSD, AvailableUSD: row.AvailableUSD, UnknownTasks: uint64(row.UnknownTasks), AmountsOverflow: row.AmountsOverflow}
	if !checkpointValidateAllowance(out) {
		return checkpointAllowanceRecord{}, checkpointFailure(errCheckpointInvalid, "spending_allowance", nil)
	}
	return out, nil
}
func checkpointValidateReplacement(v checkpointReplacementRecord, l checkpointReadLimits) bool {
	if !checkpointRecordLabel(v.RequestID) || !checkpointRecordLabel(v.OriginalRequestID) || !checkpointOptionalLabel(v.DecisionID) || !checkpointRecordLabel(v.Participant) || !checkpointRecordLabel(v.SourceAgentID) || !checkpointOptionalLabel(v.CandidateAgentID) || !checkpointRevisionValid(v.Revision) || !v.Deadline.valid() || !checkpointOneOf(v.State, "pending", "preparing", "committed", "rejected", "expired", "cancelled") || v.Applied != (v.State == "committed") || v.Validated && !v.FactoryReturned || v.Applied && (!v.Validated || v.CandidateAgentID == "" || v.DecisionID == "") || !v.Error.valid() || !v.FactoryError.valid() || v.Reason.Category != "work_messages" || v.Material.Category != "handoff" || uint64(len(v.Assignments)) > l.MaxRecords || !checkpointLabelsAnyOrder(v.Operations, l.MaxRecords) {
		return false
	}
	seen := map[[2]string]bool{}
	for _, a := range v.Assignments {
		key := [2]string{a.WorkID, a.AssignmentID}
		if !checkpointRecordLabel(a.WorkID) || !checkpointRecordLabel(a.AssignmentID) || a.Revision == 0 || a.Epoch == 0 || seen[key] {
			return false
		}
		seen[key] = true
	}
	return true
}

// Handoff artifacts are references only; this never opens their files or URIs.
// The explicit allowlist excludes preparation digests and native capabilities.
func checkpointProjectReplacement(c checkpointContentConfiguration, row ReplacementRecord, safe, factorySafe checkpointSafeError) (checkpointReplacementRecord, error) {
	p, r := row.Preparation, row.Preparation.Request
	out := checkpointReplacementRecord{RequestID: p.RequestID, OriginalRequestID: r.ID, DecisionID: row.DecisionID, Participant: r.Participant, SourceAgentID: r.AgentID, CandidateAgentID: row.CandidateAgentID, Revision: checkpointProjectRevision(r.Revision), State: row.State, Applied: row.Applied, FactoryReturned: row.FactoryReturned, Validated: row.Validated, Error: safe, FactoryError: factorySafe}
	var err error
	out.Deadline, err = checkpointTime(p.Deadline)
	if err != nil {
		return out, err
	}
	if len(r.Assignments) > 65536 || len(row.Catalog) > 65536 {
		return out, checkpointFailure(errCheckpointLimit, "replacement_references", nil)
	}
	for _, a := range r.Assignments {
		out.Assignments = append(out.Assignments, checkpointReplacementAssignment{a.WorkID, a.AssignmentID, a.Revision, a.Epoch})
	}
	for _, op := range row.Catalog {
		out.Operations = append(out.Operations, op.Name)
	}
	out.Reason, err = checkpointProjectText(c, "work_messages", r.Reason, nil, r.Reason != "", row.Applied)
	if err != nil {
		return out, err
	}
	b, enabled := c.category("handoff")
	out.Material = checkpointOmission("handoff", r.Profile != "" || r.Material.Summary != "" || len(r.Material.Artifacts) > 0, row.Applied, enabled)
	if out.Material.State != "included" {
		return out, nil
	}
	// Bound storage before marshaling; escaped JSON is checked again by the
	// content projector. Excluded content is never inspected above this point.
	remaining := b.MaxBytes
	if uint64(len(r.Material.Artifacts)) > b.MaxFields {
		return out, checkpointFailure(errCheckpointLimit, "handoff_fields", nil)
	}
	check := func(s string) bool {
		if !utf8.ValidString(s) || uint64(len(s)) > remaining {
			return false
		}
		remaining -= uint64(len(s))
		return true
	}
	if !check(r.Profile) || !check(r.Material.Summary) {
		return out, checkpointFailure(errCheckpointLimit, "handoff_bytes", nil)
	}
	for _, a := range r.Material.Artifacts {
		for _, s := range []string{a.ID, a.Reference, a.Digest, a.MediaType, a.Description} {
			if !check(s) {
				return out, checkpointFailure(errCheckpointLimit, "handoff_bytes", nil)
			}
		}
	}
	raw, err := json.Marshal(struct {
		Profile   string            `json:"profile"`
		Artifacts []HandoffArtifact `json:"artifacts"`
	}{r.Profile, r.Material.Artifacts})
	if err != nil {
		return out, checkpointFailure(errCheckpointInvalid, "handoff_content", nil)
	}
	out.Material, err = checkpointProjectText(c, "handoff", r.Material.Summary, raw, true, true)
	return out, err
}
