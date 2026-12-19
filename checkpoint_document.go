package agents

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"
)

// Storage lineage is descriptive data. Decoding it cannot restore authorities,
// install policies, submit work, or certify complete runtime owner capture.
type checkpointDocumentIdentity struct {
	CheckpointID         string `json:"checkpointId"`
	StoreID              string `json:"storeId"`
	Generation           uint64 `json:"generation"`
	ParentGeneration     uint64 `json:"parentGeneration"`
	ParentPayloadDigest  string `json:"parentPayloadDigest"`
	ParentArtifactDigest string `json:"parentArtifactDigest"`
	JournalFirst         uint64 `json:"journalFirst"`
}

func checkpointDocumentFeatures() []string { return []string{"owner_records_v1", "whole_history_v1"} }

// Optional required feature: old artifacts remain inert-readable; recovery must
// reject their missing role evidence. Older readers reject the new feature.
func checkpointRoleFeatures() []string {
	return []string{"owner_records_v1", "participant_roles_v1", "whole_history_v1"}
}
func newCheckpointDocumentCodec(l checkpointReadLimits) (*checkpointCodec, error) {
	features := checkpointTimeFeatures()
	if l.MaxFeatures == 0 || l.MaxFeatures >= 5 {
		features = checkpointRecoveryFeatures()
	}
	if l.MaxFeatures == 0 || l.MaxFeatures >= 6 {
		features = checkpointDispositionFeatures()
	}
	if l.MaxFeatures == 3 {
		features = checkpointRoleFeatures()
	}
	// Three-feature role artifacts cannot fit this baseline-only reader ceiling.
	if l.MaxFeatures == 2 {
		features = checkpointDocumentFeatures()
	}
	return newCheckpointCodec(checkpointPayloadSchema{
		profile: "collaboration-state-v1", features: features, requiredFeatures: checkpointDocumentFeatures(),
		canonicalize: func(raw json.RawMessage, l checkpointReadLimits) (json.RawMessage, uint64, error) {
			d, err := checkpointDecodeDocument(raw, l)
			if err != nil {
				return nil, 0, err
			}
			canonical, err := json.Marshal(d)
			return canonical, uint64(len(d.Records) + len(d.Journal.Records)), err
		},
		bind: func(h checkpointHeader, raw json.RawMessage, l checkpointReadLimits) error {
			d, err := checkpointDecodeDocumentData(raw, l)
			if err != nil {
				return err
			}
			want := checkpointDocumentIdentity{h.CheckpointID, h.StoreID, h.Generation, h.ParentGeneration, h.ParentPayloadDigest, h.ParentArtifactDigest, h.JournalFirst}
			if d.Identity != want || d.CollaborationID != h.CollaborationID || d.Position != h.Position || !reflect.DeepEqual(d.Features, h.RequiredFeatures) || !reflect.DeepEqual(d.Content.Policy, h.Content) {
				return checkpointFailure(errCheckpointInvalid, "document_header_binding", nil)
			}
			return nil
		},
	}, l)
}

// The preallocation shapes and generic lexical limits are reader-owned. Options
// inside an artifact can narrow semantic limits; they never raise reader limits.
func checkpointDecodeDocumentData(raw json.RawMessage, l checkpointReadLimits) (checkpointStateDocument, error) {
	var d checkpointStateDocument
	l, err := l.normalized()
	if err != nil {
		return d, err
	}
	shape := &checkpointJSONShape{fields: map[string]*checkpointJSONShape{
		"features": {maxItems: l.MaxFeatures}, "records": {maxItems: int(l.MaxRecords)},
		"journal": {fields: map[string]*checkpointJSONShape{"records": {maxItems: int(l.MaxRecords)}, "reservations": {maxItems: int(l.MaxRecords)}}},
	}}
	row := &checkpointJSONShape{fields: map[string]*checkpointJSONShape{"policy": {fields: map[string]*checkpointJSONShape{"configuration": {fields: map[string]*checkpointJSONShape{"recipes": checkpointRecipeDecodeShape(reflect.TypeOf(checkpointInstalledRecipes{}))}}}}}}
	shape.fields["records"].element = row
	shape.fields["journal"].fields["records"].element = &checkpointJSONShape{fields: map[string]*checkpointJSONShape{"changes": {element: &checkpointJSONShape{fields: map[string]*checkpointJSONShape{"before": row, "after": row}}}}}
	if err := checkpointScanJSONShape(raw, l, shape); err != nil {
		return d, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&d) != nil {
		return checkpointStateDocument{}, checkpointFailure(errCheckpointCorrupt, "document_decode", nil)
	}
	canonical, err := json.Marshal(d)
	if err != nil || !bytes.Equal(canonical, raw) {
		return checkpointStateDocument{}, checkpointFailure(errCheckpointCorrupt, "document_spelling", nil)
	}
	return d, nil
}
func checkpointDecodeDocument(raw json.RawMessage, l checkpointReadLimits) (checkpointStateDocument, error) {
	d, err := checkpointDecodeDocumentData(raw, l)
	if err == nil {
		err = checkpointValidateDocument(d, l)
	}
	if err != nil {
		return checkpointStateDocument{}, err
	}
	return d, nil
}

func checkpointValidateDocument(d checkpointStateDocument, l checkpointReadLimits) error {
	l, err := l.normalized()
	if err != nil {
		return err
	}
	dispositions := reflect.DeepEqual(d.Features, checkpointDispositionFeatures())
	recovered := dispositions || reflect.DeepEqual(d.Features, checkpointRecoveryFeatures())
	timed := recovered || reflect.DeepEqual(d.Features, checkpointTimeFeatures())
	roles := timed || reflect.DeepEqual(d.Features, checkpointRoleFeatures())
	if d.Schema != 1 || !roles && !reflect.DeepEqual(d.Features, checkpointDocumentFeatures()) {
		return checkpointFailure(errCheckpointUnsupported, "document_schema_features", nil)
	}
	if timed != (d.Time != nil) || d.Time != nil && !d.Time.valid() {
		return checkpointFailure(errCheckpointInvalid, "document_time", nil)
	}
	checkRoles := func(rows []checkpointStateRecord) error {
		for _, row := range rows {
			if !recovered && (row.Proposal != nil && row.Proposal.Route != nil || row.Policy != nil && row.Policy.Configuration != nil && row.Policy.Configuration.PeerProposalHistory) {
				return checkpointFailure(errCheckpointUnsupported, "recovery_feature", nil)
			}
			if v := row.Participant; v != nil {
				if roles != (v.Role != "") {
					return checkpointFailure(errCheckpointInvalid, "document_roles", nil)
				}
			}
		}
		return nil
	}
	if err := checkRoles(d.Records); err != nil {
		return err
	}
	for _, record := range d.Journal.Records {
		for _, change := range record.Changes {
			if change.After != nil {
				if err := checkRoles([]checkpointStateRecord{*change.After}); err != nil {
					return err
				}
			}
		}
	}
	if !checkpointRecordLabel(d.Identity.CheckpointID) || !checkpointRecordLabel(d.Identity.StoreID) || !checkpointRecordLabel(d.OriginID) || !checkpointRecordLabel(d.CollaborationID) || d.Journal.OriginID != d.OriginID || d.Position != d.Journal.Position {
		return checkpointFailure(errCheckpointInvalid, "document_identity", nil)
	}
	h := checkpointHeader{Magic: "universal-ai-sdk/checkpoint", Major: 1, MinimumReader: 1, Profile: "collaboration-state-v1", CheckpointID: d.Identity.CheckpointID, StoreID: d.Identity.StoreID, CollaborationID: d.CollaborationID, Generation: d.Identity.Generation, ParentGeneration: d.Identity.ParentGeneration, ParentPayloadDigest: d.Identity.ParentPayloadDigest, ParentArtifactDigest: d.Identity.ParentArtifactDigest, JournalFirst: d.Identity.JournalFirst, Position: d.Position, RequiredFeatures: d.Features, Content: d.Content.Policy, PayloadDigest: checkpointDigest(nil)}
	codec, err := newCheckpointDocumentCodec(l)
	if err != nil {
		return err
	}
	if err := codec.validateHeader(h); err != nil {
		return err
	}
	content, err := d.Content.normalized()
	if err != nil {
		return err
	}
	options, err := d.Journal.Options.normalized()
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(content, d.Content) || !reflect.DeepEqual(options, d.Journal.Options) || !reflect.DeepEqual(content, options.Content) {
		return checkpointFailure(errCheckpointInvalid, "document_options", nil)
	}
	if uint64(len(d.Records)) > l.MaxRecords || uint64(len(d.Journal.Records)) > l.MaxRecords-uint64(len(d.Records)) || uint64(len(d.Journal.Records)) > options.MaxEntries || uint64(len(d.Journal.Reservations)) > options.MaxReservations || uint64(len(d.Journal.Reservations)) > l.MaxRecords {
		return checkpointFailure(errCheckpointLimit, "document_records", nil)
	}
	first := uint64(0)
	if len(d.Journal.Records) > 0 {
		first = 1
	}
	if d.Identity.JournalFirst != first {
		return checkpointFailure(errCheckpointInvalid, "document_journal_first", nil)
	}
	// Share the append engine's exact byte-accounting definition while enforcing
	// the reader's independent cumulative ceiling before each prefix traversal.
	rows := []checkpointStateRecord(nil)
	history := map[checkpointReference]checkpointStateRecord{}
	sizes := map[checkpointReference]uint64{}
	trusted := checkpointValidatedCut{history, sizes}
	var position checkpointPosition
	var used checkpointJournalBudget
	var validation, rowsBytes, historyBytes uint64
	ids, transactions := map[string]bool{}, map[string]bool{}
	consumed := map[string]checkpointJournalBudget{}
	finished := map[string]bool{}
	// Open reservations retain their exact terminal allowance. Closed snapshots
	// omit released allowances and admission times; each observed unfinished
	// action proves only a minimum of one held slot until its terminal record.
	allowances := map[string]uint64{}
	sharded := slices.ContainsFunc(d.Records, func(r checkpointStateRecord) bool {
		return r.Limit != nil && r.Limit.Lifetime != nil && r.Limit.Lifetime.Sharded
	})
	countClaims := map[string]bool{}
	peerReservations := map[string]string{}
	nativeReservations := map[string]bool{}
	callbackReservations := map[string]bool{}
	handlerReservations := map[string]bool{}
	statusReservations := map[string]bool{}
	supervisorReservations := map[string]bool{}
	coordinatorReservations := map[string]string{}
	replacementReservations := map[string]string{}
	for _, r := range d.Journal.Reservations {
		countClaims[r.ID] = sharded && r.Kind == "limit_claim"
		allowances[r.ID] = max(uint64(1), r.Terminal.Entries)
		if checkpointOneOf(r.Kind, "replacement_request", "replacement_factory", "replacement_validator") {
			replacementReservations[r.ID] = r.Kind
		}
		nativeReservations[r.ID] = r.Kind == "native"
		callbackReservations[r.ID] = r.Kind == "callback"
		handlerReservations[r.ID] = r.Kind == "liveness_handler"
		statusReservations[r.ID] = r.Kind == "status_policy"
		supervisorReservations[r.ID] = r.Kind == "supervisor"
		if checkpointOneOf(r.Kind, "coordinator_request", "coordinator_validator") {
			coordinatorReservations[r.ID] = r.Kind
		}
	}
	active := map[string]uint64{}
	var held, approved, outputs uint64
	nativeTasks := map[string]checkpointTaskBinding{}
	cutLimits := l
	if options.MaxBytes < uint64(cutLimits.MaxBytes) {
		cutLimits.MaxBytes = int64(options.MaxBytes)
	}
	// Entry capacity counts journal transactions, independently of the owner
	// rows or nested collections in a transaction. History is reconciled below.
	if int64(cutLimits.MaxStringBytes) > cutLimits.MaxBytes {
		cutLimits.MaxStringBytes = int(cutLimits.MaxBytes)
	}
	charge := func(n uint64) error {
		if n > l.MaxValidationBytes-validation || n > options.MaxValidationBytes-validation {
			return checkpointFailure(errCheckpointLimit, "document_validation_bytes", nil)
		}
		validation += n
		return nil
	}
	if err := checkpointDecisionHistory(d.Journal.Records); err != nil {
		return err
	}
	if err := checkpointReplacementHistory(d.Journal.Records); err != nil {
		return err
	}
	foundRecovery := false
	for recordIndex, r := range d.Journal.Records {
		if (r.HistoricalDisposition != nil || r.Recovery != nil && r.Recovery.SourceCheckpointID != "") && !dispositions {
			return checkpointFailure(errCheckpointUnsupported, "disposition_feature", nil)
		}
		foundRecovery = foundRecovery || r.Recovery != nil
		if !recovered && r.Recovery != nil {
			return checkpointFailure(errCheckpointUnsupported, "recovery_feature", nil)
		}
		if err := checkpointValidateDispositions(r, d.Journal.Records[:recordIndex], l); err != nil {
			return err
		}
		if err := checkpointValidateRecovery(r, d.Journal.Records[:recordIndex]); err != nil {
			return err
		}
		if err := checkpointValidateCoordinatorDecision(r, d.Journal.Records[:recordIndex], content); err != nil {
			return err
		}
		if !checkpointOptionalLabel(r.CapabilityDecisionID) || !checkpointRecordLabel(r.ID) || !checkpointRecordLabel(r.TransactionID) || !checkpointRecordLabel(r.ReservationID) || !checkpointRecordLabel(r.Owner) || !checkpointRecordLabel(r.Kind) || !checkpointOptionalLabel(r.RequestID) || !checkpointOptionalLabel(r.RootID) || !checkpointOptionalLabel(r.ParentID) || !r.Error.valid() || !checkpointOneOf(r.Disposition, "applied", "rejected", "stale", "conflict", "observed") || ids[r.ID] || transactions[r.TransactionID] || finished[r.ReservationID] || r.Mutation == "audit" && len(r.Changes) != 0 {
			return checkpointFailure(errCheckpointInvalid, "document_journal_record", nil)
		}
		if checkpointNeedsPrefix(r, rows) {
			if err := charge(historyBytes); err != nil {
				return err
			}
		}
		if (r.ReplacementPreparation != nil) != (replacementReservations[r.ReservationID] != "") || r.ReplacementPreparation != nil && r.Kind != replacementReservations[r.ReservationID] {
			return checkpointFailure(errCheckpointInvalid, "document_replacement_reservation", nil)
		}
		if err := checkpointLivenessHistory(r, d.Journal.Records[:recordIndex]); err != nil {
			return err
		}
		if (r.Kind == "liveness_handler") != handlerReservations[r.ReservationID] {
			return checkpointFailure(errCheckpointInvalid, "handler_reservation", nil)
		}
		for _, c := range r.Changes {
			if c.After != nil && c.After.Limit != nil && c.After.Limit.Kind == "observation_failure" {
				return checkpointFailure(errCheckpointInvalid, "lifetime_incomplete", nil)
			}
			if c.After != nil && c.After.Physical != nil && c.After.Physical.Handler != nil && c.After.Physical.Handler.Incomplete {
				return checkpointFailure(errCheckpointInvalid, "handler_incomplete", nil)
			}
		}
		if err := checkpointValidateReplacementPreparation(r, d.Journal.Records[:recordIndex], content, cutLimits, options.MaxRecordHistory); err != nil {
			return err
		}
		if r.PeerDecision != nil {
			peerReservations[r.ReservationID] = "peer_decision"
			outputs += uint64(len(r.PeerDecision.DeliveryIDs))
		}
		if r.DeliveryEvent != nil {
			peerReservations[r.ReservationID] = "delivery"
			if r.DeliveryEvent.Phase == "approved" {
				approved++
			}
		}
		if (r.Supervisor != nil) != supervisorReservations[r.ReservationID] {
			return checkpointFailure(errCheckpointInvalid, "document_supervisor_reservation", nil)
		}
		if r.Supervisor != nil && r.Supervisor.Incomplete {
			return checkpointFailure(errCheckpointInvalid, "supervisor_incomplete", nil)
		}
		if err := checkpointValidateSupervisor(r, d.Journal.Records[:recordIndex], options.MaxRecordHistory); err != nil {
			return err
		}
		if err := checkpointValidateDelivery(r, d.Journal.Records[:recordIndex], content, cutLimits, options.MaxRecordHistory); err != nil {
			return err
		}
		if r.Native != nil && r.Native.Incomplete {
			return checkpointFailure(errCheckpointInvalid, "native_incomplete", nil)
		}
		if err := checkpointValidateNative(r, d.Journal.Records[:recordIndex], content, cutLimits, options.MaxRecordHistory); err != nil {
			return err
		}
		if (r.Native != nil) != nativeReservations[r.ReservationID] {
			return checkpointFailure(errCheckpointInvalid, "document_native_reservation", nil)
		}
		if (r.Callback != nil) != callbackReservations[r.ReservationID] {
			return checkpointFailure(errCheckpointInvalid, "document_callback_reservation", nil)
		}
		if r.Callback != nil && r.Callback.Incomplete {
			return checkpointFailure(errCheckpointInvalid, "callback_incomplete", nil)
		}
		if err := checkpointValidateCallback(r, d.Journal.Records[:recordIndex], content, cutLimits, options.MaxRecordHistory); err != nil {
			return err
		}
		if (r.Coordinator != nil) != (coordinatorReservations[r.ReservationID] != "") || r.Coordinator != nil && r.Kind != coordinatorReservations[r.ReservationID] {
			return checkpointFailure(errCheckpointInvalid, "document_coordinator_reservation", nil)
		}
		if r.Coordinator != nil && r.Coordinator.Incomplete {
			return checkpointFailure(errCheckpointInvalid, "coordinator_incomplete", nil)
		}
		if err := checkpointValidateCoordinator(r, d.Journal.Records[:recordIndex], cutLimits, options.MaxRecordHistory); err != nil {
			return err
		}
		if (r.StatusPolicy != nil) != statusReservations[r.ReservationID] {
			return checkpointFailure(errCheckpointInvalid, "document_status_reservation", nil)
		}
		if r.StatusPolicy != nil && r.StatusPolicy.Incomplete {
			return checkpointFailure(errCheckpointInvalid, "status_incomplete", nil)
		}
		if err := checkpointValidateStatusPolicy(r, d.Journal.Records[:recordIndex], content, options.MaxRecordHistory); err != nil {
			return err
		}
		next, err := checkpointJournalNext(position, r.Mutation)
		if err != nil {
			return err
		}
		if r.Before != position || r.After != next || r.Sequence != next.JournalSequence {
			return checkpointFailure(errCheckpointInvalid, "document_journal_position", nil)
		}
		raw, err := json.Marshal(r)
		if err != nil || uint64(len(raw)) > options.MaxRecordBytes {
			return checkpointFailure(errCheckpointLimit, "document_journal_bytes", nil)
		}
		cost := checkpointJournalBudget{Entries: 1, Bytes: uint64(len(raw)), History: uint64(len(r.Changes))}
		if r.ReplacementPreparation != nil {
			cost.History++
			if r.Kind != "replacement_request" {
				cost.Physical++
			}
			x, err := checkpointBuildIdentityIndex(rows, content, cutLimits, trusted)
			if err != nil {
				return err
			}
			if !checkpointReplacementPreparationGraph(r.ReplacementPreparation, x) {
				return checkpointFailure(errCheckpointInvalid, "replacement_identity", nil)
			}
			if !checkpointReplacementCommitGraph(r.ReplacementPreparation, x, history) {
				return checkpointFailure(errCheckpointInvalid, "replacement_commit_identity", nil)
			}
		}
		if r.Supervisor != nil {
			cost.History++
			x, err := checkpointBuildIdentityIndex(rows, content, cutLimits, trusted)
			if err != nil {
				return err
			}
			if !checkpointSupervisorGraph(r.Supervisor, x) {
				return checkpointFailure(errCheckpointInvalid, "supervisor_identity", nil)
			}
		}
		if r.StatusPolicy != nil {
			cost.History++
			if !checkpointOneOf(r.StatusPolicy.Phase, "finalized", "published", "overflow") {
				cost.Physical++
			}
		}
		if r.Native != nil || r.Callback != nil {
			cost.Physical++
			cost.History++
			x, err := checkpointBuildIdentityIndex(rows, content, cutLimits, trusted)
			if err != nil {
				return err
			}
			if !checkpointCallbackGraph(r.Callback, x, nativeTasks) {
				return checkpointFailure(errCheckpointInvalid, "document_callback_identity", nil)
			}
			if !checkpointNativeGraph(r.Native, x) {
				return checkpointFailure(errCheckpointInvalid, "document_native_identity", nil)
			}
			if r.Native != nil {
				if p := r.Native.Physical; p.TaskID != "" {
					nativeTasks[p.TaskID] = checkpointNativeBinding(p)
				}
			}
		}
		if r.Coordinator != nil {
			cost.History++
			if r.Coordinator.Physical != nil {
				cost.Physical++
			}
			x, err := checkpointBuildIdentityIndex(rows, content, cutLimits, trusted)
			if err != nil {
				return err
			}
			if !checkpointCoordinatorGraph(r.Coordinator, x, d.Journal.Records[:recordIndex]) {
				return checkpointFailure(errCheckpointInvalid, "document_coordinator_identity", nil)
			}
		}
		if r.PeerDecision != nil || r.DeliveryEvent != nil {
			cost.History++
			if r.DeliveryEvent != nil {
				cost.Physical++
			}
			x, err := checkpointBuildIdentityIndex(rows, content, cutLimits, trusted)
			if err != nil {
				return err
			}
			if !checkpointPeerGraph(r, x, d.Journal.Records[:recordIndex]) {
				return checkpointFailure(errCheckpointInvalid, "delivery_source", nil)
			}
		}
		historyBytes += cost.Bytes
		if err := charge(cost.Bytes); err != nil {
			return err
		}
		if err := charge(rowsBytes); err != nil {
			return err
		}
		// The previous prefix is already validated and immutable. Rebuild its
		// index only when this entry actually cites historical references.
		if len(r.References) > 0 {
			x, err := checkpointBuildIdentityIndex(rows, content, cutLimits, trusted)
			if err != nil {
				return err
			}
			for _, ref := range r.References {
				if !x.reference(ref) {
					return checkpointFailure(errCheckpointInvalid, "document_historical_reference", nil)
				}
			}
		}
		if _, exists := active[r.ReservationID]; !exists {
			allowance := max(uint64(1), allowances[r.ReservationID])
			if countClaims[r.ReservationID] {
				allowance++
			}
			if allowance > options.MaxRecordHistory-held {
				return checkpointFailure(errCheckpointLimit, "document_terminal_history", nil)
			}
			active[r.ReservationID] = allowance
			held += allowance
		} else if countClaims[r.ReservationID] && !r.Terminal && active[r.ReservationID] > 1 {
			active[r.ReservationID]--
			held--
		}
		if !checkpointJournalHistoryFits(rows, held, options.MaxRecordHistory) {
			return checkpointFailure(errCheckpointLimit, "document_terminal_history", nil)
		}
		if r.Terminal {
			held -= active[r.ReservationID]
			delete(active, r.ReservationID)
		}
		result, err := checkpointJournalApply(rows, r.Changes, options.MaxRecordHistory, r.Recovery != nil)
		if err != nil {
			return err
		}
		if !checkpointOwnershipGraph(r, d.Journal.Records[:recordIndex]) {
			return checkpointFailure(errCheckpointInvalid, "ownership_native_identity", nil)
		}
		if !checkpointStatusGraph(r.StatusPolicy, result, d.Journal.Records[:recordIndex]) {
			return checkpointFailure(errCheckpointInvalid, "status_identity", nil)
		}
		if !checkpointJournalHistoryFits(result, held, options.MaxRecordHistory) {
			return checkpointFailure(errCheckpointLimit, "document_terminal_history", nil)
		}
		var resultBytes uint64
		for _, row := range result {
			key := checkpointReference{row.Kind, row.ID, row.Version}
			var size uint64
			if old, ok := history[key]; ok && checkpointSameRecord(old, row) {
				size = sizes[key]
			}
			var err error
			if size == 0 {
				size, err = checkpointGraphRecordBytes(row)
			}
			if err != nil || size > uint64(cutLimits.MaxBytes)-resultBytes {
				return checkpointFailure(errCheckpointLimit, "document_cut_bytes", nil)
			}
			resultBytes += size
		}
		if err := charge(resultBytes); err != nil {
			return err
		}
		if err := checkpointValidateRecordCutCached(result, content, cutLimits, trusted, d.Journal.Records[:recordIndex]...); err != nil {
			return err
		}
		for _, c := range r.Changes {
			var task string
			var binding checkpointTaskBinding
			if a := c.After.Assignment; a != nil {
				task, binding = a.TaskID, checkpointTaskBinding{a.WorkID, checkpointRecipient{a.Participant, a.AgentID, a.AssignmentID, a.Epoch}}
			}
			if p := c.After.Physical; p != nil && p.Kind == "native" {
				task, binding = p.TaskID, checkpointNativeBinding(*p)
			}
			if original, ok := nativeTasks[task]; ok && original != binding {
				return checkpointFailure(errCheckpointInvalid, "document_native_task_binding", nil)
			}
			if !r.Terminal && c.After.Version >= options.MaxRecordHistory {
				return checkpointFailure(errCheckpointLimit, "document_terminal_history", nil)
			}
			if c.After.Physical != nil || c.After.Effect != nil && c.After.Effect.OwnershipRevision != 0 {
				cost.Physical++
			}
		}
		var ok bool
		used, ok = checkpointBudgetAdd(used, cost)
		if !ok || !checkpointBudgetFits(used, options.capacity()) {
			return checkpointFailure(errCheckpointLimit, "document_usage", nil)
		}
		consumed[r.ReservationID], ok = checkpointBudgetAdd(consumed[r.ReservationID], cost)
		if !ok {
			return checkpointFailure(errCheckpointLimit, "document_consumed", nil)
		}
		// Only validated prefixes enter this local immutable-payload index. Its
		// distinct versions cannot exceed accepted Used.History (already bounded).
		// Candidate rows must never certify their own historical eligibility.
		for _, c := range r.Changes {
			row := *c.After
			if c.Before != nil {
				old := c.Before
				delete(sizes, checkpointReference{old.Kind, old.ID, old.Version})
			}
			size, _ := checkpointGraphRecordBytes(row)
			sizes[checkpointReference{row.Kind, row.ID, row.Version}] = size
			history[checkpointReference{row.Kind, row.ID, row.Version}] = row
		}
		ids[r.ID], transactions[r.TransactionID], finished[r.ReservationID] = true, true, r.Terminal
		rows, rowsBytes, position = result, resultBytes, next
	}
	peerHistory := slices.ContainsFunc(d.Records, func(row checkpointStateRecord) bool {
		return row.Policy != nil && row.Policy.Configuration != nil && row.Policy.Configuration.PeerProposalHistory
	})
	if recovered != (foundRecovery || peerHistory) {
		return checkpointFailure(errCheckpointInvalid, "recovery_feature", nil)
	}
	if position != d.Position || used != d.Journal.Used || validation != d.Journal.ValidationUsed {
		return checkpointFailure(errCheckpointInvalid, "document_usage_or_position", nil)
	}
	var reserved checkpointJournalBudget
	var validationReserved, finalHeld uint64
	seen := map[string]bool{}
	ownershipHistory := slices.ContainsFunc(d.Records, checkpointOwnsTaskHistory)
	for i, r := range d.Journal.Reservations {
		if kind := peerReservations[r.ID]; kind != "" && kind != r.Kind || kind == "" && checkpointOneOf(r.Kind, "peer_decision", "delivery") && r.Consumed.Entries > 0 {
			return checkpointFailure(errCheckpointInvalid, "document_delivery_reservation", nil)
		}
		if !checkpointRecordLabel(r.ID) || !checkpointRecordLabel(r.Kind) || seen[r.ID] || i > 0 && d.Journal.Reservations[i-1].ID >= r.ID || r.Cancelled || r.Consumed != consumed[r.ID] || !r.Accepted && r.Consumed != (checkpointJournalBudget{}) || r.Consumed.Entries == 0 && (r.Normal.Entries == 0 || r.Normal.Bytes == 0) {
			return checkpointFailure(errCheckpointInvalid, "document_reservation", nil)
		}
		seen[r.ID] = true
		if r.Terminal.Entries > options.MaxRecordHistory-finalHeld {
			return checkpointFailure(errCheckpointLimit, "document_terminal_history", nil)
		}
		finalHeld += r.Terminal.Entries
		expectedAcceptance := uint64(0)
		if countClaims[r.ID] && !finished[r.ID] && r.Normal.Entries > 0 {
			expectedAcceptance = checkpointTerminalValidation(r.Kind, options)
			if finalHeld == options.MaxRecordHistory {
				return checkpointFailure(errCheckpointLimit, "document_terminal_history", nil)
			}
			finalHeld++
		}
		if r.AcceptanceValidation != expectedAcceptance {
			return checkpointFailure(errCheckpointInvalid, "document_protected_acceptance", nil)
		}
		normalTerminal, ok := checkpointBudgetAdd(r.Normal, r.Terminal)
		if !ok {
			return checkpointFailure(errCheckpointLimit, "document_reservation_budget", nil)
		}
		reserved, ok = checkpointBudgetAdd(reserved, normalTerminal)
		if !ok {
			return checkpointFailure(errCheckpointLimit, "document_reserved", nil)
		}
		expectedTerminal := checkpointTerminalValidation(r.Kind, options)
		if !sharded && r.Kind == "limit_claim" {
			expectedTerminal = 3*options.MaxBytes + options.MaxRecordBytes
		}
		if finished[r.ID] {
			if !r.Accepted || normalTerminal != (checkpointJournalBudget{}) || r.TerminalValidation != 0 {
				return checkpointFailure(errCheckpointInvalid, "document_terminal_reservation", nil)
			}
		} else if r.Terminal.Entries == 0 || r.Terminal.Bytes == 0 || (r.TerminalValidation != expectedTerminal && (ownershipHistory || r.TerminalValidation != checkpointLegacyTerminalValidation(r.Kind, options))) {
			return checkpointFailure(errCheckpointInvalid, "document_protected_terminal", nil)
		}
		if r.TerminalValidation > options.MaxValidationBytes-validationReserved || r.AcceptanceValidation > options.MaxValidationBytes-validationReserved-r.TerminalValidation {
			return checkpointFailure(errCheckpointLimit, "document_validation_reserved", nil)
		}
		validationReserved += r.TerminalValidation + r.AcceptanceValidation
	}
	for id := range consumed {
		if !seen[id] {
			return checkpointFailure(errCheckpointInvalid, "document_missing_reservation", nil)
		}
	}
	if !checkpointJournalHistoryFits(rows, finalHeld, options.MaxRecordHistory) {
		return checkpointFailure(errCheckpointLimit, "document_terminal_history", nil)
	}
	all, ok := checkpointBudgetAdd(used, reserved)
	if !ok || !checkpointBudgetFits(all, options.capacity()) || reserved != d.Journal.Reserved || validationReserved != d.Journal.ValidationReserved || validationReserved > options.MaxValidationBytes-validation {
		return checkpointFailure(errCheckpointInvalid, "document_capacity", nil)
	}
	// Order is part of the closed history's deterministic projection.
	if !reflect.DeepEqual(rows, d.Records) {
		return checkpointFailure(errCheckpointInvalid, "document_final_cut", nil)
	}
	var genesis, lifecycle bool
	for _, r := range rows {
		if r.Genesis != nil {
			genesis = r.Genesis.OriginID == d.OriginID && r.Genesis.CollaborationID == d.CollaborationID
		}
		if r.Lifecycle != nil {
			lifecycle = reflect.DeepEqual(*r.Lifecycle, d.Lifecycle)
		}
	}
	if !genesis || !lifecycle {
		return checkpointFailure(errCheckpointInvalid, "document_owner_roots", nil)
	}
	if approved != outputs {
		return checkpointFailure(errCheckpointInvalid, "delivery_outputs", nil)
	}
	return nil
}
