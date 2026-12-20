package agents

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"sync"
)

// This inert owner has no persistence or runtime hooks. A caller stages, then
// acquires a journal transaction under its original owner locks before mutation.
// Commit performs no callbacks; stale stages fail before owner mutation.
type checkpointJournal struct {
	decisionBatch       *checkpointDecisionBatch                      // Detached coordinator cut only.
	replacementBatch    *checkpointReplacementBatch                   // Only detached replacement staging.
	transientValidation uint64                                        // Detached batch containers, excluded from persisted usage.
	producerMu          sync.Mutex                                    // Serializes native producer staging; never encloses host callbacks.
	history             map[checkpointReference]checkpointStateRecord // Immutable payloads bounded by cumulative Used.History.
	rowBytes            map[checkpointReference]uint64                // Validated current-row sizes; historical misses are recomputed.
	readers             uint64                                        // Active stage snapshots retain their immutable history maps.
	mu                  sync.Mutex
	snapshot            checkpointJournalSnapshot
	rows                []checkpointStateRecord
	reservations        map[string]checkpointJournalReservationRecord
	ids                 map[[2]string]bool
	next                uint64
	terminalHistory     uint64 // Remaining terminal entries held against every row.
}

type checkpointJournalStage struct {
	journal    *checkpointJournal
	record     checkpointJournalRecord
	rows       []checkpointStateRecord
	cost       checkpointJournalBudget
	validation uint64
}

// Subtract transient storage after adding only the selected owner's protected
// credit. Normal admissions cannot borrow another accepted owner's allowance.
func (j *checkpointJournal) validationAvailable(terminal string, acceptance ...bool) uint64 {
	n := j.snapshot.Options.MaxValidationBytes - j.snapshot.ValidationUsed - j.snapshot.ValidationReserved
	if terminal != "" {
		if len(acceptance) > 0 && acceptance[0] {
			n += j.reservations[terminal].AcceptanceValidation
		} else {
			n += j.reservations[terminal].TerminalValidation
		}
	}
	if j.transientValidation > n {
		return 0
	}
	return n - j.transientValidation
}

func newCheckpointJournal(origin string, options checkpointJournalOptions) (*checkpointJournal, error) {
	options, err := options.normalized()
	if err != nil {
		return nil, err
	}
	if !checkpointRecordLabel(origin) {
		return nil, checkpointFailure(errCheckpointInvalid, "journal_origin", nil)
	}
	return &checkpointJournal{snapshot: checkpointJournalSnapshot{OriginID: origin, Options: options}, reservations: map[string]checkpointJournalReservationRecord{}, ids: map[[2]string]bool{}, history: map[checkpointReference]checkpointStateRecord{}, rowBytes: map[checkpointReference]uint64{}}, nil
}

func checkpointBudgetAdd(a, b checkpointJournalBudget) (checkpointJournalBudget, bool) {
	x, y := []*uint64{&a.Entries, &a.Bytes, &a.History, &a.Physical}, []uint64{b.Entries, b.Bytes, b.History, b.Physical}
	for i := range x {
		if y[i] > ^uint64(0)-*x[i] {
			return checkpointJournalBudget{}, false
		}
		*x[i] += y[i]
	}
	return a, true
}
func checkpointBudgetFits(a, b checkpointJournalBudget) bool {
	return a.Entries <= b.Entries && a.Bytes <= b.Bytes && a.History <= b.History && a.Physical <= b.Physical
}
func checkpointBudgetSubtract(a, b checkpointJournalBudget) checkpointJournalBudget {
	return checkpointJournalBudget{a.Entries - b.Entries, a.Bytes - b.Bytes, a.History - b.History, a.Physical - b.Physical}
}

func checkpointJournalHistoryFits(rows []checkpointStateRecord, held, limit uint64) bool {
	if held > limit {
		return false
	}
	for _, row := range rows {
		if row.Version > limit-held {
			return false
		}
	}
	return true
}

func (j *checkpointJournal) reserve(kind string, normal, terminal checkpointJournalBudget) (string, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !checkpointRecordLabel(kind) || normal.Entries == 0 || terminal.Entries == 0 || normal.Bytes == 0 || terminal.Bytes == 0 {
		return "", checkpointFailure(errCheckpointInvalid, "journal_reservation", nil)
	}
	total, ok := checkpointBudgetAdd(normal, terminal)
	reserved, ok2 := checkpointBudgetAdd(j.snapshot.Reserved, total)
	all, ok3 := checkpointBudgetAdd(j.snapshot.Used, reserved)
	// Every accepted action retains enough prefix-validation capacity for one
	// maximally sized terminal record and both complete original/candidate cuts.
	validation := checkpointTerminalValidation(kind, j.snapshot.Options)
	acceptance := uint64(0)
	if kind == "limit_claim" {
		acceptance = validation
	}
	terminalHistory := j.terminalHistory + terminal.Entries
	if acceptance > 0 {
		terminalHistory++
	}
	if !ok || !ok2 || !ok3 || !checkpointBudgetFits(all, j.snapshot.Options.capacity()) || terminalHistory < j.terminalHistory || !checkpointJournalHistoryFits(j.rows, terminalHistory, j.snapshot.Options.MaxRecordHistory) || uint64(len(j.reservations)) >= j.snapshot.Options.MaxReservations || j.next == ^uint64(0) || validation+acceptance > j.validationAvailable("") {
		return "", checkpointFailure(errCheckpointLimit, "journal_capacity", nil)
	}
	j.next++
	id := "reservation-" + strconv.FormatUint(j.next, 10)
	j.reservations[id] = checkpointJournalReservationRecord{ID: id, Kind: kind, Normal: normal, Terminal: terminal, TerminalValidation: validation, AcceptanceValidation: acceptance}
	j.snapshot.Reserved = reserved
	j.snapshot.ValidationReserved += validation + acceptance
	j.terminalHistory = terminalHistory
	return id, nil
}

func (j *checkpointJournal) accept(id string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	r, ok := j.reservations[id]
	if !ok || r.Normal.Entries+r.Terminal.Entries == 0 {
		return checkpointFailure(errCheckpointConflict, "journal_reservation", nil)
	}
	r.Accepted = true
	j.reservations[id] = r
	return nil
}

func (j *checkpointJournal) cancel(id string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	r, ok := j.reservations[id]
	if !ok || r.Accepted {
		return checkpointFailure(errCheckpointConflict, "journal_cancel", nil)
	}
	total, _ := checkpointBudgetAdd(r.Normal, r.Terminal)
	j.snapshot.Reserved = checkpointBudgetSubtract(j.snapshot.Reserved, total)
	j.snapshot.ValidationReserved -= r.TerminalValidation + r.AcceptanceValidation
	j.terminalHistory -= r.Terminal.Entries
	if r.AcceptanceValidation > 0 {
		j.terminalHistory--
	}
	// Rejected provisional actions create no accepted history or tombstone.
	delete(j.reservations, id)
	return nil
}

func checkpointJournalNext(before checkpointPosition, mutation string) (checkpointPosition, error) {
	after := before
	if before.JournalSequence == ^uint64(0) || !checkpointOneOf(mutation, "audit", "logical", "physical", "mixed") {
		return after, checkpointFailure(errCheckpointLimit, "journal_position", nil)
	}
	after.JournalSequence++
	if mutation == "logical" || mutation == "mixed" {
		if after.Revision == ^uint64(0) {
			return after, checkpointFailure(errCheckpointLimit, "journal_revision", nil)
		}
		after.Revision++
	}
	if mutation == "physical" || mutation == "mixed" {
		if after.PhysicalVersion == ^uint64(0) {
			return after, checkpointFailure(errCheckpointLimit, "journal_physical", nil)
		}
		after.PhysicalVersion++
	}
	return after, nil
}

// After semantic completion, publication and physical settlement can evolve.
// Explicit recovery may also narrow original lifetime bounds; result,
// attribution and error remain frozen.
func checkpointTerminalCompatible(before, after checkpointStateRecord, recovery ...bool) bool {
	if before.Kind != after.Kind || !checkpointRecordVariantValid(before) || !checkpointRecordVariantValid(after) {
		return false
	}
	if !checkpointLivenessCompatible(before.Timer, after.Timer) || !checkpointOwnershipCompatible(before, after) {
		return false
	}
	if a, b := before.Proposal, after.Proposal; a != nil && b != nil && a.Route != nil {
		if b.Route == nil || a.Route.State != "pending" || b.Route.State == "pending" {
			return false
		}
		x, y, state := *a, *b, *b.Route
		state.State, state.Error = a.Route.State, a.Route.Error
		y.Route = &state
		return reflect.DeepEqual(x, y)
	}
	// Participant and supervisor lease revisions have independent namespaces.
	// Only an explicit retired-to-current boundary can establish a new role.
	if a, b := before.Participant, after.Participant; a != nil && b != nil && a.Role != b.Role && !(a.Retired && b.Current) {
		return false
	}
	if before.Work != nil && checkpointOneOf(before.Work.State, "completed", "failed", "cancelled") {
		a, b := *before.Work, *after.Work
		if len(recovery) > 0 && recovery[0] && checkpointRecoveryWorkBounds(a, b) {
			a.Deadline, a.TimeoutNanoseconds, a.MaxNativeAttempts, a.MaxRepairsPerRoot = b.Deadline, b.TimeoutNanoseconds, b.MaxNativeAttempts, b.MaxRepairsPerRoot
		}
		if a.Settled && !b.Settled || b.OwnerRevision < a.OwnerRevision || checkpointOneOf(a.Publication, "published", "overflow") && a.Publication != b.Publication || a.Publication == "pending" && b.Publication == "not_ready" {
			return false
		}
		a.Settled, b.Settled, a.Publication, b.Publication, a.OwnerRevision, b.OwnerRevision = false, false, "", "", 0, 0
		return reflect.DeepEqual(a, b)
	}
	if before.Money != nil && before.Money.Phase == "observed" {
		a, b := *before.Money, *after.Money
		a.LedgerPersistence, b.LedgerPersistence = "", ""
		return reflect.DeepEqual(a, b)
	}
	if before.Physical != nil && before.Physical.Returned {
		if !after.Physical.Returned || before.Physical.Error != after.Physical.Error || before.Physical.Settled && !after.Physical.Settled {
			return false
		}
		a, b := *before.Physical, *after.Physical
		// Unknown attribution can arrive late; a known owner's evidence cannot change.
		for _, pair := range [][2]any{{a.WorkID, b.WorkID}, {a.AssignmentID, b.AssignmentID}, {a.Participant, b.Participant}, {a.AgentID, b.AgentID}, {a.TaskID, b.TaskID}, {a.Epoch, b.Epoch}, {a.Owner, b.Owner}, {a.Kind, b.Kind}, {a.Generation, b.Generation}} {
			if !reflect.ValueOf(pair[0]).IsZero() && pair[0] != pair[1] {
				return false
			}
		}
		if a.Retired && !b.Retired || a.Invalidated && !b.Invalidated || a.ProtocolReleased && !b.ProtocolReleased || a.InvocationKnown && (!b.InvocationKnown || a.Invoked != b.Invoked) || a.Acceptance != "unknown" && a.Acceptance != b.Acceptance || a.Accounting != "unknown" && a.Accounting != b.Accounting && (a.Accounting != "pending" || b.Accounting != "observed") || a.Effects == "settled" && b.Effects != "settled" {
			return false
		}
		a.Retired, b.Retired = false, false
		return !a.Settled || reflect.DeepEqual(a, b)
	}
	if before.Replacement != nil && checkpointOneOf(before.Replacement.State, "committed", "rejected", "expired", "cancelled") {
		a, b := *before.Replacement, *after.Replacement
		if a.FactoryReturned && (!b.FactoryReturned || a.FactoryError != b.FactoryError) || a.Validated && !b.Validated || a.CandidateAgentID != b.CandidateAgentID && (a.FactoryReturned || !b.FactoryReturned || a.CandidateAgentID != "") {
			return false
		}
		a.FactoryReturned, b.FactoryReturned, a.Validated, b.Validated = false, false, false, false
		a.FactoryError, b.FactoryError = checkpointSafeError{}, checkpointSafeError{}
		a.CandidateAgentID, b.CandidateAgentID = "", ""
		return reflect.DeepEqual(a, b)
	}
	if before.Fence != nil && before.Fence.Reconciled {
		a, b := *before.Fence, *after.Fence
		// The owner appends unique task IDs even after logical reconciliation.
		if a.PhysicalSettled && !b.PhysicalSettled || len(b.TaskIDs) < len(a.TaskIDs) || !slices.Equal(a.TaskIDs, b.TaskIDs[:len(a.TaskIDs)]) {
			return false
		}
		a.PhysicalSettled, b.PhysicalSettled, a.TaskIDs, b.TaskIDs = false, false, nil, nil
		return reflect.DeepEqual(a, b)
	}
	if a, b := before.Metadata, after.Metadata; a != nil && b != nil && b.Revision < a.Revision {
		return false
	}
	if a, b := before.Group, after.Group; a != nil && b != nil && b.Revision < a.Revision {
		return false
	}
	if a, b := before.Grant, after.Grant; a != nil && b != nil && a.ID != "" {
		if a.ID != b.ID || a.Kind != b.Kind || a.Participant != b.Participant && !(a.Kind == "operation" && a.State == "revoked" && b.LeaseRevision > a.LeaseRevision) || a.AgentID != b.AgentID || b.Uses < a.Uses {
			return false
		}
		if a.Kind == "operation" {
			if b.GrantRevision == a.GrantRevision && !slices.Equal(a.Operations, b.Operations) {
				return false
			}
			if b.GrantRevision < a.GrantRevision || b.LeaseRevision < a.LeaseRevision {
				return false
			}
		} else {
			x, y := *a, *b
			x.State, y.State = "", ""
			x.Uses, y.Uses = 0, 0
			x.Remaining, y.Remaining = 0, 0
			if !reflect.DeepEqual(x, y) || b.Remaining > a.Remaining || b.Remaining != a.Remaining && (a.Remaining-b.Remaining != 1 || b.Uses != a.Uses+1) {
				return false
			}
		}
	}
	if before.Profile != nil && before.Profile.OriginalRevision != 0 {
		a, b := before.Profile, after.Profile
		if b == nil || a.Kind != b.Kind || a.WorkID != b.WorkID || a.StageID != b.StageID || a.AssignmentID != b.AssignmentID || a.Epoch != b.Epoch || a.OriginalRevision != b.OriginalRevision || a.GraphRevision != b.GraphRevision || !reflect.DeepEqual(a.Scope, b.Scope) || !reflect.DeepEqual(a.SourceIDs, b.SourceIDs) || !reflect.DeepEqual(a.Dependencies, b.Dependencies) {
			return false
		}
	}
	immutable := before.Grant != nil && before.Grant.Kind != "operation" && !checkpointOneOf(before.Grant.State, "requested", "approved", "active") || before.Proposal != nil || before.Report != nil || before.Genesis != nil || before.Dependency != nil || before.Status != nil && before.Status.State != "pending" || before.Lifecycle != nil && before.Lifecycle.Done && before.Lifecycle.Incarnation == after.Lifecycle.Incarnation || before.Decision != nil && !(checkpointOneOf(before.Decision.State, "pending", "validating", "repairing", "preparing") || before.Decision.Kind == "request" && before.Decision.State == "repair") || before.Profile != nil && !checkpointOneOf(before.Profile.Phase, "declared", "pending") || before.Delivery != nil && before.Delivery.Settled || before.Effect != nil && before.Effect.Settled
	if immutable {
		a, b := before, after
		a.Version, b.Version = 0, 0
		return reflect.DeepEqual(a, b)
	}
	return true
}

func checkpointJournalApply(rows []checkpointStateRecord, changes []checkpointJournalChange, maxHistory uint64, recovery ...bool) ([]checkpointStateRecord, error) {
	result := make([]checkpointStateRecord, len(rows))
	copy(result, rows)
	if len(changes) == 0 {
		return result, nil
	}
	current, changed := make(map[[2]string]int, len(rows)), map[[2]string]bool{}
	for i, row := range rows {
		current[[2]string{row.Kind, row.ID}] = i
	}
	for _, c := range changes {
		if c.After == nil { // Historical owner identities are never erased.
			return nil, checkpointFailure(errCheckpointInvalid, "journal_delete", nil)
		}
		key := [2]string{c.After.Kind, c.After.ID}
		i, exists := current[key]
		if changed[key] || c.After.Version > maxHistory || exists != (c.Before != nil) || !exists && c.After.Version != 1 || exists && (rows[i].Version == ^uint64(0) || c.After.Version != rows[i].Version+1 || !reflect.DeepEqual(rows[i], *c.Before) || !checkpointTerminalCompatible(rows[i], *c.After, recovery...)) {
			return nil, checkpointFailure(errCheckpointConflict, "journal_change", nil)
		}
		changed[key] = true
		if exists {
			result[i] = *c.After
		} else {
			result = append(result, *c.After)
		}
	}
	return result, nil
}

func (j *checkpointJournal) stage(id string, record checkpointJournalRecord) (*checkpointJournalStage, error) {
	j.mu.Lock()
	reservation, exists := j.reservations[id]
	before, options, rows, terminalHistory, history := j.snapshot.Position, j.snapshot.Options, j.rows, j.terminalHistory, j.history
	previous, historyBytes := j.snapshot.Records, j.snapshot.Used.Bytes
	sizes := j.rowBytes
	j.readers++
	terminal := ""
	if record.Terminal {
		terminal = id
	} else if reservation.Accepted && reservation.AcceptanceValidation > 0 {
		terminal = id
	}
	validationAvailable := j.validationAvailable(terminal, !record.Terminal)
	j.mu.Unlock()
	defer func() { j.mu.Lock(); j.readers--; j.mu.Unlock() }()
	if !exists || reservation.Normal.Entries+reservation.Terminal.Entries == 0 || record.Before != before {
		return nil, checkpointFailure(errCheckpointConflict, "journal_stage", nil)
	}
	record.ReservationID = id
	if record.ReplacementBatch != nil && !reflect.DeepEqual(record.ReplacementBatch, j.replacementBatch) {
		return nil, checkpointFailure(errCheckpointInvalid, "replacement_batch_owner", nil)
	}
	// The journal owns interval metadata, including direct observer writers.
	record.ReplacementBatch = j.replacementBatch
	if record.DecisionBatch != nil && !reflect.DeepEqual(record.DecisionBatch, j.decisionBatch) {
		return nil, checkpointFailure(errCheckpointInvalid, "decision_batch_owner", nil)
	}
	record.DecisionBatch = j.decisionBatch
	copy, err := checkpointCopyData(record, options.MaxRecordBytes)
	if err != nil {
		return nil, err
	}
	record = copy
	if (reservation.Kind == "liveness_handler") != (record.Kind == "liveness_handler") {
		return nil, checkpointFailure(errCheckpointInvalid, "handler_reservation", nil)
	}
	if !checkpointOptionalLabel(record.CapabilityDecisionID) || !checkpointRecordLabel(record.ID) || !checkpointRecordLabel(record.TransactionID) || !checkpointRecordLabel(record.Owner) || !checkpointRecordLabel(record.Kind) || !checkpointOptionalLabel(record.RequestID) || !checkpointOptionalLabel(record.RootID) || !checkpointOptionalLabel(record.ParentID) || !record.Error.valid() || !checkpointOneOf(record.Disposition, "applied", "rejected", "stale", "conflict", "observed") || record.Mutation == "audit" && len(record.Changes) != 0 {
		return nil, checkpointFailure(errCheckpointInvalid, "journal_record", nil)
	}
	if err := checkpointLivenessHistory(record, previous); err != nil {
		return nil, err
	}
	if err := checkpointValidateReplacementPreparation(record, previous, options.Content, checkpointReadLimits{MaxRecords: options.MaxHistory}, options.MaxRecordHistory); err != nil {
		return nil, err
	}
	if err := checkpointValidateSupervisor(record, previous, options.MaxRecordHistory); err != nil {
		return nil, err
	}
	if err := checkpointValidateDelivery(record, previous, options.Content, checkpointReadLimits{MaxBytes: int64(options.MaxBytes), MaxRecords: options.MaxEntries}, options.MaxRecordHistory); err != nil {
		return nil, err
	}
	if err := checkpointValidateNative(record, previous, options.Content, checkpointReadLimits{MaxBytes: int64(options.MaxBytes), MaxRecords: options.MaxEntries}, options.MaxRecordHistory); err != nil {
		return nil, err
	}
	if err := checkpointValidateCallback(record, previous, options.Content, checkpointReadLimits{MaxBytes: int64(options.MaxBytes), MaxRecords: options.MaxEntries}, options.MaxRecordHistory); err != nil {
		return nil, err
	}
	if err := checkpointValidateDispositions(record, previous, checkpointReadLimits{MaxBytes: int64(options.MaxBytes), MaxRecords: options.MaxHistory, MaxValidationBytes: options.MaxValidationBytes}); err != nil {
		return nil, err
	}
	if err := checkpointValidateRecovery(record, previous); err != nil {
		return nil, err
	}
	if err := checkpointValidateCoordinatorDecision(record, previous, options.Content); err != nil {
		return nil, err
	}
	if err := checkpointValidateCoordinator(record, previous, checkpointReadLimits{MaxRecords: options.MaxHistory}, options.MaxRecordHistory); err != nil {
		return nil, err
	}
	if err := checkpointValidateStatusPolicy(record, previous, options.Content, options.MaxRecordHistory); err != nil {
		return nil, err
	}
	record.After, err = checkpointJournalNext(before, record.Mutation)
	if err != nil {
		return nil, err
	}
	record.Sequence = record.After.JournalSequence
	// Scanner collections and strings are byte-bounded, independently of owner
	// row history. Content policy retains its stricter depth/field/privacy limits.
	l := checkpointReadLimits{MaxBytes: int64(options.MaxBytes), MaxStringBytes: int(options.MaxBytes), MaxDepth: 256, MaxRecords: max(options.MaxHistory, options.MaxRecordBytes), MaxValues: max(options.MaxHistory, options.MaxBytes), MaxValidationBytes: options.MaxValidationBytes}
	trusted := checkpointValidatedCut{history, sizes}
	x, err := checkpointBuildIdentityIndex(rows, options.Content, l, trusted)
	if err != nil {
		return nil, err
	}
	if !checkpointReplacementPreparationGraph(record.ReplacementPreparation, x) {
		return nil, checkpointFailure(errCheckpointInvalid, "replacement_identity", nil)
	}
	if !checkpointReplacementCommitGraph(record.ReplacementPreparation, x, history) {
		return nil, checkpointFailure(errCheckpointInvalid, "replacement_commit_identity", nil)
	}
	if !checkpointOwnershipGraph(record, previous) {
		return nil, checkpointFailure(errCheckpointInvalid, "ownership_native_identity", nil)
	}
	if !checkpointSupervisorGraph(record.Supervisor, x) {
		return nil, checkpointFailure(errCheckpointInvalid, "supervisor_identity", nil)
	}
	if !checkpointCoordinatorGraph(record.Coordinator, x, previous) {
		return nil, checkpointFailure(errCheckpointInvalid, "coordinator_identity", nil)
	}
	if !checkpointPeerGraph(record, x, previous) {
		return nil, checkpointFailure(errCheckpointInvalid, "delivery_source", nil)
	}
	for _, ref := range record.References {
		if !x.reference(ref) {
			return nil, checkpointFailure(errCheckpointInvalid, "journal_reference", nil)
		}
	}
	result, err := checkpointJournalApply(rows, record.Changes, options.MaxRecordHistory, record.Recovery != nil)
	if err != nil {
		return nil, err
	}
	if !checkpointStatusGraph(record.StatusPolicy, result, previous) {
		return nil, checkpointFailure(errCheckpointInvalid, "status_identity", nil)
	}
	// Unknown future row targets require every outstanding terminal slot.
	if record.Terminal {
		terminalHistory -= reservation.Terminal.Entries
	}
	if reservation.AcceptanceValidation > 0 && (record.Terminal || reservation.Accepted) {
		terminalHistory--
	}
	if !checkpointJournalHistoryFits(result, terminalHistory, options.MaxRecordHistory) {
		return nil, checkpointFailure(errCheckpointLimit, "journal_terminal_history", nil)
	}
	prefix := checkpointNeedsPrefix(record, rows)
	if prefix && historyBytes > validationAvailable {
		return nil, checkpointFailure(errCheckpointLimit, "journal_validation_bytes", nil)
	}
	if err := checkpointValidateRecordCutCached(result, options.Content, l, trusted, previous...); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(record)
	if err != nil || uint64(len(raw)) > options.MaxRecordBytes {
		return nil, checkpointFailure(errCheckpointLimit, "journal_record_bytes", nil)
	}
	cost := checkpointJournalBudget{Entries: 1, Bytes: uint64(len(raw)), History: uint64(len(record.Changes))}
	if (record.ReplacementPreparation != nil) != checkpointOneOf(reservation.Kind, "replacement_request", "replacement_factory", "replacement_validator") || record.ReplacementPreparation != nil && record.Kind != reservation.Kind {
		return nil, checkpointFailure(errCheckpointInvalid, "replacement_reservation", nil)
	}
	if record.ReplacementPreparation != nil {
		cost.History++
		if reservation.Kind != "replacement_request" {
			cost.Physical++
		}
	}
	if (record.Supervisor != nil) != (reservation.Kind == "supervisor") {
		return nil, checkpointFailure(errCheckpointInvalid, "supervisor_reservation", nil)
	}
	if record.Supervisor != nil {
		cost.History++
	}
	if (record.PeerDecision != nil) != (reservation.Kind == "peer_decision") || (record.DeliveryEvent != nil) != (reservation.Kind == "delivery") {
		return nil, checkpointFailure(errCheckpointInvalid, "delivery_reservation", nil)
	}
	if record.PeerDecision != nil || record.DeliveryEvent != nil {
		cost.History++
		if record.DeliveryEvent != nil {
			cost.Physical++
		}
	}
	if (record.Coordinator != nil) != checkpointOneOf(reservation.Kind, "coordinator_request", "coordinator_validator") || record.Coordinator != nil && reservation.Kind != record.Kind {
		return nil, checkpointFailure(errCheckpointInvalid, "coordinator_reservation", nil)
	}
	if record.Coordinator != nil {
		cost.History++
		if record.Coordinator.Physical != nil {
			cost.Physical++
		}
	}
	if (record.Callback != nil) != (reservation.Kind == "callback") {
		return nil, checkpointFailure(errCheckpointInvalid, "callback_reservation", nil)
	}
	if (record.StatusPolicy != nil) != (reservation.Kind == "status_policy") {
		return nil, checkpointFailure(errCheckpointInvalid, "status_reservation", nil)
	}
	if record.StatusPolicy != nil {
		cost.History++
		if !checkpointOneOf(record.StatusPolicy.Phase, "finalized", "published", "overflow") {
			cost.Physical++
		}
	}
	if record.Native != nil || record.Callback != nil {
		cost.History++
		cost.Physical++
	}
	validation := cost.Bytes + x.validationBytes
	if prefix {
		validation += historyBytes
	}
	for _, row := range result {
		size, _ := checkpointGraphRecordBytes(row)
		validation += size // Each cut has already passed MaxBytes.
	}
	for _, c := range record.Changes {
		if c.After.Physical != nil || c.After.Effect != nil && c.After.Effect.OwnershipRevision != 0 {
			cost.Physical++
		}
	}
	allowance := reservation.Normal
	if record.Terminal {
		allowance = reservation.Terminal
	}
	if !checkpointBudgetFits(cost, allowance) || uint64(len(history)) > options.MaxHistory-cost.History {
		return nil, checkpointFailure(errCheckpointLimit, "journal_stage_capacity", nil)
	}
	if (record.Native != nil) != (reservation.Kind == "native") {
		return nil, checkpointFailure(errCheckpointInvalid, "native_reservation", nil)
	}
	return &checkpointJournalStage{j, record, result, cost, validation}, nil
}

type checkpointJournalTransaction struct {
	journal            *checkpointJournal
	stage              *checkpointJournalStage
	reservation        checkpointJournalReservationRecord
	validationReserved uint64
}

// Acquire after the original owner locks and before changing that owner. Every
// fallible check completes here. The caller must commit or abort synchronously;
// no callback, SDK reentry, native execution or host wait belongs in this span.
func (j *checkpointJournal) transaction(stage *checkpointJournalStage) (*checkpointJournalTransaction, error) {
	return j.transactionClaim(stage, false)
}

// Claim provisional admission only after every fallible transaction check.
func (j *checkpointJournal) transactionClaim(stage *checkpointJournalStage, claim bool) (*checkpointJournalTransaction, error) {
	j.mu.Lock()
	fail := func(kind error, operation string) (*checkpointJournalTransaction, error) {
		j.mu.Unlock()
		return nil, checkpointFailure(kind, operation, nil)
	}
	if stage == nil || stage.journal != j || stage.record.Before != j.snapshot.Position || j.ids[[2]string{"record", stage.record.ID}] || j.ids[[2]string{"transaction", stage.record.TransactionID}] {
		return fail(errCheckpointConflict, "journal_append")
	}
	r, exists := j.reservations[stage.record.ReservationID]
	if !exists || !r.Accepted && !claim {
		return fail(errCheckpointConflict, "journal_acceptance")
	}
	remaining, validationReserved := r.Normal, j.snapshot.ValidationReserved
	terminalHistory := j.terminalHistory
	if stage.record.Terminal {
		remaining = r.Terminal
		validationReserved -= r.TerminalValidation
		terminalHistory -= r.Terminal.Entries
	}
	acceptance := r.AcceptanceValidation > 0 && (stage.record.Terminal || r.Accepted)
	if acceptance {
		validationReserved -= r.AcceptanceValidation
		terminalHistory--
	}
	validation := stage.validation
	if stage.record.Terminal && (r.Kind == "liveness" || r.Kind == "liveness_handler_ref") {
		validation += checkpointLivenessCopyBudget(j.snapshot.Options)
	}
	terminal := ""
	if stage.record.Terminal {
		terminal = r.ID
	} else if acceptance {
		terminal = r.ID
	}
	if !checkpointBudgetFits(stage.cost, remaining) || uint64(len(j.history)) > j.snapshot.Options.MaxHistory-stage.cost.History || !checkpointJournalHistoryFits(stage.rows, terminalHistory, j.snapshot.Options.MaxRecordHistory) || validation > j.validationAvailable(terminal, !stage.record.Terminal) {
		return fail(errCheckpointLimit, "journal_append_capacity")
	}
	r.Accepted = true
	return &checkpointJournalTransaction{j, stage, r, validationReserved}, nil
}

func (tx *checkpointJournalTransaction) abort() {
	if tx.journal != nil {
		tx.journal.mu.Unlock()
		tx.journal = nil
	}
}
func (tx *checkpointJournalTransaction) commit() {
	if tx.journal == nil {
		return
	}
	j, stage, r := tx.journal, tx.stage, tx.reservation
	history, sizes := j.history, j.rowBytes
	if j.readers > 0 {
		history, sizes = maps.Clone(history), maps.Clone(sizes)
	}
	for _, change := range stage.record.Changes {
		row := *change.After
		if change.Before != nil {
			old := change.Before
			delete(sizes, checkpointReference{old.Kind, old.ID, old.Version})
		}
		history[checkpointReference{row.Kind, row.ID, row.Version}] = row
		size, _ := checkpointGraphRecordBytes(row) // stage admitted this inert row's encoding.
		sizes[checkpointReference{row.Kind, row.ID, row.Version}] = size
	}
	j.history, j.rowBytes = history, sizes
	j.snapshot.Used, _ = checkpointBudgetAdd(j.snapshot.Used, stage.cost)
	r.Consumed, _ = checkpointBudgetAdd(r.Consumed, stage.cost)
	j.snapshot.Reserved = checkpointBudgetSubtract(j.snapshot.Reserved, stage.cost)
	if tx.validationReserved != j.snapshot.ValidationReserved && r.AcceptanceValidation > 0 {
		j.terminalHistory--
		r.AcceptanceValidation = 0
	}
	j.snapshot.ValidationReserved = tx.validationReserved
	if stage.record.Terminal {
		j.terminalHistory -= r.Terminal.Entries
		r.Terminal = checkpointBudgetSubtract(r.Terminal, stage.cost)
		release, _ := checkpointBudgetAdd(r.Normal, r.Terminal)
		j.snapshot.Reserved = checkpointBudgetSubtract(j.snapshot.Reserved, release)
		j.snapshot.ValidationReserved = tx.validationReserved
		r.Normal, r.Terminal, r.TerminalValidation = checkpointJournalBudget{}, checkpointJournalBudget{}, 0
	} else {
		r.Normal = checkpointBudgetSubtract(r.Normal, stage.cost)
	}
	j.snapshot.ValidationUsed += stage.validation
	j.reservations[r.ID] = r
	j.ids[[2]string{"record", stage.record.ID}], j.ids[[2]string{"transaction", stage.record.TransactionID}] = true, true
	j.snapshot.Position = stage.record.After
	j.snapshot.Records = append(j.snapshot.Records, stage.record)
	j.rows = stage.rows
	tx.abort()
}

func (j *checkpointJournal) append(stage *checkpointJournalStage) error {
	tx, err := j.transaction(stage)
	if err != nil {
		return err
	}
	tx.commit()
	return nil
}

func (j *checkpointJournal) read() (checkpointJournalSnapshot, []checkpointStateRecord, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	snapshot := j.snapshot
	snapshot.Reservations = make([]checkpointJournalReservationRecord, 0, len(j.reservations))
	for _, r := range j.reservations {
		snapshot.Reservations = append(snapshot.Reservations, r)
	}
	sort.Slice(snapshot.Reservations, func(i, k int) bool { return snapshot.Reservations[i].ID < snapshot.Reservations[k].ID })
	// Every retained record is already individually bounded; copying one at a
	// time avoids requiring JSON byte limits to equal Go struct storage sizes.
	result := make([]checkpointStateRecord, len(j.rows))
	for i, row := range j.rows {
		copy, err := checkpointCopyData(row, snapshot.Options.MaxRecordBytes)
		if err != nil {
			return checkpointJournalSnapshot{}, nil, err
		}
		result[i] = copy
	}
	snapshot.Records = make([]checkpointJournalRecord, len(j.snapshot.Records))
	for i, record := range j.snapshot.Records {
		copy, err := checkpointCopyData(record, snapshot.Options.MaxRecordBytes)
		if err != nil {
			return checkpointJournalSnapshot{}, nil, err
		}
		snapshot.Records[i] = copy
	}
	options, err := snapshot.Options.normalized()
	if err != nil {
		return checkpointJournalSnapshot{}, nil, err
	}
	snapshot.Options = options
	return snapshot, result, nil
}
