package agents

// Journal declarations describe bounded causal history, without an append engine.
type checkpointJournalBudget struct {
	Entries  uint64 `json:"entries"`
	Bytes    uint64 `json:"bytes"`
	History  uint64 `json:"history"`
	Physical uint64 `json:"physical"`
}

type checkpointJournalOptions struct {
	PolicyRequirements []CheckpointPolicyRequirement  `json:"policyRequirements"`
	MaxEntries         uint64                         `json:"maxEntries"`
	MaxBytes           uint64                         `json:"maxBytes"`
	MaxHistory         uint64                         `json:"maxHistory"`
	MaxPhysical        uint64                         `json:"maxPhysical"`
	MaxReservations    uint64                         `json:"maxReservations"`
	MaxRecordBytes     uint64                         `json:"maxRecordBytes"`
	MaxValidationBytes uint64                         `json:"maxValidationBytes"`
	MaxRecordHistory   uint64                         `json:"maxRecordHistory"`
	Content            checkpointContentConfiguration `json:"content"`
}

func (o checkpointJournalOptions) normalized() (checkpointJournalOptions, error) {
	if o.MaxValidationBytes == 0 {
		o.MaxValidationBytes = 64 << 30
	}
	if o.MaxValidationBytes > 1<<40 {
		return o, checkpointFailure(errCheckpointInvalid, "journal_validation_bytes", nil)
	}
	if o.MaxEntries == 0 {
		o.MaxEntries = 16384
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = 32 << 20
	}
	if o.MaxHistory == 0 {
		o.MaxHistory = 65536
	}
	if o.MaxPhysical == 0 {
		o.MaxPhysical = 16384
	}
	if o.MaxReservations == 0 {
		o.MaxReservations = 8192
	}
	if o.MaxRecordHistory == 0 {
		o.MaxRecordHistory = 128
	}
	if o.MaxRecordHistory > o.MaxHistory {
		return o, checkpointFailure(errCheckpointInvalid, "journal_record_history", nil)
	}
	if o.MaxRecordBytes == 0 {
		o.MaxRecordBytes = 64 << 10
	}
	if o.MaxEntries > 1<<20 || o.MaxBytes > 1<<30 || o.MaxHistory > 1<<24 || o.MaxPhysical > 1<<20 || o.MaxReservations > 1<<20 || o.MaxRecordBytes > o.MaxBytes || o.MaxRecordBytes < 1024 {
		return o, checkpointFailure(errCheckpointInvalid, "journal_bounds", nil)
	}
	var err error
	o.PolicyRequirements, err = checkpointNormalizeRequirements(o.PolicyRequirements)
	if err != nil {
		return o, err
	}
	c, err := o.Content.normalized()
	if err != nil {
		return o, err
	}
	o.Content = c
	return o, nil
}
func (o checkpointJournalOptions) capacity() checkpointJournalBudget {
	return checkpointJournalBudget{o.MaxEntries, o.MaxBytes, o.MaxHistory, o.MaxPhysical}
}

type checkpointJournalChange struct {
	Before *checkpointStateRecord `json:"before"`
	After  *checkpointStateRecord `json:"after"`
}
type checkpointJournalRecord struct {
	HistoricalDisposition  *checkpointDispositionRecord      `json:"historicalDisposition,omitempty"`
	Recovery               *checkpointRecoveryOrigin         `json:"recovery,omitempty"`
	CoordinatorDecision    *checkpointCoordinatorDecision    `json:"coordinatorDecision,omitempty"`
	DecisionBatch          *checkpointDecisionBatch          `json:"decisionBatch,omitempty"`
	ReplacementBatch       *checkpointReplacementBatch       `json:"replacementBatch,omitempty"`
	ReplacementPreparation *checkpointReplacementObservation `json:"replacementPreparation,omitempty"`
	Supervisor             *checkpointSupervisorRecord       `json:"supervisor,omitempty"`
	PeerDecision           *checkpointPeerDecision           `json:"peerDecision,omitempty"`
	DeliveryEvent          *checkpointDeliveryEvent          `json:"deliveryEvent,omitempty"`
	CapabilityDecisionID   string                            `json:"capabilityDecisionId,omitempty"`
	StatusPolicy           *checkpointStatusPolicyRecord     `json:"statusPolicy,omitempty"`
	Coordinator            *checkpointCoordinatorRecord      `json:"coordinator,omitempty"`
	Callback               *checkpointCallbackRecord         `json:"callback,omitempty"`
	Native                 *checkpointNativeRecord           `json:"native,omitempty"`
	ID                     string                            `json:"id"`
	Sequence               uint64                            `json:"sequence"`
	TransactionID          string                            `json:"transactionId"`
	ReservationID          string                            `json:"reservationId"`
	Owner                  string                            `json:"owner"`
	Kind                   string                            `json:"kind"`
	Mutation               string                            `json:"mutation"`    // audit, logical, physical or mixed
	Disposition            string                            `json:"disposition"` // applied, rejected, stale, conflict or observed
	Terminal               bool                              `json:"terminal"`
	Before                 checkpointPosition                `json:"before"`
	After                  checkpointPosition                `json:"after"`
	RequestID              string                            `json:"requestId"`
	RootID                 string                            `json:"rootId"`
	ParentID               string                            `json:"parentId"`
	Attempt                uint64                            `json:"attempt"`
	References             []checkpointReference             `json:"references"`
	Changes                []checkpointJournalChange         `json:"changes"`
	Error                  checkpointSafeError               `json:"error"`
}
type checkpointJournalReservationRecord struct {
	AcceptanceValidation uint64                  `json:"acceptanceValidation,omitempty"`
	ID                   string                  `json:"id"`
	Kind                 string                  `json:"kind"`
	Accepted             bool                    `json:"accepted"`
	Cancelled            bool                    `json:"cancelled"`
	Normal               checkpointJournalBudget `json:"normal"`
	Terminal             checkpointJournalBudget `json:"terminal"`
	Consumed             checkpointJournalBudget `json:"consumed"`
	TerminalValidation   uint64                  `json:"terminalValidation"`
}
type checkpointJournalSnapshot struct {
	ValidationUsed     uint64                               `json:"validationUsed"`
	ValidationReserved uint64                               `json:"validationReserved"`
	OriginID           string                               `json:"originId"`
	Position           checkpointPosition                   `json:"position"`
	Options            checkpointJournalOptions             `json:"options"`
	Used               checkpointJournalBudget              `json:"used"`
	Reserved           checkpointJournalBudget              `json:"reserved"`
	Reservations       []checkpointJournalReservationRecord `json:"reservations"`
	Records            []checkpointJournalRecord            `json:"records"`
}
