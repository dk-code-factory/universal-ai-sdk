package agents

// These closed owner projections are inert data. No record grants authority or
// enables runtime capture; semantic and historical validation remain separate.
type checkpointOwnerRevision struct {
	State      uint64 `json:"state"`
	Membership uint64 `json:"membership"`
	Groups     uint64 `json:"groups"`
	Grants     string `json:"grants"`
	Work       string `json:"work"`
}

type checkpointLifecycleRecord struct {
	Incarnation string              `json:"incarnation,omitempty"`
	Intake      string              `json:"intake"`
	Stopping    bool                `json:"stopping"`
	Done        bool                `json:"done"`
	Reason      string              `json:"reason"`
	Error       checkpointSafeError `json:"error"`
}
type checkpointParticipantRecord struct {
	Role               string   `json:"role,omitempty"`
	Ancestry           string   `json:"ancestry"`
	CatalogVersion     uint64   `json:"catalogVersion"`
	Participant        string   `json:"participant"`
	AgentID            string   `json:"agentId"`
	SourceAgentID      string   `json:"sourceAgentId"`
	RootAgentID        string   `json:"rootAgentId"`
	Depth              uint64   `json:"depth"`
	MembershipRevision uint64   `json:"membershipRevision"`
	LeaseRevision      uint64   `json:"leaseRevision"`
	GrantRevision      uint64   `json:"grantRevision"`
	Current            bool     `json:"current"`
	Retired            bool     `json:"retired"`
	Operations         []string `json:"operations"`
}
type checkpointWorkRecord struct {
	OwnerRevision         uint64                  `json:"ownerRevision"`
	WorkID                string                  `json:"workId"`
	Mode                  string                  `json:"mode"`
	State                 string                  `json:"state"`
	AdmissionSequence     uint64                  `json:"admissionSequence"`
	AdmissionRevision     uint64                  `json:"admissionRevision"`
	ActivationSequence    uint64                  `json:"activationSequence"`
	RoomRevision          checkpointOwnerRevision `json:"roomRevision"`
	Deadline              checkpointTimestamp     `json:"deadline"`
	TimeoutNanoseconds    int64                   `json:"timeoutNanoseconds"`
	MaxNativeAttempts     uint64                  `json:"maxNativeAttempts"`
	MaxRepairsPerRoot     uint64                  `json:"maxRepairsPerRoot"`
	CancellationRequested bool                    `json:"cancellationRequested"`
	Settled               bool                    `json:"settled"`
	TerminalID            string                  `json:"terminalId"`
	TerminalRevision      uint64                  `json:"terminalRevision"`
	Publication           string                  `json:"publication"`
	Goal                  checkpointContentValue  `json:"goal"`
	Error                 checkpointSafeError     `json:"error"`
}
type checkpointAssignmentRecord struct {
	WorkID              string                 `json:"workId"`
	AssignmentID        string                 `json:"assignmentId"`
	Participant         string                 `json:"participant"`
	AgentID             string                 `json:"agentId"`
	TaskID              string                 `json:"taskId"`
	PipelineStageID     string                 `json:"pipelineStageId"`
	Epoch               uint64                 `json:"epoch"`
	Supervisor          bool                   `json:"supervisor"`
	Unowned             bool                   `json:"unowned"`
	Retired             bool                   `json:"retired"`
	ContinuationBlocked bool                   `json:"continuationBlocked"`
	Candidates          []string               `json:"candidates"`
	Responsibility      checkpointContentValue `json:"responsibility"`
	Content             checkpointContentValue `json:"content"`
}
type checkpointProposalRecord struct {
	Route                 *checkpointPeerRouteState `json:"route,omitempty"`
	PipelineTargetStageID string                    `json:"pipelineTargetStageId"`
	ProposalID            string                    `json:"proposalId"`
	WorkID                string                    `json:"workId"`
	AssignmentID          string                    `json:"assignmentId"`
	Epoch                 uint64                    `json:"epoch"`
	Participant           string                    `json:"participant"`
	AgentID               string                    `json:"agentId"`
	TaskID                string                    `json:"taskId"`
	Group                 string                    `json:"group"`
	Revision              checkpointOwnerRevision   `json:"revision"`
	Candidates            []checkpointRecipient     `json:"candidates"`
	CreatedAt             checkpointTimestamp       `json:"createdAt"`
	Deadline              checkpointTimestamp       `json:"deadline"`
	Content               checkpointContentValue    `json:"content"`
	RetryContent          string                    `json:"retryContent"`
}

// Pure C2 has no coordinator request owner. These original admission and close
// facts preserve its identity and finite pending quota before a host decision.
type checkpointPeerRouteState struct {
	Key        string              `json:"key"`
	Membership uint64              `json:"membership"`
	Grant      uint64              `json:"grant"`
	Requested  []string            `json:"requested"`
	State      string              `json:"state"`
	Error      checkpointSafeError `json:"error"`
}
type checkpointRecipient struct {
	Participant  string `json:"participant"`
	AgentID      string `json:"agentId"`
	AssignmentID string `json:"assignmentId"`
	Epoch        uint64 `json:"epoch"`
}
type checkpointDecisionRecord struct {
	RequestID    string                  `json:"requestId"`
	RootID       string                  `json:"rootId"`
	ParentID     string                  `json:"parentId"`
	ProposalID   string                  `json:"proposalId"`
	DecisionID   string                  `json:"decisionId"`
	WorkID       string                  `json:"workId"`
	Owner        string                  `json:"owner"`
	Kind         string                  `json:"kind"`
	State        string                  `json:"state"`
	Attempt      uint64                  `json:"attempt"`
	Applied      bool                    `json:"applied"`
	Expected     checkpointOwnerRevision `json:"expected"`
	Resulting    checkpointOwnerRevision `json:"resulting"`
	Recipients   []checkpointRecipient   `json:"recipients"`
	EffectIDs    []checkpointReference   `json:"effectIds"`
	Deadline     checkpointTimestamp     `json:"deadline"`
	RootDeadline checkpointTimestamp     `json:"rootDeadline"`
	Content      checkpointContentValue  `json:"content"`
	Reason       checkpointContentValue  `json:"reason"`
	Guidance     checkpointContentValue  `json:"guidance"`
	RetryContent string                  `json:"retryContent"`
	Error        checkpointSafeError     `json:"error"`
}
type checkpointDeliveryRecord struct {
	WorkID       string                 `json:"workId"`
	ProposalID   string                 `json:"proposalId"`
	DecisionID   string                 `json:"decisionId"`
	RequestID    string                 `json:"requestId"`
	Sender       checkpointRecipient    `json:"sender"`
	Recipient    checkpointRecipient    `json:"recipient"`
	SenderTaskID string                 `json:"senderTaskId"`
	TaskID       string                 `json:"taskId"`
	ObligationID string                 `json:"obligationId"`
	Mode         string                 `json:"mode"`
	Purpose      string                 `json:"purpose"`
	State        string                 `json:"state"`
	Claimed      bool                   `json:"claimed"`
	Settled      bool                   `json:"settled"`
	Content      checkpointContentValue `json:"content"`
}
type checkpointMetadataRecord struct {
	Revision    uint64                 `json:"revision,omitempty"`
	Participant string                 `json:"participant"`
	Values      checkpointContentValue `json:"values"`
}
type checkpointGroupRecord struct {
	Revision     uint64   `json:"revision,omitempty"`
	Name         string   `json:"name"`
	Participants []string `json:"participants"`
}
type checkpointGrantRecord struct {
	ID             string              `json:"id,omitempty"`
	LeaseRevision  uint64              `json:"leaseRevision,omitempty"`
	GrantRevision  uint64              `json:"grantRevision,omitempty"`
	PolicyRevision uint64              `json:"policyRevision,omitempty"`
	Uses           uint64              `json:"uses,omitempty"`
	Operations     []string            `json:"operations,omitempty"`
	AllowDelete    bool                `json:"allowDelete,omitempty"`
	RequestID      string              `json:"requestId"`
	Participant    string              `json:"participant"`
	AgentID        string              `json:"agentId"`
	WorkID         string              `json:"workId"`
	Operation      string              `json:"operation"`
	Resource       string              `json:"resource"`
	Actions        []string            `json:"actions"`
	Keys           []string            `json:"keys"`
	Kind           string              `json:"kind"`
	State          string              `json:"state"`
	Remaining      uint64              `json:"remaining"`
	ExpiresAt      checkpointTimestamp `json:"expiresAt"`
	NeedsRebind    bool                `json:"needsRebind"`
}
type checkpointReportRecord struct {
	Key          string                 `json:"key,omitempty"`
	WorkID       string                 `json:"workId"`
	AssignmentID string                 `json:"assignmentId"`
	AgentID      string                 `json:"agentId"`
	Participant  string                 `json:"participant"`
	TaskID       string                 `json:"taskId"`
	Epoch        uint64                 `json:"epoch"`
	Revision     uint64                 `json:"revision"`
	Kind         string                 `json:"kind"`
	Host         bool                   `json:"host"`
	Supervisor   bool                   `json:"supervisor"`
	Content      checkpointContentValue `json:"content"`
}
type checkpointStatusRecord struct {
	WorkID          string                 `json:"workId"`
	ReportID        string                 `json:"reportId"`
	State           string                 `json:"state"`
	Status          string                 `json:"status"`
	Revision        uint64                 `json:"revision"`
	StageID         string                 `json:"stageId"`
	AssignmentID    string                 `json:"assignmentId"`
	OutputID        string                 `json:"outputId"`
	Epoch           uint64                 `json:"epoch"`
	Accept          bool                   `json:"accept"`
	DependencyState string                 `json:"dependencyState"`
	Reason          checkpointContentValue `json:"reason"`
	Error           checkpointSafeError    `json:"error"`
}
type checkpointPhysicalRecord struct {
	Handler          *checkpointHandlerLineage `json:"handler,omitempty"`
	ProtocolReleased bool                      `json:"protocolReleased"`
	InvocationKnown  bool                      `json:"invocationKnown"`
	Invoked          bool                      `json:"invoked"`
	WorkID           string                    `json:"workId"`
	AssignmentID     string                    `json:"assignmentId"`
	Participant      string                    `json:"participant"`
	AgentID          string                    `json:"agentId"`
	TaskID           string                    `json:"taskId"`
	Epoch            uint64                    `json:"epoch"`
	Owner            string                    `json:"owner"`
	Kind             string                    `json:"kind"`
	Phase            string                    `json:"phase"`
	Generation       uint64                    `json:"generation"`
	Accepted         bool                      `json:"accepted"`
	Returned         bool                      `json:"returned"`
	Settled          bool                      `json:"settled"`
	Invalidated      bool                      `json:"invalidated"`
	Retired          bool                      `json:"retired"`
	Acceptance       string                    `json:"acceptance"`
	Effects          string                    `json:"effects"`
	Accounting       string                    `json:"accounting"`
	Error            checkpointSafeError       `json:"error"`
}
type checkpointFenceRecord struct {
	OwnershipRevision uint64                 `json:"ownershipRevision,omitempty"`
	OwnerRevision     uint64                 `json:"ownerRevision"`
	WorkID            string                 `json:"workId"`
	AssignmentID      string                 `json:"assignmentId"`
	Participant       string                 `json:"participant"`
	AgentID           string                 `json:"agentId"`
	Epoch             uint64                 `json:"epoch"`
	TaskIDs           []string               `json:"taskIds"`
	EffectIDs         []string               `json:"effectIds"`
	ObligationIDs     []string               `json:"obligationIds"`
	PhysicalSettled   bool                   `json:"physicalSettled"`
	Reconciled        bool                   `json:"reconciled"`
	Outcome           string                 `json:"outcome"`
	Reason            checkpointContentValue `json:"reason"`
}
type checkpointEffectRecord struct {
	OwnershipRevision uint64 `json:"ownershipRevision,omitempty"`
	WorkID            string `json:"workId"`
	AssignmentID      string `json:"assignmentId"`
	Participant       string `json:"participant"`
	AgentID           string `json:"agentId"`
	TaskID            string `json:"taskId"`
	Epoch             uint64 `json:"epoch"`
	Operation         string `json:"operation"`
	Resource          string `json:"resource"`
	Action            string `json:"action"`
	State             string `json:"state"`
	Settled           bool   `json:"settled"`
}
type checkpointDependencyRecord struct {
	Dependent    string `json:"dependent"`
	Prerequisite string `json:"prerequisite"`
	Condition    uint64 `json:"condition"`
}
type checkpointTimerRecord struct {
	OriginalEpoch      uint64                      `json:"originalEpoch,omitempty"`
	LastReportID       string                      `json:"lastReportId,omitempty"`
	AnnouncementTaskID string                      `json:"announcementTaskId,omitempty"`
	Reason             string                      `json:"reason,omitempty"`
	Pings              []checkpointLivenessPing    `json:"pings,omitempty"`
	Handlers           []checkpointLivenessHandler `json:"handlers,omitempty"`
	WorkID             string                      `json:"workId"`
	AssignmentID       string                      `json:"assignmentId"`
	Participant        string                      `json:"participant"`
	AgentID            string                      `json:"agentId"`
	Epoch              uint64                      `json:"epoch"`
	Generation         uint64                      `json:"generation"`
	UpdateSequence     uint64                      `json:"updateSequence"`
	PingsIssued        uint64                      `json:"pingsIssued"`
	EscalationsIssued  uint64                      `json:"escalationsIssued"`
	Armed              bool                        `json:"armed"`
	Retired            bool                        `json:"retired"`
	Logical            bool                        `json:"logical"`
	Physical           bool                        `json:"physical"`
	LastUpdate         checkpointTimestamp         `json:"lastUpdate"`
	NextDeadline       checkpointTimestamp         `json:"nextDeadline"`
	Deadline           checkpointTimestamp         `json:"deadline"`
	PingIDs            []string                    `json:"pingIds"`
	EscalationIDs      []string                    `json:"escalationIds"`
	Error              checkpointSafeError         `json:"error"`
}
type checkpointLimitRecord struct {
	Lifetime  *checkpointLifetime `json:"lifetime,omitempty"`
	WorkID    string              `json:"workId"`
	RootID    string              `json:"rootId"`
	Scope     string              `json:"scope"`
	Kind      string              `json:"kind"`
	Limit     uint64              `json:"limit"`
	Used      uint64              `json:"used"`
	Reserved  uint64              `json:"reserved"`
	InFlight  uint64              `json:"inFlight"`
	Deadline  checkpointTimestamp `json:"deadline"`
	Retired   bool                `json:"retired"`
	Exhausted bool                `json:"exhausted"`
	ClaimIDs  []string            `json:"claimIds"`
}
type checkpointMoneyRecord struct {
	WorkID            string                 `json:"workId"`
	AssignmentID      string                 `json:"assignmentId"`
	Participant       string                 `json:"participant"`
	AgentID           string                 `json:"agentId"`
	TaskID            string                 `json:"taskId"`
	RunID             string                 `json:"runId"`
	Agent             string                 `json:"agent"`
	Epoch             uint64                 `json:"epoch"`
	Provider          string                 `json:"provider"`
	Billing           string                 `json:"billing"`
	Phase             string                 `json:"phase"`
	Status            string                 `json:"status"`
	Coverage          string                 `json:"coverage"`
	LedgerPersistence string                 `json:"ledgerPersistence"`
	EstimatedUSD      *float64               `json:"estimatedUsd"`
	KnownEstimatedUSD float64                `json:"knownEstimatedUsd"`
	ReportedUSD       *float64               `json:"reportedUsd"`
	ChargedUSD        *float64               `json:"chargedUsd"`
	StartedAt         checkpointTimestamp    `json:"startedAt"`
	FinishedAt        checkpointTimestamp    `json:"finishedAt"`
	Models            []checkpointModelUsage `json:"models"`
}
type checkpointModelUsage struct {
	Model             string   `json:"model"`
	Input             *float64 `json:"input"`
	CacheRead         *float64 `json:"cacheRead"`
	CacheWrite        *float64 `json:"cacheWrite"`
	Output            *float64 `json:"output"`
	WebSearchRequests *float64 `json:"webSearchRequests"`
}
type checkpointAllowanceRecord struct {
	RunID           string   `json:"runId"`
	Agent           string   `json:"agent"`
	Scope           string   `json:"scope"`
	Valuation       string   `json:"valuation"`
	UnknownCost     string   `json:"unknownCost"`
	LimitUSD        float64  `json:"limitUsd"`
	ReservationUSD  float64  `json:"reservationUsd"`
	SpentUSD        *float64 `json:"spentUsd"`
	KnownSpentUSD   float64  `json:"knownSpentUsd"`
	ReservedUSD     float64  `json:"reservedUsd"`
	RetainedUSD     float64  `json:"retainedUsd"`
	AvailableUSD    float64  `json:"availableUsd"`
	UnknownTasks    uint64   `json:"unknownTasks"`
	AmountsOverflow bool     `json:"amountsOverflow"`
}
type checkpointPolicyRecord struct {
	Configuration *checkpointOwnerConfiguration `json:"configuration"`
	Kind          string                        `json:"kind"`
	HostID        string                        `json:"hostId"`
	State         string                        `json:"state"`
	RequestID     string                        `json:"requestId"`
	WorkID        string                        `json:"workId"`
	Participant   string                        `json:"participant"`
	AgentID       string                        `json:"agentId"`
	NeedsRebind   bool                          `json:"needsRebind"`
	Aliases       []string                      `json:"aliases"`
	Groups        []string                      `json:"groups"`
	Keys          []string                      `json:"keys"`
	Coordinator   bool                          `json:"coordinator"`
	Self          bool                          `json:"self"`
	Participants  bool                          `json:"participants"`
}
type checkpointPipelineSlot struct {
	Recipient     checkpointRecipient `json:"recipient"`
	LeaseRevision uint64              `json:"leaseRevision"`
	GrantRevision uint64              `json:"grantRevision"`
}
type checkpointProfileRecord struct {
	OriginalRevision uint64                         `json:"originalRevision,omitempty"`
	GraphRevision    uint64                         `json:"graphRevision,omitempty"`
	Scope            []checkpointPipelineSlot       `json:"scope,omitempty"`
	Kind             string                         `json:"kind"`
	WorkID           string                         `json:"workId"`
	StageID          string                         `json:"stageId"`
	AssignmentID     string                         `json:"assignmentId"`
	Epoch            uint64                         `json:"epoch"`
	Phase            string                         `json:"phase"`
	SourceIDs        []checkpointReference          `json:"sourceIds"`
	Consumed         []string                       `json:"consumed"`
	Selected         []string                       `json:"selected"`
	Dependencies     []checkpointPipelineDependency `json:"dependencies"`
	Value            checkpointContentValue         `json:"value"`
	Error            checkpointSafeError            `json:"error"`
}
type checkpointPipelineDependency struct {
	EvidenceVersion   uint64 `json:"evidenceVersion,omitempty"`
	OutputVersion     uint64 `json:"outputVersion,omitempty"`
	WorkID            string `json:"workId"`
	StageID           string `json:"stageId"`
	EdgeID            string `json:"edgeId"`
	AssignmentID      string `json:"assignmentId"`
	AgentID           string `json:"agentId"`
	TaskID            string `json:"taskId"`
	OutputID          string `json:"outputId"`
	EvidenceID        string `json:"evidenceId"`
	Epoch             uint64 `json:"epoch"`
	GraphRevision     uint64 `json:"graphRevision"`
	OutputRevision    uint64 `json:"outputRevision"`
	EvidenceRevision  uint64 `json:"evidenceRevision"`
	State             string `json:"state"`
	HostAccepted      bool   `json:"hostAccepted"`
	PhysicallySettled bool   `json:"physicallySettled"`
}

// Exactly one typed variant is required. There is no interface{}, arbitrary
// map, opaque permit, callback, Agent/Result/Snapshot or native accounting frame.
type checkpointGenesisRecord struct {
	OriginID               string                `json:"originId"`
	CollaborationID        string                `json:"collaborationId"`
	MaxPending             uint64                `json:"maxPending"`
	MaxWork                uint64                `json:"maxWork"`
	MaxParticipants        uint64                `json:"maxParticipants"`
	WorkTimeoutNanoseconds int64                 `json:"workTimeoutNanoseconds"`
	DeliveryConfigured     bool                  `json:"deliveryConfigured"`
	DeliveryMode           string                `json:"deliveryMode"`
	MaxActive              uint64                `json:"maxActive"`
	MaxIntents             uint64                `json:"maxIntents"`
	MaxIntentBytes         uint64                `json:"maxIntentBytes"`
	RequiredPolicies       []checkpointReference `json:"requiredPolicies"`
}
type checkpointStateRecord struct {
	Replacement *checkpointReplacementRecord `json:"replacement,omitempty"`
	Allowance   *checkpointAllowanceRecord   `json:"allowance,omitempty"`
	Kind        string                       `json:"kind"`
	ID          string                       `json:"id"`
	Version     uint64                       `json:"version"`
	Participant *checkpointParticipantRecord `json:"participant,omitempty"`
	Work        *checkpointWorkRecord        `json:"work,omitempty"`
	Assignment  *checkpointAssignmentRecord  `json:"assignment,omitempty"`
	Proposal    *checkpointProposalRecord    `json:"proposal,omitempty"`
	Decision    *checkpointDecisionRecord    `json:"decision,omitempty"`
	Delivery    *checkpointDeliveryRecord    `json:"delivery,omitempty"`
	Metadata    *checkpointMetadataRecord    `json:"metadata,omitempty"`
	Group       *checkpointGroupRecord       `json:"group,omitempty"`
	Grant       *checkpointGrantRecord       `json:"grant,omitempty"`
	Report      *checkpointReportRecord      `json:"report,omitempty"`
	Status      *checkpointStatusRecord      `json:"status,omitempty"`
	Physical    *checkpointPhysicalRecord    `json:"physical,omitempty"`
	Fence       *checkpointFenceRecord       `json:"fence,omitempty"`
	Effect      *checkpointEffectRecord      `json:"effect,omitempty"`
	Dependency  *checkpointDependencyRecord  `json:"dependency,omitempty"`
	Timer       *checkpointTimerRecord       `json:"timer,omitempty"`
	Limit       *checkpointLimitRecord       `json:"limit,omitempty"`
	Money       *checkpointMoneyRecord       `json:"money,omitempty"`
	Policy      *checkpointPolicyRecord      `json:"policy,omitempty"`
	Profile     *checkpointProfileRecord     `json:"profile,omitempty"`
	Lifecycle   *checkpointLifecycleRecord   `json:"lifecycle,omitempty"`
	Genesis     *checkpointGenesisRecord     `json:"genesis,omitempty"`
}
type checkpointReference struct {
	Kind    string `json:"kind"`
	ID      string `json:"id"`
	Version uint64 `json:"version"`
}

type checkpointStateDocument struct {
	Time            *checkpointRecoveryTime        `json:"time,omitempty"`
	Identity        checkpointDocumentIdentity     `json:"identity"`
	Schema          uint64                         `json:"schema"`
	OriginID        string                         `json:"originId"`
	CollaborationID string                         `json:"collaborationId"`
	Features        []string                       `json:"features"`
	Position        checkpointPosition             `json:"position"`
	Content         checkpointContentConfiguration `json:"content"`
	Lifecycle       checkpointLifecycleRecord      `json:"lifecycle"`
	Records         []checkpointStateRecord        `json:"records"`
	Journal         checkpointJournalSnapshot      `json:"journal"`
}

// Replacement observations select actual H1 SDK evidence. Request IDs and
// public aliases are data; Preparation.Digest, candidate schemas/configuration,
// Agent handles and native capabilities are deliberately absent.
type checkpointReplacementRecord struct {
	RequestID         string                            `json:"requestId"`
	OriginalRequestID string                            `json:"originalRequestId"`
	DecisionID        string                            `json:"decisionId"`
	Participant       string                            `json:"participant"`
	SourceAgentID     string                            `json:"sourceAgentId"`
	CandidateAgentID  string                            `json:"candidateAgentId"`
	Revision          checkpointOwnerRevision           `json:"revision"`
	Assignments       []checkpointReplacementAssignment `json:"assignments"`
	Deadline          checkpointTimestamp               `json:"deadline"`
	State             string                            `json:"state"`
	Applied           bool                              `json:"applied"`
	FactoryReturned   bool                              `json:"factoryReturned"`
	Validated         bool                              `json:"validated"`
	Operations        []string                          `json:"operations"`
	Reason            checkpointContentValue            `json:"reason"`
	Material          checkpointContentValue            `json:"material"`
	Error             checkpointSafeError               `json:"error"`
	FactoryError      checkpointSafeError               `json:"factoryError"`
}
type checkpointReplacementAssignment struct {
	WorkID       string `json:"workId"`
	AssignmentID string `json:"assignmentId"`
	Revision     uint64 `json:"revision"`
	Epoch        uint64 `json:"epoch"`
}
