package agents

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	// ErrAgentLeased rejects unrelated submissions and competing attachments.
	ErrAgentLeased = typed(ErrOwnershipConflict, "agent is exclusively leased by a collaboration")
	// ErrAgentBusy rejects attachment or detachment while work is unfinished.
	ErrAgentBusy = typed(ErrOwnershipConflict, "agent has unfinished work")
	// ErrCollaborationOverflow means a bounded SDK output could not accept data.
	ErrCollaborationOverflow = typed(ErrBackpressure, "collaboration output overflow")
	// ErrWorkLimit rejects work before admission when an engine bound is reached.
	ErrWorkLimit = typed(ErrBackpressure, "collaboration work limit reached")
)

// WorkLimits bounds a work item's complete lifetime, including scheduler waits.
// Zero Timeout uses the collaboration's WorkTimeout; a larger value is rejected.
type WorkLimits struct {
	Timeout                              time.Duration
	MaxNativeAttempts, MaxRepairsPerRoot int
}

// Work is a proposal, not an admission. ID defaults to an SDK-generated ID.
// Assignee is an attached participant alias. Context may be nil. Goal is the
// message sent to that participant; only host code determines terminal status.
type Work struct {
	Dependencies []WorkDependency

	ID       string
	Goal     string
	Assignee string
	Context  context.Context
	Limits   WorkLimits
}

// CollaborationControl requests cancellation of an admitted work item. Unknown
// IDs are harmless. Closing this caller-owned channel disables controls only.
type CollaborationControl struct{ CancelWorkID string }

// CollaborationOptions bounds every SDK queue and retained work history. Zero
// values use defaults: 32 pending, 1024 total work, 32 participants, 32 admissions,
// 32 outcomes, 128 events, and five minutes per work item. Negative values fail.
// The SDK reads Work directly without an additional intake queue; the caller
// chooses its channel capacity. Neither input is ever closed by the SDK.
type CollaborationOptions struct {
	Connection *CollaborationConnectionOptions

	// Room installs immutable structural readiness and optional run bounds.
	Room *CollaborationRoomOptions

	WorkOwnership *WorkOwnershipOptions

	Limits *CollaborationLimits

	Work              <-chan Work
	Control           <-chan CollaborationControl
	MaxPending        int
	MaxWork           int
	MaxParticipants   int
	AdmissionCapacity int
	OutcomeCapacity   int
	EventCapacity     int
	WorkTimeout       time.Duration
	// Peers optionally enables host-reviewed peer routing.
	Peers *PeerOptions
	// Coordinator optionally replaces peer decisions with transactional code ports.
	Coordinator *CoordinatorOptions
	// Participants enables controlled discovery, restricted updates and scoped access.
	Participants *ParticipantOptions
	// AssignedWork enables explicit multi-assignee work with mandatory host policy.
	AssignedWork *AssignedWorkOptions
	// Delivery enables activation policy and fair native delivery. With work
	// liveness disabled, nil preserves immediate controller queuing; a nonnil zero value selects bounded overlap.
	Delivery *WorkDeliveryOptions
	// WorkLiveness enables bounded explicit-update monitoring. When enabled with
	// nil Delivery, it selects default fair overlap; explicit Delivery governs mode
	// and limits.
	WorkLiveness *WorkLivenessOptions
}

// WorkAdmission is the separate admission receipt. Rejected proposals have Err
// and no terminal outcome. An admitted item is always retained in Snapshot.
type WorkAdmission struct {
	Correlation
	AgentID  string
	Admitted bool
	Err      error
}

// WorkOutcome is host-authoritative terminal state for one admitted work item.
// Outcome preserves partial results, accounting and execution errors.
type WorkOutcome struct {
	Correlation
	AgentID string
	State   string // completed, failed, or cancelled
	Outcome Outcome
	// participantErr contains only SDK-owned errors classified before state locking.
	participantErr error
}

// CollaborationWork describes admitted work. Outcome is set only when terminal.
type CollaborationWork struct {
	Correlation
	Goal    string
	AgentID string
	State   string // legacy native state, or host aggregate WorkStatus for assigned requests
	Outcome *WorkOutcome
	// Assignments contains individual native evidence for an assigned-work request.
	// State remains aggregate status; reports and host-policy diagnostics are excluded.
	Assignments []WorkAssignmentSnapshot `json:",omitempty"`
}

type CollaborationParticipant struct {
	Participant string
	AgentID     string
}

// CollaborationSnapshot is an independent, synchronized recovery view. Work is
// in admission order; participants are sorted by alias. Err is the first engine
// failure (ordinary work failures do not fail the collaboration).
type CollaborationSnapshot struct {
	Recovery     *CheckpointRecoveryState
	Replacements []ReplacementRecord

	Room *RoomSnapshot

	WorkOwnership *WorkOwnershipSnapshot

	Limits *CollaborationLimitSnapshot

	ID                string
	Closed            bool // admission has stopped
	Done              bool
	Err               error
	Participants      []CollaborationParticipant
	Work              []CollaborationWork
	Peers             *PeerSnapshot
	Coordinator       *CoordinatorSnapshot
	ParticipantPolicy *ParticipantPolicySnapshot
	AssignedWork      []AssignedWorkSnapshot
	Delivery          WorkDeliverySnapshot
	WorkLiveness      []WorkLivenessState `json:",omitempty"`
	Supervisor        *SupervisorSnapshot
}

type collaborationLease struct {
	agent    *Agent // Retain the owner: task handles do not own Agent.
	stop     chan struct{}
	handle   *Collaboration
	context  context.Context
	cancel   context.CancelFunc
	revision uint64
}
type collaborationWork struct {
	freshInstructions bool // A host supplied new execution content after recovery.
	historical        bool // Imported history has no live execution/publication obligation.
	legacyOwner       *assignedAssignment
	legacyRetired     []*assignedAssignment
	legacyRevision    uint64

	pipeline *pipelineRoot

	recipeRevision uint64

	callbacks     int // Actual admitted host operations, including legacy work.
	limitDeadline time.Time
	limitErr      error

	assigned         *assignedWorkRecord
	row              CollaborationWork
	cancel           context.CancelFunc
	routeContext     context.Context
	routeCancel      context.CancelFunc
	peerActive       int
	ready            chan struct{}
	task             *TaskHandle // Protected by Collaboration.mu; ready closes after submission.
	nativeActive     int
	supervisorActive int // Queued supervisor requests through copied receipts.
	context          context.Context
	lease            *collaborationLease
	initial          *collaborationIntentRequest
	delivery         WorkDeliveryRecord
	stopWake         func() bool
}

// Collaboration borrows agents exclusively without closing them. All outputs
// are SDK-owned, read-only, bounded, and closed exactly once before Done closes.
// Full admission/outcome/event outputs fail the engine and cancel unfinished
// work. Snapshot retains all admitted terminal outcomes even without consumers.
// Existing Backend implementations must honor cancellation; user callbacks must
// return, as with ordinary Agent.Close. Coordination holds no native slots.
type Collaboration struct {
	recovery         *CheckpointRecoveryState
	journal          *checkpointJournal
	checkpointOwners *checkpointRuntimeOwners

	prepared          bool
	stopPreparation   func() bool
	cancelPreparation context.CancelFunc

	room *collaborationRoom

	callbackActive   int
	callbackRevision uint64
	replacementWrite *replacementCommitStop
	ownership        *collaborationOwnership

	limits             *collaborationLimitState
	limitClock         CollaborationClock
	limitManual        *manualCollaborationClockState
	limitTimer         CollaborationTimer
	limitTimerDeadline time.Time

	context            context.Context
	mu                 sync.Mutex
	id                 string
	options            CollaborationOptions
	pipeline           *CollaborationPipelineOptions
	accepting          bool
	stopping           bool
	finished           bool
	err                error
	leases             map[string]*collaborationLease
	work               []*collaborationWork
	byID               map[string]*collaborationWork
	active             int
	nativeActive       int
	deliveryActive     int
	deliverySequence   uint64
	activationSequence uint64
	intentCount        int
	intentBytes        int
	intentQueues       map[*collaborationLease]*collaborationIntentQueue
	deliveryConfigured bool
	membershipRevision uint64
	peers              *collaborationPeers
	coordinator        *collaborationCoordinator
	supervisor         *collaborationSupervisor
	assigned           *collaborationAssigned
	liveness           *collaborationLiveness
	wake               chan struct{}
	admissions         chan WorkAdmission
	outcomes           chan WorkOutcome
	events             chan Event
	done               chan struct{}
}

// NewCollaboration creates the shared lifecycle engine. Work and AssignedWork.Work
// are independent caller-owned inputs; nil inputs are disabled. With neither
// configured, the engine stays idle until cancellation or Close. With one input,
// closing it stops admission; with two, both must close. Admitted work then drains
// to actual settlement before the collaboration ends, without waiting for output
// consumers. Cancellation or Close stops admission and cancels work. Racing
// proposals may be admitted before that boundary; only an admission receipt or
// Snapshot establishes acceptance.
func NewCollaboration(ctx context.Context, options CollaborationOptions) (*Collaboration, error) {
	return newCollaboration(ctx, collaborationOptions{CollaborationOptions: options})
}

type collaborationOptions struct {
	Replacements *ReplacementOptions
	CollaborationOptions
	Pipeline *CollaborationPipelineOptions
	Journal  *CheckpointJournalOptions
}

func newCollaboration(ctx context.Context, options collaborationOptions) (*Collaboration, error) {
	h, err := allocateCollaboration(ctx, options)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	err = h.startLocked()
	h.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return h, nil
}

// newPreparedCollaboration allocates the same core without starting intake.
// Only tool preparation and shutdown are available until its owner starts it.
func newPreparedCollaboration(ctx context.Context, options collaborationOptions) (*Collaboration, error) {
	h, err := allocateCollaboration(ctx, options)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.stopPreparation = context.AfterFunc(ctx, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.prepared && !h.finished {
			h.stopLocked(ctx.Err())
		}
	})
	h.mu.Unlock()
	return h, nil
}

// startLocked is the single intake transition; the caller owns h.mu.
func (h *Collaboration) startLocked() error {
	if !h.prepared || h.stopping || h.finished {
		return ErrClosed
	}
	if err := h.context.Err(); err != nil {
		h.stopLocked(err)
		return err
	}
	h.startCommittedLocked()
	return nil
}

func (h *Collaboration) startCommittedLocked() {
	if h.stopPreparation != nil {
		h.stopPreparation()
		h.stopPreparation = nil
	}
	h.prepared, h.accepting = false, true
	go h.loop(h.context)
}

func allocateCollaboration(ctx context.Context, options collaborationOptions) (*Collaboration, error) {
	if ctx == nil {
		return nil, errors.New("collaboration context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fields := []*int{&options.MaxPending, &options.MaxWork, &options.MaxParticipants, &options.AdmissionCapacity, &options.OutcomeCapacity, &options.EventCapacity}
	defaults := []int{32, 1024, 32, 32, 32, 128}
	for i, p := range fields {
		if *p < 0 {
			return nil, errors.New("collaboration capacities cannot be negative")
		}
		if *p == 0 {
			*p = defaults[i]
		}
	}
	if options.WorkTimeout < 0 {
		return nil, errors.New("work timeout cannot be negative")
	}
	if options.WorkTimeout == 0 {
		options.WorkTimeout = 5 * time.Minute
	}
	if err := normalizePipelineOptions(&options); err != nil {
		return nil, err
	}
	if err := normalizeConnectionOptions(&options.CollaborationOptions); err != nil {
		return nil, err
	}
	if err := normalizeRoomOptions(&options.CollaborationOptions); err != nil {
		return nil, err
	}
	clock, manual, clockErr := normalizeCollaborationClockOptions(&options.CollaborationOptions)
	if clockErr != nil {
		return nil, clockErr
	}
	deliveryConfigured := options.WorkOwnership != nil || options.Limits != nil || options.Delivery != nil || (options.WorkLiveness != nil && !options.WorkLiveness.Disabled)
	if err := normalizeWorkDelivery(&options.CollaborationOptions); err != nil {
		return nil, err
	}
	peers, err := newCollaborationPeers(options.Peers, options.WorkTimeout)
	if err != nil {
		return nil, err
	}
	coordinator, err := newCollaborationCoordinator(options.Coordinator, peers)
	if err != nil {
		return nil, err
	}
	if err := initParticipantPolicy(options.Participants, coordinator); err != nil {
		return nil, err
	}
	assigned, err := newCollaborationAssigned(options.AssignedWork, options.AdmissionCapacity, options.OutcomeCapacity)
	if err != nil {
		return nil, err
	}
	h := &Collaboration{prepared: true, deliveryConfigured: deliveryConfigured, assigned: assigned, coordinator: coordinator, peers: peers, context: ctx, id: newID(), options: options.CollaborationOptions, pipeline: options.Pipeline, leases: make(map[string]*collaborationLease), byID: make(map[string]*collaborationWork), intentQueues: make(map[*collaborationLease]*collaborationIntentQueue), wake: make(chan struct{}, 1), admissions: make(chan WorkAdmission, options.AdmissionCapacity), outcomes: make(chan WorkOutcome, options.OutcomeCapacity), events: make(chan Event, options.EventCapacity), done: make(chan struct{})}
	h.limitClock, h.limitManual = clock, manual
	if options.Limits != nil {
		aliases := collaborationLimitAliases{WorkTimeout: options.WorkTimeout, CoordinationTimeout: 30 * time.Second}
		if coordinator != nil {
			aliases.CoordinationTimeout = coordinator.options.Timeout
			aliases.MaxRepairsPerRoot = coordinator.options.MaxRepairs
		}
		effective, e := normalizeCollaborationLimits(options.Limits, aliases)
		if e != nil {
			return nil, e
		}
		h.options.WorkTimeout = effective.WorkTimeout
		if coordinator != nil {
			coordinator.options.Timeout = effective.CoordinationTimeout
			coordinator.options.MaxRepairs = effective.MaxRepairsPerRoot
		}
		roots := options.MaxWork
		if peers != nil {
			roots = peers.options.MaxProposals
		}
		h.limits, err = newCollaborationLimitState(h.id, *effective, options.MaxWork, roots)
		if err != nil {
			return nil, err
		}
	}
	h.liveness, err = newCollaborationLiveness(h, options.WorkLiveness)
	if err != nil {
		return nil, err
	}
	if err := h.initRoom(); err != nil {
		return nil, err
	}
	if err := h.initWorkOwnership(options.WorkOwnership); err != nil {
		return nil, err
	}
	if options.Replacements != nil {
		if err := h.enableReplacements(*options.Replacements, true); err != nil {
			if h.ownership != nil {
				h.ownership.cancel()
			}
			return nil, err
		}
	}
	if err := h.initConnection(); err != nil {
		if h.ownership != nil {
			h.ownership.cancel()
		}
		return nil, err
	}
	if err := h.initCheckpointJournal(options.Journal); err != nil {
		if h.ownership != nil {
			h.ownership.cancel()
		}
		return nil, err
	}
	return h, nil
}

func (h *Collaboration) ID() string                       { return h.id }
func (h *Collaboration) Admissions() <-chan WorkAdmission { return h.admissions }
func (h *Collaboration) Outcomes() <-chan WorkOutcome     { return h.outcomes }
func (h *Collaboration) Events() <-chan Event             { return h.events }
func (h *Collaboration) Done() <-chan struct{}            { return h.done }
func (h *Collaboration) Err() error                       { h.mu.Lock(); defer h.mu.Unlock(); return h.err }

// Attach atomically acquires an idle agent under a stable participant alias.
// Generated collaboration tools must already be configured before Agent startup
// and bound to this handle and alias. Missing/mismatched preparation returns
// ErrCollaborationTools; attachment adds no tools.
func (h *Collaboration) Attach(participant string, agent *Agent) error {
	if agent == nil || agent.c == nil {
		return errors.New("agent is required")
	}
	if err := (Correlation{CollaborationID: h.id, WorkID: "attachment", Participant: participant}).validate(); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.accepting {
		return ErrClosed
	}
	if err := h.context.Err(); err != nil {
		return err
	}
	if !h.connectionAlias(participant) {
		return ErrConnectionConfiguration
	}
	if _, ok := h.leases[participant]; ok {
		return ErrAgentLeased
	}
	if h.supervisor != nil && h.supervisor.attached && h.supervisor.alias == participant {
		return ErrAgentLeased
	}
	if len(h.leases) >= h.options.MaxParticipants {
		return ErrWorkLimit
	}
	c := agent.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.forkReserved {
		return ErrAgentBusy
	}
	if c.lease != nil {
		return ErrAgentLeased
	}
	for _, task := range c.handles {
		select {
		case <-task.done:
		default:
			return ErrAgentBusy
		}
	}
	if !h.toolsReadyLocked(c, participant) {
		return ErrCollaborationTools
	}
	if h.membershipRevision == ^uint64(0) || c.collaborationTools.grantRevision == ^uint64(0) {
		return ErrWorkLimit
	}
	life, cancel := context.WithCancel(c.ctx)
	lease := &collaborationLease{agent: agent, stop: make(chan struct{}), handle: h, context: life, cancel: cancel, revision: h.membershipRevision + 1}
	if err := h.checkpointAttachLocked(participant, "participant", lease, h.membershipRevision+1, c.collaborationTools.grantRevision+1); err != nil {
		cancel()
		return err
	}
	h.membershipRevision++
	c.lease, c.membership = h, lease
	state := c.collaborationTools
	state.grantRevision++
	state.grantContext, state.grantCancel = context.WithCancel(life)
	h.leases[participant] = lease
	go func() {
		select {
		case <-c.ctx.Done():
			h.externalClose(participant, lease)
		case <-lease.stop:
		}
	}()
	return nil
}

// Detach releases an idle participant's lease without interrupting its native
// conversation. Unfinished admitted work returns ErrAgentBusy before changing
// work or ownership. Wait for normal settlement before retrying. The borrowed
// Agent stays open; earlier explicit cancellation/failure is not repaired.
func (h *Collaboration) Detach(participant string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.leases[participant]; !ok {
		return fmt.Errorf("unknown participant %q", participant)
	}
	for _, w := range h.work {
		if w.row.Participant == participant && !h.workSettledLocked(w) {
			return ErrAgentBusy
		}
	}
	if h.assignedBusyLocked(participant) || h.peerBusyLocked(participant) {
		return ErrAgentBusy
	}
	c := h.leases[participant].agent.c
	c.mu.Lock()
	busy := c.unfinishedLocked()
	c.mu.Unlock()
	if busy {
		return ErrAgentBusy
	}
	h.releaseLocked(participant)
	return nil
}
func (h *Collaboration) releaseLocked(participant string) {
	lease := h.leases[participant]
	if lease == nil {
		return
	}
	revision := h.membershipRevision
	if revision != ^uint64(0) {
		revision++
	}
	if h.journal != nil && h.coordinator != nil {
		if err := h.checkpointMetadataLocked(participant, nil, h.coordinator.revision, true); err != nil {
			h.checkpointFailLocked(err)
		}
	}
	h.checkpointReleaseLocked(lease, revision)
	h.invalidateLimitLeaseLocked(lease)
	h.liveness.retireLeaseLocked(lease)
	c := lease.agent.c
	c.mu.Lock()
	if c.lease == h {
		c.lease, c.membership = nil, nil
		c.collaborationTools.grantCancel()
	}
	c.mu.Unlock()
	lease.cancel()
	h.participantRevokeLeaseLocked(lease)
	close(lease.stop)
	delete(h.leases, participant)
	if h.coordinator != nil {
		delete(h.coordinator.metadata, participant)
	}
	if h.membershipRevision != ^uint64(0) {
		h.membershipRevision++
	} else {
		h.stopLocked(ErrWorkLimit)
	}
}
func (h *Collaboration) externalClose(participant string, lease *collaborationLease) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.leases[participant] == lease {
		// External agent closure is already destructive. Cancel affected work
		// and release the stale attachment independently of public Detach.
		for _, w := range h.work {
			if w.assigned != nil {
				for _, a := range w.assigned.assignments {
					if a.lease == lease {
						h.assignedCancelLocked(w, ErrClosed)
					}
				}
				continue
			}
			if w.row.Participant == participant && w.row.Outcome == nil {
				w.cancel()
			}
		}
		h.releaseLocked(participant)
	}
}
func (h *Collaboration) signal() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}
func (h *Collaboration) stopLocked(err error) {
	if pending := h.replacementWrite; pending != nil {
		pending.requested = true
		if pending.err == nil {
			pending.err = err
		}
		return
	}
	if h.cancelPreparation != nil {
		h.cancelPreparation()
	}
	if h.coordinator != nil {
		for _, r := range h.coordinator.replacementOrder {
			h.replacementFinishLocked(r, "cancelled", ErrClosed)
		}
	}
	if h.room != nil {
		if h.room.reason == "" || h.room.reason == "input_closed" || h.room.reason == "max_admitted_work" {
			h.room.reason = "stopped"
		}
	}
	if h.ownership != nil {
		h.ownership.cancel()
		for _, p := range h.ownership.pending {
			p.cancel(context.Canceled)
		}
	}
	h.retireAllLimitsLocked()
	h.supervisorStopLocked()
	if !h.stopping {
		h.checkpointLifecycleLocked("closed", checkpointStopReason(err), true, false, err)
	}
	h.stopping = true
	h.liveness.stopLocked("closed")
	h.peerStopLocked()
	h.participantStopLocked()
	for _, lease := range h.leases {
		lease.cancel()
	}
	h.accepting = false
	if h.err == nil {
		h.err = err
	}
	for _, w := range h.work {
		if w.historical {
			w.cancel()
			continue
		}
		if w.assigned != nil {
			h.assignedCancelLocked(w, err)
			continue
		}
		if w.row.Outcome == nil {
			w.cancel()
		}
		if w.routeCancel != nil {
			w.routeCancel()
		}
	}
	h.signal()
	if h.prepared && h.callbackActive == 0 {
		h.finishLocked()
	}
}

// Close initiates cancellation and waits for terminal accounting and output
// closure. Repeated/concurrent calls share the same completion. Borrowed agents
// are released, never closed. Use Done to wait with a caller-selected deadline.
func (h *Collaboration) Close() error {
	h.mu.Lock()
	if !h.finished {
		h.stopLocked(nil)
	}
	h.mu.Unlock()
	<-h.done
	return h.Err()
}

// finishLocked closes outputs only after the sole lifecycle owner has settled.
func (h *Collaboration) finishLocked() {
	if h.stopPreparation != nil {
		h.stopPreparation()
		h.stopPreparation = nil
	}
	for alias := range h.leases {
		h.releaseLocked(alias)
	}
	h.supervisorReleaseLocked()
	h.stopLimitTimerLocked()
	reason := "completed"
	if h.stopping {
		reason = checkpointStopReason(h.err)
	}
	h.checkpointLifecycleLocked("closed", reason, h.stopping, true, h.err)
	h.finished = true
	if h.ownership != nil {
		h.ownership.cancel()
	}
	close(h.admissions)
	close(h.outcomes)
	close(h.events)
	if h.peers != nil {
		close(h.peers.proposals)
		close(h.peers.receipts)
	}
	if h.coordinator != nil {
		close(h.coordinator.requests)
		close(h.coordinator.results)
	}
	if h.assigned != nil {
		close(h.assigned.admissions)
		close(h.assigned.outcomes)
		close(h.assigned.results)
	}
	if h.supervisor != nil {
		close(h.supervisor.results)
	}
	if h.liveness != nil {
		h.liveness.stopTimerLocked()
		close(h.liveness.receipts)
		close(h.liveness.escalations)
	}
	close(h.done)
}

func (h *Collaboration) loop(ctx context.Context) {
	work, control := h.options.Work, h.options.Control
	var assignedWork <-chan AssignedWork
	var statusProposals <-chan WorkStatusProposal
	if h.assigned != nil {
		assignedWork = h.assigned.options.Work
		statusProposals = h.assigned.options.Proposals
	}
	var pipelineWork <-chan PipelineWork
	if h.pipeline != nil {
		pipelineWork = h.pipeline.Work
	}
	pipelineOpen := pipelineWork != nil
	workOpen, assignedOpen := work != nil, assignedWork != nil
	var decisions <-chan PeerDecision
	var codeDecisions <-chan CoordinatorDecision
	if h.coordinator != nil {
		codeDecisions = h.coordinator.options.Decisions
	}
	if h.peers != nil {
		decisions = h.peers.options.Decisions
	}
	for {
		h.mu.Lock()
		if h.checkpointOwners != nil && h.checkpointOwners.failed && !h.stopping {
			h.stopLocked(h.err)
		}
		for _, w := range h.work {
			if w.historical {
				continue
			}
			if w.assigned != nil {
				h.pipelineTerminalLocked(w)
				h.assignedSettleLocked(w)
			}
		}
		h.advanceRoomLocked()
		h.advanceLimitsLocked()
		h.advanceLivenessLocked()
		h.advanceDeliveryLocked()
		h.advancePipelineLocked()
		h.checkpointFencesObserveLocked()
		if !h.accepting {
			work = nil
			assignedWork = nil
			pipelineWork = nil
		}
		if !h.accepting && !h.replacementBusyLocked() && h.active == 0 && h.nativeActive == 0 && h.callbackActive == 0 && !h.supervisorBusyLocked() && (h.liveness == nil || h.liveness.workers == 0) && (h.peers == nil || h.peers.pending == h.peers.historicalPending) && (h.coordinator == nil || h.coordinator.workers == 0) && (h.ownership == nil || h.ownership.workers == 0) {
			h.finishLocked()
			h.mu.Unlock()
			return
		}
		timerChannel := h.deadlineTimerChannelLocked()
		h.mu.Unlock()
		select {
		case <-timerChannel:
			h.mu.Lock()
			if h.limits != nil {
				h.stopLimitTimerLocked()
			} else {
				h.liveness.timerFiredLocked()
			}
			h.mu.Unlock()
		case <-ctx.Done():
			h.mu.Lock()
			h.stopLocked(ctx.Err())
			h.mu.Unlock()
			ctx = context.Background()
		case w, ok := <-work:
			if !ok {
				h.mu.Lock()
				workOpen = false
				if !assignedOpen && !pipelineOpen {
					h.sealIntakeLocked("input_closed")
				}
				h.mu.Unlock()
				work = nil
			} else {
				h.admit(w)
			}
		case w, ok := <-assignedWork:
			if !ok {
				h.mu.Lock()
				assignedOpen = false
				if !workOpen && !pipelineOpen {
					h.sealIntakeLocked("input_closed")
				}
				h.mu.Unlock()
				assignedWork = nil
			} else {
				h.admitAssigned(w)
			}
		case p, ok := <-pipelineWork:
			if !ok {
				h.mu.Lock()
				pipelineOpen = false
				if !workOpen && !assignedOpen {
					h.sealIntakeLocked("input_closed")
				}
				h.mu.Unlock()
				pipelineWork = nil
			} else {
				h.admitPipeline(p)
			}
		case p, ok := <-statusProposals:
			if !ok {
				statusProposals = nil
			} else {
				h.hostWorkProposal(p)
			}
		case decision, ok := <-codeDecisions:
			if !ok {
				h.mu.Lock()
				h.coordinatorClosedLocked()
				h.mu.Unlock()
				codeDecisions = nil
			} else {
				h.coordinatorDecision(decision)
			}
		case decision, ok := <-decisions:
			h.mu.Lock()
			if !ok {
				h.peerPolicyClosedLocked()
				decisions = nil
			} else {
				h.peerDecisionLocked(decision)
			}
			h.mu.Unlock()
		case command, ok := <-control:
			if !ok {
				control = nil
				continue
			}
			h.mu.Lock()
			if w := h.byID[command.CancelWorkID]; w != nil && !w.historical {
				h.retireLimitWorkLocked(w)
				if w.assigned != nil {
					h.assignedCancelLocked(w, context.Canceled)
				}
				if w.row.Outcome == nil {
					h.checkpointWorkLocked(w, "", true, false, "", nil)
					w.cancel()
				}
				if w.routeCancel != nil {
					w.routeCancel()
				}
			}
			h.mu.Unlock()
		case <-h.wake:
		}
	}
}
func (h *Collaboration) admit(proposal Work) {
	preflight, preflightErr := h.admissionSpending(proposal.Assignee)
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.accepting {
		return
	}
	if err := h.context.Err(); err != nil {
		h.stopLocked(err)
		return
	}
	if proposal.ID == "" {
		proposal.ID = newID()
	}
	correlation := Correlation{CollaborationID: h.id, WorkID: proposal.ID, Participant: proposal.Assignee}
	receipt := WorkAdmission{Correlation: correlation}
	lease := h.leases[proposal.Assignee]
	err := correlation.validate()
	graph, graphErr := h.stageAdmissionDependenciesLocked(proposal.ID, proposal.Dependencies)
	if err == nil {
		err = graphErr
	}
	if err == nil && strings.TrimSpace(proposal.Goal) == "" {
		err = errors.New("work goal cannot be empty")
	}
	if err == nil && h.deliveryConfigured && len(proposal.Goal) > h.options.Delivery.MaxIntentBytes {
		err = ErrWorkLimit
	}
	if err == nil && lease == nil {
		err = errors.New("work assignee is not attached")
	}
	if err == nil && h.byID[proposal.ID] != nil {
		err = errors.New("duplicate work ID")
	}
	if err == nil && (h.deliveryFullLocked() || len(h.work) >= h.options.MaxWork || h.deliverySequence == ^uint64(0)) {
		err = ErrWorkLimit
	}
	if err == nil && (proposal.Limits.Timeout < 0 || proposal.Limits.Timeout > h.options.WorkTimeout) {
		err = errors.New("work timeout exceeds collaboration limit")
	}
	if err == nil {
		err = h.validateWorkCountOptions(proposal.Limits)
	}
	if err == nil {
		err = preflightErr
	}
	if err == nil {
		err = h.admissionSourceLocked(proposal.Assignee, preflight)
	}
	parent := proposal.Context
	if parent == nil {
		parent = context.Background()
	}
	if err == nil {
		err = parent.Err()
	}
	if err != nil {
		receipt.Err = err
	} else {
		timeout := proposal.Limits.Timeout
		if timeout == 0 {
			timeout = h.options.WorkTimeout
		}
		workCtx, cancel := h.workContext(parent, timeout)
		w := &collaborationWork{row: CollaborationWork{Correlation: correlation, Goal: proposal.Goal, AgentID: lease.agent.c.id, State: "admitted"}, cancel: cancel, ready: make(chan struct{}), context: workCtx, lease: lease}
		if h.ownership != nil {
			w.legacyRevision = 1
			w.legacyOwner = &assignedAssignment{workID: proposal.ID, lease: lease, ready: w.ready, row: WorkAssignmentSnapshot{AssignmentID: newID(), AgentID: lease.agent.c.id, Epoch: 1, WorkAssignment: WorkAssignment{Participant: proposal.Assignee}}}
		}
		if h.peers != nil {
			if h.limits != nil {
				w.routeContext, w.routeCancel = context.WithCancel(parent)
			} else {
				deadline, _ := workCtx.Deadline()
				w.routeContext, w.routeCancel = context.WithDeadline(parent, deadline)
			}
		}
		if err := h.reserveWorkLimitsLocked(w, proposal.Limits, parent); err != nil {
			cancel()
			if w.routeCancel != nil {
				w.routeCancel()
			}
			receipt.Err = err
		} else if err := h.liveness.reserveLocked(w); err != nil {
			h.rollbackWorkLimitsLocked(w)
			cancel()
			if w.routeCancel != nil {
				w.routeCancel()
			}
			receipt.Err = err
		} else if err := h.checkpointAdmitLocked(w, int64(timeout), CoordinatorRevision{}); err != nil {
			h.rollbackRoomLivenessLocked(w)
			h.rollbackWorkLimitsLocked(w)
			cancel()
			if w.routeCancel != nil {
				w.routeCancel()
			}
			receipt.Err = err
		} else {
			h.publishAdmissionDependenciesLocked(graph)
			h.work = append(h.work, w)
			h.byID[proposal.ID] = w
			h.active++
			receipt.Admitted = true
			receipt.AgentID = lease.agent.c.id
			h.admitDeliveryLocked(w)
		}
	}
	select {
	case h.admissions <- receipt:
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
}
func (h *Collaboration) emit(e Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.finished {
		return
	}
	e.Data = append([]byte(nil), e.Data...)
	select {
	case h.events <- e:
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
}
func (h *Collaboration) execute(ctx context.Context, w *collaborationWork, lease *collaborationLease) {
	// The lease keeps the public owner reachable until final accounting completes.
	defer runtime.KeepAlive(lease.agent)
	result, err := h.awaitNativeIntent(w.initial)
	// A closed borrowed agent can reject before its attachment watcher cancels
	// this work. Reconcile the actual lease cancellation before terminalizing.
	if errors.Is(err, ErrClosed) && lease.context.Err() != nil {
		w.cancel()
	}
	terminal := WorkOutcome{Correlation: w.row.Correlation, AgentID: w.row.AgentID, State: "completed", Outcome: Outcome{Result: result, Err: err}}
	if err != nil {
		terminal.State = "failed"
	}
	if errors.Is(err, ErrInterrupted) || ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		terminal.State = "cancelled"
		terminal.Outcome.Err = errors.Join(err, ctx.Err())
	}
	// Host errors may run arbitrary Is/Unwrap code. Keep classification outside
	// SDK locks and retain its safe result alongside the privileged original.
	terminal.participantErr = classifyParticipantError(terminal.Outcome.Err)
	h.mu.Lock()
	// Final submission can observe expiry before the core timer runs. Reconcile
	// this work under its existing limit owner before publishing its sole outcome.
	if h.limits != nil {
		row := h.limits.works[w.row.WorkID]
		if row != nil && !row.row.Retired && !h.limitClock.Now().Before(row.row.Deadline) {
			err := h.limits.exhaustionLocked(row, CollaborationWorkLifetime, CollaborationLimitWork, 0, 0, 0, collaborationLimitTarget{})
			h.exhaustLimitWorkLocked(w, err)
		}
	}
	if w.limitErr != nil {
		terminal.Outcome.Err = errors.Join(terminal.Outcome.Err, w.limitErr)
		terminal.State = "cancelled"
	}
	cause := terminal.Outcome.Err
	if ctx.Err() != nil {
		cause = ctx.Err()
	}
	if w.limitErr != nil {
		cause = w.limitErr
	}
	h.checkpointWorkLocked(w, terminal.State, ctx.Err() != nil, false, "pending", cause)
	w.row.State = terminal.State
	stored := copyWorkOutcome(terminal)
	w.row.Outcome = &stored
	h.liveness.retireWorkLocked(w, "terminal")
	w.cancel()
	if w.routeCancel != nil && w.peerActive == 0 {
		w.routeCancel()
	}
	select {
	case h.outcomes <- copyWorkOutcome(terminal):
		h.checkpointWorkLocked(w, "", false, false, "published", nil)
	default:
		h.checkpointWorkLocked(w, "", false, false, "overflow", nil)
		h.stopLocked(ErrCollaborationOverflow)
	}
	h.signal()
	h.mu.Unlock()
}
func copyWorkOutcome(o WorkOutcome) WorkOutcome {
	o.Outcome.Result = copyResult(o.Outcome.Result)
	return o
}
func (h *Collaboration) Snapshot() CollaborationSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	snapshot := CollaborationSnapshot{Recovery: h.recoverySnapshotLocked(), ID: h.id, Closed: !h.accepting, Done: h.finished, Err: h.err, Peers: h.peerSnapshotLocked(), Coordinator: h.coordinatorSnapshotLocked(), ParticipantPolicy: h.participantPolicySnapshotLocked(), Delivery: h.deliverySnapshotLocked(), WorkLiveness: h.liveness.snapshotLocked(), Supervisor: h.supervisorSnapshotLocked()}
	if h.limits != nil {
		row := h.limits.snapshotLocked()
		row.Capacities, row.Timeouts = h.limitOwnerBoundsLocked()
		snapshot.Limits = &row
	}
	snapshot.Room = h.roomSnapshotLocked()
	snapshot.WorkOwnership = h.ownershipSnapshotLocked()
	if h.coordinator != nil {
		for _, r := range h.coordinator.replacementOrder {
			snapshot.Replacements = append(snapshot.Replacements, copyReplacementRecord(r.row))
		}
	}
	for alias, lease := range h.leases {
		snapshot.Participants = append(snapshot.Participants, CollaborationParticipant{Participant: alias, AgentID: lease.agent.c.id})
	}
	sort.Slice(snapshot.Participants, func(i, j int) bool {
		return snapshot.Participants[i].Participant < snapshot.Participants[j].Participant
	})
	for _, w := range h.work {
		if w.assigned != nil {
			snapshot.AssignedWork = append(snapshot.AssignedWork, h.assignedSnapshotLocked(w))
			continue
		}
		row := w.row
		if row.Outcome != nil {
			outcome := copyWorkOutcome(*row.Outcome)
			row.Outcome = &outcome
		}
		snapshot.Work = append(snapshot.Work, row)
	}
	return snapshot
}
