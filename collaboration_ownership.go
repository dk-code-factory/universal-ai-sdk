package agents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"time"
)

var (
	ErrWorkDependency = typed(ErrOwnershipConflict, "work dependency is invalid, conflicting or cyclic")
	ErrWorkOwnership  = typed(ErrOwnershipConflict, "work ownership transaction is invalid or stale")
	ErrWorkUnresolved = typed(ErrUnavailable, "retired execution requires physical settlement and exact host reconciliation")
)

// WorkDependencyCondition declares acceptable host terminal states. Every edge
// also requires actual task, routing and policy settlement. Zero means completed.
type WorkDependencyCondition uint8

const (
	WorkDependencyCompleted WorkDependencyCondition = 1 << iota
	WorkDependencyFailed
	WorkDependencyCancelled
)

// WorkDependency supports bounded forward references. Dependent may be omitted
// in a work admission, in which case it is the admitted work ID. Conditions are
// immutable after activation. A settled unacceptable prerequisite cancels the
// dependent through the existing host lifecycle owner.
type WorkDependency struct {
	Dependent, Prerequisite string
	Condition               WorkDependencyCondition
}

// WorkOwnershipOptions enables bounded dependency/slot transactions. The host
// validator runs outside SDK locks and must honor cancellation. Without one,
// direct transactions are denied. C3 uses its own ValidateGrants for the complete
// decision instead. Zero bounds: 2048 nodes, 4096 edges, 2 MiB labels, 1024
// transactions/generations/effects/fences, 32 validators, 64 effects/transaction,
// 16 KiB text and 30 seconds validation. All histories last for this collaboration.
type WorkOwnershipOptions struct {
	Validate                                                                            func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error
	MaxNodes, MaxEdges, MaxLabelBytes, MaxHistory, MaxWorkers, MaxEffects, MaxTextBytes int
	ValidationTimeout                                                                   time.Duration
}

// WorkOwnershipChange targets an exact stable responsibility slot. Kind is
// claim (only unowned), reassign (only owned), or continue (explicit fresh content
// after old execution settles and its uncertainty is reconciled). Reassignment
// never changes a participant's native Agent. Content is required for reassign
// and continue; it is a new instruction and is never copied from an old turn.
type WorkOwnershipChange struct {
	WorkID, AssignmentID, Kind, Participant, Content string
	Revision, Epoch                                  uint64
}

// WorkReconciliation is privileged host disposition of one exact old-generation
// fence. Outcome is not_started, completed, failed or abandoned. This records
// external knowledge; it cannot settle native execution, reset budgets, approve
// aggregate status or itself create a continuation.
type WorkReconciliation struct {
	WorkID, FenceID, Outcome, Reason string
	Revision, FenceRevision          uint64
}

// WorkTransaction is a host-only command. Revision comes from Snapshot's
// WorkOwnership.Revision, including the complete room/grant/work read set.
// Stable ID retries return the retained result; altered retries conflict.
type WorkTransaction struct {
	ID              string
	Revision        CoordinatorRevision
	Dependencies    []WorkDependency
	Ownership       []WorkOwnershipChange
	Reconciliations []WorkReconciliation
	// Dispositions is a host-only historical command; it cannot mix with live effects.
	Dispositions []CheckpointDisposition
	// Continuation is host-only fresh input, separate from historical disposition.
	Continuation *CheckpointContinuation
}
type WorkTransactionResult struct {
	ID          string // SDK-generated receipt identity; Transaction.ID is the caller retry key.
	Transaction WorkTransaction
	Applied     bool
	Err         error
}

// WorkExecutionFence retains immutable old execution identity. PhysicalSettled
// and Reconciled are separate prerequisites for successor continuation. Pending
// intents invalidated before the final guard have no TaskID and no uncertainty.
type WorkExecutionFence struct {
	// Recovery is exact historical evidence, never live execution authority.
	Recovery                                       *CheckpointRecoveryTarget
	Disposition                                    string
	ID, WorkID, AssignmentID, Participant, AgentID string
	Epoch, Revision                                uint64
	TaskIDs, EffectIDs                             []string
	PhysicalSettled, Reconciled                    bool
	Outcome, Reason                                string
}

// WorkEffectRecord describes a scoped host wrapper admitted from a genuine Run.
// It is evidence, never an external rollback or portable exactly-once guarantee.
type WorkEffectRecord struct {
	ID, WorkID, AssignmentID, Participant, AgentID, TaskID string
	Operation, Resource, Action, Key, State                string
	Epoch                                                  uint64
	Settled                                                bool
}

// WorkOwnershipSlot is copied logical ownership; it never grants execution.
type WorkOwnershipSlot struct {
	WorkID, AssignmentID, Participant, AgentID string
	Revision, Epoch                            uint64
	Retired, Blocked                           bool
}
type WorkOwnershipSnapshot struct {
	Owners []WorkOwnershipSlot

	Revision     CoordinatorRevision
	Dependencies []WorkDependency
	Fences       []WorkExecutionFence
	Effects      []WorkEffectRecord
	Executions   []WorkExecutionRecord
	Transactions []WorkTransactionResult
}

// WorkExecutionRecord distinguishes invalidated pending permission from a claimed
// outside-lock request, actual acceptance and physical settlement. TaskID is set
// only by the existing task.queued owner.
type WorkExecutionRecord struct {
	IntentID                                                           string
	WorkID, AssignmentID, Participant, AgentID, Purpose, State, TaskID string
	Epoch                                                              uint64
	Retired, Settled                                                   bool
}

type ownershipFence struct {
	disposition *checkpointDispositionObservation
	historical  *ownershipHistorical
	checkpoint  *checkpointStateOwner
	row         WorkExecutionFence
	work        *collaborationWork
	assignment  *assignedAssignment
}
type ownershipEffect struct {
	historical *ownershipHistorical
	checkpoint *checkpointStateOwner
	row        WorkEffectRecord
	assignment *assignedAssignment
	work       *collaborationWork
}
type collaborationOwnership struct {
	context              context.Context
	cancel               context.CancelFunc
	options              WorkOwnershipOptions
	graph                collaborationDependencyGraph
	revision             uint64
	history              []WorkTransactionResult
	byID                 map[string]WorkTransactionResult
	inFlight             map[string]WorkTransaction
	fences               []*ownershipFence
	effects              []*ownershipEffect
	generations, workers int
	pending              map[string]*workOwnershipPending
}
type workOwnershipPending struct {
	transaction WorkTransaction
	context     context.Context
	cancel      context.CancelCauseFunc
	deadline    time.Time
}

type workEffectsPlan struct {
	continuation         bool
	freshInput           *PipelineValue
	graph                *collaborationDependencyGraph
	changes              []plannedOwnership
	reconciliations      []plannedReconciliation
	dispositions         []CheckpointDisposition
	dispositionRequestID string
}
type plannedOwnership struct {
	input     WorkOwnershipChange
	work      *collaborationWork
	old, next *assignedAssignment
	index     int
	fence     *ownershipFence
}
type plannedReconciliation struct {
	input WorkReconciliation
	fence *ownershipFence
}

func (h *Collaboration) initWorkOwnership(input *WorkOwnershipOptions) error {
	if input == nil {
		return nil
	}
	o := *input
	fields := []*int{&o.MaxNodes, &o.MaxEdges, &o.MaxLabelBytes, &o.MaxHistory, &o.MaxWorkers, &o.MaxEffects, &o.MaxTextBytes}
	defaults := []int{2048, 4096, 2 << 20, 1024, 32, 64, 16 << 10}
	for i, p := range fields {
		if *p < 0 {
			return ErrWorkLimit
		}
		if *p == 0 {
			*p = defaults[i]
		}
	}
	if o.ValidationTimeout < 0 {
		return ErrWorkLimit
	}
	if o.ValidationTimeout == 0 {
		o.ValidationTimeout = 30 * time.Second
	}
	life, cancel := context.WithCancel(h.context)
	h.ownership = &collaborationOwnership{context: life, cancel: cancel, options: o, revision: 1, byID: map[string]WorkTransactionResult{}, inFlight: map[string]WorkTransaction{}, pending: map[string]*workOwnershipPending{}}
	return nil
}
func allWorkAssignments(w *collaborationWork) []*assignedAssignment {
	if w.assigned == nil {
		if w.legacyOwner == nil {
			return nil
		}
		return append([]*assignedAssignment{w.legacyOwner}, w.legacyRetired...)
	}
	out := append([]*assignedAssignment(nil), w.assigned.assignments...)
	return append(out, w.assigned.retired...)
}
func workReportKey(source string, epoch uint64, key string) string {
	return strconv.Quote(source) + ":" + strconv.FormatUint(epoch, 10) + ":" + strconv.Quote(key)
}

func (h *Collaboration) graphLimitsLocked() collaborationDependencyLimits {
	o := h.ownership.options
	traversal := o.MaxNodes
	if o.MaxEdges > int(^uint(0)>>1)-traversal {
		traversal = int(^uint(0) >> 1)
	} else {
		traversal += o.MaxEdges
	}
	return collaborationDependencyLimits{o.MaxNodes, o.MaxEdges, o.MaxLabelBytes, traversal}
}
func (h *Collaboration) stageAdmissionDependenciesLocked(id string, input []WorkDependency) (*collaborationDependencyGraph, error) {
	if len(input) == 0 {
		return nil, nil
	}
	if h.ownership == nil {
		return nil, ErrUnsupportedFeature
	}
	if h.ownership.revision == ^uint64(0) {
		return nil, ErrWorkLimit
	}
	edges := make([]collaborationDependencyEdge, 0, len(input))
	for _, e := range input {
		if e.Dependent == "" {
			e.Dependent = id
		}
		if e.Dependent != id {
			return nil, ErrWorkDependency
		}
		if e.Condition == 0 {
			e.Condition = WorkDependencyCompleted
		}
		edges = append(edges, collaborationDependencyEdge{e.Dependent, e.Prerequisite, collaborationDependencyCondition(e.Condition)})
	}
	graph, err := h.ownership.graph.stage(edges, h.graphLimitsLocked())
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrWorkDependency, err)
	}
	return graph, nil
}
func (h *Collaboration) publishAdmissionDependenciesLocked(graph *collaborationDependencyGraph) {
	if graph != nil {
		h.ownership.graph = *graph
		h.ownership.revision++
	}
}
func (h *Collaboration) workEligibleLocked(w *collaborationWork) bool {
	if h.ownership == nil {
		return true
	}
	blocked := false
	for _, e := range h.ownership.graph.edges {
		if e.dependent != w.row.WorkID {
			continue
		}
		p := h.byID[e.prerequisite]
		if p == nil || !h.workSettledLocked(p) {
			blocked = true
			continue
		}
		status := WorkStatus(p.row.State)
		if p.assigned != nil {
			status = p.assigned.row.Status
		}
		var mask collaborationDependencyCondition
		switch status {
		case WorkCompleted:
			mask = collaborationDependencyCompleted
		case WorkFailed:
			mask = collaborationDependencyFailed
		case WorkCancelled:
			mask = collaborationDependencyCancelled
		}
		if e.condition&mask == 0 {
			if w.assigned != nil {
				h.assignedCancelLocked(w, ErrWorkDependency)
			} else {
				w.cancel()
			}
			return false
		}
	}
	if blocked {
		return false
	}
	if w.assigned != nil {
		for _, a := range w.assigned.assignments {
			if a.lease == nil || a.blocked {
				return false
			}
		}
	}
	return true
}

// This fingerprint is an exact SDK-owned read set, not user JSON/errors. It
// deliberately includes unrelated work: a validator cannot approve a mixed
// graph/slot/route decision against a partially changed registry.
func (h *Collaboration) workReadSetLocked() string {
	return h.workReadSetAfterSupervisorTurnLocked(nil)
}

// A prepared supervisor view may predict only its exact unassigned native
// turn's physical settlement. Every other full W3 fingerprint input is retained.
// No shared counter is changed to calculate this expected post-turn read set.
func (h *Collaboration) workReadSetAfterSupervisorTurnLocked(turn *collaborationIntentRequest) string {
	return h.workReadSetForLocked(turn, nil)
}

func (h *Collaboration) workReadSetForLocked(turn *collaborationIntentRequest, protocol *collaborationCallback) string {
	if h.ownership == nil {
		return h.recipeReadSetForLocked(turn, protocol)
	}
	digest := sha256.New()
	callbackRevision := h.callbackRevision
	if protocol.finishedProtocolLocked(h) {
		callbackRevision--
	}
	fmt.Fprintf(digest, "%d/%d/%d;", h.ownership.revision, callbackRevision, h.callbackActive)
	for _, w := range h.work {
		if w.pipeline != nil {
			fmt.Fprintf(digest, "pipeline:%d;", w.recipeRevision)
		}
		nativeActive := w.nativeActive
		if turn != nil && turn.work == w {
			nativeActive--
		}
		fmt.Fprintf(digest, "%q/%q/%d/%d/%d/%d/%q/%t;", w.row.WorkID, w.row.State, nativeActive, w.peerActive, w.supervisorActive, w.delivery.ActivationSequence, w.delivery.Phase, w.delivery.Settled)
		if w.legacyOwner != nil {
			fmt.Fprintf(digest, "legacy:%d;", w.legacyRevision)
			for _, a := range allWorkAssignments(w) {
				fmt.Fprintf(digest, "%q/%d/%q/%q/%t/%t;", a.row.AssignmentID, a.row.Epoch, a.row.AgentID, a.row.TaskID, a.retired, a.blocked)
				for _, r := range a.intents {
					var claim uint32
					if r.guard != nil {
						claim = r.guard.authorization().Load()
					}
					fmt.Fprintf(digest, "%d/%t/%q;", claim, r.finished, r.taskID)
				}
			}
		}
		if w.assigned != nil {
			fmt.Fprintf(digest, "%d/%q/%t/%d;", w.assigned.row.Revision, w.assigned.row.Status, w.assigned.row.Settled, w.assigned.workers)
			for _, a := range allWorkAssignments(w) {
				fmt.Fprintf(digest, "%q/%d/%q/%q/%q/%t/%t/%t;", a.row.AssignmentID, a.row.Epoch, a.row.Participant, a.row.AgentID, a.row.TaskID, a.retired, a.blocked, a.row.Outcome != nil)
				effectRevision := a.effectRevision
				if protocol.finishedProtocolLocked(h) && protocol.assignment == a {
					effectRevision--
				}
				fmt.Fprintf(digest, "%d;", effectRevision)
				for _, r := range a.intents {
					auth := uint32(0)
					if r.guard != nil {
						auth = r.guard.authorization().Load()
					}
					fmt.Fprintf(digest, "%q/%d/%t;", r.intent.kind, auth, r.finished)
				}
			}
		}
	}
	if h.peers != nil {
		for _, r := range h.peers.routes {
			fmt.Fprintf(digest, "%q/%q/%d/%t;", r.row.Proposal.ProposalID, r.row.State, r.remaining, r.terminal)
			for _, d := range r.deliveries {
				fmt.Fprintf(digest, "%q/%q/%q/%t;", d.row.ID, d.row.State, d.row.TaskID, d.terminal)
			}
		}
	}
	if h.coordinator != nil {
		for _, r := range h.coordinator.records {
			// A current route already owns its physical delivery. Its validator
			// reservation must not invalidate that same decision. Once retired,
			// callback return is an independent retained settlement dependency.
			if r.route.terminal || (r.route.assignment != nil && r.route.assignment.retired) {
				fmt.Fprintf(digest, "c3:%q/%t/%d;", r.row.Request.ID, r.validating, len(r.row.Decisions))
			}
		}
	}
	if h.liveness != nil {
		for _, r := range h.liveness.rows {
			fmt.Fprintf(digest, "w4:%q/%q/%d/%d/%d;", r.row.WorkID, r.row.AssignmentID, r.row.Epoch, len(r.row.Pings), len(r.row.Escalations))
			if p := r.physical; p != nil {
				fmt.Fprintf(digest, "ping:%d/%d/%d;", p.index, p.generation, p.acceptance.Load())
			} else {
				fmt.Fprint(digest, "ping:none;")
			}
			if e := r.escalation; e != nil {
				fmt.Fprintf(digest, "handler:%d/%d/%t;", e.index, e.generation, e.returned)
			} else {
				fmt.Fprint(digest, "handler:none;")
			}
		}
	}
	for _, e := range h.ownership.effects {
		fmt.Fprintf(digest, "%q/%q/%t;", e.row.ID, e.row.State, e.row.Settled)
	}
	return hex.EncodeToString(digest.Sum(nil))
}
func (h *Collaboration) ownershipRevisionLocked() CoordinatorRevision {
	r := h.assignedRoomRevisionLocked()
	return r
}
func copyWorkTransaction(t WorkTransaction) WorkTransaction {
	if t.Continuation != nil {
		v := *t.Continuation
		if v.PipelineInput != nil {
			p := copyPipelineValue(*v.PipelineInput)
			v.PipelineInput = &p
		}
		t.Continuation = &v
	}
	t.Dependencies = append([]WorkDependency(nil), t.Dependencies...)
	t.Ownership = append([]WorkOwnershipChange(nil), t.Ownership...)
	t.Reconciliations = append([]WorkReconciliation(nil), t.Reconciliations...)
	t.Dispositions = copyCheckpointDispositions(t.Dispositions)
	return t
}
func (h *Collaboration) ownershipSnapshotLocked() *WorkOwnershipSnapshot {
	if h.ownership == nil {
		return nil
	}
	s := &WorkOwnershipSnapshot{Revision: h.ownershipRevisionLocked()}
	for _, e := range h.ownership.graph.edges {
		s.Dependencies = append(s.Dependencies, WorkDependency{e.dependent, e.prerequisite, WorkDependencyCondition(e.condition)})
	}
	for _, f := range h.ownership.fences {
		r := f.row
		if f.historical != nil {
			target := h.checkpointRecoveryTarget(f)
			r.Recovery = &target
			if f.disposition != nil {
				r.Disposition = f.disposition.Outcome
			}
		}
		r.PhysicalSettled = h.fenceSettledLocked(f)
		r.TaskIDs = append([]string(nil), r.TaskIDs...)
		r.EffectIDs = append([]string(nil), r.EffectIDs...)
		s.Fences = append(s.Fences, r)
	}
	for _, e := range h.ownership.effects {
		s.Effects = append(s.Effects, e.row)
	}
	for _, w := range h.work {
		for _, a := range allWorkAssignments(w) {
			s.Owners = append(s.Owners, WorkOwnershipSlot{WorkID: w.row.WorkID, AssignmentID: a.row.AssignmentID, Participant: a.row.Participant, AgentID: a.row.AgentID, Revision: workOwnershipVersion(w), Epoch: a.row.Epoch, Retired: a.retired, Blocked: a.blocked})
			for _, r := range a.intents {
				state := "pending"
				if r.guard != nil {
					switch r.guard.authorization().Load() {
					case 1:
						state = "claimed"
					case 2:
						state = "invalidated"
					}
				}
				if r.taskID != "" {
					state = "accepted"
				}
				if r.finished {
					if r.taskID != "" {
						state = "settled"
					} else {
						state = "rejected"
					}
				}
				s.Executions = append(s.Executions, WorkExecutionRecord{IntentID: a.freshIntentID, WorkID: w.row.WorkID, AssignmentID: a.row.AssignmentID, Participant: a.row.Participant, AgentID: a.row.AgentID, Purpose: r.intent.kind, State: state, TaskID: r.taskID, Epoch: a.row.Epoch, Retired: a.retired, Settled: r.finished})
			}
		}
	}

	for _, r := range h.ownership.history {
		r.Transaction = copyWorkTransaction(r.Transaction)
		s.Transactions = append(s.Transactions, r)
	}
	return s
}
func hasWorkEffects(e CoordinatorEffects) bool {
	return len(e.Dependencies)+len(e.Ownership)+len(e.Reconciliations) > 0
}
func workEffectsBounded(e CoordinatorEffects, max, maxText int) bool {
	if len(e.Dependencies)+len(e.Ownership)+len(e.Reconciliations) > max {
		return false
	}
	for _, d := range e.Dependencies {
		if !peerName(d.Dependent) || !peerName(d.Prerequisite) {
			return false
		}
	}
	for _, c := range e.Ownership {
		if !peerName(c.WorkID) || !peerName(c.AssignmentID) || len(c.Participant) > 256 || len(c.Kind) > 16 || len(c.Content) > maxText {
			return false
		}
	}
	for _, r := range e.Reconciliations {
		if !peerName(r.WorkID) || !peerName(r.FenceID) || len(r.Outcome) > 32 || len(r.Reason) > maxText {
			return false
		}
	}
	return true
}
func (h *Collaboration) ownershipCandidateLocked(alias string) error {
	l := h.leases[alias]
	if l == nil || l.context.Err() != nil {
		return ErrCollaborationTools
	}
	c := l.agent.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.membership != l || c.collaborationTools == nil || !c.collaborationTools.grants["work"] {
		return ErrCollaborationTools
	}
	op, ok := c.collaborationTools.catalog.operations["work"]
	if !ok || reflect.ValueOf(op.definition.Execute).Pointer() != reflect.ValueOf(executeWorkOperation).Pointer() || !reflect.DeepEqual(op.definition.InputSchema, clone(CollaborationWorkOperation().InputSchema)) {
		return ErrCollaborationTools
	}
	return nil
}
func (h *Collaboration) prepareWorkEffectsLocked(e CoordinatorEffects) (*workEffectsPlan, error) {
	plan := &workEffectsPlan{}
	if !hasWorkEffects(e) {
		return plan, nil
	}
	s := h.ownership
	if s == nil {
		return nil, ErrUnsupportedFeature
	}
	if s.revision == ^uint64(0) || !workEffectsBounded(e, s.options.MaxEffects, s.options.MaxTextBytes) {
		return nil, ErrWorkLimit
	}
	edges := make([]collaborationDependencyEdge, 0, len(e.Dependencies))
	for _, d := range e.Dependencies {
		if w := h.byID[d.Dependent]; w != nil && w.delivery.Phase != "pending" {
			return nil, ErrWorkDependency
		}
		if d.Condition == 0 {
			d.Condition = WorkDependencyCompleted
		}
		edges = append(edges, collaborationDependencyEdge{d.Dependent, d.Prerequisite, collaborationDependencyCondition(d.Condition)})
	}
	if len(edges) > 0 {
		var err error
		plan.graph, err = s.graph.stage(edges, h.graphLimitsLocked())
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrWorkDependency, err)
		}
	}
	type effectKey struct{ kind, work, identity string }
	seen := map[effectKey]bool{}
	for _, c := range e.Ownership {
		w := h.byID[c.WorkID]
		if w == nil || w.historical || w.assigned == nil || w.assigned.row.Status.terminal() || w.context.Err() != nil || w.assigned.row.Revision != c.Revision || !h.policyNow().Before(w.assigned.row.Deadline) || c.Revision == ^uint64(0) {
			return nil, ErrWorkOwnership
		}
		candidateKey := effectKey{"candidate", c.WorkID, c.Participant}
		if w.pipeline == nil {
			if seen[candidateKey] {
				return nil, ErrWorkOwnership
			}
			seen[candidateKey] = true
		}
		key := effectKey{"slot", c.WorkID, c.AssignmentID}
		if seen[key] {
			return nil, ErrWorkOwnership
		}
		seen[key] = true
		var old *assignedAssignment
		index := 0
		for i, a := range w.assigned.assignments {
			if a.row.AssignmentID == c.AssignmentID {
				old = a
				index = i
				break
			}
		}
		if old == nil || old.row.Epoch != c.Epoch || c.Epoch == ^uint64(0) || (w.pipeline != nil && h.pipelineRecordLocked(w, old, "seal") != nil) {
			return nil, ErrWorkOwnership
		}
		if w.pipeline != nil && c.Kind != "continue" && old.row.Epoch >= uint64(h.pipeline.Graph.graph.Limits.MaxAttempts) {
			return nil, ErrWorkLimit
		}
		p := plannedOwnership{input: c, work: w, old: old, index: index}
		if c.Kind == "continue" {
			if old.lease == nil || !old.blocked || old.initial != nil || c.Participant != old.row.Participant || !validWorkText(c.Content, s.options.MaxTextBytes) {
				return nil, ErrWorkOwnership
			}
			for _, f := range s.fences {
				if f.work == w && f.row.AssignmentID == c.AssignmentID && !h.fenceAllowsContinuationLocked(f) {
					return nil, ErrWorkUnresolved
				}
			}
		} else {
			if c.Kind != "claim" && c.Kind != "reassign" {
				return nil, ErrWorkOwnership
			}
			if c.Kind == "claim" && (old.lease != nil || !old.row.Claimable || !containsParticipantString(old.row.Candidates, c.Participant)) {
				return nil, ErrWorkOwnership
			}
			if c.Kind == "reassign" && (old.lease == nil || !validWorkText(c.Content, s.options.MaxTextBytes)) {
				return nil, ErrWorkOwnership
			}
			if err := h.ownershipCandidateLocked(c.Participant); err != nil {
				return nil, err
			}
			for _, a := range w.assigned.assignments {
				if w.pipeline == nil && a != old && a.row.Participant == c.Participant {
					return nil, ErrWorkOwnership
				}
			}
			v := old.row.WorkAssignment
			v.Participant = c.Participant
			v.Claimable = false
			v.Candidates = nil
			p.next = &assignedAssignment{pipelineStage: old.pipelineStage, workID: c.WorkID, row: WorkAssignmentSnapshot{PipelineStageID: old.row.PipelineStageID, WorkAssignment: v, AssignmentID: old.row.AssignmentID, AgentID: h.leases[c.Participant].agent.c.id, Epoch: old.row.Epoch + 1}, lease: h.leases[c.Participant], ready: make(chan struct{}), content: c.Content}
			// A claimed final permit is already uncertain, even before task.queued.
			uncertain := old.row.TaskID != ""
			var tasks, effects []string
			for _, r := range old.intents {
				if r.guard != nil && r.guard.authorization().Load() == 1 && !r.finished {
					uncertain = true
				}
				if r.taskID != "" {
					uncertain = true
					tasks = appendUnique(tasks, r.taskID)
				}
			}
			if old.row.TaskID != "" {
				tasks = appendUnique(tasks, old.row.TaskID)
			}
			for _, effect := range s.effects {
				if effect.assignment == old {
					uncertain = true
					effects = append(effects, effect.row.ID)
				}
			}
			if uncertain {
				p.fence = &ownershipFence{row: WorkExecutionFence{ID: newID(), WorkID: c.WorkID, AssignmentID: c.AssignmentID, Participant: old.row.Participant, AgentID: old.row.AgentID, Epoch: old.row.Epoch, Revision: 1, TaskIDs: tasks, EffectIDs: effects}, work: w, assignment: old}
				p.next.blocked = true
			}
			// A preceding epoch fence also prevents bypass through another reassignment.
			for _, f := range s.fences {
				if f.work == w && f.row.AssignmentID == c.AssignmentID && !h.fenceAllowsContinuationLocked(f) {
					p.next.blocked = true
				}
			}
			if h.liveness != nil && !old.row.Supervisor && len(h.liveness.rows)+len(plan.changes) >= h.liveness.options.MaxRecords {
				return nil, ErrWorkLimit
			}
		}
		plan.changes = append(plan.changes, p)
	}
	if len(s.fences)+len(plan.changes) > s.options.MaxHistory || s.generations+len(plan.changes) > s.options.MaxHistory {
		return nil, ErrWorkLimit
	}
	for _, r := range e.Reconciliations {
		key := effectKey{kind: "fence", identity: r.FenceID}
		if seen[key] {
			return nil, ErrWorkOwnership
		}
		seen[key] = true
		if !validWorkText(r.Reason, s.options.MaxTextBytes) || (r.Outcome != "not_started" && r.Outcome != "completed" && r.Outcome != "failed" && r.Outcome != "abandoned") {
			return nil, ErrWorkOwnership
		}
		var f *ownershipFence
		for _, v := range s.fences {
			if v.row.ID == r.FenceID {
				f = v
				break
			}
		}
		if f == nil || f.work == nil || f.work.historical || f.row.WorkID != r.WorkID || f.row.Reconciled || f.row.Revision != r.FenceRevision || workOwnershipVersion(f.work) != r.Revision || r.Revision == ^uint64(0) {
			return nil, ErrWorkOwnership
		}
		plan.reconciliations = append(plan.reconciliations, plannedReconciliation{r, f})
	}
	return plan, nil
}
func appendUnique(v []string, s string) []string {
	for _, x := range v {
		if x == s {
			return v
		}
	}
	return append(v, s)
}

// Final validation runs with the same complete, sorted controller lock set as
// C3's other effects. No arbitrary callback participates in this commit.
func (h *Collaboration) finalWorkEffectsLocked(p *workEffectsPlan, members map[string]*Agent, grants map[string]map[string]bool) error {
	for _, v := range p.changes {
		l := v.old.lease
		if v.next != nil {
			l = v.next.lease
		}
		if l == nil {
			return ErrWorkOwnership
		}
		c := l.agent.c
		if v.work.pipeline != nil {
			expected := h.pipeline.Graph.outputs[v.old.pipelineStage]
			installed := c.team.outputs[c.name]
			if (expected == nil) != (installed == nil) || expected != nil && !reflect.DeepEqual(expected.document, installed.document) {
				return ErrPipeline
			}
		}
		if c.closed || c.membership != l || members[v.input.Participant] != l.agent || l.context.Err() != nil || v.work.assigned != nil && !c.collaborationTools.grants["work"] {
			return ErrCollaborationTools
		}
		if g, ok := grants[v.input.Participant]; ok && !g["work"] {
			return ErrCollaborationTools
		}
	}
	return nil
}
func (h *Collaboration) applyWorkEffectsLocked(p *workEffectsPlan, deferStart ...func(*collaborationWork, *assignedAssignment)) {
	if p.graph == nil && len(p.changes)+len(p.reconciliations)+len(p.dispositions) == 0 {
		return
	}
	s := h.ownership
	s.revision++
	if p.continuation && p.changes[0].work.assigned == nil {
		h.applyCheckpointContinuationLocked(p)
		h.signal()
		return
	}
	h.applyCheckpointDispositions(p.dispositions)
	if p.graph != nil {
		s.graph = *p.graph
	}
	changed := map[*collaborationWork]bool{}
	type start struct {
		w *collaborationWork
		a *assignedAssignment
	}
	var starts []start
	for _, v := range p.reconciliations {
		f := v.fence
		f.row.Reconciled = true
		f.row.Revision++
		f.row.Outcome = v.input.Outcome
		f.row.Reason = v.input.Reason
		if f.work.assigned != nil {
			changed[f.work] = true
		} else {
			f.work.legacyRevision++
		}
	}
	for _, v := range p.changes {
		w, old := v.work, v.old
		changed[w] = true
		if v.input.Kind == "continue" {
			old.blocked = false
			old.content = v.input.Content
			if w.delivery.Phase == "active" {
				starts = append(starts, start{w, old})
			}
			continue
		}
		old.retireGenerationLocked()
		for i := range w.delivery.Announcements {
			v := &w.delivery.Announcements[i]
			if v.AssignmentID == old.row.AssignmentID && v.Epoch == old.row.Epoch && !v.Accepted {
				v.State = "invalidated"
				v.Err = ErrWorkOwnership
			}
		}

		for _, r := range old.intents {
			if r.guard != nil {
				r.guard.invalidate()
			}
		}
		h.retireAssignmentDeliveriesLocked(w, old)
		h.retireAssignmentAccessLocked(w, old)
		h.retireOwnershipLivenessLocked(w, old, v.next)
		w.assigned.retired = append(w.assigned.retired, old)
		w.assigned.assignments[v.index] = v.next
		s.generations++
		if v.fence != nil {
			s.fences = append(s.fences, v.fence)
		}
		if w.delivery.Phase == "active" && !v.next.blocked {
			starts = append(starts, start{w, v.next})
		}
	}
	for w := range changed {
		w.assigned.row.Revision++
	}
	if p.continuation {
		h.applyCheckpointContinuationLocked(p)
	}
	for _, v := range starts {
		if len(deferStart) != 0 {
			deferStart[0](v.w, v.a)
		} else {
			h.startAssignmentLocked(v.w, v.a)
		}
	}
	h.signal()
}

func (a *assignedAssignment) retireGenerationLocked() {
	if a.retired {
		return
	}
	a.retired = true
	if a.retiredDone != nil {
		close(a.retiredDone)
	}
}

func (h *Collaboration) startAssignmentLocked(w *collaborationWork, a *assignedAssignment) {
	if a.initial != nil || a.lease == nil || a.blocked || a.retired || !h.pipelineEligibleLocked(w, a) && a.checkpointNative == nil {
		return
	}
	intent := h.assignmentIntent(w, a)
	if a.checkpointNative != nil {
		intent.prompt = a.checkpointPrompt
		a.checkpointPrompt = ""
	}
	index := -1
	for i, v := range w.delivery.Announcements {
		if v.AssignmentID == a.row.AssignmentID && v.Epoch == a.row.Epoch {
			index = i
			break
		}
	}
	if index < 0 {
		i := intent
		index = len(w.delivery.Announcements)
		w.delivery.Announcements = append(w.delivery.Announcements, WorkAnnouncement{Correlation: i.correlation, AgentID: a.row.AgentID, AssignmentID: a.row.AssignmentID, Epoch: a.row.Epoch, Content: i.prompt, State: "pending"})
	}
	execution := w.assigned.execution
	if w.pipeline != nil {
		if a.pipelineContext == nil {
			a.pipelineContext, a.pipelineCancel = context.WithCancel(execution)
		}
		execution = a.pipelineContext
	}
	a.initial = h.enqueueNativeIntentLocked(execution, intent, index)
	go h.executeAssignment(w, a)
}
func (h *Collaboration) prepareOwnershipIntentLocked(r *collaborationIntentRequest) error {
	if r.work == nil || (h.ownership == nil && r.work.pipeline == nil) {
		return nil
	}
	a := r.intent.assignment
	if a == nil {
		return nil
	} // A non-assignee supervisor/peer keeps its existing role.
	if a.retired || a.blocked || a.lease != r.intent.lease {
		return ErrWorkOwnership
	}
	a.intents = append(a.intents, r)
	return nil
}
func (h *Collaboration) composeOwnershipGuardLocked(r *collaborationIntentRequest) {
	if r.limit != nil {
		r.guard = r.limit.guard
	}
	if (h.ownership == nil && (r.work == nil || r.work.pipeline == nil)) || r.intent.assignment == nil {
		return
	}
	if r.guard == nil {
		r.guard = &nativeIntentGuard{liveness: r.intent.ping, done: r.context.Done(), leaseDone: r.intent.lease.context.Done()}
		r.context = context.WithValue(r.context, nativeIntentGuardKey{}, r.guard)
	}
	if r.work.pipeline != nil {
		if transform := h.pipelineRecordLocked(r.work, r.intent.assignment, "transform"); transform != nil {
			for _, slot := range transform.scope.slots {
				r.guard.pipelineDone = append(r.guard.pipelineDone, slot.done...)
			}
		}
	}
}
func (h *Collaboration) ownershipIntentReadyLocked(r *collaborationIntentRequest) error {
	a := r.intent.assignment
	if h.ownership != nil && a != nil && (a.retired || a.blocked) {
		return ErrWorkOwnership
	}
	return nil
}
func (h *Collaboration) assignmentCurrentLocked(a *assignedAssignment, workID string) bool {
	if h.ownership == nil {
		return true
	}
	w := h.byID[workID]
	if w == nil {
		return false
	}
	if w.assigned == nil {
		if a == nil {
			return true
		}
		return a == w.legacyOwner && !a.retired && !a.blocked
	}
	if a == nil {
		return true
	} // Non-assignee C4 role is checked by its own owner.
	if a.retired || a.blocked {
		return false
	}
	for _, v := range w.assigned.assignments {
		if a == v {
			return true
		}
	}
	return false
}
func (h *Collaboration) fenceSettledLocked(f *ownershipFence) bool {
	if f.historical != nil {
		return f.historicalSettled()
	}
	if f.work.assigned == nil {
		if f.assignment.callbacks != 0 || !h.workSettledLocked(f.work) {
			return false
		}
		for _, r := range f.assignment.intents {
			if !r.finished {
				return false
			}
		}
		for _, e := range h.ownership.effects {
			if e.assignment == f.assignment && !e.row.Settled {
				return false
			}
		}
		return true
	}

	if f.work.pipeline != nil {
		return h.pipelineSourceSettledLocked(f.work, f.assignment)
	}
	a := f.assignment
	if a.callbacks != 0 {
		return false
	}
	for _, r := range a.intents {
		if !r.finished {
			return false
		}
	}
	if a.initial != nil && a.row.Outcome == nil {
		return false
	}
	for _, e := range h.ownership.effects {
		if e.assignment == a && !e.row.Settled {
			return false
		}
	}
	if h.liveness.assignmentOutstandingLocked(f.work, a) {
		return false
	}
	if h.coordinator != nil {
		for _, r := range h.coordinator.records {
			if r.route.assignment == a && r.validating {
				return false
			}
		}
	}
	for _, r := range f.work.assigned.reports {
		if r.report.AssignmentID == a.row.AssignmentID && r.report.Epoch == a.row.Epoch && r.result.State == "pending" {
			return false
		}
	}
	if f.work.supervisorActive != 0 {
		return false
	}
	if h.peers != nil {
		for _, r := range h.peers.routes {
			for _, d := range r.deliveries {
				if (d.assignment == a || r.assignment == a) && !d.terminal {
					return false
				}
			}
		}
	}
	return true
}
func (h *Collaboration) ownershipWorkBusyLocked(w *collaborationWork) bool {
	if h.ownership == nil {
		return false
	}
	for _, p := range h.ownership.pending {
		if p.transaction.Continuation != nil && p.transaction.Continuation.WorkID == w.row.WorkID {
			return true
		}
		for _, c := range p.transaction.Ownership {
			if c.WorkID == w.row.WorkID {
				return true
			}
		}
		for _, c := range p.transaction.Reconciliations {
			if c.WorkID == w.row.WorkID {
				return true
			}
		}
	}
	for _, a := range allWorkAssignments(w) {
		if a.callbacks != 0 {
			return true
		}
	}
	for _, e := range h.ownership.effects {
		if e.work == w && e.historical == nil && !e.row.Settled {
			return true
		}
	}
	return false
}

// ApplyWorkTransaction validates one bounded host command against the existing
// registry and C3 room/grant authority, then rechecks and commits once. It holds
// no native slot while the validator runs. Identical in-flight retries conflict;
// after completion they return the original receipt without repeating effects.
func (h *Collaboration) ApplyWorkTransaction(ctx context.Context, input WorkTransaction) (WorkTransactionResult, error) {
	if ctx == nil {
		return WorkTransactionResult{}, ErrWorkOwnership
	}
	if err := ctx.Err(); err != nil {
		return WorkTransactionResult{}, err
	}
	h.mu.Lock()
	if h.prepared {
		h.mu.Unlock()
		return WorkTransactionResult{}, ErrClosed
	}
	s := h.ownership
	h.mu.Unlock()
	if s == nil {
		return WorkTransactionResult{}, ErrUnsupportedFeature
	}
	callbackCtx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(s.context, func() { cancel(context.Canceled) })
	defer cancel(context.Canceled)
	defer stop()
	if !checkpointDispositionsBounded(input.Dispositions, s.options.MaxEffects, s.options.MaxTextBytes) || input.Continuation != nil && (len(input.Continuation.Content) > s.options.MaxTextBytes || input.Continuation.PipelineInput != nil && (len(input.Continuation.PipelineInput.Text) > s.options.MaxTextBytes || len(input.Continuation.PipelineInput.Structured) > s.options.MaxTextBytes)) {
		return WorkTransactionResult{}, ErrWorkLimit
	}
	input = copyWorkTransaction(input)
	h.mu.Lock()
	if old, ok := s.byID[input.ID]; ok {
		h.mu.Unlock()
		if !reflect.DeepEqual(old.Transaction, input) {
			return WorkTransactionResult{}, ErrWorkOwnership
		}
		old.Transaction = copyWorkTransaction(old.Transaction)
		return old, old.Err
	}
	if _, ok := s.inFlight[input.ID]; ok {
		h.mu.Unlock()
		return WorkTransactionResult{}, ErrWorkOwnership
	}
	e := CoordinatorEffects{Dependencies: input.Dependencies, Ownership: input.Ownership, Reconciliations: input.Reconciliations}
	if !peerName(input.ID) || (!hasWorkEffects(e) && len(input.Dispositions) == 0 && input.Continuation == nil) || !workEffectsBounded(e, s.options.MaxEffects, s.options.MaxTextBytes) || !checkpointDispositionsBounded(input.Dispositions, s.options.MaxEffects, s.options.MaxTextBytes) {
		h.mu.Unlock()
		return WorkTransactionResult{}, ErrWorkOwnership
	}
	if len(s.history)+s.workers >= s.options.MaxHistory {
		h.stopLocked(ErrCollaborationOverflow)
		h.mu.Unlock()
		return WorkTransactionResult{}, ErrCollaborationOverflow
	}
	var err error
	if h.finished || h.stopping || s.context.Err() != nil || input.Revision != h.ownershipRevisionLocked() {
		err = ErrWorkOwnership
	}
	if err == nil && s.options.Validate == nil {
		err = ErrWorkOwnership
	}
	if err == nil && s.workers >= s.options.MaxWorkers {
		err = ErrWorkLimit
	}
	if err == nil {
		_, err = h.prepareWorkTransactionLocked(input, e)
	}
	if err != nil {
		result := h.recordWorkTransactionLocked(input, err)
		h.mu.Unlock()
		return result, err
	}
	snapshot := h.ownershipSnapshotLocked()
	s.workers++
	s.inFlight[input.ID] = input
	duration := s.options.ValidationTimeout
	if h.limits != nil && duration > h.limits.effective.CoordinationTimeout {
		duration = h.limits.effective.CoordinationTimeout
	}
	deadline := h.policyNow().Add(duration)
	boundWorkDeadline := func(w *collaborationWork) {
		if w == nil {
			return
		}
		if d, ok := w.context.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		if w.assigned != nil && w.assigned.row.Deadline.Before(deadline) {
			deadline = w.assigned.row.Deadline
		}
		if !w.limitDeadline.IsZero() && w.limitDeadline.Before(deadline) {
			deadline = w.limitDeadline
		}
	}
	for _, c := range input.Ownership {
		boundWorkDeadline(h.byID[c.WorkID])
	}
	for _, c := range input.Reconciliations {
		boundWorkDeadline(h.byID[c.WorkID])
	}
	if input.Continuation != nil {
		boundWorkDeadline(h.byID[input.Continuation.WorkID])
	}
	pending := &workOwnershipPending{input, callbackCtx, cancel, deadline}
	s.pending[input.ID] = pending
	var timer *time.Timer
	if h.limits == nil {
		timer = time.AfterFunc(time.Until(deadline), func() { cancel(context.DeadlineExceeded) })
	}
	h.signal()
	h.mu.Unlock()
	err = s.options.Validate(callbackCtx, copyWorkTransaction(input), *snapshot)
	if err == nil {
		err = context.Cause(callbackCtx)
	}
	cancel(context.Canceled)
	stop()
	if timer != nil {
		timer.Stop()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	s.workers--
	delete(s.inFlight, input.ID)
	delete(s.pending, input.ID)
	if err == nil && (h.finished || h.stopping || s.context.Err() != nil || input.Revision != h.ownershipRevisionLocked()) {
		err = ErrWorkOwnership
	}
	if err == nil && !h.policyNow().Before(deadline) {
		err = context.DeadlineExceeded
	}
	var plan *workEffectsPlan
	if err == nil {
		plan, err = h.prepareWorkTransactionLocked(input, e)
	}
	if err == nil {
		// Same h.mu -> sorted controller order as C3 final commit.
		controllers := map[string]*controller{}
		members := map[string]*Agent{}
		for alias, l := range h.leases {
			controllers[l.agent.c.id] = l.agent.c
			members[alias] = l.agent
		}
		ids := make([]string, 0, len(controllers))
		for id := range controllers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			controllers[id].mu.Lock()
		}
		if !h.policyNow().Before(deadline) {
			err = context.DeadlineExceeded
		} else if input.Revision.Work != h.workReadSetLocked() {
			err = ErrWorkOwnership
		} else {
			err = h.finalWorkEffectsLocked(plan, members, nil)
		}
		if err == nil {
			for _, l := range h.leases {
				if l.agent.c.closed || l.agent.c.membership != l {
					err = ErrCollaborationTools
					break
				}
			}
		}
		if err == nil {
			err = h.checkpointOwnershipCutLocked(plan)
		}
		if err == nil {
			h.applyWorkEffectsLocked(plan)
		}
		for i := len(ids) - 1; i >= 0; i-- {
			controllers[ids[i]].mu.Unlock()
		}
	}
	result := h.recordWorkTransactionLocked(input, err)
	h.signal()
	return result, err
}
func (h *Collaboration) recordWorkTransactionLocked(input WorkTransaction, err error) WorkTransactionResult {
	r := WorkTransactionResult{ID: newID(), Transaction: copyWorkTransaction(input), Applied: err == nil, Err: err}
	h.ownership.history = append(h.ownership.history, r)
	h.ownership.byID[input.ID] = r
	// The first caller owns its result just as snapshot/retry callers do.
	r.Transaction = copyWorkTransaction(r.Transaction)
	return r
}

// RunCollaborationEffect admits a scoped host operation immediately before its
// external resource transaction. The callback owns that transaction and returns
// not_started, completed, failed or unresolved. Errors/default outcomes are
// unresolved. Cancellation is not rollback proof. The stable key cannot admit a
// second callback, including after retirement; external resources must implement
// their own idempotency if needed. Callback return is actual physical settlement.
func RunCollaborationEffect(ctx context.Context, key string, callback func(context.Context) (string, error)) (string, error) {
	if ctx == nil || callback == nil || !peerName(key) {
		return "", ErrHostAccess
	}
	if err := CheckCollaborationAccess(ctx); err != nil {
		return "", err
	}
	proof, ok := ctx.Value(participantAccessKey{}).(participantAccessExecution)
	if !ok {
		return "", ErrHostAccess
	}
	stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
	if !ok || stamp.membership == nil {
		return "", ErrHostAccess
	}
	a := stamp.assignment
	h := stamp.membership.handle
	contextErr := ctx.Err()
	h.mu.Lock()
	s := h.ownership
	if s == nil || a == nil || !h.assignmentCurrentLocked(a, proof.invocation.WorkID) {
		h.mu.Unlock()
		return "", ErrWorkOwnership
	}
	if err := h.collaborationInvocationLocked(contextErr, proof.invocation, stamp, proof.operation); err != nil {
		h.mu.Unlock()
		return "", err
	}
	// Recheck the exact previously admitted grant without issuing a second access
	// audit event. Revocation/policy expiry cannot be bypassed by the first check.
	g := proof.grant
	if g.row.State != "active" || g.context.Err() != nil || !h.coordinator.options.Clock.Now().Before(g.row.ExpiresAt) {
		h.mu.Unlock()
		return "", ErrHostAccess
	}
	for _, e := range s.effects {
		if e.work == g.work && e.row.Operation == proof.operation && e.row.Resource == proof.scope.Resource && e.row.Key == key {
			h.mu.Unlock()
			return e.row.ID, ErrWorkOwnership
		}
	}
	if len(s.effects) >= s.options.MaxHistory {
		h.stopLocked(ErrCollaborationOverflow)
		h.mu.Unlock()
		return "", ErrCollaborationOverflow
	}
	e := &ownershipEffect{row: WorkEffectRecord{ID: newID(), WorkID: proof.invocation.WorkID, AssignmentID: a.row.AssignmentID, Participant: a.row.Participant, AgentID: proof.invocation.AgentID, TaskID: proof.invocation.TaskID, Epoch: a.row.Epoch, Operation: proof.operation, Resource: proof.scope.Resource, Action: proof.scope.Action, Key: key, State: "started"}, assignment: a, work: g.work}
	if err := h.checkpointEffectStartLocked(e); err != nil {
		h.checkpointFailLocked(err)
		h.mu.Unlock()
		return "", err
	}
	s.effects = append(s.effects, e)
	h.mu.Unlock()
	outcome, err := callback(ctx)
	if outcome != "not_started" && outcome != "completed" && outcome != "failed" && outcome != "unresolved" {
		outcome = "unresolved"
	}
	if err != nil && outcome != "not_started" {
		outcome = "unresolved"
	}
	h.mu.Lock()
	e.row.State = outcome
	e.row.Settled = true
	h.checkpointEffectReturnLocked(e)
	h.checkpointFencesObserveLocked()
	h.signal()
	h.mu.Unlock()
	return e.row.ID, err
}

func (h *Collaboration) retireOwnershipLivenessLocked(w *collaborationWork, old, next *assignedAssignment) {
	l := h.liveness
	if l == nil || next.row.Supervisor {
		return
	}
	previous := l.byKey[workLivenessKey{w, old}]
	if previous != nil {
		l.retireLocked(previous, "reassigned")
	}
	deadline, _ := w.context.Deadline()
	if w.assigned != nil {
		deadline = w.assigned.row.Deadline
	}
	if previous != nil {
		deadline = previous.row.Deadline
	}
	r := &workLivenessRecord{owner: l, checkpointID: newID(), key: workLivenessKey{w, next}, lease: next.lease, row: WorkLivenessState{Correlation: Correlation{CollaborationID: h.id, WorkID: w.row.WorkID, Participant: next.row.Participant}, AgentID: next.row.AgentID, AssignmentID: next.row.AssignmentID, Epoch: next.row.Epoch, Generation: 1, Deadline: deadline}}
	if next.checkpointLiveness != nil {
		r = next.checkpointLiveness
		next.checkpointLiveness = nil
	}
	l.rows = append(l.rows, r)
	l.byKey[r.key] = r
}

// Every generation shares one original slot lifetime. Physical reminders and
// callback occupancy stay with their original row until their actual owner ends.
func (l *collaborationLiveness) slotLifetimeLocked(r *workLivenessRecord) (pings, escalations, history int, physical bool) {
	for _, v := range l.rows {
		if v.key.work == r.key.work && v.row.AssignmentID == r.row.AssignmentID {
			pings += v.row.PingsIssued
			escalations += v.row.EscalationsIssued
			history += len(v.row.Pings) + len(v.row.Escalations)
			physical = physical || v.physical != nil
		}
	}
	return
}
func (h *Collaboration) retireAssignmentDeliveriesLocked(w *collaborationWork, a *assignedAssignment) {
	if h.peers == nil {
		return
	}
	for _, r := range h.peers.routes {
		if r.historical {
			continue
		}
		if r.work != w {
			continue
		}
		if r.assignment == a && !r.terminal {
			r.terminalState, r.terminalErr = "invalidated", ErrWorkOwnership
			if r.remaining == 0 {
				h.peerFinishLocked(r, "invalidated", ErrWorkOwnership)
			}
		}
		for _, d := range r.deliveries {
			if d.retires(r.assignment == a || d.assignment == a) {
				h.peerSettleDeliveryLocked(r, d, Outcome{}, ErrWorkOwnership, "invalidated")
				close(d.claimed)
			}
		}
	}
}

func (h *Collaboration) ownershipTaskQueuedLocked(r *collaborationIntentRequest, id string) {
	if h.ownership == nil || r.intent.assignment == nil {
		return
	}
	if r.intent.kind == "work" {
		r.intent.assignment.row.TaskID = id
	}
	for _, f := range h.ownership.fences {
		if f.assignment == r.intent.assignment {
			f.row.TaskIDs = appendUnique(f.row.TaskIDs, id)
		}
	}
	h.checkpointFencesObserveLocked()
}

func (h *Collaboration) retireAssignmentAccessLocked(w *collaborationWork, a *assignedAssignment) {
	p := h.participantPolicyLocked()
	if p == nil || a.lease == nil {
		return
	}
	for _, g := range p.grants {
		if g.work == w && g.lease == a.lease {
			h.participantEndGrantLocked(g, "reassigned")
		}
	}
	for _, permit := range p.permits {
		if permit.row.WorkID == w.row.WorkID && permit.lease == a.lease {
			h.participantEndPermitLocked(permit, "reassigned")
		}
	}
}

// A final permit alone is not acceptance. Once every real submitting owner has
// returned a definitive preaccept rejection, there is no started effect to ask
// the host to reconcile. A fresh explicit continuation is still required.
func (h *Collaboration) reconcileRejectedOwnershipLocked() {
	s := h.ownership
	if s == nil {
		return
	}
	for _, f := range s.fences {
		if f.historical != nil || f.row.Reconciled || len(f.row.TaskIDs) > 0 || len(f.row.EffectIDs) > 0 || f.assignment.callbacks != 0 {
			continue
		}
		proven := true
		for _, r := range f.assignment.intents {
			if !r.finished || r.taskID != "" {
				proven = false
				break
			}
		}
		if !proven {
			continue
		}
		if s.revision == ^uint64(0) || f.row.Revision == ^uint64(0) {
			h.stopLocked(ErrWorkLimit)
			return
		}
		f.row.Reconciled = true
		f.row.Revision++
		f.row.Outcome = "not_started"
		f.row.Reason = "all submitting owners proved rejection before task acceptance"
		s.revision++
	}
	h.checkpointFencesObserveLocked()
}

// InvalidateWorkOwnershipPolicy revokes pending validation read sets after an
// external host ownership-policy change, including without a coordinator.
func (h *Collaboration) InvalidateWorkOwnershipPolicy() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ownership == nil {
		return ErrUnsupportedFeature
	}
	if h.prepared || h.finished || h.stopping {
		return ErrClosed
	}
	if h.ownership.revision == ^uint64(0) {
		return ErrWorkLimit
	}
	h.ownership.revision++
	h.signal()
	return nil
}

func workOwnershipVersion(w *collaborationWork) uint64 {
	if w.assigned != nil {
		return w.assigned.row.Revision
	}
	return w.legacyRevision
}
