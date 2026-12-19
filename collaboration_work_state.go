package agents

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrWorkStatusPolicy   = typed(ErrUnavailable, "assigned work requires a host status policy")
	ErrWorkStatusStale    = typed(ErrOwnershipConflict, "work status proposal or decision is invalid or stale")
	ErrWorkReportConflict = typed(ErrOwnershipConflict, "work report key was reused with different input")
)

// WorkStatus is comparable. Native answers and individual reports never choose it.
type WorkStatus string

const (
	WorkPending    WorkStatus = "pending"
	WorkInProgress WorkStatus = "in_progress"
	WorkCompleted  WorkStatus = "completed"
	WorkFailed     WorkStatus = "failed"
	WorkCancelled  WorkStatus = "cancelled"
)

func (s WorkStatus) terminal() bool {
	return s == WorkCompleted || s == WorkFailed || s == WorkCancelled
}

// WorkAssignment names one original assignment. Supervisors run under the same
// policy as assignees; their reports confer no additional status authority.
type WorkAssignment struct {
	// Claimable declares an initially unowned slot. Candidates are finite attached aliases.
	Claimable  bool
	Candidates []string

	Participant, Responsibility string
	Supervisor                  bool
}

// AssignedWork is an explicit host proposal for aggregate work. Assignments must
// have distinct attached aliases with CollaborationWorkOperation prepared before
// Start. It shares the legacy Work ID namespace, work limits and lease owner.
type AssignedWork struct {
	Dependencies []WorkDependency

	ID, Goal    string
	Assignments []WorkAssignment
	Context     context.Context
	Limits      WorkLimits
}

// AssignedWorkOptions enables aggregate work without changing legacy Work.
// Inputs belong to the caller. Policy must honor cancellation; it runs outside
// SDK locks and native permits. Defaults: 32 assignments, 128 reports/work,
// 16 KiB per text, 128 results, 32 workers and 30 seconds per policy call.
// WorkTimeout still bounds the entire admitted lifetime. No default policy exists.
type AssignedWorkOptions struct {
	Work                                                                       <-chan AssignedWork
	Proposals                                                                  <-chan WorkStatusProposal
	StatusPolicy                                                               func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error)
	MaxAssignments, MaxReports, MaxTextBytes, ResultCapacity, MaxPolicyWorkers int
	PolicyTimeout                                                              time.Duration
}
type AssignedWorkAdmission struct {
	CollaborationID, WorkID string
	Admitted                bool
	Err                     error
}

// WorkStatusProposal is a trusted host input. Model input uses the fixed work
// operation and receives SDK attribution instead. Revision is exact, never a wildcard.
type WorkStatusProposal struct {
	WorkID, Key, Kind, Content string
	Revision                   uint64
}

// WorkReport is immutable attribution plus an individual claim, separate from
// native execution and aggregate status. Host reports have Host=true, no Correlation.
type WorkReport struct {
	ID       string
	Proposal WorkStatusProposal
	Correlation
	AssignmentID, AgentID, TaskID string
	Epoch                         uint64
	Supervisor, Host              bool
}
type WorkStatusDecision struct {
	Revision uint64
	Status   WorkStatus
	Reason   string
}

// WorkStatusResult is a receipt or policy result, not proof of native settlement.
type WorkStatusResult struct {
	Stage                   *PipelineStageDecision // Scoped pipeline policy decision; absent for ordinary work.
	participantErr          error                  // SDK-owned classification, retained beside privileged Err.
	WorkID, ReportID, State string
	Decision                WorkStatusDecision
	Err                     error
}
type WorkAssignmentSnapshot struct {
	PipelineStageID string

	Unowned, ContinuationBlocked, Retired bool
	WorkAssignment
	AssignmentID, AgentID, TaskID string
	Epoch                         uint64
	Outcome                       *Outcome
	participantErr                error // Classified outside locks for common audience projections.
}

// AssignedWorkSnapshot is privileged host data, independently copied. Settled
// means all original native, routing and policy obligations actually finished.
// A terminal Status can be visible before Settled; reports never overwrite it.
type AssignedWorkSnapshot struct {
	ReviewRevise *ReviewReviseSnapshot

	CollaborationID, WorkID, Goal  string
	Status                         WorkStatus
	Revision                       uint64
	RoomRevision                   CoordinatorRevision
	Assignments                    []WorkAssignmentSnapshot
	History                        []WorkAssignmentSnapshot
	Reports                        []WorkReport
	Results                        []WorkStatusResult
	Limits                         WorkLimits
	Deadline                       time.Time
	CancellationRequested, Settled bool
	Err                            error
}

// AssignedWorkOutcome is published once after authoritative status AND actual
// settlement. It is not an additional spending/ledger entry.
type AssignedWorkOutcome struct{ Work AssignedWorkSnapshot }

type assignmentContextKey struct{}
type assignedAssignment struct {
	historical         bool
	sourceAssignment   *checkpointAssignmentRecord
	freshIntentID      string
	checkpointNative   *checkpointNativeObserver
	checkpointClaim    *collaborationAttemptClaim
	checkpointPrompt   string
	checkpointLiveness *workLivenessRecord
	pipelineStage      int // graph index; interpreted only for a pipeline root
	pipelineContext    context.Context
	pipelineCancel     context.CancelFunc
	retiredDone        chan struct{} // Generation authority for queued pipeline inputs.

	workID         string // Immutable execution provenance, distinct from inherited context values.
	retired        bool
	callbacks      int
	effectRevision uint64
	blocked        bool
	content        string
	intents        []*collaborationIntentRequest

	row     WorkAssignmentSnapshot
	lease   *collaborationLease
	ready   chan struct{}
	task    *TaskHandle
	initial *collaborationIntentRequest
}
type assignedWorkRecord struct {
	row             AssignedWorkSnapshot
	assignments     []*assignedAssignment
	retired         []*assignedAssignment
	context         context.Context
	execution       context.Context
	cancelExecution context.CancelFunc
	reports         map[string]*workReportRecord
	workers         int
}
type workReportRecord struct {
	checkpoint     *checkpointStatusObserver
	stage          *PipelineStageReport
	policyContext  context.Context
	policyCancel   context.CancelCauseFunc
	policyDeadline time.Time

	report             WorkReport
	result             WorkStatusResult
	supervisorLease    *collaborationLease  // Private non-assignee role authority.
	supervisorRequests []*supervisorRequest // Every request sharing this idempotent report.
}
type collaborationAssigned struct {
	options    AssignedWorkOptions
	admissions chan AssignedWorkAdmission
	outcomes   chan AssignedWorkOutcome
	results    chan WorkStatusResult
	workers    int
}

func newCollaborationAssigned(options *AssignedWorkOptions, admissionCapacity, outcomeCapacity int) (*collaborationAssigned, error) {
	if options == nil {
		return nil, nil
	}
	o := *options
	fields := []*int{&o.MaxAssignments, &o.MaxReports, &o.MaxTextBytes, &o.ResultCapacity, &o.MaxPolicyWorkers}
	defaults := []int{32, 128, 16 << 10, 128, 32}
	for i, p := range fields {
		if *p < 0 {
			return nil, errors.New("assigned work capacities cannot be negative")
		}
		if *p == 0 {
			*p = defaults[i]
		}
	}
	if o.PolicyTimeout < 0 {
		return nil, errors.New("status policy timeout cannot be negative")
	}
	if o.PolicyTimeout == 0 {
		o.PolicyTimeout = 30 * time.Second
	}
	return &collaborationAssigned{options: o, admissions: make(chan AssignedWorkAdmission, admissionCapacity), outcomes: make(chan AssignedWorkOutcome, outcomeCapacity), results: make(chan WorkStatusResult, o.ResultCapacity)}, nil
}
func (h *Collaboration) AssignedAdmissions() <-chan AssignedWorkAdmission {
	if h.assigned == nil {
		return nil
	}
	return h.assigned.admissions
}
func (h *Collaboration) AssignedOutcomes() <-chan AssignedWorkOutcome {
	if h.assigned == nil {
		return nil
	}
	return h.assigned.outcomes
}
func (h *Collaboration) WorkStatusResults() <-chan WorkStatusResult {
	if h.assigned == nil {
		return nil
	}
	return h.assigned.results
}
func copyAssignedWork(s AssignedWorkSnapshot) AssignedWorkSnapshot {
	s.Reports = copyPipelineReports(s.Reports)
	s.Results = copyPipelineStatusResults(s.Results)

	s.ReviewRevise = copyRecipe(s.ReviewRevise)
	s.Assignments = copyWorkAssignments(s.Assignments)
	s.History = copyWorkAssignments(s.History)
	s.Reports = append([]WorkReport(nil), s.Reports...)
	s.Results = append([]WorkStatusResult(nil), s.Results...)
	return s
}
func copyWorkAssignments(assignments []WorkAssignmentSnapshot) []WorkAssignmentSnapshot {
	assignments = append([]WorkAssignmentSnapshot(nil), assignments...)
	for i := range assignments {
		assignments[i].Candidates = append([]string(nil), assignments[i].Candidates...)
		if assignments[i].Outcome != nil {
			v := *assignments[i].Outcome
			v.Result = copyResult(v.Result)
			assignments[i].Outcome = &v
		}
	}
	return assignments
}
func (h *Collaboration) assignedRoomRevisionLocked() CoordinatorRevision {
	r := CoordinatorRevision{Peer: h.peerRevisionLocked(), Work: h.workReadSetLocked()}
	if h.coordinator != nil {
		r.State = h.coordinator.revision
	}
	return r
}
func (h *Collaboration) assignedSnapshotLocked(w *collaborationWork) AssignedWorkSnapshot {
	s := w.assigned.row
	s.ReviewRevise = h.recipeSnapshotLocked(w)
	s.RoomRevision = h.assignedRoomRevisionLocked()
	s.Assignments = nil
	for _, a := range w.assigned.assignments {
		row := a.row
		if !a.historical {
			row.Unowned = a.lease == nil
		}
		row.ContinuationBlocked = a.blocked
		s.Assignments = append(s.Assignments, row)
	}
	for _, a := range w.assigned.retired {
		row := a.row
		if !a.historical {
			row.Unowned = a.lease == nil
		}
		row.Retired = true
		row.ContinuationBlocked = a.blocked
		s.History = append(s.History, row)
	}
	return copyAssignedWork(s)
}
func (h *Collaboration) assignedBusyLocked(alias string) bool {
	for _, w := range h.work {
		if w.assigned != nil && !w.assigned.row.Settled {
			for _, a := range allWorkAssignments(w) {
				if a.row.Participant == alias {
					return true
				}
			}
		}
	}
	return false
}
func (h *Collaboration) assignedCancelLocked(w *collaborationWork, err error) {
	r := w.assigned
	if r == nil || r.row.Settled {
		return
	}
	if !r.row.Status.terminal() {
		cause := err
		if cause == nil {
			cause = context.Canceled
		}
		h.checkpointWorkLocked(w, "cancelled", true, false, "pending", cause)
	}
	h.retireLimitWorkLocked(w)
	h.liveness.retireWorkLocked(w, "cancelled")
	r.row.CancellationRequested = true
	if !r.row.Status.terminal() {
		r.row.Status = WorkCancelled
		if r.row.Revision != ^uint64(0) {
			r.row.Revision++
		}
		if err == nil {
			err = context.Canceled
		}
		r.row.Err = err
	}
	r.cancelExecution()
	w.cancel()
	if w.routeCancel != nil {
		w.routeCancel()
	}
	h.signal()
}
func (h *Collaboration) assignedTerminalLocked(w *collaborationWork, status WorkStatus) {
	r := w.assigned
	cause := r.row.Err
	if status == WorkCancelled {
		cause = context.Canceled
	}
	h.checkpointWorkLocked(w, string(status), status == WorkCancelled, false, "pending", cause)
	r.row.Status = status
	h.retireLimitWorkLocked(w)
	h.liveness.retireWorkLocked(w, "terminal")
	if status == WorkCancelled {
		r.row.CancellationRequested = true
		r.row.Err = context.Canceled
	}
	r.row.Revision++
	// Terminal authority ends further discussion/execution, but does not pretend
	// accepted tasks or callbacks have returned or recorded accounting yet.
	r.cancelExecution()
	w.cancel()
	if w.routeCancel != nil {
		w.routeCancel()
	}
	h.signal()
}
func (h *Collaboration) assignedSettleLocked(w *collaborationWork) {
	r := w.assigned
	if r == nil || r.row.Settled || !r.row.Status.terminal() || w.callbacks != 0 || h.ownershipWorkBusyLocked(w) || r.workers != 0 || h.liveness.workWorkersLocked(w) != 0 || w.nativeActive != 0 || w.peerActive != 0 || w.supervisorActive != 0 {
		return
	}
	for _, a := range allWorkAssignments(w) {
		if a.lease != nil && a.initial != nil && a.row.Outcome == nil {
			return
		}
	}
	if h.coordinator != nil {
		for _, v := range h.coordinator.records {
			if v.route.work == w && v.validating {
				return
			}
		}
	}
	r.row.Settled = true
	outcome := AssignedWorkOutcome{Work: h.assignedSnapshotLocked(w)}
	select {
	case h.assigned.outcomes <- outcome:
		h.checkpointWorkLocked(w, "", false, false, "published", nil)
	default:
		h.checkpointWorkLocked(w, "", false, false, "overflow", nil)
		h.stopLocked(ErrCollaborationOverflow)
	}
}
func validWorkText(s string, max int) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && len(s) <= max
}
func (h *Collaboration) admitAssigned(input AssignedWork) {
	h.admitAssignedProfile(input, nil)
}
func (h *Collaboration) admitAssignedProfile(input AssignedWork, pipeline *pipelineRoot) {
	preflights := make(map[string]CollaborationEligibility)
	var preflightErr error
	if h.options.Limits != nil {
		for _, a := range input.Assignments {
			if a.Claimable {
				continue
			}
			value, err := h.admissionSpending(a.Participant)
			if err != nil {
				preflightErr = err
				break
			}
			preflights[a.Participant] = value
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.accepting {
		return
	}
	if err := h.context.Err(); err != nil {
		h.stopLocked(err)
		return
	}
	if input.ID == "" {
		input.ID = newID()
	}
	receipt := AssignedWorkAdmission{CollaborationID: h.id, WorkID: input.ID}
	err := h.validateAssignedProfileLocked(input, pipeline)
	graph, graphErr := h.stageAdmissionDependenciesLocked(input.ID, input.Dependencies)
	if err == nil {
		err = graphErr
	}
	if err == nil {
		err = h.validateWorkCountOptions(input.Limits)
	}
	if err == nil {
		err = preflightErr
	}
	if err == nil && h.limits != nil {
		for _, a := range input.Assignments {
			if a.Claimable {
				continue
			}
			if err = h.admissionSourceLocked(a.Participant, preflights[a.Participant]); err != nil {
				break
			}
		}
	}
	if err == nil {
		timeout := input.Limits.Timeout
		if timeout == 0 {
			timeout = h.options.WorkTimeout
		}
		parent := input.Context
		if parent == nil {
			parent = context.Background()
		}
		ctx, cancel := h.workContext(parent, timeout)
		execution, cancelExecution := context.WithCancel(ctx)
		deadline, _ := ctx.Deadline()
		r := &assignedWorkRecord{row: AssignedWorkSnapshot{CollaborationID: h.id, WorkID: input.ID, Goal: input.Goal, Status: WorkPending, Revision: 1, Limits: WorkLimits{Timeout: timeout}, Deadline: deadline}, context: ctx, execution: execution, cancelExecution: cancelExecution, reports: make(map[string]*workReportRecord)}
		// The internal row is not exposed as a partial Correlation. Native intents
		// and coordinator projections always use the real source participant.
		w := &collaborationWork{pipeline: pipeline, row: CollaborationWork{Correlation: Correlation{CollaborationID: h.id, WorkID: input.ID}, Goal: input.Goal}, cancel: cancel, routeContext: ctx, routeCancel: cancel, assigned: r, context: ctx}
		for index, v := range input.Assignments {
			lease := h.leases[v.Participant]
			v.Candidates = append([]string(nil), v.Candidates...)
			agentID := ""
			if lease != nil {
				agentID = lease.agent.c.id
			}
			stageID := ""
			if pipeline != nil {
				stageID = h.pipeline.Graph.graph.Stages[index].ID
			}
			r.assignments = append(r.assignments, &assignedAssignment{pipelineStage: index, workID: input.ID, row: WorkAssignmentSnapshot{PipelineStageID: stageID, WorkAssignment: v, AssignmentID: newID(), AgentID: agentID, Epoch: 1}, lease: lease, ready: make(chan struct{})})
		}
		if err := h.reserveWorkLimitsLocked(w, input.Limits, parent); err != nil {
			cancelExecution()
			cancel()
			receipt.Err = err
		} else if err := h.liveness.reserveLocked(w); err != nil {
			h.rollbackWorkLimitsLocked(w)
			cancelExecution()
			cancel()
			receipt.Err = err
		} else {
			// Capture the original read set before room admission holds controller
			// locks. Journal projection must not reacquire those controller locks.
			var roomRevision CoordinatorRevision
			if h.journal != nil {
				roomRevision = h.assignedRoomRevisionLocked()
			}
			release, roomErr := h.roomAdmissionLocked(&input)
			if roomErr == nil {
				roomErr = h.checkpointAdmitLocked(w, int64(timeout), roomRevision)
			}
			if roomErr != nil {
				release()
				h.rollbackRoomLivenessLocked(w)
				h.rollbackWorkLimitsLocked(w)
				cancelExecution()
				cancel()
				receipt.Err = roomErr
			} else {
				if w.pipeline != nil {
					h.coordinator.pipelineCapacity = append(h.coordinator.pipelineCapacity, &pipelineCapacity{work: w, remaining: h.pipeline.Graph.graph.Limits.MaxHistory, terminal: make([]bool, len(r.assignments))})
				}
				h.publishAdmissionDependenciesLocked(graph)
				h.work = append(h.work, w)
				h.byID[input.ID] = w
				h.active++
				receipt.Admitted = true
				h.admitDeliveryLocked(w)
				go func() {
					<-ctx.Done()
					h.mu.Lock()
					if !r.row.Status.terminal() {
						h.assignedCancelLocked(w, ctx.Err())
					}
					h.signal()
					h.mu.Unlock()
				}()
				h.roomCommittedLocked()
				release()
			}
		}
	} else {
		receipt.Err = err
	}
	select {
	case h.assigned.admissions <- receipt:
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
}
func (h *Collaboration) validateAssignedLocked(w AssignedWork) error {
	return h.validateAssignedProfileLocked(w, nil)
}
func (h *Collaboration) validateAssignedProfileLocked(w AssignedWork, pipeline *pipelineRoot) error {
	if h.pipeline != nil && pipeline == nil {
		return ErrPipeline
	}
	if err := h.connectionAdmissionLocked(w); err != nil {
		return err
	}
	o := h.assigned.options
	if !h.hasAssignedStatusPolicy() {
		return ErrWorkStatusPolicy
	}
	if !peerName(w.ID) || !validWorkText(w.Goal, o.MaxTextBytes) || len(w.Assignments) == 0 || len(w.Assignments) > o.MaxAssignments {
		return ErrWorkLimit
	}
	if h.byID[w.ID] != nil {
		return typed(ErrOwnershipConflict, "duplicate work ID")
	}
	if len(h.work) >= h.options.MaxWork || h.deliveryFullLocked() || h.deliverySequence == ^uint64(0) {
		return ErrWorkLimit
	}
	if w.Limits.Timeout < 0 || w.Limits.Timeout > h.options.WorkTimeout {
		return ErrWorkLimit
	}
	if w.Context != nil && w.Context.Err() != nil {
		return w.Context.Err()
	}
	seen := make(map[string]bool)
	assignees := 0
	for _, a := range w.Assignments {
		if a.Claimable {
			if h.ownership == nil || a.Participant != "" || a.Supervisor || !validWorkText(a.Responsibility, o.MaxTextBytes) || len(a.Candidates) == 0 || len(a.Candidates) > h.options.MaxParticipants {
				return ErrWorkStatusStale
			}
			if _, err := peerAliases(a.Candidates, h.options.MaxParticipants); err != nil {
				return err
			}
			for _, alias := range a.Candidates {
				if err := h.ownershipCandidateLocked(alias); err != nil {
					return err
				}
			}
			assignees++
			continue
		}
		if len(a.Candidates) != 0 || !peerName(a.Participant) || !validWorkText(a.Responsibility, o.MaxTextBytes) || (seen[a.Participant] && pipeline == nil) {
			return ErrWorkStatusStale
		}
		seen[a.Participant] = true
		if !a.Supervisor {
			assignees++
		}
		lease := h.leases[a.Participant]
		if lease == nil || lease.context.Err() != nil {
			return ErrCollaborationTools
		}
		c := lease.agent.c
		c.mu.Lock()
		state := c.collaborationTools
		good := !c.closed && c.membership == lease && state != nil && state.grants["work"]
		if good {
			op, ok := state.catalog.operations["work"]
			good = ok && reflect.ValueOf(op.definition.Execute).Pointer() == reflect.ValueOf(executeWorkOperation).Pointer() && reflect.DeepEqual(op.definition.InputSchema, clone(CollaborationWorkOperation().InputSchema))
		}
		c.mu.Unlock()
		if !good {
			return ErrCollaborationTools
		}
	}
	if assignees == 0 {
		return ErrWorkStatusStale
	}
	return nil
}
func (h *Collaboration) assignmentIntent(w *collaborationWork, a *assignedAssignment) collaborationNativeIntent {
	if w.pipeline != nil {
		return collaborationNativeIntent{kind: "assignment", assignment: a, lease: a.lease, correlation: Correlation{CollaborationID: h.id, WorkID: w.row.WorkID, Participant: a.row.Participant}, prompt: string(h.pipelinePromptLocked(w, a)), event: h.emit}
	}
	r := w.assigned
	notice := struct {
		WorkID, Goal, AssignmentID string
		Epoch, Revision            uint64
		Assignment                 WorkAssignment
		Assignments                []WorkAssignment
		Tools                      string
		Continuation               string `json:",omitempty"`
	}{WorkID: r.row.WorkID, Goal: r.row.Goal, AssignmentID: a.row.AssignmentID, Epoch: a.row.Epoch, Revision: r.row.Revision, Assignment: a.row.WorkAssignment, Tools: "Use the fixed work operation: inspect refreshes revision; progress/change/completion submit reports using assignmentId, epoch, revision, key and content. Reports and native answers do not complete aggregate work; only host Go policy does."}
	for _, v := range r.assignments {
		notice.Assignments = append(notice.Assignments, v.row.WorkAssignment)
	}
	notice.Continuation = a.content
	if w.freshInstructions {
		notice.Goal, notice.Assignment.Responsibility = a.content, a.content
		notice.Assignments = nil
	}
	encoded, _ := json.Marshal(notice)
	correlation := Correlation{CollaborationID: h.id, WorkID: r.row.WorkID, Participant: a.row.Participant}
	return collaborationNativeIntent{kind: "assignment", assignment: a, lease: a.lease, correlation: correlation, prompt: string(encoded), event: h.emit}
}
func (h *Collaboration) executeAssignment(w *collaborationWork, a *assignedAssignment) {
	defer runtime.KeepAlive(a.lease.agent)
	result, err := h.awaitNativeIntent(a.initial)
	// Arbitrary backend errors can call host code through Is/Unwrap. Classify
	// before taking collaboration/controller locks, retaining the raw evidence.
	participantErr := classifyParticipantError(err)
	h.mu.Lock()
	h.checkpointAssignmentReturnLocked(w, a)
	a.row.participantErr = participantErr
	if result.TaskID != "" {
		a.row.TaskID = result.TaskID
	}
	a.row.Outcome = &Outcome{Result: result, Err: err}
	h.assignedAdvanceLocked(w)
	h.signal()
	h.mu.Unlock()
}
func (h *Collaboration) assignedAdvanceLocked(w *collaborationWork) bool {
	r := w.assigned
	if r.row.Status.terminal() {
		return false
	}
	if r.row.Revision == ^uint64(0) {
		h.stopLocked(ErrWorkLimit)
		return false
	}
	r.row.Revision++
	return true
}

// CollaborationWorkOperation prepares fixed inspect/progress/change/completion
// actions. Model reports require the exact SDK assignment, epoch and active Run
// context. Calls return receipts, never waiting for host policy or another model.
// Bundled native HTTP collaboration calls remain ErrCollaborationOrigin.
func CollaborationWorkOperation() CollaborationOperation {
	return protocolCollaborationOperation(CollaborationOperation{Name: "work", Description: "Inspect the current assignment revision or propose progress, change or completion to host Go policy. A receipt never completes aggregate work.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{
		"action": map[string]any{"type": "string", "enum": []string{"inspect", "progress", "change", "completion"}}, "assignmentId": map[string]any{"type": "string", "minLength": 1, "maxLength": 256}, "epoch": map[string]any{"type": "integer", "minimum": 1}, "revision": map[string]any{"type": "integer", "minimum": 1}, "key": map[string]any{"type": "string", "minLength": 1, "maxLength": 256}, "content": map[string]any{"type": "string", "minLength": 1}}, "required": []string{"action", "assignmentId", "epoch"}, "additionalProperties": false}, Execute: executeWorkOperation})
}

// WorkAssignmentView is the model-visible inspect projection. It deliberately
// excludes other assignees' reports, results, host errors and policy internals.
type WorkAssignmentView struct {
	WorkID, AssignmentID string
	Epoch, Revision      uint64
	Status               WorkStatus
	Responsibility       string
}

func executeWorkOperation(ctx context.Context, inv CollaborationInvocation, input json.RawMessage) (any, error) {
	callback := protocolCallbackFromContext(ctx)
	stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
	if !ok || stamp.membership == nil || stamp.controller == nil {
		return nil, ErrCollaborationTools
	}
	h := stamp.membership.handle
	var args struct {
		Action, AssignmentID, Key, Content string
		Epoch, Revision                    uint64
	}
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, ErrWorkStatusStale
	}
	contextErr := ctx.Err()
	h.mu.Lock()
	callback.finishLocked(h)
	defer h.mu.Unlock()
	w := h.byID[inv.WorkID]
	if h.assigned == nil || w == nil || w.assigned == nil || h.finished || h.context.Err() != nil {
		return nil, ErrCollaborationTools
	}
	a := stamp.assignment
	if a == nil || a.retired || a.blocked || a.row.AssignmentID != args.AssignmentID || a.row.Epoch != args.Epoch || a.lease != stamp.membership || a.row.Participant != inv.Participant || a.row.AgentID != inv.AgentID {
		return nil, ErrCollaborationTools
	}
	belongs := false
	for _, v := range w.assigned.assignments {
		if v == a {
			belongs = true
		}
	}
	if !belongs {
		return nil, ErrCollaborationTools
	}
	c := stamp.controller
	c.mu.Lock()
	state := c.collaborationTools
	valid := !c.closed && inv.TaskID == stamp.taskID && inv.AgentID == c.id && c.running != nil && c.running.id == inv.TaskID && c.running.ctx.Err() == nil && stamp.assignment == a && c.membership == a.lease && h.leases[inv.Participant] == a.lease && a.lease.context.Err() == nil && state != nil && state.grants["work"] && state.grantRevision == inv.GrantRevision && a.lease.revision == inv.MembershipRevision && stamp.correlation == inv.Correlation && inv.CollaborationID == h.id && contextErr == nil
	c.mu.Unlock()
	if !valid {
		return nil, ErrCollaborationTools
	}
	r := w.assigned
	if args.Action == "inspect" {
		if args.Key != "" || args.Content != "" || args.Revision != 0 {
			return nil, ErrWorkStatusStale
		}
		return WorkAssignmentView{WorkID: inv.WorkID, AssignmentID: a.row.AssignmentID, Epoch: a.row.Epoch, Revision: r.row.Revision, Status: r.row.Status, Responsibility: a.row.Responsibility}, nil
	}
	report := WorkReport{Proposal: WorkStatusProposal{WorkID: inv.WorkID, Key: args.Key, Kind: args.Action, Content: args.Content, Revision: args.Revision}, Correlation: inv.Correlation, AssignmentID: a.row.AssignmentID, AgentID: inv.AgentID, TaskID: inv.TaskID, Epoch: a.row.Epoch, Supervisor: a.row.Supervisor}
	receipt, err := h.admitWorkReportLocked(w, report)
	// Model receipts expose no host policy reasons or arbitrary error diagnostics.
	receipt.Decision = WorkStatusDecision{}
	receipt.Stage = nil
	if receipt.Err != nil {
		receipt.Err = projectParticipantError(receipt.Err, receipt.participantErr)
	}
	return receipt, err
}
func (h *Collaboration) hostWorkProposal(p WorkStatusProposal) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !peerName(p.WorkID) {
		h.publishWorkStatusLocked(WorkStatusResult{State: "rejected", Err: ErrWorkStatusStale})
		return
	}
	w := h.byID[p.WorkID]
	if w == nil || w.assigned == nil {
		h.publishWorkStatusLocked(WorkStatusResult{WorkID: p.WorkID, State: "rejected", Err: ErrWorkStatusStale})
		return
	}
	_, err := h.admitWorkReportLocked(w, WorkReport{Proposal: p, Host: true})
	if err != nil {
		h.publishWorkStatusLocked(WorkStatusResult{WorkID: p.WorkID, State: "rejected", Err: err})
	}
}
func (h *Collaboration) admitWorkReportLocked(w *collaborationWork, report WorkReport) (WorkStatusResult, error) {
	return h.admitPipelineReportLocked(w, report, nil)
}
func (h *Collaboration) admitPipelineReportLocked(w *collaborationWork, report WorkReport, stage *PipelineStageReport) (WorkStatusResult, error) {
	if w.historical {
		return WorkStatusResult{}, ErrWorkUnresolved
	}
	o := h.assigned.options
	r := w.assigned
	p := report.Proposal
	if !peerName(p.Key) || !validWorkText(p.Content, o.MaxTextBytes) || (p.Kind != "progress" && p.Kind != "change" && p.Kind != "completion") {
		return WorkStatusResult{}, ErrWorkStatusStale
	}
	source := report.AssignmentID
	if report.Host {
		source = "host"
	}
	key := workReportKey(source, report.Epoch, p.Key)
	if old := r.reports[key]; old != nil {
		// A later native turn can retry the same assignment report, but cannot
		// rewrite its original task attribution. Payload and expected revision match.
		if old.report.Proposal != p || old.report.Epoch != report.Epoch {
			return WorkStatusResult{}, ErrWorkReportConflict
		}
		return copyPipelineStatusResults([]WorkStatusResult{old.result})[0], nil
	}
	if r.row.Status.terminal() || r.context.Err() != nil || p.Revision != r.row.Revision {
		return WorkStatusResult{}, ErrWorkStatusStale
	}
	if len(r.row.Reports) >= o.MaxReports || h.assigned.workers >= o.MaxPolicyWorkers {
		h.stopLocked(ErrCollaborationOverflow)
		return WorkStatusResult{}, ErrCollaborationOverflow
	}
	if r.row.Revision == ^uint64(0) {
		h.stopLocked(ErrWorkLimit)
		return WorkStatusResult{}, ErrWorkLimit
	}
	report.ID = newID()
	observer, observationErr := h.checkpointReportLocked(w, report, stage)
	if observationErr != nil {
		return WorkStatusResult{}, observationErr
	}
	if !h.assignedAdvanceLocked(w) {
		return WorkStatusResult{}, ErrWorkLimit
	}
	result := WorkStatusResult{WorkID: p.WorkID, ReportID: report.ID, State: "pending"}
	rec := &workReportRecord{checkpoint: observer, report: report, stage: copyPipelineStageReport(stage), result: result}
	r.reports[key] = rec
	r.row.Reports = append(r.row.Reports, report)
	if !report.Host && !report.Supervisor && stage == nil {
		for _, a := range r.assignments {
			if a.row.AssignmentID == report.AssignmentID {
				h.liveness.updatedLocked(w, a, report)
				break
			}
		}
	}
	if h.limits != nil {
		duration := o.PolicyTimeout
		if duration > h.limits.works[w.row.WorkID].row.Effective.CoordinationTimeout {
			duration = h.limits.works[w.row.WorkID].row.Effective.CoordinationTimeout
		}
		rec.policyDeadline = h.limitClock.Now().Add(duration)
		if w.limitDeadline.Before(rec.policyDeadline) {
			rec.policyDeadline = w.limitDeadline
		}
		rec.policyContext, rec.policyCancel = context.WithCancelCause(r.context)
		h.signal()
	}
	r.workers++
	h.assigned.workers++
	snapshot := h.assignedSnapshotLocked(w)
	pipelineSnapshot := h.pipelineWorkSnapshotLocked(w, snapshot)
	go h.evaluateWorkReport(w, rec, snapshot, pipelineSnapshot)
	return result, nil
}
func (h *Collaboration) publishWorkStatusLocked(result WorkStatusResult) bool {
	select {
	case h.assigned.results <- copyPipelineStatusResults([]WorkStatusResult{result})[0]:
		return true
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
	return false
}
func (h *Collaboration) evaluateWorkReport(w *collaborationWork, rec *workReportRecord, snapshot AssignedWorkSnapshot, pipelineSnapshot PipelineWorkSnapshot) {
	r := w.assigned
	var ctx context.Context
	var cancel context.CancelFunc
	if rec.policyContext != nil {
		ctx = rec.policyContext
		cancel = func() { rec.policyCancel(context.Canceled) }
	} else {
		ctx, cancel = context.WithTimeout(r.context, h.assigned.options.PolicyTimeout)
	}
	report := copyPipelineReports([]WorkReport{rec.report})[0]
	var decision WorkStatusDecision
	var stageDecision *PipelineStageDecision
	var err error
	h.mu.Lock()
	invokeErr := rec.checkpoint.invokeLocked()
	h.mu.Unlock()
	if invokeErr != nil {
		err = invokeErr
	} else if w.pipeline != nil {
		d, e := h.pipeline.StatusPolicy(ctx, PipelineWorkReport{WorkReport: report, Stage: copyPipelineStageReport(rec.stage)}, copyPipelineWorkSnapshot(pipelineSnapshot))
		decision = WorkStatusDecision{Revision: d.Revision, Status: d.Status, Reason: d.Reason}
		stageDecision = copyPipelineStageDecision(d.Stage)
		err = e
	} else {
		decision, err = h.assigned.options.StatusPolicy(ctx, report, copyAssignedWork(snapshot))
	}
	callbackErr := ctx.Err()
	if observationErr := rec.checkpoint.returned(decision, stageDecision, err, callbackErr); observationErr != nil && err == nil {
		err = observationErr
	}
	policyDeadline, _ := ctx.Deadline()
	if rec.policyContext != nil {
		policyDeadline = rec.policyDeadline
		// The first context cause distinguishes deadline expiry from earlier
		// parent cancellation. Classify arbitrary callback errors outside locks,
		// preserving their original wrapped evidence alongside the timeout.
		if context.Cause(ctx) == context.DeadlineExceeded {
			callbackErr = context.DeadlineExceeded
			if errors.Is(err, context.Canceled) {
				err = errors.Join(err, context.DeadlineExceeded)
			}
		}
	}
	cancel()
	h.mu.Lock()
	defer h.mu.Unlock()
	if err == nil {
		err = callbackErr
		if err == nil && !h.policyNow().Before(policyDeadline) {
			err = context.DeadlineExceeded
		}
	}
	if err == nil && (r.context.Err() != nil || r.row.Status.terminal() || r.row.Revision != snapshot.Revision || h.assignedRoomRevisionLocked() != snapshot.RoomRevision || decision.Revision != snapshot.Revision) {
		err = ErrWorkStatusStale
	}
	// Keep all assignment controllers locked through the terminal commit.
	// External Close does not require h.mu; a room revision hash alone cannot
	// attest that a borrowed instance is still live.
	unlock, authorityErr := h.assignedAuthorityLocked(w, rec.supervisorLease)
	if err == nil {
		err = authorityErr
		if !h.policyNow().Before(policyDeadline) {
			err = context.DeadlineExceeded
		}
	}
	if !utf8.ValidString(decision.Reason) || len(decision.Reason) > h.assigned.options.MaxTextBytes {
		if err == nil {
			err = ErrWorkStatusStale
		}
		decision = WorkStatusDecision{}
	}
	if decision.Status != "" && decision.Status != WorkInProgress && !decision.Status.terminal() {
		if err == nil {
			err = ErrWorkStatusStale
		}
		decision = WorkStatusDecision{}
	}
	state := "unchanged"
	if err == nil {
		err = h.pipelineStageDecisionPreparedLocked(w, rec.stage, decision, stageDecision, false)
		if err == nil && stageDecision != nil {
			state = "committed"
		}
	}
	if err == nil && decision.Status != "" && r.row.Revision == ^uint64(0) {
		err = ErrWorkLimit
	}
	if err == nil && decision.Status != "" {
		state = "committed"
	}
	if err != nil {
		state = "rejected"
	}
	projectedResult := WorkStatusResult{WorkID: r.row.WorkID, ReportID: rec.report.ID, State: state, Decision: decision, Stage: stageDecision, Err: err}
	if observationErr := rec.checkpoint.finalizeLocked(w, projectedResult); observationErr != nil {
		err = observationErr
		state = "rejected"
		h.checkpointFailLocked(observationErr)
	}
	if err == nil {
		err = h.pipelineStageDecisionLocked(w, rec.stage, decision, stageDecision)
	}
	if err == nil && decision.Status != "" {
		if r.row.Revision == ^uint64(0) {
			err = ErrWorkLimit
		} else if decision.Status.terminal() {
			h.assignedTerminalLocked(w, decision.Status)
			state = "committed"
		} else {
			r.row.Status = decision.Status
			r.row.Revision++
			state = "committed"
		}
	}
	unlock()
	if err != nil {
		state = "rejected"
	}
	// Keep the worker reservation while classifying arbitrary policy errors
	// outside every SDK lock. Reentrant host hooks can inspect committed state.
	h.mu.Unlock()
	participantErr := classifyParticipantError(err)
	h.mu.Lock()
	rec.result = WorkStatusResult{WorkID: r.row.WorkID, ReportID: rec.report.ID, State: state, Decision: decision, Stage: stageDecision, Err: err, participantErr: participantErr}
	r.row.Results = append(r.row.Results, rec.result)

	rec.policyCancel = nil
	r.workers--
	h.assigned.workers--
	h.supervisorStatusResultLocked(rec)
	published := h.publishWorkStatusLocked(rec.result)
	rec.checkpoint.publishLocked(published)
	h.signal()
}

// h.mu is held. Returned unlock releases the stable controller read set.
func (h *Collaboration) assignedAuthorityLocked(w *collaborationWork, supervisor *collaborationLease) (func(), error) {
	controllers := make(map[string]*controller)
	for _, a := range w.assigned.assignments {
		if a.lease != nil {
			controllers[a.lease.agent.c.id] = a.lease.agent.c
		}
	}
	if supervisor != nil {
		controllers[supervisor.agent.c.id] = supervisor.agent.c
	}
	ids := make([]string, 0, len(controllers))
	for id := range controllers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		controllers[id].mu.Lock()
	}
	unlock := func() {
		for i := len(ids) - 1; i >= 0; i-- {
			controllers[ids[i]].mu.Unlock()
		}
	}
	for _, a := range w.assigned.assignments {
		if a.lease == nil || a.blocked {
			return unlock, ErrWorkStatusStale
		}
		c := a.lease.agent.c
		if h.leases[a.row.Participant] != a.lease || c.closed || c.ctx.Err() != nil || c.membership != a.lease || a.lease.context.Err() != nil {
			return unlock, ErrCollaborationTools
		}
	}
	if supervisor != nil && !h.supervisorLeaseValidLocked(supervisor) {
		return unlock, ErrSupervisorConfiguration
	}
	if h.context.Err() != nil || w.assigned.context.Err() != nil || !h.policyNow().Before(w.assigned.row.Deadline) {
		return unlock, ErrWorkStatusStale
	}
	return unlock, nil
}

// InterruptAssignment targets only the original submitted assignment, including
// submission failure. A same-work peer/repair turn can never become the target.
func (h *Collaboration) InterruptAssignment(ctx context.Context, workID, assignmentID string) (InterruptResult, error) {
	return h.InterruptAssignmentEpoch(ctx, workID, assignmentID, 1)
}

// InterruptAssignmentEpoch targets only the exact retained ownership generation.
// It never redirects a control request to a successor sharing the stable slot ID.
func (h *Collaboration) InterruptAssignmentEpoch(ctx context.Context, workID, assignmentID string, epoch uint64) (InterruptResult, error) {
	if ctx == nil {
		return InterruptResult{}, typed(ErrUnavailable, "interruption context is required")
	}
	ctx, cancel := context.WithTimeout(ctx, interruptTimeout)
	defer cancel()
	h.mu.Lock()
	w := h.byID[workID]
	var a *assignedAssignment
	if w != nil && w.assigned != nil {
		for _, v := range allWorkAssignments(w) {
			if v.row.AssignmentID == assignmentID && v.row.Epoch == epoch && v.lease != nil {
				a = v
			}
		}
	}
	if h.finished || a == nil || a.row.Outcome != nil {
		h.mu.Unlock()
		return InterruptResult{}, typed(ErrUnavailable, "assignment is no longer active")
	}
	ready := a.ready
	lease := a.lease
	h.mu.Unlock()
	select {
	case <-ready:
	case <-ctx.Done():
		return InterruptResult{}, ctx.Err()
	}
	h.mu.Lock()
	task := a.task
	h.mu.Unlock()
	if task == nil {
		return InterruptResult{}, typed(ErrUnavailable, "assignment has no accepted message")
	}
	defer runtime.KeepAlive(lease.agent)
	return lease.agent.c.interrupt(ctx, h, task)
}

func (h *Collaboration) coordinatorWorkProjectionLocked(w *collaborationWork, source PeerProposal) CollaborationWork {
	if w.assigned == nil {
		row := w.row
		if w.freshInstructions {
			row.Goal = w.legacyOwner.content
		}
		return row
	}
	row := CollaborationWork{Correlation: source.Correlation, AgentID: source.AgentID, Goal: w.assigned.row.Goal, State: string(w.assigned.row.Status)}
	if w.freshInstructions {
		for _, a := range w.assigned.assignments {
			if a.row.AssignmentID == source.AssignmentID {
				row.Goal = a.content
			}
		}
	}
	for _, a := range w.assigned.assignments {
		row.Assignments = append(row.Assignments, a.row)
	}
	row.Assignments = copyWorkAssignments(row.Assignments)
	return row
}

// assignedOwnsEventLocked recognizes only the original admitted assignment and
// its exact queued task under the retained lease. task.queued records TaskID
// before Backend.Run/child observation can start, independently of publication
// of the original TaskHandle. Completed original turns retain that attribution.
func (h *Collaboration) assignedOwnsEventLocked(c *controller, e Event, origin *collaborationLease) bool {
	w := h.byID[e.WorkID]
	if w == nil || w.assigned == nil || origin == nil || origin.context.Err() != nil || e.TaskID == "" || e.AgentID != c.id || e.CollaborationID != h.id {
		return false
	}
	for _, a := range allWorkAssignments(w) {
		if a.lease == origin && h.leases[e.Participant] == a.lease && a.lease.agent.c == c && a.row.Participant == e.Participant && a.row.AgentID == e.AgentID && a.row.TaskID == e.TaskID {
			return true
		}
	}
	return false
}
