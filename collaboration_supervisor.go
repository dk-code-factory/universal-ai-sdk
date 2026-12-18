package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"runtime"
	"sort"
	"time"
)

var ErrSupervisorConfiguration = typed(ErrOwnershipConflict, "supervisor requires a separate idle agent with CoordinatorOutputSchema")

// SupervisorOptions bounds one dedicated, serialized C3 adapter. Zero values
// default to 32 pending, 128 requests, 256 submission attempts, eight/root, one
// schema repair, 64 KiB prompt/response, 128 results and 30 seconds/turn. Queueing
// and execution share TurnTimeout and never extend C3's original deadline.
// Candidates is an immutable host registry of prepared membership candidates.
// AllowStatusSuggestions explicitly authorizes this non-assignee to submit W1
// reports; the host StatusPolicy alone controls their effect.
type SupervisorOptions struct {
	MaxPending, MaxRequests, MaxTurns, MaxTurnsPerRoot, MaxRepairs int
	MaxPromptBytes, MaxResponseBytes, ResultCapacity               int
	TurnTimeout                                                    time.Duration
	Candidates                                                     map[string]*Agent
	AllowStatusSuggestions                                         bool
}

// SupervisorWorkView exposes only the status and exact revision needed to make
// a suggestion. Private assignee reports and host policy evidence are excluded.
type SupervisorWorkView struct {
	WorkID   string
	Status   WorkStatus
	Revision uint64
}
type SupervisorRequest struct {
	Request    CoordinatorRequest
	Status     *SupervisorWorkView
	Candidates []string
	Repair     int
	Diagnostic string
}
type SupervisorTurn struct {
	Attempt         int
	Outcome         Outcome
	PreparedRequest *SupervisorRequest // copied pre-Backend execution view, when prepared
}

// SupervisorResult preserves actual task outcomes separately from C3 and W1
// receipts. It is an observation, never an extra spending ledger entry.
type SupervisorResult struct {
	RequestID, RootID, ProposalID, WorkID, Participant, AgentID, State string
	Turns                                                              []SupervisorTurn
	Response                                                           *SupervisorResponse
	Decision                                                           *CoordinatorResult
	Status                                                             *WorkStatusResult
	StatusResult                                                       *WorkStatusResult // Final W1 policy result, also on WorkStatusResults.
	Err                                                                error
}
type SupervisorSnapshot struct {
	Participant, AgentID string
	Epoch                uint64
	Attached             bool
	Records              []SupervisorResult
}
type supervisorRequest struct {
	historical           bool
	checkpoint           *checkpointSupervisorObserver
	request              SupervisorRequest
	deadline             time.Time
	record               SupervisorResult
	source               *coordinatorRecord
	ack                  chan CoordinatorResult
	decisionID           string
	statusRoomRevision   CoordinatorRevision
	lease                *collaborationLease
	tasks                map[string]bool
	statusPending        bool // W3 policy keeps this work obligation through physical return
	workActive, finished bool // exactly one request-owned supervisorActive reservation
}
type collaborationSupervisor struct {
	options        SupervisorOptions
	alias          string
	lease          *collaborationLease
	context        context.Context
	cancel         context.CancelFunc
	queue          chan *supervisorRequest
	results        chan SupervisorResult
	records        []*supervisorRequest
	byRequest      map[string]*supervisorRequest
	rootTurns      map[string]int
	active, turns  int
	policies       int
	roleID         string
	attached       bool
	historicalRole *checkpointParticipantRecord // Original role evidence, without lease authority.
}

func normalizeSupervisorOptions(o SupervisorOptions) (SupervisorOptions, error) {
	fields := []*int{&o.MaxPending, &o.MaxRequests, &o.MaxTurns, &o.MaxTurnsPerRoot, &o.MaxPromptBytes, &o.MaxResponseBytes, &o.ResultCapacity}
	defaults := []int{32, 128, 256, 8, 64 << 10, 64 << 10, 128}
	for i, p := range fields {
		if *p < 0 {
			return o, ErrSupervisorConfiguration
		}
		if *p == 0 {
			*p = defaults[i]
		}
	}
	if o.MaxRepairs < 0 || o.TurnTimeout < 0 {
		return o, ErrSupervisorConfiguration
	}
	if o.MaxRepairs == 0 {
		o.MaxRepairs = 1
	}
	if o.TurnTimeout == 0 {
		o.TurnTimeout = 30 * time.Second
	}
	if len(o.Candidates) > 64 {
		return o, ErrSupervisorConfiguration
	}
	o.Candidates = maps.Clone(o.Candidates)
	for key, a := range o.Candidates {
		if !peerName(key) || a == nil || a.c == nil {
			return o, ErrSupervisorConfiguration
		}
	}
	return o, nil
}

// AttachSupervisor exclusively borrows a caller-started agent. Initial attachment
// must precede the first C3 request and excludes a code Decisions input. Idle
// detachment permits reattachment with a fresh role epoch. The role grants no
// participant membership or collaboration-tool authority. Ordinary tools stay
// unchanged. A different Orchestrator retains its own concurrency/budget domain.
func (h *Collaboration) AttachSupervisor(alias string, agent *Agent, options SupervisorOptions) error {
	o, err := normalizeSupervisorOptions(options)
	if err != nil {
		return err
	}
	if !peerName(alias) || agent == nil || agent.c == nil {
		return ErrSupervisorConfiguration
	}
	canonical, err := compileOutputSchema(CoordinatorOutputSchema())
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.accepting || h.context.Err() != nil {
		return ErrClosed
	}
	if h.limits != nil {
		if o.TurnTimeout > h.limits.effective.CoordinationTimeout {
			o.TurnTimeout = h.limits.effective.CoordinationTimeout
		}
		if o.MaxRepairs > h.limits.effective.MaxRepairsPerRoot {
			o.MaxRepairs = h.limits.effective.MaxRepairsPerRoot
		}
	}
	old := h.supervisor
	if h.coordinator == nil || h.coordinator.options.Decisions != nil || old == nil && len(h.coordinator.records) != 0 || old != nil && (old.attached || old.active != 0 || old.policies != 0) {
		return ErrSupervisorConfiguration
	}
	epoch := uint64(1)
	if old != nil {
		if old.lease.revision == ^uint64(0) {
			return ErrWorkLimit
		}
		epoch = old.lease.revision + 1
	}
	if h.leases[alias] != nil {
		return ErrAgentLeased
	}
	c := agent.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.ctx.Err() != nil {
		return ErrClosed
	}
	if c.lease != nil {
		return ErrAgentLeased
	}
	if c.forkReserved || c.unfinishedLocked() {
		return ErrAgentBusy
	}
	output := c.team.outputs[c.name]
	if output == nil || !reflect.DeepEqual(output.document, canonical.document) {
		return ErrSupervisorConfiguration
	}
	life, cancel := context.WithCancel(c.ctx)
	lease := &collaborationLease{agent: agent, handle: h, stop: make(chan struct{}), context: life, cancel: cancel, revision: epoch}
	ctx, stop := context.WithCancel(h.context)
	s := &collaborationSupervisor{options: o, alias: alias, lease: lease, context: ctx, cancel: stop, queue: make(chan *supervisorRequest, o.MaxPending), results: make(chan SupervisorResult, o.ResultCapacity), byRequest: make(map[string]*supervisorRequest), rootTurns: make(map[string]int), attached: true}
	s.roleID = newID()
	if old != nil {
		// History, turn budgets and the read-only output survive reattachment.
		// Each worker and request retains its immutable old role capability.
		if old.options.ResultCapacity != o.ResultCapacity {
			cancel()
			stop()
			return ErrSupervisorConfiguration
		}
		s.results = old.results
		s.records = append([]*supervisorRequest(nil), old.records...)
		s.byRequest = maps.Clone(old.byRequest)
		s.rootTurns = maps.Clone(old.rootTurns)
		s.turns = old.turns
	}
	grantRevision := uint64(0)
	if c.collaborationTools != nil {
		grantRevision = c.collaborationTools.grantRevision
	}
	configuration, err := h.checkpointSupervisorConfigurationLocked(o)
	if err == nil {
		err = h.checkpointAttachLocked(alias, "supervisor", lease, h.membershipRevision, grantRevision, configuration...)
	}
	if err != nil {
		cancel()
		stop()
		return err
	}
	// c.membership deliberately remains nil: owned submission needs c.lease,
	// while privileged participant operations require actual membership.
	c.lease = h
	h.supervisor = s
	go h.supervisorLoop(s)
	go func() {
		select {
		case <-c.ctx.Done():
			h.mu.Lock()
			if s.attached {
				h.stopLocked(ErrClosed)
			}
			h.mu.Unlock()
		case <-lease.stop:
		}
	}()
	return nil
}

// DetachSupervisor releases an idle borrowed agent. This adapter's policy is
// then unavailable until explicit reattachment under a fresh role epoch. Earlier
// requests, tasks and child origins never acquire that new authority.
func (h *Collaboration) DetachSupervisor() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.supervisor
	if s == nil || !s.attached {
		return ErrSupervisorConfiguration
	}
	c := s.lease.agent.c
	c.mu.Lock()
	busy := c.unfinishedLocked()
	c.mu.Unlock()
	if s.active != 0 || s.policies != 0 || busy {
		return ErrAgentBusy
	}
	h.supervisorReleaseLocked()
	return nil
}
func (h *Collaboration) SupervisorResults() <-chan SupervisorResult {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.supervisor == nil {
		return nil
	}
	return h.supervisor.results
}
func (h *Collaboration) supervisorReleaseLocked() {
	s := h.supervisor
	if s == nil || !s.attached {
		return
	}
	h.checkpointReleaseLocked(s.lease, h.membershipRevision)
	h.invalidateLimitLeaseLocked(s.lease)
	c := s.lease.agent.c
	c.mu.Lock()
	if c.lease == h {
		c.lease = nil
	}
	c.mu.Unlock()
	s.attached = false
	s.cancel()
	s.lease.cancel()
	close(s.lease.stop)
}
func (h *Collaboration) supervisorStopLocked() {
	if s := h.supervisor; s != nil {
		s.cancel()
		if s.lease != nil {
			h.invalidateLimitLeaseLocked(s.lease)
			s.lease.cancel()
		}
	}
}
func (h *Collaboration) supervisorBusyLocked() bool {
	return h.supervisor != nil && (h.supervisor.active != 0 || h.supervisor.policies != 0)
}
func copySupervisorResult(r SupervisorResult) SupervisorResult {
	r.Turns = append([]SupervisorTurn(nil), r.Turns...)
	for i := range r.Turns {
		r.Turns[i].Outcome.Result = copyResult(r.Turns[i].Outcome.Result)
		r.Turns[i].PreparedRequest = copySupervisorRequest(r.Turns[i].PreparedRequest)
	}
	r.Response = copySupervisorResponse(r.Response)
	if r.Decision != nil {
		v := copyCoordinatorResult(*r.Decision)
		r.Decision = &v
	}
	if r.Status != nil {
		v := *r.Status
		r.Status = &v
	}
	if r.StatusResult != nil {
		v := *r.StatusResult
		r.StatusResult = &v
	}
	return r
}
func (h *Collaboration) supervisorSnapshotLocked() *SupervisorSnapshot {
	s := h.supervisor
	if s == nil || h.prepared {
		return nil
	}
	out := &SupervisorSnapshot{Participant: s.alias, Attached: s.attached}
	if s.lease != nil {
		out.AgentID, out.Epoch = s.lease.agent.c.id, s.lease.revision
	} else if p := s.historicalRole; p != nil {
		out.AgentID, out.Epoch = p.AgentID, p.LeaseRevision
	}
	for _, r := range s.records {
		out.Records = append(out.Records, copySupervisorResult(r.record))
	}
	return out
}

// Called only by the original C3 proposal owner, before the request is exposed.
func (h *Collaboration) supervisorAdmitLocked(source *coordinatorRecord) error {
	s := h.supervisor
	if s == nil {
		return nil
	}
	if !s.attached || s.context.Err() != nil {
		return ErrCoordinatorClosed
	}
	if s.active >= s.options.MaxPending || len(s.records) >= s.options.MaxRequests {
		return ErrCollaborationOverflow
	}
	req := h.projectCoordinatorRequestLocked(source.row.Request, participantAudience{coordinator: true})
	// A structured prompt never invokes arbitrary error MarshalJSON/Error
	// callbacks under h.mu or discloses their private diagnostics to a model.
	if req.Work.Outcome != nil {
		req.Work.Outcome.Outcome.Err = nil
	}
	for i := range req.Work.Assignments {
		if req.Work.Assignments[i].Outcome != nil {
			req.Work.Assignments[i].Outcome.Err = nil
		}
	}
	deadline := h.coordinator.options.Clock.Now().Add(s.options.TurnTimeout)
	if req.Deadline.Before(deadline) {
		deadline = req.Deadline
	}
	r := &supervisorRequest{request: SupervisorRequest{Request: req}, deadline: deadline, source: source, ack: make(chan CoordinatorResult, 1), record: SupervisorResult{RequestID: req.ID, RootID: req.RootID, ProposalID: req.Proposal.ProposalID, WorkID: req.Proposal.WorkID, Participant: s.alias, AgentID: s.lease.agent.c.id, State: "pending"}}
	r.lease = s.lease
	r.statusRoomRevision = req.Revision
	r.tasks = make(map[string]bool)
	if s.options.AllowStatusSuggestions && source.route.work.assigned != nil {
		w := source.route.work.assigned.row
		r.request.Status = &SupervisorWorkView{WorkID: w.WorkID, Status: w.Status, Revision: w.Revision}
	}
	for key := range s.options.Candidates {
		r.request.Candidates = append(r.request.Candidates, key)
	}
	sort.Strings(r.request.Candidates)
	if err := h.checkpointSupervisorAdmitLocked(s, r); err != nil {
		return err
	}
	s.records = append(s.records, r)
	s.byRequest[req.ID] = r
	s.active++
	source.route.work.supervisorActive++
	r.workActive = true
	select {
	case s.queue <- r:
		return nil
	default:
		return ErrCollaborationOverflow
	}
}

// Called by C3's sole result recorder, including asynchronous host validation.
func (h *Collaboration) supervisorDecisionResultLocked(result CoordinatorResult) {
	if s := h.supervisor; s != nil {
		if r := s.byRequest[result.RequestID]; r != nil && !r.historical && r.decisionID != "" && r.decisionID == result.Decision.ID {
			stored := copyCoordinatorResult(result)
			r.record.Decision = &stored
			_ = h.checkpointSupervisorLocked(r, "decision", result.Err)
			if result.Applied {
				// Only this exact atomic C3 commit may advance the associated
				// suggestion's room read set. Never adopt unrelated current state
				// after a rejected/stale decision or after releasing the ACK lock.
				r.statusRoomRevision = h.coordinatorRevisionLocked()
			}
			select {
			case r.ack <- copyCoordinatorResult(result):
			default:
			}
		}
	}
}
func (h *Collaboration) supervisorLoop(s *collaborationSupervisor) {
	defer runtime.KeepAlive(s.lease.agent)
	for {
		// Once shutdown is known, drain before dispatching another request.
		// The accepted turn above this boundary has still settled physically.
		if s.context.Err() != nil {
			h.supervisorDrain(s)
			return
		}
		select {
		case r := <-s.queue:
			if s.context.Err() != nil {
				h.supervisorFinish(s, r, "cancelled", nil)
				h.supervisorDrain(s)
				return
			}
			h.supervisorRun(s, r)
		case <-s.context.Done():
			h.supervisorDrain(s)
			return
		}
	}
}
func (h *Collaboration) supervisorDrain(s *collaborationSupervisor) {
	for {
		select {
		case r := <-s.queue:
			h.supervisorFinish(s, r, "cancelled", nil)
		default:
			return
		}
	}
}

// h.mu is held. Every failed/cancelled terminal producer retains its explicit
// error and the original C3/route/role causes. Successful decisions stay separate
// because their own commit may legitimately cancel the completed route.
func (h *Collaboration) supervisorTerminalErrorLocked(s *collaborationSupervisor, r *supervisorRequest, err error) error {
	err = errors.Join(err, r.source.row.Err, context.Cause(r.source.route.context), context.Cause(s.context))
	if err != nil {
		return err
	}
	if !h.coordinator.options.Clock.Now().Before(r.request.Request.Deadline) {
		return context.DeadlineExceeded
	}
	return ErrCoordinatorClosed
}
func (h *Collaboration) supervisorFinish(s *collaborationSupervisor, r *supervisorRequest, state string, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if state != "decided" || err != nil {
		err = h.supervisorTerminalErrorLocked(s, r, err)
	}
	r.record.State = state
	r.record.Err = err
	if err != nil && !r.source.route.terminal && (r.source.row.State == "pending" || r.source.row.State == "repair") {
		h.coordinatorTerminateLocked(r.source, "rejected", err)
	}
	s.active--
	r.finished = true
	if !r.statusPending && r.workActive {
		r.source.route.work.supervisorActive--
		r.workActive = false
	}
	_ = h.checkpointSupervisorLocked(r, "finished", err)
	select {
	case s.results <- copySupervisorResult(r.record):
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
	h.signal()
}
func (h *Collaboration) supervisorRun(s *collaborationSupervisor, r *supervisorRequest) {
	state, runErr := "failed", error(nil)
	defer func() { h.supervisorFinish(s, r, state, runErr) }()
	req := r.request.Request
	for repair := 0; repair <= s.options.MaxRepairs; repair++ {
		h.mu.Lock()
		expired := !h.coordinator.options.Clock.Now().Before(req.Deadline)
		if s.context.Err() != nil || r.source.route.context.Err() != nil || r.source.row.State != "pending" || expired {
			// The common terminal recorder selects the retained cause.
			h.mu.Unlock()
			return
		}
		if !h.coordinator.options.Clock.Now().Before(r.deadline) {
			h.mu.Unlock()
			runErr = context.DeadlineExceeded
			return
		}
		if req.Revision != h.coordinatorRevisionLocked() && h.ownership == nil && h.pipeline == nil {
			h.mu.Unlock()
			runErr = ErrCoordinatorDecision
			return
		}
		if s.turns >= s.options.MaxTurns || s.rootTurns[req.RootID] >= s.options.MaxTurnsPerRoot {
			h.mu.Unlock()
			runErr = ErrWorkLimit
			return
		}
		r.request.Repair = repair
		if repair > 0 {
			r.request.Diagnostic = "The previous structured response failed local schema or envelope validation. Return one complete response matching the unchanged request and schema."
		}
		prompt, err := json.Marshal(r.request)
		if err != nil || len(prompt) > s.options.MaxPromptBytes {
			h.mu.Unlock()
			runErr = ErrCollaborationOverflow
			return
		}
		if h.limits != nil && repair > 0 {
			if err := h.limits.recordRepairLocked(req.Proposal.WorkID, req.RootID, req.ID+"-schema-"+fmt.Sprint(repair), "schema", req.RootDeadline, h.limitClock.Now()); err != nil {
				h.mu.Unlock()
				runErr = err
				return
			}
		}
		r.record.State = "queued"
		if r.checkpoint != nil {
			r.checkpoint.nativeID = ""
		}
		if err := h.checkpointSupervisorLocked(r, "turn", nil); err != nil {
			h.mu.Unlock()
			runErr = err
			return
		}
		s.turns++
		s.rootTurns[req.RootID]++
		ctx, cancel := context.WithCancelCause(r.source.route.context)
		stopSupervisor := context.AfterFunc(s.context, func() { cancel(context.Cause(s.context)) })
		timer := h.newDeadlineTimer(h.coordinator.options.Clock, r.deadline)
		h.mu.Unlock()
		turnDone := make(chan struct{})
		go func() {
			select {
			case <-timer.C():
				cancel(context.DeadlineExceeded)
			case <-turnDone:
			}
		}()
		ctx = context.WithValue(ctx, supervisorObservationKey{}, s.lease)
		var execution *supervisorExecutionView
		if h.ownership != nil || h.pipeline != nil {
			execution = &supervisorExecutionView{handle: h, supervisor: s, request: r, repair: repair}
			ctx = context.WithValue(ctx, supervisorExecutionKey{}, execution)
		}
		kind := "supervisor"
		if repair > 0 {
			kind = "schema_repair"
		}
		result, taskErr := h.runNativeIntent(ctx, collaborationNativeIntent{supervisor: r, kind: kind, rootID: req.RootID, proposalID: req.Proposal.ProposalID, deadline: r.deadline, lease: s.lease, correlation: Correlation{CollaborationID: h.id, WorkID: req.Proposal.WorkID, Participant: s.alias}, prompt: string(prompt), event: func(e Event) {
			if e.Type == "task.queued" {
				h.mu.Lock()
				r.tasks[e.TaskID] = true
				h.mu.Unlock()
			}
			h.emit(e)
		}})
		timedErr := context.Cause(ctx)
		cancel(context.Canceled)
		stopSupervisor()
		timer.Stop()
		close(turnDone)
		h.mu.Lock()
		req = copyCoordinatorRequest(r.request.Request)
		turn := SupervisorTurn{Attempt: repair, Outcome: Outcome{Result: copyResult(result), Err: taskErr}}
		if execution != nil {
			turn.PreparedRequest = copySupervisorRequest(execution.prepared)
		}
		r.record.Turns = append(r.record.Turns, turn)
		observationErr := h.checkpointSupervisorLocked(r, "returned", taskErr)
		h.mu.Unlock()
		if observationErr != nil {
			runErr = observationErr
			return
		}
		if timedErr != nil {
			runErr = timedErr
			return
		}
		_, localSchemaFailure := taskErr.(*structuredValidationFailure)
		if taskErr != nil && !localSchemaFailure {
			runErr = taskErr
			return
		}
		var response SupervisorResponse
		decodeErr := taskErr
		if decodeErr == nil {
			if len(result.Structured) > s.options.MaxResponseBytes {
				decodeErr = ErrInvalidStructuredOutput
			} else {
				response, decodeErr = DecodeStructured[SupervisorResponse](result)
			}
		}
		var decision CoordinatorDecision
		if decodeErr == nil {
			decision, decodeErr = supervisorResponseDecision(response, req, s.options.Candidates)
		}
		if decodeErr != nil {
			if repair < s.options.MaxRepairs {
				h.mu.Lock()
				observationErr := h.checkpointSupervisorLocked(r, "repair", decodeErr)
				h.mu.Unlock()
				if observationErr != nil {
					runErr = observationErr
					return
				}
				continue
			}
			runErr = decodeErr
			return
		}
		h.mu.Lock()
		r.record.Response = copySupervisorResponse(&response)
		r.decisionID = decision.ID
		r.record.State = "submitted"
		observationErr = h.checkpointSupervisorLocked(r, "proposal", nil)
		h.mu.Unlock()
		if observationErr != nil {
			runErr = observationErr
			return
		}
		h.coordinatorDecision(decision)
		// Retain processing ownership through the original C3 result recorder,
		// even when cancellation ends its route while a host validator returns.
		h.mu.Lock()
		_, validating := h.coordinator.inFlight[decision.ID]
		stored, recorded := h.coordinator.byDecision[decision.ID]
		h.mu.Unlock()
		var receipt CoordinatorResult
		select {
		case receipt = <-r.ack:
		default:
			if validating {
				receipt = <-r.ack
			} else if recorded && reflect.DeepEqual(stored.Decision, decision) {
				receipt = stored
			} else {
				return
			}
		}
		h.mu.Lock()
		r.record.Decision = &receipt
		h.mu.Unlock()
		if response.Status != nil {
			h.supervisorStatus(s, r, result, *response.Status)
		}
		state = "decided"
		runErr = receipt.Err
		return
	}
}
func (h *Collaboration) supervisorStatus(s *collaborationSupervisor, r *supervisorRequest, result Result, p SupervisorStatusSuggestion) {
	h.mu.Lock()
	defer h.mu.Unlock()
	w := r.source.route.work
	receipt := WorkStatusResult{WorkID: r.record.WorkID, State: "rejected", Err: ErrWorkStatusPolicy}
	c := s.lease.agent.c
	c.mu.Lock()
	live := h.supervisorLeaseValidLocked(s.lease)
	c.mu.Unlock()
	if s.options.AllowStatusSuggestions && r.request.Status != nil && h.hasAssignedStatusPolicy() && w.assigned != nil && live && r.tasks[result.TaskID] {
		if p.Revision != r.request.Status.Revision || r.statusRoomRevision != h.coordinatorRevisionLocked() {
			receipt.Err = ErrWorkStatusStale
		} else {
			report := WorkReport{Proposal: WorkStatusProposal{WorkID: r.record.WorkID, Key: p.Key, Kind: p.Kind, Content: p.Content, Revision: p.Revision}, Correlation: Correlation{CollaborationID: h.id, WorkID: r.record.WorkID, Participant: s.alias}, AssignmentID: s.roleID, AgentID: s.lease.agent.c.id, TaskID: result.TaskID, Epoch: s.lease.revision, Supervisor: true}
			var err error
			receipt, err = h.admitWorkReportLocked(w, report)
			if err == nil {
				rec := w.assigned.reports[workReportKey(report.AssignmentID, report.Epoch, p.Key)]
				if rec.supervisorLease == nil {
					rec.supervisorLease = s.lease
					s.policies++
				}
				rec.supervisorRequests = append(rec.supervisorRequests, r)
				if rec.result.State != "pending" {
					// A duplicate may arrive after the single policy callback has
					// finished. Preserve that final result on this request as well.
					final := rec.result
					r.record.StatusResult = &final
				} else if h.ownership != nil || h.pipeline != nil {
					r.statusPending = true
				}
			}
			if err != nil {
				receipt = WorkStatusResult{WorkID: r.record.WorkID, State: "rejected", Err: err}
			}
		}
	}
	r.record.Status = &receipt
	_ = h.checkpointSupervisorLocked(r, "status", receipt.Err)
	if receipt.State == "rejected" && h.assigned != nil {
		h.publishWorkStatusLocked(receipt)
	}
}

// All callers hold h.mu; Valid additionally requires the controller lock in the
// common final read set. Role identity is a private capability, never echoed IDs.
func (h *Collaboration) supervisorLeaseValidLocked(lease *collaborationLease) bool {
	s := h.supervisor
	if s == nil || s.lease != lease || !s.attached || s.context.Err() != nil || lease.context.Err() != nil {
		return false
	}
	c := lease.agent.c
	return c.lease == h && c.membership == nil && !c.closed && c.ctx.Err() == nil && !c.forkReserved
}
func (h *Collaboration) supervisorDecisionLeaseLocked(r *coordinatorRecord, d CoordinatorDecision) *collaborationLease {
	if h.supervisor == nil || r == nil {
		return nil
	}
	v := h.supervisor.byRequest[r.row.Request.ID]
	if v == nil || v.decisionID != d.ID {
		return nil
	}
	return v.lease
}
func (h *Collaboration) supervisorDecisionCheckLocked(r *coordinatorRecord, d CoordinatorDecision) error {
	lease := h.supervisorDecisionLeaseLocked(r, d)
	if lease == nil {
		return nil
	}
	c := lease.agent.c
	c.mu.Lock()
	valid := h.supervisorLeaseValidLocked(lease) && !c.unfinishedLocked()
	c.mu.Unlock()
	if !valid {
		return ErrSupervisorConfiguration
	}
	return nil
}
func (h *Collaboration) supervisorStatusResultLocked(rec *workReportRecord) {
	if rec.supervisorLease == nil {
		return
	}
	for _, request := range rec.supervisorRequests {
		result := rec.result
		request.record.StatusResult = &result
		request.statusPending = false
		_ = h.checkpointSupervisorLocked(request, "status_final", result.Err)
		if request.finished && request.workActive {
			request.source.route.work.supervisorActive--
			request.workActive = false
		}
	}
	if s := h.supervisor; s != nil && s.lease == rec.supervisorLease {
		s.policies--
	}
}

type supervisorObservationKey struct{}

func (h *Collaboration) supervisorOwnsEventLocked(c *controller, e Event, origin *collaborationLease) bool {
	s := h.supervisor
	if s == nil || !s.attached || s.lease != origin || s.alias != e.Participant || s.lease.agent.c != c || origin.context.Err() != nil {
		return false
	}
	for _, r := range s.records {
		if r.lease == origin && r.record.WorkID == e.WorkID && r.tasks[e.TaskID] {
			return true
		}
	}
	return false
}
