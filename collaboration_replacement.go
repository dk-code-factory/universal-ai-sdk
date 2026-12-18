package agents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

var ErrReplacement = errors.New("invalid or stale participant replacement")

// HandoffArtifact is untrusted descriptive data. The SDK does not open Reference.
type HandoffArtifact struct{ ID, Reference, Digest, MediaType, Description string }
type HandoffMaterial struct {
	Summary   string
	Artifacts []HandoffArtifact
}

// ReplacementAssignment binds approval to every live responsibility of the source.
type ReplacementAssignment struct {
	WorkID, AssignmentID string
	Revision, Epoch      uint64
}
type ReplacementRequest struct {
	ID, Participant, AgentID, Profile, Reason string
	Revision                                  CoordinatorRevision
	Assignments                               []ReplacementAssignment
	Material                                  HandoffMaterial
}
type ReplacementPreparation struct {
	Request   ReplacementRequest
	RequestID string
	Deadline  time.Time
	Digest    string
}

// ReplacementCandidate is the actual prepared catalog, not an inferred profile.
// Agent is borrowed and remains caller-owned on every outcome.
type ReplacementOperation struct {
	Name, Description string
	InputSchema       map[string]any
	Granted           bool
}
type ReplacementCandidate struct {
	Catalog []ReplacementOperation

	Agent       *Agent
	AgentID     string
	Operations  []string
	Preparation ReplacementPreparation
}
type ReplacementOptions struct {
	Factory                                                         func(context.Context, ReplacementPreparation) (*Agent, error)
	Validate                                                        func(context.Context, ReplacementCandidate) error
	MaxRequests, MaxWorkers, MaxAssignments, MaxBytes, MaxArtifacts int
	Timeout                                                         time.Duration
}
type ReplacementRecord struct {
	FactoryReturned, Validated bool
	FactoryErr                 error
	Catalog                    []ReplacementOperation

	Preparation                         ReplacementPreparation
	DecisionID, State, CandidateAgentID string
	Applied                             bool
	Err                                 error
}
type replacementRecord struct {
	historical bool
	checkpoint *checkpointReplacementOwner
	row        ReplacementRecord
	source     *collaborationLease
	context    context.Context
	cancel     context.CancelFunc
	stop       func() bool
	done       chan struct{}
	candidate  *Agent
	reserved   bool
	readset    string
	decision   CoordinatorDecision
	worker     bool
}

func copyReplacementRequest(r ReplacementRequest) ReplacementRequest {
	r.Assignments = append([]ReplacementAssignment(nil), r.Assignments...)
	r.Material.Artifacts = append([]HandoffArtifact(nil), r.Material.Artifacts...)
	return r
}
func copyReplacementPreparation(p ReplacementPreparation) ReplacementPreparation {
	p.Request = copyReplacementRequest(p.Request)
	return p
}
func copyReplacementRecord(r ReplacementRecord) ReplacementRecord {
	r.Preparation = copyReplacementPreparation(r.Preparation)
	r.Catalog = append([]ReplacementOperation(nil), r.Catalog...)
	for i := range r.Catalog {
		r.Catalog[i].InputSchema = clone(r.Catalog[i].InputSchema)
	}
	return r
}

// EnableReplacements configures caller-owned preparation before work is admitted.
// Approval uses CoordinatorRequests/CoordinatorDecision with Kind "replace".
// Both callbacks must honor cancellation; Done waits for their actual return.
func (h *Collaboration) EnableReplacements(o ReplacementOptions) error {
	return h.enableReplacements(o, false)
}

func (h *Collaboration) enableReplacements(o ReplacementOptions, allocating bool) error {
	if h == nil || o.Factory == nil || o.Validate == nil {
		return ErrReplacement
	}
	fields := []*int{&o.MaxRequests, &o.MaxWorkers, &o.MaxAssignments, &o.MaxBytes, &o.MaxArtifacts}
	for i, p := range fields {
		if *p < 0 {
			return ErrReplacement
		}
		if *p == 0 {
			*p = []int{128, 4, 128, 64 << 10, 64}[i]
		}
	}
	if o.Timeout < 0 {
		return ErrReplacement
	}
	if o.Timeout == 0 {
		o.Timeout = 30 * time.Second
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.coordinator == nil || h.prepared && !allocating || h.finished || len(h.work) != 0 || h.coordinator.replacementOptions != nil {
		return ErrReplacement
	}
	if h.ownership == nil {
		if err := h.initWorkOwnership(&WorkOwnershipOptions{}); err != nil {
			return err
		}
	}
	if err := h.checkpointReplacementConfigurationLocked(o); err != nil {
		return err
	}
	h.coordinator.replacementOptions = &o
	h.coordinator.replacements = map[string]*replacementRecord{}
	return nil
}
func (h *Collaboration) replacementAssignmentsLocked(source *collaborationLease) []ReplacementAssignment {
	var out []ReplacementAssignment
	for _, w := range h.work {
		if w.assigned != nil {
			if w.assigned.row.Status.terminal() {
				continue
			}
			for _, a := range w.assigned.assignments {
				if a.lease == source && (w.pipeline == nil || h.pipelineRecordLocked(w, a, "seal") == nil) {
					out = append(out, ReplacementAssignment{w.row.WorkID, a.row.AssignmentID, w.assigned.row.Revision, a.row.Epoch})
				}
			}
		} else if w.legacyOwner != nil && w.legacyOwner.lease == source && w.row.Outcome == nil {
			a := w.legacyOwner
			out = append(out, ReplacementAssignment{w.row.WorkID, a.row.AssignmentID, w.legacyRevision, a.row.Epoch})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].WorkID == out[j].WorkID {
			return out[i].AssignmentID < out[j].AssignmentID
		}
		return out[i].WorkID < out[j].WorkID
	})
	return out
}

// ReplacementView captures the complete expected ownership set. The host supplies
// its own key, selected profile, reason and bounded untrusted material afterward.
func (h *Collaboration) ReplacementView(participant string) (ReplacementRequest, error) {
	if h == nil {
		return ReplacementRequest{}, ErrReplacement
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.coordinator == nil || h.coordinator.replacementOptions == nil || h.leases[participant] == nil {
		return ReplacementRequest{}, ErrReplacement
	}
	l := h.leases[participant]
	return ReplacementRequest{Participant: participant, AgentID: l.agent.c.id, Revision: h.coordinatorRevisionLocked(), Assignments: h.replacementAssignmentsLocked(l)}, nil
}
func replacementBounded(r ReplacementRequest, o ReplacementOptions) bool {
	if !peerName(r.ID) || !peerName(r.Participant) || !peerName(r.Profile) || len(r.Assignments) > o.MaxAssignments || len(r.Material.Artifacts) > o.MaxArtifacts {
		return false
	}
	for _, v := range []string{r.AgentID, r.Profile, r.Reason, r.Material.Summary} {
		if !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return false
		}
	}
	seen := map[string]bool{}
	for _, a := range r.Material.Artifacts {
		for _, v := range []string{a.Reference, a.Digest, a.MediaType, a.Description} {
			if !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
				return false
			}
		}
		if !peerName(a.ID) || seen[a.ID] {
			return false
		}
		seen[a.ID] = true
		if a.Digest != "" {
			if len(a.Digest) != 64 {
				return false
			}
			if _, err := hex.DecodeString(a.Digest); err != nil {
				return false
			}
		}
	}
	data, err := json.Marshal(r)
	return err == nil && len(data) <= o.MaxBytes && utf8.Valid(data) && utf8.ValidString(r.Reason) && strings.TrimSpace(r.Reason) != ""
}

// RequestReplacement reserves one immutable C3 proposal; it never invokes a factory.
// Identical retries return the original request identity, including after replacement.
func (h *Collaboration) RequestReplacement(ctx context.Context, input ReplacementRequest) (ReplacementRecord, error) {
	return h.requestReplacement(ctx, input, nil, nil, "")
}

// expectedSource is an opaque capability from the genuine Run callback. Public
// host requests use the complete explicit revision/readset instead.
func (h *Collaboration) requestReplacement(ctx context.Context, input ReplacementRequest, expectedSource *collaborationLease, expectedAssignment *assignedAssignment, workID string) (ReplacementRecord, error) {
	if h == nil || ctx == nil {
		return ReplacementRecord{}, ErrReplacement
	}
	if err := ctx.Err(); err != nil {
		return ReplacementRecord{}, err
	}
	callerDeadline, callerHasDeadline := ctx.Deadline()
	life, cancel := context.WithCancel(ctx)
	accepted := false
	defer func() {
		if !accepted {
			cancel()
		}
	}()
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.coordinator
	if c == nil || c.replacementOptions == nil {
		return ReplacementRecord{}, ErrUnsupportedFeature
	}
	if expectedSource != nil && (h.leases[input.Participant] != expectedSource || expectedSource.agent.c.id != input.AgentID || !h.assignmentCurrentLocked(expectedAssignment, workID)) {
		return ReplacementRecord{}, ErrReplacement
	}
	if old := c.replacements[input.ID]; old != nil {
		if old.historical {
			return copyReplacementRecord(old.row), ErrWorkUnresolved
		}
		if reflect.DeepEqual(old.row.Preparation.Request, input) {
			return copyReplacementRecord(old.row), nil
		}
		return ReplacementRecord{}, ErrPeerConflict
	}
	o := *c.replacementOptions
	if h.protocolStoppedLocked() || c.closed || h.context.Err() != nil {
		return ReplacementRecord{}, ErrClosed
	}
	if !replacementBounded(input, o) {
		return ReplacementRecord{}, ErrReplacement
	}
	source := h.leases[input.Participant]
	if source == nil || source.agent.c.id != input.AgentID || input.Revision != h.coordinatorRevisionLocked() || !reflect.DeepEqual(input.Assignments, h.replacementAssignmentsLocked(source)) {
		return ReplacementRecord{}, ErrReplacement
	}
	if err := h.replacementCapacityLocked(input); err != nil {
		return ReplacementRecord{}, err
	}
	if len(c.replacements) >= o.MaxRequests || len(c.decisions)+c.workers >= c.options.MaxDecisions {
		return ReplacementRecord{}, ErrWorkLimit
	}
	for _, r := range c.replacements {
		if r.source == source && (r.row.State == "pending" || r.worker) {
			return ReplacementRecord{}, ErrAgentBusy
		}
	}
	now := c.options.Clock.Now()
	duration := o.Timeout
	if duration > c.options.Timeout {
		duration = c.options.Timeout
	}
	if h.limits != nil && duration > h.limits.effective.CoordinationTimeout {
		duration = h.limits.effective.CoordinationTimeout
	}
	deadline := now.Add(duration)
	if callerHasDeadline && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	for _, a := range input.Assignments {
		w := h.byID[a.WorkID]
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
	if !now.Before(deadline) {
		return ReplacementRecord{}, context.DeadlineExceeded
	}
	r := &replacementRecord{source: source, context: life, cancel: cancel, done: make(chan struct{}), readset: h.workReadSetLocked()}
	p := ReplacementPreparation{Request: copyReplacementRequest(input), RequestID: newID(), Deadline: deadline}
	b, _ := json.Marshal(p)
	sum := sha256.Sum256(b)
	p.Digest = hex.EncodeToString(sum[:])
	req := CoordinatorRequest{ID: p.RequestID, RootID: p.RequestID, Kind: "replacement", Proposal: PeerProposal{ProposalID: input.ID, Correlation: Correlation{CollaborationID: h.id, Participant: input.Participant}, AgentID: input.AgentID}, Revision: input.Revision, CreatedAt: now, Deadline: deadline, RootDeadline: deadline, Replacement: &p}
	data, marshalErr := json.Marshal(req)
	if marshalErr != nil || len(data) > c.options.MaxBytes {
		h.stopLocked(ErrCollaborationOverflow)
		return ReplacementRecord{}, ErrCollaborationOverflow
	}
	r.row = ReplacementRecord{Preparation: p, State: "pending"}
	observer, checkpointErr := h.checkpointReplacementClaimLocked(r, "admitted")
	if checkpointErr != nil {
		return ReplacementRecord{}, checkpointErr
	}
	if observer != nil {
		r.checkpoint = &checkpointReplacementOwner{request: observer}
	}
	c.replacements[input.ID] = r
	c.replacementOrder = append(c.replacementOrder, r)
	r.stop = context.AfterFunc(h.context, cancel)
	accepted = true
	timer := h.newDeadlineTimer(c.options.Clock, deadline)
	go func() {
		defer timer.Stop()
		select {
		case <-timer.C():
			h.mu.Lock()
			h.replacementFinishLocked(r, "expired", context.DeadlineExceeded)
			h.mu.Unlock()
		case <-life.Done():
			h.mu.Lock()
			h.replacementFinishLocked(r, "cancelled", life.Err())
			h.mu.Unlock()
		case <-r.done:
		}
	}()
	select {
	case c.requests <- copyCoordinatorRequest(req):
	default:
		h.replacementFinishLocked(r, "rejected", ErrCollaborationOverflow)
		h.stopLocked(ErrCollaborationOverflow)
		return copyReplacementRecord(r.row), ErrCollaborationOverflow
	}
	return copyReplacementRecord(r.row), nil
}

// ReplacementSnapshot returns copied audit data. It carries no Agent capabilities.
func (h *Collaboration) ReplacementSnapshot() []ReplacementRecord {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []ReplacementRecord
	if h.coordinator != nil {
		for _, r := range h.coordinator.replacementOrder {
			out = append(out, copyReplacementRecord(r.row))
		}
	}
	return out
}

// ReplacementCandidate returns the borrowed actual candidate, including rejected
// or late results. It never starts, closes or transfers ownership to the SDK.
func (h *Collaboration) ReplacementAgent(id string) (*Agent, error) {
	if h == nil {
		return nil, ErrReplacement
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.coordinator == nil {
		return nil, ErrReplacement
	}
	r := h.coordinator.replacements[id]
	if r == nil {
		return nil, ErrReplacement
	}
	if r.historical {
		return nil, ErrWorkUnresolved
	}
	return r.candidate, r.row.Err
}
func (h *Collaboration) replacementFinishLocked(r *replacementRecord, state string, err error) {
	if r.historical {
		return
	}
	if r.row.State == "committed" || r.row.State == "rejected" || r.row.State == "expired" || r.row.State == "cancelled" {
		return
	}
	r.row.State, r.row.Err = state, err
	h.checkpointReplacementOutcomeLocked(r)
	r.cancel()
	if r.stop != nil {
		r.stop()
	}
	close(r.done)
	h.signal()
}
func (h *Collaboration) replacementCheckLocked(r *replacementRecord) error {
	if r.historical {
		return ErrWorkUnresolved
	}
	if h.protocolStoppedLocked() || h.coordinator.closed {
		return ErrClosed
	}
	if err := r.context.Err(); err != nil {
		return err
	}
	if !h.coordinator.options.Clock.Now().Before(r.row.Preparation.Deadline) {
		return context.DeadlineExceeded
	}
	p := r.row.Preparation.Request
	source := r.source.agent.c
	source.mu.Lock()
	valid := !source.closed && source.ctx.Err() == nil && source.membership == r.source && source.lease == h && r.source.context.Err() == nil
	source.mu.Unlock()
	if !valid {
		return ErrClosed
	}
	if h.leases[p.Participant] != r.source || p.Revision != h.coordinatorRevisionLocked() || r.readset != h.workReadSetLocked() || !reflect.DeepEqual(p.Assignments, h.replacementAssignmentsLocked(r.source)) {
		return ErrReplacement
	}
	return nil
}

// This is the replacement variant of the existing C3 decision owner. It shares
// decision identity/history, revisions, worker quotas, output overflow and shutdown.
func (h *Collaboration) replacementDecisionLocked(r *replacementRecord, d CoordinatorDecision) {
	c := h.coordinator
	if r.historical {
		h.coordinatorRecordDecisionLocked(nil, d, ErrWorkUnresolved)
		return
	}
	if old, ok := c.byDecision[d.ID]; ok {
		if reflect.DeepEqual(old.Decision, d) {
			if e := h.checkpointDecisionAuditLocked(d, "observed", old.Err); e != nil {
				h.checkpointFailLocked(e)
			}
			h.coordinatorPublishLocked(old)
		} else {
			if e := h.checkpointDecisionAuditLocked(d, "conflict", ErrPeerConflict); e != nil {
				h.checkpointFailLocked(e)
			}
			h.stopLocked(ErrPeerConflict)
		}
		return
	}
	if r.worker {
		if !reflect.DeepEqual(r.decision, d) {
			h.stopLocked(ErrPeerConflict)
		}
		return
	}
	if len(c.decisions)+c.workers >= c.options.MaxDecisions {
		h.stopLocked(ErrCollaborationOverflow)
		return
	}
	err := h.replacementCheckLocked(r)
	if err == nil && h.journal != nil && !checkpointRecordLabel(d.ID) {
		err = ErrReplacement
	}
	if err == nil && (!peerName(d.ID) || !utf8.ValidString(d.Reason) || r.row.State != "pending" || d.ProposalID != r.row.Preparation.Request.ID || d.WorkID != "" || d.Revision != r.row.Preparation.Request.Revision || !coordinatorNoEffects(d.Effects) || len(d.Recipients) > 0 || d.Content != "" || d.Guidance != "" || (d.Kind != "replace" && d.Kind != "reject")) {
		err = ErrReplacement
	}
	if err != nil {
		h.coordinatorRecordDecisionLocked(nil, d, err)
		return
	}
	if d.Kind == "reject" {
		r.row.DecisionID = d.ID
		h.replacementFinishLocked(r, "rejected", ErrReplacement)
		h.coordinatorRecordDecisionLocked(nil, d, nil)
		return
	}
	if c.workers >= c.options.MaxWorkers || c.workers >= c.replacementOptions.MaxWorkers {
		h.coordinatorRecordDecisionLocked(nil, d, ErrWorkLimit)
		return
	}
	r.worker = true
	r.decision = copyCoordinatorDecision(d)
	r.row.DecisionID = d.ID
	r.row.State = "preparing"
	factory, checkpointErr := h.checkpointReplacementClaimLocked(r, "factory")
	if checkpointErr != nil {
		r.worker = false
		h.replacementFinishLocked(r, "rejected", checkpointErr)
		h.coordinatorRecordDecisionLocked(nil, d, checkpointErr)
		return
	}
	if r.checkpoint != nil {
		r.checkpoint.factory = factory
	}
	c.workers++
	c.inFlight[d.ID] = d
	go h.prepareReplacement(r)
}
func (h *Collaboration) prepareReplacement(r *replacementRecord) {
	o := *h.coordinator.replacementOptions
	a, err := o.Factory(r.context, copyReplacementPreparation(r.row.Preparation))
	h.mu.Lock()
	r.row.FactoryReturned = true
	r.row.FactoryErr = err
	r.candidate = a
	if a != nil && a.c != nil {
		r.row.CandidateAgentID = a.c.id
	}
	if r.checkpoint != nil {
		if e := r.checkpoint.factory.observeLocked("factory_returned", r.row.CandidateAgentID, err); err == nil {
			err = e
		}
	}
	if err == nil {
		err = h.replacementCheckLocked(r)
	}
	var candidate ReplacementCandidate
	if err == nil {
		err = h.reserveReplacementCandidateLocked(r)
		if err == nil {
			candidate = ReplacementCandidate{Agent: a, AgentID: a.c.id, Preparation: copyReplacementPreparation(r.row.Preparation)}
			for name := range a.c.collaborationTools.catalog.operations {
				candidate.Operations = append(candidate.Operations, name)
				op := a.c.collaborationTools.catalog.operations[name].definition
				candidate.Catalog = append(candidate.Catalog, ReplacementOperation{Name: name, Description: op.Description, InputSchema: clone(op.InputSchema), Granted: a.c.collaborationTools.grants[name]})
			}
			sort.Strings(candidate.Operations)
			sort.Slice(candidate.Catalog, func(i, j int) bool { return candidate.Catalog[i].Name < candidate.Catalog[j].Name })
		}
	}
	r.row.Catalog = copyReplacementRecord(ReplacementRecord{Catalog: candidate.Catalog}).Catalog
	if err == nil {
		validator, e := h.checkpointReplacementClaimLocked(r, "candidate")
		if r.checkpoint != nil {
			r.checkpoint.validator = validator
		}
		err = e
		if err == nil {
			err = validator.observeLocked("validator", "", nil)
		}
		if err != nil && validator != nil {
			_ = validator.observeLocked("validator_returned", "", err)
		}
	}
	h.mu.Unlock()
	validated := false
	if err == nil {
		err = o.Validate(r.context, candidate)
		validated = err == nil
	}
	// Error interfaces are caller code; classification must remain outside locks.
	projected := classifyParticipantError(err)
	h.mu.Lock()
	defer h.mu.Unlock()
	r.row.Validated = validated
	if r.checkpoint != nil && r.checkpoint.validator != nil && !r.checkpoint.validator.terminal {
		if e := r.checkpoint.validator.observeLocked("validator_returned", "", err); err == nil {
			err = e
		}
	}
	if err == nil {
		err = h.checkpointReplacementApprovedLocked(r)
	}
	if err == nil {
		err = h.replacementCommitLocked(r)
	}
	if r.reserved {
		a.c.mu.Lock()
		a.c.forkReserved = false
		a.c.mu.Unlock()
		r.reserved = false
	}
	c := h.coordinator
	c.workers--
	delete(c.inFlight, r.decision.ID)
	r.worker = false
	if err != nil {
		h.replacementFinishLocked(r, "rejected", err)
		if err == ErrCollaborationOverflow {
			h.stopLocked(err)
		}
	}
	h.coordinatorRecordDecisionLocked(nil, r.decision, err, projected)
	h.signal()
}
func (h *Collaboration) reserveReplacementCandidateLocked(r *replacementRecord) error {
	a := r.candidate
	if a == nil || a.c == nil || a == r.source.agent || a.c.id == r.source.agent.c.id {
		return ErrReplacement
	}
	c := a.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.ctx.Err() != nil || c.interruptLost {
		return ErrClosed
	}
	if c.lease != nil {
		return ErrAgentLeased
	}
	if c.forkReserved || c.unfinishedLocked() {
		return ErrAgentBusy
	}
	if !h.replacementCandidateReadyLocked(c, r.row.Preparation.Request) {
		return ErrCollaborationTools
	}
	if c.collaborationTools.grantRevision == ^uint64(0) {
		return ErrReplacement
	}
	c.forkReserved = true
	r.reserved = true
	return nil
}

// A synchronous output stop cannot interrupt a lock-protected coordinator or
// replacement write set. It runs with ordinary stop semantics after all writes and controller
// unlocks, exactly as a concurrent Stop/Close caller waiting for h.mu would.
type replacementCommitStop struct {
	requested bool
	err       error
}

// replacementCommitLocked is C3's replacement effect. All failure checks precede
// writes, under h.mu and the complete sorted source/candidate controller lock set.
func (h *Collaboration) replacementCommitLocked(r *replacementRecord) error {
	if err := h.replacementCheckLocked(r); err != nil {
		return err
	}
	p := r.row.Preparation.Request
	if err := h.replacementCapacityLocked(p); err != nil {
		return err
	}
	c := h.coordinator
	s := h.ownership
	source, target := r.source.agent.c, r.candidate.c
	controllers := []*controller{source, target}
	for _, current := range h.leases {
		if current.agent.c != source && current.agent.c != target {
			controllers = append(controllers, current.agent.c)
		}
	}
	sort.Slice(controllers, func(i, j int) bool { return controllers[i].id < controllers[j].id })
	for _, v := range controllers {
		v.mu.Lock()
	}
	var writeStop *replacementCommitStop
	var checkpointCut *checkpointReplacementCut
	defer func() {
		if checkpointCut != nil {
			checkpointCut.commit(h.coordinatorRevisionLocked(controllers...))
		}
		for i := len(controllers) - 1; i >= 0; i-- {
			controllers[i].mu.Unlock()
		}
		if writeStop != nil {
			h.replacementWrite = nil
			if writeStop.requested {
				h.stopLocked(writeStop.err)
			}
		}
	}()
	if source.closed || source.ctx.Err() != nil || source.membership != r.source || source.lease != h || !r.reserved || !target.forkReserved || target.closed || target.ctx.Err() != nil || target.interruptLost || target.unfinishedLocked() || target.lease != nil || !h.replacementCandidateReadyLocked(target, p) {
		return ErrReplacement
	}
	if p.Revision != h.coordinatorRevisionLocked(controllers...) || r.readset != h.workReadSetLocked() || !reflect.DeepEqual(p.Assignments, h.replacementAssignmentsLocked(r.source)) {
		return ErrReplacement
	}
	if h.membershipRevision == ^uint64(0) || c.revision == ^uint64(0) || s.revision == ^uint64(0) || target.collaborationTools.grantRevision == ^uint64(0) {
		return ErrWorkLimit
	}
	if len(p.Assignments) > s.options.MaxHistory-len(s.fences) || len(p.Assignments) > s.options.MaxHistory-s.generations {
		return ErrWorkLimit
	}
	if len(c.decisions)+c.workers > c.options.MaxDecisions {
		return ErrCollaborationOverflow
	}
	life, cancel := context.WithCancel(target.ctx)
	lease := &collaborationLease{agent: r.candidate, stop: make(chan struct{}), handle: h, context: life, cancel: cancel, revision: h.membershipRevision + 1}
	plan := &workEffectsPlan{}
	type legacyChange struct {
		w         *collaborationWork
		old, next *assignedAssignment
		fence     *ownershipFence
	}
	var legacy []legacyChange
	for _, expected := range p.Assignments {
		w := h.byID[expected.WorkID]
		if w == nil || w.context.Err() != nil {
			cancel()
			return ErrReplacement
		}
		var old *assignedAssignment
		index := 0
		if w.assigned == nil {
			old = w.legacyOwner
		} else {
			for i, a := range w.assigned.assignments {
				if a.row.AssignmentID == expected.AssignmentID {
					old = a
					index = i
					break
				}
			}
		}
		if old == nil || old.lease != r.source || old.row.Epoch != expected.Epoch || old.row.Epoch == ^uint64(0) || expected.Revision == ^uint64(0) {
			cancel()
			return ErrReplacement
		}
		if w.pipeline != nil {
			if old.row.Epoch >= uint64(h.pipeline.Graph.graph.Limits.MaxAttempts) {
				cancel()
				return ErrWorkLimit
			}
			schema := h.pipeline.Graph.outputs[old.pipelineStage]
			installed := target.team.outputs[target.name]
			if (schema == nil) != (installed == nil) || schema != nil && !reflect.DeepEqual(schema.document, installed.document) {
				cancel()
				return ErrPipeline
			}
		}
		if w.assigned != nil && !target.collaborationTools.grants["work"] {
			cancel()
			return ErrCollaborationTools
		}
		row := old.row
		row.Epoch++
		row.AgentID = target.id
		row.TaskID = ""
		row.Outcome = nil
		next := &assignedAssignment{pipelineStage: old.pipelineStage, workID: w.row.WorkID, row: row, lease: lease, ready: make(chan struct{}), blocked: true}
		fence := h.replacementFenceLocked(w, old)
		if w.assigned == nil {
			legacy = append(legacy, legacyChange{w, old, next, fence})
		} else {
			plan.changes = append(plan.changes, plannedOwnership{input: WorkOwnershipChange{WorkID: w.row.WorkID, AssignmentID: old.row.AssignmentID, Participant: p.Participant, Kind: "reassign", Revision: expected.Revision, Epoch: expected.Epoch}, work: w, old: old, next: next, index: index, fence: fence})
		}
	}
	retiring := make(map[*assignedAssignment]bool, len(p.Assignments))
	for _, v := range plan.changes {
		retiring[v.old] = true
	}
	for _, v := range legacy {
		retiring[v.old] = true
	}
	if h.replacementRetirementReceiptsLocked(retiring) > h.replacementReceiptSpaceLocked() {
		cancel()
		return ErrCollaborationOverflow
	}
	checkpointPlan := &workEffectsPlan{changes: append([]plannedOwnership(nil), plan.changes...)}
	for _, change := range legacy {
		checkpointPlan.changes = append(checkpointPlan.changes, plannedOwnership{work: change.w, old: change.old, next: change.next, fence: change.fence})
	}
	sort.Slice(checkpointPlan.changes, func(i, j int) bool {
		a, b := checkpointPlan.changes[i], checkpointPlan.changes[j]
		if a.work.row.WorkID == b.work.row.WorkID {
			return a.old.row.AssignmentID < b.old.row.AssignmentID
		}
		return a.work.row.WorkID < b.work.row.WorkID
	})
	var checkpointErr error
	checkpointCut, checkpointErr = h.checkpointReplacementCutLocked(r, lease, checkpointPlan)
	if checkpointErr != nil {
		cancel()
		return checkpointErr
	}
	// No failure-return path remains. Synchronous output stops are held until
	// this complete ownership/alias write set and its terminal record are visible.
	writeStop = &replacementCommitStop{}
	h.replacementWrite = writeStop
	h.applyWorkEffectsLocked(plan)
	for _, v := range legacy {
		v.old.retireGenerationLocked()
		for _, i := range v.old.intents {
			if i.guard != nil {
				i.guard.invalidate()
			}
		}
		h.retireAssignmentDeliveriesLocked(v.w, v.old)
		h.retireAssignmentAccessLocked(v.w, v.old)
		h.retireOwnershipLivenessLocked(v.w, v.old, v.next)
		v.w.legacyRetired = append(v.w.legacyRetired, v.old)
		v.w.legacyOwner = v.next
		v.w.legacyRevision++
		s.generations++
		s.fences = append(s.fences, v.fence)
	}
	if len(legacy) > 0 && len(plan.changes) == 0 {
		s.revision++
	}
	h.membershipRevision++
	c.revision++
	source.lease, source.membership = nil, nil
	source.collaborationTools.grantCancel()
	h.participantRevokeLeaseLocked(r.source)
	h.invalidateLimitLeaseLocked(r.source)
	target.forkReserved = false
	r.reserved = false
	target.lease, target.membership = h, lease
	target.collaborationTools.grantRevision++
	target.collaborationTools.grantContext, target.collaborationTools.grantCancel = context.WithCancel(life)
	h.leases[p.Participant] = lease
	r.source.cancel()
	close(r.source.stop)
	go h.watchCollaborationLease(p.Participant, lease)
	r.row.Applied = true
	h.replacementFinishLocked(r, "committed", nil)
	return nil
}

// Receipt writers share h.mu; a concurrent consumer can only free capacity.
func (h *Collaboration) replacementReceiptSpaceLocked() int {
	if h.peers == nil {
		return 0
	}
	return cap(h.peers.receipts) - len(h.peers.receipts)
}

// Simulate the complete retirement union, counting each actual synchronous
// terminal receipt once even when a route touches multiple retired assignments.
// Claimed deliveries and live recipient-only repair waits do not emit a receipt.
// Retiring a source with zero remaining deliveries terminates even a repair wait.
func (h *Collaboration) replacementRetirementReceiptsLocked(retiring map[*assignedAssignment]bool) int {
	receipts, _ := h.visitPeerRetirementLocked(retiring, nil)
	return receipts
}
func (h *Collaboration) visitPeerRetirementLocked(retiring map[*assignedAssignment]bool, visit func(*peerRoute, *peerDelivery, string) error) (int, error) {
	if h.peers == nil {
		return 0, nil
	}
	receipts := 0
	for _, route := range h.peers.routes {
		future := *route
		if retiring[route.assignment] {
			future.terminalState = "invalidated"
		}
		for _, delivery := range route.deliveries {
			if delivery.retires(retiring[route.assignment] || retiring[delivery.assignment]) {
				future.remaining--
				if visit != nil {
					if err := visit(route, delivery, "invalidated"); err != nil {
						return 0, err
					}
				}
			}
		}
		state := ""
		if !route.terminal && retiring[route.assignment] && route.remaining == 0 {
			state = "invalidated"
		} else if !route.terminal && future.remaining < route.remaining {
			state = future.completion(true)
		}
		if state != "" {
			receipts++
			if visit != nil {
				if err := visit(route, nil, state); err != nil {
					return 0, err
				}
			}
		}
	}
	return receipts, nil
}

func (h *Collaboration) replacementFenceLocked(w *collaborationWork, a *assignedAssignment) *ownershipFence {
	var tasks, effects []string
	uncertain := a.callbacks != 0
	for _, r := range a.intents {
		if r.guard != nil && r.guard.authorization().Load() == 1 {
			uncertain = true
		}
	}
	if a.row.TaskID != "" {
		tasks = append(tasks, a.row.TaskID)
	}
	for _, r := range a.intents {
		if r.taskID != "" {
			tasks = appendUnique(tasks, r.taskID)
		}
	}
	for _, e := range h.ownership.effects {
		if e.assignment == a {
			effects = append(effects, e.row.ID)
		}
	}
	f := &ownershipFence{row: WorkExecutionFence{ID: newID(), WorkID: w.row.WorkID, AssignmentID: a.row.AssignmentID, Participant: a.row.Participant, AgentID: a.row.AgentID, Epoch: a.row.Epoch, Revision: 1, TaskIDs: tasks, EffectIDs: effects}, work: w, assignment: a}
	if !uncertain && len(tasks) == 0 && len(effects) == 0 {
		f.row.Reconciled = true
		f.row.Outcome = "not_started"
		f.row.Reason = "sole unclaimed SDK guard invalidated before acceptance"
	}
	return f
}

func (h *Collaboration) replacementBusyLocked() bool {
	if h.coordinator != nil {
		for _, r := range h.coordinator.replacementOrder {
			if !r.historical && (r.worker || r.row.State == "pending" || r.row.State == "preparing") {
				return true
			}
		}
	}
	return false
}

// CollaborationReplacementOperation only proposes replacement. It stamps actual
// running-task provenance; factories and final approval remain host capabilities.
func CollaborationReplacementOperation() CollaborationOperation {
	str := map[string]any{"type": "string", "minLength": 1, "maxLength": 256}
	return protocolCollaborationOperation(CollaborationOperation{Name: "replace", Description: "Propose a host-approved replacement profile and untrusted summary. A receipt grants no authority and does not start a successor.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"key": str, "profile": str, "reason": map[string]any{"type": "string", "minLength": 1}, "summary": map[string]any{"type": "string"}}, "required": []string{"key", "profile", "reason"}, "additionalProperties": false}, Execute: executeReplacementOperation})
}

type ReplacementReceipt struct{ ID, RequestID, State string }

func executeReplacementOperation(ctx context.Context, inv CollaborationInvocation, input json.RawMessage) (any, error) {
	stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
	if !ok || stamp.membership == nil {
		return nil, ErrCollaborationOrigin
	}
	h := stamp.membership.handle
	callback := protocolCallbackFromContext(ctx)
	var args struct{ Key, Profile, Reason, Summary string }
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, ErrReplacement
	}
	contextErr := ctx.Err()
	h.mu.Lock()
	callback.finishLocked(h)
	if h.coordinator == nil || h.coordinator.replacementOptions == nil {
		h.mu.Unlock()
		return nil, ErrUnsupportedFeature
	}
	w := h.byID[inv.WorkID]
	valid := contextErr == nil && w != nil && h.leases[inv.Participant] == stamp.membership && stamp.membership.agent.c.id == inv.AgentID && h.assignmentCurrentLocked(stamp.assignment, inv.WorkID)
	var parent context.Context
	var view ReplacementRequest
	if valid {
		parent = w.context
		view = ReplacementRequest{Participant: inv.Participant, AgentID: inv.AgentID, Revision: h.coordinatorRevisionLocked(), Assignments: h.replacementAssignmentsLocked(stamp.membership)}
		// A genuine retry retains the original capture even though finishing
		// this callback advanced the coordinator's physical readset.
		if h.coordinator != nil {
			if old := h.coordinator.replacements[args.Key]; old != nil {
				r := old.row.Preparation.Request
				if old.source == stamp.membership && r.Profile == args.Profile && r.Reason == args.Reason && r.Material.Summary == args.Summary && len(r.Material.Artifacts) == 0 {
					receipt := ReplacementReceipt{ID: args.Key, RequestID: old.row.Preparation.RequestID, State: old.row.State}
					h.mu.Unlock()
					return receipt, nil
				}
				h.mu.Unlock()
				return nil, ErrReplacement
			}
		}
	}
	h.mu.Unlock()
	if !valid {
		return nil, ErrReplacement
	}
	view.ID = args.Key
	view.Profile = args.Profile
	view.Reason = args.Reason
	view.Material.Summary = args.Summary
	r, err := h.requestReplacement(parent, view, stamp.membership, stamp.assignment, inv.WorkID)
	if err != nil {
		return nil, ErrReplacement
	}
	return ReplacementReceipt{ID: args.Key, RequestID: r.Preparation.RequestID, State: r.State}, nil
}

// Admission reserves a bounded recovery slot before policy or preparation can run.
func (h *Collaboration) replacementCapacityLocked(r ReplacementRequest) error {
	s := h.ownership
	if h.membershipRevision == ^uint64(0) || h.coordinator.revision == ^uint64(0) || s.revision == ^uint64(0) || len(r.Assignments) > s.options.MaxHistory-len(s.fences) || len(r.Assignments) > s.options.MaxHistory-s.generations {
		return ErrWorkLimit
	}
	if h.liveness != nil {
		added := 0
		for _, expected := range r.Assignments {
			w := h.byID[expected.WorkID]
			if w.assigned == nil {
				added++
				continue
			}
			for _, a := range w.assigned.assignments {
				if a.row.AssignmentID == expected.AssignmentID && !a.row.Supervisor {
					added++
				}
			}
		}
		if added > h.liveness.options.MaxRecords-len(h.liveness.rows) {
			return ErrWorkLimit
		}
	}
	for _, expected := range r.Assignments {
		if expected.Epoch == ^uint64(0) || expected.Revision == ^uint64(0) {
			return ErrWorkLimit
		}
		w := h.byID[expected.WorkID]
		if w.pipeline != nil && expected.Epoch >= uint64(h.pipeline.Graph.graph.Limits.MaxAttempts) {
			return ErrWorkLimit
		}
	}
	return nil
}

// Called with h.mu and the candidate controller lock held. Check the staged
// participant's canonical required subset without publishing a temporary lease.
func (h *Collaboration) replacementCandidateReadyLocked(c *controller, r ReplacementRequest) bool {
	if !h.toolsReadyLocked(c, r.Participant) {
		return false
	}
	required := map[string]bool{}
	if h.room != nil {
		for _, p := range h.room.options.Required {
			if p.Participant == r.Participant {
				for _, name := range p.Operations {
					required[name] = true
				}
			}
		}
	}
	for _, a := range r.Assignments {
		if w := h.byID[a.WorkID]; w != nil && w.assigned != nil {
			required["work"] = true
		}
	}
	canonical := map[string]CollaborationOperation{}
	for _, op := range ConnectionOperations() {
		canonical[op.Name] = op
	}
	for name := range required {
		op, ok := c.collaborationTools.catalog.operations[name]
		expected, known := canonical[name]
		if !ok || !known || !op.definition.protocolOwned() || reflect.ValueOf(op.definition.Execute).Pointer() != reflect.ValueOf(expected.Execute).Pointer() || !reflect.DeepEqual(op.definition.InputSchema, clone(expected.InputSchema)) || !c.collaborationTools.grants[name] {
			return false
		}
	}
	return true
}
