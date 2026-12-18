package agents

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"time"
	"unicode/utf8"
)

var (
	ErrCoordinatorDecision = typed(ErrOwnershipConflict, "coordinator decision is invalid or stale")
	// ErrCoordinatorClosed covers closed input, stopped work, or stopped admission.
	ErrCoordinatorClosed = typed(ErrUnavailable, "coordinator operation is unavailable")
	ErrCoordinatorRepair = typed(ErrOwnershipConflict, "coordinator repair lineage or attempt limit is invalid")
	ErrCoordinatorGrant  = typed(ErrOwnershipConflict, "coordinator grant changes require host approval")
)

// CollaborationClock supplies time for coordination waits, never native execution.
// Implementations must be safe for concurrent use and timers must not block Stop.
type CollaborationClock interface {
	Now() time.Time
	NewTimer(time.Duration) CollaborationTimer
}
type CollaborationTimer interface {
	C() <-chan time.Time
	Stop() bool
}
type collaborationClock struct{}
type collaborationTimer struct{ *time.Timer }

func (collaborationClock) Now() time.Time { return time.Now() }
func (collaborationClock) NewTimer(d time.Duration) CollaborationTimer {
	return collaborationTimer{time.NewTimer(d)}
}
func (t collaborationTimer) C() <-chan time.Time { return t.Timer.C }

// CoordinatorOptions enables transactional peer/state decisions. Peers must be
// enabled with a nil Decisions input: only these ports then approve peer routes.
// Defaults: 32 requests, 128 results, 1024 decisions, 32 validation workers,
// 32 effects/decision, 64 KiB per input/request view, 16 KiB metadata per participant,
// three repairs per root, and 30 seconds per decision/repair wait. Peer limits
// still bound proposals, root lifetime, recipients, routing and content.
// Decisions is caller-owned. Nil never approves; closure rejects pending work.
// ValidateGrants is a pure host authorization callback, outside SDK locks. It
// must honor cancellation and approve the complete copied decision or return an
// error. Without it all installed-operation and scoped access changes are denied. Direct host
// SetToolGrants remains explicit host authority. Callbacks hold no native slots.
type CoordinatorOptions struct {
	Decisions                                                 <-chan CoordinatorDecision
	ValidateGrants                                            func(context.Context, CoordinatorRequest, CoordinatorDecision) error
	RequestCapacity, ResultCapacity, MaxDecisions, MaxWorkers int
	MaxEffects, MaxBytes, MaxMetadataBytes, MaxRepairs        int
	Timeout                                                   time.Duration
	Clock                                                     CollaborationClock
}

type CoordinatorRevision struct {
	Work string `json:",omitempty"` // Exact work/dependency/ownership/delivery/effect read set when enabled.

	Peer  PeerRevision
	State uint64
}

// CoordinatorMetadata is a full replacement of a participant's bounded metadata.
// Values never confer authority. With Participants enabled, visibility applies
// to coordinator outputs; privileged host Snapshot retains the complete values.
type CoordinatorMetadata struct {
	Participant string            `json:"participant"`
	Values      map[string]string `json:"values"`
}

// CoordinatorGrant replaces the granted subset of the preinstalled catalog.
type CoordinatorGrant struct {
	Participant string   `json:"participant"`
	Operations  []string `json:"operations"`
}

// CoordinatorMembership attaches a host-supplied prepared idle Agent, or detaches
// the existing idle participant when Detach is true. Agent is host-only, omitted
// from JSON. Models can propose detachment but cannot supply Agent capabilities.
type CoordinatorMembership struct {
	Participant string `json:"participant"`
	Detach      bool   `json:"detach"`
	Agent       *Agent `json:"-"`
}
type CoordinatorGroup struct {
	Name         string   `json:"name"`
	Participants []string `json:"participants,omitempty"`
}

type CoordinatorEffects struct {
	Dependencies    []WorkDependency      `json:"dependencies,omitempty"`
	Ownership       []WorkOwnershipChange `json:"ownership,omitempty"`
	Reconciliations []WorkReconciliation  `json:"reconciliations,omitempty"`

	Metadata    []CoordinatorMetadata     `json:"metadata,omitempty"`
	Groups      []CoordinatorGroup        `json:"groups,omitempty"`
	Grants      []CoordinatorGrant        `json:"grants,omitempty"`
	Membership  []CoordinatorMembership   `json:"membership,omitempty"`
	Patches     []ParticipantPatch        `json:"patches,omitempty"`
	Access      []HostAccessRequest       `json:"access,omitempty"`
	SelfUpdates []SelfUpdateAuthorization `json:"selfUpdates,omitempty"`
}

// CoordinatorRequest is an immutable copied decision view. Proposal identity and
// source authority come from SDK admission, not from a coordinator's payload IDs.
// Root/parent lineage and RootDeadline never change on repair. Snapshot contains
// only relevant work plus approved room metadata/groups/participants, no native
// conversation identifiers or private Agent configuration.
type CoordinatorRequest struct {
	Replacement *ReplacementPreparation `json:",omitempty"`

	ID, RootID, ParentID, Kind string
	// Redacted means this view omits host-only data; host Snapshot retains originals.
	Redacted                          bool
	Attempt                           int
	Proposal                          PeerProposal
	Effects                           CoordinatorEffects
	Revision                          CoordinatorRevision
	CreatedAt, Deadline, RootDeadline time.Time
	Participants                      []CollaborationParticipant
	Metadata                          []CoordinatorMetadata
	Groups                            []PeerGroup
	Work                              CollaborationWork
}

// CoordinatorRepair is SDK-stamped correlation delivered with revision guidance.
// RequestID is the repair tool's request argument. Attempt identifies the request
// being repaired; a child increments it. Deadline bounds this repair wait and
// RootDeadline preserves the original lifetime. Delivery source fields retain
// the original author identity; these labels never replace SDK source checks.
type CoordinatorRepair struct {
	RequestID, RootID, ParentID string
	Attempt                     int
	Deadline, RootDeadline      time.Time
}

// CoordinatorDecision is host input for an exact request. Kind is accept,
// reject, redirect, revise, update, stop, or request_repair. Accept uses the
// original peer content and candidate recipients; redirect requires exact
// recipients and content.
// Update is for state proposals; effects are the explicit host-approved state changes.
// Accept/redirect may carry explicit accompanying state effects. Reject/revise/
// stop/request_repair permit no effects. Revise supplies bounded Guidance; it
// approves only a repair prompt to the original sender. For review/revise,
// request_repair names the exact current author artifact and reviewer evidence in
// RepairTarget and sends bounded Guidance to that original author.
// None of these variants finalizes work.
// An identical ID retry has no repeated effect; changed retries conflict.
type CoordinatorDecision struct {
	RepairTarget *ReviewRepairTarget `json:",omitempty"`

	ID, RequestID, ProposalID, WorkID, Kind string
	Revision                                CoordinatorRevision
	Recipients                              []string
	Content, Reason, Guidance               string
	Effects                                 CoordinatorEffects
}
type CoordinatorResult struct {
	Decision                     CoordinatorDecision
	RequestID, ProposalID, State string
	Applied                      bool
	Err                          error
	// participantErr is classified outside locks; Err retains privileged host evidence.
	participantErr error
}
type CoordinatorRecord struct {
	Request   CoordinatorRequest
	State     string
	Guidance  string
	Decisions []CoordinatorResult
	Err       error
}
type CoordinatorSnapshot struct {
	Revision  CoordinatorRevision
	Metadata  []CoordinatorMetadata
	Records   []CoordinatorRecord
	Decisions []CoordinatorResult
}

type coordinatorRecord struct {
	historical           bool
	checkpointDecisionID string
	checkpoint           *checkpointCoordinatorObserver
	row                  CoordinatorRecord
	route                *peerRoute
	root                 *coordinatorRecord
	parent               *coordinatorRecord
	repairs              int
	done                 chan struct{}
	timer                CollaborationTimer
	validating           bool
	selfPermit           *participantSelfPermit
	participantReceipt   *PeerReceipt
	deadline             time.Time
}
type collaborationCoordinator struct {
	checkpointAudits   map[string]string
	replacementOptions *ReplacementOptions
	replacements       map[string]*replacementRecord
	replacementOrder   []*replacementRecord

	pipeline         []*pipelineEvidence
	pipelineCapacity []*pipelineCapacity

	options             CoordinatorOptions
	participants        *collaborationParticipantPolicy
	requests            chan CoordinatorRequest
	results             chan CoordinatorResult
	metadata            map[string]map[string]string
	revision            uint64
	records             []*coordinatorRecord
	byID                map[string]*coordinatorRecord
	byProposal          map[string]*coordinatorRecord
	decisions           []CoordinatorResult
	byDecision          map[string]CoordinatorResult
	inFlight            map[string]CoordinatorDecision
	workers             int
	historicalDecisions int
	closed              bool
	stopped             map[string]bool
}

func newCollaborationCoordinator(options *CoordinatorOptions, peers *collaborationPeers) (*collaborationCoordinator, error) {
	if options == nil {
		return nil, nil
	}
	if peers == nil || peers.options.Decisions != nil {
		return nil, errors.New("coordinator requires Peers with nil Decisions")
	}
	o := *options
	fields := []*int{&o.RequestCapacity, &o.ResultCapacity, &o.MaxDecisions, &o.MaxWorkers, &o.MaxEffects, &o.MaxBytes, &o.MaxMetadataBytes, &o.MaxRepairs}
	defaults := []int{32, 128, 1024, 32, 32, 64 << 10, 16 << 10, 3}
	for i, v := range fields {
		if *v < 0 {
			return nil, errors.New("coordinator capacities cannot be negative")
		}
		if *v == 0 {
			*v = defaults[i]
		}
	}
	if o.Timeout < 0 {
		return nil, errors.New("coordinator timeout cannot be negative")
	}
	if o.Timeout == 0 {
		o.Timeout = 30 * time.Second
	}
	if o.Clock == nil {
		o.Clock = collaborationClock{}
	}
	return &collaborationCoordinator{options: o, requests: make(chan CoordinatorRequest, o.RequestCapacity), results: make(chan CoordinatorResult, o.ResultCapacity), metadata: make(map[string]map[string]string), byID: make(map[string]*coordinatorRecord), byProposal: make(map[string]*coordinatorRecord), byDecision: make(map[string]CoordinatorResult), inFlight: make(map[string]CoordinatorDecision), stopped: make(map[string]bool)}, nil
}
func (h *Collaboration) CoordinatorRequests() <-chan CoordinatorRequest {
	if h.coordinator == nil {
		return nil
	}
	return h.coordinator.requests
}
func (h *Collaboration) CoordinatorResults() <-chan CoordinatorResult {
	if h.coordinator == nil {
		return nil
	}
	return h.coordinator.results
}
func (h *Collaboration) coordinatorRevisionLocked(held ...*controller) CoordinatorRevision {
	return CoordinatorRevision{Peer: h.peerRevisionLocked(held...), State: h.coordinator.revision, Work: h.workReadSetLocked()}
}
func copyCoordinatorEffects(e CoordinatorEffects) CoordinatorEffects {
	e.Dependencies = append([]WorkDependency(nil), e.Dependencies...)
	e.Ownership = append([]WorkOwnershipChange(nil), e.Ownership...)
	e.Reconciliations = append([]WorkReconciliation(nil), e.Reconciliations...)
	e.Metadata = append([]CoordinatorMetadata(nil), e.Metadata...)
	for i := range e.Metadata {
		e.Metadata[i].Values = clone(e.Metadata[i].Values)
	}
	e.Groups = append([]CoordinatorGroup(nil), e.Groups...)
	for i := range e.Groups {
		e.Groups[i].Participants = append([]string(nil), e.Groups[i].Participants...)
	}
	e.Grants = append([]CoordinatorGrant(nil), e.Grants...)
	for i := range e.Grants {
		e.Grants[i].Operations = append([]string(nil), e.Grants[i].Operations...)
	}
	e.Membership = append([]CoordinatorMembership(nil), e.Membership...)
	e = copyParticipantEffects(e)
	return e
}
func copyCoordinatorDecision(d CoordinatorDecision) CoordinatorDecision {
	if d.RepairTarget != nil {
		t := *d.RepairTarget
		d.RepairTarget = &t
	}
	d.Recipients = append([]string(nil), d.Recipients...)
	d.Effects = copyCoordinatorEffects(d.Effects)
	return d
}
func copyCoordinatorResult(r CoordinatorResult) CoordinatorResult {
	r.Decision = copyCoordinatorDecision(r.Decision)
	return r
}
func copyCoordinatorRequest(r CoordinatorRequest) CoordinatorRequest {
	if r.Replacement != nil {
		p := copyReplacementPreparation(*r.Replacement)
		r.Replacement = &p
	}

	r.Proposal = copyPeerProposal(r.Proposal)
	r.Effects = copyCoordinatorEffects(r.Effects)
	r.Participants = append([]CollaborationParticipant(nil), r.Participants...)
	r.Metadata = copyCoordinatorEffects(CoordinatorEffects{Metadata: r.Metadata}).Metadata
	r.Groups = append([]PeerGroup(nil), r.Groups...)
	for i := range r.Groups {
		r.Groups[i].Participants = append([]string(nil), r.Groups[i].Participants...)
	}
	if r.Work.Outcome != nil {
		v := copyWorkOutcome(*r.Work.Outcome)
		r.Work.Outcome = &v
	}
	r.Work.Assignments = copyWorkAssignments(r.Work.Assignments)
	return r
}
func (h *Collaboration) coordinatorMetadataLocked() []CoordinatorMetadata {
	var out []CoordinatorMetadata
	for alias, values := range h.coordinator.metadata {
		out = append(out, CoordinatorMetadata{Participant: alias, Values: clone(values)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Participant < out[j].Participant })
	return out
}
func (h *Collaboration) coordinatorSnapshotLocked() *CoordinatorSnapshot {
	c := h.coordinator
	if c == nil {
		return nil
	}
	s := &CoordinatorSnapshot{Revision: h.coordinatorRevisionLocked(), Metadata: h.coordinatorMetadataLocked()}
	for _, r := range c.records {
		row := r.row
		row.Request = copyCoordinatorRequest(row.Request)
		row.Decisions = nil
		for _, d := range r.row.Decisions {
			row.Decisions = append(row.Decisions, copyCoordinatorResult(d))
		}
		s.Records = append(s.Records, row)
	}
	for _, d := range c.decisions {
		s.Decisions = append(s.Decisions, copyCoordinatorResult(d))
	}
	return s
}
func (h *Collaboration) coordinatorProposalLocked(route *peerRoute, effects CoordinatorEffects, parent *coordinatorRecord) error {
	c := h.coordinator
	if c.closed || c.stopped[route.row.Proposal.WorkID] {
		return ErrCoordinatorClosed
	}
	if route.row.Proposal.ReviewRevise != nil {
		h.advanceRecipeLocked(route.work)
	}
	now := c.options.Clock.Now().UTC()
	rootDeadline := route.row.Proposal.Deadline
	attempt := 0
	rootID, parentID := "", ""
	if parent != nil {
		rootDeadline = parent.row.Request.RootDeadline
		attempt = parent.row.Request.Attempt + 1
		rootID = parent.row.Request.RootID
		parentID = parent.row.Request.ID
	}
	deadline := now.Add(c.options.Timeout)
	if h.limits != nil {
		var err error
		deadline, err = h.limits.waitDeadlineLocked(route.work.row.WorkID, rootDeadline, now)
		if err != nil {
			return err
		}
	}
	if rootDeadline.Before(deadline) {
		deadline = rootDeadline
	}
	req := CoordinatorRequest{ID: newID(), RootID: rootID, ParentID: parentID, Kind: "peer", Attempt: attempt, Proposal: copyPeerProposal(route.row.Proposal), Effects: copyCoordinatorEffects(effects), Revision: h.coordinatorRevisionLocked(), CreatedAt: now, Deadline: deadline, RootDeadline: rootDeadline, Metadata: h.coordinatorMetadataLocked(), Work: h.coordinatorWorkProjectionLocked(route.work, route.row.Proposal)}
	if req.RootID == "" {
		req.RootID = req.ID
	}
	if len(route.row.Proposal.Candidates) == 0 {
		req.Kind = "state"
	}
	for alias, lease := range h.leases {
		req.Participants = append(req.Participants, CollaborationParticipant{Participant: alias, AgentID: lease.agent.c.id})
	}
	sort.Slice(req.Participants, func(i, j int) bool { return req.Participants[i].Participant < req.Participants[j].Participant })
	for name, members := range h.peers.groups {
		req.Groups = append(req.Groups, PeerGroup{Name: name, Participants: append([]string(nil), members...)})
	}
	sort.Slice(req.Groups, func(i, j int) bool { return req.Groups[i].Name < req.Groups[j].Name })
	req = copyCoordinatorRequest(req)
	if len(req.Work.Goal) > c.options.MaxBytes {
		h.stopLocked(ErrCollaborationOverflow)
		return ErrCollaborationOverflow
	}
	// Host errors can implement arbitrary MarshalJSON methods. Size only the
	// structural SDK view; retain the original error as in Work snapshots.
	sizeView := req
	sizeView.Work.Assignments = copyWorkAssignments(req.Work.Assignments)
	for i := range sizeView.Work.Assignments {
		if sizeView.Work.Assignments[i].Outcome != nil {
			sizeView.Work.Assignments[i].Outcome.Err = nil
		}
	}
	if req.Work.Outcome != nil {
		outcome := *req.Work.Outcome
		outcome.Outcome.Err = nil
		sizeView.Work.Outcome = &outcome
	}
	data, marshalErr := json.Marshal(sizeView)
	if marshalErr != nil || len(data) > c.options.MaxBytes {
		h.stopLocked(ErrCollaborationOverflow)
		return ErrCollaborationOverflow
	}
	r := &coordinatorRecord{row: CoordinatorRecord{Request: req, State: "pending"}, route: route, done: make(chan struct{}), parent: parent}
	r.root = r
	if parent != nil {
		r.root = parent.root
		if h.limits != nil {
			if err := h.limits.recordRepairLocked(req.Proposal.WorkID, req.RootID, req.ID, "participant", req.RootDeadline, now); err != nil {
				return err
			}
		}
		r.root.repairs++
	}
	route.record = r
	if route.row.Proposal.ReviewRevise != nil {
		ref := route.row.Proposal.ReviewRevise
		if ref.RootID == "" {
			ref.RootID = req.RootID
		}
		if ref.ArtifactID == "" {
			ref.ArtifactID = req.Proposal.ProposalID
		}
		r.row.Request.Proposal.ReviewRevise = copyRecipeReference(ref)
		req = copyCoordinatorRequest(r.row.Request)
	}
	if err := h.checkpointCoordinatorAdmitLocked(r); err != nil {
		h.checkpointFailLocked(err)
		return err
	}
	c.records = append(c.records, r)
	c.byID[req.ID] = r
	c.byProposal[req.Proposal.ProposalID] = r
	h.coordinatorArmLocked(r, deadline)
	if err := h.supervisorAdmitLocked(r); err != nil {
		if err == ErrCollaborationOverflow {
			h.stopLocked(err)
		} else {
			h.coordinatorTerminateLocked(r, "rejected", err)
		}
		return err
	}
	select {
	case c.requests <- h.projectCoordinatorRequestLocked(req, participantAudience{coordinator: true}):
	default:
		h.stopLocked(ErrCollaborationOverflow)
		return ErrCollaborationOverflow
	}
	return nil
}
func (h *Collaboration) coordinatorRouteFinishedLocked(route *peerRoute) {
	c := h.coordinator
	if c == nil {
		return
	}
	r := h.coordinatorForRouteLocked(route)
	if r == nil {
		return
	}
	h.coordinatorEndRequestLocked(r)
	if r.row.State == "pending" || r.row.State == "repair" {
		r.row.State = route.row.State
		r.row.Err = route.row.Err
		h.coordinatorPublishLocked(CoordinatorResult{RequestID: r.row.Request.ID, ProposalID: route.row.Proposal.ProposalID, State: r.row.State, Err: r.row.Err})
		h.checkpointCoordinatorStateLocked(r)
	}
}
func (h *Collaboration) coordinatorPublishLocked(result CoordinatorResult) {
	if h.finished {
		return
	}
	select {
	case h.coordinator.results <- h.projectCoordinatorResultLocked(result, participantAudience{coordinator: true}):
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
}
func (h *Collaboration) coordinatorClosedLocked() {
	for _, r := range h.coordinator.replacementOrder {
		h.replacementFinishLocked(r, "cancelled", ErrCoordinatorClosed)
	}

	h.coordinator.closed = true
	for _, r := range h.coordinator.records {
		if !r.historical && !r.route.terminal && (r.row.State == "pending" || r.row.State == "repair") {
			h.coordinatorTerminateLocked(r, "rejected", ErrCoordinatorClosed)
		}
	}
}
func (h *Collaboration) coordinatorRecordDecisionLocked(r *coordinatorRecord, d CoordinatorDecision, err error, participantErr ...error) {
	c := h.coordinator
	// In-flight validators reserve their eventual terminal history slots.
	if len(c.decisions)+c.workers >= c.options.MaxDecisions && !(r != nil && err == nil && r.checkpointDecisionID == d.ID) {
		h.stopLocked(ErrCollaborationOverflow)
		return
	}
	result := CoordinatorResult{Decision: copyCoordinatorDecision(d), RequestID: d.RequestID, ProposalID: d.ProposalID, State: "decision_rejected", Applied: err == nil, Err: err}
	if len(participantErr) > 0 {
		result.participantErr = participantErr[0]
	}
	if err == nil {
		result.State = d.Kind
	}
	if r != nil && err == nil && r.checkpointDecisionID == d.ID {
		r.checkpointDecisionID = ""
	} else {
		if err != nil {
			disposition := "rejected"
			if err == ErrPeerConflict {
				disposition = "conflict"
			} else if r != nil && d.Revision != h.coordinatorRevisionLocked() {
				disposition = "stale"
			}
			if e := h.checkpointDecisionAuditLocked(d, disposition, err); e != nil {
				h.checkpointFailLocked(e)
			}
		}
		h.coordinatorStoreDecisionLocked(r, result)
	}
	h.supervisorDecisionResultLocked(result)
	h.coordinatorPublishLocked(result)
}
func (h *Collaboration) coordinatorStoreDecisionLocked(r *coordinatorRecord, result CoordinatorResult) {
	h.coordinator.decisions = append(h.coordinator.decisions, copyCoordinatorResult(result))
	if _, exists := h.coordinator.byDecision[result.Decision.ID]; !exists && peerName(result.Decision.ID) {
		h.coordinator.byDecision[result.Decision.ID] = copyCoordinatorResult(result)
	}
	if r != nil {
		r.row.Decisions = append(r.row.Decisions, copyCoordinatorResult(result))
	}
}
func (h *Collaboration) coordinatorDecision(input CoordinatorDecision) {
	h.mu.Lock()
	c := h.coordinator
	if h.finished {
		h.mu.Unlock()
		return
	}
	if !h.coordinatorBoundedDecision(input) {
		h.stopLocked(ErrCollaborationOverflow)
		h.mu.Unlock()
		return
	}
	d := copyCoordinatorDecision(input)
	if r := c.byID[d.RequestID]; r != nil && r.historical || c.historicalDecision(d.ID) {
		h.coordinatorRecordDecisionLocked(nil, d, ErrWorkUnresolved)
		h.mu.Unlock()
		return
	}
	if pending, ok := c.inFlight[d.ID]; ok {
		if !reflect.DeepEqual(pending, d) {
			if e := h.checkpointDecisionAuditLocked(d, "conflict", ErrPeerConflict); e != nil {
				h.checkpointFailLocked(e)
			}
			h.stopLocked(ErrPeerConflict)
		} else if e := h.checkpointDecisionAuditLocked(d, "observed", nil); e != nil {
			h.checkpointFailLocked(e)
		}
		h.mu.Unlock()
		return
	}
	for _, replacement := range c.replacementOrder {
		if replacement.row.Preparation.RequestID == d.RequestID {
			h.replacementDecisionLocked(replacement, d)
			h.mu.Unlock()
			return
		}
	}
	if old, ok := c.byDecision[d.ID]; ok {
		if reflect.DeepEqual(old.Decision, d) {
			if e := h.checkpointDecisionAuditLocked(d, "observed", old.Err); e != nil {
				h.checkpointFailLocked(e)
			}
			h.coordinatorPublishLocked(old)
			h.mu.Unlock()
			return
		}
		if len(c.decisions)+c.workers >= c.options.MaxDecisions {
			h.stopLocked(ErrCollaborationOverflow)
		} else {
			h.coordinatorRecordDecisionLocked(c.byID[d.RequestID], d, ErrPeerConflict)
		}
		h.mu.Unlock()
		return
	}
	if len(c.decisions)+c.workers >= c.options.MaxDecisions {
		h.stopLocked(ErrCollaborationOverflow)
		h.mu.Unlock()
		return
	}
	r := c.byID[d.RequestID]
	if e := h.checkpointReserveDecisionLocked(d); e != nil {
		h.coordinatorRecordDecisionLocked(r, d, e)
		h.checkpointFailLocked(e)
		h.mu.Unlock()
		return
	}
	err := h.coordinatorCheckLocked(r, d)
	if err == nil {
		err = h.coordinatorVariantLocked(r, d)
	}
	if err == nil && hasWorkEffects(d.Effects) {
		_, err = h.prepareWorkEffectsLocked(d.Effects)
	}
	if err == nil && (len(d.Effects.Grants) > 0 || len(d.Effects.Access) > 0 || hasWorkEffects(d.Effects)) && c.options.ValidateGrants == nil {
		err = ErrCoordinatorGrant
	}
	if err != nil {
		if isRecipeExhaustion(err) && r != nil {
			h.recipeExhaustLocked(r)
		}
		if err == ErrCollaborationOverflow {
			h.stopLocked(err)
		}
		h.coordinatorRecordDecisionLocked(r, d, err)
		h.mu.Unlock()
		return
	}
	if len(d.Effects.Grants) == 0 && len(d.Effects.Access) == 0 && !hasWorkEffects(d.Effects) {
		err = h.coordinatorCommitLocked(r, d)
		if errors.Is(err, ErrCollaborationOverflow) {
			h.stopLocked(err)
		}
		h.coordinatorRecordDecisionLocked(r, d, err)
		h.mu.Unlock()
		return
	}
	if c.workers >= c.options.MaxWorkers || r.validating {
		h.coordinatorRecordDecisionLocked(r, d, ErrWorkLimit)
		h.mu.Unlock()
		return
	}
	observer, claimErr := h.checkpointValidatorClaimLocked(r, d)
	if claimErr != nil {
		h.checkpointFailLocked(claimErr)
		h.coordinatorRecordDecisionLocked(r, d, claimErr)
		h.mu.Unlock()
		return
	}
	c.workers++
	r.validating = true
	c.inFlight[d.ID] = d
	req := copyCoordinatorRequest(r.row.Request)
	validator := c.options.ValidateGrants
	callbackCtx, cancel := context.WithCancel(r.route.context)
	stop := context.AfterFunc(h.context, cancel)
	h.mu.Unlock()
	go func() {
		finished := false
		defer func() {
			if finished {
				return
			}
			cancel()
			stop()
			h.mu.Lock()
			defer h.mu.Unlock()
			_ = observer.validatorLocked("returned", checkpointClassifyError(ErrNativeFailure))
			c.workers--
			r.validating = false
			delete(c.inFlight, d.ID)
			h.coordinatorRecordDecisionLocked(r, d, ErrNativeFailure)
			h.signal()
		}()
		h.mu.Lock()
		entryErr := observer.validatorLocked("invoked", checkpointSafeError{Category: "none"})
		h.mu.Unlock()
		err := entryErr
		if err == nil {
			err = validator(callbackCtx, req, copyCoordinatorDecision(d))
		}
		safe := checkpointClassifyError(err)
		h.mu.Lock()
		_ = observer.validatorLocked("returned", safe)
		h.mu.Unlock()
		// User-defined error Is methods are callbacks too; classify outside locks.
		overflow := errors.Is(err, ErrCollaborationOverflow)
		projectedErr := classifyParticipantError(err)
		cancel()
		stop()
		h.mu.Lock()
		defer h.mu.Unlock()
		c.workers--
		finished = true
		r.validating = false
		delete(c.inFlight, d.ID)
		if err == nil {
			err = h.coordinatorCommitLocked(r, d)
			overflow = errors.Is(err, ErrCollaborationOverflow)
		}
		if overflow {
			h.stopLocked(err)
		}
		h.coordinatorRecordDecisionLocked(r, d, err, projectedErr)
		h.signal()
	}()
}
func (h *Collaboration) coordinatorCheckLocked(r *coordinatorRecord, d CoordinatorDecision) error {
	if r != nil && r.historical {
		return ErrWorkUnresolved
	}
	c := h.coordinator
	if c.closed || h.finished || h.peers.stopped {
		return ErrCoordinatorClosed
	}
	if !peerName(d.ID) || r == nil || r.row.State != "pending" || r.route.terminal || d.ProposalID != r.row.Request.Proposal.ProposalID || d.WorkID != r.row.Request.Proposal.WorkID {
		return ErrCoordinatorDecision
	}
	if err := h.context.Err(); err != nil {
		return err
	}
	if err := r.route.context.Err(); err != nil {
		return err
	}
	if !c.options.Clock.Now().Before(r.row.Request.Deadline) {
		return context.DeadlineExceeded
	}
	if d.Revision != h.coordinatorRevisionLocked() {
		return ErrCoordinatorDecision
	}
	if err := h.supervisorDecisionCheckLocked(r, d); err != nil {
		return err
	}
	if r.route.assignment != nil && r.route.assignment.retired {
		return ErrWorkOwnership
	}
	p := r.route.row.Proposal
	s := r.route.source
	controller := s.agent.c
	controller.mu.Lock()
	valid := h.leases[p.Participant] == s && controller.membership == s && !controller.closed && s.context.Err() == nil && controller.collaborationTools.grantRevision == p.GrantRevision
	controller.mu.Unlock()
	if !valid {
		return ErrCollaborationTools
	}
	return nil
}
func (h *Collaboration) coordinatorBoundedDecision(d CoordinatorDecision) bool {
	if d.RepairTarget != nil && (!peerName(d.RepairTarget.ArtifactID) || !peerName(d.RepairTarget.EvidenceID)) {
		return false
	}
	c := h.coordinator
	if len(d.ID) > 256 || len(d.RequestID) > 256 || len(d.ProposalID) > 256 || len(d.WorkID) > 256 || len(d.Kind) > 16 || len(d.Revision.Peer.Grants) > 64 || len(d.Recipients) > h.peers.options.MaxRecipients {
		return false
	}
	return coordinatorEffectsBounded(d.Effects, c.options) && len(d.Content) <= h.peers.options.MaxContentBytes && len(d.Guidance) <= h.peers.options.MaxContentBytes && len(d.Reason) <= h.peers.options.MaxContentBytes && coordinatorStringsBounded(d.Recipients, 256) && len(mustCoordinatorJSON(d)) <= c.options.MaxBytes
}
func mustCoordinatorJSON(v any) []byte { b, _ := json.Marshal(v); return b }
func coordinatorStringsBounded(v []string, n int) bool {
	for _, s := range v {
		if len(s) > n || !utf8.ValidString(s) {
			return false
		}
	}
	return true
}
func coordinatorEffectsBounded(e CoordinatorEffects, o CoordinatorOptions) bool {
	if !workEffectsBounded(e, o.MaxEffects, o.MaxBytes) || !participantEffectsBounded(e, o) {
		return false
	}
	if len(e.Dependencies)+len(e.Ownership)+len(e.Reconciliations)+len(e.Metadata)+len(e.Groups)+len(e.Grants)+len(e.Membership)+len(e.Patches)+len(e.Access)+len(e.SelfUpdates) > o.MaxEffects {
		return false
	}
	for _, m := range e.Metadata {
		if !peerName(m.Participant) || len(m.Values) > o.MaxMetadataBytes {
			return false
		}
		n := 0
		for k, v := range m.Values {
			n += len(k) + len(v)
			if !peerName(k) || !utf8.ValidString(v) || n > o.MaxMetadataBytes {
				return false
			}
		}
	}
	for _, g := range e.Groups {
		if !peerName(g.Name) || len(g.Participants) > o.MaxEffects || !coordinatorStringsBounded(g.Participants, 256) {
			return false
		}
	}
	for _, g := range e.Grants {
		if !peerName(g.Participant) || len(g.Operations) > 64 || !coordinatorStringsBounded(g.Operations, 48) {
			return false
		}
	}
	for _, m := range e.Membership {
		if !peerName(m.Participant) {
			return false
		}
	}
	return true
}

func (h *Collaboration) coordinatorEndRequestLocked(r *coordinatorRecord) {
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
		close(r.done)
	}
}
func (h *Collaboration) coordinatorArmLocked(r *coordinatorRecord, deadline time.Time) {
	h.coordinatorEndRequestLocked(r)
	r.deadline = deadline
	r.done = make(chan struct{})
	timer := h.newDeadlineTimer(h.coordinator.options.Clock, deadline)
	r.timer = timer
	done := r.done
	go func() {
		select {
		case <-timer.C():
			h.mu.Lock()
			if r.done == done && (r.row.State == "pending" || r.row.State == "repair") {
				h.coordinatorTerminateLocked(r, "expired", context.DeadlineExceeded)
			}
			h.mu.Unlock()
		case <-done:
		}
	}()
}

// InvalidateCoordinatorPolicy invalidates outstanding decision revisions and
// in-flight host grant validation after an external host policy change. The host
// calls this before relying on that new policy. It grants no authority by itself.
func (h *Collaboration) InvalidateCoordinatorPolicy() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.coordinator == nil {
		return ErrUnsupportedFeature
	}
	if h.prepared || h.finished || h.context.Err() != nil {
		return ErrClosed
	}
	if h.coordinator.revision == ^uint64(0) {
		return ErrCoordinatorDecision
	}
	h.coordinator.revision++
	h.participantInvalidateLocked()
	return nil
}

// A terminal policy wait may still have an accepted/claimed repair prompt. Keep
// the C2 route counted until that physical intent and its accounting settle.
func (h *Collaboration) coordinatorTerminateLocked(r *coordinatorRecord, state string, err error) {
	if r.historical {
		return
	}
	if r.route.terminal {
		return
	}
	h.coordinatorEndRequestLocked(r)
	r.row.State = state
	r.row.Err = err
	h.checkpointCoordinatorStateLocked(r)
	r.route.terminalState, r.route.terminalErr = state, err
	r.route.cancel()
	h.coordinatorPublishLocked(CoordinatorResult{RequestID: r.row.Request.ID, ProposalID: r.route.row.Proposal.ProposalID, State: state, Err: err})
	if r.route.remaining == 0 {
		h.peerFinishLocked(r.route, state, err)
	}
}
