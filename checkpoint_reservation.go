package agents

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"time"
)

// CheckpointReservedCandidate is a copied validation view of one exact started
// instance. Historical revisions remain descriptive; they grant no authority.
type CheckpointReservedCandidate struct {
	CheckpointBinding
	AgentID, Role                                                                         string
	SourceRecordVersion, CatalogVersion, MembershipRevision, LeaseRevision, GrantRevision uint64
	CurrentGrantRevision                                                                  uint64
	Catalog                                                                               []ReplacementOperation
}

// CheckpointReservationView contains the entire reserved cohort. Each validator
// receives independent catalog/schema copies and the original immutable source.
type CheckpointReservationView struct {
	Preparation CheckpointPreparationReceipt
	Candidates  []CheckpointReservedCandidate
}

// CheckpointReservationRequest starts one bounded attempt per preparation owner.
// All three current host validators are required, run sequentially outside SDK
// locks/native slots, and must honor cancellation. Timeout defaults to 30 seconds
// and cannot exceed five minutes; it bounds the reservation's entire lifetime.
// MaxBindings defaults to 32 and cannot exceed 1024. Source lifetime domains are
// retained unchanged. Close the attempt when external policy/resources change.
type CheckpointReservationRequest struct {
	ID                                                string
	Preparation                                       CheckpointPreparationReceipt
	Bindings                                          []CheckpointBinding
	MaxBindings                                       int
	Timeout                                           time.Duration
	ValidateRecovery, ValidateGrants, ValidateProfile func(context.Context, CheckpointReservationView) error
}

// CheckpointReservation owns provisional H1 idle-operation gates, never leases.
// ReserveCandidates returning it means the complete cohort is reserved, not that
// validators approved it. Wait reports validation. Neither success nor this
// handle installs work, authority, schemas or intake. Close/context expiry
// invalidates the attempt; gates and strong references survive an uncooperative
// validator until its actual return. A preparation cannot start another attempt.
type CheckpointReservation struct {
	owner       *CheckpointPreparation
	id          string
	context     context.Context
	cancel      context.CancelFunc
	done        chan struct{}
	bindings    []CheckpointBinding
	view        CheckpointReservationView
	controllers []*controller
	candidates  []checkpointCandidateReadset
	readset     checkpointReservationReadset
	held        bool // owner.mu; only this attempt may clear its canonical gates
	err         error
	stop        []func() bool
	callback    *collaborationCallback
}

func (r *CheckpointReservation) ID() string {
	if r == nil {
		return ""
	}
	return r.id
}
func (r *CheckpointReservation) Done() <-chan struct{} {
	if r == nil {
		return nil
	}
	return r.done
}

// Wait bounds only this call; the original context and Close govern the attempt.
func (r *CheckpointReservation) Wait(ctx context.Context) error {
	if r == nil || ctx == nil {
		return checkpointFailure(errCheckpointInvalid, "reservation_wait", nil)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
	}
	r.owner.mu.Lock()
	defer r.owner.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	if err := r.context.Err(); err != nil {
		return err
	}
	if !r.held {
		return checkpointFailure(errCheckpointClosed, "reservation_released", nil)
	}
	return nil
}

// Close invalidates validation without abandoning a running host callback.
// Once Done is closed, Close releases the cohort synchronously. It never closes
// borrowed agents or resets this preparation for a replacement/retry.
func (r *CheckpointReservation) Close() error {
	if r == nil {
		return nil
	}
	r.cancel()
	select {
	case <-r.done:
		r.owner.mu.Lock()
		r.releaseLocked()
		r.owner.mu.Unlock()
	default:
	}
	return nil
}

type checkpointCandidateReadset struct {
	state   *collaborationToolState
	catalog *collaborationCatalog
	grant   uint64
	handles int
}

// These existing owner revisions cover the prepared core's current read set.
// No recovery-specific membership table, permission epoch or lease is created.
type checkpointReservationReadset struct {
	configuration                                                 string
	membership, callbacks, groups, coordinator, policy, resources uint64
	peers                                                         *collaborationPeers
	coord                                                         *collaborationCoordinator
	ownership                                                     *collaborationOwnership
	assigned                                                      *collaborationAssigned
	limits                                                        *collaborationLimitState
	room                                                          *collaborationRoom
	pipeline                                                      *CollaborationPipelineOptions
	liveness                                                      *collaborationLiveness
	supervisor                                                    *collaborationSupervisor
}

func (h *Collaboration) reservationReadsetLocked() checkpointReservationReadset {
	s := checkpointReservationReadset{membership: h.membershipRevision, callbacks: h.callbackRevision, peers: h.peers, coord: h.coordinator, ownership: h.ownership, assigned: h.assigned, limits: h.limits, room: h.room, pipeline: h.pipeline, liveness: h.liveness, supervisor: h.supervisor}
	// The ordinary owners' closed descriptor covers actual capacity/deadline
	// settings as well as their presence. No callback or caller marshaler runs.
	s.configuration = "invalid"
	if configuration, err := h.checkpointConfiguration(nil); err == nil {
		if raw, err := json.Marshal(configuration); err == nil {
			s.configuration = checkpointDigest(raw)
		}
	}
	if h.peers != nil {
		s.groups = h.peers.groupRevision
	}
	if h.coordinator != nil {
		s.coordinator = h.coordinator.revision
	}
	if p := h.participantPolicyLocked(); p != nil {
		s.policy = p.revision
	}
	if h.ownership != nil {
		s.resources = h.ownership.revision
	}
	return s
}

// Validation and staging share this proof. Caller holds owner.mu, h.mu and the
// reservation's sorted controller locks; contexts never replace readiness checks.
func (r *CheckpointReservation) currentLocked() error {
	h := r.owner.core
	if r.err != nil {
		return r.err
	}
	if err := r.context.Err(); err != nil {
		return err
	}
	if !r.held || !h.prepared || h.stopping || h.finished || h.context.Err() != nil || r.readset != h.reservationReadsetLocked() || len(h.leases) != 0 || !h.checkpointSupervisorEmptyLocked() || len(h.work) != 0 {
		return checkpointFailure(errCheckpointConflict, "reservation_stale", nil)
	}
	for i, b := range r.bindings {
		c, read := b.Agent.c, r.candidates[i]
		if !c.forkReserved || c.closed || c.ctx.Err() != nil || c.interruptLost || c.lease != nil || c.membership != nil || c.unfinishedLocked() || len(c.handles) != read.handles || c.collaborationTools != read.state || read.state != nil && (read.state.catalog != read.catalog || read.state.grantRevision != read.grant || !h.toolsReadyLocked(c, b.Participant)) {
			return checkpointFailure(errCheckpointConflict, "reservation_candidate_stale", nil)
		}
	}
	return nil
}

// ReserveCandidates validates the complete source-evidenced alias/old-instance/
// current-instance/role set, then reserves all controllers or none under h.mu
// followed by sorted distinct controller locks. Existing Message/Bind/Attach/
// control/Fork/supervisor gates reject competing use. It never starts agents,
// acquires leases or model slots, installs schemas or replays source content.
func (p *CheckpointPreparation) ReserveCandidates(ctx context.Context, req CheckpointReservationRequest) (*CheckpointReservation, error) {
	bad := func(kind error, op string) (*CheckpointReservation, error) {
		return nil, checkpointFailure(kind, op, nil)
	}
	if p == nil || ctx == nil || !checkpointRecordLabel(req.ID) || req.ValidateRecovery == nil || req.ValidateGrants == nil || req.ValidateProfile == nil || req.Timeout < 0 || req.Timeout > 5*time.Minute || req.MaxBindings < 0 || req.MaxBindings > 1024 {
		return bad(errCheckpointInvalid, "reservation_request")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.Timeout == 0 {
		req.Timeout = 30 * time.Second
	}
	if req.MaxBindings == 0 {
		req.MaxBindings = 32
	}
	if len(req.Bindings) > req.MaxBindings {
		return bad(errCheckpointLimit, "reservation_bindings")
	}
	bindings := append([]CheckpointBinding(nil), req.Bindings...)
	sort.Slice(bindings, func(i, j int) bool { return bindings[i].Participant < bindings[j].Participant })
	seen, ids := map[*controller]bool{}, map[string]bool{}
	for i, b := range bindings {
		if !checkpointRecordLabel(b.Participant) || !checkpointRecordLabel(b.SourceAgentID) || b.Agent == nil || b.Agent.c == nil || !checkpointRecordLabel(b.Agent.c.id) || seen[b.Agent.c] || ids[b.Agent.c.id] || i > 0 && bindings[i-1].Participant == b.Participant {
			return bad(errCheckpointInvalid, "reservation_identity")
		}
		seen[b.Agent.c], ids[b.Agent.c.id] = true, true
	}
	canonical, err := compileOutputSchema(CoordinatorOutputSchema())
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithTimeout(ctx, req.Timeout)
	keep := false
	defer func() {
		if !keep {
			cancel()
		}
	}()
	var start func()
	defer func() {
		if start != nil {
			start()
		}
	}()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.core == nil || p.receipt.source == nil {
		return bad(errCheckpointInvalid, "reservation_preparation")
	}
	if req.Preparation != p.receipt {
		return bad(errCheckpointConflict, "reservation_preparation")
	}
	if p.reservation != nil {
		return bad(errCheckpointBusy, "reservation_attempt")
	}
	d, err := checkpointDecodeDocumentData(p.receipt.source.candidate.envelope.Payload, p.readLimits)
	if err != nil {
		return nil, err
	}
	if !reflect.DeepEqual(d.Features, checkpointRoleFeatures()) && !reflect.DeepEqual(d.Features, checkpointTimeFeatures()) && !reflect.DeepEqual(d.Features, checkpointRecoveryFeatures()) && !reflect.DeepEqual(d.Features, checkpointDispositionFeatures()) {
		return bad(errCheckpointUnsupported, "reservation_roles")
	}
	current := map[string]checkpointStateRecord{}
	var maxParticipants uint64
	participants := 0
	for _, row := range d.Records {
		if row.Genesis != nil {
			maxParticipants = row.Genesis.MaxParticipants
		}
		if v := row.Participant; v != nil && v.Current && !v.Retired {
			current[v.Participant] = row
			if v.Role == "participant" {
				participants++
			}
		}
	}
	if len(current) != len(bindings) || uint64(participants) > maxParticipants {
		return bad(errCheckpointInvalid, "reservation_complete_set")
	}
	for _, original := range p.bindings {
		found := false
		for _, b := range bindings {
			if b == original {
				found = true
				break
			}
		}
		if !found {
			return bad(errCheckpointConflict, "reservation_original_binding")
		}
	}
	r := &CheckpointReservation{owner: p, id: req.ID, context: life, cancel: cancel, done: make(chan struct{}), bindings: bindings, view: CheckpointReservationView{Preparation: p.receipt}}
	for _, b := range bindings {
		row, ok := current[b.Participant]
		if !ok || row.Participant.AgentID != b.SourceAgentID || row.Participant.CatalogVersion != 1 {
			return bad(errCheckpointInvalid, "reservation_source_identity")
		}
		v := row.Participant
		r.controllers = append(r.controllers, b.Agent.c)
		r.view.Candidates = append(r.view.Candidates, CheckpointReservedCandidate{CheckpointBinding: b, AgentID: b.Agent.c.id, Role: v.Role, SourceRecordVersion: row.Version, CatalogVersion: v.CatalogVersion, MembershipRevision: v.MembershipRevision, LeaseRevision: v.LeaseRevision, GrantRevision: v.GrantRevision})
	}
	sort.Slice(r.controllers, func(i, j int) bool { return r.controllers[i].id < r.controllers[j].id })
	h := p.core
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range r.controllers {
		c.mu.Lock()
	}
	defer func() {
		for i := len(r.controllers) - 1; i >= 0; i-- {
			r.controllers[i].mu.Unlock()
		}
	}()
	if !h.prepared || h.stopping || h.finished || h.context.Err() != nil || life.Err() != nil || len(h.leases) != 0 || !h.checkpointSupervisorEmptyLocked() || len(h.work) != 0 {
		return bad(errCheckpointClosed, "reservation_core")
	}
	for i, b := range bindings {
		c, v := b.Agent.c, &r.view.Candidates[i]
		if c.closed || c.ctx.Err() != nil || c.interruptLost {
			return bad(errCheckpointClosed, "reservation_candidate")
		}
		if c.lease != nil || c.membership != nil {
			return nil, ErrAgentLeased
		}
		if c.forkReserved || c.unfinishedLocked() {
			return nil, ErrAgentBusy
		}
		if v.Role == "supervisor" {
			output := c.team.outputs[c.name]
			if output == nil || !reflect.DeepEqual(output.document, canonical.document) {
				return nil, ErrSupervisorConfiguration
			}
		}
		state := c.collaborationTools
		read := checkpointCandidateReadset{state: state, handles: len(c.handles)}
		var operations []string
		if state != nil {
			if !h.toolsReadyLocked(c, b.Participant) {
				return nil, ErrCollaborationTools
			}
			read.catalog, read.grant = state.catalog, state.grantRevision
			v.CurrentGrantRevision = state.grantRevision
			for name, op := range state.catalog.operations {
				operations = append(operations, name)
				v.Catalog = append(v.Catalog, ReplacementOperation{Name: name, Description: op.definition.Description, InputSchema: clone(op.definition.InputSchema), Granted: state.grants[name]})
			}
			sort.Strings(operations)
			sort.Slice(v.Catalog, func(i, j int) bool { return v.Catalog[i].Name < v.Catalog[j].Name })
		} else if v.Role != "supervisor" {
			return nil, ErrCollaborationTools
		}
		expected := append([]string(nil), current[b.Participant].Participant.Operations...)
		sort.Strings(expected)
		if !reflect.DeepEqual(operations, expected) {
			return nil, ErrCollaborationTools
		}
		r.candidates = append(r.candidates, read)
	}
	// Every check precedes every gate write; sorted controllers are distinct even
	// when caller-started instances share a configured agent name.
	if h.callbackRevision == ^uint64(0) || h.callbackActive != 0 || h.reservationReadsetLocked().configuration == "invalid" {
		return bad(errCheckpointLimit, "reservation_callbacks")
	}
	for _, c := range r.controllers {
		c.forkReserved = true
	}
	r.callback = &collaborationCallback{h: h, active: true}
	h.callbackActive++
	h.callbackRevision++
	h.cancelPreparation = cancel
	r.readset, r.held, p.reservation = h.reservationReadsetLocked(), true, r
	r.stop = append(r.stop, context.AfterFunc(h.context, cancel))
	for _, c := range r.controllers {
		r.stop = append(r.stop, context.AfterFunc(c.ctx, cancel))
	}
	keep = true
	start = func() {
		go r.validate(req)
		go func() { <-life.Done(); <-r.done; p.mu.Lock(); r.releaseLocked(); p.mu.Unlock() }()
	}
	return r, nil
}
func (r *CheckpointReservation) validate(req CheckpointReservationRequest) {
	var err error
	for _, validate := range []func(context.Context, CheckpointReservationView) error{req.ValidateRecovery, req.ValidateGrants, req.ValidateProfile} {
		if err = r.context.Err(); err != nil {
			break
		}
		view := r.view
		view.Candidates = append([]CheckpointReservedCandidate(nil), view.Candidates...)
		for i := range view.Candidates {
			view.Candidates[i].Catalog = copyReplacementRecord(ReplacementRecord{Catalog: view.Candidates[i].Catalog}).Catalog
		}
		if validate(r.context, view) != nil {
			err = r.context.Err()
			if err == nil {
				err = checkpointFailure(errCheckpointInvalid, "reservation_validation", nil)
			}
			break
		}
	}
	p, h := r.owner, r.owner.core
	p.mu.Lock()
	h.mu.Lock()
	for _, c := range r.controllers {
		c.mu.Lock()
	}
	if err == nil {
		err = r.currentLocked()
	}
	for i := len(r.controllers) - 1; i >= 0; i-- {
		r.controllers[i].mu.Unlock()
	}
	h.mu.Unlock()
	r.err = err
	if err != nil {
		r.cancel()
		r.releaseLocked()
	}
	h.mu.Lock()
	r.callback.finishLocked(h)
	if h.prepared && h.stopping && h.callbackActive == 0 {
		h.finishLocked()
	}
	h.mu.Unlock()
	close(r.done)
	p.mu.Unlock()
}

// Only this attempt clears its gates; owner.mu precedes h.mu and sorted c.mu.
func (r *CheckpointReservation) releaseLocked() {
	if !r.held {
		return
	}
	h := r.owner.core
	h.mu.Lock()
	for _, c := range r.controllers {
		c.mu.Lock()
	}
	for _, c := range r.controllers {
		c.forkReserved = false
	}
	r.held = false
	h.cancelPreparation = nil
	for i := len(r.controllers) - 1; i >= 0; i-- {
		r.controllers[i].mu.Unlock()
	}
	h.mu.Unlock()
	for _, stop := range r.stop {
		stop()
	}
}
