package agents

import (
	"context"
	"time"
)

// HostAccessScope binds a preinstalled host operation to one canonical resource
// and action. These are host registry identifiers, not paths or wildcard patterns.
type HostAccessScope struct{ Resource, Action string }

// HostAccessRequest proposes work-scoped access to an installed scoped operation.
// ExpiresAt must be finite and no later than the source work/root deadline or
// host maximum. ValidateGrants approves the exact complete decision outside locks.
type HostAccessRequest struct {
	Participant string    `json:"participant"`
	Operation   string    `json:"operation"`
	Resource    string    `json:"resource"`
	Actions     []string  `json:"actions"`
	ExpiresAt   time.Time `json:"expiresAt"`
}
type HostAccessGrant struct {
	ID, RequestID, Participant, AgentID, WorkID, Operation, Resource string
	Actions                                                          []string
	ExpiresAt                                                        time.Time
	State                                                            string
}
type participantAccessGrant struct {
	row                   HostAccessGrant
	lease                 *collaborationLease
	work                  *collaborationWork
	policy, grantRevision uint64
	context               context.Context
	cancel                context.CancelFunc
	timer                 CollaborationTimer
}
type participantCommitPlan struct {
	grants  []*participantAccessGrant
	permits []*participantSelfPermit
}
type participantAccessKey struct{}
type participantAccessExecution struct {
	grant      *participantAccessGrant
	invocation CollaborationInvocation
	operation  string
	scope      HostAccessScope
}

// ScopedCollaborationOperation requires a current host-approved scope at actual
// operation admission, even if the catalog operation was initially enabled.
// Install its result before Start, using Tools or a bridge. Input/output contracts
// are preserved. An operation that waits before an external side effect must call
// CheckCollaborationAccess at that later admission boundary too. Host adapters
// remain responsible for their resource transaction and honoring cancellation.
func ScopedCollaborationOperation(operation CollaborationOperation, scope HostAccessScope) (CollaborationOperation, error) {
	if !peerName(operation.Name) || !peerName(scope.Resource) || !peerName(scope.Action) || operation.Execute == nil {
		return CollaborationOperation{}, ErrHostAccess
	}
	operation.scope = &HostAccessScope{Resource: scope.Resource, Action: scope.Action}
	return operation, nil
}

// CheckCollaborationAccess revalidates the exact opaque scope granted to this
// callback. Public grant IDs, metadata and reconstructed contexts cannot supply
// authority. It does not hold SDK locks while the host performs external effects.
func CheckCollaborationAccess(ctx context.Context) error {
	if ctx == nil {
		return ErrHostAccess
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	proof, ok := ctx.Value(participantAccessKey{}).(participantAccessExecution)
	if !ok || proof.grant == nil {
		return ErrHostAccess
	}
	stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
	if !ok || stamp.membership == nil {
		return ErrHostAccess
	}
	h := stamp.membership.handle
	contextErr := ctx.Err()
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.assignmentCurrentLocked(stamp.assignment, proof.invocation.WorkID) {
		return ErrWorkStatusStale
	}
	if err := h.collaborationInvocationLocked(contextErr, proof.invocation, stamp, proof.operation); err != nil {
		return err
	}
	g, err := h.participantAccessLocked(proof.invocation, proof.operation, proof.scope)
	if err != nil {
		return err
	}
	if g != proof.grant {
		return ErrHostAccess
	}
	return nil
}
func (h *Collaboration) participantPrepareLocked(r *coordinatorRecord, d CoordinatorDecision, members map[string]*Agent) (participantCommitPlan, error) {
	var plan participantCommitPlan
	p := h.participantPolicyLocked()
	if len(d.Effects.Access)+len(d.Effects.SelfUpdates) == 0 {
		return plan, nil
	}
	if p == nil {
		return plan, ErrUnsupportedFeature
	}
	if len(p.grants)+len(p.permits)+len(d.Effects.Access)+len(d.Effects.SelfUpdates) > p.options.MaxGrants {
		return plan, ErrWorkLimit
	}
	// Each new capability reserves issue + eventual terminal events. This reserve
	// also protects expiry/close when other callers exhaust the audit capacity.
	if !h.participantHistoryCapacityLocked(2 * (len(d.Effects.Access) + len(d.Effects.SelfUpdates))) {
		return plan, ErrCollaborationOverflow
	}
	now := h.coordinator.options.Clock.Now()
	type effectIdentity struct{ kind, participant, operation string }
	seen := map[effectIdentity]bool{}
	for _, request := range d.Effects.Access {
		key := effectIdentity{kind: "access", participant: request.Participant, operation: request.Operation}
		if seen[key] || members[request.Participant] == nil || h.leases[request.Participant] == nil {
			return plan, ErrHostAccess
		}
		seen[key] = true
		lease := h.leases[request.Participant]
		target := lease.agent.c
		if members[request.Participant] != lease.agent {
			return plan, ErrHostAccess
		}
		if !now.Before(request.ExpiresAt) || request.ExpiresAt.After(r.row.Request.RootDeadline) || request.ExpiresAt.After(now.Add(p.options.MaxAccessLifetime)) {
			return plan, ErrHostAccess
		}
		target.mu.Lock()
		state := target.collaborationTools
		op, exists := state.catalog.operations[request.Operation]
		epoch := state.grantRevision
		target.mu.Unlock()
		if !exists || op.definition.scope == nil {
			return plan, ErrReplacementRequired
		}
		scope := *op.definition.scope
		if scope.Resource != request.Resource || len(request.Actions) != 1 || request.Actions[0] != scope.Action {
			return plan, ErrHostAccess
		}
		// A combined installed-operation change shares the same final grant epoch.
		for _, g := range d.Effects.Grants {
			if g.Participant == request.Participant {
				epoch++
			}
		}
		plan.grants = append(plan.grants, &participantAccessGrant{row: HostAccessGrant{ID: newID(), RequestID: r.row.Request.ID, Participant: request.Participant, AgentID: target.id, WorkID: d.WorkID, Operation: request.Operation, Resource: request.Resource, Actions: append([]string(nil), request.Actions...), ExpiresAt: request.ExpiresAt, State: "active"}, lease: lease, work: r.route.work, policy: p.revision, grantRevision: epoch})
	}
	for _, auth := range d.Effects.SelfUpdates {
		key := effectIdentity{kind: "self_update", participant: auth.Participant}
		lease := h.leases[auth.Participant]
		envelope, ok := p.options.SelfUpdates[auth.Participant]
		if seen[key] || !ok || lease == nil || members[auth.Participant] != lease.agent || auth.MaxUses <= 0 || auth.MaxUses > envelope.MaxUses || auth.AllowDelete && !envelope.AllowDelete {
			return plan, ErrParticipantPolicy
		}
		seen[key] = true
		if !now.Before(auth.ExpiresAt) || auth.ExpiresAt.After(r.row.Request.RootDeadline) || auth.ExpiresAt.After(now.Add(envelope.MaxLifetime)) {
			return plan, ErrParticipantPolicy
		}
		for _, key := range auth.Keys {
			if !containsParticipantString(envelope.Keys, key) {
				return plan, ErrParticipantPolicy
			}
		}
		plan.permits = append(plan.permits, &participantSelfPermit{row: SelfUpdatePermit{ID: newID(), RequestID: r.row.Request.ID, Participant: auth.Participant, AgentID: lease.agent.c.id, WorkID: d.WorkID, Keys: append([]string(nil), auth.Keys...), AllowDelete: auth.AllowDelete, Remaining: auth.MaxUses, ExpiresAt: auth.ExpiresAt, State: "active"}, lease: lease, policy: p.revision, maxValueBytes: envelope.MaxValueBytes, work: r.route.work})
	}
	return plan, nil
}
func containsParticipantString(values []string, v string) bool {
	for _, s := range values {
		if s == v {
			return true
		}
	}
	return false
}
func (h *Collaboration) participantHistoryCapacityLocked(extra int) bool {
	p := h.participantPolicyLocked()
	return len(p.history)+participantTerminalReservations(p)+extra <= p.options.MaxHistory
}

// Only active capabilities can append another terminal event. Retained terminal
// records still count toward history and capability limits, never twice as live.
func participantTerminalReservations(p *collaborationParticipantPolicy) int {
	reserved := 0
	for _, g := range p.grants {
		if g.row.State == "active" {
			reserved++
		}
	}
	for _, s := range p.permits {
		if s.row.State == "active" {
			reserved++
		}
	}
	return reserved
}
func (h *Collaboration) participantEventLocked(id, kind, state, request, alias, instance, work string) {
	p := h.participantPolicyLocked()
	if p == nil {
		return
	}
	if len(p.history) >= p.options.MaxHistory {
		h.stopLocked(ErrCollaborationOverflow)
		return
	}
	p.history = append(p.history, ParticipantPolicyEvent{ID: id, Kind: kind, State: state, RequestID: request, Participant: alias, AgentID: instance, WorkID: work, At: h.coordinator.options.Clock.Now().UTC()})
}
func (h *Collaboration) participantApplyLocked(plan participantCommitPlan) {
	p := h.participantPolicyLocked()
	if p == nil {
		return
	}
	for _, g := range plan.grants {
		// A renewed scope replaces current matching grants and cancels prior callbacks.
		for _, old := range p.grants {
			if old.row.Participant == g.row.Participant && old.row.WorkID == g.row.WorkID && old.row.Operation == g.row.Operation {
				h.participantEndGrantLocked(old, "revoked")
			}
		}
		g.context, g.cancel = context.WithCancel(g.work.routeContext)
		g.timer = h.newDeadlineTimer(h.coordinator.options.Clock, g.row.ExpiresAt)
		p.grants = append(p.grants, g)
		h.participantEventLocked(g.row.ID, "access", "issued", g.row.RequestID, g.row.Participant, g.row.AgentID, g.row.WorkID)
		go h.participantWatchGrant(g)
	}
	for _, s := range plan.permits {
		s.context, s.cancel = context.WithCancel(s.work.routeContext)
		s.timer = h.newDeadlineTimer(h.coordinator.options.Clock, s.row.ExpiresAt)
		p.permits = append(p.permits, s)
		go h.participantWatchPermit(s)
		h.participantEventLocked(s.row.ID, "self_update", "issued", s.row.RequestID, s.row.Participant, s.row.AgentID, s.row.WorkID)
	}
}
func (h *Collaboration) participantWatchGrant(g *participantAccessGrant) {
	select {
	case <-g.timer.C():
	case <-g.context.Done():
	case <-g.lease.context.Done():
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	state := "revoked"
	if !h.coordinator.options.Clock.Now().Before(g.row.ExpiresAt) {
		state = "expired"
	}
	h.participantEndGrantLocked(g, state)
}
func (h *Collaboration) participantEndGrantLocked(g *participantAccessGrant, state string) {
	if g.row.State != "active" {
		return
	}
	h.checkpointEndCapabilityOrFailLocked(g.row.ID, state)
	g.row.State = state
	g.timer.Stop()
	g.cancel()
	h.participantEventLocked(g.row.ID, "access", state, g.row.RequestID, g.row.Participant, g.row.AgentID, g.row.WorkID)
}
func (h *Collaboration) participantEndPermitLocked(s *participantSelfPermit, state string) {
	if s.row.State != "active" {
		return
	}
	h.checkpointEndCapabilityOrFailLocked(s.row.ID, state)
	s.row.State = state
	s.timer.Stop()
	s.cancel()
	h.participantEventLocked(s.row.ID, "self_update", state, s.row.RequestID, s.row.Participant, s.row.AgentID, s.row.WorkID)
}
func (h *Collaboration) participantInvalidateLocked() {
	p := h.participantPolicyLocked()
	if p == nil {
		return
	}
	for _, g := range p.grants {
		h.participantEndGrantLocked(g, "revoked")
	}
	for _, s := range p.permits {
		h.participantEndPermitLocked(s, "revoked")
	}
}
func (h *Collaboration) participantStopLocked() { h.participantInvalidateLocked() }
func (h *Collaboration) participantRevokeLeaseLocked(lease *collaborationLease) {
	p := h.participantPolicyLocked()
	if p == nil {
		return
	}
	for _, g := range p.grants {
		if g.lease == lease {
			h.participantEndGrantLocked(g, "revoked")
		}
	}
	for _, s := range p.permits {
		if s.lease == lease {
			h.participantEndPermitLocked(s, "revoked")
		}
	}
}
func (h *Collaboration) participantAccessLocked(inv CollaborationInvocation, operation string, scope HostAccessScope) (*participantAccessGrant, error) {
	p := h.participantPolicyLocked()
	if p == nil || h.finished || h.peers.stopped || h.context.Err() != nil {
		return nil, ErrHostAccess
	}
	lease := h.leases[inv.Participant]
	for _, g := range p.grants {
		if g.row.State != "active" || g.row.Participant != inv.Participant || g.row.AgentID != inv.AgentID || g.row.WorkID != inv.WorkID || g.row.Operation != operation || g.row.Resource != scope.Resource || !containsParticipantString(g.row.Actions, scope.Action) {
			continue
		}
		if !h.coordinator.options.Clock.Now().Before(g.row.ExpiresAt) {
			h.participantEndGrantLocked(g, "expired")
			continue
		}
		if g.lease != lease || g.policy != p.revision || g.grantRevision != inv.GrantRevision || g.context.Err() != nil || lease.context.Err() != nil {
			continue
		}
		if !h.participantHistoryCapacityLocked(1) {
			h.stopLocked(ErrCollaborationOverflow)
			return nil, ErrCollaborationOverflow
		}
		if h.journal != nil {
			row, err := checkpointAccess(g)
			if err == nil {
				err = h.checkpointCapabilityRowLocked(row, false, true)
			}
			if err != nil {
				return nil, err
			}
		}
		h.participantEventLocked(g.row.ID, "access", "authorized", g.row.RequestID, g.row.Participant, g.row.AgentID, g.row.WorkID)
		return g, nil
	}
	return nil, ErrHostAccess
}

// RevokeHostAccess explicitly cancels a scoped grant and its admitted callback
// contexts without changing native definitions. Repeated revocation is harmless.
func (h *Collaboration) RevokeHostAccess(id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.participantPolicyLocked()
	if p == nil {
		return ErrUnsupportedFeature
	}
	for _, g := range p.grants {
		if g.row.ID == id {
			if g.row.State == "active" {
				if h.coordinator.revision == ^uint64(0) {
					return ErrParticipantPolicy
				}
				h.coordinator.revision++
			}
			h.participantEndGrantLocked(g, "revoked")
			return nil
		}
	}
	return ErrHostAccess
}
func (h *Collaboration) participantGrantRowLocked(g *participantAccessGrant) HostAccessGrant {
	r := g.row
	r.Actions = append([]string(nil), r.Actions...)
	if r.State == "active" {
		if !h.coordinator.options.Clock.Now().Before(r.ExpiresAt) {
			r.State = "expired"
		} else if g.context.Err() != nil || g.lease.context.Err() != nil {
			r.State = "revoked"
		}
	}
	return r
}
func (h *Collaboration) participantPermitRowLocked(s *participantSelfPermit) SelfUpdatePermit {
	r := s.row
	r.Keys = append([]string(nil), r.Keys...)
	if r.State == "active" {
		if !h.coordinator.options.Clock.Now().Before(r.ExpiresAt) {
			r.State = "expired"
		} else if s.context.Err() != nil || s.lease.context.Err() != nil {
			r.State = "revoked"
		}
	}
	return r
}
func (h *Collaboration) participantPolicySnapshotLocked() *ParticipantPolicySnapshot {
	p := h.participantPolicyLocked()
	if p == nil {
		return nil
	}
	out := &ParticipantPolicySnapshot{Revision: p.revision, History: append([]ParticipantPolicyEvent(nil), p.history...)}
	for _, g := range p.grants {
		out.Grants = append(out.Grants, h.participantGrantRowLocked(g))
	}
	for _, s := range p.permits {
		out.SelfUpdates = append(out.SelfUpdates, h.participantPermitRowLocked(s))
	}
	return out
}
func (h *Collaboration) participantSelfUpdateLocked(inv CollaborationInvocation, stamp collaborationExecution, key, permitID string, effects CoordinatorEffects) (any, error) {
	other := effects
	other.Patches = nil
	if len(effects.Patches) != 1 || !coordinatorNoEffects(other) {
		return nil, ErrParticipantPolicy
	}
	p := h.participantPolicyLocked()
	var permit *participantSelfPermit
	for _, s := range p.permits {
		if s.row.ID == permitID {
			permit = s
			break
		}
	}
	if permit == nil || permit.row.State != "active" || permit.policy != p.revision || permit.lease != stamp.membership || permit.row.AgentID != inv.AgentID || permit.row.Participant != inv.Participant || permit.row.WorkID != inv.WorkID || permit.row.Remaining <= 0 {
		return nil, ErrParticipantPolicy
	}
	if !h.coordinator.options.Clock.Now().Before(permit.row.ExpiresAt) {
		h.participantEndPermitLocked(permit, "expired")
		return nil, ErrParticipantPolicy
	}
	patch := effects.Patches[0]
	if patch.Participant != inv.Participant || len(patch.Delete) > 0 && !permit.row.AllowDelete {
		return nil, ErrParticipantPolicy
	}
	for k, v := range patch.Set {
		if !containsParticipantString(permit.row.Keys, k) || len(v) > permit.maxValueBytes {
			return nil, ErrParticipantPolicy
		}
	}
	for _, k := range patch.Delete {
		if !containsParticipantString(permit.row.Keys, k) {
			return nil, ErrParticipantPolicy
		}
	}
	if !h.participantHistoryCapacityLocked(1) || len(h.coordinator.decisions)+h.coordinator.workers >= h.coordinator.options.MaxDecisions {
		h.stopLocked(ErrCollaborationOverflow)
		return nil, ErrCollaborationOverflow
	}
	out, err := h.coordinatorStateProposalLocked(inv, stamp, key, effects)
	if err != nil {
		return nil, err
	}
	result := out.(PeerToolResult)
	r := h.coordinator.byProposal[result.Receipt.ProposalID]
	r.selfPermit = permit
	decision := CoordinatorDecision{ID: newID(), RequestID: r.row.Request.ID, ProposalID: r.row.Request.Proposal.ProposalID, WorkID: inv.WorkID, Kind: "update", Revision: r.row.Request.Revision, Effects: copyCoordinatorEffects(effects)}
	err = h.coordinatorCommitLocked(r, decision)
	h.coordinatorRecordDecisionLocked(r, decision, err)
	if err == nil {
		permit.row.Remaining--
		h.participantEventLocked(permit.row.ID, "self_update", "used", r.row.Request.ID, inv.Participant, inv.AgentID, inv.WorkID)
		if permit.row.Remaining == 0 {
			h.participantEndPermitLocked(permit, "exhausted")
		}
		result.Receipt.State = "updated"
	}
	h.participantRememberReceiptLocked(result)
	return result, err
}

func (h *Collaboration) participantWatchPermit(s *participantSelfPermit) {
	select {
	case <-s.timer.C():
	case <-s.context.Done():
	case <-s.lease.context.Done():
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	state := "revoked"
	if !h.coordinator.options.Clock.Now().Before(s.row.ExpiresAt) {
		state = "expired"
	}
	h.participantEndPermitLocked(s, state)
}

// Called with the complete controller read set, immediately before the sole
// commit. Clock deadlines must be rechecked after waiting for controller locks.
func (h *Collaboration) participantFinalLocked(r *coordinatorRecord, plan participantCommitPlan) error {
	now := h.coordinator.options.Clock.Now()
	for _, g := range plan.grants {
		if !now.Before(g.row.ExpiresAt) || g.work.routeContext.Err() != nil || g.lease.context.Err() != nil {
			return ErrHostAccess
		}
	}
	for _, s := range plan.permits {
		if !now.Before(s.row.ExpiresAt) || s.work.routeContext.Err() != nil || s.lease.context.Err() != nil {
			return ErrParticipantPolicy
		}
	}
	if s := r.selfPermit; s != nil {
		p := h.participantPolicyLocked()
		if s.row.State != "active" || s.row.Remaining <= 0 || p.revision != s.policy || !now.Before(s.row.ExpiresAt) || h.leases[s.row.Participant] != s.lease || s.context.Err() != nil {
			return ErrParticipantPolicy
		}
	}
	return nil
}
