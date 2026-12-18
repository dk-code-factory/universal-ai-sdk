package agents

import (
	"context"
	"math"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

func coordinatorNoEffects(e CoordinatorEffects) bool {
	return len(e.Dependencies)+len(e.Ownership)+len(e.Reconciliations)+len(e.Metadata)+len(e.Groups)+len(e.Grants)+len(e.Membership)+len(e.Patches)+len(e.Access)+len(e.SelfUpdates) == 0
}

// coordinatorCommitLocked stages every application effect before taking the
// complete controller read set. h.mu is the one owner of revisions and routes;
// controllers are acquired in AgentID order only for final validation/commit.
func (h *Collaboration) coordinatorCommitLocked(r *coordinatorRecord, d CoordinatorDecision) error {
	if err := h.coordinatorCheckLocked(r, d); err != nil {
		return err
	}
	c := h.coordinator
	if c.revision == math.MaxUint64 {
		return ErrCoordinatorDecision
	}
	if err := h.coordinatorVariantLocked(r, d); err != nil {
		return err
	}
	workPlan, err := h.prepareWorkEffectsLocked(d.Effects)
	if err != nil {
		return err
	}
	var reviewTarget *coordinatorRecord
	if d.Kind == "request_repair" {
		reviewTarget, err = h.reviewRepairCheckLocked(r, d)
		if err != nil {
			return err
		}
	}
	var plan peerCommitPlan
	metadata := make(map[string]map[string]string, len(c.metadata))
	for k, v := range c.metadata {
		metadata[k] = v
	}
	groups := make(map[string][]string, len(h.peers.groups))
	for k, v := range h.peers.groups {
		groups[k] = v
	}
	members := make(map[string]*Agent, len(h.leases))
	for k, v := range h.leases {
		members[k] = v.agent
	}
	seen := make(map[string]bool)
	mark := func(kind, name string) bool {
		key := kind + ":" + name
		if seen[key] {
			return false
		}
		seen[key] = true
		return true
	}
	for _, m := range d.Effects.Membership {
		if !mark("member", m.Participant) {
			return ErrCoordinatorDecision
		}
		if m.Detach {
			if m.Agent != nil || members[m.Participant] == nil || h.assignedBusyLocked(m.Participant) || h.peerBusyLocked(m.Participant) {
				return ErrAgentBusy
			}
			for _, w := range h.work {
				if w.row.Participant == m.Participant && w.row.Outcome == nil {
					return ErrAgentBusy
				}
			}
			delete(members, m.Participant)
			delete(metadata, m.Participant)
		} else {
			if h.supervisor != nil && h.supervisor.attached && h.supervisor.alias == m.Participant {
				return ErrAgentLeased
			}
			if m.Agent == nil || m.Agent.c == nil || members[m.Participant] != nil {
				return ErrCollaborationTools
			}
			members[m.Participant] = m.Agent
		}
	}
	for alias := range members {
		if !h.connectionAlias(alias) {
			return ErrConnectionConfiguration
		}
	}
	if len(members) > h.options.MaxParticipants || uint64(len(d.Effects.Membership)) > math.MaxUint64-h.membershipRevision {
		return ErrWorkLimit
	}
	for _, m := range d.Effects.Metadata {
		if !mark("metadata", m.Participant) || members[m.Participant] == nil {
			return ErrCoordinatorDecision
		}
		if len(m.Values) == 0 {
			delete(metadata, m.Participant)
		} else {
			metadata[m.Participant] = clone(m.Values)
		}
	}
	if err := h.participantPatchLocked(metadata, members, seen, d.Effects.Patches); err != nil {
		return err
	}
	for _, g := range d.Effects.Groups {
		if !mark("group", g.Name) {
			return ErrCoordinatorDecision
		}
		if len(g.Participants) == 0 {
			delete(groups, g.Name)
			continue
		}
		aliases, err := peerAliases(g.Participants, h.peers.options.MaxRecipients)
		if err != nil {
			return ErrCoordinatorDecision
		}
		groups[g.Name] = aliases
	}
	if len(groups) > h.options.MaxParticipants || len(d.Effects.Groups) > 0 && h.peers.groupRevision == math.MaxUint64 {
		return ErrWorkLimit
	}
	for name, aliases := range groups {
		if !seen["group:"+name] && len(d.Effects.Membership) == 0 {
			continue
		}
		for _, alias := range aliases {
			if members[alias] == nil {
				return ErrCollaborationTools
			}
		}
	}
	// Routing into newly attached agents waits for a later explicit proposal. A
	// transaction cannot remove its own source or an intended delivery recipient.
	if d.Kind == "accept" || d.Kind == "redirect" {
		kind := "approve"
		if d.Kind == "redirect" {
			kind = "redirect"
		}
		var err error
		plan, err = h.peerPrepareLocked(r.route, PeerDecision{ID: d.ID, ProposalID: d.ProposalID, WorkID: d.WorkID, Kind: kind, Revision: d.Revision.Peer, Recipients: d.Recipients, Content: d.Content, Reason: d.Reason}, groups)
		if err != nil {
			return err
		}
		for i, alias := range plan.aliases {
			if members[alias] != plan.leases[i].agent {
				return ErrCollaborationTools
			}
		}
	}
	if d.Kind == "revise" {
		if h.peers.deliveries >= h.peers.options.MaxDeliveries {
			return ErrCollaborationOverflow
		}
		if r.route.work.pipeline != nil && !h.pipelineTargetEligibleLocked(r.route.work, r.route.assignment) {
			return ErrPipeline
		}
		plan = peerCommitPlan{assignments: []*assignedAssignment{r.route.assignment}, aliases: []string{r.row.Request.Proposal.Participant}, leases: []*collaborationLease{r.route.source}, content: d.Guidance}
	}
	for _, v := range workPlan.changes {
		if v.input.Kind != "continue" && v.work == r.route.work {
			if v.old == r.route.assignment {
				return ErrWorkOwnership
			}
			for _, lease := range plan.leases {
				if lease == v.old.lease {
					return ErrWorkOwnership
				}
			}
			for _, access := range d.Effects.Access {
				if access.Participant == v.old.row.Participant {
					return ErrWorkOwnership
				}
			}
		}
	}
	participantPlan, err := h.participantPrepareLocked(r, d, members)
	if err != nil {
		return err
	}
	observedRouting := h.coordinatorRevisionLocked()
	controllers := make(map[string]*controller)
	if supervisor := h.supervisorDecisionLeaseLocked(r, d); supervisor != nil {
		controllers[supervisor.agent.c.id] = supervisor.agent.c
	}
	for _, lease := range h.leases {
		controllers[lease.agent.c.id] = lease.agent.c
	}
	for _, m := range d.Effects.Membership {
		if m.Agent != nil {
			controllers[m.Agent.c.id] = m.Agent.c
		}
	}
	held, finish := h.coordinatorFinalTransactionLocked(controllers)
	defer finish()
	for _, lease := range h.leases {
		controller := lease.agent.c
		if controller.closed || controller.membership != lease || lease.context.Err() != nil || controller.collaborationTools == nil {
			return ErrCollaborationTools
		}
	}
	if supervisor := h.supervisorDecisionLeaseLocked(r, d); supervisor != nil && (!h.supervisorLeaseValidLocked(supervisor) || supervisor.agent.c.unfinishedLocked()) {
		return ErrSupervisorConfiguration
	}
	for _, m := range d.Effects.Membership {
		controller := members[m.Participant]
		if m.Detach {
			controller = h.leases[m.Participant].agent
		}
		target := controller.c
		if target.forkReserved || target.unfinishedLocked() {
			return ErrAgentBusy
		}
		if !m.Detach && (target.closed || target.lease != nil || !h.toolsReadyLocked(target, m.Participant) || target.collaborationTools.grantRevision == math.MaxUint64) {
			return ErrCollaborationTools
		}
	}
	grantMaps := make(map[string]map[string]bool)
	for _, g := range d.Effects.Grants {
		if !mark("grant", g.Participant) || members[g.Participant] == nil {
			return ErrCoordinatorDecision
		}
		target := members[g.Participant].c
		state := target.collaborationTools
		increments := uint64(1)
		if h.leases[g.Participant] == nil {
			increments++
		}
		if state == nil || state.grantRevision > math.MaxUint64-increments {
			return ErrCollaborationTools
		}
		grants := make(map[string]bool, len(g.Operations))
		for _, op := range g.Operations {
			if _, ok := state.catalog.operations[op]; !ok || grants[op] {
				return ErrCollaborationTools
			}
			grants[op] = true
		}
		grantMaps[g.Participant] = grants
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
	if err := h.participantFinalLocked(r, participantPlan); err != nil {
		return err
	}
	if d.Revision.Work != h.workReadSetLocked() {
		return ErrWorkOwnership
	}
	if err := h.finalWorkEffectsLocked(workPlan, members, grantMaps); err != nil {
		return err
	}
	if reviewTarget != nil {
		c := reviewTarget.route.source.agent.c
		if c.collaborationTools.grantRevision != reviewTarget.row.Request.Proposal.GrantRevision {
			return ErrReviewRevise
		}
	}
	newLeases := make(map[string]*collaborationLease)
	for i, effect := range d.Effects.Membership {
		if !effect.Detach {
			life, cancel := context.WithCancel(effect.Agent.c.ctx)
			newLeases[effect.Participant] = &collaborationLease{agent: effect.Agent, stop: make(chan struct{}), handle: h, context: life, cancel: cancel, revision: h.membershipRevision + uint64(i) + 1}
		}
	}
	var wait *coordinatorRecord
	var waitPlan peerCommitPlan
	deadline := r.deadline
	if d.Kind == "revise" {
		deadline = minCoordinatorDeadline(c.options.Clock.Now().Add(c.options.Timeout), r.row.Request.RootDeadline)
	}
	if d.Kind == "request_repair" {
		wait = h.prepareReviewRepairLocked(r, reviewTarget, d)
		waitPlan = peerCommitPlan{assignments: []*assignedAssignment{wait.route.assignment}, aliases: []string{wait.row.Request.Proposal.Participant}, leases: []*collaborationLease{wait.route.source}, content: d.Guidance}
	}
	var installs []func()
	var launches []func()
	prepareRouting := func(s *Collaboration) error {
		if err := h.checkpointRetireRoutingLocked(s, workPlan, &installs); err != nil {
			return err
		}
		var repair *CoordinatorRepair
		request := r.checkpoint.row.Request
		var repairRequest *checkpointCoordinatorRequest
		routingPlan := &plan
		if wait != nil {
			if err := s.checkpointCoordinatorAdmitLocked(wait); err != nil {
				return err
			}
			repairRequest = &wait.checkpoint.row.Request
			q := wait.row.Request
			repair = &CoordinatorRepair{RequestID: q.ID, RootID: q.RootID, ParentID: q.ParentID, Attempt: q.Attempt, Deadline: q.Deadline, RootDeadline: q.RootDeadline}
			waitPlan.prepared = []*peerDelivery{h.peerPrepareDeliveryLocked(wait.route, waitPlan, 0, repair)}
			routingPlan = &waitPlan
		} else if d.Kind == "revise" {
			q := r.row.Request
			repair = &CoordinatorRepair{RequestID: q.ID, RootID: q.RootID, ParentID: q.ParentID, Attempt: q.Attempt, Deadline: deadline, RootDeadline: q.RootDeadline}
		}
		kind, content := d.Kind, d.Content
		if kind == "accept" {
			kind = "approve"
		}
		if repair != nil {
			content = d.Guidance
		}
		state := map[string]string{"accept": "accept", "redirect": "redirect", "reject": "reject", "update": "updated", "request_repair": "repair_requested", "revise": "repair", "stop": "stop"}[d.Kind]
		if err := checkpointPrepareRequest(s, r, state, deadline, &installs); err != nil {
			return err
		}
		if err := h.checkpointRoutingLocked(s.journal, r.route, PeerDecision{ID: d.ID, Kind: kind, Content: content, Reason: d.Reason}, d.Revision, observedRouting, &request, repairRequest, routingPlan, repair); err != nil {
			return err
		}
		if d.Kind == "stop" {
			for _, route := range h.peers.routes {
				if route.row.Proposal.WorkID == d.WorkID && !route.terminal && route.remaining == 0 {
					if x := h.coordinatorForRouteLocked(route); x != nil && x != r {
						if err := checkpointPrepareRequest(s, x, "stopped", x.deadline, &installs); err != nil {
							return err
						}
					}
				}
			}
		}
		if err := h.checkpointPrepareDecisionNative(s, workPlan, &installs); err != nil {
			return err
		}
		if err := h.checkpointPrepareDecisionSupervisor(s, r, d, &installs); err != nil {
			return err
		}
		if wait != nil {
			// The later recipe advance belongs to this same preflighted cut.
			owner := s.checkpointOwners.works[wait.route.work]
			if owner.row.Work.OwnerRevision == math.MaxUint64 {
				return ErrWorkLimit
			}
			if err := s.checkpointRecipeRevisionLocked(wait.route.work, owner.row.Work.OwnerRevision+1); err != nil {
				return err
			}
		}
		return checkpointPrepareDecision(s, d, observedRouting)
	}
	cut, err := h.checkpointCoordinatorCapabilitiesLocked(r, d, metadata, groups, grantMaps, newLeases, participantPlan, workPlan, prepareRouting)
	if err != nil {
		if wait != nil {
			wait.route.cancel()
		}
		for _, lease := range newLeases {
			lease.cancel()
		}
		return err
	}
	if cut != nil {
		h.replacementWrite = &replacementCommitStop{}
		cut.install()
	}
	for _, install := range installs {
		install()
	}
	if wait != nil && wait.checkpoint != nil {
		wait.checkpoint.h = h
	}

	// All potential failures precede this point. No outside callback participates
	// in the commit, and native intent goroutines cannot run until h.mu is released.
	h.applyWorkEffectsLocked(workPlan, func(w *collaborationWork, a *assignedAssignment) {
		launches = append(launches, func() { h.startAssignmentLocked(w, a) })
	})
	c.metadata = metadata
	h.peers.groups = groups
	if len(d.Effects.Groups) > 0 {
		h.peers.groupRevision++
	}
	for _, m := range d.Effects.Membership {
		h.membershipRevision++
		if m.Detach {
			lease := h.leases[m.Participant]
			target := lease.agent.c
			target.lease, target.membership = nil, nil
			target.collaborationTools.grantCancel()
			lease.cancel()
			h.participantRevokeLeaseLocked(lease)
			close(lease.stop)
			delete(h.leases, m.Participant)
		} else {
			target := m.Agent.c
			lease := newLeases[m.Participant]
			target.lease, target.membership = h, lease
			state := target.collaborationTools
			state.grantRevision++
			state.grantContext, state.grantCancel = context.WithCancel(lease.context)
			h.leases[m.Participant] = lease
			go h.watchCollaborationLease(m.Participant, lease)
		}
	}
	for alias, grants := range grantMaps {
		lease := h.leases[alias]
		state := lease.agent.c.collaborationTools
		h.participantRevokeLeaseLocked(lease)
		state.grantCancel()
		state.grantRevision++
		state.grants = grants
		state.grantContext, state.grantCancel = context.WithCancel(lease.context)
	}
	h.participantApplyLocked(participantPlan)
	c.revision++
	r.row.State = d.Kind
	switch d.Kind {
	case "request_repair":
		h.coordinatorEndRequestLocked(r)
		h.installReviewRepairLocked(wait, waitPlan, false)
		launches = append(launches, func() { h.advanceRecipeLocked(wait.route.work, cut != nil) })
		h.peerFinishLocked(r.route, "repair_requested", nil)
	case "accept", "redirect":
		h.coordinatorEndRequestLocked(r)
		h.peerApplyLocked(r.route, plan)
	case "update":
		h.peerFinishLocked(r.route, "updated", nil)
	case "reject":
		h.peerFinishLocked(r.route, "rejected", nil)
	case "revise":
		r.row.State = "repair"
		r.row.Guidance = d.Guidance
		h.coordinatorArmLocked(r, deadline)
		// Guidance uses the same C2 delivery claim/normal native admission. It is not
		// a second authoritative work admission. Settlement leaves the root waiting.
		r.route.repairWaiting = true
		h.peerApplyLocked(r.route, plan)
		r.route.row.State = "repair"
	case "stop":
		c.stopped[d.WorkID] = true
		for _, route := range h.peers.routes {
			if route.row.Proposal.WorkID == d.WorkID && !route.terminal {
				route.cancel()
				if route.remaining == 0 {
					h.peerFinishLocked(route, "stopped", nil)
				}
			}
		}
	}
	h.checkpointCoordinatorStateLocked(r)
	for _, launch := range launches {
		launch()
	}
	if cut != nil {
		result := CoordinatorResult{Decision: copyCoordinatorDecision(d), RequestID: d.RequestID, ProposalID: d.ProposalID, State: d.Kind, Applied: true}
		h.coordinatorStoreDecisionLocked(r, result)
		r.checkpointDecisionID = d.ID
		cut.bindDecision(h.coordinatorRevisionLocked(held...))
	}
	return nil
}

func minCoordinatorDeadline(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
func (h *Collaboration) watchCollaborationLease(alias string, lease *collaborationLease) {
	select {
	case <-lease.agent.c.ctx.Done():
		h.externalClose(alias, lease)
	case <-lease.stop:
	}
}

// Variant validation precedes host callbacks as well as final effect staging.
func (h *Collaboration) coordinatorVariantLocked(r *coordinatorRecord, d CoordinatorDecision) error {
	if !utf8.ValidString(d.Content) || !utf8.ValidString(d.Guidance) || !utf8.ValidString(d.Reason) {
		return ErrCoordinatorDecision
	}
	if err := h.recipeDecisionCheckLocked(r, d); err != nil {
		return err
	}
	peer := r.row.Request.Kind == "peer"
	switch d.Kind {
	case "request_repair":
		_, err := h.reviewRepairCheckLocked(r, d)
		return err
	case "accept", "redirect":
		if !peer || d.Guidance != "" {
			return ErrCoordinatorDecision
		}
	case "update":
		if peer || d.Content != "" || len(d.Recipients) > 0 || d.Guidance != "" {
			return ErrCoordinatorDecision
		}
	case "reject", "stop":
		if !coordinatorNoEffects(d.Effects) || d.Content != "" || len(d.Recipients) > 0 || d.Guidance != "" {
			return ErrCoordinatorDecision
		}
	case "revise":
		if !peer || !coordinatorNoEffects(d.Effects) || d.Content != "" || len(d.Recipients) > 0 || strings.TrimSpace(d.Guidance) == "" {
			return ErrCoordinatorDecision
		}
		if r.root.repairs >= h.coordinator.options.MaxRepairs {
			return ErrCoordinatorRepair
		}
	default:
		return ErrCoordinatorDecision
	}
	return nil
}

// The sole C3 final transaction holds h.mu and every affected controller in
// identity order. All callers preflight before writes; deferred stops run only
// after the controller locks are released.
func (h *Collaboration) coordinatorFinalTransactionLocked(controllers map[string]*controller) ([]*controller, func()) {
	ids := make([]string, 0, len(controllers))
	for id := range controllers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	held := make([]*controller, 0, len(ids))
	for _, id := range ids {
		c := controllers[id]
		c.mu.Lock()
		held = append(held, c)
	}
	finish := func() {
		for i := len(held) - 1; i >= 0; i-- {
			held[i].mu.Unlock()
		}
		if stop := h.replacementWrite; stop != nil {
			h.replacementWrite = nil
			if stop.requested {
				h.stopLocked(stop.err)
			}
		}
	}
	return held, finish
}
