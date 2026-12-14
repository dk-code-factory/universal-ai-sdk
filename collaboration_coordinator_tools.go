package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
)

// CollaborationCoordinatorOperation prepares the fixed state/repair proposal
// tool before Agent startup. Install it alongside CollaborationPeerOperation in
// either Tools or a bridge. It never waits for a policy or model response.
// State effects are proposals only; host decisions and grant validation control
// application. Repair requires the exact original SDK source and live guidance.
func CollaborationCoordinatorOperation() CollaborationOperation {
	str := map[string]any{"type": "string", "minLength": 1, "maxLength": 256}
	stringList := map[string]any{"type": "array", "items": str, "uniqueItems": true}
	object := func(properties map[string]any) map[string]any {
		return map[string]any{"type": "object", "properties": properties, "additionalProperties": false}
	}
	metadata := object(map[string]any{"participant": str, "values": map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}}})
	group := object(map[string]any{"name": str, "participants": stringList})
	grant := object(map[string]any{"participant": str, "operations": stringList})
	member := object(map[string]any{"participant": str, "detach": map[string]any{"type": "boolean", "const": true}})
	array := func(items any) map[string]any { return map[string]any{"type": "array", "items": items} }
	number := map[string]any{"type": "integer", "minimum": 1}
	dependency := object(map[string]any{"Dependent": str, "Prerequisite": str, "Condition": map[string]any{"type": "integer", "minimum": 0, "maximum": 7}})
	ownership := object(map[string]any{"WorkID": str, "AssignmentID": str, "Kind": map[string]any{"type": "string", "enum": []string{"claim", "reassign", "continue"}}, "Participant": str, "Content": map[string]any{"type": "string"}, "Revision": number, "Epoch": number})
	effects := object(map[string]any{"dependencies": array(dependency), "ownership": array(ownership), "metadata": array(metadata), "groups": array(group), "grants": array(grant), "membership": array(member)})
	schema := object(map[string]any{"action": map[string]any{"type": "string", "enum": []string{"state", "repair"}}, "key": str, "request": str, "content": map[string]any{"type": "string", "minLength": 1}, "recipients": stringList, "group": str, "targetStage": str, "effects": effects})
	schema["required"] = []string{"action", "key"}
	return protocolCollaborationOperation(CollaborationOperation{Name: "coordinate", Description: "Propose host-reviewed state changes or repair a peer proposal after revision guidance. Returns a receipt without waiting.", InputSchema: schema, Execute: func(ctx context.Context, inv CollaborationInvocation, input json.RawMessage) (any, error) {
		callback := protocolCallbackFromContext(ctx)
		stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
		if !ok || stamp.membership == nil {
			return nil, ErrCollaborationTools
		}
		var args struct {
			Action, Key, Request, Content, Group, TargetStage string
			Recipients                                        []string
			Effects                                           CoordinatorEffects
		}
		if err := json.Unmarshal(input, &args); err != nil {
			return nil, err
		}
		h := stamp.membership.handle
		contextErr := ctx.Err()
		h.mu.Lock()
		callback.finishLocked(h)
		defer h.mu.Unlock()
		if h.coordinator == nil {
			return nil, ErrUnsupportedFeature
		}
		if err := h.collaborationInvocationLocked(contextErr, inv, stamp, "coordinate"); err != nil {
			return nil, err
		}
		if !coordinatorEffectsBounded(args.Effects, h.coordinator.options) || len(input) > h.coordinator.options.MaxBytes {
			return nil, &toolInputError{"coordinator proposal exceeds bounds"}
		}
		if args.Action == "state" {
			if args.Request != "" || args.Content != "" || args.Group != "" || args.TargetStage != "" || len(args.Recipients) > 0 || coordinatorNoEffects(args.Effects) {
				return nil, ErrCoordinatorDecision
			}
			return h.coordinatorStateProposalLocked(inv, stamp, args.Key, args.Effects)
		}
		if h.reviewEnabled() {
			return nil, ErrReviewRevise
		}
		if args.Action != "repair" || !coordinatorNoEffects(args.Effects) {
			return nil, ErrCoordinatorRepair
		}
		parent := h.coordinator.byID[args.Request]
		if parent == nil || parent.row.Request.Proposal.Correlation != inv.Correlation || parent.row.Request.Proposal.AgentID != inv.AgentID || parent.route.source != stamp.membership || (h.pipeline != nil && parent.route.assignment != stamp.assignment) {
			return nil, ErrCoordinatorRepair
		}
		parts := []string{inv.WorkID, inv.Participant, inv.AgentID, args.Key}
		if h.pipeline != nil {
			parts = append(parts, inv.AssignmentID, fmt.Sprint(inv.Epoch))
		}
		dedupBytes, _ := json.Marshal(parts)
		if old := h.peers.byKey[string(dedupBytes)]; old != nil {
			child := h.coordinator.byProposal[old.row.Proposal.ProposalID]
			aliases := append([]string(nil), args.Recipients...)
			sort.Strings(aliases)
			if child == nil || child.parent != parent || old.pipelineTarget != args.TargetStage || old.row.Proposal.Content != args.Content || old.row.Proposal.Group != args.Group || !reflect.DeepEqual(old.row.Proposal.Recipients, aliases) {
				return nil, ErrPeerConflict
			}
			receipt := PeerReceipt{ProposalID: old.row.Proposal.ProposalID, WorkID: inv.WorkID, State: "proposed"}
			return PeerToolResult{Receipt: &receipt, Deliveries: h.peerInboxLocked(inv)}, nil
		}
		// A tool can acquire the room lock before an already-due timer. Enforce
		// this wait's deadline at admission, after successful retry lookup so an
		// already admitted child remains idempotently retrievable.
		now := h.coordinator.options.Clock.Now()
		if parent.row.State == "repair" && !parent.route.terminal && (!now.Before(parent.deadline) || !now.Before(parent.row.Request.RootDeadline)) {
			h.coordinatorTerminateLocked(parent, "expired", context.DeadlineExceeded)
			return nil, context.DeadlineExceeded
		}
		if parent.row.State != "repair" || parent.route.terminal || parent.route.context.Err() != nil || parent.root.repairs >= h.coordinator.options.MaxRepairs {
			return nil, ErrCoordinatorRepair
		}
		stamp.pipelineTarget = args.TargetStage
		receipt, err := h.peerProposeLocked(inv, stamp, args.Key, args.Content, args.Group, args.Recipients, parent)
		if err != nil {
			return nil, err
		}
		child := h.coordinator.byProposal[receipt.ProposalID]
		if child == nil || child.parent != parent {
			return nil, ErrPeerConflict
		}
		h.coordinatorEndRequestLocked(parent)
		parent.row.State = "revised"
		h.checkpointCoordinatorStateLocked(parent)
		parent.route.repairWaiting = false
		if parent.route.remaining == 0 {
			h.peerFinishLocked(parent.route, "revised", nil)
		}
		return PeerToolResult{Receipt: &receipt, Deliveries: h.peerInboxLocked(inv)}, nil
	}})
}
func (h *Collaboration) coordinatorStateProposalLocked(inv CollaborationInvocation, stamp collaborationExecution, key string, effects CoordinatorEffects) (any, error) {
	p, c := h.peers, h.coordinator
	if !peerName(key) {
		return nil, &toolInputError{"invalid state proposal key"}
	}
	if h.protocolStoppedLocked() || c.closed || c.stopped[inv.WorkID] {
		return nil, ErrCoordinatorClosed
	}
	encoded, _ := json.Marshal(effects)
	parts := []string{"state", inv.WorkID, inv.Participant, inv.AgentID, key}
	if h.pipeline != nil {
		parts = append(parts, inv.AssignmentID, fmt.Sprint(inv.Epoch))
	}
	dedupBytes, _ := json.Marshal(parts)
	dedup := string(dedupBytes)
	if old := p.byKey[dedup]; old != nil {
		if old.row.Proposal.Content != string(encoded) {
			return nil, ErrPeerConflict
		}
		receipt := PeerReceipt{ProposalID: old.row.Proposal.ProposalID, WorkID: inv.WorkID, State: "proposed"}
		return PeerToolResult{Receipt: &receipt}, nil
	}
	if len(p.routes) >= p.options.MaxProposals || p.pending >= p.options.MaxPending {
		h.stopLocked(ErrCollaborationOverflow)
		return nil, ErrCollaborationOverflow
	}
	w := h.byID[inv.WorkID]
	routeCtx, cancel := context.WithTimeout(w.routeContext, p.options.Timeout)
	if h.limits != nil {
		cancel()
		routeCtx, cancel = context.WithCancel(w.routeContext)
	}
	deadline, _ := routeCtx.Deadline()
	created, deadline, deadlineErr := h.rootLimitDeadlineLocked(w, nil, deadline)
	if deadlineErr != nil {
		cancel()
		return nil, deadlineErr
	}
	proposal := PeerProposal{AssignmentID: inv.AssignmentID, Epoch: inv.Epoch, Correlation: inv.Correlation, ProposalID: newID(), Key: key, AgentID: inv.AgentID, TaskID: inv.TaskID, MembershipRevision: inv.MembershipRevision, GrantRevision: inv.GrantRevision, Content: string(encoded), Revision: h.peerRevisionLocked(), CreatedAt: created, Deadline: deadline.UTC()}
	route := &peerRoute{row: PeerRoutingRecord{Proposal: proposal, State: "pending"}, source: stamp.membership, work: w, context: routeCtx, cancel: cancel}
	stamp.controller.mu.Lock()
	if stamp.controller.running != nil {
		route.assignment = stamp.assignment
	}
	route.stopGrant = context.AfterFunc(stamp.controller.collaborationTools.grantContext, cancel)
	stamp.controller.mu.Unlock()
	p.routes = append(p.routes, route)
	p.byID[proposal.ProposalID] = route
	p.byKey[dedup] = route
	p.pending++
	w.peerActive++
	err := h.coordinatorProposalLocked(route, effects, nil)
	if err != nil {
		h.peerFinishLocked(route, "rejected", err)
	}
	go h.peerWatch(route)
	receipt := PeerReceipt{ProposalID: proposal.ProposalID, WorkID: inv.WorkID, State: "proposed"}
	return PeerToolResult{Receipt: &receipt}, err
}
