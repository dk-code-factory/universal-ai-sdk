package agents

import "encoding/json"

func checkpointRecoveryRevision(v checkpointOwnerRevision) CoordinatorRevision {
	return CoordinatorRevision{State: v.State, Peer: PeerRevision{Membership: v.Membership, Groups: v.Groups, Grants: v.Grants}, Work: v.Work}
}

func (h *Collaboration) checkpointRecoveryReplacements(records []checkpointJournalRecord) error {
	c := h.coordinator
	c.replacements, c.replacementOrder = map[string]*replacementRecord{}, nil
	for _, observation := range records {
		v := observation.ReplacementPreparation
		if v == nil {
			continue
		}
		q := v.Request
		r := c.replacements[q.OriginalRequestID]
		if r == nil {
			done := make(chan struct{})
			close(done)
			r = &replacementRecord{historical: true, context: h.context, cancel: func() {}, done: done}
			c.replacements[q.OriginalRequestID], c.replacementOrder = r, append(c.replacementOrder, r)
		}
		if v.Result != nil {
			q = *v.Result
		}
		request := ReplacementRequest{ID: q.OriginalRequestID, Participant: q.Participant, AgentID: q.SourceAgentID, Revision: checkpointRecoveryRevision(q.Revision), Reason: checkpointRecoveryText(q.Reason)}
		for _, a := range q.Assignments {
			request.Assignments = append(request.Assignments, ReplacementAssignment{a.WorkID, a.AssignmentID, a.Revision, a.Epoch})
		}
		if q.Material.State == "included" {
			var material struct {
				Profile   string            `json:"profile"`
				Artifacts []HandoffArtifact `json:"artifacts"`
			}
			if err := json.Unmarshal(q.Material.Structured, &material); err != nil {
				return checkpointFailure(errCheckpointInvalid, "recovery_replacement_material", err)
			}
			request.Profile, request.Material = material.Profile, HandoffMaterial{checkpointRecoveryText(q.Material), material.Artifacts}
		}
		// Later factory/validator facts are independent of the frozen admitted
		// request. Never reset a previously recorded return or result with it.
		if v.Phase == "admitted" || v.Result != nil {
			r.row = ReplacementRecord{Preparation: ReplacementPreparation{Request: request, RequestID: q.RequestID, Deadline: checkpointStampTime(q.Deadline)}, DecisionID: q.DecisionID, CandidateAgentID: q.CandidateAgentID, State: q.State, Applied: q.Applied, FactoryReturned: q.FactoryReturned, Validated: q.Validated, FactoryErr: checkpointRecoveryError(q.FactoryError), Err: checkpointRecoveryError(q.Error)}
			for _, name := range q.Operations {
				r.row.Catalog = append(r.row.Catalog, ReplacementOperation{Name: name})
			}
		}
		if v.Phase == "factory_returned" {
			r.row.FactoryReturned, r.row.FactoryErr, r.row.CandidateAgentID = true, checkpointRecoveryError(v.Error), v.CandidateAgentID
		}
		if v.Phase == "validator_returned" {
			r.row.Validated = v.Error.Category == "none"
		}
	}
	if c.replacementOptions != nil && len(c.replacementOrder) > c.replacementOptions.MaxRequests {
		return ErrWorkLimit
	}
	return nil
}

// The prefix belongs to the ordinary coordinator owner. A retry must never
// publish a result from a previous incarnation, including rejected host input.
func (c *collaborationCoordinator) historicalDecision(id string) bool {
	for _, result := range c.decisions[:c.historicalDecisions] {
		if result.Decision.ID == id {
			return true
		}
	}
	return false
}

func (h *Collaboration) checkpointRecoveryProposal(q checkpointCoordinatorRequest) PeerProposal {
	p := PeerProposal{Correlation: Correlation{CollaborationID: h.id, WorkID: q.WorkID, Participant: q.Source.Participant}, ProposalID: q.ProposalID, AgentID: q.Source.AgentID, AssignmentID: q.Source.AssignmentID, Epoch: q.Source.Epoch, TaskID: q.TaskID, MembershipRevision: q.MembershipRevision, GrantRevision: q.GrantRevision, Revision: checkpointRecoveryRevision(q.Revision).Peer, CreatedAt: checkpointStampTime(q.CreatedAt), Deadline: checkpointStampTime(q.RootDeadline)}
	for _, target := range q.Candidates {
		p.Candidates = append(p.Candidates, CollaborationParticipant{Participant: target.Participant, AgentID: target.AgentID})
	}
	if v := q.Review; v != nil {
		p.ReviewRevise = &ReviewReviseReference{Kind: v.Kind, RootID: v.RootID, ParentID: v.ParentID, ArtifactID: v.ArtifactID, EvidenceID: v.EvidenceID, DecisionID: v.DecisionID, RepairID: v.RepairID, ContinuationID: v.ContinuationID, Revision: int(v.Revision)}
	}
	return p
}

func (h *Collaboration) checkpointRecoveryRoute(p PeerProposal, kind, request string) *peerRoute {
	owner := h.peers
	if kind != "guidance" {
		if r := owner.byID[p.ProposalID]; r != nil {
			return r
		}
	}
	r := &peerRoute{historical: true, terminal: true, context: h.context, cancel: func() {}, work: h.byID[p.WorkID], row: PeerRoutingRecord{Kind: kind, RequestID: request, Proposal: p, State: "pending"}}
	r.assignment = checkpointRecoveryAssignment(r.work, p.AssignmentID, p.Epoch)
	owner.routes = append(owner.routes, r)
	if kind != "guidance" {
		owner.byID[p.ProposalID] = r
	}
	return r
}

// Import original owners, never runnable intents. Omitted request payloads stay
// redacted; the immutable Source retains exact omission and approved-effect
// references. A later decision does not fabricate a missing original proposal.
func (h *Collaboration) checkpointRecoveryCoordination(records []checkpointJournalRecord) error {
	c, p := h.coordinator, h.peers
	if p == nil {
		return nil
	}
	p.routes, p.decisions, p.pending, p.deliveries, p.historicalPending = nil, nil, 0, 0, 0
	p.byID, p.byKey, p.byDecision = map[string]*peerRoute{}, map[string]*peerRoute{}, map[string]PeerDecisionResult{}
	if c != nil {
		c.records, c.decisions, c.historicalDecisions = nil, nil, 0
		c.byID, c.byProposal, c.byDecision = map[string]*coordinatorRecord{}, map[string]*coordinatorRecord{}, map[string]CoordinatorResult{}
		c.inFlight, c.stopped, c.checkpointAudits = map[string]CoordinatorDecision{}, map[string]bool{}, map[string]string{}
	}
	deliveries := map[string]*peerDelivery{}
	money := checkpointRecoveryMoney(records)
	for _, observation := range records {
		for _, change := range observation.Changes {
			if change.After == nil || change.After.Proposal == nil || change.After.Proposal.Route == nil {
				continue
			}
			v, state := change.After.Proposal, change.After.Proposal.Route
			q := checkpointCoordinatorRequest{WorkID: v.WorkID, ProposalID: v.ProposalID, TaskID: v.TaskID, Source: checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}, MembershipRevision: state.Membership, GrantRevision: state.Grant, Revision: v.Revision, CreatedAt: v.CreatedAt, RootDeadline: v.Deadline, Candidates: v.Candidates}
			route := h.checkpointRecoveryRoute(h.checkpointRecoveryProposal(q), "", "")
			route.pipelineTarget = v.PipelineTargetStageID
			route.row.Proposal.Key, route.row.Proposal.Group = state.Key, v.Group
			route.row.Proposal.Content, route.row.Proposal.Recipients = checkpointRecoveryText(v.Content), append([]string(nil), state.Requested...)
			route.row.State, route.row.Err = state.State, checkpointRecoveryError(state.Error)
			route.checkpoint = &checkpointStateOwner{observation.ReservationID, *change.After}
		}
		if v := observation.Coordinator; v != nil {
			if c == nil {
				return checkpointFailure(errCheckpointInvalid, "recovery_coordinator_owner", nil)
			}
			q := v.Request
			r := c.byID[q.ID]
			if r == nil {
				kind, request := "", ""
				if q.Kind == "state" {
					kind = "state"
				} else if q.Kind == "review_repair" {
					kind, request = "guidance", q.ID
				}
				route := h.checkpointRecoveryRoute(h.checkpointRecoveryProposal(q), kind, request)
				done := make(chan struct{})
				close(done)
				r = &coordinatorRecord{historical: true, done: done, route: route, row: CoordinatorRecord{Request: CoordinatorRequest{ID: q.ID, RootID: q.RootID, ParentID: q.ParentID, Kind: q.Kind, Redacted: true, Attempt: int(q.Attempt), Proposal: copyPeerProposal(route.row.Proposal), Revision: checkpointRecoveryRevision(q.Revision), CreatedAt: checkpointStampTime(q.CreatedAt), Deadline: checkpointStampTime(q.Deadline), RootDeadline: checkpointStampTime(q.RootDeadline), Work: CollaborationWork{Correlation: Correlation{CollaborationID: h.id, WorkID: q.WorkID}}}}}
				route.record, route.pipelineTarget = r, q.TargetStage
				c.records, c.byID[q.ID] = append(c.records, r), r
				if kind != "guidance" {
					c.byProposal[q.ProposalID] = r
				}
			}
			if v.State != "" {
				r.row.State, r.deadline = v.State, checkpointStampTime(v.WaitDeadline)
				switch v.State {
				case "accept", "redirect": // Delivery events retain the route's state.
				case "update":
					r.route.row.State = "updated"
				default:
					r.route.row.State = v.State
				}
			}
			if v.Physical == nil {
				r.checkpoint = &checkpointCoordinatorObserver{reservation: observation.ReservationID, row: *v, terminal: v.Phase == "closed"}
			}
		}
		if v := observation.PeerDecision; v != nil {
			q := checkpointCoordinatorRequest{WorkID: v.WorkID, ProposalID: v.ProposalID, TaskID: v.SourceTaskID, Source: v.Source, MembershipRevision: v.Membership, GrantRevision: v.Grant, Revision: v.Original, CreatedAt: v.CreatedAt, RootDeadline: v.Deadline, Candidates: v.Candidates}
			route := h.checkpointRecoveryRoute(h.checkpointRecoveryProposal(q), "", "")
			original := route.row.Proposal
			original.Key, original.Group, original.Content, original.Recipients = v.Key, v.Group, checkpointRecoveryText(v.Proposed), append([]string(nil), v.Requested...)
			original.CreatedAt, original.Deadline = checkpointStampTime(v.CreatedAt), checkpointStampTime(v.Deadline)
			route.row.Proposal = original
			if route.record != nil {
				route.record.row.Request.Proposal = copyPeerProposal(original)
			}
			decision := PeerDecision{ID: v.ID, ProposalID: v.ProposalID, WorkID: v.WorkID, Kind: v.Kind, Revision: checkpointRecoveryRevision(v.Expected).Peer, Content: checkpointRecoveryText(v.Content), Reason: checkpointRecoveryText(v.Reason)}
			for _, target := range v.Recipients {
				decision.Recipients = append(decision.Recipients, target.Participant)
			}
			// C3 results have their own canonical owner; pure C2 owns this history.
			if v.Request == nil {
				result := PeerDecisionResult{Decision: decision, Applied: true}
				p.decisions, p.byDecision[v.ID] = append(p.decisions, result), result
				route.row.Decisions = append(route.row.Decisions, result)
			}
			target := route
			if v.RepairRequest != nil && c != nil {
				target = c.byID[v.RepairRequest.ID].route
			}
			target.row.ApprovedContent = checkpointRecoveryText(v.Proposed)
			if checkpointOneOf(v.Kind, "redirect", "revise", "request_repair") {
				target.row.ApprovedContent = checkpointRecoveryText(v.Content)
			}
			switch v.Kind {
			case "reject":
				route.row.State = "rejected"
			case "update":
				route.row.State = "updated"
			case "stop":
				route.row.State = "stopped"
			case "revise", "request_repair":
				target.row.State = "repair"
			default:
				route.row.State = "approved"
			}
		}
		if v := observation.DeliveryEvent; v != nil {
			d := deliveries[v.ID]
			row := v.Delivery
			if d == nil {
				route := p.byID[row.ProposalID]
				if row.Purpose == "repair" && c != nil && c.byID[row.RequestID] != nil {
					route = c.byID[row.RequestID].route
				}
				if route == nil {
					return checkpointFailure(errCheckpointInvalid, "recovery_delivery_owner", nil)
				}
				d = &peerDelivery{terminal: true}
				deliveries[v.ID], route.deliveries = d, append(route.deliveries, d)
			}
			outcome := d.row.Outcome
			d.checkpoint = &checkpointDeliveryObserver{reservation: observation.ReservationID, row: *v}
			d.row = PeerDelivery{Correlation: Correlation{CollaborationID: h.id, WorkID: row.WorkID, Participant: row.Recipient.Participant}, ID: v.ID, ProposalID: row.ProposalID, Sender: row.Sender.Participant, SenderAgentID: row.Sender.AgentID, SenderAssignmentID: row.Sender.AssignmentID, SenderEpoch: row.Sender.Epoch, SenderTaskID: row.SenderTaskID, AgentID: row.Recipient.AgentID, AssignmentID: row.Recipient.AssignmentID, Epoch: row.Recipient.Epoch, Content: checkpointRecoveryText(row.Content), State: row.State, Mode: row.Mode, TaskID: row.TaskID, Purpose: row.Purpose, Outcome: outcome}
			d.row.Outcome.Err = checkpointRecoveryError(v.Error)
			if repair := v.Repair; repair != nil {
				d.row.Repair = &CoordinatorRepair{RequestID: repair.RequestID, RootID: repair.RootID, ParentID: repair.ParentID, Attempt: int(repair.Attempt), Deadline: checkpointStampTime(repair.Deadline), RootDeadline: checkpointStampTime(repair.RootDeadline)}
			}
		}
		if v := observation.Native; v != nil && v.DeliveryID != "" {
			if d := deliveries[v.DeliveryID]; d != nil {
				if v.Physical.TaskID != "" {
					d.row.TaskID = v.Physical.TaskID
				}
				if checkpointOneOf(v.Phase, "accepted", "queued") {
					d.row.State = "queued"
				} else if checkpointOneOf(v.Phase, "running", "invoked") {
					d.row.State = "running"
				}
				if o := checkpointRecoveryOutcome(v.Outcome, money[v.IntentID], d.row.Correlation); o != nil {
					d.row.Outcome = *o
				}
			}
		}
		if v := observation.CoordinatorDecision; v != nil && v.Disposition != "observed" {
			if c == nil {
				return checkpointFailure(errCheckpointInvalid, "recovery_coordinator_owner", nil)
			}
			d := CoordinatorDecision{ID: v.DecisionID, RequestID: v.RequestID, Kind: v.Kind, Revision: checkpointRecoveryRevision(v.Expected), Content: checkpointRecoveryText(v.Content), Reason: checkpointRecoveryText(v.Reason), Guidance: checkpointRecoveryText(v.Guidance)}
			r := c.byID[v.RequestID]
			if r != nil {
				d.ProposalID, d.WorkID = r.row.Request.Proposal.ProposalID, r.row.Request.Proposal.WorkID
				if v.Applied && v.Kind == "revise" {
					r.row.Guidance = d.Guidance
				}
			}
			for _, target := range v.Recipients {
				d.Recipients = append(d.Recipients, target.Participant)
			}
			result := CoordinatorResult{Decision: d, RequestID: v.RequestID, ProposalID: d.ProposalID, Applied: v.Applied, State: "decision_rejected", Err: checkpointRecoveryError(v.Error)}
			if v.Applied {
				result.State = v.Kind
			}
			h.coordinatorStoreDecisionLocked(r, result)
		}
	}
	for _, route := range p.routes {
		if route.work == nil {
			return checkpointFailure(errCheckpointInvalid, "recovery_route_work", nil)
		}
		for _, delivery := range route.deliveries {
			if !checkpointDeliveryTerminal(delivery.row.State) {
				p.deliveries++
			}
		}
		if route.row.State == "approved" && len(route.deliveries) != 0 {
			complete, failed := true, false
			for _, d := range route.deliveries {
				complete = complete && checkpointDeliveryTerminal(d.row.State)
				failed = failed || d.row.Outcome.Err != nil
			}
			if complete {
				route.row.State = "completed"
				if failed {
					route.row.State = "failed"
				}
			}
		}
		if checkpointOneOf(route.row.State, "pending", "approved", "repair") {
			p.pending++
		}
	}
	p.historicalPending = p.pending
	if p.pending > p.options.MaxPending || p.deliveries > p.options.MaxDeliveries || len(p.routes) > p.options.MaxProposals || len(p.decisions) > p.options.MaxDecisions {
		return ErrWorkLimit
	}
	if c != nil {
		for _, r := range c.records {
			r.root, r.parent = c.byID[r.row.Request.RootID], c.byID[r.row.Request.ParentID]
			if r.root == nil {
				return checkpointFailure(errCheckpointInvalid, "recovery_coordinator_root", nil)
			}
			if r.parent != nil {
				r.root.repairs++
			}
		}
		c.historicalDecisions = len(c.decisions)
		if len(c.decisions) > c.options.MaxDecisions {
			return ErrWorkLimit
		}
	}
	return nil
}
