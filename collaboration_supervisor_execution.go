package agents

import (
	"context"
	"encoding/json"
	"sort"
)

// Only the SDK supervisor submission owner can construct this capability. It is
// unrelated to model tool metadata, and never calls a host/backend callback.
type supervisorExecutionKey struct{}
type supervisorExecutionView struct {
	handle     *Collaboration
	supervisor *collaborationSupervisor
	request    *supervisorRequest
	native     *collaborationIntentRequest
	repair     int
	prepared   *SupervisorRequest
}

// Called immediately before the real Backend.Run, after native acceptance and
// permit admission. The source C3 record remains immutable. The first execution
// gets fresh copied/projected current evidence; an already evaluated schema
// retry must match the same frozen view. Failed preparation never marks invoked.
func prepareSupervisorExecution(ctx context.Context, c *controller, out *Request) error {
	turn, ok := ctx.Value(supervisorExecutionKey{}).(*supervisorExecutionView)
	if !ok {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	h, s, r, n := turn.handle, turn.supervisor, turn.request, turn.native
	h.mu.Lock()
	defer h.mu.Unlock()
	if n == nil || n.finished || n.taskID != out.TaskID || n.intent.lease != s.lease || n.intent.assignment != nil || n.intent.ping != nil || n.announcement >= 0 || n.work != r.source.route.work || n.work.nativeActive <= 0 || c != s.lease.agent.c || h.supervisor != s || !s.attached || (h.ownership == nil && h.options.Pipeline == nil) {
		return ErrSupervisorConfiguration
	}
	if n.intent.kind != "supervisor" && n.intent.kind != "schema_repair" {
		return ErrSupervisorConfiguration
	}
	// The only predicted fingerprint transition is work.nativeActive--. Prove
	// this exact intent has no assignment task/outcome/intent/effect authority.
	for _, a := range allWorkAssignments(n.work) {
		if a.lease == s.lease {
			return ErrSupervisorConfiguration
		}
		for _, intent := range a.intents {
			if intent == n {
				return ErrSupervisorConfiguration
			}
		}
	}
	if h.context.Err() != nil || s.context.Err() != nil || r.source.route.context.Err() != nil || r.source.row.State != "pending" {
		return ErrCoordinatorClosed
	}
	if !h.policyNow().Before(r.deadline) || !h.policyNow().Before(r.source.row.Request.Deadline) {
		return context.DeadlineExceeded
	}
	current := h.coordinatorRevisionLocked()
	current.Work = h.workReadSetAfterSupervisorTurnLocked(n)
	source := r.source.row.Request
	// Check original source authority independently of refreshed room evidence.
	lease := r.source.route.source
	lease.agent.c.mu.Lock()
	valid := h.leases[source.Proposal.Participant] == lease && lease.agent.c.membership == lease && !lease.agent.c.closed && lease.context.Err() == nil && lease.agent.c.collaborationTools.grantRevision == source.Proposal.GrantRevision
	lease.agent.c.mu.Unlock()
	c.mu.Lock()
	live := h.supervisorLeaseValidLocked(s.lease)
	c.mu.Unlock()
	if !valid || !live {
		return ErrCollaborationTools
	}
	if r.source.route.assignment != nil && r.source.route.assignment.retired {
		return ErrWorkOwnership
	}
	if err := h.recipeDecisionCheckLocked(r.source, CoordinatorDecision{Kind: "reject"}); err != nil {
		return err
	}
	if turn.repair == 0 {
		view := copyCoordinatorRequest(source)
		view.Revision = current
		view.Metadata = h.coordinatorMetadataLocked()
		view.Work = h.coordinatorWorkProjectionLocked(n.work, source.Proposal)
		view.Participants = nil
		view.Groups = nil
		for alias, member := range h.leases {
			view.Participants = append(view.Participants, CollaborationParticipant{Participant: alias, AgentID: member.agent.c.id})
		}
		sort.Slice(view.Participants, func(i, j int) bool { return view.Participants[i].Participant < view.Participants[j].Participant })
		for name, members := range h.peers.groups {
			view.Groups = append(view.Groups, PeerGroup{Name: name, Participants: append([]string(nil), members...)})
		}
		sort.Slice(view.Groups, func(i, j int) bool { return view.Groups[i].Name < view.Groups[j].Name })
		view = h.projectCoordinatorRequestLocked(view, participantAudience{coordinator: true})
		if view.Work.Outcome != nil {
			view.Work.Outcome.Outcome.Err = nil
		}
		for i := range view.Work.Assignments {
			if view.Work.Assignments[i].Outcome != nil {
				view.Work.Assignments[i].Outcome.Err = nil
			}
		}
		r.request.Request = view
		r.statusRoomRevision = current
		if r.request.Status != nil {
			w := n.work.assigned.row
			r.request.Status = &SupervisorWorkView{WorkID: w.WorkID, Status: w.Status, Revision: w.Revision}
		}
	} else if r.request.Request.Revision != current {
		return ErrCoordinatorDecision
	}
	data, err := json.Marshal(r.request)
	if err != nil || len(data) > s.options.MaxPromptBytes {
		return ErrCollaborationOverflow
	}
	// The execution view is accounted in the existing bounded intent byte owner.
	if h.deliveryConfigured && len(data) > h.options.Delivery.MaxIntentBytes-h.intentBytes+len(n.intent.prompt) {
		return ErrCollaborationOverflow
	}
	h.intentBytes += len(data) - len(n.intent.prompt)
	n.intent.prompt = string(data)
	out.Prompt = string(data)
	turn.prepared = copySupervisorRequest(&r.request)
	return nil
}

func copySupervisorRequest(r *SupervisorRequest) *SupervisorRequest {
	if r == nil {
		return nil
	}
	c := *r
	c.Request = copyCoordinatorRequest(r.Request)
	c.Candidates = append([]string(nil), r.Candidates...)
	if r.Status != nil {
		status := *r.Status
		c.Status = &status
	}
	return &c
}
