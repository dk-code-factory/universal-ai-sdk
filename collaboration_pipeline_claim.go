package agents

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"time"
)

// The read set contains semantic inputs and their actual authority. Occupancy
// and unrelated native history are physical obligations, not callback inputs.
// All pointers are SDK-created and remain retained with the immutable claim.
type pipelineClaimSlot struct {
	assignment   *assignedAssignment
	lease        *collaborationLease
	epoch, grant uint64
	done         []<-chan struct{}
	skipped      *pipelineEvidence // Exact physically settled source descriptor; never target authority.
}
type pipelineClaimScope struct {
	graph    *CompiledPipelineGraph
	root     *pipelineRoot
	status   WorkStatus
	deadline time.Time
	slots    []pipelineClaimSlot
	reads    []*pipelineEvidence
}

func (h *Collaboration) pipelineCaptureScopeLocked(r *pipelineEvidence, deps []PipelineDependencyInput) error {
	r.dependencies = append([]PipelineDependencyInput(nil), deps...)
	s := &r.scope
	s.graph = h.pipeline.Graph
	s.root = r.work.pipeline
	s.status = r.work.assigned.row.Status
	s.deadline = r.work.limitDeadline
	add := func(a *assignedAssignment, skipped *pipelineEvidence) {
		for _, slot := range s.slots {
			if slot.assignment == a {
				return
			}
		}
		s.slots = append(s.slots, pipelineClaimSlot{assignment: a, lease: a.lease, epoch: a.row.Epoch, skipped: skipped})
	}
	add(r.assignment, nil)
	for _, d := range deps {
		index := h.pipelineStageIndex(d.StageID)
		if index < 0 || d.WorkID != r.work.row.WorkID || d.GraphRevision != 1 {
			return ErrPipeline
		}
		a := r.work.assigned.assignments[index]
		if d.AssignmentID != a.row.AssignmentID || d.Epoch != a.row.Epoch || d.AgentID != "" && d.AgentID != a.row.AgentID {
			return ErrPipeline
		}
		// A frozen input must name a certificate still current for this exact
		// source slot. Capturing newly current authority never refreshes old data.
		found := false
		var skipped *pipelineEvidence
		for _, kind := range []string{"acceptance", "branch", "seal", "skipped"} {
			cert := h.pipelineRecordLocked(r.work, a, kind)
			if cert != nil && cert.row.ID == d.EvidenceID && cert.row.Revision == d.EvidenceRevision && cert.row.State == "committed" && !cert.pending {
				found = true
				if kind == "skipped" && d.State == PipelineSkipped && d.PhysicallySettled && h.pipelineDependencyLocked(r.work, a) != nil {
					skipped = cert
				}
			}
		}
		if !found {
			return ErrPipeline
		}
		if d.OutputID != "" {
			output := h.pipelineRecordLocked(r.work, a, "output")
			if output == nil || output.row.ID != d.OutputID || output.row.Revision != d.OutputRevision {
				return ErrPipeline
			}
		}
		add(a, skipped)
	}
	for _, slot := range s.slots {
		for _, kind := range []string{"output", "acceptance", "branch", "seal", "skipped", "join"} {
			if row := h.pipelineRecordLocked(r.work, slot.assignment, kind); row != nil && row != r {
				s.reads = append(s.reads, row)
			}
		}
	}
	unlock, err := h.pipelineScopeAuthorityLocked(r)
	if err != nil {
		unlock()
		return err
	}
	for i := range s.slots {
		a := s.slots[i].assignment
		if a.retiredDone == nil {
			a.retiredDone = make(chan struct{})
		}
		c := s.slots[i].lease.agent.c
		s.slots[i].grant = c.collaborationTools.grantRevision
		s.slots[i].done = []<-chan struct{}{c.ctx.Done(), s.slots[i].lease.context.Done(), c.collaborationTools.grantContext.Done(), a.retiredDone}
	}
	r.stamp = h.pipelineScopeFingerprintLocked(r)
	unlock()
	return nil
}

// Controller locks stay held through the caller's pure payload commit. External
// Agent.Close cannot slip between validation and commitment of a target input.
func (h *Collaboration) pipelineScopeAuthorityLocked(r *pipelineEvidence) (func(), error) {
	if h.stopping || h.finished || h.context.Err() != nil || r.work.context.Err() != nil || r.work.assigned.row.Status.terminal() || !h.policyNow().Before(r.work.limitDeadline) || (!r.deadline.IsZero() && !h.policyNow().Before(r.deadline)) {
		return func() {}, ErrPipeline
	}
	controllers := map[string]*controller{}
	for _, slot := range r.scope.slots {
		if slot.lease != nil {
			c := slot.lease.agent.c
			controllers[c.id] = c
		}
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
	for _, slot := range r.scope.slots {
		a, l := slot.assignment, slot.lease
		if l == nil || a.lease != l || a.row.Epoch != slot.epoch || a.retired || a.blocked || h.leases[a.row.Participant] != l || l.context.Err() != nil {
			return unlock, ErrPipeline
		}
		if skipped := h.pipelineRecordLocked(r.work, a, "skipped"); skipped != nil || slot.skipped != nil {
			if a == r.assignment || skipped != slot.skipped || h.pipelineDependencyLocked(r.work, a) == nil {
				return unlock, ErrPipeline
			}
		}
		if r.work.assigned.assignments[a.pipelineStage] != a {
			return unlock, ErrPipeline
		}
		c := l.agent.c
		if c.closed || c.ctx.Err() != nil || c.membership != l || c.id != a.row.AgentID || c.collaborationTools == nil || !c.collaborationTools.grants["work"] {
			return unlock, ErrCollaborationTools
		}
	}
	return unlock, nil
}
func (h *Collaboration) pipelineScopeFingerprintLocked(r *pipelineEvidence) string {
	d := sha256.New()
	s := &r.scope
	w := r.work
	fmt.Fprintf(d, "%p/%p/%s/%s/%s;", h.pipeline.Graph, w.pipeline, w.assigned.row.Status, w.limitDeadline, w.assigned.row.Deadline)
	if h.pipeline.Graph != s.graph || w.pipeline != s.root || w.assigned.row.Status != s.status || !w.limitDeadline.Equal(s.deadline) {
		fmt.Fprint(d, "changed;")
	}
	fmt.Fprintf(d, "root:%s/%q/%x;", s.root.input.Kind, s.root.input.Text, s.root.input.Structured)
	for _, slot := range s.slots {
		a, l := slot.assignment, slot.lease
		c := l.agent.c
		fmt.Fprintf(d, "slot:%p/%p/%q/%q/%d/%d/%d/%t/%t;", a, l, a.row.AssignmentID, c.id, a.row.Epoch, l.revision, c.collaborationTools.grantRevision, a.retired, a.blocked)
		// A source's committed certificates may be retained historically, but its
		// current generation and grants must still authorize an unstarted dependent.
		if c.collaborationTools.grantRevision != slot.grant {
			fmt.Fprint(d, "grant-changed;")
		}
	}
	for _, read := range s.reads {
		fmt.Fprintf(d, "read:%p/%s/%d/%s/%t;", read, read.row.ID, read.row.Revision, read.row.State, read.pending)
		for _, id := range read.row.Consumed {
			fmt.Fprintf(d, "consume:%q;", id)
		}
		for _, id := range read.row.Selected {
			fmt.Fprintf(d, "select:%q;", id)
		}
		if current := h.pipelineRecordLocked(w, read.assignment, read.row.Kind); current != read {
			fmt.Fprint(d, "superseded;")
		}
	}
	if r.row.Kind == "branch" {
		a := r.assignment
		fmt.Fprintf(d, "source:%t/%d/%d/%d;", h.pipelineSourceSettledLocked(w, a), a.effectRevision, len(a.intents), a.callbacks)
		for _, intent := range a.intents {
			fmt.Fprintf(d, "intent:%s/%t;", intent.taskID, intent.finished)
		}
		keys := make([]string, 0, len(w.assigned.reports))
		for key := range w.assigned.reports {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			report := w.assigned.reports[key]
			if report.report.AssignmentID == a.row.AssignmentID && report.report.Epoch == a.row.Epoch {
				fmt.Fprintf(d, "report:%s/%s;", report.report.ID, report.result.State)
			}
		}
		for _, route := range h.peers.routes {
			if route.assignment == a {
				fmt.Fprintf(d, "route:%s/%s/%t/%d;", route.row.Proposal.ProposalID, route.row.State, route.terminal, len(route.deliveries))
			}
		}
	}
	return hex.EncodeToString(d.Sum(nil))
}
