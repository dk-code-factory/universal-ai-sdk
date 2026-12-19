package agents

import (
	"context"
	"reflect"
	"strings"
)

// CheckpointContinuation supplies new instructions for one exact imported slot.
// WorkTransaction.ID is the fresh intent's retry key and native intent identity.
// Incarnation comes from Snapshot.Recovery; Revision/Epoch identify the current
// slot. An empty AssignmentID/Epoch addresses legacy work without an old slot.
// Content is required even when the source retained its original messages.
type CheckpointContinuation struct {
	// PipelineInput is new typed root content, required for pipeline work.
	PipelineInput                                           *PipelineValue
	Incarnation, WorkID, AssignmentID, Participant, Content string
	Revision, Epoch                                         uint64
}

func (h *Collaboration) prepareCheckpointContinuationLocked(input WorkTransaction) (*workEffectsPlan, error) {
	c, s := input.Continuation, h.ownership
	if c == nil || h.recovery == nil || c.Incarnation != h.recovery.Incarnation || !peerName(c.WorkID) || !peerName(c.Participant) || !validWorkText(c.Content, s.options.MaxTextBytes) || strings.HasPrefix(input.ID, "ping-") {
		return nil, ErrWorkOwnership
	}
	w := h.byID[c.WorkID]
	if w == nil || w.context.Err() != nil || WorkStatus(w.row.State).terminal() || c.Revision != workOwnershipVersion(w) || c.Revision == ^uint64(0) || !h.policyNow().Before(w.limitDeadline) {
		return nil, ErrWorkOwnership
	}
	if w.assigned != nil && (w.assigned.row.Status.terminal() || w.pipeline == nil && h.assigned.options.StatusPolicy == nil || w.pipeline != nil && h.pipeline.StatusPolicy == nil) {
		return nil, ErrWorkStatusPolicy
	}
	// Historical observations cannot settle money or a current local worker.
	// Every independent imported uncertainty must be explicitly disposed first.
	for _, f := range s.fences {
		if f.work != w {
			continue
		}
		if f.historical != nil {
			if f.disposition == nil || !checkpointOneOf(f.disposition.Outcome, "not_started", "settled", "failed") {
				return nil, ErrWorkUnresolved
			}
		} else if !f.row.Reconciled || !h.fenceSettledLocked(f) {
			return nil, ErrWorkUnresolved
		}
	}
	var old *assignedAssignment
	index := -1
	if w.assigned != nil {
		for i, a := range w.assigned.assignments {
			if a.row.AssignmentID == c.AssignmentID {
				old, index = a, i
			}
		}
	} else {
		old = w.legacyOwner
		if old == nil && w.historical && c.AssignmentID == "" && c.Epoch == 0 {
			old = &assignedAssignment{historical: true, workID: c.WorkID, row: WorkAssignmentSnapshot{WorkAssignment: WorkAssignment{Participant: w.row.Participant}}}
		}
	}
	if old == nil || !old.historical || old.retired || old.row.AssignmentID != c.AssignmentID || old.row.Epoch != c.Epoch || old.row.Participant != c.Participant || old.lease != nil {
		return nil, ErrWorkOwnership
	}
	var root *PipelineValue
	if w.pipeline != nil {
		if c.PipelineInput == nil || old.row.Epoch >= uint64(h.pipeline.Graph.graph.Limits.MaxAttempts) {
			return nil, ErrPipeline
		}
		v, err := pipelineRootValue(h.pipeline.Graph, *c.PipelineInput)
		if err != nil || !w.historical && !reflect.DeepEqual(w.pipeline.input, v) {
			return nil, ErrPipeline
		}
		root = &v
		for _, capacity := range h.coordinator.pipelineCapacity {
			if capacity.work == w {
				reserved := 0
				for _, used := range capacity.terminal {
					if !used {
						reserved++
					}
				}
				if capacity.terminal[old.pipelineStage] {
					reserved++
				}
				if capacity.remaining <= reserved {
					return nil, ErrWorkLimit
				}
			}
		}
	} else if c.PipelineInput != nil {
		return nil, ErrWorkOwnership
	}
	l := h.leases[c.Participant]
	if l == nil || l.context.Err() != nil {
		return nil, ErrCollaborationTools
	}
	if w.assigned != nil {
		if err := h.ownershipCandidateLocked(c.Participant); err != nil {
			return nil, err
		}
	}
	if s.generations >= s.options.MaxHistory || h.membershipRevision == ^uint64(0) || old.row.Epoch == ^uint64(0) || h.liveness != nil && len(h.liveness.rows) >= h.liveness.options.MaxRecords {
		return nil, ErrWorkLimit
	}
	// A prior incarnation's fresh ID cannot silently name another native turn.
	h.journal.mu.Lock()
	used := false
	for _, r := range h.journal.snapshot.Records {
		used = used || r.Native != nil && r.Native.IntentID == input.ID
	}
	h.journal.mu.Unlock()
	if used {
		return nil, ErrWorkOwnership
	}
	id := old.row.AssignmentID
	if id == "" {
		id = newID()
	}
	next := &assignedAssignment{workID: c.WorkID, freshIntentID: input.ID, pipelineStage: old.pipelineStage, ready: make(chan struct{}), lease: l, content: c.Content, row: WorkAssignmentSnapshot{AssignmentID: id, AgentID: l.agent.c.id, Epoch: old.row.Epoch + 1, PipelineStageID: old.row.PipelineStageID, WorkAssignment: WorkAssignment{Participant: c.Participant, Responsibility: c.Content, Supervisor: old.row.Supervisor}}}
	return &workEffectsPlan{continuation: true, freshInput: root, changes: []plannedOwnership{{input: WorkOwnershipChange{WorkID: c.WorkID, AssignmentID: id, Participant: c.Participant, Kind: "recover", Content: c.Content}, work: w, old: old, next: next, index: index}}}, nil
}

func (h *Collaboration) applyCheckpointContinuationLocked(p *workEffectsPlan) {
	v := p.changes[0]
	w := v.work
	w.freshInstructions = true
	if p.freshInput != nil {
		w.pipeline.input = *p.freshInput
		for _, c := range h.coordinator.pipelineCapacity {
			if c.work == w {
				c.terminal[v.old.pipelineStage] = false
			}
		}
	}
	if w.historical {
		w.historical = false
		h.active++
		if w.delivery.ActivationSequence != 0 {
			h.deliveryActive--
		}
		w.delivery.Phase = "pending"
		w.stopWake = context.AfterFunc(w.context, h.signal)
	}
	if w.assigned == nil {
		if w.legacyOwner != nil {
			w.legacyOwner.retireGenerationLocked()
			w.legacyRetired = append(w.legacyRetired, w.legacyOwner)
		}
		w.legacyOwner, w.lease, w.ready = v.next, v.next.lease, v.next.ready
		w.row.Participant, w.row.AgentID = v.next.row.Participant, v.next.row.AgentID
		w.legacyRevision++
		h.retireOwnershipLivenessLocked(w, v.old, v.next)
		h.ownership.generations++
	}
	blocked := false
	for _, a := range allWorkAssignments(w) {
		blocked = blocked || !a.retired && a.historical
	}
	if !blocked {
		for i, id := range h.recovery.BlockedWork {
			if id == w.row.WorkID {
				h.recovery.BlockedWork = append(h.recovery.BlockedWork[:i], h.recovery.BlockedWork[i+1:]...)
				break
			}
		}
	}
}

// Resolution is authority for new work, not a rewrite of original physical facts.
func (h *Collaboration) fenceAllowsContinuationLocked(f *ownershipFence) bool {
	if f.historical != nil {
		return f.disposition != nil && checkpointOneOf(f.disposition.Outcome, "not_started", "settled", "failed")
	}
	return f.row.Reconciled && h.fenceSettledLocked(f)
}
