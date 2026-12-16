package agents

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
)

// Metadata stays with the original canonical owner; it cannot execute an effect.
// A fence's protected reservation belongs to physical settlement, not disposition.
func (h *Collaboration) checkpointOwnershipReserve(kind string, physical uint64) (string, error) {
	b := h.journal.snapshot.Options.MaxRecordBytes
	v := checkpointJournalBudget{Entries: 1, Bytes: b, History: 2, Physical: physical}
	return h.journal.reserve(kind, v, v)
}
func (h *Collaboration) checkpointOwnershipFits(row checkpointStateRecord, additional ...checkpointStateRecord) error {
	row.Version = ^uint64(0)
	if row.Fence != nil {
		v := *row.Fence
		v.OwnerRevision, v.OwnershipRevision = ^uint64(0), ^uint64(0)
		row.Fence = &v
	}
	pos := checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
	id := newID()
	r := checkpointJournalRecord{ID: id, TransactionID: id, ReservationID: "reservation-18446744073709551615", Owner: "collaboration", CapabilityDecisionID: strings.Repeat("x", 256), Kind: "ownership_fence", Mutation: "physical", Disposition: "observed", Terminal: true, Before: pos, After: pos, Sequence: ^uint64(0), Changes: []checkpointJournalChange{{Before: &row, After: &row}}, Error: checkpointSafeError{Category: "none"}}
	for _, other := range additional {
		other.Version = ^uint64(0)
		copy := other
		if copy.Assignment != nil {
			a := *copy.Assignment
			a.TaskID = strings.Repeat("x", 256)
			copy.Assignment = &a
		}
		r.Changes = append(r.Changes, checkpointJournalChange{Before: &copy, After: &copy})
	}
	limit := h.journal.snapshot.Options.MaxRecordBytes
	if _, err := checkpointCopyData(r, limit); err != nil {
		return err
	}
	raw, err := json.Marshal(r)
	if err != nil || uint64(len(raw)) > limit {
		return checkpointFailure(errCheckpointLimit, "ownership_return_bytes", nil)
	}
	return nil
}
func (h *Collaboration) checkpointEffectStartLocked(e *ownershipEffect) error {
	if h.journal == nil {
		return nil
	}
	if h.checkpointOwners.failed {
		return h.err
	}
	v := checkpointProjectEffect(e.row)
	v.OwnershipRevision = h.ownership.revision
	row := checkpointStateRecord{Kind: "effect", ID: e.row.ID, Effect: &v}
	future := v
	future.State, future.Settled = "not_started", true
	assignment, err := h.checkpointPipelineAssignment(e.work, e.assignment, e.assignment.retired)
	if err != nil {
		return err
	}
	assignment.Assignment.TaskID = e.row.TaskID
	if err := h.checkpointOwnershipFits(checkpointStateRecord{Kind: "effect", ID: row.ID, Effect: &future}, assignment); err != nil {
		return err
	}
	id, err := h.checkpointOwnershipReserve("wrapped_effect", 1)
	if err != nil {
		return err
	}
	if err = h.checkpointOwnershipCommitLocked(id, "wrapped_effect", false, true, assignment, row); err != nil {
		_ = h.journal.cancel(id)
		return err
	}
	e.checkpoint = &checkpointStateOwner{id, row}
	return nil
}
func (h *Collaboration) checkpointEffectReturnLocked(e *ownershipEffect) {
	if e.checkpoint == nil {
		return
	}
	v := checkpointProjectEffect(e.row)
	v.OwnershipRevision = e.checkpoint.row.Effect.OwnershipRevision
	row := checkpointStateRecord{Kind: "effect", ID: e.row.ID, Effect: &v}
	if err := h.checkpointOwnershipCommitLocked(e.checkpoint.reservation, "wrapped_effect", true, false, row); err != nil {
		h.checkpointFailLocked(err)
		return
	}
	e.checkpoint.row = row
}
func (h *Collaboration) checkpointFenceWriteLocked(f *ownershipFence, row WorkExecutionFence, revision uint64, installs *[]func()) error {
	limit := h.journal.snapshot.Options.MaxRecordBytes
	count := uint64(len(row.TaskIDs)) + uint64(len(f.assignment.intents)) + uint64(len(row.EffectIDs))
	if count > limit/256 {
		return checkpointFailure(errCheckpointLimit, "fence_return_tasks", nil)
	}
	v, err := checkpointProjectFence(h.journal.snapshot.Options.Content, row)
	if err != nil {
		return err
	}
	v.OwnershipRevision = revision
	next := checkpointStateRecord{Kind: "fence", ID: row.ID, Fence: &v}
	if f.checkpoint != nil && reflect.DeepEqual(f.checkpoint.row, next) {
		return nil
	}
	// All future task IDs belong to already registered original intents. No fresh
	// intent can attach to a retired generation. Reconciliation preflights its own
	// reason before changing the owner, including this future physical record.
	future := v
	future.TaskIDs = append([]string(nil), v.TaskIDs...)
	for range f.assignment.intents {
		future.TaskIDs = append(future.TaskIDs, strings.Repeat("x", 256))
	}
	assignment, err := h.checkpointPipelineAssignment(f.work, f.assignment, true)
	if err != nil {
		return err
	}
	if len(v.TaskIDs) > 0 {
		assignment.Assignment.TaskID = v.TaskIDs[len(v.TaskIDs)-1]
	}
	if err := h.checkpointOwnershipFits(checkpointStateRecord{Kind: "fence", ID: row.ID, Fence: &future}, assignment); err != nil {
		return err
	}
	var o checkpointStateOwner
	claim := f.checkpoint == nil
	terminal := v.PhysicalSettled
	if !claim {
		o = *f.checkpoint
	}
	if claim || !terminal || o.row.Fence.PhysicalSettled {
		o.reservation, err = h.checkpointOwnershipReserve("ownership_fence", 0)
		if err != nil {
			return err
		}
		// Later logical/task facts use their own one-shot record, preserving the
		// original fence's protected physical terminal allowance.
		if !claim {
			terminal = true
		}
	}
	if err = h.checkpointOwnershipCommitLocked(o.reservation, "ownership_fence", terminal, claim || o.reservation != f.checkpoint.reservation, assignment, next); err != nil {
		if claim || f.checkpoint != nil && o.reservation != f.checkpoint.reservation {
			_ = h.journal.cancel(o.reservation)
		}
		return err
	}
	if !claim && !v.PhysicalSettled {
		o.reservation = f.checkpoint.reservation
	}
	o.row = next
	*installs = append(*installs, func() { f.checkpoint = &o })
	return nil
}
func (h *Collaboration) checkpointOwnershipPlanLocked(s *Collaboration, p *workEffectsPlan, installs *[]func()) error {
	if h.journal == nil {
		return nil
	}
	for _, change := range p.changes {
		if change.fence != nil {
			row := change.fence.row
			row.PhysicalSettled = h.fenceSettledLocked(change.fence)
			if err := s.checkpointFenceWriteLocked(change.fence, row, h.ownership.revision+1, installs); err != nil {
				return err
			}
		}
	}
	for _, change := range p.reconciliations {
		row := change.fence.row
		row.Reconciled, row.Outcome, row.Reason = true, change.input.Outcome, change.input.Reason
		row.Revision++
		row.PhysicalSettled = h.fenceSettledLocked(change.fence)
		if err := s.checkpointFenceWriteLocked(change.fence, row, h.ownership.revision+1, installs); err != nil {
			return err
		}
	}
	return nil
}
func (h *Collaboration) checkpointOwnershipCutLocked(p *workEffectsPlan) error {
	var installs []func()
	err := h.checkpointCapabilityBatchLocked(func(s *Collaboration) error {
		if err := s.checkpointPipelineEpochsLocked(p); err != nil {
			return err
		}
		return h.checkpointOwnershipPlanLocked(s, p, &installs)
	})
	if err == nil {
		for _, install := range installs {
			install()
		}
	}
	return err
}
func (h *Collaboration) checkpointFencesObserveLocked() {
	if h.journal == nil || h.ownership == nil {
		return
	}
	for _, f := range h.ownership.fences {
		if f.checkpoint == nil {
			continue
		} // Replacement's broader owner remains guarded.
		row := f.row
		row.PhysicalSettled = h.fenceSettledLocked(f)
		revision := f.checkpoint.row.Fence.OwnershipRevision
		if row.Revision != f.checkpoint.row.Fence.OwnerRevision {
			revision = h.ownership.revision
		}
		var installs []func()
		if err := h.checkpointFenceWriteLocked(f, row, revision, &installs); err != nil {
			h.checkpointFailLocked(err)
			continue
		}
		for _, install := range installs {
			install()
		}
	}
}

func checkpointOwnershipCompatible(before, after checkpointStateRecord) bool {
	if a, b := before.Effect, after.Effect; a != nil && b != nil && a.OwnershipRevision != 0 {
		x, y := *a, *b
		x.State, y.State, x.Settled, y.Settled = "", "", false, false
		if x != y {
			return false
		}
	}
	if a, b := before.Fence, after.Fence; a != nil && b != nil && a.OwnershipRevision != 0 {
		if b.OwnershipRevision < a.OwnershipRevision || a.PhysicalSettled && !b.PhysicalSettled || len(b.TaskIDs) < len(a.TaskIDs) || !slices.Equal(a.TaskIDs, b.TaskIDs[:len(a.TaskIDs)]) {
			return false
		}
		reconciling := !a.Reconciled && b.Reconciled
		if b.OwnerRevision != a.OwnerRevision {
			if !reconciling || b.OwnerRevision != a.OwnerRevision+1 || b.OwnershipRevision <= a.OwnershipRevision {
				return false
			}
		} else if reconciling {
			return false
		}
		x, y := *a, *b
		x.OwnerRevision, y.OwnerRevision, x.OwnershipRevision, y.OwnershipRevision = 0, 0, 0, 0
		x.TaskIDs, y.TaskIDs, x.PhysicalSettled, y.PhysicalSettled = nil, nil, false, false
		if reconciling {
			x.Reconciled, y.Reconciled, x.Outcome, y.Outcome, x.Reason, y.Reason = false, false, "", "", checkpointContentValue{}, checkpointContentValue{}
		}
		if !reflect.DeepEqual(x, y) {
			return false
		}
	}
	return true
}

// H1's candidate/member transaction remains a separate guarded owner. Its
// canonical old fences are still admitted before that irreversible write set.
func (h *Collaboration) checkpointReplacementFencesLocked(fences []*ownershipFence) error {
	if h.journal == nil || len(fences) == 0 {
		return nil
	}
	p := &workEffectsPlan{}
	for _, f := range fences {
		p.changes = append(p.changes, plannedOwnership{fence: f})
	}
	var installs []func()
	err := h.checkpointCapabilityBatchLocked(func(s *Collaboration) error { return h.checkpointOwnershipPlanLocked(s, p, &installs) })
	if err == nil {
		for _, install := range installs {
			install()
		}
	}
	return err
}

// New ownership rows must cite prior accepted native evidence, even when a
// simultaneously projected assignment contains that task ID. A row cannot
// certify its own unknown task or rebind an old task to a current alias.
func checkpointOwnershipGraph(r checkpointJournalRecord, previous []checkpointJournalRecord) bool {
	for _, c := range r.Changes {
		if c.After == nil {
			continue
		} // The ordinary journal apply rejects deletions.
		if v := c.After.Effect; v != nil && (v.OwnershipRevision != 0 || r.Kind == "wrapped_effect") {
			if v.OwnershipRevision == 0 || r.Kind != "wrapped_effect" || r.Owner != "collaboration" || r.Mutation != "physical" {
				return false
			}
			if !checkpointDeliveryTask(previous, v.TaskID, checkpointTaskBinding{v.WorkID, checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}}) {
				return false
			}
		}
		if v := c.After.Fence; v != nil && (v.OwnershipRevision != 0 || r.Kind == "ownership_fence") {
			if v.OwnershipRevision == 0 || v.OwnerRevision == 0 || r.Kind != "ownership_fence" || r.Owner != "collaboration" || r.Mutation != "mixed" {
				return false
			}
			for _, task := range v.TaskIDs {
				if !checkpointDeliveryTask(previous, task, checkpointTaskBinding{v.WorkID, checkpointRecipient{v.Participant, v.AgentID, v.AssignmentID, v.Epoch}}) {
					return false
				}
			}
		}
	}
	return true
}

func (h *Collaboration) checkpointOwnershipCommitLocked(id, kind string, terminal, claim bool, rows ...checkpointStateRecord) error {
	mutation := "mixed"
	if kind == "wrapped_effect" {
		mutation = "physical"
	}
	return h.checkpointRowsLocked(id, checkpointJournalRecord{CapabilityDecisionID: h.checkpointOwners.decisionID, Owner: "collaboration", Kind: kind, Mutation: mutation, Disposition: "observed", Terminal: terminal, Error: checkpointSafeError{Category: "none"}}, claim, rows...)
}
