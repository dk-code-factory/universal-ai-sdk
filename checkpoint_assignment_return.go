package agents

// The native waited receipt precedes this distinct assignment-owner transition.
// Admission retains its own terminal allowance, including validation/history;
// ordinary work updates cannot consume it. h.mu hides the prepared revision
// until the original Outcome and assignedAdvanceLocked write set is installed.
func (h *Collaboration) checkpointAssignmentReturnLocked(w *collaborationWork, a *assignedAssignment) {
	if a.initial == nil || a.initial.checkpoint == nil {
		return
	}
	id := a.initial.checkpoint.assignmentReturn
	if id == "" {
		return
	}
	owner := h.checkpointOwners.works[w]
	v := *owner.row.Work
	if !w.assigned.row.Status.terminal() && w.assigned.row.Revision != ^uint64(0) {
		v.OwnerRevision = w.assigned.row.Revision + 1
	}
	owner.row.Work = &v
	// Even a terminal owner must release this original allowance. Its work row
	// remains unchanged; the terminal receipt then contains no row mutation.
	r := checkpointJournalRecord{Owner: "collaboration", Kind: "assignment_return", Mutation: "logical", Disposition: "applied", Terminal: true, Error: checkpointSafeError{Category: "none"}}
	if err := h.checkpointRowsLocked(id, r, false, owner.row); err != nil {
		h.checkpointFailLocked(err)
		return // Original native outcome publication and cleanup must still run.
	}
	h.checkpointOwners.works[w] = owner
}
