package agents

import "time"

// Callers serialize cache installation, publication and original mutation under
// their owner locks. Retirement hooks then see the already prepared terminal
// state; no cache is installed while detached admission can still fail.
func checkpointPrepareRequest(s *Collaboration, r *coordinatorRecord, state string, deadline time.Time, installs *[]func()) error {
	if r == nil || r.checkpoint == nil {
		return nil
	}
	o := *r.checkpoint
	o.h = s
	v, changed := o.stateRecord(state, deadline)
	if !changed {
		return nil
	}
	if err := o.appendLocked(v, false); err != nil {
		return err
	}
	*installs = append(*installs, func() {
		o.h = r.checkpoint.h
		*r.checkpoint = o
	})
	return nil
}
func (h *Collaboration) checkpointRetireRoutingLocked(s *Collaboration, plan *workEffectsPlan, installs *[]func()) error {
	if err := s.checkpointPipelineEpochsLocked(plan); err != nil {
		return err
	}
	if err := h.checkpointOwnershipPlanLocked(s, plan, installs); err != nil {
		return err
	}
	if err := h.checkpointLivenessTransfer(s, plan, installs); err != nil {
		return err
	}
	retired := map[*assignedAssignment]bool{}
	for _, change := range plan.changes {
		if change.input.Kind != "continue" {
			retired[change.old] = true
		}
	}
	_, err := h.visitPeerRetirementLocked(retired, func(route *peerRoute, delivery *peerDelivery, state string) error {
		if delivery != nil {
			if delivery.checkpoint == nil {
				return nil
			}
			observer := *delivery.checkpoint
			v := observer.row
			v.Phase, v.Delivery.State, v.Delivery.Settled, v.Error = state, state, true, checkpointClassifyError(ErrWorkOwnership)
			if err := checkpointAppendDelivery(s.journal, observer.reservation, v); err != nil {
				return err
			}
			observer.row = v
			*installs = append(*installs, func() { *delivery.checkpoint = observer })
		} else if r := h.coordinatorForRouteLocked(route); r != nil && checkpointOneOf(r.row.State, "pending", "repair") {
			return checkpointPrepareRequest(s, r, state, r.deadline, installs)
		}
		return nil
	})
	return err
}
