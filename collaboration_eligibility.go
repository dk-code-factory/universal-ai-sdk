package agents

import (
	"fmt"
	"runtime"
	"time"
)

// CollaborationEligibilityRequest selects a current exact source. Role is
// participant (the default) or supervisor. WorkID optionally adds an admitted
// work's count/deadline view; it does not create a work-scoped money allowance.
type CollaborationEligibilityRequest struct{ Participant, Role, WorkID string }

// NativeAttemptEligibility is advisory and reserves neither an attempt nor money.
type NativeAttemptEligibility struct {
	Eligible                  bool
	Limit, Accepted, Reserved uint64
	Deadline                  time.Time
	Retired                   bool
}

// CollaborationEligibility preserves the actual Orchestrator financial domain.
// Spending.Run and NamedAgent may overlap and must not be added together.
type CollaborationEligibility struct {
	CollaborationID, WorkID, Participant, Role, AgentID string
	Epoch                                               uint64
	Spending                                            SpendingEligibility
	NativeAttempts                                      *NativeAttemptEligibility
}

// SpendingEligibility captures one lease, queries its actual financial owner
// outside SDK collaboration locks, then rechecks that exact identity. A changed
// source returns ErrWorkStatusStale without chasing a replacement. Unknown totals
// and known partials are preserved. This privileged Go query installs no tool,
// reserves nothing, and cannot guarantee later execution admission.
func (h *Collaboration) SpendingEligibility(q CollaborationEligibilityRequest) (CollaborationEligibility, error) {
	if q.Role == "" {
		q.Role = "participant"
	}
	h.mu.Lock()
	var lease *collaborationLease
	var supervisor *collaborationSupervisor
	if h.stopping || h.finished {
		h.mu.Unlock()
		return CollaborationEligibility{}, ErrClosed
	}
	switch q.Role {
	case "participant":
		lease = h.leases[q.Participant]
	case "supervisor":
		supervisor = h.supervisor
		if supervisor != nil && supervisor.attached && supervisor.alias == q.Participant {
			lease = supervisor.lease
		}
	default:
		h.mu.Unlock()
		return CollaborationEligibility{}, fmt.Errorf("invalid collaboration eligibility role")
	}
	if lease == nil || lease.context.Err() != nil {
		h.mu.Unlock()
		return CollaborationEligibility{}, ErrWorkStatusStale
	}
	work := h.byID[q.WorkID]
	if q.WorkID != "" && work == nil {
		h.mu.Unlock()
		return CollaborationEligibility{}, ErrWorkStatusStale
	}
	agent := lease.agent
	c := agent.c
	epoch := lease.revision
	out := CollaborationEligibility{CollaborationID: h.id, WorkID: q.WorkID, Participant: q.Participant, Role: q.Role, AgentID: c.id, Epoch: epoch}
	h.mu.Unlock()
	defer runtime.KeepAlive(agent)
	spending, err := c.team.SpendingEligibility(c.name)
	if err != nil {
		return CollaborationEligibility{}, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopping || h.finished {
		return CollaborationEligibility{}, ErrClosed
	}
	current := h.leases[q.Participant] == lease
	if q.Role == "supervisor" {
		current = h.supervisor == supervisor && supervisor.attached && supervisor.lease == lease && supervisor.alias == q.Participant
	}
	if !current || lease.revision != epoch || lease.context.Err() != nil || h.byID[q.WorkID] != work {
		return CollaborationEligibility{}, ErrWorkStatusStale
	}
	out.Spending = spending
	if h.limits != nil && work != nil {
		row := h.limits.works[q.WorkID].row
		max := uint64(row.Effective.MaxNativeAttempts)
		out.NativeAttempts = &NativeAttemptEligibility{Eligible: !row.Retired && h.limitClock.Now().Before(row.Deadline) && row.Accepted < max && row.Reserved < max-row.Accepted && h.limits.accepted < uint64(h.limits.effective.MaxTotalNativeAttempts) && h.limits.reserved < uint64(h.limits.effective.MaxTotalNativeAttempts)-h.limits.accepted, Limit: max, Accepted: row.Accepted, Reserved: row.Reserved, Deadline: row.Deadline, Retired: row.Retired}
	}
	return out, nil
}
func (h *Collaboration) nativeSpendingEligibility(r *collaborationIntentRequest) (SpendingEligibility, error) {
	c := r.limit
	result, err := h.SpendingEligibility(CollaborationEligibilityRequest{Participant: c.target.participant, Role: c.target.role, WorkID: c.row.WorkID})
	if err != nil {
		return SpendingEligibility{}, err
	}
	if result.AgentID != c.row.AgentID || result.Epoch != c.target.lease.revision {
		return SpendingEligibility{}, ErrWorkStatusStale
	}
	h.mu.Lock()
	err = h.nativeLimitReadyLocked(r)
	h.mu.Unlock()
	if err != nil {
		return SpendingEligibility{}, err
	}
	return result.Spending, nil
}

func (h *Collaboration) admissionSpending(alias string) (CollaborationEligibility, error) {
	if h.options.Limits == nil {
		return CollaborationEligibility{}, nil
	}
	result, err := h.SpendingEligibility(CollaborationEligibilityRequest{Participant: alias})
	if err != nil {
		return result, err
	}
	if !result.Spending.Eligible {
		return result, result.Spending.Reason
	}
	return result, nil
}
func (h *Collaboration) admissionSourceLocked(alias string, result CollaborationEligibility) error {
	if h.limits == nil {
		return nil
	}
	lease := h.leases[alias]
	if lease == nil || lease.agent.c.id != result.AgentID || lease.revision != result.Epoch {
		return ErrWorkStatusStale
	}
	return nil
}
