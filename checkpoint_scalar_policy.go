package agents

import "sort"

// CheckpointPolicyRequirement names host semantics, independently of content
// inclusion. It is descriptive only: no identifier can reinstall a callback or
// authorize continuation. Missing installed policy identities remain unknown.
type CheckpointPolicyRequirement struct {
	Kind    string `json:"kind"`
	HostID  string `json:"hostId"`
	Version string `json:"version"`
}
type checkpointSemanticRequirement struct {
	Kind        string `json:"kind"`
	Identity    string `json:"identity"`
	HostID      string `json:"hostId"`
	Version     string `json:"version"`
	NeedsRebind bool   `json:"needsRebind"`
}
type checkpointOwnerCapacity struct {
	Kind  string `json:"kind"`
	Value uint64 `json:"value"`
}
type checkpointOwnerTimeout struct {
	Kind        string `json:"kind"`
	Nanoseconds int64  `json:"nanoseconds"`
}
type checkpointOwnerConfiguration struct {
	PeerProposalHistory       bool                            `json:"peerProposalHistory,omitempty"`
	Recipes                   *checkpointInstalledRecipes     `json:"recipes,omitempty"`
	Version                   uint64                          `json:"version"`
	OwnershipRevision         uint64                          `json:"ownershipRevision"`
	ParticipantPolicyRevision uint64                          `json:"participantPolicyRevision"`
	Capacities                []checkpointOwnerCapacity       `json:"capacities"`
	Timeouts                  []checkpointOwnerTimeout        `json:"timeouts"`
	Requirements              []checkpointSemanticRequirement `json:"requirements"`
}

func checkpointPolicyKind(s string) bool {
	return checkpointOneOf(s, "status_policy", "grant_validator", "ownership_validator", "liveness_handler", "replacement_factory", "replacement_validator", "pipeline_status", "pipeline_transform", "pipeline_join", "pipeline_branch", "review_revise")
}
func checkpointCapacityKind(s string) bool {
	return checkpointOneOf(s,
		"work.pending", "work.history", "participants", "output.admissions", "output.outcomes", "output.events",
		"delivery.active", "delivery.intents", "delivery.bytes", "assigned.assignments", "assigned.reports", "assigned.text_bytes", "assigned.results", "assigned.policy_workers",
		"peer.pending", "peer.proposals", "peer.deliveries", "peer.recipients", "peer.bytes", "peer.decisions", "peer.output.proposals", "peer.output.receipts",
		"coordinator.requests", "coordinator.results", "coordinator.decisions", "coordinator.workers", "coordinator.effects", "coordinator.bytes", "coordinator.metadata_bytes", "coordinator.repairs",
		"supervisor.pending", "supervisor.requests", "supervisor.turns", "supervisor.root_turns", "supervisor.repairs", "supervisor.prompt_bytes", "supervisor.response_bytes", "supervisor.results",
		"liveness.pings", "liveness.escalations", "liveness.history", "liveness.records", "liveness.receipts", "liveness.escalation_output", "liveness.workers",
		"participant.grants", "participant.history", "participant.view_bytes",
		"ownership.nodes", "ownership.edges", "ownership.label_bytes", "ownership.history", "ownership.workers", "ownership.effects", "ownership.text_bytes",
		"replacement.requests", "replacement.workers", "replacement.assignments", "replacement.bytes", "replacement.artifacts",
		"room.admitted_work", "limits.native_attempts", "limits.total_native_attempts", "limits.claim_records", "limits.repairs_per_root")
}
func checkpointTimeoutKind(s string) bool {
	return checkpointOneOf(s, "work", "assigned.policy", "peer", "coordinator", "supervisor.turn", "liveness.inactivity", "liveness.response", "liveness.handler", "participant.access", "ownership.validation", "replacement", "room.elapsed", "limits.work", "limits.coordination")
}
func checkpointValidateConfiguration(c checkpointOwnerConfiguration) bool {
	if c.Version != 1 || len(c.Capacities) > 128 || len(c.Timeouts) > 32 || len(c.Requirements) > 16 {
		return false
	}
	if c.PeerProposalHistory {
		peer, coordinator := false, false
		for _, v := range c.Capacities {
			peer = peer || v.Kind == "peer.pending"
			coordinator = coordinator || v.Kind == "coordinator.requests"
		}
		if !peer || coordinator {
			return false
		}
	}
	for i, v := range c.Capacities {
		if !checkpointCapacityKind(v.Kind) || i > 0 && c.Capacities[i-1].Kind >= v.Kind {
			return false
		}
	}
	for i, v := range c.Timeouts {
		if !checkpointTimeoutKind(v.Kind) || v.Nanoseconds < 0 || i > 0 && c.Timeouts[i-1].Kind >= v.Kind {
			return false
		}
	}
	for i, v := range c.Requirements {
		if !checkpointPolicyKind(v.Kind) || !v.NeedsRebind || i > 0 && c.Requirements[i-1].Kind >= v.Kind {
			return false
		}
		switch v.Identity {
		case "known":
			if !checkpointLabel(v.HostID) || !checkpointLabel(v.Version) {
				return false
			}
		case "unknown":
			if v.HostID != "" || v.Version != "" {
				return false
			}
		default:
			return false
		}
	}
	return checkpointRecipesValid(c)
}
func checkpointNormalizeRequirements(input []CheckpointPolicyRequirement) ([]CheckpointPolicyRequirement, error) {
	if len(input) > 16 {
		return nil, checkpointFailure(errCheckpointLimit, "policy_requirements", nil)
	}
	copied := append([]CheckpointPolicyRequirement(nil), input...)
	sort.Slice(copied, func(i, j int) bool { return copied[i].Kind < copied[j].Kind })
	for i, v := range copied {
		if !checkpointPolicyKind(v.Kind) || !checkpointLabel(v.HostID) || !checkpointLabel(v.Version) || i > 0 && copied[i-1].Kind == v.Kind {
			return nil, checkpointFailure(errCheckpointInvalid, "policy_requirement", nil)
		}
	}
	return copied, nil
}
