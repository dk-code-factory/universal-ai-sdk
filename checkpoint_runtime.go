package agents

import (
	"context"
	"sort"
	"time"
)

// CheckpointContentBounds limits explicitly enabled persisted content. Zero
// fields select 64 KiB, 256 fields and depth 16. Content remains off unless its
// category appears in Content.Policy.Categories.
type CheckpointContentBounds struct{ MaxBytes, MaxFields, MaxDepth uint64 }

// CheckpointJournalContent configures independent content opt-ins and bounds.
// Neither callback bodies, native configuration nor credentials are captured.
type CheckpointJournalContent struct {
	Policy                                   CheckpointContentPolicy
	WorkMessages, Reports, Metadata, Handoff CheckpointContentBounds
}

// CheckpointJournalOptions enables a bounded in-memory collaboration journal.
// Zero bounds use finite SDK defaults. This does not open, own or write a store.
// PolicyRequirements identify installed host semantics; omitted identities stay
// unknown and cannot authorize recovery. Capture validates every installed
// owner before returning an immutable artifact.
type CheckpointJournalOptions struct {
	PolicyRequirements                                             []CheckpointPolicyRequirement
	MaxEntries, MaxBytes, MaxHistory, MaxPhysical, MaxReservations uint64
	MaxRecordBytes, MaxValidationBytes, MaxRecordHistory           uint64
	Content                                                        CheckpointJournalContent
}

// CheckpointCollaborationOptions adds journal and optional pipeline configuration
// without changing the existing positional CollaborationOptions contract.
type CheckpointCollaborationOptions struct {
	CollaborationOptions
	Journal  *CheckpointJournalOptions
	Pipeline *CollaborationPipelineOptions
}

// NewCheckpointCollaboration constructs the common engine with optional journal
// genesis established before intake. Nil Journal preserves ordinary behavior.
// Stores remain independently caller-owned; capture never writes to them.
func NewCheckpointCollaboration(ctx context.Context, options CheckpointCollaborationOptions) (*Collaboration, error) {
	return newCollaboration(ctx, collaborationOptions{CollaborationOptions: options.CollaborationOptions, Pipeline: options.Pipeline, Journal: options.Journal})
}

// NewCheckpointCollaborationWithReplacements installs H1 callbacks before journal
// genesis, allowing their known policy identities to describe the initial owners.
// It preserves the existing options layouts and borrows candidates normally.
func NewCheckpointCollaborationWithReplacements(ctx context.Context, options CheckpointCollaborationOptions, replacements ReplacementOptions) (*Collaboration, error) {
	return newCollaboration(ctx, collaborationOptions{CollaborationOptions: options.CollaborationOptions, Pipeline: options.Pipeline, Journal: options.Journal, Replacements: &replacements})
}

func (o CheckpointJournalOptions) private() checkpointJournalOptions {
	return checkpointJournalOptions{
		PolicyRequirements: o.PolicyRequirements, MaxEntries: o.MaxEntries, MaxBytes: o.MaxBytes,
		MaxHistory: o.MaxHistory, MaxPhysical: o.MaxPhysical, MaxReservations: o.MaxReservations,
		MaxRecordBytes: o.MaxRecordBytes, MaxValidationBytes: o.MaxValidationBytes, MaxRecordHistory: o.MaxRecordHistory,
		Content: checkpointContentConfiguration{Policy: checkpointContentPolicy(o.Content.Policy),
			WorkMessages: checkpointContentBounds(o.Content.WorkMessages), Reports: checkpointContentBounds(o.Content.Reports),
			Metadata: checkpointContentBounds(o.Content.Metadata), Handoff: checkpointContentBounds(o.Content.Handoff)},
	}
}

// CaptureCheckpoint requests an inert checkpoint of this collaboration. Journals
// are opt-in; missing journals and incomplete runtime owner coverage are rejected.
// No artifact, durability receipt or partial checkpoint is returned on failure.
// Persistence remains a separate explicit CheckpointStore operation.
func (h *Collaboration) CaptureCheckpoint(ctx context.Context) (*Checkpoint, error) {
	return h.CaptureCheckpointWithOptions(ctx, CheckpointCaptureOptions{})
}

// Called only during allocation, after owner normalization and before intake or
// borrowed agents exist. No callbacks, store writes or model work occur here.
func (h *Collaboration) initCheckpointJournal(options *CheckpointJournalOptions) error {
	if options == nil {
		return nil
	}
	j, err := newCheckpointJournal(newID(), options.private())
	if err != nil {
		return err
	}
	// Clone content selectors too: a caller cannot widen persistence later by
	// editing its original configuration slices.
	copied, err := checkpointCopyData(checkpointJournalSnapshot{Options: j.snapshot.Options}, j.snapshot.Options.MaxBytes)
	if err != nil {
		return err
	}
	j.snapshot.Options = copied.Options
	configuration, err := h.checkpointConfiguration(j.snapshot.Options.PolicyRequirements)
	if err == nil {
		configuration.Recipes, err = h.checkpointRecipes(j.snapshot.Options.Content)
	}
	if err != nil {
		return err
	}
	d := h.options.Delivery
	genesis := checkpointGenesisRecord{OriginID: j.snapshot.OriginID, CollaborationID: h.id,
		MaxPending: uint64(h.options.MaxPending), MaxWork: uint64(h.options.MaxWork), MaxParticipants: uint64(h.options.MaxParticipants),
		WorkTimeoutNanoseconds: int64(h.options.WorkTimeout), DeliveryConfigured: h.deliveryConfigured,
		DeliveryMode: string(d.Mode), MaxActive: uint64(d.MaxActive), MaxIntents: uint64(d.MaxIntents), MaxIntentBytes: uint64(d.MaxIntentBytes),
		RequiredPolicies: []checkpointReference{{Kind: "policy", ID: "owner-configuration", Version: 1}}}
	rows := []checkpointStateRecord{
		{Kind: "policy", ID: "owner-configuration", Version: 1, Policy: &checkpointPolicyRecord{Kind: "owner_configuration", State: "required", NeedsRebind: true, Configuration: &configuration}},
		{Kind: "genesis", ID: "genesis", Version: 1, Genesis: &genesis},
		{Kind: "lifecycle", ID: "lifecycle", Version: 1, Lifecycle: &checkpointLifecycleRecord{Intake: "open", Error: checkpointSafeError{Category: "none"}}},
	}
	changes := make([]checkpointJournalChange, len(rows))
	for i := range rows {
		changes[i].After = &rows[i]
	}
	id, err := j.reserve("genesis", checkpointJournalBudget{Entries: 1, Bytes: 1}, checkpointJournalBudget{Entries: 1, Bytes: j.snapshot.Options.MaxRecordBytes, History: uint64(len(rows))})
	if err != nil {
		return err
	}
	r := checkpointJournalRecord{ID: "genesis", TransactionID: "genesis", Owner: "collaboration", Kind: "genesis", Mutation: "logical", Disposition: "applied", Terminal: true, Changes: changes, Error: checkpointSafeError{Category: "none"}}
	stage, err := j.stage(id, r)
	if err != nil {
		return err
	}
	if err = j.accept(id); err != nil {
		return err
	}
	if err = j.append(stage); err != nil {
		return err
	}
	h.journal = j
	life, err := h.checkpointReserve("lifecycle", 2, 1, 1)
	if err != nil {
		return err
	}
	if err = j.accept(life); err != nil {
		return err
	}
	h.checkpointOwners = &checkpointRuntimeOwners{lifecycle: life, members: map[*collaborationLease]checkpointStateOwner{}, works: map[*collaborationWork]checkpointStateOwner{}, capabilities: map[string]checkpointStateOwner{}}
	if h.limits != nil {
		failure, err := h.checkpointReserve("limit_observation", 1, 1, 1)
		if err != nil {
			return err
		}
		if err = j.accept(failure); err != nil {
			return err
		}
		h.limits.checkpoint = &checkpointCountOwner{h: h, failure: failure, claims: map[uint64]string{}}
	}
	return nil
}

func (h *Collaboration) checkpointConfiguration(identities []CheckpointPolicyRequirement) (checkpointOwnerConfiguration, error) {
	c := checkpointOwnerConfiguration{Version: 1, PeerProposalHistory: h.peers != nil && h.coordinator == nil}
	capacity := func(kind string, value int) {
		c.Capacities = append(c.Capacities, checkpointOwnerCapacity{kind, uint64(value)})
	}
	timeout := func(kind string, value time.Duration) {
		c.Timeouts = append(c.Timeouts, checkpointOwnerTimeout{kind, int64(value)})
	}
	installed := map[string]bool{}
	capacity("work.pending", h.options.MaxPending)
	capacity("work.history", h.options.MaxWork)
	capacity("participants", h.options.MaxParticipants)
	capacity("output.admissions", cap(h.admissions))
	capacity("output.outcomes", cap(h.outcomes))
	capacity("output.events", cap(h.events))
	timeout("work", h.options.WorkTimeout)
	d := h.options.Delivery
	capacity("delivery.active", d.MaxActive)
	capacity("delivery.intents", d.MaxIntents)
	capacity("delivery.bytes", d.MaxIntentBytes)
	if h.assigned != nil {
		o := h.assigned.options
		capacity("assigned.assignments", o.MaxAssignments)
		capacity("assigned.reports", o.MaxReports)
		capacity("assigned.text_bytes", o.MaxTextBytes)
		capacity("assigned.results", o.ResultCapacity)
		capacity("assigned.policy_workers", o.MaxPolicyWorkers)
		timeout("assigned.policy", o.PolicyTimeout)
		installed["status_policy"] = o.StatusPolicy != nil
	}
	if h.peers != nil {
		o := h.peers.options
		capacity("peer.pending", o.MaxPending)
		capacity("peer.proposals", o.MaxProposals)
		capacity("peer.deliveries", o.MaxDeliveries)
		capacity("peer.recipients", o.MaxRecipients)
		capacity("peer.bytes", o.MaxContentBytes)
		capacity("peer.decisions", o.MaxDecisions)
		capacity("peer.output.proposals", o.ProposalCapacity)
		capacity("peer.output.receipts", o.ReceiptCapacity)
		timeout("peer", o.Timeout)
	}
	if h.coordinator != nil {
		o := h.coordinator.options
		capacity("coordinator.requests", o.RequestCapacity)
		capacity("coordinator.results", o.ResultCapacity)
		capacity("coordinator.decisions", o.MaxDecisions)
		capacity("coordinator.workers", o.MaxWorkers)
		capacity("coordinator.effects", o.MaxEffects)
		capacity("coordinator.bytes", o.MaxBytes)
		capacity("coordinator.metadata_bytes", o.MaxMetadataBytes)
		capacity("coordinator.repairs", o.MaxRepairs)
		timeout("coordinator", o.Timeout)
		installed["grant_validator"] = o.ValidateGrants != nil
		if p := h.coordinator.participants; p != nil {
			c.ParticipantPolicyRevision = p.revision
			capacity("participant.grants", p.options.MaxGrants)
			capacity("participant.history", p.options.MaxHistory)
			capacity("participant.view_bytes", p.options.MaxViewBytes)
			timeout("participant.access", p.options.MaxAccessLifetime)
		}
	}
	if h.ownership != nil {
		o := h.ownership.options
		c.OwnershipRevision = h.ownership.revision
		capacity("ownership.nodes", o.MaxNodes)
		capacity("ownership.edges", o.MaxEdges)
		capacity("ownership.label_bytes", o.MaxLabelBytes)
		capacity("ownership.history", o.MaxHistory)
		capacity("ownership.workers", o.MaxWorkers)
		capacity("ownership.effects", o.MaxEffects)
		capacity("ownership.text_bytes", o.MaxTextBytes)
		timeout("ownership.validation", o.ValidationTimeout)
		installed["ownership_validator"] = o.Validate != nil
	}
	if h.supervisor != nil {
		c = checkpointSupervisorConfiguration(c, h.supervisor.options)
	}
	if h.liveness != nil {
		o := h.liveness.options
		capacity("liveness.pings", o.MaxPings)
		capacity("liveness.escalations", o.MaxEscalations)
		capacity("liveness.history", o.MaxHistory)
		capacity("liveness.records", o.MaxRecords)
		capacity("liveness.receipts", o.ReceiptCapacity)
		capacity("liveness.escalation_output", o.EscalationCapacity)
		capacity("liveness.workers", o.MaxWorkers)
		timeout("liveness.inactivity", o.InactivityInterval)
		timeout("liveness.response", o.ResponseTimeout)
		timeout("liveness.handler", o.HandlerTimeout)
		installed["liveness_handler"] = o.Handler != nil
	}
	if h.room != nil {
		capacity("room.admitted_work", h.room.options.MaxAdmittedWork)
		timeout("room.elapsed", h.room.options.MaxElapsed)
	}
	if h.limits != nil {
		o := h.limits.effective
		capacity("limits.native_attempts", o.MaxNativeAttempts)
		capacity("limits.total_native_attempts", o.MaxTotalNativeAttempts)
		capacity("limits.claim_records", o.MaxClaimRecords)
		capacity("limits.repairs_per_root", o.MaxRepairsPerRoot)
		timeout("limits.work", o.WorkTimeout)
		timeout("limits.coordination", o.CoordinationTimeout)
	}
	if h.coordinator != nil && h.coordinator.replacementOptions != nil {
		o := h.coordinator.replacementOptions
		for i, kind := range []string{"requests", "workers", "assignments", "bytes", "artifacts"} {
			capacity("replacement."+kind, []int{o.MaxRequests, o.MaxWorkers, o.MaxAssignments, o.MaxBytes, o.MaxArtifacts}[i])
		}
		timeout("replacement", o.Timeout)
		installed["replacement_factory"], installed["replacement_validator"] = o.Factory != nil, o.Validate != nil
	}
	var recipeGraph *CompiledPipelineGraph
	status := false
	if h.pipeline != nil {
		recipeGraph, status = h.pipeline.Graph, h.pipeline.StatusPolicy != nil
	}
	for kind, present := range checkpointRecipePolicyKinds(h.reviewEnabled(), status, recipeGraph) {
		installed[kind] = present
	}
	known := map[string]CheckpointPolicyRequirement{}
	for _, identity := range identities {
		if !installed[identity.Kind] {
			return c, checkpointFailure(errCheckpointInvalid, "journal_policy_not_installed", nil)
		}
		known[identity.Kind] = identity
	}
	for kind, present := range installed {
		if !present {
			continue
		}
		r := checkpointSemanticRequirement{Kind: kind, Identity: "unknown", NeedsRebind: true}
		if id, ok := known[kind]; ok {
			r.Identity = "known"
			r.HostID = id.HostID
			r.Version = id.Version
		}
		c.Requirements = append(c.Requirements, r)
	}
	sort.Slice(c.Capacities, func(i, j int) bool { return c.Capacities[i].Kind < c.Capacities[j].Kind })
	sort.Slice(c.Timeouts, func(i, j int) bool { return c.Timeouts[i].Kind < c.Timeouts[j].Kind })
	sort.Slice(c.Requirements, func(i, j int) bool { return c.Requirements[i].Kind < c.Requirements[j].Kind })
	if !checkpointValidateConfiguration(c) {
		return c, checkpointFailure(errCheckpointInvalid, "journal_configuration", nil)
	}
	return c, nil
}
