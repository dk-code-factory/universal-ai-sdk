package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"sync"
)

// CheckpointBinding describes a proposed caller-owned rebound agent. Describing
// it neither reserves a lease nor checks readiness or installs old authority.
// SourceAgentID names the exact current historical instance under Participant.
type CheckpointBinding struct {
	Participant   string
	SourceAgentID string
	Agent         *Agent
}

// CheckpointPreparationLimits bound each explicit preparation request. Zero
// selects 32 bindings, 64 KiB request metadata, and finite checkpoint read limits.
// Limits describe validation only; they do not replace historical lifetime limits.
type CheckpointPreparationLimits struct {
	MaxBindings     int
	MaxRequestBytes int
	ReadLimits      CheckpointReadLimits
}

// CheckpointPreparationRequest binds one preparation to exact immutable source
// bytes and durability evidence. Receipt must name Source exactly. Alternatively,
// AllowUnconfirmed explicitly accepts visible bytes without claiming durability;
// a missing receipt then remains unconfirmed even if the source was once stored.
// Policies are descriptive identities, never callbacks or permission to continue.
// NativeResume defaults off and is unsupported by this preparation operation,
// regardless of advertised capabilities. Fork and summary handoff are separate.
type CheckpointPreparationRequest struct {
	ID               string
	Source           *Checkpoint
	Receipt          CheckpointDurabilityReceipt
	AllowUnconfirmed bool
	Bindings         []CheckpointBinding
	Policies         []CheckpointPolicyRequirement
	NativeResume     bool
	Limits           CheckpointPreparationLimits
}

// CheckpointPreparationReceipt retains one exact source and normalized request
// identity. Confirming the source later cannot promote this receipt's durability
// or grant native/runtime authority. Its zero value conveys no preparation.
type CheckpointPreparationReceipt struct {
	id, digest string
	source     *Checkpoint
	confirmed  bool
}

func (r CheckpointPreparationReceipt) ID() string            { return r.id }
func (r CheckpointPreparationReceipt) RequestDigest() string { return r.digest }
func (r CheckpointPreparationReceipt) Source() *Checkpoint   { return r.source }
func (r CheckpointPreparationReceipt) Confirmed() bool       { return r.confirmed }

// CheckpointPreparation owns at most one empty paused collaboration. Its zero
// value is ready for Prepare and must not be copied after use. The caller owns
// the returned core's Close; its first successful context governs its lifetime.
// Exact retries return the same core and receipt; another request needs another
// owner. Closing the core never frees this owner for a different source.
type CheckpointPreparation struct {
	mu              sync.Mutex
	core            *Collaboration
	receipt         CheckpointPreparationReceipt
	bindings        []CheckpointBinding
	reservation     *CheckpointReservation
	readLimits      checkpointReadLimits // normalized caller-owned source ceilings
	configuration   *CheckpointRecoveryConfiguration
	resume          *checkpointResumeAttempt
	recoveryOptions collaborationOptions
}

type checkpointBindingIdentity struct{ Participant, SourceAgentID, AgentID string }
type checkpointPreparationIdentity struct {
	Configuration               string `json:",omitempty"`
	ID, ArtifactDigest          string
	Confirmed, AllowUnconfirmed bool
	Bindings                    []checkpointBindingIdentity
	Policies                    []CheckpointPolicyRequirement
	Limits                      CheckpointPreparationLimits
}

// Prepare validates source format, full history, exact durability identity and
// bounded request descriptions before allocating the existing paused core. It
// never starts/attaches agents, consumes input, calls capability/policy backends,
// executes stored content, reserves money or restores work. Matching supplied
// policy identities cannot reinstall old state. Candidate reservation, current
// callable authority and atomic activation require later explicit operations.
func (p *CheckpointPreparation) Prepare(ctx context.Context, request CheckpointPreparationRequest) (*Collaboration, CheckpointPreparationReceipt, error) {
	return p.prepare(ctx, request, nil)
}

func (p *CheckpointPreparation) prepare(ctx context.Context, request CheckpointPreparationRequest, configuration *CheckpointRecoveryConfiguration) (*Collaboration, CheckpointPreparationReceipt, error) {
	fail := func(err error) (*Collaboration, CheckpointPreparationReceipt, error) {
		return nil, CheckpointPreparationReceipt{}, err
	}
	if p == nil || ctx == nil || !checkpointRecordLabel(request.ID) || request.Source == nil || request.Source.candidate == nil {
		return fail(checkpointFailure(errCheckpointInvalid, "preparation_request", nil))
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	l := request.Limits
	if l.MaxBindings < 0 || l.MaxBindings > 1024 || l.MaxRequestBytes < 0 || l.MaxRequestBytes > 16<<20 {
		return fail(checkpointFailure(errCheckpointInvalid, "preparation_limits", nil))
	}
	if l.MaxBindings == 0 {
		l.MaxBindings = 32
	}
	if l.MaxRequestBytes == 0 {
		l.MaxRequestBytes = 64 << 10
	}
	readLimits, err := checkpointReadLimits(l.ReadLimits).normalized()
	if err != nil {
		return fail(err)
	}
	l.ReadLimits = CheckpointReadLimits(readLimits)
	if len(request.Bindings) > l.MaxBindings || len(request.Policies) > 16 {
		return fail(checkpointFailure(errCheckpointLimit, "preparation_entries", nil))
	}
	// Reuse the actual D1 reader with preparation-owned limits. Even a handle read
	// under more generous limits must fit this operation's independent ceilings.
	source, err := ReadCheckpoint(bytes.NewReader(request.Source.candidate.bytes), l.ReadLimits)
	if err != nil {
		return fail(err)
	}
	if source.ArtifactDigest() != request.Source.ArtifactDigest() {
		return fail(checkpointFailure(errCheckpointConflict, "preparation_source", nil))
	}
	r := request.Receipt
	hasReceipt := r.ArtifactDigest() != ""
	if hasReceipt && (r.ArtifactDigest() != source.ArtifactDigest() || !reflect.DeepEqual(r.Header(), source.Header())) {
		return fail(checkpointFailure(errCheckpointConflict, "preparation_receipt", nil))
	}
	confirmed := hasReceipt && r.Confirmed()
	if !confirmed && !request.AllowUnconfirmed {
		return fail(checkpointFailure(errCheckpointUnconfirmed, "preparation_source", nil))
	}
	d, err := checkpointDecodeDocumentData(source.candidate.envelope.Payload, readLimits)
	if err != nil {
		return fail(err)
	}
	policies, err := checkpointNormalizeRequirements(request.Policies)
	if err != nil {
		return fail(err)
	}
	available := make(map[string]CheckpointPolicyRequirement, len(policies))
	for _, policy := range policies {
		available[policy.Kind] = policy
	}
	participants := map[string]string{}
	requiredPolicies := map[string]bool{}
	sourceRequirements := map[string]checkpointSemanticRequirement{}
	for _, row := range d.Records {
		if row.Genesis != nil {
			for _, ref := range row.Genesis.RequiredPolicies {
				requiredPolicies[ref.ID] = true
			}
		}
		if row.Policy != nil && row.Policy.Configuration != nil {
			for _, required := range row.Policy.Configuration.Requirements {
				sourceRequirements[required.Kind] = required
			}
		}
	}
	for _, row := range d.Records {
		if v := row.Participant; v != nil && v.Current && !v.Retired {
			participants[v.Participant] = v.AgentID
		}
		if v := row.Policy; v != nil {
			if v.Configuration != nil {
				for _, required := range v.Configuration.Requirements {
					got := available[required.Kind]
					if required.Identity != "known" || got.HostID != required.HostID || got.Version != required.Version {
						return fail(checkpointFailure(errCheckpointUnsupported, "preparation_policy", nil))
					}
				}
			} else if v.State == "required" || requiredPolicies[row.ID] {
				// The plain historical record has no semantic version. A supplied
				// host ID cannot fill that gap: require the source's known versioned
				// description as well as the matching caller description.
				required := sourceRequirements[v.Kind]
				if v.HostID == "" || required.Identity != "known" || required.HostID != v.HostID || available[v.Kind].HostID != v.HostID {
					return fail(checkpointFailure(errCheckpointUnsupported, "preparation_policy", nil))
				}
			}
		}
	}
	bindings := append([]CheckpointBinding(nil), request.Bindings...)
	sort.Slice(bindings, func(i, j int) bool { return bindings[i].Participant < bindings[j].Participant })
	identity := checkpointPreparationIdentity{ID: request.ID, ArtifactDigest: source.ArtifactDigest(), Confirmed: confirmed, AllowUnconfirmed: request.AllowUnconfirmed, Policies: policies, Limits: l}
	if configuration != nil {
		identity.Configuration = configuration.id
	}
	seen := map[string]bool{}
	for i, binding := range bindings {
		if !checkpointRecordLabel(binding.Participant) || !checkpointRecordLabel(binding.SourceAgentID) || binding.Agent == nil || binding.Agent.c == nil || participants[binding.Participant] != binding.SourceAgentID || i > 0 && bindings[i-1].Participant == binding.Participant || seen[binding.Agent.c.id] {
			return fail(checkpointFailure(errCheckpointInvalid, "preparation_binding", nil))
		}
		seen[binding.Agent.c.id] = true
		identity.Bindings = append(identity.Bindings, checkpointBindingIdentity{binding.Participant, binding.SourceAgentID, binding.Agent.c.id})
	}
	raw, _ := json.Marshal(identity) // Closed SDK-owned scalar fields only.
	if len(raw) > l.MaxRequestBytes {
		return fail(checkpointFailure(errCheckpointLimit, "preparation_request_bytes", nil))
	}
	if request.NativeResume {
		return fail(&Error{Kind: ErrUnsupportedFeature, Operation: "checkpoint_native_resume"})
	}
	digest := checkpointDigest(raw)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.core != nil {
		if p.receipt.digest != digest {
			return fail(checkpointFailure(errCheckpointConflict, "preparation_identity", nil))
		}
		p.core.mu.Lock()
		closed := p.core.stopping || p.core.finished || p.core.context.Err() != nil
		p.core.mu.Unlock()
		if closed {
			return fail(checkpointFailure(errCheckpointClosed, "preparation_core", nil))
		}
		return p.core, p.receipt, nil
	}
	options := collaborationOptions{}
	supervisor := SupervisorOptions{}
	if configuration != nil {
		options = checkpointCopyConfiguration(reflect.ValueOf(configuration.options)).Interface().(collaborationOptions)
		supervisor = configuration.supervisor
		if err := checkpointRecoveryAllocationBounds(&options, &supervisor, d); err != nil {
			return fail(err)
		}
	}
	core, err := newPreparedCollaboration(ctx, options)
	if err != nil {
		return fail(err)
	}
	if configuration != nil {
		core.mu.Lock()
		core.id = d.CollaborationID
		if core.limits != nil {
			core.limits.id = core.id
		}
		err = checkpointRecoverySupervisor(core, d, supervisor)
		if err == nil {
			err = checkpointRecoveryCeilings(core, d)
		}
		p.recoveryOptions = checkpointRecoveryInstalledOptions(core)
		core.mu.Unlock()
		if err != nil {
			_ = core.Close()
			return fail(err)
		}
	}
	p.core, p.bindings, p.readLimits = core, bindings, readLimits
	p.configuration = configuration
	p.receipt = CheckpointPreparationReceipt{id: request.ID, digest: digest, source: source, confirmed: confirmed}
	return core, p.receipt, nil
}
