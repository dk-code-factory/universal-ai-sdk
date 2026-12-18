package agents

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
)

// This immutable host-only plan contains evidence, never executable authority.
// Final activation must recheck the reservation and install ordinary owners.
type checkpointAuthorityPlan struct{ data string }
type checkpointAuthorityEvidence struct {
	Source        checkpointStateDocument
	Configuration checkpointOwnerConfiguration
	Recipes       *checkpointInstalledRecipes
	Visibility    *checkpointCurrentVisibility
	Groups        []checkpointGroupRecord
	Fresh         []checkpointFreshAuthority
	Revoked       []checkpointAuthorityRetirement
	Routes        []checkpointRecoveryRoute
}
type checkpointCurrentVisibility struct {
	Metadata, Groups []checkpointVisibilityRule
	SelfUpdates      []checkpointSelfEnvelope
}
type checkpointVisibilityRule struct {
	Name string
	Rule ParticipantVisibility
}
type checkpointSelfEnvelope struct {
	Participant       string
	Keys              []string
	AllowDelete       bool
	MaxUses, MaxBytes uint64
	Lifetime          int64
}
type checkpointFreshAuthority struct {
	Participant, SourceAgentID, AgentID, Role string
	GrantRevision                             uint64
	Operations                                []checkpointFreshOperation
}
type checkpointFreshOperation struct {
	Name         string
	Granted      bool
	Scope        *HostAccessScope // still needs a new work-scoped access grant
	SchemaDigest string
}
type checkpointAuthorityRetirement struct {
	Source      checkpointReference
	Disposition string
}
type checkpointRecoveryRoute struct {
	Record          checkpointReference
	JournalSequence uint64
	ID, Disposition string
	Delivery        checkpointDeliveryRecord
}

func (p checkpointAuthorityPlan) snapshot() (checkpointAuthorityEvidence, error) {
	var v checkpointAuthorityEvidence
	if p.data == "" || json.Unmarshal([]byte(p.data), &v) != nil {
		return v, checkpointFailure(errCheckpointInvalid, "authority_plan", nil)
	}
	return v, nil
}

// Current implementations are normalized by the common allocation path. No
// intake, stored callback, factory, report, summary or native turn is executed.
// Only a fully validated, still-held complete candidate reservation may stage.
func (r *CheckpointReservation) stageAuthority(ctx context.Context, options collaborationOptions, identities []CheckpointPolicyRequirement) (checkpointAuthorityPlan, error) {
	fail := func(err error) (checkpointAuthorityPlan, error) { return checkpointAuthorityPlan{}, err }
	if err := r.Wait(ctx); err != nil {
		return fail(err)
	}
	policies, err := checkpointNormalizeRequirements(identities)
	if err != nil {
		return fail(err)
	}
	p := r.owner
	p.mu.Lock()
	source, limits := p.receipt.source, p.readLimits
	p.mu.Unlock()
	d, err := checkpointDecodeDocument(source.candidate.envelope.Payload, limits)
	if err != nil {
		return fail(err)
	}
	// The temporary owner uses real installed built-ins and caller implementations;
	// validation-only recipe placeholders are never installed as implementations.
	current, err := newPreparedCollaboration(ctx, options)
	if err != nil {
		return fail(err)
	}
	defer current.Close()
	current.mu.Lock()
	defer current.mu.Unlock()
	configuration, err := current.checkpointConfiguration(policies)
	if err != nil {
		return fail(checkpointFailure(errCheckpointUnsupported, "authority_implementation", err))
	}
	recipes, err := current.checkpointRecipes(d.Content)
	if err != nil {
		return fail(err)
	}
	v := checkpointAuthorityEvidence{Source: d, Configuration: configuration, Recipes: recipes}
	if policy := current.participantPolicyLocked(); policy != nil {
		v.Visibility = &checkpointCurrentVisibility{}
		project := func(rules map[string]ParticipantVisibility) []checkpointVisibilityRule {
			var out []checkpointVisibilityRule
			for key, rule := range rules {
				out = append(out, checkpointVisibilityRule{key, rule})
			}
			sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
			return out
		}
		v.Visibility.Metadata = project(policy.options.MetadataVisibility)
		v.Visibility.Groups = project(policy.options.GroupVisibility)
		for alias, envelope := range policy.options.SelfUpdates {
			v.Visibility.SelfUpdates = append(v.Visibility.SelfUpdates, checkpointSelfEnvelope{alias, envelope.Keys, envelope.AllowDelete, uint64(envelope.MaxUses), uint64(envelope.MaxValueBytes), int64(envelope.MaxLifetime)})
		}
		sort.Slice(v.Visibility.SelfUpdates, func(i, j int) bool {
			return v.Visibility.SelfUpdates[i].Participant < v.Visibility.SelfUpdates[j].Participant
		})
	}
	if current.peers != nil {
		for name, aliases := range current.peers.groups {
			v.Groups = append(v.Groups, checkpointGroupRecord{Name: name, Participants: aliases})
		}
		sort.Slice(v.Groups, func(i, j int) bool { return v.Groups[i].Name < v.Groups[j].Name })
	}
	available := map[string]checkpointSemanticRequirement{}
	for _, q := range configuration.Requirements {
		if q.Identity != "known" {
			return fail(checkpointFailure(errCheckpointUnsupported, "authority_current_semantics", nil))
		}
		available[q.Kind] = q
	}
	route := func(id string, delivery checkpointDeliveryRecord) checkpointRecoveryRoute {
		state := "superseded"
		if delivery.Settled {
			state = "history"
		} else if delivery.Claimed || checkpointOneOf(delivery.State, "dispatching", "running") {
			state = "unresolved"
		}
		return checkpointRecoveryRoute{ID: id, Disposition: state, Delivery: delivery}
	}
	routes := map[string]checkpointRecoveryRoute{}
	hasRecipes := false
	validate := func(row checkpointStateRecord) error {
		if c := row.Policy; c != nil && c.Configuration != nil {
			hasRecipes = hasRecipes || c.Configuration.Recipes != nil
			for _, cap := range c.Configuration.Capacities {
				if cap.Kind == "coordinator.requests" && current.coordinator == nil {
					return checkpointFailure(errCheckpointUnsupported, "authority_coordinator", nil)
				}
			}
			// Terminal history also requires its original interpretation, even when
			// the corresponding callback has no pending future invocation.
			for _, q := range c.Configuration.Requirements {
				got := available[q.Kind]
				if q.Identity != "known" || got.Identity != "known" || got.HostID != q.HostID || got.Version != q.Version {
					return checkpointFailure(errCheckpointUnsupported, "authority_semantics", nil)
				}
			}
			old, now := c.Configuration.Recipes, recipes
			if old != nil {
				copyOld := *old
				copyOld.Revision = checkpointOwnerRevision{}
				if now == nil {
					return checkpointFailure(errCheckpointUnsupported, "authority_recipe", nil)
				}
				copyNow := *now
				copyNow.Revision = checkpointOwnerRevision{}
				if !reflect.DeepEqual(copyOld, copyNow) {
					return checkpointFailure(errCheckpointUnsupported, "authority_recipe", nil)
				}
			} else if now != nil {
				return checkpointFailure(errCheckpointUnsupported, "authority_recipe", nil)
			}
		} else if c != nil && checkpointPolicyKind(c.Kind) && c.NeedsRebind {
			got := available[c.Kind]
			if c.HostID == "" || got.Identity != "known" || got.HostID != c.HostID {
				return checkpointFailure(errCheckpointUnsupported, "authority_policy", nil)
			}
		}
		return nil
	}
	for _, record := range d.Journal.Records {
		if event := record.DeliveryEvent; event != nil {
			staged := route(event.ID, event.Delivery)
			staged.JournalSequence = record.Sequence
			routes[event.ID] = staged
		}
		for _, change := range record.Changes {
			if err := validate(*change.After); err != nil {
				return fail(err)
			}
		}
	}
	for _, row := range d.Records {
		if profile := row.Profile; profile != nil && (!hasRecipes || recipes == nil || profile.Kind == "room" && recipes.Room == nil || checkpointOneOf(profile.Kind, "connection", "review_revise") && recipes.Connection == nil || len(profile.Kind) >= 9 && profile.Kind[:9] == "pipeline_" && recipes.Pipeline == nil) {
			return fail(checkpointFailure(errCheckpointUnsupported, "authority_profile", nil))
		}
		ref := checkpointReference{row.Kind, row.ID, row.Version}
		if row.Grant != nil {
			v.Revoked = append(v.Revoked, checkpointAuthorityRetirement{ref, "revoked"})
		}
		if delivery := row.Delivery; delivery != nil {
			staged := route(row.ID, *delivery)
			staged.Record = ref
			if prior, exists := routes[row.ID]; exists && !reflect.DeepEqual(prior.Delivery, *delivery) {
				return fail(checkpointFailure(errCheckpointConflict, "authority_route", nil))
			} else if !exists {
				routes[row.ID] = staged
			}
		}
	}
	for _, staged := range routes {
		v.Routes = append(v.Routes, staged)
	}
	sort.Slice(v.Routes, func(i, j int) bool { return v.Routes[i].ID < v.Routes[j].ID })
	// Existing preparation/controller locks protect the actual prepared catalogs.
	// No old operation grant, access permit, alias or model label supplies a bit.
	p.mu.Lock()
	h := p.core
	h.mu.Lock()
	for _, c := range r.controllers {
		c.mu.Lock()
	}
	defer func() {
		for i := len(r.controllers) - 1; i >= 0; i-- {
			r.controllers[i].mu.Unlock()
		}
		h.mu.Unlock()
		p.mu.Unlock()
	}()
	if err := r.authorityCurrentLocked(ctx); err != nil {
		return fail(err)
	}
	supervisors := 0
	for _, candidate := range r.view.Candidates {
		if candidate.Role == "supervisor" {
			supervisors++
		}
		fresh := checkpointFreshAuthority{Participant: candidate.Participant, SourceAgentID: candidate.SourceAgentID, AgentID: candidate.AgentID, Role: candidate.Role, GrantRevision: candidate.CurrentGrantRevision}
		state := candidate.Agent.c.collaborationTools
		if state != nil && candidate.Role == "participant" {
			for name, operation := range state.catalog.operations {
				definition := operation.definition
				if definition.Execute == nil {
					return fail(checkpointFailure(errCheckpointUnsupported, "authority_operation", nil))
				}
				// Constructor-normalized JSON schema has no caller serializer.
				raw, err := json.Marshal(definition.InputSchema)
				if err != nil {
					return fail(checkpointFailure(errCheckpointInvalid, "authority_schema", nil))
				}
				fresh.Operations = append(fresh.Operations, checkpointFreshOperation{Name: name, Granted: state.grants[name], Scope: definition.scope, SchemaDigest: checkpointDigest(raw)})
			}
			sort.Slice(fresh.Operations, func(i, j int) bool { return fresh.Operations[i].Name < fresh.Operations[j].Name })
		}
		v.Fresh = append(v.Fresh, fresh)
	}
	if supervisors > 1 || supervisors != 0 && (current.coordinator == nil || current.coordinator.options.Decisions != nil) || supervisors == 0 && current.coordinator != nil && current.coordinator.options.Decisions == nil {
		return fail(checkpointFailure(errCheckpointUnsupported, "authority_consumer", nil))
	}
	// A finite copy budget precedes serialization of this closed data-only DTO.
	budget := min(uint64(limits.MaxBytes)*8, limits.MaxValidationBytes, 1<<30)
	copy, err := checkpointCopyData(v, budget)
	if err != nil {
		return fail(err)
	}
	raw, err := json.Marshal(copy)
	if err != nil || uint64(len(raw)) > budget {
		return fail(checkpointFailure(errCheckpointLimit, "authority_bytes", nil))
	}
	return checkpointAuthorityPlan{data: string(raw)}, nil
}

// Caller holds owner.mu, h.mu and the reservation's sorted controller locks.
func (r *CheckpointReservation) authorityCurrentLocked(ctx context.Context) error {
	h := r.owner.core
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.context.Err(); err != nil {
		return err
	}
	if r.err != nil || !r.held || !h.prepared || h.stopping || h.finished || h.context.Err() != nil || r.readset != h.reservationReadsetLocked() || len(h.leases) != 0 || h.supervisor != nil || len(h.work) != 0 {
		return checkpointFailure(errCheckpointConflict, "authority_reservation", nil)
	}
	for i, b := range r.bindings {
		c, read := b.Agent.c, r.candidates[i]
		if !c.forkReserved || c.closed || c.ctx.Err() != nil || c.interruptLost || c.lease != nil || c.membership != nil || c.unfinishedLocked() || len(c.handles) != read.handles || c.collaborationTools != read.state || read.state != nil && (read.state.catalog != read.catalog || read.state.grantRevision != read.grant || !h.toolsReadyLocked(c, b.Participant)) {
			return checkpointFailure(errCheckpointConflict, "authority_candidate", nil)
		}
	}
	return nil
}

type checkpointAuthorityView struct {
	Metadata []checkpointMetadataRecord
	Groups   []checkpointGroupRecord
}

// Audience must be an exact fresh participant instance or the host's coordinator
// audience. Full Source and historical grants remain privileged host evidence.
func (p checkpointAuthorityPlan) view(a participantAudience) (checkpointAuthorityView, error) {
	v, err := p.snapshot()
	if err != nil {
		return checkpointAuthorityView{}, err
	}
	valid := a.coordinator
	for _, f := range v.Fresh {
		valid = valid || f.Role == "participant" && f.Participant == a.alias && f.AgentID == a.agentID
	}
	if !valid {
		return checkpointAuthorityView{}, ErrParticipantPolicy
	}
	visible := func(policy ParticipantVisibility, owner string) bool {
		groups := map[string][]string{}
		for _, group := range v.Groups {
			groups[group.Name] = group.Participants
		}
		return participantVisibilityAllows(policy, owner, a, groups)
	}
	rule := func(rules []checkpointVisibilityRule, name string) ParticipantVisibility {
		for _, r := range rules {
			if r.Name == name {
				return r.Rule
			}
		}
		return ParticipantVisibility{}
	}
	out := checkpointAuthorityView{}
	for _, row := range v.Source.Records {
		if m := row.Metadata; m != nil {
			copy := *m
			copy.Values.Metadata = nil
			if m.Values.State == "included" {
				for _, item := range m.Values.Metadata {
					if v.Visibility == nil || visible(rule(v.Visibility.Metadata, item.Key), m.Participant) {
						copy.Values.Metadata = append(copy.Values.Metadata, item)
					}
				}
				if len(copy.Values.Metadata) == 0 {
					continue
				}
			}
			out.Metadata = append(out.Metadata, copy) // omitted stays explicitly omitted
		}
		if g := row.Group; g != nil && (v.Visibility == nil || visible(rule(v.Visibility.Groups, g.Name), "")) {
			out.Groups = append(out.Groups, *g)
		}
	}
	return out, nil
}
