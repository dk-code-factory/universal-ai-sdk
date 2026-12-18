package agents

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Capability rows retain original SDK identity and owner epochs, never callable
// operations, contexts, policy functions or native definitions.
func checkpointOperation(alias string, lease *collaborationLease, revision uint64, grants map[string]bool, state string) checkpointStateRecord {
	operations := make([]string, 0, len(grants))
	for name, enabled := range grants {
		if enabled {
			operations = append(operations, name)
		}
	}
	sort.Strings(operations)
	v := checkpointGrantRecord{ID: lease.agent.c.id, Kind: "operation", Participant: alias, AgentID: lease.agent.c.id, LeaseRevision: lease.revision, GrantRevision: revision, Operations: operations, State: state, NeedsRebind: true}
	return checkpointStateRecord{Kind: "grant", ID: "operations-" + v.ID, Grant: &v}
}
func checkpointAccess(g *participantAccessGrant) (checkpointStateRecord, error) {
	v, err := checkpointProjectGrant(g.row)
	if err != nil {
		return checkpointStateRecord{}, err
	}
	v.ID, v.LeaseRevision, v.GrantRevision, v.PolicyRevision = g.row.ID, g.lease.revision, g.grantRevision, g.policy
	return checkpointStateRecord{Kind: "grant", ID: g.row.ID, Grant: &v}, nil
}
func checkpointPermit(s *participantSelfPermit) (checkpointStateRecord, error) {
	stamp, err := checkpointTime(s.row.ExpiresAt)
	if err != nil {
		return checkpointStateRecord{}, err
	}
	v := checkpointGrantRecord{ID: s.row.ID, RequestID: s.row.RequestID, Participant: s.row.Participant, AgentID: s.row.AgentID, WorkID: s.row.WorkID, Kind: "self_update", Keys: slices.Clone(s.row.Keys), Remaining: uint64(s.row.Remaining), AllowDelete: s.row.AllowDelete, ExpiresAt: stamp, State: s.row.State, LeaseRevision: s.lease.revision, PolicyRevision: s.policy, NeedsRebind: true}
	return checkpointStateRecord{Kind: "grant", ID: s.row.ID, Grant: &v}, nil
}

// All fallible projections and admissions occur on detached containers. Caller
// holds h.mu and every controller needed by its original final read set.
func (h *Collaboration) checkpointCapabilityBatchLocked(build func(*Collaboration) error, extra ...uint64) error {
	if h.journal == nil {
		return nil
	}
	cut, err := h.checkpointPrepareCapabilityBatchLocked(build, extra...)
	if err != nil {
		return err
	}
	cut.commit()
	return nil
}

type checkpointCapabilityCut struct {
	h      *Collaboration
	batch  *checkpointJournalBatch
	owners checkpointRuntimeOwners
}

func (c *checkpointCapabilityCut) install() { *c.h.checkpointOwners = c.owners }
func (c *checkpointCapabilityCut) commit()  { c.install(); c.batch.commit() }
func (h *Collaboration) checkpointPrepareCapabilityBatchLocked(build func(*Collaboration) error, extra ...uint64) (_ *checkpointCapabilityCut, err error) {
	return h.checkpointPrepareCapabilityCreditLocked(build, nil, extra...)
}
func (h *Collaboration) checkpointPrepareCapabilityCreditLocked(build func(*Collaboration) error, credit []checkpointValidationCredit, extra ...uint64) (_ *checkpointCapabilityCut, err error) {
	b, err := h.journal.beginBatch(credit...)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			b.abort()
		}
	}()
	for _, cost := range extra {
		if err = b.charge(cost); err != nil {
			return nil, err
		}
	}
	if err = b.charge(uint64(len(h.checkpointOwners.members)+len(h.checkpointOwners.works)+len(h.checkpointOwners.capabilities)) * 1024); err != nil {
		return nil, err
	}
	owners := *h.checkpointOwners
	owners.native = maps.Clone(owners.native)
	owners.metadataUnknown = maps.Clone(owners.metadataUnknown)
	owners.limitWorks = maps.Clone(owners.limitWorks)
	owners.members, owners.works, owners.capabilities = maps.Clone(owners.members), maps.Clone(owners.works), maps.Clone(owners.capabilities)
	shadow := &Collaboration{journal: b.draft, checkpointOwners: &owners, leases: h.leases, membershipRevision: h.membershipRevision, peers: h.peers}
	if err = build(shadow); err != nil {
		return nil, err
	}
	return &checkpointCapabilityCut{h, b, owners}, nil
}

func (h *Collaboration) checkpointCapabilityRowLocked(row checkpointStateRecord, terminal, use bool) error {
	if h.journal == nil {
		return nil
	}
	owners := h.checkpointOwners
	key := row.ID
	if row.Grant == nil {
		key = row.Kind + ":" + row.ID
	}
	old, exists := owners.capabilities[key]
	if exists && row.Grant == nil && !terminal && reflect.DeepEqual(old.row, row) {
		return nil
	}
	if exists && old.row.Grant != nil && row.Grant != nil {
		row.Grant.Uses = old.row.Grant.Uses
		if use {
			row.Grant.Uses++
		}
		if old.row.Grant.Kind != "operation" && old.row.Grant.State != "active" && !use {
			return nil
		}
	}
	if exists && row.Grant != nil && old.row.Grant != nil && row.Grant.Kind == "operation" && row.Grant.GrantRevision > old.row.Grant.GrantRevision {
		exists = false
	}
	id := old.reservation
	claim := false
	rows := []checkpointStateRecord{row}
	var member *collaborationLease
	var memberOwner checkpointStateOwner
	if row.Grant != nil && row.Grant.Kind == "operation" && row.Grant.State == "active" {
		for lease, owner := range owners.members {
			if lease.agent.c.id == row.Grant.AgentID && lease.revision == row.Grant.LeaseRevision {
				v := *owner.row.Participant
				v.GrantRevision = row.Grant.GrantRevision
				owner.row.Participant = &v
				rows = append(rows, owner.row)
				member, memberOwner = lease, owner
				break
			}
		}
	}
	if member != nil {
		// Restoring operations can enlarge the original membership terminal too.
		if err := h.checkpointLifetimeFits(memberOwner.row, row); err != nil {
			return err
		}
	}
	// Uses and mutable descriptive rows have independent bounded transactions;
	// an issued capability keeps its protected terminal reservation untouched.
	oneShot := row.Group != nil || row.Metadata != nil && exists && !terminal || row.Grant != nil && (row.Grant.Kind == "operation" || use && !terminal)
	if !exists || oneShot {
		// Pad terminal positions, versions, uses and decision labels. The current
		// remaining allowance bounds later retirement, including unused permits.
		future := row
		if row.Grant != nil {
			v := *row.Grant
			v.State = "reassigned"
			v.Uses = ^uint64(0)
			future.Grant = &v
		}
		if row.Metadata != nil {
			future.Metadata = &checkpointMetadataRecord{Participant: row.Metadata.Participant, Revision: ^uint64(0), Values: row.Metadata.Values}
		}
		future.Version = ^uint64(0)
		position := checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
		probe := checkpointJournalRecord{ID: newID(), TransactionID: newID(), ReservationID: "reservation-18446744073709551615", CapabilityDecisionID: strings.Repeat("x", 256), Owner: "collaboration", Kind: "capability", Mutation: "logical", Disposition: "applied", Terminal: true, Before: position, After: position, Sequence: ^uint64(0), Changes: []checkpointJournalChange{{Before: &future, After: &future}}, Error: checkpointSafeError{Category: "none"}}
		if _, err := checkpointCopyData(probe, h.journal.snapshot.Options.MaxRecordBytes); err != nil {
			return err
		}
		raw, err := json.Marshal(probe)
		if err != nil || uint64(len(raw)) > h.journal.snapshot.Options.MaxRecordBytes {
			return checkpointFailure(errCheckpointLimit, "capability_terminal_bytes", nil)
		}
		var errReserve error
		id, errReserve = h.checkpointReserve("capability", 1, 1, uint64(len(rows)))
		if errReserve != nil {
			return errReserve
		}
		claim = true
	}
	err := h.checkpointCommitLocked(id, "capability", terminal || oneShot, claim, rows...)
	if err != nil {
		if claim {
			_ = h.journal.cancel(id)
		}
		return err
	}
	if member != nil {
		owners.members[member] = memberOwner
	}
	if oneShot && exists {
		id = old.reservation
	}
	owners.capabilities[key] = checkpointStateOwner{id, row}
	if terminal && row.Metadata != nil {
		delete(owners.capabilities, key)
	}
	return nil
}
func (h *Collaboration) checkpointEndCapabilityLocked(id, state string) error {
	owner, ok := h.checkpointOwners.capabilities[id]
	if !ok || owner.row.Grant == nil || owner.row.Grant.State != "active" {
		return nil
	}
	row := owner.row
	v := *row.Grant
	v.State = state
	row.Grant = &v
	return h.checkpointCapabilityRowLocked(row, true, false)
}
func (h *Collaboration) checkpointRevokeLeaseLocked(lease *collaborationLease) error {
	ids := []string{}
	for id, o := range h.checkpointOwners.capabilities {
		if v := o.row.Grant; v != nil && v.AgentID == lease.agent.c.id && v.LeaseRevision == lease.revision && v.Kind != "operation" && v.State == "active" {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := h.checkpointEndCapabilityLocked(id, "revoked"); err != nil {
			return err
		}
	}
	return nil
}
func (h *Collaboration) checkpointEndCapabilityOrFailLocked(id, state string) {
	if h.journal == nil {
		return
	}
	if err := h.checkpointEndCapabilityLocked(id, state); err != nil {
		h.checkpointFailLocked(err)
	}
}
func (h *Collaboration) checkpointMetadataLocked(alias string, values map[string]string, revision uint64, retire ...bool) error {
	terminal := len(retire) != 0 && retire[0]
	if _, exists := h.checkpointOwners.capabilities["metadata:"+alias]; terminal && !exists {
		return nil
	}
	v, err := h.checkpointOwnedMetadata(alias, values)
	if err != nil {
		return err
	}
	return h.checkpointCapabilityRowLocked(checkpointStateRecord{Kind: "metadata", ID: alias, Metadata: &checkpointMetadataRecord{Participant: alias, Revision: revision, Values: v}}, terminal, false)
}
func (h *Collaboration) checkpointOwnedMetadata(alias string, values map[string]string) (checkpointContentValue, error) {
	v, err := checkpointProjectMetadata(h.journal.snapshot.Options.Content, values, true)
	if h.checkpointOwners.metadataUnknown[alias] {
		_, enabled := h.journal.snapshot.Options.Content.category("metadata")
		v.State = "omitted"
		if enabled {
			v.State, v.FieldsOmitted = "included", true
		}
	}
	return v, err
}
func (h *Collaboration) checkpointGroupLocked(name string, aliases []string, revision uint64) error {
	return h.checkpointCapabilityRowLocked(checkpointStateRecord{Kind: "group", ID: name, Group: &checkpointGroupRecord{Name: name, Participants: slices.Clone(aliases), Revision: revision}}, false, false)
}
func (h *Collaboration) checkpointCoordinatorCapabilitiesLocked(r *coordinatorRecord, d CoordinatorDecision, metadata map[string]map[string]string, groups map[string][]string, grantMaps map[string]map[string]bool, newLeases map[string]*collaborationLease, plan participantCommitPlan, workPlan *workEffectsPlan, prepare ...func(*Collaboration) error) (*checkpointCapabilityCut, error) {
	if h.journal == nil {
		return nil, nil
	}
	if len(prepare) == 0 && len(d.Effects.Metadata)+len(d.Effects.Groups)+len(d.Effects.Grants)+len(d.Effects.Membership)+len(d.Effects.Patches)+len(d.Effects.Access)+len(d.Effects.SelfUpdates)+len(workPlan.changes)+len(workPlan.reconciliations) == 0 && r.selfPermit == nil {
		return nil, nil
	}
	credit := []checkpointValidationCredit{}
	if id := h.coordinator.checkpointAudits[d.ID]; id != "" {
		credit = append(credit, checkpointValidationCredit{id: id})
	}
	routing := len(h.peers.routes)
	for _, route := range h.peers.routes {
		routing += len(route.deliveries)
	}
	return h.checkpointPrepareCapabilityCreditLocked(func(s *Collaboration) error {
		s.coordinator = h.coordinator
		s.journal.decisionBatch = &checkpointDecisionBatch{d.ID, uint64(len(s.journal.snapshot.Records)) + 1, strconv.FormatUint(^uint64(0), 10)}
		s.checkpointOwners.decisionID = d.ID
		defer func() { s.checkpointOwners.decisionID = "" }()
		if err := s.checkpointMembershipBatchLocked(d.Effects.Membership, newLeases); err != nil {
			return err
		}
		aliases := map[string]bool{}
		for _, m := range d.Effects.Metadata {
			aliases[m.Participant] = true
			// A full replacement establishes every value; an exact-key patch
			// cannot establish the absence of fields omitted by the source.
			delete(s.checkpointOwners.metadataUnknown, m.Participant)
		}
		for _, p := range d.Effects.Patches {
			aliases[p.Participant] = true
		}
		for _, m := range d.Effects.Membership {
			if m.Detach {
				aliases[m.Participant] = true
			}
		}
		names := make([]string, 0, len(aliases))
		for name := range aliases {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			if err := s.checkpointMetadataLocked(name, metadata[name], h.coordinator.revision+1, slices.ContainsFunc(d.Effects.Membership, func(m CoordinatorMembership) bool { return m.Detach && m.Participant == name })); err != nil {
				return err
			}
		}
		for _, g := range d.Effects.Groups {
			if err := s.checkpointGroupLocked(g.Name, groups[g.Name], h.peers.groupRevision+1); err != nil {
				return err
			}
		}
		for _, m := range d.Effects.Membership {
			if m.Detach {
				if err := s.checkpointRevokeLeaseLocked(h.leases[m.Participant]); err != nil {
					return err
				}
			}
		}
		names = names[:0]
		for name := range grantMaps {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			lease := h.leases[name]
			if lease == nil {
				lease = newLeases[name]
			}
			if err := s.checkpointRevokeLeaseLocked(lease); err != nil {
				return err
			}
			epoch := lease.agent.c.collaborationTools.grantRevision + 1
			if newLeases[name] != nil {
				epoch++
			}
			if err := s.checkpointCapabilityRowLocked(checkpointOperation(name, lease, epoch, grantMaps[name], "active"), false, false); err != nil {
				return err
			}
		}
		for _, change := range workPlan.changes {
			if change.input.Kind == "continue" || change.old.lease == nil {
				continue
			}
			ids := []string{}
			for id, owner := range s.checkpointOwners.capabilities {
				v := owner.row.Grant
				if v != nil && v.Kind != "operation" && v.State == "active" && v.WorkID == change.work.row.WorkID && v.AgentID == change.old.lease.agent.c.id && v.LeaseRevision == change.old.lease.revision {
					ids = append(ids, id)
				}
			}
			sort.Strings(ids)
			for _, id := range ids {
				if err := s.checkpointEndCapabilityLocked(id, "reassigned"); err != nil {
					return err
				}
			}
		}
		if p := h.participantPolicyLocked(); p != nil {
			for _, g := range plan.grants {
				for _, old := range p.grants {
					if old.row.Participant == g.row.Participant && old.row.WorkID == g.row.WorkID && old.row.Operation == g.row.Operation {
						if err := s.checkpointEndCapabilityLocked(old.row.ID, "revoked"); err != nil {
							return err
						}
					}
				}
			}
		}
		for _, g := range plan.grants {
			row, err := checkpointAccess(g)
			if err != nil {
				return err
			}
			if err = s.checkpointCapabilityRowLocked(row, false, false); err != nil {
				return err
			}
		}
		for _, p := range plan.permits {
			row, err := checkpointPermit(p)
			if err != nil {
				return err
			}
			if err = s.checkpointCapabilityRowLocked(row, false, false); err != nil {
				return err
			}
		}
		if p := r.selfPermit; p != nil {
			copy := *p
			copy.row.Remaining--
			if copy.row.Remaining == 0 {
				copy.row.State = "exhausted"
			}
			row, err := checkpointPermit(&copy)
			if err != nil {
				return err
			}
			if err = s.checkpointCapabilityRowLocked(row, copy.row.Remaining == 0, true); err != nil {
				return err
			}
		}
		for _, project := range prepare {
			if err := project(s); err != nil {
				return err
			}
		}
		return nil
	}, credit, uint64(routing+len(workPlan.changes)+len(workPlan.reconciliations))*1024)
}
