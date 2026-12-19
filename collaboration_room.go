package agents

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"
	"time"
)

var (
	ErrRoomConfiguration = typed(ErrOwnershipConflict, "invalid room configuration")
	ErrRoomNotReady      = typed(ErrUnavailable, "room requirements are not ready")
)

// RoomParticipantRequirement declares a required stable alias. Empty Operations
// requires the standard peer, coordinate, participant and work protocol catalog.
// Operations are installed before startup and remain subject to current grants.
type RoomParticipantRequirement struct {
	Participant string
	Operations  []string
}

// CollaborationRoomOptions installs an immutable admission profile on the common
// engine. Only AssignedWork is permitted: native answers never finalize room work.
// Required and Groups are bounded by MaxParticipants; groups reference required
// aliases and are initially installed before attachment. Later changes belong to
// the common host/C3 group owner. Zero run bounds select a persistent room; a
// bounded profile requires both positive MaxAdmittedWork and MaxElapsed.
type CollaborationRoomOptions struct {
	Required        []RoomParticipantRequirement
	Groups          []PeerGroup
	MaxAdmittedWork int
	MaxElapsed      time.Duration
}

type RoomRequirementFailure struct{ Participant, Requirement, Reason string }

// RoomSnapshot is privileged copied host diagnostics, not model authority.
// Ready describes structural readiness, not whether a code port has a receiver.
// IntakeSealed leaves admitted work active until host status AND actual settlement.
type RoomSnapshot struct {
	Ready                         bool
	Revision                      CoordinatorRevision
	Missing                       []RoomRequirementFailure
	Required                      []RoomParticipantRequirement
	MaxAdmittedWork, AcceptedWork int
	MaxElapsed                    time.Duration
	StartedAt, Deadline           time.Time
	IntakeSealed                  bool
	StopReason                    string
}

type collaborationRoom struct {
	options           CollaborationRoomOptions
	started, deadline time.Time
	accepted          int
	reason            string
}

// RoomOperations returns fresh copies of the standard fixed room protocol.
// Install the same catalog for either prebound tools or a generic bridge.
func RoomOperations() []CollaborationOperation {
	return []CollaborationOperation{CollaborationPeerOperation(), CollaborationCoordinatorOperation(), CollaborationParticipantOperation(), CollaborationWorkOperation(), CollaborationReplacementOperation()}
}

// Keep the normalized reference schemas private. Public operation factories
// still return fresh definitions; installed catalogs are checked on every read.
var roomCanonicalOperations = sync.OnceValue(func() map[string]CollaborationOperation {
	canonical := make(map[string]CollaborationOperation)
	for _, op := range ConnectionOperations() {
		op.InputSchema = clone(op.InputSchema)
		canonical[op.Name] = op
	}
	return canonical
})

// Canonical and installed schemas are private JSON round-trip copies. Compare
// their acyclic JSON values without reflection's cycle-tracking allocations.
func roomSchemaEqual(a, b any) bool {
	switch a := a.(type) {
	case map[string]any:
		other, ok := b.(map[string]any)
		if !ok || (a == nil) != (other == nil) || len(a) != len(other) {
			return false
		}
		for key, value := range a {
			if otherValue, ok := other[key]; !ok || !roomSchemaEqual(value, otherValue) {
				return false
			}
		}
		return true
	case []any:
		other, ok := b.([]any)
		if !ok || (a == nil) != (other == nil) || len(a) != len(other) {
			return false
		}
		for i, value := range a {
			if !roomSchemaEqual(value, other[i]) {
				return false
			}
		}
		return true
	case string:
		other, ok := b.(string)
		return ok && a == other
	case float64:
		other, ok := b.(float64)
		return ok && a == other
	case bool:
		other, ok := b.(bool)
		return ok && a == other
	default:
		return reflect.DeepEqual(a, b)
	}
}

func normalizeRoomOptions(o *CollaborationOptions) error {
	if o.Room == nil {
		return nil
	}
	if o.Work != nil {
		return ErrRoomConfiguration
	}
	r := *o.Room
	if len(r.Required) == 0 || len(r.Required) > o.MaxParticipants || len(r.Groups) > o.MaxParticipants || r.MaxAdmittedWork < 0 || r.MaxElapsed < 0 || (r.MaxAdmittedWork == 0) != (r.MaxElapsed == 0) || r.MaxAdmittedWork > o.MaxWork {
		return ErrRoomConfiguration
	}
	r.Required = append([]RoomParticipantRequirement(nil), r.Required...)
	seen := map[string]bool{}
	for i := range r.Required {
		p := &r.Required[i]
		if !peerName(p.Participant) || seen[p.Participant] || len(p.Operations) > 6 {
			return ErrRoomConfiguration
		}
		seen[p.Participant] = true
		p.Operations = append([]string(nil), p.Operations...)
		if len(p.Operations) == 0 {
			p.Operations = []string{"coordinate", "participant", "peer", "work"}
		}
		sort.Strings(p.Operations)
		for j, name := range p.Operations {
			if name != "coordinate" && name != "participant" && name != "peer" && name != "work" && name != "replace" && !(name == "review_revise" && o.Connection != nil && o.Connection.ReviewRevise != nil) || j > 0 && p.Operations[j-1] == name {
				return ErrRoomConfiguration
			}
		}
	}
	sort.Slice(r.Required, func(i, j int) bool { return r.Required[i].Participant < r.Required[j].Participant })
	r.Groups = append([]PeerGroup(nil), r.Groups...)
	groups := map[string]bool{}
	maxRecipients := 32
	if o.Peers != nil && o.Peers.MaxRecipients > 0 {
		maxRecipients = o.Peers.MaxRecipients
	}
	for i := range r.Groups {
		g := &r.Groups[i]
		if !peerName(g.Name) || groups[g.Name] {
			return ErrRoomConfiguration
		}
		groups[g.Name] = true
		aliases, err := peerAliases(g.Participants, maxRecipients)
		if err != nil || len(aliases) == 0 {
			return ErrRoomConfiguration
		}
		for _, alias := range aliases {
			if !seen[alias] {
				return ErrRoomConfiguration
			}
		}
		g.Participants = aliases
	}
	o.Room = &r
	if o.Limits == nil {
		o.Limits = &CollaborationLimits{}
	}
	if o.Delivery == nil {
		o.Delivery = &WorkDeliveryOptions{}
	}
	if o.Peers == nil {
		o.Peers = &PeerOptions{}
	}
	if o.AssignedWork == nil {
		o.AssignedWork = &AssignedWorkOptions{}
	}
	if o.Coordinator != nil && o.Participants == nil {
		o.Participants = &ParticipantOptions{}
	}
	return nil
}

func (h *Collaboration) initRoom() error {
	if h.options.Room == nil {
		return nil
	}
	r := &collaborationRoom{options: *h.options.Room, started: h.limitClock.Now()}
	if r.options.MaxElapsed > 0 {
		var err error
		r.deadline, err = limitDeadline(r.started, r.options.MaxElapsed)
		if err != nil {
			return errors.Join(ErrRoomConfiguration, err)
		}
	}
	h.room = r
	for _, g := range r.options.Groups {
		h.peers.groups[g.Name] = append([]string(nil), g.Participants...)
		h.peers.groupRevision++
	}
	return nil
}

// Only intake changes. Already admitted protocol operations still use their
// exact work, lease, grants, role epochs, deadlines and terminal-state checks.
func (h *Collaboration) sealIntakeLocked(reason string) {
	if h.accepting {
		h.checkpointLifecycleLocked("sealed", "completed", false, false, nil)
	}
	h.accepting = false
	if h.room != nil && h.room.reason == "" {
		h.room.reason = reason
	}
	h.signal()
}

// Room intake sealing drains admitted protocol work. Legacy profiles preserve
// their established rejection after input closure. Both reject lifecycle stop.
func (h *Collaboration) protocolStoppedLocked() bool {
	return h.prepared || h.stopping || h.finished || (!h.accepting && h.room == nil)
}

// Stop requests common cancellation without waiting for callbacks/native tasks.
// Close additionally waits for actual settlement. Neither closes borrowed Agents.
func (h *Collaboration) Stop() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.finished {
		h.stopLocked(nil)
	}
	return h.err
}
func (h *Collaboration) advanceRoomLocked() {
	if h.room != nil && !h.stopping && !h.room.deadline.IsZero() && !h.limitClock.Now().Before(h.room.deadline) {
		h.room.reason = "max_elapsed"
		h.stopLocked(context.DeadlineExceeded)
	}
}
func (h *Collaboration) roomCommittedLocked() {
	if h.room == nil {
		return
	}
	h.room.accepted++
	if h.room.options.MaxAdmittedWork > 0 && h.room.accepted >= h.room.options.MaxAdmittedWork {
		h.sealIntakeLocked("max_admitted_work")
	}
}

// h.mu precedes a bounded complete controller read set in AgentID order.
// No caller code is invoked. The returned release must run before any stop path.
// The manual clock mutex orders the final admission commit against Advance.
func (h *Collaboration) roomReadinessLocked(input *AssignedWork) (func(), []RoomRequirementFailure) {
	if h.room == nil {
		return func() {}, nil
	}
	controllers := map[string]*controller{}
	for _, lease := range h.leases {
		controllers[lease.agent.c.id] = lease.agent.c
	}
	if s := h.supervisor; s != nil && s.attached {
		controllers[s.lease.agent.c.id] = s.lease.agent.c
	}
	ids := make([]string, 0, len(controllers))
	for id := range controllers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		controllers[id].mu.Lock()
	}
	if h.limitManual != nil {
		h.limitManual.mu.Lock()
	}
	release := func() {
		if h.limitManual != nil {
			h.limitManual.mu.Unlock()
		}
		for i := len(ids) - 1; i >= 0; i-- {
			controllers[ids[i]].mu.Unlock()
		}
	}
	var missing []RoomRequirementFailure
	add := func(alias, requirement, reason string) {
		missing = append(missing, RoomRequirementFailure{alias, requirement, reason})
	}
	if h.stopping || h.finished || h.context.Err() != nil {
		add("", "lifecycle", "stopped")
	}
	now := time.Now()
	if h.limitManual != nil {
		now = h.limitManual.now
	}
	if !h.room.deadline.IsZero() && !now.Before(h.room.deadline) {
		add("", "deadline", "expired")
	}
	if !h.hasAssignedStatusPolicy() {
		add("", "status_policy", "missing")
	}
	if h.coordinator == nil || h.coordinator.closed {
		add("", "coordinator", "unavailable")
	} else if h.coordinator.options.Decisions == nil {
		if h.supervisor == nil || !h.supervisorLeaseValidLocked(h.supervisor.lease) {
			add("", "coordinator", "unregistered")
		}
	}
	if h.participantPolicyLocked() == nil {
		add("", "participant_policy", "missing")
	}
	requirements := map[string]map[string]bool{}
	for _, p := range h.room.options.Required {
		requirements[p.Participant] = map[string]bool{}
		for _, op := range p.Operations {
			requirements[p.Participant][op] = true
		}
	}
	if input != nil {
		for _, a := range input.Assignments {
			aliases := []string{a.Participant}
			if a.Claimable {
				aliases = a.Candidates
			}
			for _, alias := range aliases {
				if requirements[alias] == nil {
					requirements[alias] = map[string]bool{}
				}
				requirements[alias]["work"] = true
			}
		}
	}
	for _, g := range h.room.options.Groups {
		members := h.peers.groups[g.Name]
		if len(members) == 0 {
			add("", "group", "missing")
			continue
		}
		for _, alias := range members {
			if requirements[alias] == nil {
				requirements[alias] = map[string]bool{}
			}
		}
	}
	canonical := roomCanonicalOperations()
	aliases := make([]string, 0, len(requirements))
	for alias := range requirements {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	for _, alias := range aliases {
		lease := h.leases[alias]
		if lease == nil {
			add(alias, "participant", "missing")
			continue
		}
		c := lease.agent.c
		state := c.collaborationTools
		if c.closed || c.ctx.Err() != nil || c.lease != h || c.membership != lease || lease.context.Err() != nil || state == nil || state.handle != h || state.participant != alias || c.forkReserved {
			add(alias, "binding", "unavailable")
			continue
		}
		ops := make([]string, 0, len(requirements[alias]))
		for op := range requirements[alias] {
			ops = append(ops, op)
		}
		sort.Strings(ops)
		for _, name := range ops {
			op, ok := state.catalog.operations[name]
			expected := canonical[name]
			if !ok || !op.definition.protocolOwned() || reflect.ValueOf(op.definition.Execute).Pointer() != reflect.ValueOf(expected.Execute).Pointer() || !roomSchemaEqual(op.definition.InputSchema, expected.InputSchema) || !state.grants[name] {
				add(alias, name, "not_authorized")
			}
		}
	}
	if h.pipelineReadinessLocked(input) != nil {
		add("", "pipeline", "schema_or_shape")
	}
	return release, missing
}
func (h *Collaboration) roomAdmissionLocked(input *AssignedWork) (func(), error) {
	release, missing := h.roomReadinessLocked(input)
	if len(missing) > 0 {
		return release, ErrRoomNotReady
	}
	return release, nil
}
func (h *Collaboration) roomSnapshotLocked() *RoomSnapshot {
	if h.room == nil {
		return nil
	}
	r := h.room
	revision := h.assignedRoomRevisionLocked()
	release, missing := h.roomReadinessLocked(nil)
	release()
	s := &RoomSnapshot{Ready: len(missing) == 0, Revision: revision, Missing: missing, Required: append([]RoomParticipantRequirement(nil), r.options.Required...), MaxAdmittedWork: r.options.MaxAdmittedWork, AcceptedWork: r.accepted, MaxElapsed: r.options.MaxElapsed, StartedAt: r.started, Deadline: r.deadline, IntakeSealed: !h.accepting, StopReason: r.reason}
	for i := range s.Required {
		s.Required[i].Operations = append([]string(nil), s.Required[i].Operations...)
	}
	return s
}

// Only provisional pre-publication W4 records can be rolled back.
func (h *Collaboration) rollbackRoomLivenessLocked(w *collaborationWork) {
	if h.liveness == nil {
		return
	}
	kept := h.liveness.rows[:0]
	for _, r := range h.liveness.rows {
		if r.key.work == w {
			delete(h.liveness.byKey, r.key)
		} else {
			kept = append(kept, r)
		}
	}
	h.liveness.rows = kept
}
