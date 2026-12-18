package agents

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"reflect"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"
)

var (
	ErrParticipantPolicy   = typed(ErrOwnershipConflict, "participant operation is unauthorized or stale")
	ErrHostAccess          = typed(ErrOwnershipConflict, "host access is not authorized")
	ErrReplacementRequired = typed(ErrUnsupportedFeature, "requested access requires an explicitly prepared replacement")
)

// ParticipantVisibility is host policy, separate from metadata values. An empty
// value is host-only. Aliases and Groups refer to current approved membership.
// Self applies to the owner of a metadata field, not to all members of a group.
type ParticipantVisibility struct {
	Coordinator, Self, Participants bool
	Aliases, Groups                 []string
}

// RestrictedSelfUpdatePolicy is the maximum delegation host code permits.
// Only exact metadata keys may be delegated. Grants, visibility and membership
// cannot be changed with a self-update permit.
type RestrictedSelfUpdatePolicy struct {
	Keys                   []string
	AllowDelete            bool
	MaxValueBytes, MaxUses int
	MaxLifetime            time.Duration
}

// ParticipantOptions enables participant proposals and copied discovery. It
// requires Coordinator and Peers. Metadata/group visibility defaults to host-only.
// Defaults: 128 grants/permits, 1024 audit events, 64 KiB/view, one minute/access.
// SelfUpdates is keyed by target alias. The coordinator can delegate only a subset
// of these explicit host envelopes. Replacing policy revokes outstanding permits.
type ParticipantOptions struct {
	MetadataVisibility, GroupVisibility map[string]ParticipantVisibility
	SelfUpdates                         map[string]RestrictedSelfUpdatePolicy
	MaxGrants, MaxHistory, MaxViewBytes int
	MaxAccessLifetime                   time.Duration
}

// ParticipantPatch changes exact string metadata keys, with no implicit merge or
// nested path syntax. A key appearing in both Set and Delete rejects the whole patch.
// The request's CoordinatorRevision is the expected version for the complete patch.
type ParticipantPatch struct {
	Participant string            `json:"participant"`
	Set         map[string]string `json:"set,omitempty"`
	Delete      []string          `json:"delete,omitempty"`
}

// SelfUpdateAuthorization delegates a finite number of updates to the exact live
// instance for this work. Host policy bounds keys, deletion, values and lifetime.
// ID is SDK-generated in the resulting permit, never chosen by a participant.
type SelfUpdateAuthorization struct {
	Participant string    `json:"participant"`
	Keys        []string  `json:"keys"`
	AllowDelete bool      `json:"allowDelete,omitempty"`
	MaxUses     int       `json:"maxUses"`
	ExpiresAt   time.Time `json:"expiresAt"`
}
type SelfUpdatePermit struct {
	ID, RequestID, Participant, AgentID, WorkID string
	Keys                                        []string
	AllowDelete                                 bool
	Remaining                                   int
	ExpiresAt                                   time.Time
	State                                       string
}

// ParticipantView is an audience-filtered, revision-consistent copy. Host Snapshot
// is privileged; models obtain only this view through the fixed participant tool.
// Records contain only the source's own work/instance history. CoordinatorView
// supplies the configured coordinator audience without model-selected privileges.
type ParticipantView struct {
	Revision     CoordinatorRevision
	Participants []CollaborationParticipant
	Metadata     []CoordinatorMetadata
	Groups       []PeerGroup
	Records      []CoordinatorRecord
	Grants       []HostAccessGrant
	SelfUpdates  []SelfUpdatePermit
}
type ParticipantPolicyEvent struct {
	ID, Kind, State, RequestID, Participant, AgentID, WorkID string
	At                                                       time.Time
}
type ParticipantPolicySnapshot struct {
	Revision    uint64
	Grants      []HostAccessGrant
	SelfUpdates []SelfUpdatePermit
	History     []ParticipantPolicyEvent
}
type participantSelfPermit struct {
	row           SelfUpdatePermit
	lease         *collaborationLease
	policy        uint64
	maxValueBytes int
	work          *collaborationWork
	context       context.Context
	cancel        context.CancelFunc
	timer         CollaborationTimer
}
type collaborationParticipantPolicy struct {
	options  ParticipantOptions
	revision uint64
	grants   []*participantAccessGrant
	permits  []*participantSelfPermit
	history  []ParticipantPolicyEvent
}
type participantAudience struct {
	alias, agentID, workID string
	coordinator            bool
}

func copyParticipantOptions(o ParticipantOptions) ParticipantOptions {
	copyVisibility := func(src map[string]ParticipantVisibility) map[string]ParticipantVisibility {
		dst := make(map[string]ParticipantVisibility, len(src))
		for k, v := range src {
			v.Aliases = append([]string(nil), v.Aliases...)
			v.Groups = append([]string(nil), v.Groups...)
			dst[k] = v
		}
		return dst
	}
	o.MetadataVisibility = copyVisibility(o.MetadataVisibility)
	o.GroupVisibility = copyVisibility(o.GroupVisibility)
	self := make(map[string]RestrictedSelfUpdatePolicy, len(o.SelfUpdates))
	for k, v := range o.SelfUpdates {
		v.Keys = append([]string(nil), v.Keys...)
		self[k] = v
	}
	o.SelfUpdates = self
	return o
}
func validateParticipantOptions(o ParticipantOptions, c *collaborationCoordinator) (ParticipantOptions, error) {
	if c == nil {
		return o, errors.New("participant policy requires Coordinator")
	}
	if o.MaxGrants < 0 || o.MaxHistory < 0 || o.MaxViewBytes < 0 || o.MaxAccessLifetime < 0 {
		return o, errors.New("participant bounds cannot be negative")
	}
	if o.MaxGrants == 0 {
		o.MaxGrants = 128
	}
	if o.MaxHistory == 0 {
		o.MaxHistory = 1024
	}
	if o.MaxViewBytes == 0 {
		o.MaxViewBytes = 64 << 10
	}
	if o.MaxAccessLifetime == 0 {
		o.MaxAccessLifetime = time.Minute
	}
	if len(o.MetadataVisibility)+len(o.GroupVisibility)+len(o.SelfUpdates) > c.options.MaxMetadataBytes {
		return o, ErrWorkLimit
	}
	for _, rules := range []map[string]ParticipantVisibility{o.MetadataVisibility, o.GroupVisibility} {
		for key, v := range rules {
			if !peerName(key) || len(v.Aliases)+len(v.Groups) > c.options.MaxEffects || !coordinatorStringsBounded(v.Aliases, 256) || !coordinatorStringsBounded(v.Groups, 256) {
				return o, ErrParticipantPolicy
			}
		}
	}
	for alias, v := range o.SelfUpdates {
		if !peerName(alias) || !validParticipantKeys(v.Keys, c.options.MaxEffects) || v.MaxUses <= 0 || v.MaxValueBytes <= 0 || v.MaxValueBytes > c.options.MaxMetadataBytes || v.MaxLifetime <= 0 {
			return o, ErrParticipantPolicy
		}
	}
	if len(mustCoordinatorJSON(o)) > c.options.MaxBytes {
		return o, ErrWorkLimit
	}
	return copyParticipantOptions(o), nil
}
func initParticipantPolicy(o *ParticipantOptions, c *collaborationCoordinator) error {
	if o == nil {
		return nil
	}
	v, err := validateParticipantOptions(*o, c)
	if err != nil {
		return err
	}
	c.participants = &collaborationParticipantPolicy{options: v, revision: 1}
	return nil
}

// SetParticipantPolicy replaces host-owned visibility/delegation policy. It
// invalidates outstanding decisions and revokes access/delegations atomically.
// Previously delivered authorized data cannot be retracted.
func (h *Collaboration) SetParticipantPolicy(o ParticipantOptions) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.coordinator == nil || h.coordinator.participants == nil {
		return ErrUnsupportedFeature
	}
	v, err := validateParticipantOptions(o, h.coordinator)
	if err != nil {
		return err
	}
	p := h.coordinator.participants
	if h.protocolStoppedLocked() || h.context.Err() != nil {
		return ErrClosed
	}
	if p.revision == math.MaxUint64 || h.coordinator.revision == math.MaxUint64 {
		return ErrParticipantPolicy
	}
	// New limits cannot erase existing recovery history or overcommit future events.
	if v.MaxGrants < len(p.grants)+len(p.permits) || v.MaxHistory < len(p.history)+participantTerminalReservations(p) {
		return ErrWorkLimit
	}
	p.options = v
	p.revision++
	h.coordinator.revision++
	h.participantInvalidateLocked()
	return nil
}
func (h *Collaboration) participantPolicyLocked() *collaborationParticipantPolicy {
	if h.coordinator == nil {
		return nil
	}
	return h.coordinator.participants
}
func validParticipantKeys(keys []string, limit int) bool {
	if len(keys) == 0 || len(keys) > limit {
		return false
	}
	seen := map[string]bool{}
	for _, k := range keys {
		if !peerName(k) || seen[k] {
			return false
		}
		seen[k] = true
	}
	return true
}
func copyParticipantEffects(e CoordinatorEffects) CoordinatorEffects {
	e.Patches = append([]ParticipantPatch(nil), e.Patches...)
	for i := range e.Patches {
		e.Patches[i].Set = clone(e.Patches[i].Set)
		e.Patches[i].Delete = append([]string(nil), e.Patches[i].Delete...)
	}
	e.Access = append([]HostAccessRequest(nil), e.Access...)
	for i := range e.Access {
		e.Access[i].Actions = append([]string(nil), e.Access[i].Actions...)
	}
	e.SelfUpdates = append([]SelfUpdateAuthorization(nil), e.SelfUpdates...)
	for i := range e.SelfUpdates {
		e.SelfUpdates[i].Keys = append([]string(nil), e.SelfUpdates[i].Keys...)
	}
	return e
}
func participantEffectsBounded(e CoordinatorEffects, o CoordinatorOptions) bool {
	for _, p := range e.Patches {
		if !peerName(p.Participant) || len(p.Set)+len(p.Delete) > o.MaxEffects || !coordinatorStringsBounded(p.Delete, 256) {
			return false
		}
		size := 0
		for k, v := range p.Set {
			size += len(k) + len(v)
			if !peerName(k) || !utf8.ValidString(v) || size > o.MaxMetadataBytes {
				return false
			}
		}
	}
	for _, g := range e.Access {
		if !peerName(g.Participant) || !peerName(g.Operation) || !peerName(g.Resource) || !validParticipantKeys(g.Actions, o.MaxEffects) {
			return false
		}
	}
	for _, s := range e.SelfUpdates {
		if !peerName(s.Participant) || !validParticipantKeys(s.Keys, o.MaxEffects) || s.MaxUses <= 0 {
			return false
		}
	}
	return true
}
func (h *Collaboration) participantPatchLocked(metadata map[string]map[string]string, members map[string]*Agent, seen map[string]bool, patches []ParticipantPatch) error {
	if len(patches) > 0 && h.participantPolicyLocked() == nil {
		return ErrUnsupportedFeature
	}
	for _, patch := range patches {
		key := "metadata:" + patch.Participant
		if seen[key] || members[patch.Participant] == nil || len(patch.Set)+len(patch.Delete) == 0 {
			return ErrParticipantPolicy
		}
		seen[key] = true
		values := clone(metadata[patch.Participant])
		if values == nil {
			values = make(map[string]string)
		}
		deleted := map[string]bool{}
		for _, k := range patch.Delete {
			if !peerName(k) || deleted[k] {
				return ErrParticipantPolicy
			}
			if _, ok := patch.Set[k]; ok {
				return ErrParticipantPolicy
			}
			deleted[k] = true
			delete(values, k)
		}
		for k, v := range patch.Set {
			values[k] = v
		}
		if !coordinatorEffectsBounded(CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: patch.Participant, Values: values}}}, h.coordinator.options) {
			return ErrWorkLimit
		}
		if len(values) == 0 {
			delete(metadata, patch.Participant)
		} else {
			metadata[patch.Participant] = values
		}
	}
	return nil
}
func (h *Collaboration) participantVisibleLocked(v ParticipantVisibility, owner string, a participantAudience) bool {
	if !a.coordinator && (h.leases[a.alias] == nil || h.leases[a.alias].agent.c.id != a.agentID) {
		return false
	}
	var groups map[string][]string
	if h.peers != nil {
		groups = h.peers.groups
	}
	return participantVisibilityAllows(v, owner, a, groups)
}

// Caller establishes exact live membership or a validated inert projection.
func participantVisibilityAllows(v ParticipantVisibility, owner string, a participantAudience, groups map[string][]string) bool {
	if a.coordinator {
		return v.Coordinator
	}
	if v.Participants || v.Self && owner == a.alias {
		return true
	}
	for _, alias := range v.Aliases {
		if alias == a.alias {
			return true
		}
	}
	for _, name := range v.Groups {
		for _, alias := range groups[name] {
			if alias == a.alias {
				return true
			}
		}
	}
	return false
}
func (h *Collaboration) participantMetadataLocked(src []CoordinatorMetadata, a participantAudience) []CoordinatorMetadata {
	p := h.participantPolicyLocked()
	if p == nil {
		return copyCoordinatorEffects(CoordinatorEffects{Metadata: src}).Metadata
	}
	var out []CoordinatorMetadata
	for _, m := range src {
		values := map[string]string{}
		for k, v := range m.Values {
			if h.participantVisibleLocked(p.options.MetadataVisibility[k], m.Participant, a) {
				values[k] = v
			}
		}
		if len(values) > 0 {
			out = append(out, CoordinatorMetadata{Participant: m.Participant, Values: values})
		}
	}
	return out
}
func (h *Collaboration) participantGroupsLocked(src []PeerGroup, a participantAudience) []PeerGroup {
	p := h.participantPolicyLocked()
	var out []PeerGroup
	for _, g := range src {
		if p == nil || h.participantVisibleLocked(p.options.GroupVisibility[g.Name], "", a) {
			out = append(out, PeerGroup{Name: g.Name, Participants: append([]string(nil), g.Participants...)})
		}
	}
	return out
}
func (h *Collaboration) projectParticipantEffectsLocked(e CoordinatorEffects, a participantAudience) CoordinatorEffects {
	if h.participantPolicyLocked() == nil {
		return copyCoordinatorEffects(e)
	}
	p := h.participantPolicyLocked()
	out := CoordinatorEffects{Metadata: h.participantMetadataLocked(e.Metadata, a)}
	for _, patch := range e.Patches {
		v := ParticipantPatch{Participant: patch.Participant}
		for k, value := range patch.Set {
			if h.participantVisibleLocked(p.options.MetadataVisibility[k], patch.Participant, a) {
				if v.Set == nil {
					v.Set = map[string]string{}
				}
				v.Set[k] = value
			}
		}
		for _, k := range patch.Delete {
			if h.participantVisibleLocked(p.options.MetadataVisibility[k], patch.Participant, a) {
				v.Delete = append(v.Delete, k)
			}
		}
		if len(v.Set)+len(v.Delete) > 0 {
			out.Patches = append(out.Patches, v)
		}
	}
	for _, g := range e.Groups {
		if h.participantVisibleLocked(p.options.GroupVisibility[g.Name], "", a) {
			out.Groups = append(out.Groups, CoordinatorGroup{Name: g.Name, Participants: append([]string(nil), g.Participants...)})
		}
	}
	// Scope and delegation payloads remain privileged host input. Own effective
	// grants/permits are exposed through the typed filtered view after approval.
	return out
}
func (h *Collaboration) projectCoordinatorRequestLocked(r CoordinatorRequest, a participantAudience) CoordinatorRequest {
	r = copyCoordinatorRequest(r)
	r.Effects.Reconciliations = nil
	if h.reviewEnabled() && !a.coordinator && a.alias != h.options.Connection.ReviewRevise.Author && r.Proposal.ReviewRevise != nil {
		r.Proposal.ReviewRevise.Guidance = ""
	}
	if h.participantPolicyLocked() == nil {
		return r
	}
	original := copyCoordinatorRequest(r)
	r.Metadata = h.participantMetadataLocked(r.Metadata, a)
	r.Groups = h.participantGroupsLocked(r.Groups, a)
	r.Effects = h.projectParticipantEffectsLocked(r.Effects, a)
	if r.Kind != "peer" {
		r.Proposal.Content = ""
	}
	// Group names and candidate lists are metadata too. Exact host routing inputs
	// remain available only in privileged Snapshot; routing content is intentional.
	if r.Proposal.Group != "" && !h.participantVisibleLocked(h.participantPolicyLocked().options.GroupVisibility[r.Proposal.Group], "", a) {
		r.Proposal.Group = ""
		r.Proposal.Candidates = nil
		r.Proposal.Recipients = nil
	}
	if r.Work.Outcome != nil {
		r.Work.Outcome.Outcome.Err = r.Work.Outcome.participantErr
	}
	for i := range r.Work.Assignments {
		if r.Work.Assignments[i].Outcome != nil {
			r.Work.Assignments[i].Outcome.Err = r.Work.Assignments[i].participantErr
		}
	}
	r.Redacted = !reflect.DeepEqual(original, r)
	return r
}
func safeParticipantError(err error) error {
	if err == nil {
		return nil
	}
	// Equality against SDK-owned comparable sentinels never calls user Error,
	// Is, Unwrap or MarshalJSON methods while the state lock is held.
	for _, safe := range participantErrorSentinels() {
		if err == safe {
			return safe
		}
	}
	for _, kind := range participantErrorKinds() {
		if err == kind {
			return kind
		}
	}
	return ErrParticipantPolicy
}

// projectParticipantError uses a pre-lock classification for arbitrary host
// wrappers; immediate SDK errors need only the safe equality projection.
func projectParticipantError(err, classified error) error {
	if classified != nil {
		return classified
	}
	return safeParticipantError(err)
}
func (h *Collaboration) projectCoordinatorResultLocked(r CoordinatorResult, a participantAudience) CoordinatorResult {
	r = copyCoordinatorResult(r)
	r.Decision.Effects.Reconciliations = nil
	if h.reviewEnabled() && !a.coordinator && a.alias != h.options.Connection.ReviewRevise.Author && r.Decision.Kind == "request_repair" {
		r.Decision.Guidance = ""
		r.Decision.RepairTarget = nil
	}
	if h.participantPolicyLocked() == nil {
		return r
	}
	r.Decision.Effects = h.projectParticipantEffectsLocked(r.Decision.Effects, a)
	r.Decision.Reason = ""
	if record := h.coordinator.byID[r.RequestID]; record != nil {
		group := record.row.Request.Proposal.Group
		if group != "" && !h.participantVisibleLocked(h.participantPolicyLocked().options.GroupVisibility[group], "", a) {
			r.Decision.Recipients = nil
		}
	}
	r.Err = projectParticipantError(r.Err, r.participantErr)
	return r
}
func (h *Collaboration) participantViewLocked(a participantAudience) (ParticipantView, error) {
	p := h.participantPolicyLocked()
	if p == nil {
		return ParticipantView{}, ErrUnsupportedFeature
	}
	v := ParticipantView{Revision: h.coordinatorRevisionLocked(), Metadata: h.participantMetadataLocked(h.coordinatorMetadataLocked(), a)}
	for alias, lease := range h.leases {
		v.Participants = append(v.Participants, CollaborationParticipant{Participant: alias, AgentID: lease.agent.c.id})
	}
	sort.Slice(v.Participants, func(i, j int) bool { return v.Participants[i].Participant < v.Participants[j].Participant })
	for name, members := range h.peers.groups {
		v.Groups = append(v.Groups, PeerGroup{Name: name, Participants: members})
	}
	sort.Slice(v.Groups, func(i, j int) bool { return v.Groups[i].Name < v.Groups[j].Name })
	v.Groups = h.participantGroupsLocked(v.Groups, a)
	for _, record := range h.coordinator.records {
		r := record.row
		if !a.coordinator && (r.Request.Proposal.Participant != a.alias || r.Request.Proposal.AgentID != a.agentID || r.Request.Proposal.WorkID != a.workID) {
			continue
		}
		r.Request = h.projectCoordinatorRequestLocked(r.Request, a)
		r.Err = safeParticipantError(r.Err)
		r.Decisions = nil
		for _, d := range record.row.Decisions {
			r.Decisions = append(r.Decisions, h.projectCoordinatorResultLocked(d, a))
		}
		v.Records = append(v.Records, r)
	}
	for _, g := range p.grants {
		if !a.coordinator && g.row.Participant == a.alias && g.row.AgentID == a.agentID && g.row.WorkID == a.workID {
			v.Grants = append(v.Grants, h.participantGrantRowLocked(g))
		}
	}
	for _, s := range p.permits {
		if !a.coordinator && s.row.Participant == a.alias && s.row.AgentID == a.agentID && s.row.WorkID == a.workID {
			v.SelfUpdates = append(v.SelfUpdates, h.participantPermitRowLocked(s))
		}
	}
	if len(mustCoordinatorJSON(v)) > p.options.MaxViewBytes {
		return ParticipantView{}, ErrWorkLimit
	}
	return v, nil
}

// CoordinatorView is the configured model coordinator audience. Snapshot is the
// privileged host recovery/audit view. Neither method grants mutation authority.
func (h *Collaboration) CoordinatorView() (ParticipantView, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.participantViewLocked(participantAudience{coordinator: true})
}
func participantKey(action, key string) string {
	sum := sha256.Sum256([]byte(action + "\x00" + key))
	return hex.EncodeToString(sum[:])
}

// CollaborationParticipantOperation prepares one immutable discovery/proposal/
// self-update tool. Inputs carry expected revisions, never sender authority.
// A proposal returns immediately; coordinator/host approval is asynchronous.
func CollaborationParticipantOperation() CollaborationOperation {
	// Reuse the typed coordinator effect schema; participant proposals deliberately
	// omit agent membership and unscoped installed-operation replacement effects.
	base := CollaborationCoordinatorOperation().InputSchema
	effectSchema := clone(base["properties"].(map[string]any)["effects"].(map[string]any))
	props := effectSchema["properties"].(map[string]any)
	delete(props, "membership")
	delete(props, "grants")
	delete(props, "metadata")
	str := map[string]any{"type": "string", "minLength": 1, "maxLength": 256}
	obj := func(properties map[string]any) map[string]any {
		return map[string]any{"type": "object", "properties": properties, "additionalProperties": false}
	}
	arr := func(items any) map[string]any { return map[string]any{"type": "array", "items": items} }
	patch := obj(map[string]any{"participant": str, "set": map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}}, "delete": arr(str)})
	patch["required"] = []string{"participant"}
	props["patches"] = arr(patch)
	access := obj(map[string]any{"participant": str, "operation": str, "resource": str, "actions": arr(str), "expiresAt": map[string]any{"type": "string"}})
	access["required"] = []string{"participant", "operation", "resource", "actions", "expiresAt"}
	props["access"] = arr(access)
	self := obj(map[string]any{"participant": str, "keys": arr(str), "allowDelete": map[string]any{"type": "boolean"}, "maxUses": map[string]any{"type": "integer", "minimum": 1}, "expiresAt": map[string]any{"type": "string"}})
	self["required"] = []string{"participant", "keys", "maxUses", "expiresAt"}
	props["selfUpdates"] = arr(self)
	revision := obj(map[string]any{"Work": map[string]any{"type": "string", "maxLength": 64}, "Peer": obj(map[string]any{"Membership": map[string]any{"type": "integer", "minimum": 0}, "Groups": map[string]any{"type": "integer", "minimum": 0}, "Grants": map[string]any{"type": "string"}}), "State": map[string]any{"type": "integer", "minimum": 0}})
	schema := obj(map[string]any{"action": map[string]any{"type": "string", "enum": []string{"discover", "propose", "self_update"}}, "key": str, "permit": str, "revision": revision, "effects": effectSchema})
	schema["required"] = []string{"action"}
	return protocolCollaborationOperation(CollaborationOperation{Name: "participant", Description: "Discover approved participant data, propose revisioned metadata/group/access changes, or use an explicitly authorized restricted self-update permit. Returns immediately.", InputSchema: schema, Execute: func(ctx context.Context, inv CollaborationInvocation, input json.RawMessage) (any, error) {
		callback := protocolCallbackFromContext(ctx)
		stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
		if !ok || stamp.membership == nil {
			return nil, ErrCollaborationTools
		}
		var args struct {
			Action, Key, Permit string
			Revision            CoordinatorRevision
			Effects             CoordinatorEffects
		}
		if !strictParticipantJSON(input) {
			return nil, ErrParticipantPolicy
		}
		if err := json.Unmarshal(input, &args); err != nil {
			return nil, ErrParticipantPolicy
		}
		h := stamp.membership.handle
		contextErr := ctx.Err()
		h.mu.Lock()
		callback.finishLocked(h)
		defer h.mu.Unlock()
		if h.participantPolicyLocked() == nil {
			return nil, ErrUnsupportedFeature
		}
		if err := h.collaborationInvocationLocked(contextErr, inv, stamp, "participant"); err != nil {
			return nil, err
		}
		if len(input) > h.coordinator.options.MaxBytes || !coordinatorEffectsBounded(args.Effects, h.coordinator.options) {
			return nil, ErrWorkLimit
		}
		if args.Action == "discover" {
			if args.Key != "" || args.Permit != "" || !coordinatorNoEffects(args.Effects) || args.Revision != (CoordinatorRevision{}) {
				return nil, ErrParticipantPolicy
			}
			return h.participantViewLocked(participantAudience{alias: inv.Participant, agentID: inv.AgentID, workID: inv.WorkID})
		}
		if !peerName(args.Key) || len(args.Effects.Metadata)+len(args.Effects.Membership)+len(args.Effects.Grants) > 0 || coordinatorNoEffects(args.Effects) {
			return nil, ErrParticipantPolicy
		}
		key := participantKey(args.Action, args.Key)
		// Exact retry lookup precedes revision/expiry checks, preserving admitted receipts.
		parts := []string{"state", inv.WorkID, inv.Participant, inv.AgentID, key}
		if h.pipeline != nil {
			parts = append(parts, inv.AssignmentID, strconv.FormatUint(inv.Epoch, 10))
		}
		encoded, _ := json.Marshal(parts)
		if old := h.peers.byKey[string(encoded)]; old != nil {
			if old.row.Proposal.Content != string(mustCoordinatorJSON(args.Effects)) {
				return nil, ErrPeerConflict
			}
			if args.Action == "propose" && args.Permit != "" {
				return nil, ErrPeerConflict
			}
			if args.Action == "self_update" {
				record := h.coordinator.byProposal[old.row.Proposal.ProposalID]
				if record == nil || record.selfPermit == nil || record.selfPermit.row.ID != args.Permit {
					return nil, ErrPeerConflict
				}
			}
			receipt := PeerReceipt{ProposalID: old.row.Proposal.ProposalID, WorkID: inv.WorkID, State: "proposed"}
			if record := h.coordinator.byProposal[old.row.Proposal.ProposalID]; record != nil && record.participantReceipt != nil {
				receipt = *record.participantReceipt
			}
			return PeerToolResult{Receipt: &receipt}, nil
		}
		current := h.coordinatorRevisionLocked()
		current.Work = h.workReadSetForLocked(nil, callback)
		if args.Revision != current {
			return nil, ErrParticipantPolicy
		}
		if args.Action == "self_update" {
			return h.participantSelfUpdateLocked(inv, stamp, key, args.Permit, args.Effects)
		}
		if args.Action != "propose" || args.Permit != "" {
			return nil, ErrParticipantPolicy
		}
		out, err := h.coordinatorStateProposalLocked(inv, stamp, key, args.Effects)
		if result, ok := out.(PeerToolResult); ok {
			h.participantRememberReceiptLocked(result)
		}
		return out, err
	}})
}

// Reject duplicate fields before typed decoding; last-field-wins is unsuitable
// for patches and authority requests. Input bytes and nesting are both bounded.
func strictParticipantJSON(raw []byte) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var read func(int) bool
	read = func(depth int) bool {
		if depth > 16 {
			return false
		}
		token, err := d.Token()
		if err != nil {
			return false
		}
		delim, ok := token.(json.Delim)
		if !ok {
			return true
		}
		switch delim {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				key, err := d.Token()
				if err != nil {
					return false
				}
				k, ok := key.(string)
				if !ok || seen[k] {
					return false
				}
				seen[k] = true
				if !read(depth + 1) {
					return false
				}
			}
			end, err := d.Token()
			return err == nil && end == json.Delim('}')
		case '[':
			for d.More() {
				if !read(depth + 1) {
					return false
				}
			}
			end, err := d.Token()
			return err == nil && end == json.Delim(']')
		}
		return false
	}
	if !read(0) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}

// Execution and validator errors are arbitrary host objects. Classify SDK matches once,
// outside SDK locks, then retain only SDK-owned errors for public projections.
func classifyParticipantError(err error) error {
	if err == nil {
		return nil
	}
	var matches []error
	for _, sentinel := range participantErrorSentinels() {
		if errors.Is(err, sentinel) {
			matches = append(matches, sentinel)
		}
	}
	for _, kind := range participantErrorKinds() {
		if errors.Is(err, kind) {
			// Rebuild typed evidence without retaining provider, operation, message
			// or arbitrary causes. The category itself remains usable with As too.
			matches = append(matches, &Error{Kind: kind, cause: kind})
		}
	}
	if len(matches) == 0 {
		return ErrParticipantPolicy
	}
	if len(matches) == 1 {
		return matches[0]
	}
	return errors.Join(matches...)
}
func (h *Collaboration) participantRememberReceiptLocked(result PeerToolResult) {
	if result.Receipt == nil {
		return
	}
	if record := h.coordinator.byProposal[result.Receipt.ProposalID]; record != nil && record.participantReceipt == nil {
		receipt := *result.Receipt
		record.participantReceipt = &receipt
	}
}

// These finite targets are SDK-owned. Matching host wrappers is restricted to
// classifyParticipantError outside locks; locked projections use equality only.
func participantErrorKinds() []ErrorKind {
	// Prefer the specific model category before its general unavailable match.
	return []ErrorKind{ErrNativeFailure, ErrAuthenticationRequired, ErrUnsupportedFeature,
		ErrModelUnavailable, ErrUnavailable, ErrProtocolFailure, ErrConversationLost,
		ErrBackpressure, ErrOwnershipConflict, ErrInterrupted, ErrBudgetExhausted, ErrBudgetUnknownCost}
}
func participantErrorSentinels() []error {
	return []error{context.Canceled, context.DeadlineExceeded,
		ErrInvalidContent, ErrUnsupportedContent, ErrInvalidOutputSchema, ErrUnsupportedOutputSchema,
		ErrInvalidStructuredOutput, ErrNoStructuredOutput, ErrDecodeStructuredOutput,
		ErrQuestionInvalid, ErrQuestionUnsupported, ErrQuestionUnavailable, ErrQuestionCanceled, ErrQuestionHandler,
		ErrStreamBackpressure, ErrStreamHandler, ErrNativeChildOverflow, ErrQueueFull, ErrClosed,
		ErrAgentLeased, ErrAgentBusy, ErrCollaborationOverflow, ErrWorkLimit,
		ErrPeerDecision, ErrPeerConflict, ErrPeerPolicyClosed,
		ErrCoordinatorDecision, ErrCoordinatorClosed, ErrCoordinatorRepair, ErrCoordinatorGrant,
		ErrCollaborationTools, ErrCollaborationOrigin, ErrParticipantPolicy, ErrHostAccess, ErrReplacementRequired,
		ErrWorkStatusPolicy, ErrWorkStatusStale, ErrWorkReportConflict, ErrConnectionConfiguration, ErrReviewRevise, ErrReviewReviseExhausted}
}
