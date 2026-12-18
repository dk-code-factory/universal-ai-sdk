package agents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
)

var (
	ErrConnectionConfiguration = typed(ErrOwnershipConflict, "invalid connection configuration")
	ErrReviewRevise            = typed(ErrOwnershipConflict, "review/revise reference is invalid or stale")
	ErrReviewReviseExhausted   = typed(ErrBackpressure, "review/revise revision limit exhausted")
)

// CollaborationConnectionOptions constrains the common room owner to two exact
// participant aliases. A dedicated coordinator remains a separate nonparticipant.
type CollaborationConnectionOptions struct {
	Participants [2]string
	ReviewRevise *ReviewReviseOptions
}

// ReviewReviseOptions enables typed causal artifacts and reviews. Nil
// MaxRevisions uses three; an explicit zero allows initial review but no repair.
// Only admitted repaired author children count. Empty Exhaustion uses cancel;
// await_policy retains pending host authority under the original finite lifetime.
type ReviewReviseOptions struct {
	Author, Reviewer                                   string
	MaxRevisions                                       *int
	MaxArtifactBytes, MaxReviewBytes, MaxGuidanceBytes int
	Exhaustion                                         string // cancel or await_policy
}

// ReviewReviseReference is immutable SDK causal evidence. IDs supplied by a
// model are resolved against existing admitted records, never treated as authority.
type ReviewReviseReference struct {
	Kind, RootID, ArtifactID, ParentID, RepairID, EvidenceID, DecisionID string
	ContinuationID                                                       string
	Revision                                                             int
	Guidance                                                             string
}

// ReviewRepairTarget explicitly names an author artifact and reviewer evidence.
// request_repair is a separate host decision; ordinary revise is unchanged.
type ReviewRepairTarget struct{ ArtifactID, EvidenceID string }

// ReviewReviseSnapshot is privileged policy evidence derived from C2/C3 records,
// never a second work-status registry. Native answers do not choose its status.
type ReviewReviseSnapshot struct {
	Author, Reviewer, RootID, CurrentArtifactID, Phase string
	MaxRevisions, Revisions                            int
	Records                                            []ReviewReviseRecord
}
type ReviewReviseRecord struct {
	RequestID, ProposalID, State, Guidance string
	Reference                              ReviewReviseReference
	Proposal                               PeerProposal
	Decisions                              []CoordinatorResult
}

func normalizeConnectionOptions(o *CollaborationOptions) error {
	if o.Connection == nil {
		return nil
	}
	c := *o.Connection
	if !peerName(c.Participants[0]) || !peerName(c.Participants[1]) || c.Participants[0] == c.Participants[1] || o.MaxParticipants < 2 {
		return ErrConnectionConfiguration
	}
	if o.Room == nil {
		o.Room = &CollaborationRoomOptions{}
	} else {
		r := *o.Room
		o.Room = &r
	}
	if len(o.Room.Groups) != 0 || len(o.Room.Required) != 0 {
		return ErrConnectionConfiguration
	}
	ops := []string{"coordinate", "participant", "peer", "work"}
	if c.ReviewRevise != nil {
		r := *c.ReviewRevise
		if r.Author == r.Reviewer || !((r.Author == c.Participants[0] && r.Reviewer == c.Participants[1]) || (r.Author == c.Participants[1] && r.Reviewer == c.Participants[0])) {
			return ErrConnectionConfiguration
		}
		n := 3
		if r.MaxRevisions != nil {
			n = *r.MaxRevisions
		}
		if n < 0 {
			return ErrConnectionConfiguration
		}
		r.MaxRevisions = &n
		if r.Exhaustion == "" {
			r.Exhaustion = "cancel"
		}
		if r.Exhaustion != "cancel" && r.Exhaustion != "await_policy" {
			return ErrConnectionConfiguration
		}
		for _, p := range []*int{&r.MaxArtifactBytes, &r.MaxReviewBytes, &r.MaxGuidanceBytes} {
			if *p < 0 {
				return ErrConnectionConfiguration
			}
			if *p == 0 {
				*p = 16 << 10
			}
		}
		c.ReviewRevise = &r
		ops = append(ops, "review_revise")
	}
	for _, alias := range c.Participants {
		o.Room.Required = append(o.Room.Required, RoomParticipantRequirement{Participant: alias, Operations: append([]string(nil), ops...)})
	}
	o.Connection = &c
	return nil
}
func (h *Collaboration) initConnection() error {
	if !h.reviewEnabled() {
		return nil
	}
	r := h.options.Connection.ReviewRevise
	if *r.MaxRevisions > h.coordinatorRepairCap() {
		return ErrConnectionConfiguration
	}
	if r.MaxArtifactBytes > h.peers.options.MaxContentBytes || r.MaxReviewBytes > h.peers.options.MaxContentBytes || r.MaxGuidanceBytes > h.peers.options.MaxContentBytes {
		return ErrConnectionConfiguration
	}
	return nil
}
func (h *Collaboration) coordinatorRepairCap() int {
	cap := 3
	if h.coordinator != nil {
		cap = h.coordinator.options.MaxRepairs
	}
	if h.limits != nil && h.limits.effective.MaxRepairsPerRoot < cap {
		cap = h.limits.effective.MaxRepairsPerRoot
	}
	return cap
}
func (h *Collaboration) reviewEnabled() bool {
	return h.options.Connection != nil && h.options.Connection.ReviewRevise != nil
}
func (h *Collaboration) connectionAlias(alias string) bool {
	c := h.options.Connection
	return c == nil || alias == c.Participants[0] || alias == c.Participants[1]
}
func (h *Collaboration) connectionAdmissionLocked(w AssignedWork) error {
	if h.options.Connection == nil {
		return nil
	}
	if len(w.Assignments) != 2 {
		return ErrConnectionConfiguration
	}
	for _, a := range w.Assignments {
		if !h.connectionAlias(a.Participant) || a.Supervisor || a.Claimable {
			return ErrConnectionConfiguration
		}
	}
	return nil
}
func (h *Collaboration) connectionRecipientsLocked(sender, group string, recipients []string) error {
	if h.options.Connection == nil {
		return nil
	}
	if group != "" || len(recipients) != 1 || recipients[0] == sender || !h.connectionAlias(sender) || !h.connectionAlias(recipients[0]) {
		return ErrConnectionConfiguration
	}
	return nil
}
func (h *Collaboration) connectionAssignmentLocked(w *collaborationWork, alias string) *assignedAssignment {
	if w == nil || w.assigned == nil || w.assigned.row.Status.terminal() {
		return nil
	}
	for _, a := range w.assigned.assignments {
		if a.row.Participant == alias && !a.retired && !a.blocked && a.lease != nil && h.leases[alias] == a.lease {
			return a
		}
	}
	return nil
}
func (h *Collaboration) currentArtifactLocked(w *collaborationWork) *coordinatorRecord {
	if h.coordinator == nil {
		return nil
	}
	var current *coordinatorRecord
	for _, r := range h.coordinator.records {
		if r.route.work == w && r.route.row.Kind != "guidance" && r.row.Request.Proposal.ReviewRevise != nil && r.row.Request.Proposal.ReviewRevise.Kind == "artifact" {
			current = r
		}
	}
	return current
}
func (h *Collaboration) artifactCurrentLocked(w *collaborationWork, r *coordinatorRecord) bool {
	if r == nil || h.currentArtifactLocked(w) != r || r.route.assignment == nil {
		return false
	}
	a := h.connectionAssignmentLocked(w, h.options.Connection.ReviewRevise.Author)
	if a != r.route.assignment || a.row.AssignmentID != r.row.Request.Proposal.AssignmentID || a.row.Epoch != r.row.Request.Proposal.Epoch || a.row.AgentID != r.row.Request.Proposal.AgentID {
		return false
	}
	c := a.lease.agent.c
	c.mu.Lock()
	valid := c.membership == a.lease && !c.closed && c.collaborationTools.grantRevision == r.row.Request.Proposal.GrantRevision
	c.mu.Unlock()
	return valid
}
func (h *Collaboration) recipeSnapshotLocked(w *collaborationWork) *ReviewReviseSnapshot {
	if !h.reviewEnabled() {
		return nil
	}
	o := h.options.Connection.ReviewRevise
	s := &ReviewReviseSnapshot{Author: o.Author, Reviewer: o.Reviewer, MaxRevisions: *o.MaxRevisions, Phase: "awaiting_artifact"}
	if r := h.currentArtifactLocked(w); r != nil {
		s.RootID = r.row.Request.RootID
		s.CurrentArtifactID = r.row.Request.Proposal.ProposalID
		s.Revisions = r.root.repairs
		s.Phase = "awaiting_policy"
	}
	for _, r := range h.coordinator.records {
		if r.route.work != w || r.row.Request.Proposal.ReviewRevise == nil {
			continue
		}
		ref := *r.row.Request.Proposal.ReviewRevise
		row := ReviewReviseRecord{RequestID: r.row.Request.ID, ProposalID: r.row.Request.Proposal.ProposalID, State: r.row.State, Guidance: r.row.Guidance, Reference: ref, Proposal: copyPeerProposal(r.row.Request.Proposal)}
		for _, d := range r.row.Decisions {
			row.Decisions = append(row.Decisions, copyCoordinatorResult(d))
		}
		s.Records = append(s.Records, row)
		if r.row.State == "exhausted" {
			s.Phase = "exhausted"
		}
	}
	if h.coordinator.stopped[w.row.WorkID] {
		s.Phase = "stopped"
	}
	return s
}
func copyRecipe(s *ReviewReviseSnapshot) *ReviewReviseSnapshot {
	if s == nil {
		return nil
	}
	c := *s
	c.Records = append([]ReviewReviseRecord(nil), s.Records...)
	for i := range c.Records {
		c.Records[i].Proposal = copyPeerProposal(c.Records[i].Proposal)
		c.Records[i].Decisions = append([]CoordinatorResult(nil), c.Records[i].Decisions...)
		for j := range c.Records[i].Decisions {
			c.Records[i].Decisions[j] = copyCoordinatorResult(c.Records[i].Decisions[j])
		}
	}
	return &c
}

// ConnectionOperations returns one complete fixed catalog for either setup order.
func ConnectionOperations() []CollaborationOperation {
	return append(RoomOperations(), CollaborationReviewReviseOperation())
}

// CollaborationReviewReviseOperation admits typed artifacts, exact-artifact
// reviews and genuine author repair children through the existing C2/C3 owner.
// It never waits for a model/policy. Bundled HTTP native calls remain unsupported.
func CollaborationReviewReviseOperation() CollaborationOperation {
	str := map[string]any{"type": "string", "minLength": 1, "maxLength": 256}
	return protocolCollaborationOperation(CollaborationOperation{Name: "review_revise", Description: "Propose a host-reviewed author artifact, exact-artifact review, author repair, or explicit W3 author continuation. Returns immediately; no completion authority.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"action": map[string]any{"type": "string", "enum": []string{"artifact", "review", "repair", "continue_artifact"}}, "key": str, "artifact": str, "request": str, "content": map[string]any{"type": "string", "minLength": 1}}, "required": []string{"action", "key", "content"}, "additionalProperties": false}, Execute: executeReviewRevise})
}
func executeReviewRevise(ctx context.Context, inv CollaborationInvocation, input json.RawMessage) (any, error) {
	stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
	if !ok || stamp.membership == nil {
		return nil, ErrCollaborationTools
	}
	var args struct{ Action, Key, Artifact, Request, Content string }
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, ErrReviewRevise
	}
	contextErr := ctx.Err()
	callback := protocolCallbackFromContext(ctx)
	h := stamp.membership.handle
	h.mu.Lock()
	defer h.mu.Unlock()
	callback.finishLocked(h)
	if !h.reviewEnabled() {
		return nil, ErrUnsupportedFeature
	}
	if err := h.collaborationInvocationLocked(contextErr, inv, stamp, "review_revise"); err != nil {
		return nil, err
	}
	w := h.byID[inv.WorkID]
	o := h.options.Connection.ReviewRevise
	recipient := o.Reviewer
	ref := &ReviewReviseReference{Kind: "artifact"}
	var parent *coordinatorRecord
	// Retry comparison precedes current-generation/phase checks, while dispatch
	// still requires a genuine current Run origin. Original task attribution stays.
	keyBytes, _ := json.Marshal([]string{inv.WorkID, inv.Participant, inv.AgentID, args.Key})
	if old := h.peers.byKey[string(keyBytes)]; old != nil {
		previous := old.row.Proposal.ReviewRevise
		same := previous != nil && old.row.Proposal.Content == args.Content
		switch args.Action {
		case "artifact":
			same = same && previous.Kind == "artifact" && previous.RepairID == "" && previous.ContinuationID == "" && args.Artifact == "" && args.Request == ""
		case "review":
			same = same && previous.Kind == "review" && previous.ArtifactID == args.Artifact && args.Request == ""
		case "repair":
			same = same && previous.Kind == "artifact" && previous.RepairID == args.Request && args.Artifact == ""
		case "continue_artifact":
			same = same && previous.Kind == "artifact" && previous.ContinuationID == args.Artifact && args.Request == ""
		default:
			same = false
		}
		if !same {
			return nil, ErrPeerConflict
		}
		receipt := PeerReceipt{ProposalID: old.row.Proposal.ProposalID, WorkID: inv.WorkID, State: "proposed"}
		return PeerToolResult{Receipt: &receipt, Deliveries: h.peerInboxLocked(inv)}, nil
	}
	if h.connectionAssignmentLocked(w, inv.Participant) != stamp.assignment {
		return nil, ErrReviewRevise
	}
	current := h.currentArtifactLocked(w)
	switch args.Action {
	case "artifact":
		if inv.Participant != o.Author || current != nil || args.Artifact != "" || args.Request != "" || len(args.Content) > o.MaxArtifactBytes {
			return nil, ErrReviewRevise
		}
	case "review":
		if inv.Participant != o.Reviewer || args.Request != "" || !h.artifactCurrentLocked(w, current) || args.Artifact != current.row.Request.Proposal.ProposalID || len(args.Content) > o.MaxReviewBytes {
			return nil, ErrReviewRevise
		}
		delivered := false
		for _, d := range current.route.deliveries {
			if d.row.Participant == inv.Participant && d.row.AgentID == inv.AgentID && d.row.AssignmentID == inv.AssignmentID && d.row.Epoch == inv.Epoch && (d.row.Mode == "tool" || d.row.TaskID == inv.TaskID) {
				delivered = true
			}
		}
		if !delivered {
			return nil, ErrReviewRevise
		}
		recipient = o.Author
		ref = &ReviewReviseReference{Kind: "review", RootID: current.row.Request.RootID, ArtifactID: args.Artifact, Revision: current.row.Request.Attempt}
	case "repair":
		parent = h.coordinator.byID[args.Request]
		if inv.Participant != o.Author || args.Artifact != "" || parent == nil || parent.route.row.Kind != "guidance" || parent.row.State != "repair" || parent.route.terminal || parent.route.assignment != stamp.assignment || !h.artifactCurrentLocked(w, parent.parent) || len(args.Content) > o.MaxArtifactBytes || !h.policyNow().Before(parent.deadline) {
			return nil, ErrReviewRevise
		}
		if parent.root.repairs >= h.recipeCapLocked(w) {
			return nil, ErrReviewReviseExhausted
		}
		ref = &ReviewReviseReference{Kind: "artifact", RootID: parent.row.Request.RootID, ParentID: parent.parent.row.Request.ID, RepairID: parent.row.Request.ID, EvidenceID: parent.row.Request.Proposal.ReviewRevise.EvidenceID, DecisionID: parent.row.Request.Proposal.ReviewRevise.DecisionID, Revision: parent.root.repairs + 1, Guidance: parent.row.Guidance}
	case "continue_artifact":
		a := stamp.assignment
		if h.ownership == nil || inv.Participant != o.Author || args.Request != "" || current == nil || args.Artifact != current.row.Request.Proposal.ProposalID || current.route.assignment == nil || !current.route.assignment.retired || a == nil || a.row.AssignmentID != current.row.Request.Proposal.AssignmentID || a.row.Epoch <= current.row.Request.Proposal.Epoch || a.initial == nil || a.row.TaskID != inv.TaskID || a.content == "" || len(args.Content) > o.MaxArtifactBytes || h.coordinator.stopped[inv.WorkID] || h.recipeSnapshotLocked(w).Phase == "exhausted" {
			return nil, ErrReviewRevise
		}
		if !h.policyNow().Before(current.row.Request.RootDeadline) {
			return nil, context.DeadlineExceeded
		}
		if current.root.repairs >= h.recipeCapLocked(w) {
			return nil, ErrReviewReviseExhausted
		}
		parent = current
		ref = &ReviewReviseReference{Kind: "artifact", RootID: parent.row.Request.RootID, ParentID: parent.row.Request.ID, ContinuationID: args.Artifact, Revision: parent.root.repairs + 1}
	default:
		return nil, ErrReviewRevise
	}
	stamp.recipe = ref
	receipt, err := h.peerProposeLocked(inv, stamp, args.Key, args.Content, "", []string{recipient}, optionalParent(parent)...)
	if err != nil {
		return nil, err
	}
	if args.Action == "repair" {
		h.coordinatorEndRequestLocked(parent)
		parent.row.State = "revised"
		h.checkpointCoordinatorStateLocked(parent)
		parent.route.repairWaiting = false
		if parent.route.remaining == 0 {
			h.peerFinishLocked(parent.route, "revised", nil)
		}
	}
	return PeerToolResult{Receipt: &receipt, Deliveries: h.peerInboxLocked(inv)}, nil
}
func optionalParent(p *coordinatorRecord) []*coordinatorRecord {
	if p == nil {
		return nil
	}
	return []*coordinatorRecord{p}
}
func (h *Collaboration) recipeCapLocked(w *collaborationWork) int {
	n := *h.options.Connection.ReviewRevise.MaxRevisions
	if h.limits != nil {
		if v := h.limits.works[w.row.WorkID]; v != nil && v.row.Effective.MaxRepairsPerRoot < n {
			n = v.row.Effective.MaxRepairsPerRoot
		}
	}
	return n
}

func (h *Collaboration) reviewRepairCheckLocked(r *coordinatorRecord, d CoordinatorDecision) (*coordinatorRecord, error) {
	if !h.reviewEnabled() || d.RepairTarget == nil || d.Kind != "request_repair" || !coordinatorNoEffects(d.Effects) || d.Content != "" || len(d.Recipients) != 0 || !validWorkText(d.Guidance, h.options.Connection.ReviewRevise.MaxGuidanceBytes) {
		return nil, ErrReviewRevise
	}
	w := r.route.work
	ref := r.row.Request.Proposal.ReviewRevise
	target := h.coordinator.byProposal[d.RepairTarget.ArtifactID]
	if ref == nil || ref.Kind != "review" || d.RepairTarget.EvidenceID != r.row.Request.Proposal.ProposalID || ref.ArtifactID != d.RepairTarget.ArtifactID || !h.artifactCurrentLocked(w, target) || r.route.assignment != h.connectionAssignmentLocked(w, h.options.Connection.ReviewRevise.Reviewer) {
		return nil, ErrReviewRevise
	}
	if !h.policyNow().Before(target.row.Request.RootDeadline) {
		return nil, context.DeadlineExceeded
	}
	for _, v := range h.coordinator.records {
		if v.route.work == w && v.route.row.Kind == "guidance" && v.row.State == "repair" && !v.route.terminal {
			return nil, ErrReviewRevise
		}
	}
	if target.root.repairs >= h.recipeCapLocked(w) {
		return nil, ErrReviewReviseExhausted
	}
	if len(h.peers.routes) >= h.peers.options.MaxProposals || h.peers.pending >= h.peers.options.MaxPending || h.peers.deliveries >= h.peers.options.MaxDeliveries {
		return nil, ErrCollaborationOverflow
	}
	return target, nil
}

// Caller holds h.mu and the complete final controller read set. This prepares
// a detached guidance wait, never a forged author proposal or reopened route.
func (h *Collaboration) prepareReviewRepairLocked(evidence, target *coordinatorRecord, d CoordinatorDecision) *coordinatorRecord {
	w := evidence.route.work
	now := h.policyNow()
	deadline := minCoordinatorDeadline(now.Add(h.coordinator.options.Timeout), target.row.Request.RootDeadline)
	ctx, cancel := context.WithCancel(w.routeContext)
	proposal := copyPeerProposal(target.row.Request.Proposal)
	proposal.ReviewRevise = &ReviewReviseReference{Kind: "guidance", RootID: target.row.Request.RootID, ArtifactID: proposal.ProposalID, ParentID: target.row.Request.ID, EvidenceID: evidence.row.Request.Proposal.ProposalID, DecisionID: d.ID, Revision: target.root.repairs, Guidance: d.Guidance}
	req := copyCoordinatorRequest(target.row.Request)
	req.ID = newID()
	req.Kind = "review_repair"
	req.ParentID = target.row.Request.ID
	req.Attempt = target.root.repairs
	req.Proposal = proposal
	req.CreatedAt = now
	req.Deadline = deadline
	route := &peerRoute{row: PeerRoutingRecord{Kind: "guidance", RequestID: req.ID, Proposal: proposal, State: "repair"}, source: target.route.source, assignment: target.route.assignment, work: w, context: ctx, cancel: cancel, repairWaiting: true}
	wait := &coordinatorRecord{row: CoordinatorRecord{Request: req, State: "repair", Guidance: d.Guidance}, route: route, parent: target, root: target.root, done: make(chan struct{})}
	route.record = wait
	return wait
}
func (h *Collaboration) installReviewRepairLocked(wait *coordinatorRecord, plan peerCommitPlan, advance ...bool) {
	route, req := wait.route, wait.row.Request
	w, target := route.work, wait.parent
	cancel, deadline := route.cancel, req.Deadline
	route.record = wait
	h.peers.routes = append(h.peers.routes, route)
	h.peers.pending++
	w.peerActive++
	h.coordinator.records = append(h.coordinator.records, wait)
	h.coordinator.byID[req.ID] = wait
	route.stopGrant = context.AfterFunc(target.route.source.agent.c.collaborationTools.grantContext, cancel)
	h.coordinatorArmLocked(wait, deadline)
	h.peerApplyLocked(route, plan)
	route.row.State = "repair"
	if len(advance) == 0 || advance[0] {
		h.advanceRecipeLocked(w)
	}
	go h.peerWatch(route)
}
func (h *Collaboration) recipeDecisionCheckLocked(r *coordinatorRecord, d CoordinatorDecision) error {
	if d.RepairTarget != nil && d.Kind != "request_repair" {
		return ErrReviewRevise
	}
	if !h.reviewEnabled() {
		if d.Kind == "request_repair" {
			return ErrReviewRevise
		}
		return nil
	}
	ref := r.row.Request.Proposal.ReviewRevise
	if ref == nil {
		return nil
	}
	if d.Kind == "revise" {
		return ErrReviewRevise
	}
	if ref.Kind == "artifact" && !h.artifactCurrentLocked(r.route.work, r) {
		return ErrReviewRevise
	}
	if ref.Kind == "review" {
		current := h.currentArtifactLocked(r.route.work)
		if !h.artifactCurrentLocked(r.route.work, current) || ref.ArtifactID != current.row.Request.Proposal.ProposalID {
			return ErrReviewRevise
		}
	}
	return nil
}
func (h *Collaboration) recipeExhaustLocked(r *coordinatorRecord) {
	r.row.State = "exhausted"
	r.row.Err = ErrReviewReviseExhausted
	h.checkpointCoordinatorStateLocked(r)
	h.advanceRecipeLocked(r.route.work)
	if h.options.Connection.ReviewRevise.Exhaustion == "cancel" {
		h.assignedCancelLocked(r.route.work, ErrReviewReviseExhausted)
	}
}
func (h *Collaboration) coordinatorForRouteLocked(route *peerRoute) *coordinatorRecord {
	if route.record != nil {
		return route.record
	}
	return h.coordinator.byProposal[route.row.Proposal.ProposalID]
}

// Keep reference comparisons scalar and deeply copy the only pointer field.
func sameRecipe(a, b *ReviewReviseReference) bool { return reflect.DeepEqual(a, b) }
func copyRecipeReference(r *ReviewReviseReference) *ReviewReviseReference {
	if r == nil {
		return nil
	}
	c := *r
	return &c
}
func isRecipeExhaustion(err error) bool { return errors.Is(err, ErrReviewReviseExhausted) }

// Recipe generations cover causal evidence, independent of native answer and
// permit occupancy. W1 also checks its ordinary report/native-evidence revision.
func (h *Collaboration) advanceRecipeLocked(w *collaborationWork, prepared ...bool) {
	if w.historical {
		return
	}
	if w.recipeRevision == ^uint64(0) {
		h.stopLocked(ErrWorkLimit)
		return
	}
	w.recipeRevision++
	if h.assignedAdvanceLocked(w) && !(len(prepared) != 0 && prepared[0]) {
		if err := h.checkpointRecipeRevisionLocked(w, w.assigned.row.Revision); err != nil {
			h.checkpointFailLocked(err)
		}
	}
}
func (h *Collaboration) recipeReadSetLocked() string {
	return h.recipeReadSetAfterSupervisorTurnLocked(nil)
}

func (h *Collaboration) recipeReadSetAfterSupervisorTurnLocked(turn *collaborationIntentRequest) string {
	return h.recipeReadSetForLocked(turn, nil)
}

func (h *Collaboration) recipeReadSetForLocked(turn *collaborationIntentRequest, protocol *collaborationCallback) string {
	if !h.reviewEnabled() && h.pipeline == nil {
		return ""
	}
	digest := sha256.New()
	if h.pipeline != nil {
		callbackRevision := h.callbackRevision
		if protocol.finishedProtocolLocked(h) {
			callbackRevision--
		}
		fmt.Fprintf(digest, "%d/%d;", h.callbackActive, callbackRevision)
	}
	for _, w := range h.work {
		if w.assigned == nil {
			continue
		}
		fmt.Fprintf(digest, "%q/%d/%q;", w.row.WorkID, w.recipeRevision, w.assigned.row.Status)
		if w.pipeline != nil {
			nativeActive := w.nativeActive
			if turn != nil && turn.work == w {
				nativeActive--
			}
			fmt.Fprintf(digest, "%d/%d/%d/%d/%d;", nativeActive, w.peerActive, w.supervisorActive, w.callbacks, w.assigned.workers)
		}
		for _, a := range w.assigned.assignments {
			fmt.Fprintf(digest, "%q/%d/%q/%q/%t/%t;", a.row.AssignmentID, a.row.Epoch, a.row.Participant, a.row.AgentID, a.retired, a.blocked)
		}
	}
	return hex.EncodeToString(digest.Sum(nil))
}
