package agents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrPeerDecision     = typed(ErrOwnershipConflict, "peer decision is invalid or stale")
	ErrPeerConflict     = typed(ErrOwnershipConflict, "peer retry key conflicts with an earlier request")
	ErrPeerPolicyClosed = typed(ErrUnavailable, "peer decision input is closed")
)

// PeerOptions enables bounded, host-reviewed peer routing. Zero bounds default
// to 32 pending proposals, 128 lifetime proposals, 128 pending deliveries,
// 32 recipients, 16 KiB content, 1024 decisions, 32 proposal outputs and 128
// receipt outputs. Timeout defaults to one minute and cannot extend WorkTimeout.
// Peer keys, work IDs, aliases and group names use at most 256 UTF-8 bytes.
// Decisions belongs to the caller. A nil input never approves; a closed input
// rejects pending proposals. Neither channel sends nor tool receipts mean approval.
type PeerOptions struct {
	Decisions                                                        <-chan PeerDecision
	MaxPending, MaxProposals, MaxDeliveries, MaxRecipients           int
	MaxContentBytes, MaxDecisions, ProposalCapacity, ReceiptCapacity int
	Timeout                                                          time.Duration
}

// PeerRevision identifies the exact approved room view. Grants is an opaque
// SDK fingerprint; callers copy the whole value from a fresh snapshot. Zero is
// not a wildcard. Membership and group changes invalidate delayed decisions.
type PeerRevision struct {
	Membership, Groups uint64
	Grants             string
}

type PeerGroup struct {
	Name         string
	Participants []string
}

// PeerProposal is immutable SDK-stamped attribution and the requested payload.
// Candidates are frozen at proposal admission. A redirect explicitly chooses a
// different current recipient set; a group is never expanded again implicitly.
type PeerProposal struct {
	ReviewRevise *ReviewReviseReference

	AssignmentID string
	Epoch        uint64
	Correlation
	ProposalID, Key, AgentID, TaskID  string
	MembershipRevision, GrantRevision uint64
	Recipients                        []string
	Group, Content                    string
	Candidates                        []CollaborationParticipant
	Revision                          PeerRevision
	CreatedAt, Deadline               time.Time
}

// PeerDecision is a host-only routing instruction. Kind is approve, reject, or
// redirect. Approve requires exactly the proposal's candidate aliases and no
// replacement Content. Redirect supplies exact recipients and nonempty Content.
// ID is an idempotency key; an identical retry returns its original result.
// Revision must match the current Snapshot().Peers.Revision. Reason is bounded
// to MaxContentBytes. Decisions never set authoritative work status.
type PeerDecision struct {
	ID, ProposalID, WorkID, Kind string
	Revision                     PeerRevision
	Recipients                   []string
	Content, Reason              string
}

type PeerDecisionResult struct {
	Decision PeerDecision
	Applied  bool
	Err      error
}

// PeerDelivery records one approved immutable recipient instance. Mode is tool
// or turn. Tool delivery means the peer tool returned the payload, not that a
// model understood it. Turn results retain partial output and actual accounting.
type PeerDelivery struct {
	SenderAssignmentID string
	SenderEpoch        uint64
	AssignmentID       string
	Epoch              uint64

	Correlation
	ID, ProposalID, AgentID, Sender, SenderAgentID, SenderTaskID string
	Content, State, Mode, TaskID                                 string
	Purpose                                                      string             // empty for peer delivery; repair for host revision guidance
	Repair                                                       *CoordinatorRepair // SDK lineage for repair guidance only
	Outcome                                                      Outcome
}

type PeerReceipt struct {
	ProposalID, WorkID, State string
	Err                       error
}
type PeerToolResult struct {
	Receipt    *PeerReceipt
	Deliveries []PeerDelivery
}
type PeerRoutingRecord struct {
	Kind, RequestID string // guidance is a host-created delivery wait, not a new peer proposal

	Proposal        PeerProposal
	State           string
	Decisions       []PeerDecisionResult
	ApprovedContent string
	Deliveries      []PeerDelivery
	Err             error
}
type PeerSnapshot struct {
	Revision  PeerRevision
	Groups    []PeerGroup
	Routes    []PeerRoutingRecord
	Decisions []PeerDecisionResult
}

type peerRoute struct {
	checkpoint     *checkpointStateOwner
	historical     bool
	pipelineTarget string             // Exact immutable graph target; never inferred from an alias.
	record         *coordinatorRecord // explicit host guidance has no new byProposal entry

	assignment *assignedAssignment

	row           PeerRoutingRecord
	source        *collaborationLease
	work          *collaborationWork
	context       context.Context
	cancel        context.CancelFunc
	stopGrant     func() bool
	remaining     int
	terminal      bool
	repairWaiting bool
	terminalState string
	terminalErr   error
	deliveries    []*peerDelivery
}
type peerDelivery struct {
	checkpoint *checkpointDeliveryObserver
	assignment *assignedAssignment

	row      PeerDelivery
	lease    *collaborationLease
	boundary *TaskHandle
	claimed  chan struct{}
	terminal bool
}
type collaborationPeers struct {
	options               PeerOptions
	proposals             chan PeerProposal
	receipts              chan PeerReceipt
	groups                map[string][]string
	groupRevision         uint64
	routes                []*peerRoute
	byID                  map[string]*peerRoute
	byKey                 map[string]*peerRoute
	decisions             []PeerDecisionResult
	byDecision            map[string]PeerDecisionResult
	pending, deliveries   int
	historicalPending     int
	policyClosed, stopped bool
}

func newCollaborationPeers(options *PeerOptions, workTimeout time.Duration) (*collaborationPeers, error) {
	if options == nil {
		return nil, nil
	}
	o := *options
	fields := []*int{&o.MaxPending, &o.MaxProposals, &o.MaxDeliveries, &o.MaxRecipients, &o.MaxContentBytes, &o.MaxDecisions, &o.ProposalCapacity, &o.ReceiptCapacity}
	defaults := []int{32, 128, 128, 32, 16 << 10, 1024, 32, 128}
	for i, p := range fields {
		if *p < 0 {
			return nil, errors.New("peer capacities cannot be negative")
		}
		if *p == 0 {
			*p = defaults[i]
		}
	}
	if o.Timeout < 0 {
		return nil, errors.New("peer timeout cannot be negative")
	}
	if o.Timeout == 0 {
		o.Timeout = time.Minute
		if o.Timeout > workTimeout {
			o.Timeout = workTimeout
		}
	}
	if o.Timeout > workTimeout {
		return nil, errors.New("peer timeout exceeds work timeout")
	}
	return &collaborationPeers{options: o, proposals: make(chan PeerProposal, o.ProposalCapacity), receipts: make(chan PeerReceipt, o.ReceiptCapacity), groups: make(map[string][]string), byID: make(map[string]*peerRoute), byKey: make(map[string]*peerRoute), byDecision: make(map[string]PeerDecisionResult)}, nil
}

// CollaborationPeerOperation prepares the fixed peer operation before Start.
// Input action is propose (key, content, recipients OR group) or receive. Identity
// and work come exclusively from C1's trusted Backend context. Bundled native
// external HTTP calls reject through ErrCollaborationOrigin. The operation never
// waits for host decisions, another model, or a native execution permit.
func CollaborationPeerOperation() CollaborationOperation {
	stringType := map[string]any{"type": "string", "minLength": 1}
	return protocolCollaborationOperation(CollaborationOperation{Name: "peer", Description: "Propose host-reviewed peer delivery or receive approved messages for the current work. Returns immediately; proposals do not grant approval.", InputSchema: map[string]any{
		"type": "object", "properties": map[string]any{"action": map[string]any{"type": "string", "enum": []string{"propose", "receive"}}, "key": stringType, "content": stringType, "recipients": map[string]any{"type": "array", "minItems": 1, "uniqueItems": true, "items": stringType}, "group": stringType, "targetStage": stringType}, "required": []string{"action"}, "additionalProperties": false,
	}, Execute: func(ctx context.Context, inv CollaborationInvocation, input json.RawMessage) (any, error) {
		callback := protocolCallbackFromContext(ctx)
		stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
		if !ok || stamp.membership == nil || stamp.controller == nil {
			return nil, ErrCollaborationTools
		}
		var args struct {
			Action, Key, Content, Group, TargetStage string
			Recipients                               []string
		}
		if err := json.Unmarshal(input, &args); err != nil {
			return nil, &toolInputError{"invalid peer input"}
		}
		h := stamp.membership.handle
		contextErr := ctx.Err()
		h.mu.Lock()
		callback.finishLocked(h)
		defer h.mu.Unlock()
		if err := h.collaborationInvocationLocked(contextErr, inv, stamp, "peer"); err != nil {
			return nil, err
		}
		if args.Action == "receive" {
			if args.Key != "" || args.Content != "" || args.Group != "" || len(args.Recipients) != 0 || args.TargetStage != "" {
				return nil, &toolInputError{"receive accepts only action"}
			}
			return PeerToolResult{Deliveries: h.peerInboxLocked(inv)}, nil
		}
		if args.Action != "propose" {
			return nil, &toolInputError{"unknown peer action"}
		}
		stamp.pipelineTarget = args.TargetStage
		receipt, err := h.peerProposeLocked(inv, stamp, args.Key, args.Content, args.Group, args.Recipients)
		if err != nil {
			return nil, err
		}
		return PeerToolResult{Receipt: &receipt, Deliveries: h.peerInboxLocked(inv)}, nil
	}})
}

func (h *Collaboration) PeerProposals() <-chan PeerProposal {
	if h.peers == nil || h.coordinator != nil {
		return nil
	}
	return h.peers.proposals
}
func (h *Collaboration) PeerReceipts() <-chan PeerReceipt {
	if h.peers == nil {
		return nil
	}
	return h.peers.receipts
}

func peerName(s string) bool {
	return len(s) > 0 && len(s) <= 256 && utf8.ValidString(s) && strings.TrimSpace(s) != ""
}
func peerAliases(values []string, limit int) ([]string, error) {
	if len(values) == 0 || len(values) > limit {
		return nil, &toolInputError{"invalid peer recipient count"}
	}
	out := append([]string(nil), values...)
	sort.Strings(out)
	for i, v := range out {
		if !peerName(v) || (i > 0 && out[i-1] == v) {
			return nil, &toolInputError{"invalid or duplicate peer recipient"}
		}
	}
	return out, nil
}

// SetPeerGroup explicitly updates host-owned group membership. It does not
// grant routing approval. Every successful update invalidates earlier revisions.
// Empty members remove the group. Membership must reference attached aliases.
func (h *Collaboration) SetPeerGroup(name string, members ...string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.peers
	if p == nil {
		return errors.New("peer routing is disabled")
	}
	if err := h.context.Err(); err != nil {
		return err
	}
	if h.protocolStoppedLocked() || p.stopped {
		return ErrClosed
	}
	if !peerName(name) {
		return errors.New("invalid peer group name")
	}
	var aliases []string
	var err error
	if len(members) > 0 {
		aliases, err = peerAliases(members, p.options.MaxRecipients)
		if err != nil {
			return err
		}
	}
	for _, alias := range aliases {
		if h.leases[alias] == nil {
			return ErrCollaborationTools
		}
	}
	if len(p.groups) >= h.options.MaxParticipants && p.groups[name] == nil && len(aliases) > 0 {
		return ErrWorkLimit
	}
	if p.groupRevision == math.MaxUint64 {
		h.stopLocked(ErrPeerDecision)
		return ErrPeerDecision
	}
	if h.journal != nil {
		if err := h.checkpointGroupLocked(name, aliases, p.groupRevision+1); err != nil {
			return err
		}
	}
	p.groupRevision++
	if len(aliases) == 0 {
		delete(p.groups, name)
	} else {
		p.groups[name] = aliases
	}
	return nil
}

// h.mu precedes all controller locks. Including the complete grant epochs means
// direct C1 SetToolGrants cannot accidentally leave old routing permits valid.
func (h *Collaboration) peerRevisionLocked(held ...*controller) PeerRevision {
	p := h.peers
	revision := PeerRevision{Membership: h.membershipRevision}
	if p != nil {
		revision.Groups = p.groupRevision
	}
	aliases := make([]string, 0, len(h.leases))
	for alias := range h.leases {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	hash := sha256.New()
	for _, alias := range aliases {
		lease := h.leases[alias]
		c := lease.agent.c
		locked := false
		for _, owner := range held {
			locked = locked || owner == c
		}
		if !locked {
			c.mu.Lock()
		}
		grant := c.collaborationTools.grantRevision
		if !locked {
			c.mu.Unlock()
		}
		fmt.Fprintf(hash, "%d:%s:%s:%d:%d;", len(alias), alias, c.id, lease.revision, grant)
	}
	revision.Grants = hex.EncodeToString(hash.Sum(nil))
	return revision
}
func (h *Collaboration) collaborationInvocationLocked(contextErr error, inv CollaborationInvocation, stamp collaborationExecution, operation string) error {
	if !h.assignmentCurrentLocked(stamp.assignment, inv.WorkID) {
		return ErrWorkStatusStale
	}
	if h.peers == nil {
		return errors.New("peer routing is disabled")
	}
	if contextErr != nil {
		return contextErr
	}
	if err := h.context.Err(); err != nil {
		return err
	}
	if h.finished || h.peers.stopped {
		return ErrClosed
	}
	c := stamp.controller
	c.mu.Lock()
	defer c.mu.Unlock()
	lease := stamp.membership
	state := c.collaborationTools
	if c.closed || c.running == nil || c.running.id != inv.TaskID || c.running.ctx.Err() != nil || c.membership != lease || h.leases[inv.Participant] != lease || lease.context.Err() != nil || state == nil || !state.grants[operation] || state.grantRevision != inv.GrantRevision || lease.revision != inv.MembershipRevision || c.id != inv.AgentID || stamp.correlation != inv.Correlation || inv.CollaborationID != h.id {
		return ErrCollaborationTools
	}
	if len(inv.WorkID) > 256 || !peerName(inv.Participant) {
		return &toolInputError{"peer correlation labels exceed the 256-byte limit"}
	}
	w := h.byID[inv.WorkID]
	if w == nil || w.routeContext == nil || w.routeContext.Err() != nil {
		return ErrCollaborationTools
	}
	return nil
}
func (h *Collaboration) peerProposeLocked(inv CollaborationInvocation, stamp collaborationExecution, key, content, group string, recipients []string, parents ...*coordinatorRecord) (PeerReceipt, error) {
	p := h.peers
	if stamp.pipelineTarget != "" && (h.pipeline == nil || !peerName(stamp.pipelineTarget) || group != "" || len(recipients) != 1) {
		return PeerReceipt{}, ErrPipeline
	}
	if err := h.connectionRecipientsLocked(inv.Participant, group, recipients); err != nil {
		return PeerReceipt{}, err
	}
	if h.reviewEnabled() && stamp.recipe == nil {
		return PeerReceipt{}, ErrReviewRevise
	}
	if len(recipients) > p.options.MaxRecipients || !peerName(key) || !utf8.ValidString(content) || strings.TrimSpace(content) == "" || len(content) > p.options.MaxContentBytes || (group != "" && !peerName(group)) || (group == "") == (len(recipients) == 0) {
		return PeerReceipt{}, &toolInputError{"peer proposal requires bounded key/content and recipients or group"}
	}
	keyParts := []string{inv.WorkID, inv.Participant, inv.AgentID, key}
	if h.pipeline != nil {
		keyParts = append(keyParts, inv.AssignmentID, fmt.Sprint(inv.Epoch))
	}
	keyBytes, _ := json.Marshal(keyParts)
	dedup := string(keyBytes)
	if old := p.byKey[dedup]; old != nil {
		requestRecipients := append([]string(nil), recipients...)
		sort.Strings(requestRecipients)
		if old.pipelineTarget != stamp.pipelineTarget || !sameRecipe(old.row.Proposal.ReviewRevise, stamp.recipe) || old.row.Proposal.Content != content || old.row.Proposal.Group != group || !reflect.DeepEqual(old.row.Proposal.Recipients, requestRecipients) {
			return PeerReceipt{}, ErrPeerConflict
		}
		return PeerReceipt{ProposalID: old.row.Proposal.ProposalID, WorkID: inv.WorkID, State: "proposed"}, nil
	}
	aliases := recipients
	var err error
	if group != "" {
		aliases = p.groups[group]
		if len(aliases) == 0 {
			return PeerReceipt{}, &toolInputError{"unknown or empty peer group"}
		}
	}
	aliases, err = peerAliases(aliases, p.options.MaxRecipients)
	if err != nil {
		return PeerReceipt{}, err
	}
	// Closing legacy intake still permits a child of validated live repair
	// guidance. Initial proposals remain closed; lifecycle stop revokes both.
	if h.coordinator != nil && (h.stopping || h.finished || (!h.accepting && h.room == nil && len(parents) == 0) || h.coordinator.closed || h.coordinator.stopped[inv.WorkID]) {
		return PeerReceipt{}, ErrCoordinatorClosed
	}
	if p.policyClosed {
		return PeerReceipt{}, ErrPeerPolicyClosed
	}
	if len(p.routes) >= p.options.MaxProposals || p.pending >= p.options.MaxPending {
		h.stopLocked(ErrCollaborationOverflow)
		return PeerReceipt{}, ErrCollaborationOverflow
	}
	candidates := make([]CollaborationParticipant, 0, len(aliases))
	for _, alias := range aliases {
		lease := h.leases[alias]
		if lease == nil || lease.context.Err() != nil {
			return PeerReceipt{}, ErrCollaborationTools
		}
		candidates = append(candidates, CollaborationParticipant{Participant: alias, AgentID: lease.agent.c.id})
	}
	w := h.byID[inv.WorkID]
	var parent *coordinatorRecord
	if len(parents) > 0 {
		parent = parents[0]
	}
	var routeCtx context.Context
	var cancel context.CancelFunc
	if h.limits != nil {
		routeCtx, cancel = context.WithCancel(w.routeContext)
	} else if parent != nil {
		routeCtx, cancel = context.WithDeadline(w.routeContext, parent.row.Request.RootDeadline)
	} else {
		routeCtx, cancel = context.WithTimeout(w.routeContext, p.options.Timeout)
	}
	deadline, _ := routeCtx.Deadline()
	created, deadline, deadlineErr := h.rootLimitDeadlineLocked(w, parent, deadline)
	if deadlineErr != nil {
		cancel()
		return PeerReceipt{}, deadlineErr
	}
	requested := append([]string(nil), recipients...)
	sort.Strings(requested)
	proposal := PeerProposal{ReviewRevise: copyRecipeReference(stamp.recipe), AssignmentID: inv.AssignmentID, Epoch: inv.Epoch, Correlation: inv.Correlation, ProposalID: newID(), Key: key, AgentID: inv.AgentID, TaskID: inv.TaskID, MembershipRevision: inv.MembershipRevision, GrantRevision: inv.GrantRevision, Recipients: requested, Group: group, Content: content, Candidates: candidates, Revision: h.peerRevisionLocked(), CreatedAt: created, Deadline: deadline.UTC()}
	route := &peerRoute{pipelineTarget: stamp.pipelineTarget, row: PeerRoutingRecord{Proposal: proposal, State: "pending"}, source: stamp.membership, work: w, context: routeCtx, cancel: cancel}
	c := stamp.controller
	c.mu.Lock()
	if c.running != nil {
		route.assignment = stamp.assignment
	}
	route.stopGrant = context.AfterFunc(c.collaborationTools.grantContext, cancel)
	c.mu.Unlock()
	if h.coordinator == nil {
		if err := h.checkpointPeerProposalLocked(route); err != nil {
			route.stopGrant()
			cancel()
			return PeerReceipt{}, err
		}
	}
	p.routes = append(p.routes, route)
	p.byID[proposal.ProposalID] = route
	p.byKey[dedup] = route
	p.pending++
	w.peerActive++
	var outputErr error
	if h.coordinator != nil {
		outputErr = h.coordinatorProposalLocked(route, CoordinatorEffects{}, parent)
		if outputErr != nil {
			h.peerFinishLocked(route, "rejected", outputErr)
		}
	} else {
		select {
		case p.proposals <- copyPeerProposal(proposal):
		default:
			h.stopLocked(ErrCollaborationOverflow)
			outputErr = ErrCollaborationOverflow
		}
	}
	go h.peerWatch(route)
	if h.limits != nil {
		// Original roots now use SDK expiry, so wake the existing nearest-timer
		// owner even while the source native turn is still running.
		h.signal()
	}
	return PeerReceipt{ProposalID: proposal.ProposalID, WorkID: inv.WorkID, State: "proposed"}, outputErr
}
func (h *Collaboration) peerWatch(route *peerRoute) {
	<-route.context.Done()
	h.mu.Lock()
	defer h.mu.Unlock()
	if !route.terminal && route.remaining == 0 {
		h.peerFinishLocked(route, "cancelled", route.context.Err())
	}
}
func (h *Collaboration) peerFinishLocked(route *peerRoute, state string, err error) {
	if route.terminal {
		return
	}
	route.terminal = true
	route.row.State = state
	route.row.Err = err
	h.checkpointPeerClosedLocked(route)
	h.coordinatorRouteFinishedLocked(route)
	h.peers.pending--
	route.work.peerActive--
	route.stopGrant()
	route.cancel()
	if route.work.row.Outcome != nil && route.work.peerActive == 0 {
		route.work.routeCancel()
	}
	h.peerReceiptLocked(PeerReceipt{ProposalID: route.row.Proposal.ProposalID, WorkID: route.row.Proposal.WorkID, State: state, Err: err})
	h.signal()
}
func (h *Collaboration) peerReceiptLocked(receipt PeerReceipt) {
	select {
	case h.peers.receipts <- receipt:
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
}

func copyPeerProposal(p PeerProposal) PeerProposal {
	p.ReviewRevise = copyRecipeReference(p.ReviewRevise)
	p.Recipients = append([]string(nil), p.Recipients...)
	p.Candidates = append([]CollaborationParticipant(nil), p.Candidates...)
	return p
}
func copyPeerDecision(d PeerDecision) PeerDecision {
	d.Recipients = append([]string(nil), d.Recipients...)
	return d
}
func copyPeerDecisionResult(r PeerDecisionResult) PeerDecisionResult {
	r.Decision = copyPeerDecision(r.Decision)
	return r
}
func copyPeerDelivery(d PeerDelivery) PeerDelivery {
	if d.Repair != nil {
		repair := *d.Repair
		d.Repair = &repair
	}
	d.Outcome.Result = copyResult(d.Outcome.Result)
	return d
}

func (h *Collaboration) peerDecisionLocked(input PeerDecision) {
	p := h.peers
	// Reject oversized host input before retaining or copying it. Existing
	// accepted routes still have complete recoverable terminal history.
	if len(input.ID) > 256 || len(input.ProposalID) > 256 || len(input.WorkID) > 256 || len(input.Kind) > 16 || len(input.Revision.Grants) > 64 || len(input.Content) > p.options.MaxContentBytes || len(input.Reason) > p.options.MaxContentBytes || len(input.Recipients) > p.options.MaxRecipients {
		h.stopLocked(ErrCollaborationOverflow)
		return
	}
	for _, alias := range input.Recipients {
		if len(alias) > 256 {
			h.stopLocked(ErrCollaborationOverflow)
			return
		}
	}
	decision := copyPeerDecision(input)
	old, duplicate := p.byDecision[decision.ID]
	if duplicate && reflect.DeepEqual(old.Decision, decision) {
		return
	}
	if len(p.decisions) >= p.options.MaxDecisions {
		h.stopLocked(ErrCollaborationOverflow)
		return
	}
	result := PeerDecisionResult{Decision: decision}
	route := p.byID[decision.ProposalID]
	if duplicate {
		result.Err = ErrPeerConflict
	} else {
		result.Err = h.peerCommitLocked(route, decision)
	}
	result.Applied = result.Err == nil
	p.decisions = append(p.decisions, copyPeerDecisionResult(result))
	if peerName(decision.ID) && !duplicate {
		p.byDecision[decision.ID] = copyPeerDecisionResult(result)
	}
	if route != nil && !route.historical {
		route.row.Decisions = append(route.row.Decisions, copyPeerDecisionResult(result))
	}
	if result.Err != nil {
		h.peerReceiptLocked(PeerReceipt{ProposalID: decision.ProposalID, WorkID: decision.WorkID, State: "decision_rejected", Err: result.Err})
	}
}

// peerCommitPlan describes validated routing intents without applying them.
type peerCommitPlan struct {
	prepared    []*peerDelivery
	assignments []*assignedAssignment

	aliases []string
	leases  []*collaborationLease
	content string
	reject  bool
}

// peerPrepareLocked validates the decision and available routing capacity against
// the supplied group view without routing effects. Callers retain h.mu through
// their final transaction validation and application.
func (h *Collaboration) peerPrepareLocked(route *peerRoute, d PeerDecision, groups map[string][]string) (peerCommitPlan, error) {
	if route != nil && route.historical {
		return peerCommitPlan{}, ErrWorkUnresolved
	}
	if route != nil && route.assignment != nil && route.assignment.retired {
		return peerCommitPlan{}, ErrWorkOwnership
	}
	var plan peerCommitPlan
	p := h.peers
	if !peerName(d.ID) || route == nil || route.terminal || route.row.State != "pending" || d.WorkID != route.row.Proposal.WorkID || p.stopped || p.policyClosed {
		return plan, ErrPeerDecision
	}
	if !utf8.ValidString(d.Reason) || len(d.Reason) > p.options.MaxContentBytes || !utf8.ValidString(d.Content) || len(d.Content) > p.options.MaxContentBytes {
		return plan, ErrPeerDecision
	}
	if err := h.context.Err(); err != nil {
		return plan, err
	}
	if err := route.context.Err(); err != nil {
		return plan, err
	}
	now := time.Now()
	if h.limits != nil {
		now = h.limitClock.Now()
	}
	if !now.Before(route.row.Proposal.Deadline) {
		return plan, context.DeadlineExceeded
	}
	if d.Revision != h.peerRevisionLocked() {
		return plan, ErrPeerDecision
	}
	proposal := route.row.Proposal
	c := route.source.agent.c
	c.mu.Lock()
	state := c.collaborationTools
	valid := h.leases[proposal.Participant] == route.source && c.membership == route.source && !c.closed && route.source.context.Err() == nil && state.grantRevision == proposal.GrantRevision && state.grants["peer"]
	c.mu.Unlock()
	if !valid {
		return plan, ErrCollaborationTools
	}
	if d.Kind == "reject" {
		if len(d.Recipients) != 0 || d.Content != "" {
			return plan, ErrPeerDecision
		}
		plan.reject = true
		return plan, nil
	}
	aliases, err := peerAliases(d.Recipients, p.options.MaxRecipients)
	if err != nil {
		return plan, ErrPeerDecision
	}
	content := proposal.Content
	switch d.Kind {
	case "approve":
		expected := make([]string, len(proposal.Candidates))
		for i, candidate := range proposal.Candidates {
			expected[i] = candidate.Participant
		}
		if d.Content != "" || !reflect.DeepEqual(aliases, expected) {
			return plan, ErrPeerDecision
		}
		if proposal.Group != "" && !reflect.DeepEqual(groups[proposal.Group], expected) {
			return plan, ErrPeerDecision
		}
	case "redirect":
		if strings.TrimSpace(d.Content) == "" {
			return plan, ErrPeerDecision
		}
		content = d.Content
	default:
		return plan, ErrPeerDecision
	}
	if err := h.connectionRecipientsLocked(proposal.Participant, "", aliases); err != nil {
		return plan, err
	}
	leases := make([]*collaborationLease, len(aliases))
	assignments := make([]*assignedAssignment, len(aliases))
	for i, alias := range aliases {
		lease := h.leases[alias]
		if lease == nil || lease.context.Err() != nil {
			return plan, ErrCollaborationTools
		}
		target := lease.agent.c
		target.mu.Lock()
		valid := !target.closed && target.membership == lease
		target.mu.Unlock()
		if !valid {
			return plan, ErrCollaborationTools
		}
		if d.Kind == "approve" && proposal.Candidates[i].AgentID != target.id {
			return plan, ErrPeerDecision
		}
		if route.work.pipeline != nil {
			var err error
			assignments[i], err = h.pipelineTargetLocked(route, lease)
			if err != nil {
				return plan, err
			}
		}
		leases[i] = lease
	}
	if len(leases) > p.options.MaxDeliveries-p.deliveries {
		return plan, ErrCollaborationOverflow
	}
	return peerCommitPlan{assignments: assignments, aliases: aliases, leases: leases, content: content}, nil
}

// peerCommitLocked prepares and applies standalone peer decisions. Coordinated
// decisions use coordinatorCommitLocked to combine preparation and application
// directly with the other room state effects.
func (h *Collaboration) peerCommitLocked(route *peerRoute, d PeerDecision) error {
	plan, err := h.peerPrepareLocked(route, d, h.peers.groups)
	if err != nil {
		if errors.Is(err, ErrCollaborationOverflow) {
			h.stopLocked(err)
		}
		return err
	}
	if h.journal != nil {
		return h.checkpointPeerCommitLocked(route, d, plan)
	}
	h.peerApplyLocked(route, plan)
	return nil
}

func (h *Collaboration) peerPrepareDeliveryLocked(route *peerRoute, plan peerCommitPlan, i int, repair *CoordinatorRepair) *peerDelivery {
	proposal, lease := route.row.Proposal, plan.leases[i]
	delivery := &peerDelivery{lease: lease, claimed: make(chan struct{}), row: PeerDelivery{SenderAssignmentID: proposal.AssignmentID, SenderEpoch: proposal.Epoch, Correlation: Correlation{CollaborationID: h.id, WorkID: proposal.WorkID, Participant: plan.aliases[i]}, ID: newID(), ProposalID: proposal.ProposalID, AgentID: lease.agent.c.id, Sender: proposal.Participant, SenderAgentID: proposal.AgentID, SenderTaskID: proposal.TaskID, Content: plan.content, State: "approved"}}
	if repair != nil {
		delivery.row.Purpose = "repair"
		delivery.row.Repair = repair
	}
	if route.work.pipeline != nil {
		a := plan.assignments[i]
		delivery.assignment = a
		delivery.row.AssignmentID = a.row.AssignmentID
		delivery.row.Epoch = a.row.Epoch
	} else if route.work.assigned != nil {
		for _, a := range route.work.assigned.assignments {
			if a.lease == lease {
				delivery.assignment = a
				delivery.row.AssignmentID = a.row.AssignmentID
				delivery.row.Epoch = a.row.Epoch
				break
			}
		}
	}
	return delivery
}

// peerApplyLocked installs prepared routing intents after all transaction
// validation succeeds. Delivery goroutines observe committed state after h.mu
// is released.
func (h *Collaboration) peerApplyLocked(route *peerRoute, plan peerCommitPlan) {
	if plan.reject {
		h.peerFinishLocked(route, "rejected", nil)
		return
	}
	p := h.peers
	proposal := route.row.Proposal
	leases, content := plan.leases, plan.content
	if route.work.pipeline != nil {
		if len(plan.assignments) != len(leases) {
			h.peerFinishLocked(route, "rejected", ErrPipeline)
			return
		}
		for _, a := range plan.assignments {
			if !h.pipelineTargetEligibleLocked(route.work, a) {
				h.peerFinishLocked(route, "rejected", ErrPipeline)
				return
			}
		}
	}
	route.row.State = "approved"
	route.row.ApprovedContent = content
	route.remaining = len(leases)
	p.deliveries += len(leases)
	for i := range leases {
		var delivery *peerDelivery
		if len(plan.prepared) != 0 {
			delivery = plan.prepared[i]
		} else {
			var repair *CoordinatorRepair
			if route.repairWaiting {
				r := h.coordinatorForRouteLocked(route)
				q := r.row.Request
				repair = &CoordinatorRepair{RequestID: q.ID, RootID: q.RootID, ParentID: q.ParentID, Attempt: q.Attempt, Deadline: r.deadline, RootDeadline: q.RootDeadline}
			}
			delivery = h.peerPrepareDeliveryLocked(route, plan, i, repair)
		}
		route.deliveries = append(route.deliveries, delivery)
		go h.peerDeliver(route, delivery)
	}
	h.peerReceiptLocked(PeerReceipt{ProposalID: proposal.ProposalID, WorkID: proposal.WorkID, State: "approved"})
}

func (h *Collaboration) peerInboxLocked(inv CollaborationInvocation) []PeerDelivery {
	var out []PeerDelivery
	for _, route := range h.peers.routes {
		if route.terminal || route.context.Err() != nil {
			continue
		}
		if !h.policyNow().Before(route.row.Proposal.Deadline) {
			h.expirePeerRouteLocked(route)
			continue
		}
		for _, delivery := range route.deliveries {
			if delivery.terminal || delivery.row.State != "waiting" || delivery.row.Participant != inv.Participant || delivery.row.AgentID != inv.AgentID || delivery.row.WorkID != inv.WorkID {
				continue
			}
			c := delivery.lease.agent.c
			c.mu.Lock()
			same := c.running != nil && c.running.handle == delivery.boundary && c.running.id == inv.TaskID && (delivery.assignment == nil || c.running.assignment == delivery.assignment && delivery.assignment.row.Epoch == delivery.row.Epoch)
			c.mu.Unlock()
			if !same {
				continue
			}
			row := delivery.row
			row.Mode, row.TaskID, row.State = "tool", inv.TaskID, "delivered"
			if err := h.checkpointObserveDeliveryLocked(delivery, row, inv.TaskID, checkpointSafeError{Category: "none"}); err != nil {
				continue
			}
			delivery.row = row
			h.peerSettleDeliveryLocked(route, delivery, Outcome{}, nil, "delivered")
			close(delivery.claimed)
			out = append(out, copyPeerDelivery(delivery.row))
		}
	}
	return out
}

func (h *Collaboration) expirePeerRouteLocked(route *peerRoute) {
	if h.coordinator != nil {
		if rec := h.coordinator.byProposal[route.row.Proposal.ProposalID]; rec != nil {
			h.coordinatorTerminateLocked(rec, "expired", context.DeadlineExceeded)
			return
		}
	}
	route.terminalState, route.terminalErr = "expired", context.DeadlineExceeded
	route.cancel()
	if route.remaining == 0 {
		h.peerFinishLocked(route, "expired", context.DeadlineExceeded)
	}
}

func (h *Collaboration) peerDeliver(route *peerRoute, delivery *peerDelivery) {
	defer runtime.KeepAlive(delivery.lease.agent)
	h.mu.Lock()
	if delivery.terminal {
		h.mu.Unlock()
		return
	}
	if delivery.assignment != nil && (delivery.assignment.retired || delivery.assignment.blocked || (route.work.pipeline != nil && !h.pipelineTargetEligibleLocked(route.work, delivery.assignment))) {
		h.peerSettleDeliveryLocked(route, delivery, Outcome{}, ErrWorkOwnership, "invalidated")
		h.mu.Unlock()
		return
	}
	if route.context.Err() != nil || delivery.lease.context.Err() != nil {
		err := errors.Join(route.context.Err(), delivery.lease.context.Err())
		h.peerSettleDeliveryLocked(route, delivery, Outcome{}, err, "cancelled")
		h.mu.Unlock()
		return
	}
	c := delivery.lease.agent.c
	c.mu.Lock()
	var candidate *TaskHandle
	boundaryTaskID := ""
	if c.running != nil && c.running.correlation.WorkID == delivery.row.WorkID && c.running.ctx.Err() == nil && (delivery.assignment == nil || c.running.assignment == delivery.assignment && delivery.assignment.row.Epoch == delivery.row.Epoch) {
		candidate, boundaryTaskID = c.running.handle, c.running.id
	}
	c.mu.Unlock()
	if candidate != nil {
		row := delivery.row
		row.State = "waiting"
		if err := h.checkpointObserveDeliveryLocked(delivery, row, boundaryTaskID, checkpointSafeError{Category: "none"}); err != nil {
			h.peerSettleDeliveryLocked(route, delivery, Outcome{}, err, "cancelled")
			h.mu.Unlock()
			return
		}
		delivery.boundary, delivery.row = candidate, row
	}
	boundary := delivery.boundary
	h.mu.Unlock()
	if boundary != nil {
		select {
		case <-delivery.claimed:
		case <-boundary.done:
		case <-route.context.Done():
		case <-delivery.lease.context.Done():
		}
	}
	h.mu.Lock()
	if delivery.terminal {
		h.mu.Unlock()
		return
	}
	if delivery.assignment != nil && (delivery.assignment.retired || delivery.assignment.blocked || (route.work.pipeline != nil && !h.pipelineTargetEligibleLocked(route.work, delivery.assignment))) {
		h.peerSettleDeliveryLocked(route, delivery, Outcome{}, ErrWorkOwnership, "invalidated")
		h.mu.Unlock()
		return
	}
	if err := errors.Join(route.context.Err(), delivery.lease.context.Err()); err != nil {
		h.peerSettleDeliveryLocked(route, delivery, Outcome{}, err, "cancelled")
		h.mu.Unlock()
		return
	}
	// This claim wins over all later peer-inbox reads, even while submission waits
	// for a synchronous acceptance callback. No SDK lock encloses submitOwned.
	row := delivery.row
	row.State, row.Mode = "dispatching", "turn"
	if err := h.checkpointObserveDeliveryLocked(delivery, row, boundaryTaskID, checkpointSafeError{Category: "none"}); err != nil {
		h.peerSettleDeliveryLocked(route, delivery, Outcome{}, err, "cancelled")
		h.mu.Unlock()
		return
	}
	delivery.row = row
	payload := copyPeerDelivery(delivery.row)
	kind := "peer"
	if route.repairWaiting {
		kind = "repair"
	}
	h.mu.Unlock()
	encoded, _ := json.Marshal(payload)
	rootID := ""
	deadline := payload.Repair
	sourceDeadline := route.row.Proposal.Deadline
	if deadline != nil {
		rootID = deadline.RootID
		sourceDeadline = deadline.Deadline
	}
	result, err := h.runNativeIntent(route.context, collaborationNativeIntent{deliveryID: payload.ID, assignment: delivery.assignment, kind: kind, rootID: rootID, proposalID: payload.ProposalID, deadline: sourceDeadline, lease: delivery.lease, correlation: payload.Correlation, prompt: string(encoded), event: func(e Event) { h.peerEmit(delivery, e) }})
	h.mu.Lock()
	delivery.row.TaskID = result.TaskID
	if errors.Is(err, ErrBackpressure) && !errors.Is(err, ErrCollaborationLimit) {
		h.stopLocked(ErrCollaborationOverflow)
	}
	state := "completed"
	if err != nil {
		state = "failed"
	}
	if route.context.Err() != nil || delivery.lease.context.Err() != nil {
		state = "cancelled"
		err = errors.Join(err, route.context.Err(), delivery.lease.context.Err())
	}
	h.peerSettleDeliveryLocked(route, delivery, Outcome{Result: result, Err: err}, err, state)
	h.mu.Unlock()
}
func (h *Collaboration) peerSettleDeliveryLocked(route *peerRoute, delivery *peerDelivery, outcome Outcome, err error, state string) {
	if delivery.terminal {
		return
	}
	if o := delivery.checkpoint; o != nil && o.row.Phase != state {
		row := delivery.row
		row.State = state
		_ = h.checkpointObserveDeliveryLocked(delivery, row, o.row.BoundaryTaskID, checkpointClassifyError(err))
	}
	delivery.terminal = true
	delivery.row.State = state
	delivery.row.Outcome = outcome
	delivery.row.Outcome.Err = err
	route.remaining--
	h.peers.deliveries--
	if route.remaining == 0 {
		var failure error
		for _, d := range route.deliveries {
			failure = errors.Join(failure, d.row.Outcome.Err)
		}
		terminal := route.completion(failure != nil)
		if terminal == "" {
			return
		}
		if route.context.Err() != nil {
			failure = errors.Join(failure, route.context.Err())
		}
		if route.terminalState != "" {
			failure = errors.Join(failure, route.terminalErr)
		}
		h.peerFinishLocked(route, terminal, failure)
	}
}
func (route *peerRoute) completion(failed bool) string {
	if route.remaining != 0 || route.repairWaiting && route.context.Err() == nil {
		return ""
	}
	if route.terminalState != "" {
		return route.terminalState
	}
	if route.context.Err() != nil {
		return "cancelled"
	}
	if failed {
		return "failed"
	}
	return "completed"
}
func (delivery *peerDelivery) retires(retired bool) bool {
	return !delivery.terminal && retired && (delivery.row.State == "approved" || delivery.row.State == "waiting")
}

func (h *Collaboration) peerBusyLocked(participant string) bool {
	if h.peers == nil {
		return false
	}
	for _, route := range h.peers.routes {
		if route.terminal {
			continue
		}
		if route.row.Proposal.Participant == participant {
			return true
		}
		for _, d := range route.deliveries {
			if !d.terminal && d.row.Participant == participant {
				return true
			}
		}
	}
	return false
}
func (h *Collaboration) peerStopLocked() {
	if h.peers == nil {
		return
	}
	h.peers.stopped = true
	for _, route := range h.peers.routes {
		if !route.terminal {
			route.cancel()
		}
	}
}
func (h *Collaboration) peerPolicyClosedLocked() {
	h.peers.policyClosed = true
	for _, route := range h.peers.routes {
		if !route.terminal && route.row.State == "pending" {
			h.peerFinishLocked(route, "rejected", ErrPeerPolicyClosed)
		}
	}
}
func (h *Collaboration) peerSnapshotLocked() *PeerSnapshot {
	p := h.peers
	if p == nil {
		return nil
	}
	snapshot := &PeerSnapshot{Revision: h.peerRevisionLocked()}
	for name, aliases := range p.groups {
		snapshot.Groups = append(snapshot.Groups, PeerGroup{Name: name, Participants: append([]string(nil), aliases...)})
	}
	sort.Slice(snapshot.Groups, func(i, j int) bool { return snapshot.Groups[i].Name < snapshot.Groups[j].Name })
	for _, route := range p.routes {
		row := route.row
		row.Proposal = copyPeerProposal(row.Proposal)
		row.Decisions = nil
		row.Deliveries = nil
		for _, result := range route.row.Decisions {
			row.Decisions = append(row.Decisions, copyPeerDecisionResult(result))
		}
		for _, delivery := range route.deliveries {
			row.Deliveries = append(row.Deliveries, copyPeerDelivery(delivery.row))
		}
		snapshot.Routes = append(snapshot.Routes, row)
	}
	for _, result := range p.decisions {
		snapshot.Decisions = append(snapshot.Decisions, copyPeerDecisionResult(result))
	}
	return snapshot
}

// peerEmit captures the controller-stamped task identity at acceptance, before
// Backend.Run can begin. The normal emit path still owns event backpressure.
func (h *Collaboration) peerEmit(delivery *peerDelivery, e Event) {
	h.mu.Lock()
	if e.AgentID == delivery.row.AgentID && e.Correlation == delivery.row.Correlation && e.TaskID != "" {
		delivery.row.TaskID = e.TaskID
		switch e.Type {
		case "task.queued":
			delivery.row.State = "queued"
		case "task.started":
			delivery.row.State = "running"
		}
	}
	h.mu.Unlock()
	h.emit(e)
}

// peerOwnsEventLocked supplies exact recipient-turn attribution to an optional
// lifetime observer. The caller holds h.mu. A work ID or current instance alone
// never proves ownership; the SDK-recorded task and original lease must match.
func (h *Collaboration) peerOwnsEventLocked(c *controller, e Event) bool {
	if h.peers == nil || e.TaskID == "" || e.AgentID != c.id || e.CollaborationID != h.id || h.byID[e.WorkID] == nil {
		return false
	}
	for _, route := range h.peers.routes {
		for _, d := range route.deliveries {
			if d.row.TaskID == e.TaskID && d.row.AgentID == e.AgentID && d.row.Correlation == e.Correlation && d.lease.agent.c == c && h.leases[e.Participant] == d.lease {
				return true
			}
		}
	}
	return false
}
