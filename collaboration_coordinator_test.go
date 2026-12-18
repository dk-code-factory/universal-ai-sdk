package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type coordinatorFixture struct {
	*peerFixture
	decisions chan CoordinatorDecision
	bridge    *CollaborationBridge
}

func newCoordinatorFixture(t *testing.T, prebound bool, adjust func(*CoordinatorOptions), factories ...func(chan<- collaborationToolSession) Backend) *coordinatorFixture {
	t.Helper()
	return coordinatorJournalFixture(t, prebound, adjust, nil, factories...)
}
func coordinatorJournalFixture(t *testing.T, prebound bool, adjust func(*CoordinatorOptions), journal *CheckpointJournalOptions, factories ...func(chan<- collaborationToolSession) Backend) *coordinatorFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	f := &coordinatorFixture{peerFixture: &peerFixture{work: make(chan Work, 16), control: make(chan CollaborationControl, 16), sessions: make(chan collaborationToolSession, 32), cancel: cancel}, decisions: make(chan CoordinatorDecision, 32)}
	co := CoordinatorOptions{Decisions: f.decisions, Timeout: 5 * time.Second}
	if adjust != nil {
		adjust(&co)
	}
	var err error
	f.h, err = newCollaboration(ctx, collaborationOptions{Journal: journal, CollaborationOptions: CollaborationOptions{Work: f.work, Control: f.control, EventCapacity: 2048, OutcomeCapacity: 64, WorkTimeout: 12 * time.Second, Peers: &PeerOptions{Timeout: 10 * time.Second, ReceiptCapacity: 256}, Coordinator: &co}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			_ = f.h.Close()
			if f.team != nil {
				_ = f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("coordinator cleanup timed out")
		}
		runtime.KeepAlive(f.agents)
	})
	f.bridge = mustBridge(t, CollaborationPeerOperation(), CollaborationCoordinatorOperation())
	configs := make(map[string]AgentConfig)
	for _, alias := range []string{"a", "b", "c"} {
		tools := []Tool{f.bridge.Tool()}
		if prebound {
			tools, err = f.h.Tools(alias, CollaborationPeerOperation(), CollaborationCoordinatorOperation())
			if err != nil {
				t.Fatal(err)
			}
		}
		configs[alias] = AgentConfig{Provider: Codex, Tools: tools}
	}
	backend := toolSessionBackend(f.sessions)
	if len(factories) > 0 {
		backend = factories[0](f.sessions)
	}
	f.team, err = New(Options{Concurrency: 1, Backend: backend, Agents: configs, Prices: testPrices()})
	if err != nil {
		cancel()
		t.Fatal(err)
	}

	for _, alias := range []string{"a", "b", "c"} {
		a, err := f.team.Start(ctx, alias)
		if err != nil {
			t.Fatal(err)
		}
		f.agents = append(f.agents, a)
		if !prebound {
			if err = f.bridge.Bind(f.h, alias, a); err != nil {
				t.Fatal(err)
			}
		}
		if err = f.h.Attach(alias, a); err != nil {
			t.Fatal(err)
		}
	}
	return f
}
func coordinateCall(t *testing.T, s collaborationToolSession, input any) (PeerToolResult, error) {
	t.Helper()
	raw, _ := json.Marshal(input)
	for _, tool := range s.request.Agent.Tools {
		if tool.Name == "collaboration" {
			raw, _ = json.Marshal(map[string]any{"operation": "coordinate", "input": input})
			out, err := tool.Execute(s.ctx, raw)
			if err != nil {
				return PeerToolResult{}, err
			}
			return out.(PeerToolResult), nil
		}
		if tool.Name == "collaboration_coordinate" {
			out, err := tool.Execute(s.ctx, raw)
			if err != nil {
				return PeerToolResult{}, err
			}
			return out.(PeerToolResult), nil
		}
	}
	t.Fatal("coordinate tool missing")
	return PeerToolResult{}, nil
}
func coordinatorDecisionFor(r CoordinatorRequest, id, kind string) CoordinatorDecision {
	d := CoordinatorDecision{ID: id, RequestID: r.ID, ProposalID: r.Proposal.ProposalID, WorkID: r.Proposal.WorkID, Kind: kind, Revision: r.Revision}
	if kind == "accept" {
		for _, p := range r.Proposal.Candidates {
			d.Recipients = append(d.Recipients, p.Participant)
		}
	}
	return d
}
func coordinatorResultFor(t *testing.T, h *Collaboration, id string) CoordinatorResult {
	t.Helper()
	for {
		r := collabReceive(t, h.CoordinatorResults())
		if r.Decision.ID == id {
			return r
		}
	}
}
func assertCoordinatorUnchanged(t *testing.T, before, after CollaborationSnapshot) {
	t.Helper()
	if before.Coordinator.Revision != after.Coordinator.Revision || !reflect.DeepEqual(before.Coordinator.Metadata, after.Coordinator.Metadata) || !reflect.DeepEqual(before.Peers.Groups, after.Peers.Groups) || !reflect.DeepEqual(before.Participants, after.Participants) {
		t.Fatalf("partial transaction: before=%+v after=%+v", before, after)
	}
}
func TestCoordinatorAtomicRouteStateAndHostValidation(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan CoordinatorRequest, 1), make(chan struct{})
			var h *Collaboration
			f := newCoordinatorFixture(t, prebound, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(ctx context.Context, r CoordinatorRequest, d CoordinatorDecision) error {
					_ = h.Snapshot()
					_ = h.ID() // Reentry must not encounter an SDK lock.
					select {
					case entered <- r:
					case <-ctx.Done():
						return ctx.Err()
					}
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
					d.Effects.Metadata[0].Values["role"] = "callback copy"
					return nil
				}
			})
			h = f.h
			source := f.start(t, "atomic", "a")
			schemas := mustCoordinatorJSON(source.request.Agent.Tools[0].InputSchema)
			peerPropose(t, source, "atomic", "b")
			req := collabReceive(t, h.CoordinatorRequests())
			if h.PeerProposals() != nil || len(req.Participants) != 3 || req.Work.WorkID != "atomic" || req.RootID != req.ID || req.RootDeadline.Before(req.Deadline) {
				t.Fatal(req)
			}
			d := coordinatorDecisionFor(req, "all-effects", "accept")
			d.Effects = CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"role": "reviewer"}}}, Groups: []CoordinatorGroup{{Name: "reviewers", Participants: []string{"b"}}}, Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer", "coordinate"}}}, Membership: []CoordinatorMembership{{Participant: "c", Detach: true}}}
			before := h.Snapshot()
			f.decisions <- d
			validated := collabReceive(t, entered)
			if validated.ID != req.ID {
				t.Fatal(validated)
			}
			assertCoordinatorUnchanged(t, before, h.Snapshot())
			close(release)
			result := coordinatorResultFor(t, h, d.ID)
			if !result.Applied || result.Err != nil {
				t.Fatal(result)
			}
			after := h.Snapshot()
			if len(after.Participants) != 2 || after.Coordinator.Metadata[0].Values["role"] != "reviewer" || after.Peers.Groups[0].Participants[0] != "b" || after.Peers.Revision.Grants == before.Peers.Revision.Grants || after.Peers.Routes[0].State != "approved" {
				t.Fatal(after)
			}
			if !reflect.DeepEqual(schemas, mustCoordinatorJSON(source.request.Agent.Tools[0].InputSchema)) {
				t.Fatal("tool schema changed")
			}
			// Coordinator inputs/outputs and snapshots cannot mutate retained state.
			result.Decision.Effects.Metadata[0].Values["role"] = "output copy"
			after.Coordinator.Metadata[0].Values["role"] = "snapshot copy"
			if h.Snapshot().Coordinator.Metadata[0].Values["role"] != "reviewer" {
				t.Fatal("metadata alias")
			}
			finishPeerSession(source)
			original := collabReceive(t, h.Outcomes())
			if original.Outcome.Err != nil {
				t.Fatal(original)
			}
			target := collabReceive(t, f.sessions)
			if target.request.AgentID != f.agents[1].Status().AgentID || target.request.WorkID != "atomic" {
				t.Fatal(target.request)
			}
			finishPeerSession(target)
			row := peerRouteSnapshot(t, h, req.Proposal.ProposalID, true)
			if row.State != "completed" {
				t.Fatal(row)
			}
			f.decisions <- d
			retry := coordinatorResultFor(t, h, d.ID)
			if !retry.Applied || len(h.Snapshot().Peers.Routes[0].Deliveries) != 1 {
				t.Fatal(retry)
			}
			// Idle removed caller-owned agent is usable, never closed by the transaction.
			task, err := f.agents[2].Message(context.Background(), "detached")
			if err != nil {
				t.Fatal(err)
			}
			detached := collabReceive(t, f.sessions)
			finishPeerSession(detached)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, err = task.Wait(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestCoordinatorStaleValidationAndNoPartialEffects(t *testing.T) {
	t.Parallel()

	for _, change := range []string{"group", "grant", "detach", "invalid-final-effect"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}, 1), make(chan struct{})
			f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
					entered <- struct{}{}
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			})
			source := f.start(t, "stale", "a")
			peerPropose(t, source, "stale", "b")
			req := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "old", "accept")
			d.Effects = CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"value": "never"}}}, Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}, Groups: []CoordinatorGroup{{Name: "new", Participants: []string{"b"}}}}
			if change == "invalid-final-effect" {
				d.Effects.Grants[0].Operations = []string{"uninstalled"}
			}
			f.decisions <- d
			collabReceive(t, entered)
			switch change {
			case "group":
				if err := f.h.SetPeerGroup("changed", "c"); err != nil {
					t.Fatal(err)
				}
			case "grant":
				if err := f.h.SetToolGrants("b", "peer"); err != nil {
					t.Fatal(err)
				}
			case "detach":
				if err := f.h.Detach("c"); err != nil {
					t.Fatal(err)
				}
			}
			before := f.h.Snapshot()
			close(release)
			result := coordinatorResultFor(t, f.h, d.ID)
			if result.Applied || result.Err == nil {
				t.Fatal(result)
			}
			assertCoordinatorUnchanged(t, before, f.h.Snapshot())
			if len(f.h.Snapshot().Peers.Routes[0].Deliveries) != 0 {
				t.Fatal("rejected routing effect")
			}
		})
	}
}

func TestCoordinatorVariantsStateMembershipRedirectAndStop(t *testing.T) {
	t.Parallel()

	f := newCoordinatorFixture(t, false, nil)
	s := f.start(t, "variants", "a")
	e := CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"role": "test"}}}}
	_, err := coordinateCall(t, s, map[string]any{"action": "state", "key": "metadata", "effects": e})
	if err != nil {
		t.Fatal(err)
	}
	req := collabReceive(t, f.h.CoordinatorRequests())
	if req.Kind != "state" {
		t.Fatal(req)
	}
	d := coordinatorDecisionFor(req, "update", "update")
	d.Effects = e
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	// Every later request carries approved metadata and copied work/room context.
	peerPropose(t, s, "redirect", "b")
	req = collabReceive(t, f.h.CoordinatorRequests())
	if len(req.Metadata) != 1 || req.Metadata[0].Values["role"] != "test" {
		t.Fatal(req)
	}
	d = coordinatorDecisionFor(req, "redirect", "redirect")
	d.Recipients = []string{"c"}
	d.Content = "host redirected"
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	// Rejection and malformed decisions do not change the approved room.
	peerPropose(t, s, "reject", "b")
	rejected := collabReceive(t, f.h.CoordinatorRequests())
	bad := coordinatorDecisionFor(rejected, "malformed", "stop")
	bad.Content = "illegal"
	before := f.h.Snapshot()
	f.decisions <- bad
	if r := coordinatorResultFor(t, f.h, bad.ID); r.Err == nil {
		t.Fatal(r)
	}
	assertCoordinatorUnchanged(t, before, f.h.Snapshot())
	bad = coordinatorDecisionFor(rejected, "mismatch", "reject")
	bad.WorkID = "another"
	f.decisions <- bad
	if r := coordinatorResultFor(t, f.h, bad.ID); r.Err == nil {
		t.Fatal(r)
	}
	d = coordinatorDecisionFor(rejected, "reject", "reject")
	d.Revision = f.h.Snapshot().Coordinator.Revision
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	// Stop is a routing decision; it neither publishes nor changes original work status.
	peerPropose(t, s, "stop", "b")
	stop := collabReceive(t, f.h.CoordinatorRequests())
	d = coordinatorDecisionFor(stop, "stop", "stop")
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	if _, err = peerCall(t, s, map[string]any{"action": "propose", "key": "after", "content": "no", "recipients": []string{"b"}}); !errors.Is(err, ErrCoordinatorClosed) {
		t.Fatal(err)
	}
	if f.h.Snapshot().Work[0].Outcome != nil {
		t.Fatal("stop finalized authoritative work")
	}
	finishPeerSession(s)
	if r := collabReceive(t, f.h.Outcomes()); r.Outcome.Err != nil {
		t.Fatal(r)
	}
}

type coordinatorFakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*coordinatorFakeTimer
}
type coordinatorFakeTimer struct {
	clock   *coordinatorFakeClock
	at      time.Time
	ch      chan time.Time
	stopped bool
}

func newCoordinatorClock() *coordinatorFakeClock { return &coordinatorFakeClock{now: time.Now().UTC()} }
func (c *coordinatorFakeClock) Now() time.Time   { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *coordinatorFakeClock) NewTimer(d time.Duration) CollaborationTimer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &coordinatorFakeTimer{clock: c, at: c.now.Add(d), ch: make(chan time.Time, 1)}
	c.timers = append(c.timers, t)
	return t
}
func (t *coordinatorFakeTimer) C() <-chan time.Time { return t.ch }
func (t *coordinatorFakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	old := t.stopped
	t.stopped = true
	return !old
}
func (c *coordinatorFakeClock) Advance(d time.Duration) { c.advance(d, true) }
func (c *coordinatorFakeClock) advance(d time.Duration, notify bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	if !notify {
		return
	}
	for _, t := range c.timers {
		if !t.stopped && !c.now.Before(t.at) {
			t.stopped = true
			t.ch <- c.now
		}
	}
}
func TestCoordinatorClockTimeoutAndClosedInput(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"nil", "closed", "slow", "cancel-after-source"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			clock := newCoordinatorClock()
			entered := make(chan struct{}, 1)
			f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) {
				o.Clock = clock
				o.Timeout = time.Second
				if mode == "nil" {
					o.Decisions = nil
				}
				if mode == "slow" {
					o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
						entered <- struct{}{}
						<-ctx.Done()
						return ctx.Err()
					}
				}
			})
			source := f.start(t, "timeout", "a")
			peerPropose(t, source, "timeout", "b")
			req := collabReceive(t, f.h.CoordinatorRequests())
			finishPeerSession(source)
			collabReceive(t, f.h.Outcomes())
			switch mode {
			case "closed":
				close(f.decisions)
			case "cancel-after-source":
				f.control <- CollaborationControl{CancelWorkID: "timeout"}
			case "slow":
				d := coordinatorDecisionFor(req, "slow", "accept")
				d.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
				f.decisions <- d
				collabReceive(t, entered)
				clock.Advance(2 * time.Second)
			default:
				clock.Advance(2 * time.Second)
			}
			result := collabReceive(t, f.h.CoordinatorResults())
			if result.Applied || result.Err == nil {
				t.Fatal(result)
			}
			row := peerRouteSnapshot(t, f.h, req.Proposal.ProposalID, false)
			if len(row.Deliveries) != 0 {
				t.Fatal(row)
			}
			if mode != "nil" && mode != "closed" {
				late := coordinatorDecisionFor(req, "late", "accept")
				f.decisions <- late
				if r := coordinatorResultFor(t, f.h, "late"); r.Applied {
					t.Fatal(r)
				}
			}
			close(f.work)
			collabDone(t, f.h.Done())
			if f.h.Snapshot().Work[0].Outcome.Outcome.Err != nil {
				t.Fatal("late coordination rewrote source outcome")
			}
		})
	}
}

func TestCoordinatorRepairNativeBoundaryAndLineage(t *testing.T) {
	t.Parallel()

	f := newCoordinatorFixture(t, false, nil)
	source := f.start(t, "repair-native", "a")
	peerPropose(t, source, "root", "b")
	root := collabReceive(t, f.h.CoordinatorRequests())
	finishPeerSession(source)
	original := collabReceive(t, f.h.Outcomes())
	guidance := coordinatorDecisionFor(root, "guidance", "revise")
	guidance.Guidance = "include evidence before delivery"
	f.decisions <- guidance
	if r := coordinatorResultFor(t, f.h, guidance.ID); !r.Applied {
		t.Fatal(r)
	}
	repairTurn := collabReceive(t, f.sessions)
	if repairTurn.request.AgentID != source.request.AgentID || repairTurn.request.WorkID != "repair-native" {
		t.Fatal(repairTurn.request)
	}
	var delivery PeerDelivery
	if err := json.Unmarshal([]byte(repairTurn.request.Prompt), &delivery); err != nil || delivery.Content != guidance.Guidance || delivery.Purpose != "repair" || delivery.Repair == nil {
		t.Fatal(delivery, err)
	}
	if delivery.Repair.RequestID != root.ID || delivery.Repair.RootID != root.RootID || delivery.Repair.ParentID != root.ParentID || delivery.Repair.Attempt != root.Attempt || !delivery.Repair.RootDeadline.Equal(root.RootDeadline) || delivery.Repair.Deadline.After(root.RootDeadline) {
		t.Fatal("delivered repair correlation lost lineage", delivery.Repair)
	}
	repaired, err := coordinateCall(t, repairTurn, map[string]any{"action": "repair", "key": "repaired", "request": delivery.Repair.RequestID, "content": "repaired evidence", "recipients": []string{"b"}})
	if err != nil {
		t.Fatal(err)
	}
	child := collabReceive(t, f.h.CoordinatorRequests())
	if child.Proposal.ProposalID != repaired.Receipt.ProposalID || child.RootID != root.ID || child.ParentID != root.ID || child.Attempt != 1 || !child.RootDeadline.Equal(root.RootDeadline) || child.Deadline.After(root.RootDeadline) || child.Proposal.TaskID != repairTurn.request.TaskID {
		t.Fatal(root, child)
	}
	accepted := coordinatorDecisionFor(child, "accept-child", "accept")
	f.decisions <- accepted
	if r := coordinatorResultFor(t, f.h, accepted.ID); !r.Applied {
		t.Fatal(r)
	}
	// Concurrency one cannot run the target until the repair prompt settles.
	select {
	case target := <-f.sessions:
		t.Fatal("repair held a nested native slot", target.request)
	default:
	}
	finishPeerSession(repairTurn)
	target := collabReceive(t, f.sessions)
	finishPeerSession(target)
	peerRouteSnapshot(t, f.h, child.Proposal.ProposalID, true)
	snap := f.h.Snapshot()
	if len(snap.Coordinator.Records) != 2 || snap.Coordinator.Records[0].Guidance != guidance.Guidance || snap.Coordinator.Records[0].State != "revised" || !reflect.DeepEqual(snap.Work[0].Outcome, &original) {
		t.Fatal(snap)
	}
	collabEventually(t, func() bool {
		return len(f.agents[0].Results()) == 2 && len(f.agents[1].Results()) == 1
	})
}
func TestCoordinatorRepairToolBoundaryLimitsAndTimeout(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	f := newCoordinatorFixture(t, true, func(o *CoordinatorOptions) { o.MaxRepairs = 1; o.Clock = clock; o.Timeout = time.Second })
	s := f.start(t, "bounded-repair", "a")
	peerPropose(t, s, "root", "b")
	root := collabReceive(t, f.h.CoordinatorRequests())
	clock.Advance(500 * time.Millisecond)
	d := coordinatorDecisionFor(root, "revise", "revise")
	d.Guidance = "bounded guidance"
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	collabEventually(t, func() bool {
		routes := f.h.Snapshot().Peers.Routes
		return len(routes[0].Deliveries) == 1 && routes[0].Deliveries[0].State == "waiting"
	})
	inbox, err := peerCall(t, s, map[string]any{"action": "receive"})
	if err != nil || len(inbox.Deliveries) != 1 || inbox.Deliveries[0].Content != d.Guidance || inbox.Deliveries[0].Repair == nil {
		t.Fatal(inbox, err)
	}
	descriptor := *inbox.Deliveries[0].Repair
	if descriptor.RequestID != root.ID || descriptor.RootID != root.RootID || descriptor.ParentID != root.ParentID || descriptor.Attempt != root.Attempt || !descriptor.RootDeadline.Equal(root.RootDeadline) || !descriptor.Deadline.Equal(clock.Now().Add(time.Second)) {
		t.Fatal("inbox lost exact repair correlation or current wait deadline", descriptor)
	}
	inbox.Deliveries[0].Repair.RootID = "caller mutation"
	retained := f.h.Snapshot().Peers.Routes[0].Deliveries[0].Repair
	if retained.RootID != descriptor.RootID {
		t.Fatal("guidance descriptor aliases retained state", retained)
	}
	if _, err = coordinateCall(t, s, map[string]any{"action": "repair", "key": "child", "request": inbox.Deliveries[0].Repair.RequestID, "content": "corrected", "recipients": []string{"b"}}); err != nil {
		t.Fatal(err)
	}
	child := collabReceive(t, f.h.CoordinatorRequests())
	d = coordinatorDecisionFor(child, "exhausted", "revise")
	d.Guidance = "cannot grant another attempt"
	before := f.h.Snapshot()
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); r.Applied || !errors.Is(r.Err, ErrCoordinatorRepair) {
		t.Fatal(r)
	}
	assertCoordinatorUnchanged(t, before, f.h.Snapshot())
	clock.Advance(2 * time.Second)
	result := collabReceive(t, f.h.CoordinatorResults())
	if result.Applied || !errors.Is(result.Err, context.DeadlineExceeded) {
		t.Fatal(result)
	}
	snap := f.h.Snapshot()
	if len(snap.Coordinator.Records) != 2 || snap.Coordinator.Records[1].State != "expired" || len(snap.Peers.Routes[1].Deliveries) != 0 {
		t.Fatal(snap)
	}
	finishPeerSession(s)
	close(f.work)
	collabDone(t, f.h.Done())
}
func TestCoordinatorStateAttachAndAtomicInvalidMembership(t *testing.T) {
	t.Parallel()

	f := coordinatorJournalFixture(t, false, nil, &CheckpointJournalOptions{})
	s := f.start(t, "members", "a")
	extra, err := f.team.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	f.agents = append(f.agents, extra)
	if err = f.bridge.Bind(f.h, "d", extra); err != nil {
		t.Fatal(err)
	}
	proposed := CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"role": "proposed"}}}}
	if _, err = coordinateCall(t, s, map[string]any{"action": "state", "key": "member", "effects": proposed}); err != nil {
		t.Fatal(err)
	}
	req := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(req, "attach", "update")
	d.Effects = CoordinatorEffects{Membership: []CoordinatorMembership{{Participant: "d", Agent: extra}}, Groups: []CoordinatorGroup{{Name: "attached", Participants: []string{"d"}}}, Metadata: []CoordinatorMetadata{{Participant: "d", Values: map[string]string{"host": "prepared"}}}}
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	if len(f.h.Snapshot().Participants) != 4 {
		t.Fatal("host prepared attachment lost")
	}
	f.h.mu.Lock()
	_, recorded := f.h.checkpointOwners.members[f.h.leases["d"]]
	f.h.mu.Unlock()
	journalFailIf(t, !recorded, "coordinator attachment lost original owner")
	if _, err = coordinateCall(t, s, map[string]any{"action": "state", "key": "bad-member", "effects": proposed}); err != nil {
		t.Fatal(err)
	}
	req = collabReceive(t, f.h.CoordinatorRequests())
	d = coordinatorDecisionFor(req, "invalid-member", "update")
	d.Effects = CoordinatorEffects{Membership: []CoordinatorMembership{{Participant: "b", Detach: true}}, Groups: []CoordinatorGroup{{Name: "invalid", Participants: []string{"missing"}}}, Metadata: []CoordinatorMetadata{{Participant: "c", Values: map[string]string{"partial": "no"}}}}
	before := f.h.Snapshot()
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); r.Applied || r.Err == nil {
		t.Fatal(r)
	}
	assertCoordinatorUnchanged(t, before, f.h.Snapshot())
	// A later journal reservation failure must undo even an earlier staged detach.
	extra2, err := f.team.Start(context.Background(), "a")
	journalError(t, err, nil)
	f.agents = append(f.agents, extra2)
	journalError(t, f.bridge.Bind(f.h, "e", extra2), nil)
	_, err = coordinateCall(t, s, map[string]any{"action": "state", "key": "late-member", "effects": proposed})
	journalError(t, err, nil)
	req = collabReceive(t, f.h.CoordinatorRequests())
	d = coordinatorDecisionFor(req, "late-failure", "update")
	d.Effects.Membership = []CoordinatorMembership{{Participant: "b", Detach: true}, {Participant: "e", Agent: extra2}}
	f.h.journal.mu.Lock()
	limit := f.h.journal.snapshot.Options.MaxReservations
	f.h.journal.snapshot.Options.MaxReservations = uint64(len(f.h.journal.reservations)) + 1
	f.h.journal.mu.Unlock()
	journalBefore, _, _ := runtimeJournalState(t, f.h)
	before = f.h.Snapshot()
	f.decisions <- d
	r := coordinatorResultFor(t, f.h, d.ID)
	journalAfter, _, _ := runtimeJournalState(t, f.h)
	f.h.journal.mu.Lock()
	f.h.journal.snapshot.Options.MaxReservations = limit
	f.h.journal.mu.Unlock()
	journalFailIf(t, r.Applied || !errors.Is(r.Err, ErrCheckpointLimit), "late membership failure accepted", r)
	journalFailIf(t, len(journalAfter.Records) != len(journalBefore.Records)+1 || journalAfter.Records[len(journalAfter.Records)-1].CoordinatorDecision == nil || journalAfter.Records[len(journalAfter.Records)-1].CoordinatorDecision.Disposition != "rejected", "failed batch published journal state")
	assertCoordinatorUnchanged(t, before, f.h.Snapshot())
	f.work <- Work{ID: "attached", Assignee: "d", Goal: "attached work"}
	journalFailIf(t, !collabReceive(t, f.h.Admissions()).Admitted, "coordinator member could not admit work")
	f.control <- CollaborationControl{CancelWorkID: "attached"}
	collabReceive(t, f.h.Outcomes())
	collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.workSettledLocked(f.h.byID["attached"]) })
	_, err = coordinateCall(t, s, map[string]any{"action": "state", "key": "detach-member", "effects": proposed})
	journalError(t, err, nil)
	req = collabReceive(t, f.h.CoordinatorRequests())
	d = coordinatorDecisionFor(req, "detach", "update")
	d.Effects.Membership = []CoordinatorMembership{{Participant: "d", Detach: true}}
	d.Effects.Groups = []CoordinatorGroup{{Name: "attached"}}
	f.decisions <- d
	detached := coordinatorResultFor(t, f.h, d.ID)
	journalFailIf(t, !detached.Applied, "coordinator detach rejected", detached)
	// A model cannot supply an attachment capability through a nested field.
	if _, err = coordinateCall(t, s, map[string]any{"action": "state", "key": "forged-member", "effects": map[string]any{"membership": []any{map[string]any{"participant": "x", "detach": false, "Agent": map[string]any{}}}}}); err == nil {
		t.Fatal("forged attachment accepted")
	}
	finishPeerSession(s)
	collabReceive(t, f.h.Outcomes())
	close(f.work)
	journalError(t, f.h.Stop(), nil)
	collabDone(t, f.h.Done())
	final, _, _ := runtimeJournalState(t, f.h)
	journalFailIf(t, final.Reserved != (checkpointJournalBudget{}) || final.ValidationReserved != 0, "coordinator membership retained reservations")
	_, err = checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{})
	journalError(t, err, nil)
}
func TestCoordinatorHostGrantDenialAndSourceRevocation(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"missing", "denied", "source-revoked", "external-close"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}, 1), make(chan struct{})
			f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) {
				if mode != "missing" {
					o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
						entered <- struct{}{}
						if mode == "denied" {
							return ErrCoordinatorGrant
						}
						select {
						case <-release:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					}
				}
			})
			s := f.start(t, "grants", "a")
			peerPropose(t, s, "grant", "b")
			req := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "grant", "accept")
			d.Effects = CoordinatorEffects{Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}, Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"granted": "false"}}}}
			f.decisions <- d
			if mode == "source-revoked" || mode == "external-close" {
				collabReceive(t, entered)
				if mode == "source-revoked" {
					if err := f.h.SetToolGrants("a", "coordinate"); err != nil {
						t.Fatal(err)
					}
				} else {
					done := make(chan error, 1)
					go func() { done <- f.agents[0].Close() }()
					if err := collabReceive(t, done); err != nil {
						t.Fatal(err)
					}
				}
				close(release)
			}
			result := coordinatorResultFor(t, f.h, d.ID)
			if result.Applied || result.Err == nil || len(f.h.Snapshot().Coordinator.Metadata) != 0 || len(f.h.Snapshot().Peers.Routes[0].Deliveries) != 0 {
				t.Fatal(result)
			}
		})
	}
}
func TestCoordinatorBoundedOutputsWorkersAndDecisionHistory(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"requests", "results", "history", "workers"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			entered := make(chan struct{}, 4)
			f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) {
				switch mode {
				case "requests":
					o.RequestCapacity = 1
				case "results":
					o.ResultCapacity = 1
				case "history":
					o.MaxDecisions = 1
				case "workers":
					o.MaxWorkers = 1
					o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
						entered <- struct{}{}
						<-ctx.Done()
						return ctx.Err()
					}
				}
			})
			s := f.start(t, "capacity", "a")
			peerPropose(t, s, "first", "b")
			if mode == "requests" {
				if _, err := peerCall(t, s, map[string]any{"action": "propose", "key": "overflow", "content": "overflow", "recipients": []string{"b"}}); !errors.Is(err, ErrCollaborationOverflow) {
					t.Fatal(err)
				}
			} else {
				first := collabReceive(t, f.h.CoordinatorRequests())
				d := coordinatorDecisionFor(first, "one", "reject")
				if mode == "workers" {
					d.Kind = "accept"
					d.Recipients = []string{"b"}
					d.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
				}
				f.decisions <- d
				if mode == "workers" {
					collabReceive(t, entered)
				} else {
					collabEventually(t, func() bool { return len(f.h.Snapshot().Coordinator.Decisions) == 1 })
				}
				peerPropose(t, s, "second", "b")
				second := collabReceive(t, f.h.CoordinatorRequests())
				d = coordinatorDecisionFor(second, "two", "reject")
				if mode == "workers" {
					d.Kind = "accept"
					d.Recipients = []string{"b"}
					d.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
				}
				f.decisions <- d
				if mode == "workers" {
					if r := coordinatorResultFor(t, f.h, d.ID); !errors.Is(r.Err, ErrWorkLimit) {
						t.Fatal(r)
					}
					f.cancel()
					collabDone(t, f.h.Done())
					return
				}
			}
			collabDone(t, f.h.Done())
			if !errors.Is(f.h.Err(), ErrCollaborationOverflow) {
				t.Fatal(f.h.Err())
			}
			snap := f.h.Snapshot()
			if len(snap.Peers.Routes) != 2 {
				t.Fatal(snap)
			}
			for _, r := range snap.Peers.Routes {
				if r.State == "pending" {
					t.Fatal("lost accepted route", r)
				}
			}
		})
	}
}

func TestCoordinatorConcurrentMetadataReadSetAndPolicyVersion(t *testing.T) {
	t.Parallel()

	for _, change := range []string{"metadata", "policy"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}, 1), make(chan struct{})
			f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
					entered <- struct{}{}
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			})
			s := f.start(t, "readset", "a")
			peerPropose(t, s, "route", "b")
			route := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(route, "delayed", "accept")
			d.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
			f.decisions <- d
			collabReceive(t, entered)
			if change == "policy" {
				if err := f.h.InvalidateCoordinatorPolicy(); err != nil {
					t.Fatal(err)
				}
			} else {
				effects := CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "c", Values: map[string]string{"revision": "new"}}}}
				if _, err := coordinateCall(t, s, map[string]any{"action": "state", "key": "metadata", "effects": effects}); err != nil {
					t.Fatal(err)
				}
				state := collabReceive(t, f.h.CoordinatorRequests())
				update := coordinatorDecisionFor(state, "new-metadata", "update")
				update.Effects = effects
				f.decisions <- update
				if r := coordinatorResultFor(t, f.h, update.ID); !r.Applied {
					t.Fatal(r)
				}
			}
			before := f.h.Snapshot()
			close(release)
			if r := coordinatorResultFor(t, f.h, d.ID); r.Applied || r.Err == nil {
				t.Fatal(r)
			}
			assertCoordinatorUnchanged(t, before, f.h.Snapshot())
		})
	}
}
func TestCoordinatorPendingRepairExpirationWaitsForActualSettlement(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) { o.Clock = clock; o.Timeout = time.Second })
	s := f.start(t, "physical-repair", "a")
	peerPropose(t, s, "root", "b")
	root := collabReceive(t, f.h.CoordinatorRequests())
	finishPeerSession(s)
	collabReceive(t, f.h.Outcomes())
	d := coordinatorDecisionFor(root, "guide", "revise")
	d.Guidance = "repair"
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	native := collabReceive(t, f.sessions)
	clock.Advance(2 * time.Second)
	r := collabReceive(t, f.h.CoordinatorResults())
	if !errors.Is(r.Err, context.DeadlineExceeded) {
		t.Fatal(r)
	}
	close(f.work)
	collabDone(t, f.h.Done())
	snap := f.h.Snapshot()
	if snap.Peers.Routes[0].State != "expired" || len(snap.Peers.Routes[0].Deliveries) != 1 || snap.Peers.Routes[0].Deliveries[0].TaskID != native.request.TaskID || len(f.agents[0].Results()) != 2 {
		t.Fatal("close preceded repair settlement", snap)
	}
}
func TestCoordinatorRepairDuplicateAndUnknownRequest(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) { o.Clock = clock; o.Timeout = time.Second })
	s := f.start(t, "retry-repair", "a")
	peerPropose(t, s, "root", "b")
	root := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(root, "guide", "revise")
	d.Guidance = "repair"
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	collabEventually(t, func() bool {
		routes := f.h.Snapshot().Peers.Routes
		return len(routes[0].Deliveries) == 1 && routes[0].Deliveries[0].State == "waiting"
	})
	inbox, err := peerCall(t, s, map[string]any{"action": "receive"})
	if err != nil || len(inbox.Deliveries) != 1 || inbox.Deliveries[0].Repair == nil {
		t.Fatal(inbox, err)
	}
	args := map[string]any{"action": "repair", "key": "same", "request": inbox.Deliveries[0].Repair.RequestID, "content": "new", "recipients": []string{"b"}}
	first, err := coordinateCall(t, s, args)
	if err != nil {
		t.Fatal(err)
	}
	collabReceive(t, f.h.CoordinatorRequests())
	// The successful child is already admitted. An identical retry remains a
	// receipt lookup even after the parent's repair wait, before timer handling.
	clock.advance(2*time.Second, false)
	retry, err := coordinateCall(t, s, args)
	if err != nil || retry.Receipt.ProposalID != first.Receipt.ProposalID || len(f.h.Snapshot().Coordinator.Records) != 2 {
		t.Fatal(first, retry, err)
	}
	args["content"] = "conflict"
	if _, err = coordinateCall(t, s, args); !errors.Is(err, ErrPeerConflict) {
		t.Fatal(err)
	}
	// A forged request label does not recreate a parent repair capability.
	args["request"] = "unknown"
	if _, err = coordinateCall(t, s, args); !errors.Is(err, ErrCoordinatorRepair) {
		t.Fatal(err)
	}
}

func TestCoordinatorMultiGrantAndFanoutFailTogether(t *testing.T) {
	t.Parallel()

	f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) {
		o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }
	})
	s := f.start(t, "fanout-atomic", "a")
	peerPropose(t, s, "fanout", "b", "c")
	req := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(req, "invalid-last-grant", "accept")
	d.Effects = CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"atomic": "yes"}}}, Groups: []CoordinatorGroup{{Name: "both", Participants: []string{"b", "c"}}}, Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}, {Participant: "c", Operations: []string{"uninstalled"}}}}
	before := f.h.Snapshot()
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); r.Applied || r.Err == nil {
		t.Fatal(r)
	}
	after := f.h.Snapshot()
	assertCoordinatorUnchanged(t, before, after)
	if len(after.Peers.Routes[0].Deliveries) != 0 || after.Peers.Routes[0].State != "pending" {
		t.Fatal("partial fanout admission", after.Peers)
	}
}
func TestCoordinatorPayloadBoundsAndExclusivePolicyInput(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := NewCollaboration(ctx, CollaborationOptions{Peers: &PeerOptions{Decisions: make(chan PeerDecision)}, Coordinator: &CoordinatorOptions{}}); err == nil {
		t.Fatal("two authorities accepted")
	}
	f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) { o.MaxMetadataBytes = 2 })
	s := f.start(t, "bounds", "a")
	if _, err := coordinateCall(t, s, map[string]any{"action": "state", "key": "large", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"large": "payload"}}}}}); err == nil {
		t.Fatal("oversized metadata admitted")
	}
	if len(f.h.Snapshot().Coordinator.Records) != 0 || len(f.h.Snapshot().Peers.Routes) != 0 {
		t.Fatal("rejected tool input created an accepted proposal")
	}
}

type coordinatorHostError struct{ marshaled chan struct{} }

func (*coordinatorHostError) Error() string { return "host backend failure" }
func (e *coordinatorHostError) MarshalJSON() ([]byte, error) {
	e.marshaled <- struct{}{}
	return []byte(`"host failure"`), nil
}
func TestCoordinatorSnapshotSizingDoesNotInvokeHostErrorCode(t *testing.T) {
	t.Parallel()

	hostErr := &coordinatorHostError{marshaled: make(chan struct{}, 1)}
	f := newCoordinatorFixture(t, false, nil, func(sessions chan<- collaborationToolSession) Backend {
		inner := toolSessionBackend(sessions)
		return backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
			response, err := inner.Run(ctx, r, emit)
			if err == nil && r.Prompt == "source" {
				return response, hostErr
			}
			return response, err
		})
	})
	source := f.start(t, "host-error", "a")
	peerPropose(t, source, "root", "b")
	root := collabReceive(t, f.h.CoordinatorRequests())
	finishPeerSession(source)
	original := collabReceive(t, f.h.Outcomes())
	if !errors.Is(original.Outcome.Err, hostErr) {
		t.Fatal(original)
	}
	d := coordinatorDecisionFor(root, "guide", "revise")
	d.Guidance = "repair despite source failure"
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	repair := collabReceive(t, f.sessions)
	var delivery PeerDelivery
	if err := json.Unmarshal([]byte(repair.request.Prompt), &delivery); err != nil || delivery.Repair == nil {
		t.Fatal(delivery, err)
	}
	if _, err := coordinateCall(t, repair, map[string]any{"action": "repair", "key": "child", "request": delivery.Repair.RequestID, "content": "corrected", "recipients": []string{"b"}}); err != nil {
		t.Fatal(err)
	}
	child := collabReceive(t, f.h.CoordinatorRequests())
	if !errors.Is(child.Work.Outcome.Outcome.Err, hostErr) {
		t.Fatal("host error lost")
	}
	select {
	case <-hostErr.marshaled:
		t.Fatal("SDK invoked host JSON code while building a locked snapshot")
	default:
	}
}

func TestCoordinatorInterruptOriginalIdentityAndSettlement(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"accept", "revise"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			b := newInterruptBackend()
			runGate, controlGate := make(chan struct{}), make(chan struct{})
			b.returnGate = runGate
			b.control = func(ctx context.Context, r InterruptRequest, s *interruptSession) (InterruptResult, error) {
				close(s.stop)
				select {
				case <-controlGate:
				case <-ctx.Done():
					return InterruptResult{}, ctx.Err()
				}
				return InterruptResult{AgentID: r.AgentID, TaskID: r.TaskID, State: InterruptInterrupted, Reusable: true}, nil
			}
			f := newCoordinatorFixture(t, false, nil, func(chan<- collaborationToolSession) Backend { return b })
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			f.work <- Work{ID: "original", Goal: "source", Assignee: "a"}
			if admission := collabReceive(t, f.h.Admissions()); !admission.Admitted {
				t.Fatal(admission)
			}
			source := collabReceive(t, b.started)
			peerPropose(t, collaborationToolSession{ctx: source.ctx, request: source.request}, "continuation", "a")
			req := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "continue", kind)
			if kind == "revise" {
				d.Guidance = "include evidence"
			}
			f.decisions <- d
			if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
				t.Fatal(r)
			}
			f.h.mu.Lock()
			w := f.h.byID["original"]
			f.h.mu.Unlock()
			select {
			case <-w.ready:
			case <-ctx.Done():
				t.Fatal("original submission readiness was not published")
			}
			f.h.mu.Lock()
			original := w.task
			f.h.mu.Unlock()
			if original == nil {
				t.Fatal("original submission was not published")
			}
			interrupted := make(chan error, 1)
			go func() {
				r, err := f.h.Interrupt(ctx, "original")
				if err == nil && (r.TaskID != source.request.TaskID || !r.Reusable) {
					err = errors.New("control targeted a continuation")
				}
				interrupted <- err
			}()
			if r := collabReceive(t, b.requests); r.TaskID != source.request.TaskID {
				t.Fatal(r)
			}
			// Returning from Run alone cannot publish final accounting or start
			// the same-agent continuation while the control call is unsettled.
			close(runGate)
			c := f.agents[0].c
			collabEventually(t, func() bool {
				c.mu.Lock()
				defer c.mu.Unlock()
				return c.running != nil && c.running.returned
			})
			select {
			case <-original.done:
				t.Fatal("task settled before interruption control")
			default:
			}
			select {
			case r := <-f.h.Outcomes():
				t.Fatal("work outcome preceded control settlement", r)
			case r := <-b.started:
				t.Fatal("continuation bypassed control fence", r.request)
			default:
			}
			f.h.mu.Lock()
			pending := w.row.Outcome == nil && w.nativeActive > 0
			f.h.mu.Unlock()
			if !pending {
				t.Fatal("runner guessed physical settlement")
			}
			close(controlGate)
			if err := collabReceive(t, interrupted); err != nil {
				t.Fatal(err)
			}
			outcome := collabReceive(t, f.h.Outcomes())
			if outcome.State != "cancelled" || !errors.Is(outcome.Outcome.Err, ErrInterrupted) || outcome.Outcome.Result.Text != "partial" || outcome.Outcome.Result.Cost.EstimatedUSD == nil {
				t.Fatal(outcome)
			}
			next := collabReceive(t, b.started)
			if next.request.TaskID == source.request.TaskID || next.request.Correlation.WorkID != "original" {
				t.Fatal("continuation lost exact task identity", next.request)
			}
			f.h.mu.Lock()
			unchanged := w.task == original
			f.h.mu.Unlock()
			if !unchanged {
				t.Fatal("peer or repair replaced original control handle")
			}
			if _, err := f.h.Interrupt(ctx, "original"); !errors.Is(err, ErrUnavailable) {
				t.Fatal("settled original targeted continuation", err)
			}
			close(next.finish)
			collabEventually(t, func() bool {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				return w.nativeActive == 0
			})
			if rows := f.agents[0].Results(); len(rows) != 2 {
				t.Fatal("original and continuation must each settle once", len(rows))
			}
		})
	}
}

func TestCoordinatorOriginalRejectedSubmissionPublishesReady(t *testing.T) {
	t.Parallel()

	f := newCoordinatorFixture(t, false, nil)
	f.h.mu.Lock()
	lease := f.h.leases["a"]
	w := &collaborationWork{ready: make(chan struct{})}
	f.h.byID["rejected"] = w
	f.h.mu.Unlock()
	// Empty prompts fail before native acceptance, so no TaskHandle exists.
	_, err := f.h.runNativeIntent(context.Background(), collaborationNativeIntent{kind: "work", lease: lease, correlation: Correlation{CollaborationID: f.h.ID(), WorkID: "rejected", Participant: "a"}})
	if err == nil {
		t.Fatal("invalid submission accepted")
	}
	select {
	case <-w.ready:
	default:
		t.Fatal("failed submission left original controls waiting")
	}
	f.h.mu.Lock()
	if w.task != nil || w.nativeActive != 0 {
		t.Error("rejected submission retained native activity")
	}
	delete(f.h.byID, "rejected")
	f.h.mu.Unlock()
}

func TestCoordinatorRepairRejectsDifferentSDKAuthor(t *testing.T) {
	t.Parallel()

	f := newCoordinatorFixture(t, false, nil)
	source := f.start(t, "author-work", "a")
	peerPropose(t, source, "root", "b")
	root := collabReceive(t, f.h.CoordinatorRequests())
	// A separately approved C2 recipient turn has a legitimate SDK stamp for
	// the very same work, while retaining its distinct participant and instance.
	peerPropose(t, source, "recipient-turn", "b")
	recipient := collabReceive(t, f.h.CoordinatorRequests())
	approved := coordinatorDecisionFor(recipient, "recipient-approved", "accept")
	f.decisions <- approved
	if r := coordinatorResultFor(t, f.h, approved.ID); !r.Applied {
		t.Fatal(r)
	}
	finishPeerSession(source)
	collabReceive(t, f.h.Outcomes())
	other := collabReceive(t, f.sessions)
	if other.request.WorkID != source.request.WorkID || other.request.CollaborationID != source.request.CollaborationID || other.request.AgentID == source.request.AgentID || other.request.TaskID == source.request.TaskID {
		t.Fatal("recipient did not supply distinct same-work SDK authority", other.request)
	}
	d := coordinatorDecisionFor(root, "guidance", "revise")
	d.Revision = f.h.Snapshot().Coordinator.Revision
	d.Guidance = "repair as original author"
	f.decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	// This is a real current SDK invocation from another attached author,
	// using the same WorkID and an existing live repair request. Work labels
	// alone cannot authorize repair for a different participant/instance.
	before := f.h.Snapshot()
	args := map[string]any{"action": "repair", "key": "attempt", "request": root.ID, "content": "corrected", "recipients": []string{"b"}}
	if _, err := coordinateCall(t, other, args); !errors.Is(err, ErrCoordinatorRepair) {
		t.Fatal("different author used original repair capability", err)
	}
	after := f.h.Snapshot()
	if !reflect.DeepEqual(after.Coordinator, before.Coordinator) {
		t.Fatal("wrong author changed repair lineage", after.Coordinator)
	}
	finishPeerSession(other)
	original := collabReceive(t, f.sessions)
	var delivery PeerDelivery
	if err := json.Unmarshal([]byte(original.request.Prompt), &delivery); err != nil || delivery.Repair == nil || original.request.AgentID != source.request.AgentID {
		t.Fatal(original.request, delivery, err)
	}
	args["request"] = delivery.Repair.RequestID
	if _, err := coordinateCall(t, original, args); err != nil {
		t.Fatal("negative control: original author could not repair", err)
	}
	child := collabReceive(t, f.h.CoordinatorRequests())
	if child.ParentID != delivery.Repair.RequestID || child.Proposal.AgentID != source.request.AgentID || child.Proposal.AgentID == other.request.AgentID {
		t.Fatal("repair author was restamped", child)
	}
}

func TestCoordinatorStateUsesIndependentCurrentGrant(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := newCoordinatorFixture(t, prebound, nil)
			s := f.start(t, "independent-grant", "a")
			if err := f.h.SetToolGrants("a", "coordinate"); err != nil {
				t.Fatal(err)
			}
			effects := CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"role": "state-only"}}}}
			if _, err := coordinateCall(t, s, map[string]any{"action": "state", "key": "first", "effects": effects}); err != nil {
				t.Fatal("coordinate grant depended on peer permission", err)
			}
			req := collabReceive(t, f.h.CoordinatorRequests())
			if _, err := peerCall(t, s, map[string]any{"action": "receive"}); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal("peer used unrelated coordinate grant", err)
			}
			inv := CollaborationInvocation{Correlation: s.request.Correlation, AgentID: s.request.AgentID, TaskID: s.request.TaskID, MembershipRevision: req.Proposal.MembershipRevision, GrantRevision: req.Proposal.GrantRevision}
			if err := f.h.SetToolGrants("a", "coordinate"); err != nil {
				t.Fatal(err)
			}
			// Even the fixed handler rechecks the original operation admission's
			// exact grant revision; payload IDs cannot refresh that authority.
			raw, _ := json.Marshal(map[string]any{"action": "state", "key": "stale", "effects": effects})
			if _, err := CollaborationCoordinatorOperation().Execute(s.ctx, inv, raw); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal("stale coordinate invocation accepted", err)
			}
			d := coordinatorDecisionFor(req, "stale", "update")
			d.Effects = effects
			before := f.h.Snapshot()
			f.decisions <- d
			// Grant cancellation and final revision validation may win in either
			// order. Both must reject without changing any approved state.
			if r := coordinatorResultFor(t, f.h, d.ID); r.Applied || r.Err == nil {
				t.Fatal("stale grant decision applied", r)
			}
			assertCoordinatorUnchanged(t, before, f.h.Snapshot())
			if _, err := coordinateCall(t, s, map[string]any{"action": "state", "key": "current", "effects": effects}); err != nil {
				t.Fatal(err)
			}
			current := collabReceive(t, f.h.CoordinatorRequests())
			d = coordinatorDecisionFor(current, "current", "update")
			d.Effects = effects
			f.decisions <- d
			if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
				t.Fatal("current independently granted state failed", r)
			}
		})
	}
}

func TestCoordinatorConflictingRetryRespectsValidatorHistoryReservation(t *testing.T) {
	t.Parallel()

	entered := make(chan struct{}, 1)
	f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) {
		o.MaxDecisions = 2
		o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
			entered <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
	})
	s := f.start(t, "reserved-history", "a")
	peerPropose(t, s, "first", "b")
	first := collabReceive(t, f.h.CoordinatorRequests())
	completed := coordinatorDecisionFor(first, "completed", "reject")
	f.decisions <- completed
	if r := coordinatorResultFor(t, f.h, completed.ID); !r.Applied {
		t.Fatal(r)
	}
	peerPropose(t, s, "second", "b")
	second := collabReceive(t, f.h.CoordinatorRequests())
	pending := coordinatorDecisionFor(second, "pending", "accept")
	pending.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
	f.decisions <- pending
	collabReceive(t, entered)
	completed.Reason = "changed retry while the last slot is reserved"
	f.decisions <- completed
	collabDone(t, f.h.Done())
	snap := f.h.Snapshot()
	if !errors.Is(snap.Err, ErrCollaborationOverflow) || len(snap.Coordinator.Decisions) != 2 {
		t.Fatal("decision history exceeded reservation bound", snap.Coordinator, snap.Err)
	}
	if snap.Coordinator.Decisions[0].Decision.ID != "completed" || snap.Coordinator.Decisions[1].Decision.ID != "pending" || snap.Coordinator.Decisions[1].Applied {
		t.Fatal("reserved terminal results were lost", snap.Coordinator.Decisions)
	}
	if len(snap.Coordinator.Records[0].Decisions) != 1 || len(snap.Coordinator.Records[1].Decisions) != 1 {
		t.Fatal("per-request history retained overflow retry", snap.Coordinator.Records)
	}
}

func TestCoordinatorUnavailableDiagnosticMatchesState(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"work-stopped", "admission-stopped", "input-closed"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := newCoordinatorFixture(t, false, nil)
			s := f.start(t, "diagnostic", "a")
			switch mode {
			case "work-stopped":
				peerPropose(t, s, "stop", "b")
				req := collabReceive(t, f.h.CoordinatorRequests())
				d := coordinatorDecisionFor(req, "stop", "stop")
				f.decisions <- d
				if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
					t.Fatal(r)
				}
			case "admission-stopped":
				close(f.work)
				collabEventually(t, func() bool { return f.h.Snapshot().Closed })
			case "input-closed":
				close(f.decisions)
				collabEventually(t, func() bool {
					f.h.mu.Lock()
					defer f.h.mu.Unlock()
					return f.h.coordinator.closed
				})
			}
			effects := CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"value": "unapproved"}}}}
			_, stateErr := coordinateCall(t, s, map[string]any{"action": "state", "key": "after", "effects": effects})
			_, peerErr := peerCall(t, s, map[string]any{"action": "propose", "key": "after", "content": "unapproved", "recipients": []string{"b"}})
			for _, err := range []error{stateErr, peerErr} {
				if !errors.Is(err, ErrCoordinatorClosed) || !errors.Is(err, ErrUnavailable) || strings.Contains(err.Error(), "input") || !strings.Contains(err.Error(), "operation is unavailable") {
					t.Fatal("unavailable classification lost", err)
				}
			}
			f.h.mu.Lock()
			inputClosed := f.h.coordinator.closed
			f.h.mu.Unlock()
			if inputClosed != (mode == "input-closed") || f.h.Snapshot().Work[0].Outcome != nil {
				t.Fatal("diagnostic changed unrelated input or work lifecycle")
			}
			if mode == "work-stopped" {
				finishPeerSession(s)
				collabReceive(t, f.h.Outcomes())
				other := f.start(t, "unaffected", "b")
				if _, err := coordinateCall(t, other, map[string]any{"action": "state", "key": "allowed", "effects": effects}); err != nil {
					t.Fatal("stopped work closed coordinator for other work", err)
				}
				collabReceive(t, f.h.CoordinatorRequests())
			}
		})
	}
}

func TestCoordinatorRepairAdmissionExpiresBeforeTimerNotification(t *testing.T) {
	t.Parallel()

	clock := newCoordinatorClock()
	f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) { o.Clock = clock; o.Timeout = time.Second })
	source := f.start(t, "deadline-admission", "a")
	peerPropose(t, source, "root", "b")
	root := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(root, "guide", "revise")
	d.Guidance = "repair before this wait expires"
	f.decisions <- d
	if result := coordinatorResultFor(t, f.h, d.ID); !result.Applied {
		t.Fatal(result)
	}
	collabEventually(t, func() bool {
		routes := f.h.Snapshot().Peers.Routes
		return len(routes[0].Deliveries) == 1 && routes[0].Deliveries[0].State == "waiting"
	})
	inbox, err := peerCall(t, source, map[string]any{"action": "receive"})
	if err != nil || len(inbox.Deliveries) != 1 || inbox.Deliveries[0].Repair == nil {
		t.Fatal(inbox, err)
	}
	repair := inbox.Deliveries[0].Repair
	f.h.mu.Lock()
	parent := f.h.coordinator.byID[repair.RequestID]
	timer := parent.timer.(*coordinatorFakeTimer)
	f.h.mu.Unlock()
	// Move Now beyond the shorter repair wait without notifying any timer.
	// Thus the tool necessarily wins admission before timeout processing.
	clock.advance(repair.Deadline.Sub(clock.Now())+time.Nanosecond, false)
	if !clock.Now().Before(repair.RootDeadline) {
		t.Fatal("test crossed the root lifetime instead of the repair wait")
	}
	if state := f.h.Snapshot().Coordinator.Records[0].State; state != "repair" {
		t.Fatal("timer processed before admission stimulus", state)
	}
	args := map[string]any{"action": "repair", "key": "too-late", "request": repair.RequestID, "content": "late correction", "recipients": []string{"b"}}
	if _, err := coordinateCall(t, source, args); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("admission ignored current repair deadline", err)
	}
	result := collabReceive(t, f.h.CoordinatorResults())
	if result.RequestID != repair.RequestID || result.State != "expired" || !errors.Is(result.Err, context.DeadlineExceeded) {
		t.Fatal("missing explicit expired outcome", result)
	}
	f.h.mu.Lock()
	if parent.root.repairs != 0 || len(f.h.coordinator.records) != 1 || parent.row.State != "expired" || parent.timer != nil {
		t.Error("expired admission retained a child, budget, or live wait")
	}
	f.h.mu.Unlock()
	// Simulate an already queued notification arriving after timer Stop. The
	// closed wait/terminal state must not admit or resurrect another request.
	timer.ch <- clock.Now()
	clock.Advance(0)
	if _, err := coordinateCall(t, source, args); !errors.Is(err, ErrCoordinatorRepair) {
		t.Fatal("expired wait was reopened", err)
	}
	snap := f.h.Snapshot()
	if len(snap.Coordinator.Records) != 1 || snap.Coordinator.Records[0].State != "expired" || snap.Peers.Routes[0].State != "expired" || !errors.Is(snap.Peers.Routes[0].Err, context.DeadlineExceeded) {
		t.Fatal("late notification changed terminal lineage", snap)
	}
	select {
	case child := <-f.h.CoordinatorRequests():
		t.Fatal("expired repair produced a child", child)
	default:
	}
}
