package agents

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

type interruptSession struct {
	ctx          context.Context
	request      Request
	stop, finish chan struct{}
}
type interruptBackend struct {
	mu         sync.Mutex
	sessions   map[string]*interruptSession
	started    chan *interruptSession
	requests   chan InterruptRequest
	capability Capability
	control    func(context.Context, InterruptRequest, *interruptSession) (InterruptResult, error)
	returnGate <-chan struct{}
}

func newInterruptBackend() *interruptBackend {
	return &interruptBackend{sessions: make(map[string]*interruptSession), started: make(chan *interruptSession, 8), requests: make(chan InterruptRequest, 8), capability: Capability{Feature: FeatureInterrupt, Support: SupportSupported, Availability: AvailabilityAvailable}}
}
func (b *interruptBackend) Capabilities(string) (CapabilitySnapshot, error) {
	return CapabilitySnapshot{Features: []Capability{b.capability}}, nil
}
func (b *interruptBackend) Run(ctx context.Context, r Request, _ func(Event)) (Response, error) {
	s := &interruptSession{ctx: ctx, request: r, stop: make(chan struct{}), finish: make(chan struct{})}
	b.mu.Lock()
	b.sessions[r.TaskID] = s
	b.mu.Unlock()
	select {
	case b.started <- s:
	case <-ctx.Done():
		return Response{}, ctx.Err()
	}
	var err error
	select {
	case <-s.stop:
		err = ErrInterrupted
	case <-s.finish:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if b.returnGate != nil {
		select {
		case <-b.returnGate:
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	return Response{Text: "partial", Accounting: testAccounting()}, err
}
func (b *interruptBackend) Interrupt(ctx context.Context, r InterruptRequest) (InterruptResult, error) {
	b.mu.Lock()
	s := b.sessions[r.TaskID]
	b.mu.Unlock()
	select {
	case b.requests <- r:
	case <-ctx.Done():
		return InterruptResult{State: InterruptUncertain}, ctx.Err()
	}
	if b.control != nil {
		return b.control(ctx, r, s)
	}
	close(s.stop)
	return InterruptResult{AgentID: r.AgentID, TaskID: r.TaskID, State: InterruptInterrupted, Reusable: true}, nil
}
func interruptTestTeam(t *testing.T, b Backend, tools []Tool) (*Orchestrator, *Agent, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	team, err := New(Options{Backend: b, Concurrency: 1, Agents: map[string]AgentConfig{"a": {Provider: Codex, Tools: tools}}, Prices: testPrices()})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	a, err := team.Start(ctx, "a")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { _ = team.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("interrupt team cleanup timed out")
		}
		runtime.KeepAlive(a)
	})
	return team, a, ctx
}
func TestInterruptWaitsForOriginalRunAndKeepsAccounting(t *testing.T) {
	t.Parallel()

	b := newInterruptBackend()
	gate := make(chan struct{})
	b.returnGate = gate
	_, a, ctx := interruptTestTeam(t, b, nil)
	defer runtime.KeepAlive(a)
	first, err := a.Message(ctx, "one")
	if err != nil {
		t.Fatal(err)
	}
	session := collabReceive(t, b.started)
	done := make(chan error, 1)
	go func() {
		r, e := a.Interrupt(ctx)
		if e == nil && (!r.Reusable || r.TaskID != session.request.TaskID || r.State != InterruptInterrupted) {
			e = errors.New("incorrect control receipt")
		}
		done <- e
	}()
	collabReceive(t, b.requests)
	second, err := a.Message(ctx, "two")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case e := <-done:
		t.Fatal("returned before original Run", e)
	default:
	}
	select {
	case <-b.started:
		t.Fatal("successor entered early")
	default:
	}
	close(gate)
	if err := collabReceive(t, done); err != nil {
		t.Fatal(err)
	}
	result, err := first.Wait(ctx)
	if !errors.Is(err, ErrInterrupted) || result.Cost.Status != "cancelled" || result.Text != "partial" {
		t.Fatal(result, err)
	}
	next := collabReceive(t, b.started)
	close(next.finish)
	if _, err := second.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if len(a.Results()) != 2 {
		t.Fatal("duplicate outcome")
	}
}
func TestInterruptCapabilityGatesLeaveTurnUntouched(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		support   Support
		available Availability
		kind      error
	}{{"unsupported", SupportUnsupported, AvailabilityUnknown, ErrUnsupportedFeature}, {"unavailable", SupportSupported, AvailabilityUnavailable, ErrUnavailable}, {"unknown", SupportUnknown, AvailabilityUnknown, ErrUnavailable}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := newInterruptBackend()
			b.capability.Support, b.capability.Availability = tc.support, tc.available
			_, a, ctx := interruptTestTeam(t, b, nil)
			defer runtime.KeepAlive(a)
			task, err := a.Message(ctx, "one")
			if err != nil {
				t.Fatal(err)
			}
			s := collabReceive(t, b.started)
			if _, e := a.Interrupt(ctx); !errors.Is(e, tc.kind) {
				t.Fatal(e)
			}
			select {
			case <-b.requests:
				t.Fatal("unsupported operation invoked")
			default:
			}
			if s.ctx.Err() != nil {
				t.Fatal("capability rejection canceled turn")
			}
			close(s.finish)
			if _, e := task.Wait(ctx); e != nil {
				t.Fatal(e)
			}
		})
	}
	b := newInterruptBackend()
	_, a, ctx := interruptTestTeam(t, backendFunc(b.Run), nil)
	defer runtime.KeepAlive(a)
	if _, err := a.Interrupt(ctx); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	task, err := a.Message(ctx, "one")
	if err != nil {
		t.Fatal(err)
	}
	s := collabReceive(t, b.started)
	if _, err := a.Interrupt(ctx); !errors.Is(err, ErrUnsupportedFeature) {
		t.Fatal(err)
	}
	close(s.finish)
	if _, err := task.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}
func TestInterruptInvalidOrUncertainReceiptNeverResumes(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"wrong-task", "ack-only", "timeout", "bare-interrupted"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			b := newInterruptBackend()
			b.control = func(ctx context.Context, r InterruptRequest, s *interruptSession) (InterruptResult, error) {
				if mode == "timeout" {
					<-ctx.Done()
					return InterruptResult{State: InterruptUncertain}, ctx.Err()
				}
				if mode == "bare-interrupted" {
					return InterruptResult{}, ErrInterrupted
				}
				if mode == "ack-only" {
					return InterruptResult{AgentID: r.AgentID, TaskID: r.TaskID}, nil
				}
				return InterruptResult{AgentID: r.AgentID, TaskID: "another-task", State: InterruptInterrupted, Reusable: true}, nil
			}
			_, a, ctx := interruptTestTeam(t, b, nil)
			defer runtime.KeepAlive(a)
			task, err := a.Message(ctx, "one")
			if err != nil {
				t.Fatal(err)
			}
			collabReceive(t, b.started)
			control, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
			defer cancel()
			r, e := a.Interrupt(control)
			if !errors.Is(e, ErrConversationLost) || r.Reusable || r.State != InterruptUncertain {
				t.Fatal(r, e)
			}
			if mode == "timeout" && !errors.Is(e, context.DeadlineExceeded) {
				t.Fatal(e)
			}
			if _, e := task.Wait(ctx); e == nil {
				t.Fatal("uncertain task succeeded")
			}
			next, e := a.Message(ctx, "two")
			if e != nil {
				t.Fatal(e)
			}
			if _, e = next.Wait(ctx); !errors.Is(e, ErrConversationLost) {
				t.Fatal("uncertain reuse", e)
			}
			snapshot, e := a.Capabilities()
			if e != nil || snapshot.State != "lost" || snapshot.Lookup(FeatureInterrupt).Availability != AvailabilityUnavailable {
				t.Fatal(snapshot, e)
			}
			select {
			case <-b.started:
				t.Fatal("uncertain conversation invoked backend")
			default:
			}
		})
	}
}
func TestInterruptDuplicateCloseAndContextRaces(t *testing.T) {
	t.Parallel()

	b := newInterruptBackend()
	b.control = func(ctx context.Context, r InterruptRequest, s *interruptSession) (InterruptResult, error) {
		<-s.ctx.Done()
		close(s.stop)
		return InterruptResult{AgentID: r.AgentID, TaskID: r.TaskID, State: InterruptInterrupted, Reusable: true}, nil
	}
	_, a, ctx := interruptTestTeam(t, b, nil)
	defer runtime.KeepAlive(a)
	task, e := a.Message(ctx, "one")
	if e != nil {
		t.Fatal(e)
	}
	collabReceive(t, b.started)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, e := a.Interrupt(canceled); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	go func() { _, e := a.Interrupt(ctx); done <- e }()
	collabReceive(t, b.requests)
	if _, e := a.Interrupt(ctx); !errors.Is(e, ErrOwnershipConflict) {
		t.Fatal(e)
	}
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	if e := collabReceive(t, done); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
	if e := collabReceive(t, closed); e != nil {
		t.Fatal(e)
	}
	if _, e := task.Wait(ctx); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if _, e := a.Message(ctx, "after close"); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
}
func TestCollaborationInterruptOwnedQueuedAndBorrowedReuse(t *testing.T) {
	t.Parallel()

	b := newInterruptBackend()
	bridge := mustBridge(t, testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }))
	_, a, ctx := interruptTestTeam(t, b, []Tool{bridge.Tool()})
	defer runtime.KeepAlive(a)
	input := make(chan Work, 2)
	h, err := NewCollaboration(ctx, CollaborationOptions{Work: input})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		done := make(chan struct{})
		go func() { _ = h.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("collaboration cleanup timeout")
		}
	})
	if err := bridge.Bind(h, "p", a); err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p", a); err != nil {
		t.Fatal(err)
	}
	input <- Work{ID: "running", Goal: "one", Assignee: "p"}
	if !collabReceive(t, h.Admissions()).Admitted {
		t.Fatal("not admitted")
	}
	session := collabReceive(t, b.started)
	if _, err := a.Interrupt(ctx); !errors.Is(err, ErrAgentLeased) {
		t.Fatal(err)
	}
	input <- Work{ID: "queued", Goal: "two", Assignee: "p"}
	if !collabReceive(t, h.Admissions()).Admitted {
		t.Fatal("not admitted")
	}
	r, err := h.Interrupt(ctx, "queued")
	if err != nil || r.State != InterruptQueued || r.WorkID != "queued" {
		t.Fatal(r, err)
	}
	q := collabReceive(t, h.Outcomes())
	if q.WorkID != "queued" || q.State != "cancelled" {
		t.Fatal(q)
	}
	select {
	case <-b.requests:
		t.Fatal("queued cancellation called native interrupt")
	default:
	}
	if session.ctx.Err() != nil {
		t.Fatal("queued cancellation stopped current turn")
	}
	r, err = h.Interrupt(ctx, "running")
	if err != nil || !r.Reusable || r.TaskID != session.request.TaskID || r.WorkID != "running" || r.Participant != "p" || r.AgentID != a.Status().AgentID {
		t.Fatal(r, err)
	}
	out := collabReceive(t, h.Outcomes())
	if out.State != "cancelled" || !errors.Is(out.Outcome.Err, ErrInterrupted) || out.Outcome.Result.Text != "partial" {
		t.Fatal(out)
	}
	if _, err := h.Interrupt(ctx, "missing"); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := a.Message(ctx, "after stop")
	if err != nil {
		t.Fatal(err)
	}
	s := collabReceive(t, b.started)
	close(s.finish)
	if _, err = next.Wait(ctx); err != nil {
		t.Fatal("borrowed agent not reusable", err)
	}
	if len(a.Results()) != 3 {
		t.Fatal("terminal accounting duplicated")
	}
}

func TestCollaborationHardStopRetainsPartialAccountingAndAgentOwner(t *testing.T) {
	t.Parallel()

	b := newInterruptBackend()
	bridge := mustBridge(t, testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }))
	_, a, ctx := interruptTestTeam(t, b, []Tool{bridge.Tool()})
	defer runtime.KeepAlive(a)
	input := make(chan Work, 1)
	h, err := NewCollaboration(ctx, CollaborationOptions{Work: input})
	if err != nil {
		t.Fatal(err)
	}
	if err := bridge.Bind(h, "p", a); err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p", a); err != nil {
		t.Fatal(err)
	}
	input <- Work{ID: "hard-stop", Goal: "one", Assignee: "p"}
	if !collabReceive(t, h.Admissions()).Admitted {
		t.Fatal("not admitted")
	}
	collabReceive(t, b.started)
	done := make(chan error, 1)
	go func() { done <- h.Close() }()
	if err := collabReceive(t, done); err != nil {
		t.Fatal(err)
	}
	snapshot := h.Snapshot()
	if len(snapshot.Participants) != 0 || len(snapshot.Work) != 1 || snapshot.Work[0].Outcome == nil || snapshot.Work[0].Outcome.State != "cancelled" {
		t.Fatal(snapshot)
	}
	result := snapshot.Work[0].Outcome.Outcome.Result
	if result.Text != "partial" || result.Cost.EstimatedUSD == nil || *result.Cost.EstimatedUSD <= 0 || result.Cost.ReportedUSD != nil || result.Cost.AgentID != a.Status().AgentID {
		t.Fatal(result)
	}
	// A custom backend may itself preserve its conversation under ordinary
	// cancellation. Collaboration stop does not close the borrowed Agent object.
	next, err := a.Message(ctx, "after stop")
	if err != nil {
		t.Fatal(err)
	}
	s := collabReceive(t, b.started)
	close(s.finish)
	if _, err := next.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if len(a.Results()) != 2 {
		t.Fatal("hard-stop accounting duplicated")
	}
}

func TestInterruptControlWaitReleasesExecutionCapacity(t *testing.T) {
	t.Parallel()

	b := newInterruptBackend()
	release := make(chan struct{})
	b.control = func(ctx context.Context, r InterruptRequest, s *interruptSession) (InterruptResult, error) {
		close(s.stop)
		select {
		case <-release:
		case <-ctx.Done():
			return InterruptResult{State: InterruptUncertain}, ctx.Err()
		}
		return InterruptResult{AgentID: r.AgentID, TaskID: r.TaskID, State: InterruptInterrupted, Reusable: true}, nil
	}
	team, a, ctx := interruptTestTeam(t, b, nil)
	defer runtime.KeepAlive(a)
	other, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(other)
	first, err := a.Message(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	collabReceive(t, b.started)
	done := make(chan error, 1)
	go func() { _, e := a.Interrupt(ctx); done <- e }()
	collabReceive(t, b.requests)
	second, err := other.Message(ctx, "independent")
	if err != nil {
		t.Fatal(err)
	}
	independent := collabReceive(t, b.started)
	if independent.request.AgentID != other.Status().AgentID {
		t.Fatal("unexpected executing agent")
	}
	close(independent.finish)
	if _, err := second.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := collabReceive(t, done); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Wait(ctx); !errors.Is(err, ErrInterrupted) {
		t.Fatal(err)
	}
}

func TestCollaborationInterruptKeepsApprovedPeerTurnsDistinct(t *testing.T) {
	t.Parallel()

	b := newInterruptBackend()
	f := newPeerFixture(t, 1, nil, false, func(chan<- collaborationToolSession) Backend { return b })
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	f.work <- Work{ID: "source", Goal: "source", Assignee: "a"}
	if admission := collabReceive(t, f.h.Admissions()); !admission.Admitted {
		t.Fatal(admission)
	}
	source := collabReceive(t, b.started)
	// Self-delivery waits at this exact task boundary, then becomes an ordinary
	// approved turn after the original work settles. It shares WorkID, not TaskID.
	peerPropose(t, collaborationToolSession{ctx: source.ctx, request: source.request}, "after-source", "a")
	proposal := collabReceive(t, f.h.PeerProposals())
	f.decisions <- peerDecisionFor(proposal, "approve", "approve")
	collabEventually(t, func() bool {
		row := peerRouteSnapshot(t, f.h, proposal.ProposalID, false)
		return len(row.Deliveries) == 1 && row.Deliveries[0].State == "waiting"
	})
	receipt, err := f.h.Interrupt(ctx, "source")
	if err != nil || receipt.TaskID != source.request.TaskID || !receipt.Reusable {
		t.Fatal(receipt, err)
	}
	request := collabReceive(t, b.requests)
	if request.TaskID != source.request.TaskID {
		t.Fatal("control targeted another task", request)
	}
	outcome := collabReceive(t, f.h.Outcomes())
	if outcome.WorkID != "source" || outcome.State != "cancelled" || !errors.Is(outcome.Outcome.Err, ErrInterrupted) {
		t.Fatal(outcome)
	}
	peer := collabReceive(t, b.started)
	if peer.request.AgentID != source.request.AgentID || peer.request.TaskID == source.request.TaskID || peer.request.Correlation.WorkID != "source" {
		t.Fatal("peer identity collapsed into original work", peer.request)
	}
	if _, err := f.h.Interrupt(ctx, "source"); !errors.Is(err, ErrUnavailable) {
		t.Fatal("settled work control reached a peer turn", err)
	}
	if _, err := f.agents[0].Interrupt(ctx); !errors.Is(err, ErrAgentLeased) {
		t.Fatal("direct control bypassed peer lease", err)
	}
	// Another work item queued behind the peer is canceled by its own handle.
	f.work <- Work{ID: "queued", Goal: "queued", Assignee: "a"}
	if admission := collabReceive(t, f.h.Admissions()); !admission.Admitted {
		t.Fatal(admission)
	}
	queued, err := f.h.Interrupt(ctx, "queued")
	if err != nil || queued.State != InterruptQueued || queued.TaskID == peer.request.TaskID {
		t.Fatal(queued, err)
	}
	if outcome := collabReceive(t, f.h.Outcomes()); outcome.WorkID != "queued" || outcome.State != "cancelled" {
		t.Fatal(outcome)
	}
	select {
	case extra := <-b.requests:
		t.Fatal("peer received unrelated control", extra)
	default:
	}
	if err := peer.ctx.Err(); err != nil {
		t.Fatal("peer was canceled", err)
	}
	if err := f.h.Detach("a"); !errors.Is(err, ErrAgentBusy) {
		t.Fatal("active peer lease was released", err)
	}
	close(peer.finish)
	route := peerRouteSnapshot(t, f.h, proposal.ProposalID, true)
	if route.State != "completed" || len(route.Deliveries) != 1 || route.Deliveries[0].TaskID != peer.request.TaskID || route.Deliveries[0].Outcome.Err != nil || route.Deliveries[0].Outcome.Result.Cost.EstimatedUSD == nil {
		t.Fatal(route)
	}
	if err := f.h.Detach("a"); err != nil {
		t.Fatal(err)
	}
	task, err := f.agents[0].Message(ctx, "reuse after peer")
	if err != nil {
		t.Fatal(err)
	}
	followup := collabReceive(t, b.started)
	close(followup.finish)
	if _, err := task.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if rows := f.agents[0].Results(); len(rows) != 4 {
		t.Fatal("original, queued, peer and follow-up must each settle once", len(rows))
	}
}
