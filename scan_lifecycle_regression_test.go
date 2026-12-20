package agents

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestWrapperCallsDoNotRetainCompletedResponses(t *testing.T) {
	t.Parallel()
	team, err := New(Options{Backend: backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Text: r.Prompt}, nil
	}), Agents: map[string]AgentConfig{"agent": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	for i := 0; i < 10; i++ {
		result, err := team.Run(context.Background(), "agent", "response")
		if err != nil || result.Text != "response" {
			t.Fatal(result, err)
		}
	}
	team.mu.Lock()
	c := team.wrappers["agent"]
	team.mu.Unlock()
	c.mu.Lock()
	retained := len(c.handles)
	c.mu.Unlock()
	if retained != 0 || len(team.Ledger().Entries()) != 10 {
		t.Fatal("wrapper retained responses or lost accounting", retained)
	}
	agent, err := team.Start(context.Background(), "agent")
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	task, err := agent.Message(context.Background(), "explicit history")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := task.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(agent.Results()) != 1 {
		t.Fatal("explicit agent lost its public history")
	}
}

func TestLegacyInputDiscardsAnswerAfterCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	endpoint, err := openTools(AgentConfig{OnInput: func(ctx context.Context, _ string) (string, error) {
		close(entered)
		<-ctx.Done()
		return "late answer", nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.close()
	type result struct {
		value any
		err   error
	}
	done := make(chan result, 1)
	go func() {
		v, err := endpoint.invoke(ctx, "request_input", json.RawMessage(`{"question":"continue?"}`))
		done <- result{v, err}
	}()
	<-entered
	cancel()
	r := <-done
	if r.value != nil || !errors.Is(r.err, context.Canceled) {
		t.Fatal("cancelled input returned a late answer", r)
	}
}

func TestInterruptSelectsAcceptedQueueHeadBeforeExecution(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	team, err := New(Options{Agents: map[string]AgentConfig{"a": {Provider: Codex}}, Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		calls.Add(1)
		return Response{}, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Leave the execution loop unstarted to hold the accepted/dequeue boundary.
	c := &controller{team: team, id: "queued", name: "a", config: team.configs["a"], ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1)}
	c.work = team.work.register(c.id, c.name, Codex, 0)
	defer team.work.unregister(c.work)
	task, err := c.submit(ctx, "queued message")
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := (&Agent{c: c}).Interrupt(ctx)
	if err != nil || receipt.State != InterruptQueued || receipt.TaskID == "" {
		t.Fatal(receipt, err)
	}
	if _, err := task.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if calls.Load() != 0 || len(team.Ledger().Entries()) != 1 || len(c.queue) != 0 {
		t.Fatal("queued interruption invoked model or lost settlement")
	}
}

// Hiding cancelCtx's Value makes context.WithCancel use this AfterFunc hook.
// A rejected constructor must stop the registration it created.
type constructorCancellationContext struct {
	context.Context
	registrations, stops atomic.Int32
}

func (c *constructorCancellationContext) Value(any) any { return nil }
func (c *constructorCancellationContext) AfterFunc(func()) func() bool {
	c.registrations.Add(1)
	var stopped atomic.Bool
	return func() bool {
		if !stopped.CompareAndSwap(false, true) {
			return false
		}
		c.stops.Add(1)
		return true
	}
}
func TestCollaborationConstructorReleasesOwnershipOnConnectionError(t *testing.T) {
	t.Parallel()
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &constructorCancellationContext{Context: parent}
	revisions := 2
	h, err := NewCollaboration(ctx, CollaborationOptions{
		Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{MaxRepairs: 1}, WorkOwnership: &WorkOwnershipOptions{},
		Connection: &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: &ReviewReviseOptions{Author: "a", Reviewer: "b", MaxRevisions: &revisions}},
	})
	if h != nil {
		defer h.Close()
	}
	if !errors.Is(err, ErrConnectionConfiguration) {
		t.Fatal(err)
	}
	if ctx.registrations.Load() == 0 || ctx.registrations.Load() != ctx.stops.Load() {
		t.Fatal("rejected constructor retained ownership context", ctx.registrations.Load(), ctx.stops.Load())
	}
}

func TestPeerInboxRejectsExpiredRouteBeforeTimerDelivery(t *testing.T) {
	t.Parallel()
	clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boundary := &TaskHandle{}
	c := &controller{running: &message{id: "task", handle: boundary}}
	delivery := &peerDelivery{row: PeerDelivery{Correlation: Correlation{Participant: "a", WorkID: "work"}, State: "waiting", AgentID: "agent"}, lease: &collaborationLease{agent: &Agent{c: c}}, boundary: boundary, claimed: make(chan struct{})}
	route := &peerRoute{context: ctx, cancel: cancel, remaining: 2, work: &collaborationWork{}, row: PeerRoutingRecord{Proposal: PeerProposal{Deadline: clock.Now().Add(-time.Second)}}, deliveries: []*peerDelivery{delivery}}
	h := &Collaboration{limitManual: clock.state, peers: &collaborationPeers{routes: []*peerRoute{route}, deliveries: 2}}
	got := h.peerInboxLocked(CollaborationInvocation{Correlation: Correlation{Participant: "a", WorkID: "work"}, AgentID: "agent", TaskID: "task"})
	if len(got) != 0 || route.terminalState != "expired" || ctx.Err() == nil || delivery.terminal {
		t.Fatal("expired inbox route was claimed before expiry processing", got, route.terminalState)
	}
}
