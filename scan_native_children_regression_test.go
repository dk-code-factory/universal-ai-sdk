package agents

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type firstPublicationContext struct {
	context.Context
	calls            atomic.Int32
	entered, release chan struct{}
}

func (c *firstPublicationContext) Err() error {
	if c.calls.Add(1) == 1 {
		close(c.entered)
		<-c.release
	}
	return c.Context.Err()
}

func TestNativeChildOriginRepairCannotOvertakeTerminal(t *testing.T) {
	t.Parallel()
	r := parserRouter(Codex)
	s, err := r.begin(Request{TaskID: "host-task"})
	if err != nil {
		t.Fatal(err)
	}
	defer r.end(s)
	parseChild(t, r, "item/completed", `{"threadId":"private-root","turnId":"root-turn","item":{"type":"collabAgentToolCall","tool":"spawnAgent","senderThreadId":"private-root","receiverThreadIds":["child"]}}`)
	parseChild(t, r, "turn/started", `{"threadId":"child","turn":{"id":"child-turn","status":"inProgress"}}`)
	ctx := &firstPublicationContext{Context: context.Background(), entered: make(chan struct{}), release: make(chan struct{})}
	queue := make(chan NativeChildEvent, 4)
	r.observer = &nativeObserver{ctx: ctx, queue: queue}
	done := make(chan error, 1)
	go func() { done <- r.bindTurn(s, "root-turn") }()
	select {
	case <-ctx.entered:
	case <-time.After(time.Second):
		t.Fatal("origin repair did not reach publication")
	}
	r.route(wireFrame{Method: "turn/completed", Params: json.RawMessage(`{"threadId":"child","turn":{"id":"child-turn","status":"completed"}}`)})
	close(ctx.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(queue) != 1 {
		t.Fatal("obsolete origin repair was queued after terminal", len(queue))
	}
	if event := <-queue; event.Child == nil || !event.Child.Terminal || !event.Child.OriginKnown {
		t.Fatal(event)
	}
}

func TestNativeCodexAncestryRepairDoesNotInventLaunchOrigin(t *testing.T) {
	t.Parallel()
	for _, discovery := range []string{"spawn", "activity"} {
		for _, parentFirst := range []bool{false, true} {
			t.Run(discovery+map[bool]string{false: "/child-first", true: "/parent-first"}[parentFirst], func(t *testing.T) {
				t.Parallel()

				r := parserRouter(Codex)
				s, err := r.begin(Request{TaskID: "host-task", Correlation: Correlation{WorkID: "work"}})
				if err != nil {
					t.Fatal(err)
				}
				defer r.end(s)
				if err := r.bindTurn(s, "root-turn"); err != nil {
					t.Fatal(err)
				}
				parent := func() {
					if discovery == "spawn" {
						parseChild(t, r, "item/completed", `{"threadId":"private-root","turnId":"root-turn","item":{"type":"collabAgentToolCall","tool":"spawnAgent","senderThreadId":"private-root","receiverThreadIds":["parent"]}}`)
					} else {
						parseChild(t, r, "item/completed", `{"threadId":"private-root","turnId":"root-turn","item":{"type":"subAgentActivity","agentThreadId":"parent","kind":"started"}}`)
					}
				}
				if parentFirst {
					parent()
				}
				parseChild(t, r, "thread/started", `{"thread":{"id":"descendant","parentThreadId":"parent"}}`)
				if !parentFirst {
					parent()
				}
				children := r.snapshot().Children
				if len(children) != 2 {
					t.Fatal("deferred descendant stayed hidden", children)
				}
				child := r.children["descendant"].value
				if !child.AncestryKnown || child.ParentChildID != r.children["parent"].value.ChildID || child.OriginKnown || child.TaskID != "" || child.Correlation != (Correlation{}) {
					t.Fatal("ancestry fabricated launch authority", child)
				}
			})
		}
	}
}

func TestNativeChildrenReadFailureMarksCachedSnapshotLost(t *testing.T) {
	t.Parallel()
	b := &legacyChildCloseBackend{childBackend: newChildBackend()}
	_, a := collaborationFixture(t, b)
	b.push(a.Status().AgentID, NativeChild{ChildID: "child", State: NativeChildRunning})
	before, err := a.NativeChildren()
	if err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.unavailable = true
	b.mu.Unlock()
	after, err := a.NativeChildren()
	if !errors.Is(err, ErrUnavailable) || !after.ObservationLost || after.Availability != AvailabilityUnavailable || len(after.Children) != 1 || !after.Children[0].Uncertain || after.Children[0].State != NativeChildUnknown {
		t.Fatal("backend failure returned healthy cached children", after, err)
	}
	if before.ObservationLost || before.Children[0].State != NativeChildRunning {
		t.Fatal("cached read mutated previous snapshot", before)
	}
}

func TestNativeChildTerminalPublicationSurvivesOriginRepair(t *testing.T) {
	t.Parallel()

	r := parserRouter(Codex)
	s, err := r.begin(Request{TaskID: "host-task"})
	if err != nil {
		t.Fatal(err)
	}
	defer r.end(s)
	parseChild(t, r, "item/completed", `{"threadId":"private-root","turnId":"root-turn","item":{"type":"collabAgentToolCall","tool":"spawnAgent","senderThreadId":"private-root","receiverThreadIds":["child"]}}`)
	parseChild(t, r, "turn/started", `{"threadId":"child","turn":{"id":"child-turn","status":"inProgress"}}`)
	ctx := &firstPublicationContext{Context: context.Background(), entered: make(chan struct{}), release: make(chan struct{})}
	queue := make(chan NativeChildEvent, 4)
	r.observer = &nativeObserver{ctx: ctx, queue: queue}
	done := make(chan struct{})
	go func() {
		r.route(wireFrame{Method: "turn/completed", Params: json.RawMessage(`{"threadId":"child","turn":{"id":"child-turn","status":"completed"}}`)})
		close(done)
	}()
	select {
	case <-ctx.entered:
	case <-time.After(time.Second):
		t.Fatal("terminal publication not reached")
	}
	if err := r.bindTurn(s, "root-turn"); err != nil {
		t.Fatal(err)
	}
	close(ctx.release)
	<-done
	var events []NativeChildEvent
	for len(queue) > 0 {
		events = append(events, <-queue)
	}
	for _, e := range events {
		if e.Kind == "terminal" {
			return
		}
	}
	t.Fatalf("terminal event lost: %+v; terminal child=%+v", events, r.children["child"].value)
}

func TestNativeChildOriginRepairCannotPublishAfterObservationLoss(t *testing.T) {
	t.Parallel()

	r := parserRouter(Codex)
	closed := make(chan struct{})
	close(closed)
	r.n.conn = &connection{cancel: func() {}, closeDone: closed}
	r.n.conn.closeOnce.Do(func() {})
	s, err := r.begin(Request{TaskID: "host-task"})
	if err != nil {
		t.Fatal(err)
	}
	defer r.end(s)
	parseChild(t, r, "item/completed", `{"threadId":"private-root","turnId":"root-turn","item":{"type":"collabAgentToolCall","tool":"spawnAgent","senderThreadId":"private-root","receiverThreadIds":["child"]}}`)
	parseChild(t, r, "turn/started", `{"threadId":"child","turn":{"id":"child-turn","status":"inProgress"}}`)
	ctx := &firstPublicationContext{Context: context.Background(), entered: make(chan struct{}), release: make(chan struct{})}
	queue := make(chan NativeChildEvent, 4)
	r.observer = &nativeObserver{ctx: ctx, queue: queue}
	done := make(chan error, 1)
	go func() { done <- r.bindTurn(s, "root-turn") }()
	select {
	case <-ctx.entered:
	case <-time.After(time.Second):
		t.Fatal("origin publication not reached")
	}
	r.fail(ErrConversationLost)
	close(ctx.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	loss := false
	for len(queue) > 0 {
		e := <-queue
		if e.Kind == "observation_lost" {
			loss = true
		}
		if loss && e.Child != nil && !e.Child.ObservationLost {
			t.Fatalf("healthy child delivered after observation loss: %+v", e.Child)
		}
	}
	if !loss {
		t.Fatal("missing loss event")
	}
}
