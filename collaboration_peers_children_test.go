package agents

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

// The optional observer emits through the SDK's real lifetime delivery worker;
// Run still uses the trusted Backend context for the prepared peer operation.
type peerChildBackend struct {
	*childBackend
	sessions chan<- collaborationToolSession
}

func (b *peerChildBackend) Run(ctx context.Context, r Request, emit func(Event)) (Response, error) {
	return toolSessionBackend(b.sessions).Run(ctx, r, emit)
}

// The separate context check bounds even a continuously ready input; closed
// output returns its buffered child events and then stops at the first !ok.
func drainPeerChildEvents(ctx context.Context, input <-chan Event) ([]Event, error) {
	var events []Event
	for {
		if err := ctx.Err(); err != nil {
			return events, err
		}
		select {
		case event, ok := <-input:
			if !ok {
				return events, nil
			}
			if event.Type == EventNativeChild {
				events = append(events, event)
			}
		default:
			return events, nil
		}
	}
}

func TestPeerChildDrainHandlesClosedOutputWithinDeadline(t *testing.T) {
	t.Parallel()

	h := newCollaborationTest(t, CollaborationOptions{})
	h.emit(Event{Type: "task.queued"})
	h.emit(Event{Type: EventNativeChild, TaskID: "buffered-child"})
	if err := collabClose(t, h); err != nil {
		t.Fatal(err)
	}

	// Use the SDK's actually closed output, retaining a child event buffered
	// before closure. The helper's context guard makes an omitted !ok check a
	// bounded test failure instead of stranding this test and its cleanup.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	events, err := drainPeerChildEvents(ctx, h.Events())
	if err != nil || len(events) != 1 || events[0].TaskID != "buffered-child" {
		t.Fatalf("closed buffered drain: events=%+v err=%v", events, err)
	}
	events, err = drainPeerChildEvents(ctx, h.Events())
	if err != nil || len(events) != 0 {
		t.Fatalf("closed empty drain: events=%+v err=%v", events, err)
	}

	// A ready input must not override an already ended drain lifetime.
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	if _, err := drainPeerChildEvents(cancelled, h.Events()); err != context.Canceled {
		t.Fatalf("drain ignored cancellation: %v", err)
	}
}

func TestPeerRecipientNativeChildEventsKeepExactOrigin(t *testing.T) {
	t.Parallel()

	b := &peerChildBackend{childBackend: newChildBackend()}
	f := newPeerFixture(t, 3, nil, false, func(sessions chan<- collaborationToolSession) Backend { b.sessions = sessions; return b })
	source := f.start(t, "child-work", "a")
	peerPropose(t, source, "root", "b")
	p := collabReceive(t, f.h.PeerProposals())
	f.decisions <- peerDecisionFor(p, "approve-root", "approve")
	target := collabReceive(t, f.sessions)
	child := func(s collaborationToolSession, id string) NativeChild {
		return NativeChild{Correlation: s.request.Correlation, AgentID: s.request.AgentID, TaskID: s.request.TaskID, ChildID: id, OriginKnown: true, AncestryKnown: true, State: NativeChildRunning, Accounting: NativeChildParentAggregate}
	}
	// OnEvent is a processing barrier: the same lifetime worker calls it after
	// the collaboration filter, even for events that the filter rejects. It does
	// not substitute for assertions on the public Collaboration.Events output.
	waitProcessed := func(id string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		for {
			select {
			case <-ctx.Done():
				t.Fatal("child event processing deadline", id)
			case e := <-f.observed:
				var v NativeChildEvent
				if e.Type == EventNativeChild && json.Unmarshal(e.Data, &v) == nil && v.Child != nil && v.Child.ChildID == id {
					return
				}
			}
		}
	}
	push := func(owner string, c NativeChild, want bool) {
		t.Helper()
		b.push(owner, c)
		waitProcessed(c.ChildID)
		drainCtx, cancelDrain := context.WithTimeout(context.Background(), time.Second)
		events, err := drainPeerChildEvents(drainCtx, f.h.Events())
		cancelDrain()
		if err != nil {
			t.Fatal("child event drain deadline", err)
		}
		if !want {
			if len(events) != 0 {
				t.Fatalf("rejected child reached collaboration: %+v", events)
			}
			return
		}
		if len(events) != 1 {
			t.Fatalf("child %s: got %d collaboration events", c.ChildID, len(events))
		}
		e := events[0]
		var v NativeChildEvent
		if err := json.Unmarshal(e.Data, &v); err != nil {
			t.Fatal(err)
		}
		if e.TaskID != c.TaskID || e.AgentID != owner || e.Correlation != c.Correlation || e.WorkID != "child-work" || v.Child == nil || v.Child.ChildID != c.ChildID || v.Child.TaskID != c.TaskID || v.Child.Correlation != c.Correlation {
			t.Fatalf("child attribution changed: %+v / %+v", e, v)
		}
	}
	// Preserve the original source-owner path and approve the recipient's exact
	// native task, not a blanket work/participant exception.
	push(source.request.AgentID, child(source, "source-positive"), true)
	push(target.request.AgentID, child(target, "recipient-positive"), true)
	wrong := child(target, "wrong-task")
	wrong.TaskID = source.request.TaskID
	push(target.request.AgentID, wrong, false)
	wrong = child(target, "unknown-task")
	wrong.TaskID = "unsubmitted-task"
	push(target.request.AgentID, wrong, false)
	wrong = child(target, "wrong-work")
	wrong.WorkID = "another-work"
	push(target.request.AgentID, wrong, false)
	wrong = child(target, "wrong-alias")
	wrong.Participant = "c"
	push(target.request.AgentID, wrong, false)
	finishPeerSession(target)
	_ = peerRouteSnapshot(t, f.h, p.ProposalID, true)
	push(target.request.AgentID, child(target, "late-recipient-positive"), true)
	if err := f.h.Detach("b"); err != nil {
		t.Fatal(err)
	}
	push(target.request.AgentID, child(target, "detached-task"), false)
	attachTest(t, f.h, "b", f.agents[1])
	push(target.request.AgentID, child(target, "stale-reattached-task"), false)
	if err := f.h.Detach("b"); err != nil {
		t.Fatal(err)
	}
	replacement, err := f.team.Start(f.h.context, "same")
	if err != nil {
		t.Fatal(err)
	}
	f.agents = append(f.agents, replacement)
	attachTest(t, f.h, "b", replacement)
	push(target.request.AgentID, child(target, "replaced-old-instance"), false)
	wrong = child(target, "replacement-forged-old-task")
	wrong.AgentID = replacement.Status().AgentID
	push(replacement.Status().AgentID, wrong, false)
	// A fresh approved delivery to the replacement gets its own task and lease.
	peerPropose(t, source, "replacement", "b")
	next := collabReceive(t, f.h.PeerProposals())
	f.decisions <- peerDecisionFor(next, "approve-replacement", "approve")
	fresh := collabReceive(t, f.sessions)
	if fresh.request.AgentID == target.request.AgentID {
		t.Fatal("replacement did not change instance")
	}
	push(fresh.request.AgentID, child(fresh, "replacement-positive"), true)
	finishPeerSession(fresh)
	_ = peerRouteSnapshot(t, f.h, next.ProposalID, true)
	finishPeerSession(source)
	_ = collabReceive(t, f.h.Outcomes())
	push(fresh.request.AgentID, child(fresh, "late-after-source-positive"), true)
	if len(f.team.Ledger().Entries()) != 3 {
		t.Fatal("child observation duplicated peer accounting", f.team.Ledger().Entries())
	}
}
