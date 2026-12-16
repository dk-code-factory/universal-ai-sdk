package agents

import (
	"context"
	"encoding/json"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestSupervisorPureDataEffectsUseC3AtomicHostAuthority(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"approve", "deny", "unknown-candidate", "reserved-alias"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			var candidate *Agent
			var candidateTeam *Orchestrator
			var h *Collaboration
			f := newSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) {
				o.Participants = &ParticipantOptions{MetadataVisibility: map[string]ParticipantVisibility{"role": {Coordinator: true}}, SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"b": {Keys: []string{"role"}, MaxUses: 2, MaxValueBytes: 128, MaxLifetime: time.Minute}}}
				o.Coordinator.ValidateGrants = func(_ context.Context, _ CoordinatorRequest, d CoordinatorDecision) error {
					_ = h.Snapshot()
					if mode == "deny" {
						return ErrHostAccess
					}
					if len(d.Effects.Access) != 1 || len(d.Effects.Grants) != 1 {
						return ErrHostAccess
					}
					return nil
				}
			}, func(f *supervisorFixture, _ *Options, s *SupervisorOptions) {
				tools, err := f.h.Tools("d", CollaborationPeerOperation(), CollaborationCoordinatorOperation())
				if err != nil {
					t.Fatal(err)
				}
				candidateTeam, err = New(Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
					return Response{Text: "candidate reusable", Accounting: testAccounting()}, nil
				}), Agents: map[string]AgentConfig{"candidate": {Provider: Codex, Tools: tools}}})
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				t.Cleanup(func() {
					cancel()
					done := make(chan struct{})
					go func() { _ = candidateTeam.Close(); close(done) }()
					collabDone(t, done)
					runtime.KeepAlive(candidate)
				})
				candidate, err = candidateTeam.Start(ctx, "candidate")
				if err != nil {
					t.Fatal(err)
				}
				s.Candidates = map[string]*Agent{"prepared": candidate}
			})
			h = f.h
			source := f.start(t, "effects")
			_, err := coordinateCall(t, source, map[string]any{"action": "state", "key": "proposal", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"role": "proposed"}}}}})
			if err != nil {
				t.Fatal(err)
			}
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			if !reflect.DeepEqual(call.request.Candidates, []string{"prepared"}) {
				t.Fatal(call.request)
			}
			r := supervisorReplyFor(call, "update")
			expires := call.request.Request.CreatedAt.Add(time.Second)
			r.Decision.Effects = SupervisorEffects{Membership: []SupervisorMembership{{Participant: "d", Candidate: "prepared"}}, Groups: []CoordinatorGroup{{Name: "reviewers", Participants: []string{"b", "d"}}}, Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer", "coordinate", "work", "participant", "inspect"}}}, Patches: []ParticipantPatch{{Participant: "b", Set: map[string]string{"role": "approved"}}}, Access: []HostAccessRequest{{Participant: "b", Operation: "inspect", Resource: "repo", Actions: []string{"read"}, ExpiresAt: expires}}, SelfUpdates: []SelfUpdateAuthorization{{Participant: "b", Keys: []string{"role"}, MaxUses: 1, ExpiresAt: expires}}}
			if mode == "unknown-candidate" {
				r.Decision.Effects.Membership[0].Candidate = "forged"
			}
			if mode == "reserved-alias" {
				r.Decision.Effects.Membership[0].Participant = "coordinator"
			}
			before := h.Snapshot()
			supervisorSend(call, r)
			if mode == "unknown-candidate" {
				repair := collabReceive(t, f.calls)
				if len(h.Snapshot().Coordinator.Decisions) != 0 {
					t.Fatal("unknown host capability reached commit")
				}
				supervisorSend(repair, supervisorReplyFor(repair, "reject"))
			}
			out := collabReceive(t, h.SupervisorResults())
			after := h.Snapshot()
			if mode != "approve" {
				if mode != "unknown-candidate" && (out.Err == nil || out.Decision == nil || out.Decision.Applied) {
					t.Fatal(out)
				}
				if !reflect.DeepEqual(before.Participants, after.Participants) || !reflect.DeepEqual(before.Coordinator.Metadata, after.Coordinator.Metadata) || !reflect.DeepEqual(before.Peers.Groups, after.Peers.Groups) || len(after.ParticipantPolicy.Grants) != 0 || len(after.ParticipantPolicy.SelfUpdates) != 0 {
					t.Fatal("partial effects escaped C3", after)
				}
				return
			}
			if out.Err != nil || out.Decision == nil || !out.Decision.Applied || len(after.Participants) != 4 || len(after.ParticipantPolicy.Grants) != 1 || len(after.ParticipantPolicy.SelfUpdates) != 1 || after.Coordinator.Metadata[0].Values["role"] != "approved" {
				t.Fatal(out, after)
			}
			// Every response/receipt/snapshot is copied, including nested pure effects.
			out.Response.Decision.Effects.Patches[0].Set["role"] = "mutated"
			after.Coordinator.Metadata[0].Values["role"] = "mutated"
			if h.Snapshot().Coordinator.Metadata[0].Values["role"] != "approved" {
				t.Fatal("mutable snapshot")
			}
			source = f.start(t, "detach-effect")
			_, err = coordinateCall(t, source, map[string]any{"action": "state", "key": "detach", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"role": "proposal"}}}}})
			if err != nil {
				t.Fatal(err)
			}
			finishPeerSession(source)
			call = collabReceive(t, f.calls)
			r = supervisorReplyFor(call, "update")
			r.Decision.Effects = SupervisorEffects{Membership: []SupervisorMembership{{Participant: "d", Detach: true}}, Groups: []CoordinatorGroup{{Name: "reviewers", Participants: []string{"b"}}}, Metadata: []CoordinatorMetadata{{Participant: "c", Values: map[string]string{"role": "observer"}}}}
			supervisorSend(call, r)
			if out = collabReceive(t, h.SupervisorResults()); out.Err != nil {
				t.Fatal(out)
			}
			task, err := candidate.Message(context.Background(), "reused")
			if err != nil {
				t.Fatal(err)
			}
			if result, err := task.Wait(context.Background()); err != nil || result.Text != "candidate reusable" {
				t.Fatal(result, err)
			}
		})
	}
}

type supervisorChildBackend struct {
	Backend
	*childBackend
}

func (b *supervisorChildBackend) Run(ctx context.Context, r Request, emit func(Event)) (Response, error) {
	if r.Agent.OutputSchema != nil {
		b.push(r.AgentID, NativeChild{Correlation: r.Correlation, AgentID: r.AgentID, TaskID: r.TaskID, ChildID: "early-" + r.TaskID, OriginKnown: true, AncestryKnown: true, State: NativeChildRunning, Accounting: NativeChildParentAggregate})
	}
	return b.Backend.Run(ctx, r, emit)
}
func TestSupervisorChildObservationKeepsPrivateRoleOrigin(t *testing.T) {
	t.Parallel()

	child := &supervisorChildBackend{childBackend: newChildBackend()}
	f := newSupervisorFixture(t, 1, SupervisorOptions{}, nil, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
		child.Backend = o.Backend
		o.Backend = child
	})
	source := f.start(t, "children")
	peerPropose(t, source, "proposal", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	observed := receiveChild(t, ctx, f.h.Events(), func(c NativeChild) bool { return c.TaskID == call.native.TaskID })
	if observed.Participant != "coordinator" || observed.WorkID != "children" {
		t.Fatal(observed)
	}
	supervisorSend(call, supervisorReplyFor(call, "reject"))
	out := collabReceive(t, f.h.SupervisorResults())
	if out.Err != nil {
		t.Fatal(out)
	}
	// The participant's accounting can finish after the supervisor turn.
	collabEventually(t, func() bool { return len(f.team.Ledger().Entries()) == 2 })
	ledgerCount := len(f.team.Ledger().Entries())
	if err := f.h.DetachSupervisor(); err != nil {
		t.Fatal(err)
	}
	if err := f.h.AttachSupervisor("coordinator", f.supervisor, SupervisorOptions{}); err != nil {
		t.Fatal(err)
	}
	// Agent-origin bookkeeping still contains the old task but its retired
	// lease cannot enter the new collaboration role or create another charge.
	late := NativeChild{Correlation: call.native.Correlation, AgentID: call.native.AgentID, TaskID: call.native.TaskID, ChildID: "retired", OriginKnown: true, AncestryKnown: true, State: NativeChildCompleted, Accounting: NativeChildParentAggregate}
	data, _ := json.Marshal(NativeChildEvent{Kind: "observed", Child: &late})
	f.h.nativeChildEvent(f.supervisor.c, Event{Correlation: late.Correlation, AgentID: late.AgentID, TaskID: late.TaskID, Type: EventNativeChild, Data: data})
	if len(f.team.Ledger().Entries()) != ledgerCount {
		t.Fatal("child observation added charge")
	}
	for {
		select {
		case e, ok := <-f.h.Events():
			if !ok {
				t.Fatal("collaboration events closed before retired-origin check completed")
			}
			if e.Type == EventNativeChild && string(e.Data) == string(data) {
				t.Fatal("retired origin rebranded")
			}
		default:
			return
		}
	}
}

// Pause adapter timer cleanup after the ordinary native intent has settled.
// Expiring C3's request then removes every other hold on the FIFO token; only
// the real supervisor processing reservation keeps the next work pending.
type supervisorStopGateClock struct {
	*coordinatorFakeClock
	entered, release chan struct{}
	once             sync.Once
}
type supervisorStopGateTimer struct {
	CollaborationTimer
	clock *supervisorStopGateClock
}

func (c *supervisorStopGateClock) NewTimer(d time.Duration) CollaborationTimer {
	timer := c.coordinatorFakeClock.NewTimer(d)
	if d == time.Second {
		return supervisorStopGateTimer{timer, c}
	}
	return timer
}
func (t supervisorStopGateTimer) Stop() bool {
	stopped := t.CollaborationTimer.Stop()
	t.clock.once.Do(func() { close(t.clock.entered); <-t.clock.release })
	return stopped
}
func TestSupervisorFIFOTracksProcessingAfterNativeAndRouteSettlement(t *testing.T) {
	t.Parallel()

	clock := &supervisorStopGateClock{coordinatorFakeClock: newCoordinatorClock(), entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	unblock := func() { once.Do(func() { close(clock.release) }) }
	f := newSupervisorFixture(t, 1, SupervisorOptions{TurnTimeout: time.Second}, func(o *CollaborationOptions) {
		o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}
		o.Coordinator.Clock = clock
	})
	t.Cleanup(unblock)
	source := f.start(t, "processing")
	peerPropose(t, source, "proposal", "b")
	finishPeerSession(source)
	call := collabReceive(t, f.calls)
	supervisorSend(call, supervisorReplyFor(call, "reject"))
	collabDone(t, clock.entered)
	clock.Advance(6 * time.Second)
	for {
		receipt := collabReceive(t, f.h.CoordinatorResults())
		if receipt.State == "expired" {
			break
		}
	}
	collabEventually(t, func() bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		w := f.h.byID["processing"]
		return w.nativeActive == 0 && w.peerActive == 0
	})
	f.work <- Work{ID: "after-processing", Goal: "next", Assignee: "c"}
	if !collabReceive(t, f.h.Admissions()).Admitted {
		t.Fatal("next not admitted")
	}
	f.h.mu.Lock()
	work := f.h.byID["processing"]
	native, peer, processing := work.nativeActive, work.peerActive, work.supervisorActive
	f.h.mu.Unlock()
	snapshot := f.h.Snapshot()
	if native != 0 || peer != 0 || processing != 1 || snapshot.Delivery.OutstandingIntents != 0 || snapshot.Delivery.Work[1].Phase != "pending" || snapshot.Delivery.Active != 1 {
		t.Fatal(native, peer, processing, snapshot)
	}
	unblock()
	out := collabReceive(t, f.h.SupervisorResults())
	if out.Err == nil || out.Decision == nil || out.Decision.Applied {
		t.Fatal(out)
	}
	next := collabReceive(t, f.sessions)
	if next.request.WorkID != "after-processing" {
		t.Fatal(next.request)
	}
	finishPeerSession(next)
}
