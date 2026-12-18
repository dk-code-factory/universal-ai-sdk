package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

// Retain even an unexpectedly accepted constructor result before assertions.
func constructRoomTest(t *testing.T, options CollaborationOptions) (*Collaboration, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var h *Collaboration
	t.Cleanup(func() {
		cancel()
		if h == nil {
			return
		}
		closed := make(chan struct{})
		go func() { _ = h.Close(); close(closed) }()
		select {
		case <-closed:
		case <-time.After(3 * time.Second):
			t.Error("room construction cleanup timed out")
		}
		runtime.KeepAlive(h)
	})
	var err error
	h, err = NewCollaboration(ctx, options)
	return h, err
}

func roomFixture(t *testing.T, prebound, bounded bool, concurrency int, adjust func(*CollaborationOptions)) *assignedFixture {
	return newAssignedFixture(t, prebound, concurrency, acceptWorkPolicy, func(o *CollaborationOptions) {
		o.Peers = &PeerOptions{Timeout: 5 * time.Second}
		o.Coordinator = &CoordinatorOptions{}
		o.Participants = &ParticipantOptions{}
		o.Room = &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}, {Participant: "b"}}, Groups: []PeerGroup{{Name: "reviewers", Participants: []string{"b"}}}}
		if bounded {
			o.Room.MaxAdmittedWork = 1
			o.Room.MaxElapsed = 8 * time.Second
		}
		if adjust != nil {
			adjust(o)
		}
	})
}
func roomOne(id string) AssignedWork {
	return AssignedWork{ID: id, Goal: "room goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "author"}}}
}
func roomStatus(t *testing.T, f *assignedFixture, id string) AssignedWorkSnapshot {
	t.Helper()
	for _, s := range f.h.Snapshot().AssignedWork {
		if s.WorkID == id {
			return s
		}
	}
	t.Fatal("missing room work", id)
	return AssignedWorkSnapshot{}
}
func roomComplete(t *testing.T, f *assignedFixture, id string) {
	t.Helper()
	s := roomStatus(t, f, id)
	f.proposals <- WorkStatusProposal{WorkID: id, Revision: s.Revision, Key: "host-" + id, Kind: "completion", Content: "verified by host"}
}
func TestRoomCoreReadinessAndBothOrders(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := roomFixture(t, prebound, false, 2, func(o *CollaborationOptions) { o.Coordinator.Decisions = make(chan CoordinatorDecision) })
			if !f.h.Snapshot().Room.Ready {
				t.Fatal(f.h.Snapshot().Room)
			}
			if err := f.h.Detach("b"); err != nil {
				t.Fatal(err)
			}
			for _, id := range []string{"partial", "partial-again"} {
				f.input <- roomOne(id)
				r := collabReceive(t, f.h.AssignedAdmissions())
				if r.Admitted || !errors.Is(r.Err, ErrRoomNotReady) {
					t.Fatal(r)
				}
			}
			if len(f.team.Ledger().Entries()) != 0 || f.team.Status().Queued != 0 || len(f.h.Snapshot().AssignedWork) != 0 || f.h.Snapshot().Room.AcceptedWork != 0 {
				t.Fatal("readiness admitted native work")
			}
			if err := f.h.Attach("b", f.agents[1]); err != nil {
				t.Fatal(err)
			}
			if err := f.h.SetToolGrants("b", "work"); err != nil {
				t.Fatal(err)
			}
			f.input <- roomOne("revoked")
			if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted || !errors.Is(r.Err, ErrRoomNotReady) {
				t.Fatal(r)
			}
			if err := f.h.SetToolGrants("b", "peer", "coordinate", "participant", "work"); err != nil {
				t.Fatal(err)
			}
			f.input <- roomOne("ready")
			if r := collabReceive(t, f.h.AssignedAdmissions()); !r.Admitted {
				t.Fatal(r)
			}
			s := collabReceive(t, f.sessions)
			close(s.finish)
			collabEventually(t, func() bool { return roomStatus(t, f, "ready").Assignments[0].Outcome != nil })
			select {
			case <-f.h.AssignedOutcomes():
				t.Fatal("native answer finalized room")
			default:
			}
			roomComplete(t, f, "ready")
			if o := collabReceive(t, f.h.AssignedOutcomes()); o.Work.Status != WorkCompleted || !o.Work.Settled {
				t.Fatal(o)
			}
			close(f.input)
			collabDone(t, f.h.Done())
			if len(f.team.Ledger().Entries()) != 1 || f.h.Snapshot().Room.AcceptedWork != 1 {
				t.Fatal(f.h.Snapshot())
			}
			copied := f.h.Snapshot()
			copied.Room.Required[0].Operations[0] = "forged"
			if f.h.Snapshot().Room.Required[0].Operations[0] == "forged" {
				t.Fatal("snapshot alias")
			}
			runtime.KeepAlive(f.agents)
		})
	}
}

func TestRoomSealKeepsPeerStateRepairAndPolicy(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, bounded := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, "/", bounded), func(t *testing.T) {
				t.Parallel()

				var decisions chan CoordinatorDecision
				f := roomFixture(t, prebound, bounded, 1, func(o *CollaborationOptions) {
					decisions = make(chan CoordinatorDecision, 8)
					o.Coordinator.Decisions = decisions
				})
				f.input <- roomOne("sealed")
				if r := collabReceive(t, f.h.AssignedAdmissions()); !r.Admitted {
					t.Fatal(r)
				}
				if bounded {
					f.input <- roomOne("caller-owned")
				} else {
					close(f.input)
				}
				source := collabReceive(t, f.sessions)
				collabEventually(t, func() bool { return f.h.Snapshot().Closed })
				if _, err := assignedTool(t, source, "coordinate", map[string]any{"action": "state", "key": "metadata", "effects": map[string]any{"metadata": []any{map[string]any{"participant": "a", "values": map[string]any{"evidence": "present"}}}}}); err != nil {
					t.Fatal("sealed state proposal", err)
				}
				state := collabReceive(t, f.h.CoordinatorRequests())
				decisions <- coordinatorDecisionFor(state, "metadata", "update")
				if r := coordinatorResultFor(t, f.h, "metadata"); !r.Applied {
					t.Fatal(r)
				}
				if _, err := assignedTool(t, source, "peer", map[string]any{"action": "propose", "key": "draft", "content": "draft", "group": "reviewers"}); err != nil {
					t.Fatal("sealed initial peer proposal", err)
				}
				root := collabReceive(t, f.h.CoordinatorRequests())
				close(source.finish)
				collabEventually(t, func() bool { return roomStatus(t, f, "sealed").Assignments[0].Outcome != nil })
				d := coordinatorDecisionFor(root, "revise", "revise")
				d.Guidance = "add evidence"
				decisions <- d
				if r := coordinatorResultFor(t, f.h, "revise"); !r.Applied {
					t.Fatal(r)
				}
				repair := collabReceive(t, f.sessions)
				var delivery PeerDelivery
				if err := json.Unmarshal([]byte(repair.request.Prompt), &delivery); err != nil || delivery.Repair == nil {
					t.Fatal(delivery, err)
				}
				if _, err := assignedTool(t, repair, "coordinate", map[string]any{"action": "repair", "key": "fixed", "request": delivery.Repair.RequestID, "content": "repaired", "recipients": []string{"b"}}); err != nil {
					t.Fatal(err)
				}
				child := collabReceive(t, f.h.CoordinatorRequests())
				decisions <- coordinatorDecisionFor(child, "accept", "accept")
				if r := coordinatorResultFor(t, f.h, "accept"); !r.Applied {
					t.Fatal(r)
				}
				if f.team.Status().Running != 1 {
					t.Fatal("coordination held native slot", f.team.Status())
				}
				close(repair.finish)
				target := collabReceive(t, f.sessions)
				if target.request.Participant != "b" || target.request.WorkID != "sealed" || target.request.AgentID == source.request.AgentID {
					t.Fatal(target.request)
				}
				close(target.finish)
				peerRouteSnapshot(t, f.h, child.Proposal.ProposalID, true)
				if roomStatus(t, f, "sealed").Status != WorkPending {
					t.Fatal("discussion completed work")
				}
				roomComplete(t, f, "sealed")
				o := collabReceive(t, f.h.AssignedOutcomes())
				if !o.Work.Settled || o.Work.Status != WorkCompleted {
					t.Fatal(o)
				}
				collabDone(t, f.h.Done())
				if bounded && len(f.input) != 1 {
					t.Fatal("consumed caller-owned extra proposal")
				}
				if len(f.team.Ledger().Entries()) != 3 {
					t.Fatal("duplicate/missing charges", f.team.Ledger().Entries())
				}
			})
		}
	}
}

func TestRoomElapsedNilRejectedAndSealed(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"nil", "rejected", "sealed"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
			var input chan AssignedWork
			if mode != "nil" {
				input = make(chan AssignedWork, 4)
			}
			h := newCollaborationTest(t, CollaborationOptions{Room: &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}}, MaxAdmittedWork: 1, MaxElapsed: time.Hour}, Limits: &CollaborationLimits{Clock: clock}, AssignedWork: &AssignedWorkOptions{Work: input}, Coordinator: &CoordinatorOptions{}, Peers: &PeerOptions{}})
			original := h.Snapshot().Room.Deadline
			if mode != "nil" {
				input <- roomOne("rejected")
				if r := collabReceive(t, h.AssignedAdmissions()); r.Admitted {
					t.Fatal(r)
				}
			}
			if mode == "sealed" {
				close(input)
				collabDone(t, h.Done())
				return
			}
			if err := clock.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			collabDone(t, h.Done())
			s := h.Snapshot()
			if !errors.Is(s.Err, context.DeadlineExceeded) || s.Room.StopReason != "max_elapsed" || !s.Room.Deadline.Equal(original) || s.Room.AcceptedWork != 0 {
				t.Fatal(s)
			}
			clock.state.mu.Lock()
			timers := len(clock.state.timers)
			clock.state.mu.Unlock()
			if timers != 0 {
				t.Fatal("room timer leaked", timers)
			}
		})
	}
}

func TestRoomConfigurationAndCounterfeitCatalog(t *testing.T) {
	t.Parallel()

	base := CollaborationOptions{Room: &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}}}}
	for _, mutate := range []func(*CollaborationOptions){
		func(o *CollaborationOptions) { o.Work = make(chan Work) },
		func(o *CollaborationOptions) { o.Room = &CollaborationRoomOptions{} },
		func(o *CollaborationOptions) { r := *o.Room; r.MaxAdmittedWork = 1; o.Room = &r },
		func(o *CollaborationOptions) { r := *o.Room; r.MaxElapsed = time.Second; o.Room = &r },
		func(o *CollaborationOptions) { r := *o.Room; r.MaxElapsed = -1; o.Room = &r },
		func(o *CollaborationOptions) {
			r := *o.Room
			r.Required = []RoomParticipantRequirement{{Participant: "a"}, {Participant: "a"}}
			o.Room = &r
		},
		func(o *CollaborationOptions) {
			r := *o.Room
			r.Required = []RoomParticipantRequirement{{Participant: "a", Operations: []string{"fake"}}}
			o.Room = &r
		},
		func(o *CollaborationOptions) {
			r := *o.Room
			r.Groups = []PeerGroup{{Name: "g", Participants: []string{"missing"}}}
			o.Room = &r
		},
	} {
		o := base
		mutate(&o)
		if _, err := constructRoomTest(t, o); err == nil {
			t.Fatal("invalid room accepted")
		}
	}
	for _, change := range []struct {
		name   string
		mutate func(*CollaborationOperation)
	}{
		{"execute", func(op *CollaborationOperation) {
			op.Execute = func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }
		}},
		{"schema", func(op *CollaborationOperation) { op.InputSchema["additionalProperties"] = true }},
	} {
		t.Run(change.name, func(t *testing.T) {
			t.Parallel()
			f := roomFixture(t, false, false, 1, func(o *CollaborationOptions) { o.Coordinator.Decisions = make(chan CoordinatorDecision) })
			if !f.h.Snapshot().Room.Ready {
				t.Fatal("canonical catalog is not ready")
			}
			ops := RoomOperations()
			change.mutate(&ops[0])
			if !f.h.Snapshot().Room.Ready {
				t.Fatal("public operation mutation changed the canonical catalog")
			}
			if err := f.h.Detach("b"); err != nil {
				t.Fatal(err)
			}
			bridge, err := NewCollaborationBridge(ops...)
			if err != nil {
				t.Fatal(err)
			}
			team, err := New(Options{Backend: toolSessionBackend(f.sessions), Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: []Tool{bridge.Tool()}}}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				done := make(chan struct{})
				go func() { _ = team.Close(); close(done) }()
				collabDone(t, done)
			})
			a, err := team.Start(context.Background(), "same")
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.KeepAlive(a)
			if err := bridge.Bind(f.h, "b", a); err != nil {
				t.Fatal(err)
			}
			if err := f.h.Attach("b", a); err != nil {
				t.Fatal(err)
			}
			f.input <- roomOne("forged")
			if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted || !errors.Is(r.Err, ErrRoomNotReady) {
				t.Fatal(r)
			}
			if len(team.Ledger().Entries()) != 0 || len(f.team.Ledger().Entries()) != 0 {
				t.Fatal("counterfeit executed")
			}
		})
	}
}

func TestRoomMissingPolicyCoordinatorAndOwnership(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"policy", "coordinator", "closed", "bridge", "duplicate", "competing"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			var decisions chan CoordinatorDecision
			f := roomFixture(t, false, false, 1, func(o *CollaborationOptions) {
				decisions = make(chan CoordinatorDecision)
				o.Coordinator.Decisions = decisions
				if kind == "policy" {
					o.AssignedWork.StatusPolicy = nil
				}
				if kind == "coordinator" {
					o.Coordinator.Decisions = nil
				}
			})
			switch kind {
			case "closed":
				close(decisions)
				collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.coordinator.closed })
			case "bridge":
				wrong := mustBridge(t, RoomOperations()...)
				if err := f.h.Detach("b"); err != nil {
					t.Fatal(err)
				}
				if err := wrong.Bind(f.h, "b", f.agents[1]); !errors.Is(err, ErrCollaborationTools) {
					t.Fatal(err)
				}
			case "duplicate":
				if err := f.h.Attach("a", f.agents[0]); !errors.Is(err, ErrAgentLeased) {
					t.Fatal(err)
				}
				if err := f.h.Attach("other", f.agents[0]); !errors.Is(err, ErrAgentLeased) {
					t.Fatal(err)
				}
				return
			case "competing":
				other := newCollaborationTest(t, CollaborationOptions{Room: &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}}}})
				if err := other.Attach("a", f.agents[0]); !errors.Is(err, ErrAgentLeased) {
					t.Fatal(err)
				}
				return
			}
			f.input <- roomOne("unready")
			r := collabReceive(t, f.h.AssignedAdmissions())
			if r.Admitted || r.Err == nil || len(f.team.Ledger().Entries()) != 0 || f.team.Status().Queued != 0 || f.h.Snapshot().Room.AcceptedWork != 0 || len(f.h.Snapshot().AssignedWork) != 0 {
				t.Fatal(r, f.h.Snapshot())
			}
		})
	}
}

func TestRoomOriginalDeadlineAfterCountAndDelayedTimer(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
			f := roomFixture(t, prebound, true, 1, func(o *CollaborationOptions) {
				o.Room.MaxElapsed = time.Hour
				o.Limits = &CollaborationLimits{Clock: clock}
				o.Coordinator.Decisions = make(chan CoordinatorDecision)
			})
			original := f.h.Snapshot().Room.Deadline
			f.input <- roomOne("pending-policy")
			if r := collabReceive(t, f.h.AssignedAdmissions()); !r.Admitted {
				t.Fatal(r)
			}
			s := collabReceive(t, f.sessions)
			close(s.finish)
			collabEventually(t, func() bool { return roomStatus(t, f, "pending-policy").Assignments[0].Outcome != nil })
			f.input <- roomOne("unconsumed")
			if f.h.Snapshot().Room.StopReason != "max_admitted_work" {
				t.Fatal(f.h.Snapshot().Room)
			}
			if err := clock.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			o := collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			if o.Work.Status != WorkCancelled || !errors.Is(f.h.Err(), context.DeadlineExceeded) || f.h.Snapshot().Room.StopReason != "max_elapsed" || !f.h.Snapshot().Room.Deadline.Equal(original) || len(f.input) != 1 {
				t.Fatal(o, f.h.Snapshot())
			}
		})
	}
	// Advance wins even if timer notification/lifecycle processing is delayed.
	clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
	f := roomFixture(t, false, true, 1, func(o *CollaborationOptions) {
		o.Limits = &CollaborationLimits{Clock: clock}
		o.Coordinator.Decisions = make(chan CoordinatorDecision)
	})
	f.h.mu.Lock()
	signals, err := clock.advance(8 * time.Second)
	if err != nil {
		f.h.mu.Unlock()
		t.Fatal(err)
	}
	// The final common predicate reads current SDK time, not a timer delivery.
	release, missing := f.h.roomReadinessLocked(nil)
	release()
	f.h.mu.Unlock()
	if len(missing) == 0 {
		t.Fatal("room authorized after deadline before notification")
	}
	deliverManualCollaborationClockSignals(signals)
	collabDone(t, f.h.Done())
	if len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("expired room ran native work")
	}
}

func TestRoomNoReaderOverflowRecovery(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"admissions", "outcomes"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			f := roomFixture(t, false, false, 2, func(o *CollaborationOptions) {
				o.Coordinator.Decisions = make(chan CoordinatorDecision)
				o.AdmissionCapacity = 1
				o.OutcomeCapacity = 1
			})
			f.input <- roomOne("one")
			if kind == "admissions" {
				collabEventually(t, func() bool { return len(f.h.Snapshot().AssignedWork) == 1 })
				f.input <- roomOne("two")
				collabDone(t, f.h.Done())
			} else {
				if r := collabReceive(t, f.h.AssignedAdmissions()); !r.Admitted {
					t.Fatal(r)
				}
				one := collabReceive(t, f.sessions)
				close(one.finish)
				collabEventually(t, func() bool { return roomStatus(t, f, "one").Assignments[0].Outcome != nil })
				roomComplete(t, f, "one")
				collabEventually(t, func() bool { return roomStatus(t, f, "one").Settled })
				f.input <- roomOne("two")
				if r := collabReceive(t, f.h.AssignedAdmissions()); !r.Admitted {
					t.Fatal(r)
				}
				two := collabReceive(t, f.sessions)
				close(two.finish)
				collabEventually(t, func() bool { return roomStatus(t, f, "two").Assignments[0].Outcome != nil })
				roomComplete(t, f, "two")
				collabDone(t, f.h.Done())
			}
			s := f.h.Snapshot()
			if !errors.Is(s.Err, ErrCollaborationOverflow) || len(s.AssignedWork) != 2 {
				t.Fatal(s)
			}
			for _, w := range s.AssignedWork {
				if !w.Settled {
					t.Fatal("lost recoverable terminal", w)
				}
			}
			if err := collabClose(t, f.h); !errors.Is(err, ErrCollaborationOverflow) {
				t.Fatal(err)
			}
		})
	}
}

func TestRoomCommonDependenciesThroughCore(t *testing.T) {
	t.Parallel()

	f := roomFixture(t, false, false, 2, func(o *CollaborationOptions) {
		o.Coordinator.Decisions = make(chan CoordinatorDecision)
		o.WorkOwnership = &WorkOwnershipOptions{}
	})
	first := roomOne("first")
	second := roomOne("second")
	second.Dependencies = []WorkDependency{{Prerequisite: "first", Condition: WorkDependencyCompleted}}
	f.input <- first
	f.input <- second
	for i := 0; i < 2; i++ {
		if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
			t.Fatal(a)
		}
	}
	source := collabReceive(t, f.sessions)
	if source.request.WorkID != "first" {
		t.Fatal(source.request)
	}
	select {
	case s := <-f.sessions:
		t.Fatal("dependency ran early", s.request)
	default:
	}
	close(source.finish)
	collabEventually(t, func() bool { return roomStatus(t, f, "first").Assignments[0].Outcome != nil })
	roomComplete(t, f, "first")
	collabReceive(t, f.h.AssignedOutcomes())
	next := collabReceive(t, f.sessions)
	if next.request.WorkID != "second" {
		t.Fatal(next.request)
	}
	close(next.finish)
	collabEventually(t, func() bool { return roomStatus(t, f, "second").Assignments[0].Outcome != nil })
	roomComplete(t, f, "second")
	collabReceive(t, f.h.AssignedOutcomes())
	close(f.input)
	collabDone(t, f.h.Done())
	if s := f.h.Snapshot(); s.WorkOwnership == nil || len(s.WorkOwnership.Dependencies) != 1 || s.Room.AcceptedWork != 2 {
		t.Fatal(s)
	}
}

func TestRoomAdmissionRequiredExternalCloseBoundary(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := roomFixture(t, prebound, false, 1, func(o *CollaborationOptions) { o.Coordinator.Decisions = make(chan CoordinatorDecision) })
			// Hold the selected controller while the actual unselected required Agent
			// closes. W1's selected-assignment check alone would admit this proposal.
			selected := f.agents[0].c
			selected.mu.Lock()
			locked := true
			t.Cleanup(func() {
				if locked {
					selected.mu.Unlock()
				}
			})
			f.input <- roomOne("required-close")
			closed := make(chan struct{})
			go func() { _ = f.agents[1].Close(); close(closed) }()
			collabDone(t, closed)
			selected.mu.Unlock()
			locked = false
			a := collabReceive(t, f.h.AssignedAdmissions())
			if a.Admitted || a.Err == nil {
				t.Fatal("admitted after required external close", a)
			}
			if f.h.Snapshot().Room.AcceptedWork != 0 || len(f.team.Ledger().Entries()) != 0 || len(f.h.Snapshot().AssignedWork) != 0 {
				t.Fatal("failed readiness retained native/graph effects", f.h.Snapshot())
			}
		})
	}
}

func TestRoomSupervisorRegistrationReadiness(t *testing.T) {
	t.Parallel()

	f := roomFixture(t, false, false, 1, nil)
	if f.h.Snapshot().Room.Ready {
		t.Fatal("nil C3 input approved without adapter")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	team, err := New(Options{Backend: toolSessionBackend(f.sessions), Agents: map[string]AgentConfig{"coord": {Provider: Codex, OutputSchema: CoordinatorOutputSchema()}}})
	if err != nil {
		t.Fatal(err)
	}
	var a *Agent
	t.Cleanup(func() {
		cancel()
		finished := make(chan struct{})
		go func() { _ = f.h.Stop(); _ = f.h.Close(); _ = team.Close(); close(finished) }()
		collabDone(t, finished)
		runtime.KeepAlive(a)
	})
	a, err = team.Start(ctx, "coord")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(a)
	if err = f.h.AttachSupervisor("coord", a, SupervisorOptions{}); err != nil {
		t.Fatal(err)
	}
	if !f.h.Snapshot().Room.Ready {
		t.Fatal("registered actual C4 role unready", f.h.Snapshot().Room)
	}
	if err = f.h.DetachSupervisor(); err != nil {
		t.Fatal(err)
	}
	f.input <- roomOne("detached-coordinator")
	if a := collabReceive(t, f.h.AssignedAdmissions()); a.Admitted || !errors.Is(a.Err, ErrRoomNotReady) {
		t.Fatal(a)
	}
	if len(team.Ledger().Entries()) != 0 || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("unready adapter executed")
	}
}

func TestRoomCalendarBoundAndNoProfileMutation(t *testing.T) {
	t.Parallel()

	clock, _ := NewManualCollaborationClock(time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC))
	_, err := constructRoomTest(t, CollaborationOptions{Room: &CollaborationRoomOptions{Required: []RoomParticipantRequirement{{Participant: "a"}}, MaxAdmittedWork: 1, MaxElapsed: 2 * time.Second}, Limits: &CollaborationLimits{Clock: clock}})
	if !errors.Is(err, ErrRoomConfiguration) {
		t.Fatal("overflowed room deadline", err)
	}
	required := []RoomParticipantRequirement{{Participant: "a"}}
	h := newCollaborationTest(t, CollaborationOptions{Room: &CollaborationRoomOptions{Required: required}})
	required[0].Participant = "forged"
	if h.Snapshot().Room.Required[0].Participant != "a" {
		t.Fatal("caller mutation changed admission profile")
	}
}

func TestRoomPersistentSuccessiveFiniteHistory(t *testing.T) {
	t.Parallel()

	f := roomFixture(t, false, false, 1, func(o *CollaborationOptions) { o.MaxWork = 2; o.Coordinator.Decisions = make(chan CoordinatorDecision) })
	for _, id := range []string{"first", "second"} {
		f.input <- roomOne(id)
		if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
			t.Fatal(a)
		}
		source := collabReceive(t, f.sessions)
		finishPeerSession(source)
		collabEventually(t, func() bool { return roomStatus(t, f, id).Assignments[0].Outcome != nil })
		roomComplete(t, f, id)
		if o := collabReceive(t, f.h.AssignedOutcomes()); o.Work.WorkID != id || !o.Work.Settled {
			t.Fatal(o)
		}
		if s := f.h.Snapshot(); s.Done || s.Closed {
			t.Fatal("persistent state recreated or ended", s)
		}
	}
	f.input <- roomOne("history-full")
	if a := collabReceive(t, f.h.AssignedAdmissions()); a.Admitted || !errors.Is(a.Err, ErrWorkLimit) {
		t.Fatal(a)
	}
	if s := f.h.Snapshot(); s.Room.AcceptedWork != 2 || len(s.AssignedWork) != 2 || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal("history limit lost state", s)
	}
	close(f.input)
	collabDone(t, f.h.Done())
}

func TestRoomNoReaderCoordinatorBounds(t *testing.T) {
	t.Parallel()

	for _, bounded := range []bool{false, true} {
		t.Run(fmt.Sprint(bounded), func(t *testing.T) {
			t.Parallel()

			f := roomFixture(t, false, bounded, 1, func(o *CollaborationOptions) {
				o.Coordinator.Decisions = make(chan CoordinatorDecision)
				o.Coordinator.RequestCapacity = 1
			})
			f.input <- roomOne("full-coordinator")
			if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
				t.Fatal(a)
			}
			source := collabReceive(t, f.sessions)
			for _, key := range []string{"first", "overflow"} {
				_, _ = assignedTool(t, source, "peer", map[string]any{"action": "propose", "key": key, "content": "bounded", "recipients": []string{"b"}})
			}
			collabDone(t, f.h.Done())
			s := f.h.Snapshot()
			if !errors.Is(s.Err, ErrCollaborationOverflow) || len(s.AssignedWork) != 1 || !s.AssignedWork[0].Settled || len(f.team.Ledger().Entries()) != 1 {
				t.Fatal(s)
			}
		})
	}
}

func TestRoomOriginalDeadlineWaitsForActualPolicyReturn(t *testing.T) {
	t.Parallel()

	clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	f := roomFixture(t, false, true, 1, func(o *CollaborationOptions) {
		o.Room.MaxElapsed = 2 * time.Second
		o.Limits = &CollaborationLimits{Clock: clock}
		o.Coordinator.Decisions = make(chan CoordinatorDecision)
		o.AssignedWork.StatusPolicy = func(ctx context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
			close(entered)
			<-release
			return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, ctx.Err()
		}
	})
	t.Cleanup(func() { f.cancel(); unblock() })
	f.input <- roomOne("held-policy")
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	source := collabReceive(t, f.sessions)
	finishPeerSession(source)
	collabEventually(t, func() bool { return roomStatus(t, f, "held-policy").Assignments[0].Outcome != nil })
	original := f.h.Snapshot().Room.Deadline
	roomComplete(t, f, "held-policy")
	collabDone(t, entered)
	if err := clock.Advance(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	collabEventually(t, func() bool { return roomStatus(t, f, "held-policy").Status == WorkCancelled })
	if roomStatus(t, f, "held-policy").Settled {
		t.Fatal("policy cancellation invented physical return")
	}
	select {
	case <-f.h.Done():
		t.Fatal("Done preceded actual policy return")
	default:
	}
	unblock()
	if o := collabReceive(t, f.h.AssignedOutcomes()); !o.Work.Settled || o.Work.Status != WorkCancelled {
		t.Fatal(o)
	}
	collabDone(t, f.h.Done())
	s := f.h.Snapshot()
	if !errors.Is(s.Err, context.DeadlineExceeded) || s.Room.StopReason != "max_elapsed" || !s.Room.Deadline.Equal(original) || len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(s)
	}
	clock.state.mu.Lock()
	timers := len(clock.state.timers)
	clock.state.mu.Unlock()
	if timers != 0 {
		t.Fatal("settled run retained timer", timers)
	}
}
