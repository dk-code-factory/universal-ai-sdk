package agents

import (
	"context"
	"fmt"
	"testing"
)

func TestRoomConcurrentPeerGroupsAndExactWork(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, bounded := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, "/", bounded), func(t *testing.T) {
				t.Parallel()

				decisions := make(chan CoordinatorDecision, 8)
				f := roomFixture(t, prebound, bounded, 2, func(o *CollaborationOptions) {
					o.Coordinator.Decisions = decisions
					o.Participants.GroupVisibility = map[string]ParticipantVisibility{"reviewers": {Coordinator: true, Participants: true}}
					o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryOverlap, MaxActive: 2}
					if bounded {
						o.Room.MaxAdmittedWork = 2
					}
				})
				f.input <- roomOne("one")
				f.input <- AssignedWork{ID: "two", Goal: "other work", Assignments: []WorkAssignment{{Participant: "b", Responsibility: "review"}}}
				for i := 0; i < 2; i++ {
					if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
						t.Fatal(a)
					}
				}
				if !bounded {
					close(f.input)
				}
				a, b := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
				if a.request.WorkID == b.request.WorkID || a.request.AgentID == b.request.AgentID || f.team.Status().Running != 2 {
					t.Fatal("independent work did not overlap", a.request, b.request, f.team.Status())
				}
				errs := make(chan error, 2)
				for _, source := range []collaborationToolSession{a, b} {
					go func(s collaborationToolSession) {
						input := map[string]any{"action": "propose", "key": "peer-" + s.request.WorkID, "content": "review exact work"}
						if s.request.Participant == "a" {
							input["group"] = "reviewers"
						} else {
							input["recipients"] = []string{"a"}
						}
						_, err := assignedTool(t, s, "peer", input)
						errs <- err
					}(source)
				}
				for i := 0; i < 2; i++ {
					if err := collabReceive(t, errs); err != nil {
						t.Fatal(err)
					}
				}
				first, second := collabReceive(t, f.h.CoordinatorRequests()), collabReceive(t, f.h.CoordinatorRequests())
				finishPeerSession(a)
				finishPeerSession(b)
				for _, r := range []CoordinatorRequest{second, first} {
					d := coordinatorDecisionFor(r, "accept-"+r.Proposal.WorkID, "accept")
					d.Revision = f.h.Snapshot().Coordinator.Revision
					decisions <- d
					if v := coordinatorResultFor(t, f.h, d.ID); !v.Applied {
						t.Fatal(v)
					}
				}
				seen := map[string]bool{}
				for i := 0; i < 2; i++ {
					s := collabReceive(t, f.sessions)
					expected := "b"
					if s.request.WorkID == "two" {
						expected = "a"
					}
					if s.request.Participant != expected || seen[s.request.WorkID] {
						t.Fatal("route crossed work identity", s.request)
					}
					seen[s.request.WorkID] = true
					finishPeerSession(s)
				}
				for _, id := range []string{"one", "two"} {
					collabEventually(t, func() bool { return roomStatus(t, f, id).Assignments[0].Outcome != nil })
					if roomStatus(t, f, id).Status != WorkPending {
						t.Fatal("peer authority became host status")
					}
					roomComplete(t, f, id)
					if o := collabReceive(t, f.h.AssignedOutcomes()); !o.Work.Settled || o.Work.WorkID != id {
						t.Fatal(o)
					}
				}
				collabDone(t, f.h.Done())
				if len(f.team.Ledger().Entries()) != 4 || len(seen) != 2 {
					t.Fatal("route accounting", f.team.Ledger().Entries())
				}
			})
		}
	}
}

func TestRoomDelayedDecisionUsesCurrentCommonRevisions(t *testing.T) {
	t.Parallel()

	for _, change := range []string{"group", "grant", "policy", "membership"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()

			decisions := make(chan CoordinatorDecision, 8)
			f := roomFixture(t, false, false, 2, func(o *CollaborationOptions) { o.Coordinator.Decisions = decisions })
			f.input <- roomOne("stale")
			if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
				t.Fatal(a)
			}
			source := collabReceive(t, f.sessions)
			if _, err := assignedTool(t, source, "peer", map[string]any{"action": "propose", "key": "old", "content": "old authority", "group": "reviewers"}); err != nil {
				t.Fatal(err)
			}
			request := collabReceive(t, f.h.CoordinatorRequests())
			var err error
			switch change {
			case "group":
				err = f.h.SetPeerGroup("reviewers", "a")
			case "grant":
				err = f.h.SetToolGrants("b", "work")
			case "policy":
				err = f.h.SetParticipantPolicy(ParticipantOptions{})
			case "membership":
				closed := make(chan error, 1)
				go func() { closed <- f.agents[1].Close() }()
				err = collabReceive(t, closed)
			}
			if err != nil {
				t.Fatal(err)
			}
			d := coordinatorDecisionFor(request, "stale-decision", "accept")
			decisions <- d
			if r := coordinatorResultFor(t, f.h, d.ID); r.Applied || r.Err == nil {
				t.Fatal("old authority applied", r)
			}
			finishPeerSession(source)
			collabEventually(t, func() bool { return roomStatus(t, f, "stale").Assignments[0].Outcome != nil })
			if len(f.team.Ledger().Entries()) != 1 || f.team.Status().Running != 0 {
				t.Fatal("stale decision executed native work", f.team.Ledger().Entries())
			}
			f.control <- CollaborationControl{CancelWorkID: "stale"}
			if o := collabReceive(t, f.h.AssignedOutcomes()); !o.Work.Settled {
				t.Fatal(o)
			}
		})
	}
}

func TestRoomHostPolicyRejectsThenApprovesCompletion(t *testing.T) {
	t.Parallel()

	f := roomFixture(t, false, true, 1, func(o *CollaborationOptions) {
		o.Coordinator.Decisions = make(chan CoordinatorDecision)
		o.AssignedWork.StatusPolicy = func(_ context.Context, r WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
			d := WorkStatusDecision{Revision: s.Revision}
			if r.Proposal.Key == "host-policy" {
				d.Status = WorkCompleted
			}
			return d, nil
		}
	})
	f.input <- roomOne("policy")
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	source := collabReceive(t, f.sessions)
	view := assignedView(t, source)
	if _, err := assignedTool(t, source, "work", map[string]any{"action": "completion", "assignmentId": view.AssignmentID, "epoch": view.Epoch, "revision": view.Revision, "key": "model-proposal", "content": "done"}); err != nil {
		t.Fatal(err)
	}
	collabEventually(t, func() bool { return len(roomStatus(t, f, "policy").Reports) > 0 })
	finishPeerSession(source)
	collabEventually(t, func() bool { return roomStatus(t, f, "policy").Assignments[0].Outcome != nil })
	if roomStatus(t, f, "policy").Status != WorkPending {
		t.Fatal("model completion bypassed host policy")
	}
	s := roomStatus(t, f, "policy")
	f.proposals <- WorkStatusProposal{WorkID: "policy", Revision: s.Revision, Key: "host-policy", Kind: "completion", Content: "verified"}
	if o := collabReceive(t, f.h.AssignedOutcomes()); o.Work.Status != WorkCompleted || !o.Work.Settled {
		t.Fatal(o)
	}
	collabDone(t, f.h.Done())
}
