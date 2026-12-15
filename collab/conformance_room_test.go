package collab_test

import (
	"context"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/collab"
	"sync"
	"testing"
)

func conformanceRoomFactory(bounded, prebound bool) conformanceFactory {
	name := "room/persistent/"
	if bounded {
		name = "room/bounded/"
	}
	if prebound {
		name += "prebound"
	} else {
		name += "generic"
	}
	return conformanceFactory{Name: name, Bounded: bounded, Prebound: prebound, Operations: agents.RoomOperations, SeedSettings: func(s *conformanceSettings) {
		s.Groups = []agents.PeerGroup{{Name: "reviewers", Participants: []string{"b"}}}
	}, Work: func(id, focus string) agents.AssignedWork { return conformanceWork(id, focus) }, New: func(ctx context.Context, s conformanceSettings) (conformancePattern, conformanceInput, error) {
		work := make(chan collab.Work, 32)
		if s.NilWork {
			work = nil
		}
		control := make(chan collab.Control, 32)
		var once sync.Once
		o := collab.RoomOptions{Work: work, Control: control, Groups: s.Groups, Collaboration: s.Common}
		for _, alias := range s.Members {
			o.Required = append(o.Required, collab.ParticipantRequirement{Participant: alias})
		}
		var r *collab.Room
		var err error
		if bounded {
			r, err = collab.RunRoom(ctx, collab.RunRoomOptions{RoomOptions: o, MaxAdmittedWork: s.MaxAdmittedWork, MaxElapsed: s.MaxElapsed})
		} else {
			r, err = collab.NewRoom(ctx, o)
		}
		input := conformanceInput{Send: func(ctx context.Context, w agents.AssignedWork) error {
			select {
			case work <- w:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, Seal: func() { once.Do(func() { close(work) }) }, Buffered: func() int { return len(work) }, Control: control}
		if r == nil {
			return nil, input, err
		}
		// Preserve a real partial handle even when construction reports an error.
		return r, input, err
	}}
}

// This Room-only scenario supplements the common runner. Both actual instances
// propose while simultaneously running; host decisions route work, not speakers.
func TestPatternConformanceRoomGroups(t *testing.T) {
	t.Parallel()

	for _, bounded := range []bool{false, true} {
		for _, prebound := range []bool{false, true} {
			factory := conformanceRoomFactory(bounded, prebound)
			t.Run(factory.Name, func(t *testing.T) {
				t.Parallel()

				f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
					s.Common.Participants = &agents.ParticipantOptions{GroupVisibility: map[string]agents.ParticipantVisibility{"reviewers": {Coordinator: true, Participants: true}}}
				})
				conformanceAdmit(t, f, conformanceWork("group-one", "a"))
				conformanceAdmit(t, f, conformanceWork("direct-two", "b"))
				a, b := conformanceReceive(t, f.ctx, f.turns), conformanceReceive(t, f.ctx, f.turns)
				if a.call.AgentID == b.call.AgentID || f.teams[0].Status().Running != 2 {
					t.Fatal("independent Room participants did not run concurrently")
				}
				replies := make([]chan conformanceReply, 2)
				for i, source := range []conformanceTurn{a, b} {
					input := map[string]any{"action": "propose", "key": "proposal-" + source.call.WorkID, "content": "review exact work"}
					if source.call.Participant == "a" {
						input["group"] = "reviewers"
					} else {
						input["recipients"] = []string{"a"}
					}
					replies[i] = make(chan conformanceReply, 1)
					source.commands <- conformanceCommand{operation: "peer", input: input, reply: replies[i]}
				}
				for _, reply := range replies {
					r := conformanceReceive(t, f.ctx, reply)
					if r.err != nil || r.value.(agents.PeerToolResult).Receipt == nil {
						t.Fatal("proposal did not return immediate receipt", r)
					}
				}
				first, second := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests()), conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
				conformanceNative(t, f, a)
				conformanceNative(t, f, b)
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					return conformanceFind(s, "group-one").Assignments[0].Outcome != nil && conformanceFind(s, "direct-two").Assignments[0].Outcome != nil
				})
				for i, request := range []agents.CoordinatorRequest{second, first} {
					d := conformanceDecision(request, fmt.Sprint("reverse-decision-", i), "accept")
					d.Revision = f.pattern.Snapshot().Coordinator.Revision
					f.decisions <- d
					if r := conformanceDecisionResult(t, f, d.ID); !r.Applied {
						t.Fatal(r)
					}
				}
				seen := map[string]bool{}
				for i := 0; i < 2; i++ {
					turn := conformanceReceive(t, f.ctx, f.turns)
					expected := "a"
					if turn.call.WorkID == "group-one" {
						expected = "b"
					}
					if seen[turn.call.WorkID] || turn.call.Participant != expected {
						t.Fatal("group routing crossed actual work", turn.call)
					}
					seen[turn.call.WorkID] = true
					conformanceNative(t, f, turn)
				}
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					if len(s.Peers.Routes) != 2 {
						return false
					}
					for _, r := range s.Peers.Routes {
						if r.State != "completed" {
							return false
						}
					}
					return true
				})
				for _, route := range f.pattern.Snapshot().Peers.Routes {
					if len(route.Deliveries) != 1 || route.Proposal.TaskID == "" || route.Deliveries[0].WorkID != route.Proposal.WorkID || route.Deliveries[0].SenderAgentID != route.Proposal.AgentID || route.Deliveries[0].SenderTaskID != route.Proposal.TaskID {
						t.Fatal("incomplete route audit", route)
					}
				}
				for _, id := range []string{"group-one", "direct-two"} {
					if conformanceState(t, f, id).Status != agents.WorkPending {
						t.Fatal("peer discussion finalized aggregate")
					}
					conformanceAccept(t, f, id)
					conformanceTerminal(t, f, id, agents.WorkCompleted)
				}
				f.input.Seal()
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceLedger(t, f, 4)
			})
		}
	}
}
