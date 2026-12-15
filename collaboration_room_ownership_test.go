package agents

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestRoomCoreClaimsFencesAndExplicitContinuation(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := roomFixture(t, prebound, true, 2, func(o *CollaborationOptions) {
				o.Coordinator.Decisions = make(chan CoordinatorDecision)
				ownershipOptions(o)
			})
			input := roomOne("claimable")
			input.Assignments = []WorkAssignment{{Claimable: true, Candidates: []string{"a", "b"}, Responsibility: "claim exactly once"}}
			f.input <- input
			if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
				t.Fatal(a)
			}
			original := roomStatus(t, f, input.ID)
			revision := f.h.Snapshot().WorkOwnership.Revision
			results := make(chan WorkTransactionResult, 2)
			for _, alias := range []string{"a", "b"} {
				go func(alias string) {
					r, _ := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "claim-" + alias, Revision: revision, Ownership: []WorkOwnershipChange{ownershipChange(original, "claim", alias)}})
					results <- r
				}(alias)
			}
			wins := 0
			var winner WorkTransactionResult
			for i := 0; i < 2; i++ {
				r := collabReceive(t, results)
				if r.Applied {
					wins++
					winner = r
				} else if !errors.Is(r.Err, ErrWorkOwnership) {
					t.Fatal(r)
				}
			}
			if wins != 1 {
				t.Fatal("claim CAS owners", wins)
			}
			old := collabReceive(t, f.sessions)
			current := roomStatus(t, f, input.ID)
			if current.Assignments[0].Epoch != 2 || current.Assignments[0].Participant != old.request.Participant {
				t.Fatal(current)
			}
			nextAlias := "a"
			if old.request.Participant == "a" {
				nextAlias = "b"
			}
			applyOwnership(t, f.h, "move", ownershipChange(current, "reassign", nextAlias))
			if fences := f.h.Snapshot().WorkOwnership.Fences; len(fences) != 1 || fences[0].PhysicalSettled {
				t.Fatal("retirement invented physical completion", fences)
			}
			finishPeerSession(old)
			collabEventually(t, func() bool {
				s := f.h.Snapshot().WorkOwnership
				return len(s.Fences) == 1 && s.Fences[0].PhysicalSettled
			})
			state := f.h.Snapshot()
			fence := state.WorkOwnership.Fences[0]
			current = roomStatus(t, f, input.ID)
			if fence.Reconciled || len(fence.TaskIDs) != 1 || fence.TaskIDs[0] != old.request.TaskID {
				t.Fatal("fence lost real task", fence)
			}
			select {
			case s := <-f.sessions:
				t.Fatal("implicit replay", s.request)
			default:
			}
			tx := WorkTransaction{ID: "too-early", Revision: state.WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(current, "continue", nextAlias)}}
			if _, err := f.h.ApplyWorkTransaction(context.Background(), tx); !errors.Is(err, ErrWorkUnresolved) {
				t.Fatal("unresolved effect bypassed", err)
			}
			tx = WorkTransaction{ID: "reconcile", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: input.ID, FenceID: fence.ID, Revision: current.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host reconciled original external effect"}}}
			if r, err := f.h.ApplyWorkTransaction(context.Background(), tx); err != nil || !r.Applied {
				t.Fatal(r, err)
			}
			current = roomStatus(t, f, input.ID)
			applyOwnership(t, f.h, "continue", ownershipChange(current, "continue", nextAlias))
			next := collabReceive(t, f.sessions)
			if next.request.Participant != nextAlias || next.request.TaskID == old.request.TaskID || next.request.AgentID == old.request.AgentID {
				t.Fatal(next.request)
			}
			finishPeerSession(next)
			collabEventually(t, func() bool { return roomStatus(t, f, input.ID).Assignments[0].Outcome != nil })
			if duplicate, err := f.h.ApplyWorkTransaction(context.Background(), winner.Transaction); err != nil || !duplicate.Applied || duplicate.ID != winner.ID {
				t.Fatal("retained claim retry", duplicate, err)
			}
			roomComplete(t, f, input.ID)
			outcome := collabReceive(t, f.h.AssignedOutcomes())
			if !outcome.Work.Settled || outcome.Work.Status != WorkCompleted {
				t.Fatal(outcome)
			}
			collabDone(t, f.h.Done())
			if len(f.team.Ledger().Entries()) != 2 || f.h.Snapshot().Room.AcceptedWork != 1 {
				t.Fatal("room copied ownership accounting", f.team.Ledger().Entries())
			}
			retained := false
			for _, h := range outcome.Work.History {
				if h.TaskID == old.request.TaskID && h.AgentID == old.request.AgentID && h.Epoch == 2 {
					retained = true
				}
			}
			if !retained {
				t.Fatal("old instance attribution lost", outcome.Work.History)
			}
		})
	}
}
