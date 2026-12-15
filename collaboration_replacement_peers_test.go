package agents

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestReplacementPeerUnclaimedInvalidationAndClaimedRetention(t *testing.T) {
	t.Parallel()

	for _, claimFirst := range []bool{false, true} {
		t.Run(fmt.Sprint(claimFirst), func(t *testing.T) {
			t.Parallel()

			f := newAssignedFixture(t, false, 3, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Peers = &PeerOptions{}
				o.Coordinator = &CoordinatorOptions{}
			})
			candidate := replacementCandidate(t, f, "b", false)
			if e := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); e != nil {
				t.Fatal(e)
			}
			ss := f.start(t, "peer-epoch", false)
			proposed := peerPropose(t, ss["a"], "old-recipient", "b")
			q := collabReceive(t, f.h.CoordinatorRequests())
			f.h.coordinatorDecision(coordinatorDecisionFor(q, "approved", "accept"))
			if r := collabReceive(t, f.h.CoordinatorResults()); !r.Applied {
				t.Fatal(r)
			}
			collabEventually(t, func() bool {
				snapshot := f.h.Snapshot()
				return len(snapshot.Peers.Routes[0].Deliveries) == 1 && snapshot.Peers.Routes[0].Deliveries[0].State == "waiting"
			})
			var oldDelivery PeerDelivery
			if claimFirst {
				out, err := peerCall(t, ss["b"], map[string]any{"action": "receive"})
				if err != nil || len(out.Deliveries) != 1 {
					t.Fatal(out, err)
				}
				oldDelivery = out.Deliveries[0]
			}
			w := findOwnershipWork(t, f.h, "peer-epoch")
			b := w.Assignments[1]
			request, e := f.h.ReplacementView("b")
			if e != nil {
				t.Fatal(e)
			}
			request.ID = "recipient"
			request.Profile = "candidate"
			request.Reason = "replace actual recipient"
			record, e := f.h.RequestReplacement(context.Background(), request)
			if e != nil {
				t.Fatal(e)
			}
			replacementApprove(t, f.h, record)
			result := replacementAwait(t, f.h, "recipient", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !result.Applied {
				t.Fatal(result)
			}
			snapshot := f.h.Snapshot()
			d := snapshot.Peers.Routes[0].Deliveries[0]
			if d.AssignmentID != b.AssignmentID || d.Epoch != 1 || d.Participant != "b" || d.AgentID != ss["b"].request.AgentID {
				t.Fatal(d)
			}
			if claimFirst {
				if d.State != "delivered" || d.TaskID != oldDelivery.TaskID || d.Content != oldDelivery.Content {
					t.Fatal(d, oldDelivery)
				}
			} else if d.State != "invalidated" || d.TaskID != "" {
				t.Fatal(d)
			}
			if _, err := peerCall(t, ss["b"], map[string]any{"action": "receive"}); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal(err)
			}
			if err := f.h.Detach("b"); !errors.Is(err, ErrAgentBusy) {
				t.Fatal(err)
			}
			finishPeerSession(ss["b"])
			f.control <- CollaborationControl{CancelWorkID: w.WorkID}
			out := collabReceive(t, f.h.AssignedOutcomes())
			if !out.Work.Settled || len(out.Work.History) != 1 {
				t.Fatal(out)
			}
			if len(f.team.Ledger().Entries()) != 2 {
				t.Fatal(f.team.Ledger().Entries())
			}
			assertNoOwnershipSession(t, f)
			_ = proposed
		})
	}
}
