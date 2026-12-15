package agents

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

// Clean input closure rejects new legacy protocols but does not revoke a live
// coordinator repair lineage that was admitted before that closure.
func TestRoomLegacyRepairAfterInputSeal(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := newCoordinatorFixture(t, prebound, nil)
			source := f.start(t, "legacy-drain", "a")
			peerPropose(t, source, "draft", "b")
			root := collabReceive(t, f.h.CoordinatorRequests())
			finishPeerSession(source)
			original := collabReceive(t, f.h.Outcomes())
			revise := coordinatorDecisionFor(root, "revise", "revise")
			revise.Guidance = "supply evidence"
			f.decisions <- revise
			if r := coordinatorResultFor(t, f.h, revise.ID); !r.Applied {
				t.Fatal(r)
			}
			repair := collabReceive(t, f.sessions)
			var delivery PeerDelivery
			if err := json.Unmarshal([]byte(repair.request.Prompt), &delivery); err != nil || delivery.Repair == nil || delivery.Repair.RequestID != root.ID {
				t.Fatal(delivery, err)
			}
			close(f.work)
			collabEventually(t, func() bool { return f.h.Snapshot().Closed })
			f.h.mu.Lock()
			parent := f.h.coordinator.byID[root.ID]
			live := f.h.room == nil && !f.h.stopping && !f.h.finished && !f.h.coordinator.closed && parent.row.State == "repair" && !parent.route.terminal && parent.route.context.Err() == nil
			f.h.mu.Unlock()
			if !live || repair.ctx.Err() != nil {
				t.Fatal("input seal revoked live repair parent")
			}
			if _, err := peerCall(t, repair, map[string]any{"action": "propose", "key": "new-initial", "content": "unapproved", "recipients": []string{"b"}}); !errors.Is(err, ErrCoordinatorClosed) {
				t.Fatal("sealed legacy initial proposal accepted", err)
			}
			effects := CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"state": "unapproved"}}}}
			if _, err := coordinateCall(t, repair, map[string]any{"action": "state", "key": "new-state", "effects": effects}); !errors.Is(err, ErrCoordinatorClosed) {
				t.Fatal("sealed legacy state proposal accepted", err)
			}
			if err := f.h.SetPeerGroup("new-group", "b"); !errors.Is(err, ErrClosed) {
				t.Fatal("sealed legacy host mutation accepted", err)
			}
			if _, err := coordinateCall(t, repair, map[string]any{"action": "repair", "key": "wrong-parent", "request": "not-the-live-parent", "content": "wrong lineage", "recipients": []string{"b"}}); !errors.Is(err, ErrCoordinatorRepair) {
				t.Fatal("repair bypassed exact parent", err)
			}
			receipt, err := coordinateCall(t, repair, map[string]any{"action": "repair", "key": "fixed", "request": delivery.Repair.RequestID, "content": "verified evidence", "recipients": []string{"b"}})
			if err != nil {
				t.Fatal("sealed legacy repair rejected", err)
			}
			child := collabReceive(t, f.h.CoordinatorRequests())
			if receipt.Receipt == nil || child.Proposal.ProposalID != receipt.Receipt.ProposalID || child.ParentID != root.ID || child.RootID != root.ID || child.Attempt != 1 || !child.RootDeadline.Equal(root.RootDeadline) || child.Proposal.TaskID != repair.request.TaskID {
				t.Fatal("repair lost exact lineage", child, receipt)
			}
			if s := f.h.Snapshot(); s.Coordinator.Records[0].State != "revised" || s.Done {
				t.Fatal("parent did not revise during drain", s)
			}
			approve := coordinatorDecisionFor(child, "approve-fixed", "accept")
			f.decisions <- approve
			if r := coordinatorResultFor(t, f.h, approve.ID); !r.Applied {
				t.Fatal(r)
			}
			select {
			case target := <-f.sessions:
				t.Fatal("repair retained nested native slot", target.request)
			default:
			}
			finishPeerSession(repair)
			target := collabReceive(t, f.sessions)
			if target.request.Participant != "b" || target.request.WorkID != "legacy-drain" || target.request.AgentID == source.request.AgentID {
				t.Fatal("wrong repaired recipient", target.request)
			}
			finishPeerSession(target)
			peerRouteSnapshot(t, f.h, child.Proposal.ProposalID, true)
			collabDone(t, f.h.Done())
			final := f.h.Snapshot()
			if final.Err != nil || len(final.Work) != 1 || !reflect.DeepEqual(final.Work[0].Outcome, &original) || len(final.Coordinator.Records) != 2 || len(f.team.Ledger().Entries()) != 3 {
				t.Fatal("legacy drain lost physical history/accounting", final, f.team.Ledger().Entries())
			}
		})
	}
}
