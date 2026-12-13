package collab_test

import (
	agents "github.com/dkropachev/universal-ai-sdk"
	"testing"
)

// Boundary helpers forward explicit inputs and observe original public records.
// They never decide host status or infer expected accepted counts from a ledger.
func conformanceBoundaryStart(t *testing.T, factory conformanceFactory, id string, adjust conformanceConfigure) (*conformanceFixture, map[string]conformanceTurn) {
	t.Helper()
	f := conformanceNew(t, factory, adjust)
	conformanceAdmit(t, f, conformanceBaseWork(factory, id, "a"))
	return f, conformanceTurns(t, f, id, conformanceAliases(factory, "a")...)
}
func conformanceBoundaryComplete(t *testing.T, f *conformanceFixture, id string, turns map[string]conformanceTurn, count int) {
	t.Helper()
	for _, alias := range conformanceAliases(f.factory, "a") {
		conformanceNative(t, f, turns[alias])
	}
	conformanceNativeSettled(t, f, id, conformanceAliases(f.factory, "a")...)
	conformanceAccept(t, f, id)
	conformanceTerminal(t, f, id, agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, count)
}
func conformanceBoundaryCancel(t *testing.T, f *conformanceFixture, id string, count int) {
	t.Helper()
	f.input.Control <- agents.CollaborationControl{CancelWorkID: id}
	conformanceTerminal(t, f, id, agents.WorkCancelled)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, count)
}
func conformanceBoundaryState(t *testing.T, f *conformanceFixture, source conformanceTurn, key string, effects agents.CoordinatorEffects) agents.CoordinatorRequest {
	t.Helper()
	if _, e := conformanceInvoke(t, f, source, "coordinate", map[string]any{"action": "state", "key": key, "effects": effects}); e != nil {
		t.Fatal(e)
	}
	return conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
}
func conformanceBoundaryUpdate(t *testing.T, f *conformanceFixture, r agents.CoordinatorRequest, id string, effects agents.CoordinatorEffects) agents.CoordinatorResult {
	t.Helper()
	d := conformanceDecision(r, id, "update")
	d.Revision = f.pattern.Snapshot().Coordinator.Revision
	d.Effects = effects
	f.decisions <- d
	return conformanceDecisionResult(t, f, id)
}

func conformanceBoundaryParticipant(t *testing.T, f *conformanceFixture, source conformanceTurn, key string, effects agents.CoordinatorEffects) agents.CoordinatorRequest {
	t.Helper()
	if _, e := conformanceInvoke(t, f, source, "participant", map[string]any{"action": "propose", "key": key, "revision": f.pattern.Snapshot().Coordinator.Revision, "effects": effects}); e != nil {
		t.Fatal(e)
	}
	return conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
}

// Overflow may race controller acceptance of a queued reminder. Count the
// original controller task.queued identities after Done, independently of the
// ledger and collaboration counters; reject duplicates and unrelated work.
func conformanceBoundaryQueuedLedger(t *testing.T, f *conformanceFixture, minimum, maximum int) {
	t.Helper()
	ids := map[string]bool{}
	for {
		select {
		case e := <-f.queued:
			if e.CollaborationID != f.pattern.ID() || e.TaskID == "" || ids[e.TaskID] {
				t.Fatal("queued task attribution", e)
			}
			ids[e.TaskID] = true
		default:
			if len(ids) < minimum || len(ids) > maximum {
				t.Fatal("physical queue bounds", len(ids), minimum, maximum)
			}
			conformanceLedger(t, f, len(ids))
			return
		}
	}
}
