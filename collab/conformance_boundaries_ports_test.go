package collab_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	agents "github.com/dkropachev/universal-ai-sdk"
)

func conformanceBoundaryPorts(t *testing.T, factory conformanceFactory) {
	t.Run("closed_decision_report_inputs", func(t *testing.T) {
		t.Parallel()

		f, turns := conformanceBoundaryStart(t, factory, "ports", nil)
		r := conformanceBoundaryState(t, f, turns["a"], "closed", agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"request": "closed input"}}}})
		close(f.decisions)
		close(f.proposals)
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
			for _, v := range s.Coordinator.Records {
				if v.Request.ID == r.ID {
					return v.State != "pending"
				}
			}
			return false
		})
		if conformanceState(t, f, "ports").Status != agents.WorkPending || len(f.pattern.Snapshot().Coordinator.Metadata) != 0 {
			t.Fatal("closed port supplied host authority")
		}
		conformanceBoundaryCancel(t, f, "ports", conformanceInitialCount(factory))
		_ = turns
		conformanceDrainClosed(t, "closed C3 results", f.pattern.Core().CoordinatorResults())
		conformanceDrainClosed(t, "closed W1 results", f.pattern.Core().WorkStatusResults())
	})
	t.Run("pending_capacity", func(t *testing.T) {
		t.Parallel()

		f, first := conformanceBoundaryStart(t, factory, "active", func(s *conformanceSettings, _ *agents.Options) {
			s.Common.MaxPending = 1
			s.Common.Delivery = &agents.WorkDeliveryOptions{Mode: agents.WorkDeliveryFIFO, MaxActive: 1}
		})
		conformanceAdmit(t, f, conformanceBaseWork(factory, "pending", "a"))
		if a := conformanceSubmit(t, f, conformanceBaseWork(factory, "rejected", "a")); a.Admitted || a.Err == nil {
			t.Fatal(a)
		}
		s := f.pattern.Snapshot()
		if s.Delivery.Active != 1 || s.Delivery.Pending != 1 || len(s.AssignedWork) != 2 {
			t.Fatal(s.Delivery)
		}
		for _, a := range conformanceAliases(factory, "a") {
			conformanceNative(t, f, first[a])
		}
		conformanceNativeSettled(t, f, "active", conformanceAliases(factory, "a")...)
		conformanceAccept(t, f, "active")
		conformanceTerminal(t, f, "active", agents.WorkCompleted)
		second := conformanceTurns(t, f, "pending", conformanceAliases(factory, "a")...)
		conformanceBoundaryComplete(t, f, "pending", second, 2*conformanceInitialCount(factory))
	})
	t.Run("retained_work_and_text", func(t *testing.T) {
		t.Parallel()

		f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
			s.Common.MaxWork = 2
			s.MaxAdmittedWork = 2
			s.Common.AssignedWork.MaxTextBytes = 32
			if factory.Pipeline {
				s.Common.AssignedWork.MaxTextBytes = 128
			}
		})
		oversized := conformanceBaseWork(factory, "too-large", "a")
		oversized.Goal = strings.Repeat("x", 33)
		if factory.Pipeline {
			oversized.Goal = strings.Repeat("x", 129)
		}
		if a := conformanceSubmit(t, f, oversized); a.Admitted || a.Err == nil {
			t.Fatal(a)
		}
		conformanceAdmit(t, f, conformanceBaseWork(factory, "retained", "a"))
		turns := conformanceTurns(t, f, "retained", conformanceAliases(factory, "a")...)
		for _, a := range conformanceAliases(factory, "a") {
			conformanceNative(t, f, turns[a])
		}
		conformanceNativeSettled(t, f, "retained", conformanceAliases(factory, "a")...)
		conformanceAccept(t, f, "retained")
		conformanceTerminal(t, f, "retained", agents.WorkCompleted)
		if a := conformanceSubmit(t, f, conformanceBaseWork(factory, "retained", "a")); a.Admitted || a.Err == nil {
			t.Fatal("retained history forgotten", a)
		}
		conformanceAdmit(t, f, conformanceBaseWork(factory, "last", "a"))
		last := conformanceTurns(t, f, "last", conformanceAliases(factory, "a")...)
		conformanceBoundaryComplete(t, f, "last", last, 2*conformanceInitialCount(factory))
		if len(f.pattern.Snapshot().AssignedWork) != 2 {
			t.Fatal("rejection consumed retained history")
		}
	})
}

func conformanceBoundaryProjections(t *testing.T, factory conformanceFactory) {
	f, turns := conformanceBoundaryStart(t, factory, "private", func(s *conformanceSettings, _ *agents.Options) { s.Common.Participants = &agents.ParticipantOptions{} })
	other := turns["b"]
	count := conformanceInitialCount(factory)
	if factory.Pair == nil {
		conformanceAdmit(t, f, conformanceBaseWork(factory, "other", "b"))
		other = conformanceTurns(t, f, "other", "b")["b"]
		count++
	}
	report := conformanceReport(t, f, turns["a"], "individual-private", "progress")
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return len(conformanceFind(s, "private").Results) == 1 })
	effects := agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"host-secret": "private metadata marker"}}}}
	request := conformanceBoundaryState(t, f, turns["a"], "private-record", effects)
	decision := conformanceDecision(request, "private-decision", "update")
	decision.Reason = "private Go policy rationale"
	decision.Effects = effects
	decision.Revision = f.pattern.Snapshot().Coordinator.Revision
	f.decisions <- decision
	if r := conformanceDecisionResult(t, f, decision.ID); r.Err != nil || !r.Applied {
		t.Fatal(r)
	}
	discover := func(turn conformanceTurn) agents.ParticipantView {
		v, e := conformanceInvoke(t, f, turn, "participant", map[string]any{"action": "discover"})
		if e != nil {
			t.Fatal(e)
		}
		return v.(agents.ParticipantView)
	}
	own, foreign := discover(turns["a"]), discover(other)
	coordinator, e := f.pattern.Core().CoordinatorView()
	if e != nil {
		t.Fatal(e)
	}
	if len(own.Records) != 1 || len(foreign.Records) != 0 || len(coordinator.Records) != 1 {
		t.Fatal("individual record audience", own, foreign, coordinator)
	}
	for _, v := range []agents.ParticipantView{own, foreign, coordinator} {
		raw, _ := json.Marshal(v)
		if strings.Contains(string(raw), "private metadata marker") || strings.Contains(string(raw), "private Go policy rationale") || strings.Contains(string(raw), report.ReportID) {
			t.Fatal("private host report/data projected", string(raw))
		}
	}
	host := f.pattern.Snapshot()
	if len(host.Coordinator.Metadata) != 1 || host.Coordinator.Metadata[0].Values["host-secret"] != "private metadata marker" || host.Coordinator.Decisions[0].Decision.Reason != "private Go policy rationale" || len(conformanceOrdinaryReports(f, conformanceFind(host, "private"))) != 1 {
		t.Fatal("privileged evidence lost", host)
	}
	// The other actual instance's fixed inspect tool returns only its own assignment.
	w := conformanceState(t, f, other.call.WorkID)
	var assignment agents.WorkAssignmentSnapshot
	for _, a := range w.Assignments {
		if a.Participant == other.call.Participant {
			assignment = a
		}
	}
	v, e := conformanceInvoke(t, f, other, "work", map[string]any{"action": "inspect", "assignmentId": assignment.AssignmentID, "epoch": assignment.Epoch})
	if e != nil {
		t.Fatal(e)
	}
	view := v.(agents.WorkAssignmentView)
	if view.AssignmentID != assignment.AssignmentID || view.WorkID != other.call.WorkID {
		t.Fatal(view)
	}
	raw, _ := json.Marshal(v)
	if strings.Contains(string(raw), report.ReportID) || strings.Contains(string(raw), "Reports") {
		t.Fatal("other report exposed", string(raw))
	}
	if factory.Pair == nil {
		conformanceNative(t, f, other)
		conformanceNativeSettled(t, f, "other", "b")
		conformanceAccept(t, f, "other")
		conformanceTerminal(t, f, "other", agents.WorkCompleted)
	}
	conformanceBoundaryComplete(t, f, "private", turns, count)
}

func conformanceBoundaryHistory(t *testing.T, factory conformanceFactory) {
	f, turns := conformanceBoundaryStart(t, factory, "only", func(s *conformanceSettings, _ *agents.Options) { s.Common.MaxWork = 1; s.MaxAdmittedWork = 1 })
	for _, a := range conformanceAliases(factory, "a") {
		conformanceNative(t, f, turns[a])
	}
	conformanceNativeSettled(t, f, "only", conformanceAliases(factory, "a")...)
	conformanceAccept(t, f, "only")
	conformanceTerminal(t, f, "only", agents.WorkCompleted)
	if factory.Bounded {
		conformanceWait(t, f.ctx, f.pattern.Done())
		if e := f.input.Send(f.ctx, conformanceBaseWork(factory, "unread", "a")); e != nil {
			t.Fatal(e)
		}
		if f.input.Buffered() != 1 || !f.pattern.Snapshot().Room.IntakeSealed {
			t.Fatal("bounded history consumed beyond count seal")
		}
	} else {
		if a := conformanceSubmit(t, f, conformanceBaseWork(factory, "rejected-history", "a")); a.Admitted || !errors.Is(a.Err, agents.ErrWorkLimit) {
			t.Fatal(a)
		}
		f.input.Seal()
		conformanceWait(t, f.ctx, f.pattern.Done())
	}
	conformanceLedger(t, f, conformanceInitialCount(factory))
	if len(f.pattern.Snapshot().AssignedWork) != 1 {
		t.Fatal("settled history was evicted")
	}
}
