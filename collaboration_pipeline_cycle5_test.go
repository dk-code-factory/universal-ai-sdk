package agents

import (
	"context"
	"testing"
)

func TestPipelineRuntimeConfiguredHistoryBudgetAndTerminalReservation(t *testing.T) {
	t.Parallel()

	graph := pipelineLinearFixture(false)
	graph.Limits.MaxAttempts = 1
	graph.Limits.MaxHistory = 14 // Compiler floor is13; runtime must reserve14.
	entered := make(chan struct{})
	graph.Stages[0].Input.Mode = PipelineTransform
	graph.Stages[0].Input.Apply = func(ctx context.Context, _ PipelineTransformInput) (PipelineValue, error) {
		close(entered)
		<-ctx.Done()
		return PipelineValue{}, ctx.Err()
	}
	f, input := pipelineFixture(t, graph, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "configured-history")
	close(input)
	collabDone(t, entered)
	f.h.mu.Lock()
	w := f.h.byID["configured-history"]
	var capacity *pipelineCapacity
	for _, c := range f.h.coordinator.pipelineCapacity {
		if c.work == w {
			capacity = c
			break
		}
	}
	records := len(f.h.pipelineSnapshotLocked(w))
	correct := capacity != nil && capacity.remaining+records == 14 && len(capacity.terminal) == 2 && !capacity.terminal[0] && !capacity.terminal[1] && f.h.pipeline.Graph.RecordCapacity() == 13
	f.h.mu.Unlock()
	if !correct {
		t.Fatal("runtime did not reserve configured history and both terminal slots")
	}
	f.control <- CollaborationControl{CancelWorkID: "configured-history"}
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	history := pipelineRecords(t, f, out.Work.WorkID)
	if out.Work.Status != WorkCancelled || !out.Work.Settled || len(history) > 14 || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal(out, history)
	}
	terminal := map[string]bool{}
	for _, row := range history {
		if row.Kind == "seal" || row.Kind == "terminal" || row.Kind == "skipped" && row.Dependency != nil && row.Dependency.PhysicallySettled {
			terminal[row.StageID] = true
		}
	}
	f.h.mu.Lock()
	settledCapacity := capacity.remaining+len(history) == 14 && capacity.terminal[0] && capacity.terminal[1] && f.h.callbackActive == 0
	f.h.mu.Unlock()
	if len(terminal) != 2 || !settledCapacity {
		t.Fatal("configured budget lost terminal recovery or callback accounting", history)
	}
	select {
	case extra := <-f.sessions:
		t.Fatal("history-only cancellation fabricated native work", extra.request)
	default:
	}
}
