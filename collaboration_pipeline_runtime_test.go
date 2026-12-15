package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"testing"
	"time"
)

func pipelineLinearFixture(same bool) PipelineGraph {
	text := PipelineValueContract{Kind: PipelineText, MaxBytes: 256}
	target := "b"
	if same {
		target = "a"
	}
	return PipelineGraph{Input: text, Stages: []PipelineStage{
		{ID: "source", Participant: "a", Responsibility: "produce", Input: PipelineInputTransform{Mode: PipelineIdentity, IncludeRoot: true, Output: text}, Output: text, Branch: PipelineBranchPolicy{Mode: PipelineBranchAll}},
		{ID: "target", Participant: target, Responsibility: "consume", Dependencies: []string{"data"}, Input: PipelineInputTransform{Mode: PipelineIdentity, Sources: []PipelineTransformSource{{EdgeID: "data", Kind: PipelineText}}, Output: text}, Output: text, Branch: PipelineBranchPolicy{Mode: PipelineBranchTerminal}, Join: &PipelineJoinPolicy{Mode: PipelineAllSuccessful, Unselected: PipelineUnselectedExclude, Failure: PipelineFailureWait, PartialData: PipelinePartialDataOmit, Empty: PipelineEmptyReject, Unsatisfied: PipelineCancelWork}},
	}, Edges: []PipelineEdge{{ID: "data", From: "source", To: "target", Kind: PipelineText, Condition: PipelineEdgeSuccess}}}
}
func pipelinePolicy(_ context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
	d := PipelineStatusDecision{Revision: s.Revision}
	if r.Stage != nil {
		d.Stage = &PipelineStageDecision{StageID: r.Stage.StageID, AssignmentID: r.Stage.AssignmentID, OutputID: r.Stage.OutputID, Epoch: r.Stage.Epoch, Accept: true, State: PipelineSucceeded}
	} else if r.Host {
		d.Status = WorkCompleted
	}
	return d, nil
}
func pipelineFixture(t *testing.T, graph PipelineGraph, prebound bool, policy func(context.Context, PipelineWorkReport, PipelineWorkSnapshot) (PipelineStatusDecision, error), adjust func(*collaborationOptions), backend ...Backend) (*assignedFixture, chan PipelineWork) {
	t.Helper()
	g, err := CompilePipelineGraph(graph)
	if err != nil {
		t.Fatal(err)
	}
	input := make(chan PipelineWork, 8)
	o := collaborationOptions{Pipeline: &CollaborationPipelineOptions{Graph: g, Work: input, StatusPolicy: policy}}
	o.Coordinator = &CoordinatorOptions{Decisions: make(chan CoordinatorDecision, 16)}
	f := newPipelineAssignedFixture(t, prebound, 2, o, adjust, backend...)

	return f, input
}
func pipelineSubmit(t *testing.T, f *assignedFixture, input chan PipelineWork, id string) {
	t.Helper()
	input <- PipelineWork{ID: id, Goal: "typed graph", Input: PipelineValue{Kind: PipelineText, Text: "root value"}}
	if receipt := collabReceive(t, f.h.AssignedAdmissions()); !receipt.Admitted {
		t.Fatal(receipt)
	}
}
func TestPipelineRuntimeLinearAndSameAliasBothOrders(t *testing.T) {
	t.Parallel()

	for _, same := range []bool{false, true} {
		for _, prebound := range []bool{false, true} {
			t.Run(fmt.Sprint(same, "/", prebound), func(t *testing.T) {
				t.Parallel()

				f, input := pipelineFixture(t, pipelineLinearFixture(same), prebound, pipelinePolicy, nil)
				pipelineSubmit(t, f, input, "linear")
				close(input)
				first := collabReceive(t, f.sessions)
				if first.request.Participant != "a" {
					t.Fatal(first.request)
				}
				var notice struct {
					StageID, AssignmentID, Goal string
					Epoch                       uint64
					Input                       PipelineValue
				}
				if err := json.Unmarshal([]byte(first.request.Prompt), &notice); err != nil || notice.StageID != "source" || notice.Input.Text != "root value" || notice.Goal != "typed graph" {
					t.Fatal(notice, err)
				}
				select {
				case <-f.sessions:
					t.Fatal("future stage executed before source acceptance")
				default:
				}
				firstID := notice.AssignmentID
				close(first.finish)
				second := collabReceive(t, f.sessions)
				if err := json.Unmarshal([]byte(second.request.Prompt), &notice); err != nil || notice.StageID != "target" || notice.Input.Text != "completed" || notice.AssignmentID == firstID {
					t.Fatal(notice, err)
				}
				close(second.finish)
				outcome := collabReceive(t, f.h.AssignedOutcomes())
				if outcome.Work.Status != WorkCompleted || !outcome.Work.Settled || len(outcome.Work.Assignments) != 2 {
					t.Fatal(outcome)
				}
				collabDone(t, f.h.Done())
				if len(f.team.Ledger().Entries()) != 2 {
					t.Fatal("wrong native accounting")
				}
				copied := f.h.PipelineSnapshot()
				copied[0].Pipeline[0].Value.Text = "mutated"
				if f.h.PipelineSnapshot()[0].Pipeline[0].Value.Text == "mutated" {
					t.Fatal("evidence aliases")
				}
				runtime.KeepAlive(f.agents)
			})
		}
	}
}
func TestPipelineRuntimeHostRefusalDoesNotExecuteTarget(t *testing.T) {
	t.Parallel()

	f, input := pipelineFixture(t, pipelineLinearFixture(false), true, rejectPipelinePolicy, nil)
	pipelineSubmit(t, f, input, "refused")
	first := collabReceive(t, f.sessions)
	close(first.finish)
	collabReceive(t, f.h.WorkStatusResults())
	if s := pipelineWorkSnapshot(t, f); s.Status.terminal() {
		t.Fatal(s)
	}
	f.control <- CollaborationControl{CancelWorkID: "refused"}
	close(input)
	out := collabReceive(t, f.h.AssignedOutcomes())
	if out.Work.Status != WorkCancelled {
		t.Fatal(out)
	}
	collabDone(t, f.h.Done())
	// Done joins every accepted native producer. This final invariant catches a
	// target delayed until after the refusal observation or racing cancellation.
	entries := f.team.Ledger().Entries()
	if len(entries) != 1 || entries[0].TaskID != first.request.TaskID {
		t.Fatal("refused target admitted an extra native task", entries)
	}
	if len(out.Work.Assignments) != 2 || out.Work.Assignments[1].TaskID != "" || out.Work.Assignments[1].Outcome != nil {
		t.Fatal("refused target gained native attribution", out)
	}
	select {
	case extra := <-f.sessions:
		t.Fatal("refused target executed", extra.request)
	default:
	}
}

func pipelineFanInFixture(mode PipelineJoinMode) PipelineGraph {
	g := pipelineLinearFixture(false)
	text := g.Input
	root := g.Stages[0]
	root.ID = "left"
	root.Participant = "a"
	root.Branch = PipelineBranchPolicy{Mode: PipelineBranchAll}
	right := root
	right.ID = "right"
	right.Participant = "b"
	join := g.Stages[1]
	join.ID = "join"
	join.Participant = "supervisor"
	join.Dependencies = []string{"right-join", "left-join"}
	join.Input = PipelineInputTransform{Mode: PipelineTransform, Sources: []PipelineTransformSource{{EdgeID: "right-join", Kind: PipelineText}, {EdgeID: "left-join", Kind: PipelineText}}, Output: text, Apply: func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
		value := ""
		for _, d := range in.Dependencies {
			value += d.StageID + ":"
			if d.Outcome != nil {
				value += d.Outcome.Result.Text
			}
			value += ";"
		}
		return PipelineValue{Kind: PipelineText, Text: value}, nil
	}}
	join.Join.Mode = mode
	if mode == PipelineAllSettled {
		join.Join.PartialData = PipelinePartialDataInclude
	}
	if mode == PipelinePartial {
		join.Join.MinimumSuccessful = 1
		join.Join.Unused = PipelineUnusedSettle
		join.Join.Select = func(_ context.Context, in PipelineJoinInput) ([]string, error) {
			for _, d := range in.Dependencies {
				if d.State == PipelineSucceeded {
					return []string{d.EdgeID}, nil
				}
			}
			return nil, ErrPipeline
		}
	}
	g.Stages = []PipelineStage{join, right, root}
	condition := PipelineEdgeSettled
	if mode == PipelineAllSuccessful {
		condition = PipelineEdgeSuccess
	}
	g.Edges = []PipelineEdge{{ID: "left-join", From: "left", To: "join", Kind: PipelineText, Condition: condition}, {ID: "right-join", From: "right", To: "join", Kind: PipelineText, Condition: condition}}
	return g
}
func pipelineWaitAccepted(t *testing.T, f *assignedFixture, stage string) {
	t.Helper()
	collabEventually(t, func() bool {
		for _, r := range pipelineWorkSnapshot(t, f).Pipeline {
			if r.StageID == stage && r.Kind == "seal" {
				return true
			}
		}
		return false
	})
}
func TestPipelineRuntimeFanInParallelOrderedAndPartialFreeze(t *testing.T) {
	t.Parallel()

	for _, mode := range []PipelineJoinMode{PipelineAllSuccessful, PipelineAllSettled, PipelinePartial} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()

			f, input := pipelineFixture(t, pipelineFanInFixture(mode), true, pipelinePolicy, nil)
			pipelineSubmit(t, f, input, "fan-in")
			close(input)
			sessions := map[string]collaborationToolSession{}
			for range 2 {
				s := collabReceive(t, f.sessions)
				sessions[s.request.Participant] = s
			}
			if len(sessions) != 2 {
				t.Fatal("independent roots failed to overlap")
			}
			// Right finishes first; the join's declared order is right, then left.
			close(sessions["b"].finish)
			pipelineWaitAccepted(t, f, "right")
			var joined collaborationToolSession
			if mode == PipelinePartial {
				joined = collabReceive(t, f.sessions)
				if joined.request.Participant != "supervisor" {
					t.Fatal(joined.request)
				}
			} else {
				select {
				case <-f.sessions:
					t.Fatal("join executed before all selected sources")
				default:
				}
			}
			close(sessions["a"].finish)
			pipelineWaitAccepted(t, f, "left")
			if mode != PipelinePartial {
				joined = collabReceive(t, f.sessions)
			}
			var notice struct{ Input PipelineValue }
			if err := json.Unmarshal([]byte(joined.request.Prompt), &notice); err != nil {
				t.Fatal(err)
			}
			want := "right:completed;left:completed;"
			if mode == PipelinePartial {
				want = "right:completed;"
			}
			if notice.Input.Text != want {
				t.Fatalf("input=%q want=%q", notice.Input.Text, want)
			}
			close(joined.finish)
			outcome := collabReceive(t, f.h.AssignedOutcomes())
			if outcome.Work.Status != WorkCompleted {
				t.Fatal(outcome)
			}
			collabDone(t, f.h.Done())
			if len(f.team.Ledger().Entries()) != 3 {
				t.Fatal("wrong exact accepted native count")
			}
			if mode == PipelinePartial {
				for _, r := range pipelineRecords(t, f, outcome.Work.WorkID) {
					if r.Kind == "join" && (len(r.Consumed) != 1 || r.Consumed[0] != "right-join" || len(r.Inputs) != 1 || r.Inputs[0].StageID != "right") {
						t.Fatal("late output rewrote frozen consumed set", r)
					}
				}
			}
		})
	}
}
func TestPipelineRuntimeSourceRouteAndFutureTargetReject(t *testing.T) {
	t.Parallel()

	f, input := pipelineFixture(t, pipelineLinearFixture(false), true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "route")
	close(input)
	source := collabReceive(t, f.sessions)
	_, err := assignedTool(t, source, "peer", map[string]any{"action": "propose", "key": "future", "content": "not a dependency transform", "recipients": []string{"b"}, "targetStage": "target"})
	if err != nil {
		t.Fatal(err)
	}
	request := collabReceive(t, f.h.CoordinatorRequests())
	close(source.finish)
	collabEventually(t, func() bool {
		for _, r := range pipelineWorkSnapshot(t, f).Pipeline {
			if r.Kind == "acceptance" && r.StageID == "source" {
				return true
			}
		}
		return false
	})
	select {
	case <-f.sessions:
		t.Fatal("source route bypassed physical settlement")
	default:
	}
	decision := coordinatorDecisionFor(request, "reject-future", "accept")
	decision.Revision = f.h.Snapshot().Coordinator.Revision
	f.h.coordinatorDecision(decision)
	result := coordinatorResultFor(t, f.h, "reject-future")
	if result.Applied || result.Err == nil {
		t.Fatal("future target physically approved", result)
	}
	if len(f.team.Ledger().Entries()) != 1 {
		t.Fatal("rejected route charged a native task")
	}
	// A separate finite rejection resolves this source-associated route. It can
	// then enable its target only through the explicit declared transform.
	decision = coordinatorDecisionFor(request, "close-route", "reject")
	decision.Revision = f.h.Snapshot().Coordinator.Revision
	f.h.coordinatorDecision(decision)
	if result := coordinatorResultFor(t, f.h, "close-route"); !result.Applied {
		t.Fatal(result)
	}
	target := collabReceive(t, f.sessions)
	close(target.finish)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
}
func TestPipelineRuntimeCountSealAndAdmissionErrors(t *testing.T) {
	t.Parallel()

	f, input := pipelineFixture(t, pipelineLinearFixture(false), true, pipelinePolicy, func(o *collaborationOptions) {
		o.Pipeline.MaxAdmittedWork = 1
		o.Pipeline.MaxElapsed = 7 * time.Second
		o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryFIFO, MaxActive: 1}
	})
	input <- PipelineWork{ID: "bad", Goal: "bad", Input: PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{}`)}}
	if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted || r.Err == nil {
		t.Fatal(r)
	}
	if len(f.team.Ledger().Entries()) != 0 || f.h.Snapshot().Room.AcceptedWork != 0 {
		t.Fatal("invalid input admitted")
	}
	pipelineSubmit(t, f, input, "count")
	input <- PipelineWork{ID: "unread", Goal: "caller owns this", Input: PipelineValue{Kind: PipelineText, Text: "extra"}}
	a := collabReceive(t, f.sessions)
	close(a.finish)
	b := collabReceive(t, f.sessions)
	close(b.finish)
	collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if len(input) != 1 || f.h.Snapshot().Room.AcceptedWork != 1 || f.h.Snapshot().Delivery.Active != 0 {
		t.Fatal("count seal/one root token", len(input), f.h.Snapshot())
	}
}

func TestPipelineRuntimeOverlappingRootsKeepExactAssignmentAuthority(t *testing.T) {
	t.Parallel()

	// The first target remains native-active while a second root uses its source
	// participant. Each root still owns only its original activation token.
	f, input := pipelineFixture(t, pipelineLinearFixture(false), false, pipelinePolicy, func(o *collaborationOptions) {
		o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryOverlap, MaxActive: 2}
	})
	pipelineSubmit(t, f, input, "first-root")
	firstSource := collabReceive(t, f.sessions)
	firstView := assignedView(t, firstSource)
	close(firstSource.finish)
	firstTarget := collabReceive(t, f.sessions)
	pipelineSubmit(t, f, input, "second-root")
	secondSource := collabReceive(t, f.sessions)
	secondView := assignedView(t, secondSource)
	if firstTarget.request.WorkID != "first-root" || secondSource.request.WorkID != "second-root" || firstView.AssignmentID == secondView.AssignmentID || firstSource.request.AgentID != secondSource.request.AgentID {
		t.Fatal(firstTarget.request, secondSource.request, firstView, secondView)
	}
	if s := f.h.Snapshot(); s.Delivery.Active != 2 {
		t.Fatal("roots did not overlap", s.Delivery)
	}
	if _, err := assignedTool(t, secondSource, "work", map[string]any{"action": "progress", "assignmentId": firstView.AssignmentID, "epoch": firstView.Epoch, "revision": secondView.Revision, "key": "foreign-root", "content": "invalid"}); err == nil {
		t.Fatal("another root's assignment acquired report authority")
	}
	close(firstTarget.finish)
	if o := collabReceive(t, f.h.AssignedOutcomes()); o.Work.WorkID != "first-root" || o.Work.Status != WorkCompleted || !o.Work.Settled {
		t.Fatal(o)
	}
	close(input)
	close(secondSource.finish)
	secondTarget := collabReceive(t, f.sessions)
	if secondTarget.request.WorkID != "second-root" {
		t.Fatal(secondTarget.request)
	}
	close(secondTarget.finish)
	if o := collabReceive(t, f.h.AssignedOutcomes()); o.Work.WorkID != "second-root" || o.Work.Status != WorkCompleted || !o.Work.Settled {
		t.Fatal(o)
	}
	collabDone(t, f.h.Done())
	if rows := f.team.Ledger().Entries(); len(rows) != 4 || f.h.Snapshot().Delivery.Active != 0 {
		t.Fatal(rows, f.h.Snapshot().Delivery)
	}
}

func rejectPipelinePolicy(_ context.Context, _ PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
	return PipelineStatusDecision{Revision: s.Revision}, nil
}
func pipelineWorkSnapshot(t *testing.T, f *assignedFixture) PipelineWorkSnapshot {
	t.Helper()
	rows := f.h.PipelineSnapshot()
	if len(rows) == 0 {
		t.Fatal("missing pipeline work")
	}
	return rows[0]
}
func pipelineRecords(t *testing.T, f *assignedFixture, id string) []PipelineRecord {
	t.Helper()
	for _, w := range f.h.PipelineSnapshot() {
		if w.WorkID == id {
			return w.Pipeline
		}
	}
	t.Fatal("missing pipeline", id)
	return nil
}
