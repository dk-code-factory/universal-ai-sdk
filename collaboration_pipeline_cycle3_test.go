package agents

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestPipelineCycle3InvalidFailedPayloadBoundary(t *testing.T) {
	t.Parallel()

	for _, raw := range []string{string([]byte{255}), strings.Repeat("x", 257), "", "valid partial"} {
		t.Run(fmt.Sprintf("valid=%t/bytes=%d", utf8.ValidString(raw) && len(raw) > 0 && len(raw) <= 256, len(raw)), func(t *testing.T) {
			t.Parallel()

			graph := pipelineFanInFixture(PipelineAllSettled)
			received := make(chan PipelineTransformInput, 1)
			graph.Stages[0].Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
				received <- in
				return PipelineValue{Kind: PipelineText, Text: "handled"}, nil
			}
			sessions := make(chan collaborationToolSession, 8)
			base := toolSessionBackend(sessions)
			rawErr := errors.New("genuine native failure")
			backend := backendFunc(func(ctx context.Context, r Request, e func(Event)) (Response, error) {
				response, err := base.Run(ctx, r, e)
				if r.Participant == "b" {
					response.Text = raw
					return response, rawErr
				}
				return response, err
			})
			policy := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
				d, e := pipelinePolicy(ctx, r, s)
				if r.Stage != nil && r.Stage.Outcome.Err != nil {
					d.Stage.State = PipelineFailed
				}
				return d, e
			}
			f, input := pipelineFixture(t, graph, true, policy, nil, backend)
			pipelineSubmit(t, f, input, "invalid-partial")
			close(input)
			roots := map[string]collaborationToolSession{}
			for range 2 {
				s := collabReceive(t, sessions)
				roots[s.request.Participant] = s
			}
			close(roots["b"].finish)
			pipelineWaitAccepted(t, f, "right")
			close(roots["a"].finish)
			pipelineWaitAccepted(t, f, "left")
			deps := collabReceive(t, received).Dependencies
			if len(deps) != 2 || deps[0].StageID != "right" || deps[0].TaskID != roots["b"].request.TaskID || deps[0].State != PipelineFailed || !deps[0].HostAccepted || !deps[0].PhysicallySettled {
				t.Fatal(deps)
			}
			valid := utf8.ValidString(raw) && len(raw) > 0 && len(raw) <= 256
			if !valid && (deps[0].Outcome != nil || deps[0].ValueError == nil) {
				t.Fatalf("unvalidated failed payload reached transform: %+v", deps[0])
			}
			if valid && (deps[0].ValueError != nil || deps[0].Outcome == nil || deps[0].Outcome.Result.Text != raw || deps[0].Outcome.Err != rawErr) {
				t.Fatal("valid partial lost", deps[0])
			}
			target := collabReceive(t, sessions)
			close(target.finish)
			out := collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			actual := out.Work.Assignments[1].Outcome
			if actual == nil || actual.Result.Text != raw || actual.Err != rawErr || actual.Result.TaskID != roots["b"].request.TaskID || len(f.team.Ledger().Entries()) != 3 {
				t.Fatal("raw recovery/task/accounting changed", out)
			}
		})
	}
}

func TestPipelineCycle3PolicyIsExplicitCompanionAuthority(t *testing.T) {
	t.Parallel()

	g, err := CompilePipelineGraph(pipelineLinearFixture(false))
	if err != nil {
		t.Fatal(err)
	}
	// An old aggregate policy is not silently promoted into stage acceptance.
	h, err := NewPipelineCollaboration(context.Background(), CollaborationOptions{AssignedWork: &AssignedWorkOptions{StatusPolicy: acceptWorkPolicy}}, CollaborationPipelineOptions{Graph: g})
	if h != nil {
		h.Close()
		t.Fatal("missing companion policy constructed a runtime")
	}
	if !errors.Is(err, ErrWorkStatusPolicy) {
		t.Fatal(err)
	}
}

func TestPipelineCycle3CompanionPolicyAndParticipantProjection(t *testing.T) {
	t.Parallel()

	observed := make(chan PipelineWorkReport, 8)
	policy := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
		observed <- r
		if r.Stage == nil && !r.Host {
			return PipelineStatusDecision{Revision: s.Revision, Reason: "privileged policy reason"}, nil
		}
		return pipelinePolicy(ctx, r, s)
	}
	f, input := pipelineFixture(t, pipelineLinearFixture(false), false, policy, nil)
	pipelineSubmit(t, f, input, "companion-policy")
	close(input)
	source := collabReceive(t, f.sessions)
	view := assignedView(t, source)
	raw, err := assignedTool(t, source, "work", map[string]any{"action": "progress", "assignmentId": view.AssignmentID, "epoch": view.Epoch, "revision": view.Revision, "key": "progress", "content": "host decides"})
	if err != nil {
		t.Fatal(err)
	}
	receipt := raw.(WorkStatusResult)
	if receipt.Decision != (WorkStatusDecision{}) || receipt.Stage != nil {
		t.Fatal("host decision leaked", receipt)
	}
	report := collabReceive(t, observed)
	if report.Stage != nil || report.Host || report.AssignmentID != view.AssignmentID || report.TaskID != source.request.TaskID {
		t.Fatal(report)
	}
	result := collabReceive(t, f.h.WorkStatusResults())
	if result.State != "unchanged" || result.Decision.Reason != "privileged policy reason" || result.Stage != nil {
		t.Fatal(result)
	}
	close(source.finish)
	target := collabReceive(t, f.sessions)
	close(target.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	snapshot := pipelineWorkSnapshot(t, f)
	if out.Work.Status != WorkCompleted || !out.Work.Settled || len(snapshot.StageReports) != 2 || len(out.Work.Reports) != 4 {
		t.Fatal(out, snapshot)
	}
	// The only public channels are the original common ones; no hidden relay or
	// additional policy worker was created for the companion projections.
	if len(f.team.Ledger().Entries()) != 2 {
		t.Fatal("companion fabricated a task")
	}
	select {
	case <-f.h.Done():
	case <-time.After(time.Second):
		t.Fatal("common lifetime did not finish")
	}
}
