package agents

import (
	"context"
	"encoding/json"
	"runtime"
	"testing"
	"time"
)

func TestPipelineRuntimeSourceSupervisorPhysicalGate(t *testing.T) {
	t.Parallel()

	for _, owned := range []bool{false, true} {
		t.Run(map[bool]string{false: "no-W3", true: "W3"}[owned], func(t *testing.T) {
			t.Parallel()
			pipelineSupervisorPhysicalGate(t, owned)
		})
	}
}
func pipelineSupervisorPhysicalGate(t *testing.T, owned bool) {
	f, input := pipelineFixture(t, pipelineLinearFixture(false), true, pipelinePolicy, func(o *collaborationOptions) {
		o.Coordinator.Decisions = nil
		if owned {
			ownershipOptions(&o.CollaborationOptions)
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	calls := make(chan supervisorTestCall, 4)
	tools, err := f.h.Tools("coordinator", RoomOperations()...)
	if err != nil {
		t.Fatal(err)
	}
	team, err := New(Options{Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		var request SupervisorRequest
		if err := json.Unmarshal([]byte(r.Prompt), &request); err != nil {
			return Response{}, err
		}
		call := supervisorTestCall{ctx: ctx, native: r, request: request, reply: make(chan supervisorTestReply, 1)}
		select {
		case calls <- call:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		select {
		case reply := <-call.reply:
			return reply.response, reply.err
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
	}), Agents: map[string]AgentConfig{"judge": {Provider: Codex, OutputSchema: CoordinatorOutputSchema(), Tools: tools}}, Prices: testPrices()})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	var supervisor *Agent
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { team.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("pipeline supervisor cleanup deadline")
		}
		runtime.KeepAlive(supervisor)
	})
	supervisor, err = team.Start(ctx, "judge")
	if err != nil {
		t.Fatal(err)
	}
	if err = f.h.AttachSupervisor("coordinator", supervisor, SupervisorOptions{}); err != nil {
		t.Fatal(err)
	}
	pipelineSubmit(t, f, input, "supervised")
	close(input)
	source := collabReceive(t, f.sessions)
	proposal := peerPropose(t, source, "review-source", "b")
	if proposal.Receipt == nil {
		t.Fatalf("proposal: %+v", proposal)
	}
	var call supervisorTestCall
	select {
	case call = <-calls:
	case <-time.After(time.Second):
		s := f.h.Snapshot()
		t.Fatalf("supervisor not dispatched: peers=%+v coordinator=%+v supervisor=%+v", *s.Peers, *s.Coordinator, *s.Supervisor)
	}
	close(source.finish)
	collabEventually(t, func() bool {
		for _, r := range pipelineWorkSnapshot(t, f).Pipeline {
			if r.StageID == "source" && r.Kind == "acceptance" {
				return true
			}
		}
		return false
	})
	select {
	case <-f.sessions:
		t.Fatal("future stage passed source supervisor physical gate")
	default:
	}
	supervisorSend(call, supervisorReplyFor(call, "reject"))
	target := collabReceive(t, f.sessions)
	close(target.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || len(team.Ledger().Entries()) != 1 || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(out)
	}
	rows := f.h.Snapshot().Supervisor.Records
	if len(rows) != 1 || len(rows[0].Turns) != 1 || rows[0].Turns[0].PreparedRequest == nil {
		t.Fatal(rows)
	}
	prepared := rows[0].Turns[0].PreparedRequest
	if prepared.Request.ID != call.request.Request.ID || prepared.Request.Revision != call.request.Request.Revision || prepared.Request.Work.Assignments[1].TaskID != "" {
		t.Fatal("actual frozen prompt view changed", prepared, call.request)
	}
	if rows[0].Decision != nil && rows[0].Decision.Applied {
		t.Fatal("source/graph mutation silently refreshed supervisor decision", rows[0])
	}
}
