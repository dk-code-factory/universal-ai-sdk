package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"testing"
	"time"
)

type supervisorTestReply struct {
	response Response
	err      error
}
type supervisorTestCall struct {
	ctx     context.Context
	native  Request
	request SupervisorRequest
	reply   chan supervisorTestReply
}
type supervisorFixture struct {
	h          *Collaboration
	team       *Orchestrator
	agents     []*Agent
	supervisor *Agent
	work       chan Work
	assigned   chan AssignedWork
	control    chan CollaborationControl
	sessions   chan collaborationToolSession
	calls      chan supervisorTestCall
	cancel     context.CancelFunc
}

func newSupervisorFixture(t *testing.T, concurrency int, options SupervisorOptions, adjust func(*CollaborationOptions), extras ...func(*supervisorFixture, *Options, *SupervisorOptions)) *supervisorFixture {
	t.Helper()
	return newSupervisorJournalFixture(t, concurrency, options, adjust, nil, extras...)
}
func newSupervisorJournalFixture(t *testing.T, concurrency int, options SupervisorOptions, adjust func(*CollaborationOptions), journal *CheckpointJournalOptions, extras ...func(*supervisorFixture, *Options, *SupervisorOptions)) *supervisorFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	f := &supervisorFixture{work: make(chan Work, 16), assigned: make(chan AssignedWork, 8), control: make(chan CollaborationControl, 8), sessions: make(chan collaborationToolSession, 32), calls: make(chan supervisorTestCall, 16), cancel: cancel}
	o := CollaborationOptions{Work: f.work, Control: f.control, EventCapacity: 2048, OutcomeCapacity: 64, WorkTimeout: 10 * time.Second, Peers: &PeerOptions{Timeout: 8 * time.Second, ReceiptCapacity: 128}, Coordinator: &CoordinatorOptions{Timeout: 5 * time.Second, RequestCapacity: 128, ResultCapacity: 128}}
	if adjust != nil {
		adjust(&o)
	}
	if o.AssignedWork != nil {
		o.AssignedWork.Work = f.assigned
	}
	var err error
	f.h, err = newCollaboration(ctx, collaborationOptions{CollaborationOptions: o, Journal: journal})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			_ = f.h.Close()
			if f.team != nil {
				_ = f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("supervisor fixture cleanup timed out")
		}
		runtime.KeepAlive(f.agents)
		runtime.KeepAlive(f.supervisor)
	})
	inspect, err := ScopedCollaborationOperation(CollaborationOperation{Name: "inspect", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return "observed", nil }}, HostAccessScope{Resource: "repo", Action: "read"})
	if err != nil {
		t.Fatal(err)
	}
	operations := append(RoomOperations(), inspect)
	aliases := []string{"a", "b", "c"}
	if o.Connection != nil {
		operations = append(ConnectionOperations(), inspect)
		aliases = []string{"a", "b"}
	}
	bridge := mustBridge(t, operations...)
	b := backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
		if r.Agent.OutputSchema == nil {
			s := collaborationToolSession{ctx: ctx, request: r, finish: make(chan struct{})}
			select {
			case f.sessions <- s:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
			select {
			case <-s.finish:
				return Response{Text: "participant answer", Accounting: testAccounting()}, nil
			case <-ctx.Done():
				return Response{Text: "partial participant", Accounting: testAccounting()}, ctx.Err()
			}
		}
		var request SupervisorRequest
		if err := json.Unmarshal([]byte(r.Prompt), &request); err != nil {
			return Response{}, err
		}
		call := supervisorTestCall{ctx: ctx, native: r, request: request, reply: make(chan supervisorTestReply, 1)}
		select {
		case f.calls <- call:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		select {
		case reply := <-call.reply:
			return reply.response, reply.err
		case <-ctx.Done():
			return Response{Text: "partial supervisor"}, ctx.Err()
		}
	})
	teamOptions := Options{Concurrency: concurrency, Backend: b, Prices: testPrices(), Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: []Tool{bridge.Tool()}}, "supervisor": {Provider: Codex, OutputSchema: CoordinatorOutputSchema(), Tools: []Tool{bridge.Tool()}}}}
	for _, extra := range extras {
		extra(f, &teamOptions, &options)
	}
	f.team, err = New(teamOptions)
	if err != nil {
		t.Fatal(err)
	}
	for _, alias := range aliases {
		a, err := f.team.Start(ctx, "same")
		if err != nil {
			t.Fatal(err)
		}
		f.agents = append(f.agents, a)
		if err = bridge.Bind(f.h, alias, a); err != nil {
			t.Fatal(err)
		}
		if err = f.h.Attach(alias, a); err != nil {
			t.Fatal(err)
		}
	}
	f.supervisor, err = f.team.Start(ctx, "supervisor")
	if err != nil {
		t.Fatal(err)
	}
	if err = bridge.Bind(f.h, "coordinator", f.supervisor); err != nil {
		t.Fatal(err)
	}
	if err = f.h.AttachSupervisor("coordinator", f.supervisor, options); err != nil {
		t.Fatal(err)
	}
	return f
}
func (f *supervisorFixture) start(t *testing.T, id string) collaborationToolSession {
	t.Helper()
	f.work <- Work{ID: id, Goal: "do work", Assignee: "a"}
	if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	return collabReceive(t, f.sessions)
}
func supervisorReplyFor(call supervisorTestCall, kind string) SupervisorResponse {
	r := call.request.Request
	d := SupervisorDecision{ID: "decision-" + r.ID, Kind: kind}
	if kind == "accept" {
		for _, candidate := range r.Proposal.Candidates {
			d.Recipients = append(d.Recipients, candidate.Participant)
		}
	}
	return SupervisorResponse{Version: 1, RequestID: r.ID, RootID: r.RootID, ParentID: r.ParentID, ProposalID: r.Proposal.ProposalID, WorkID: r.Proposal.WorkID, Attempt: r.Attempt, Deadline: r.Deadline, RootDeadline: r.RootDeadline, Revision: r.Revision, Decision: d}
}
func supervisorSend(call supervisorTestCall, r SupervisorResponse) {
	data, _ := json.Marshal(r)
	call.reply <- supervisorTestReply{response: Response{Structured: data, Accounting: testAccounting()}}
}
func TestSupervisorEveryDecisionUsesC3(t *testing.T) {
	testSupervisorEveryDecision(t, nil)
}

func testSupervisorEveryDecision(t *testing.T, journal *CheckpointJournalOptions) {
	t.Parallel()

	for _, kind := range []string{"accept", "reject", "redirect", "revise", "update", "stop"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			f := newSupervisorJournalFixture(t, 1, SupervisorOptions{}, nil, journal)
			source := f.start(t, "variants")
			if kind == "update" {
				_, err := coordinateCall(t, source, map[string]any{"action": "state", "key": "state", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"role": "reviewer"}}}}})
				if err != nil {
					t.Fatal(err)
				}
			} else {
				peerPropose(t, source, "proposal", "b")
			}
			// The tool receipt returns before supervisor native execution can own
			// the sole global slot. Finishing this participant releases that slot.
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			if call.native.WorkID != "variants" || call.native.Participant != "coordinator" || call.native.AgentID != f.supervisor.Status().AgentID {
				t.Fatal(call.native)
			}
			r := supervisorReplyFor(call, kind)
			switch kind {
			case "redirect":
				r.Decision.Recipients = []string{"c"}
				r.Decision.Content = "redirected"
			case "revise":
				r.Decision.Guidance = "repair this"
			case "update":
				r.Decision.Effects.Metadata = []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"role": "reviewer"}}}
			}
			supervisorSend(call, r)
			out := collabReceive(t, f.h.SupervisorResults())
			if out.Err != nil || out.Decision == nil || !out.Decision.Applied || out.Decision.State != kind || len(out.Turns) != 1 {
				t.Fatalf("%+v", out)
			}
			if kind == "update" && f.h.Snapshot().Coordinator.Metadata[0].Values["role"] != "reviewer" {
				t.Fatal("state not committed")
			}
			if kind == "accept" || kind == "redirect" || kind == "revise" {
				target := collabReceive(t, f.sessions)
				finishPeerSession(target)
			}
			entries := f.team.Ledger().Entries()
			seen := 0
			for _, entry := range entries {
				if entry.Participant == "coordinator" {
					seen++
					if entry.TaskID != out.Turns[0].Outcome.Result.TaskID || entry.AgentID != out.AgentID {
						t.Fatal(entry)
					}
				}
			}
			if seen != 1 {
				t.Fatal("supervisor task not accounted exactly once", entries)
			}
			if journal != nil {
				facts := supervisorFacts(t, f.h)
				last := facts[len(facts)-1]
				journalFailIf(t, !last.SchedulingDone || !last.Applied || last.DecisionKind != kind || last.DecisionID != out.Decision.Decision.ID, "original decision receipt lost", last, out)
				_, err := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{})
				journalError(t, err, nil)
			}
		})
	}
}
func TestSupervisorSchemaAndEnvelopeRepair(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"malformed", "unknown", "text", "wrong-request", "wrong-root", "wrong-parent", "wrong-work", "wrong-proposal", "wrong-attempt", "wrong-revision", "wrong-deadline", "wrong-root-deadline", "finalize"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := newSupervisorFixture(t, 1, SupervisorOptions{}, nil)
			source := f.start(t, "repair")
			peerPropose(t, source, "proposal", "b")
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			r := supervisorReplyFor(call, "reject")
			data, _ := json.Marshal(r)
			switch mode {
			case "malformed":
				data = []byte(`{"broken"`)
			case "unknown":
				data = append(data[:len(data)-1], []byte(`,"privilege":true}`)...)
			case "text":
				call.reply <- supervisorTestReply{response: Response{Text: string(data), Accounting: testAccounting()}}
			case "wrong-request":
				r.RequestID = "other"
			case "wrong-root":
				r.RootID = "other"
			case "wrong-parent":
				r.ParentID = "other"
			case "wrong-work":
				r.WorkID = "other"
			case "wrong-proposal":
				r.ProposalID = "other"
			case "wrong-attempt":
				r.Attempt++
			case "wrong-revision":
				r.Revision.State++
			case "wrong-deadline":
				r.Deadline = r.Deadline.Add(time.Second)
			case "wrong-root-deadline":
				r.RootDeadline = r.RootDeadline.Add(time.Second)
			case "finalize":
				r.Decision.Kind = "completed"
			}
			if mode != "text" {
				if mode != "malformed" && mode != "unknown" {
					data, _ = json.Marshal(r)
				}
				call.reply <- supervisorTestReply{response: Response{Structured: data, Accounting: testAccounting()}}
			}
			next := collabReceive(t, f.calls)
			if next.request.Repair != 1 || next.request.Request.ID != call.request.Request.ID || next.request.Request.RootDeadline != call.request.Request.RootDeadline || next.request.Request.Revision != call.request.Request.Revision {
				t.Fatal("repair changed original authority", next.request)
			}
			if len(f.h.Snapshot().Coordinator.Decisions) != 0 {
				t.Fatal("invalid output reached C3")
			}
			supervisorSend(next, supervisorReplyFor(next, "reject"))
			out := collabReceive(t, f.h.SupervisorResults())
			if out.Err != nil || len(out.Turns) != 2 || out.Decision == nil || !out.Decision.Applied {
				t.Fatal(out)
			}
			seen := 0
			for _, entry := range f.team.Ledger().Entries() {
				if entry.Participant == "coordinator" {
					seen++
				}
			}
			if seen != 2 {
				t.Fatal("repair accounting", seen)
			}
		})
	}
}

func TestSupervisorNativeFailureCannotRepairOrApprove(t *testing.T) {
	t.Parallel()

	for _, valid := range []bool{false, true} {
		t.Run(fmt.Sprint(valid), func(t *testing.T) {
			t.Parallel()

			f := newSupervisorFixture(t, 1, SupervisorOptions{}, nil)
			source := f.start(t, "native-failure")
			peerPropose(t, source, "proposal", "b")
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			data := json.RawMessage(`{"broken"`)
			if valid {
				data = mustCoordinatorJSON(supervisorReplyFor(call, "accept"))
			}
			failure := errors.New("native transport failed after partial response")
			call.reply <- supervisorTestReply{response: Response{Text: "partial", Structured: data}, err: failure}
			out := collabReceive(t, f.h.SupervisorResults())
			if !errors.Is(out.Err, failure) || len(out.Turns) != 1 || out.Turns[0].Outcome.Result.Text != "partial" || out.Decision != nil {
				t.Fatal(out)
			}
			select {
			case extra := <-f.calls:
				t.Fatal("native failure retried", extra.request)
			default:
			}
			if decisions := f.h.Snapshot().Coordinator.Decisions; len(decisions) != 0 {
				t.Fatal("native failure reached C3", decisions)
			}
		})
	}
}
func TestSupervisorStaleDecisionAndHostGrantDenial(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"stale", "grant"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := newSupervisorFixture(t, 1, SupervisorOptions{}, nil)
			source := f.start(t, "denied")
			peerPropose(t, source, "proposal", "b")
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			r := supervisorReplyFor(call, "accept")
			r.Decision.Effects.Metadata = []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"unauthorized": "value"}}}
			if mode == "stale" {
				if err := f.h.InvalidateCoordinatorPolicy(); err != nil {
					t.Fatal(err)
				}
			} else {
				r.Decision.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
			}
			before := f.h.Snapshot()
			supervisorSend(call, r)
			out := collabReceive(t, f.h.SupervisorResults())
			if out.Err == nil || out.Decision == nil || out.Decision.Applied {
				t.Fatal(out)
			}
			after := f.h.Snapshot()
			if !reflect.DeepEqual(before.Coordinator.Metadata, after.Coordinator.Metadata) || len(after.Peers.Routes[0].Deliveries) != 0 {
				t.Fatal("rejected decision mutated state", after)
			}
		})
	}
}
func TestSupervisorStatusSuggestionsRemainHostPolicy(t *testing.T) {
	t.Parallel()

	for _, mode := range []struct{ approve, journal bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		approve := mode.approve
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			t.Parallel()

			reports := make(chan WorkReport, 1)
			var journal *CheckpointJournalOptions
			if mode.journal {
				journal = &CheckpointJournalOptions{}
			}
			f := newSupervisorJournalFixture(t, 2, SupervisorOptions{AllowStatusSuggestions: true}, func(o *CollaborationOptions) {
				o.Work = nil
				o.AssignedWork = &AssignedWorkOptions{StatusPolicy: func(_ context.Context, r WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					reports <- r
					d := WorkStatusDecision{Revision: s.Revision}
					if approve {
						d.Status = WorkCompleted
					}
					return d, nil
				}}
			}, journal)
			f.assigned <- AssignedWork{ID: "status", Goal: "aggregate", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "author"}}}
			if admission := collabReceive(t, f.h.AssignedAdmissions()); !admission.Admitted {
				t.Fatal(admission)
			}
			source := collabReceive(t, f.sessions)
			peerPropose(t, source, "proposal", "b")
			call := collabReceive(t, f.calls)
			r := supervisorReplyFor(call, "reject")
			r.Status = &SupervisorStatusSuggestion{Key: "judgment", Kind: "completion", Content: "finished", Revision: call.request.Status.Revision}
			supervisorSend(call, r)
			out := collabReceive(t, f.h.SupervisorResults())
			if out.Decision == nil || !out.Decision.Applied || out.Status == nil || out.Status.State != "pending" {
				t.Fatal(out)
			}
			report := collabReceive(t, reports)
			if !report.Supervisor || report.Host || report.Participant != "coordinator" || report.AgentID != f.supervisor.Status().AgentID || report.TaskID != call.native.TaskID {
				t.Fatal(report)
			}
			policy := collabReceive(t, f.h.WorkStatusResults())
			if policy.Err != nil {
				t.Fatal(policy)
			}
			if approve {
				outcome := collabReceive(t, f.h.AssignedOutcomes())
				if outcome.Work.Status != WorkCompleted || !outcome.Work.Settled {
					t.Fatal(outcome)
				}
			} else {
				finishPeerSession(source)
				snapshot := f.h.Snapshot().AssignedWork[0]
				if snapshot.Status != WorkPending || snapshot.Settled {
					t.Fatal("supervisor finalized work", snapshot)
				}
			}
		})
	}
}
func TestSupervisorFailureCancellationAndOwnership(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"failure", "cancel", "external-close", "close"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := newSupervisorFixture(t, 1, SupervisorOptions{}, nil)
			if _, err := f.supervisor.Message(context.Background(), "unrelated"); !errors.Is(err, ErrAgentLeased) {
				t.Fatal(err)
			}
			if err := f.h.Attach("participant-supervisor", f.supervisor); !errors.Is(err, ErrAgentLeased) {
				t.Fatal(err)
			}
			source := f.start(t, "failure")
			peerPropose(t, source, "proposal", "b")
			finishPeerSession(source)
			call := collabReceive(t, f.calls)
			if err := f.h.DetachSupervisor(); !errors.Is(err, ErrAgentBusy) {
				t.Fatal(err)
			}
			// Even a prepared ordinary bridge is powerless under the supervisor role.
			tool := call.native.Agent.Tools[0]
			_, err := tool.Execute(call.ctx, json.RawMessage(`{"operation":"peer","input":{"action":"poll"}}`))
			if !errors.Is(err, ErrCollaborationTools) {
				t.Fatal("supervisor gained participant tools", err)
			}
			switch mode {
			case "failure":
				call.reply <- supervisorTestReply{response: Response{Text: "genuine partial"}, err: errors.New("backend failed")}
			case "cancel":
				f.control <- CollaborationControl{CancelWorkID: "failure"}
			case "external-close":
				done := make(chan struct{})
				go func() { _ = f.supervisor.Close(); close(done) }()
				collabDone(t, done)
			case "close":
				done := make(chan struct{})
				go func() { _ = f.h.Close(); close(done) }()
				collabDone(t, done)
			}
			out := collabReceive(t, f.h.SupervisorResults())
			if out.Err == nil || out.Decision != nil || len(out.Turns) != 1 || out.Turns[0].Outcome.Result.Text == "" {
				t.Fatal(out)
			}
			if len(f.h.Snapshot().Peers.Routes[0].Deliveries) != 0 {
				t.Fatal("failure approved delivery")
			}
			seen := 0
			for _, e := range f.team.Ledger().Entries() {
				if e.Participant == "coordinator" {
					seen++
				}
			}
			if seen != 1 {
				t.Fatal("failure accounting", seen)
			}
		})
	}
}

func TestCoordinatorOutputSchemaStableIndependentAndStrict(t *testing.T) {
	t.Parallel()

	a, b := CoordinatorOutputSchema(), CoordinatorOutputSchema()
	if !reflect.DeepEqual(a, b) {
		t.Fatal("unstable schema")
	}
	a["properties"].(map[string]any)["version"] = nil
	if reflect.DeepEqual(a, b) {
		t.Fatal("shared schema map")
	}
	v, err := compileOutputSchema(b)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"accept", "reject", "redirect", "revise", "update", "stop"} {
		r := SupervisorResponse{Version: 1, Decision: SupervisorDecision{Kind: kind}}
		data, _ := json.Marshal(r)
		if _, err = v.validate(data); err != nil {
			t.Fatal(kind, err)
		}
	}
}
