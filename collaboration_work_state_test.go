package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type assignedFixture struct {
	h         *Collaboration
	team      *Orchestrator
	agents    []*Agent
	input     chan AssignedWork
	proposals chan WorkStatusProposal
	control   chan CollaborationControl
	sessions  chan collaborationToolSession
	observed  chan Event
	decisions chan CoordinatorDecision
	cancel    context.CancelFunc
}

func newAssignedFixture(t *testing.T, prebound bool, concurrency int, policy func(context.Context, WorkReport, AssignedWorkSnapshot) (WorkStatusDecision, error), adjust func(*CollaborationOptions), backend ...Backend) *assignedFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	f := &assignedFixture{observed: make(chan Event, 1024), input: make(chan AssignedWork, 8), proposals: make(chan WorkStatusProposal, 16), control: make(chan CollaborationControl, 8), sessions: make(chan collaborationToolSession, 32), decisions: make(chan CoordinatorDecision, 16), cancel: cancel}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			if f.h != nil {
				_ = f.h.Close()
			}
			if f.team != nil {
				_ = f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("assigned cleanup timed out")
		}
		runtime.KeepAlive(f.agents)
	})
	opts := CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: f.input, Proposals: f.proposals, StatusPolicy: policy}, Control: f.control, EventCapacity: 1024, WorkTimeout: 8 * time.Second}
	if adjust != nil {
		adjust(&opts)
	}
	var err error
	f.h, err = NewCollaboration(ctx, opts)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	operations := RoomOperations()
	aliases := []string{"a", "b", "supervisor"}
	if opts.Connection != nil {
		operations = ConnectionOperations()
		aliases = []string{"a", "b"}
	}
	bridge := mustBridge(t, operations...)
	configs := make(map[string]AgentConfig)
	for _, alias := range aliases {
		tools := []Tool{bridge.Tool()}
		name := "same"
		if prebound {
			name = alias
			tools, err = f.h.Tools(alias, operations...)
			if err != nil {
				t.Fatal(err)
			}
		}
		configs[name] = AgentConfig{Provider: Codex, Tools: tools}
	}
	b := toolSessionBackend(f.sessions)
	if len(backend) > 0 {
		b = backend[0]
	}
	f.team, err = New(Options{Backend: b, Concurrency: concurrency, Agents: configs, Prices: testPrices(), OnEvent: func(e Event) {
		select {
		case f.observed <- e:
		default:
		}
	}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	for _, alias := range aliases {
		name := "same"
		if prebound {
			name = alias
		}
		a, err := f.team.Start(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		f.agents = append(f.agents, a)
		if !prebound {
			if err := bridge.Bind(f.h, alias, a); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.h.Attach(alias, a); err != nil {
			t.Fatal(err)
		}
	}
	return f
}
func rejectWorkPolicy(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
	return WorkStatusDecision{Revision: s.Revision}, nil
}
func acceptWorkPolicy(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
	return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
}
func assignedInput(id string, supervisor bool) AssignedWork {
	w := AssignedWork{ID: id, Goal: "shared goal", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "implement"}, {Participant: "b", Responsibility: "verify"}}}
	if supervisor {
		w.Assignments = append(w.Assignments, WorkAssignment{Participant: "supervisor", Responsibility: "review", Supervisor: true})
	}
	return w
}
func (f *assignedFixture) start(t *testing.T, id string, supervisor bool) map[string]collaborationToolSession {
	t.Helper()
	f.input <- assignedInput(id, supervisor)
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	sessions := make(map[string]collaborationToolSession)
	n := 2
	if supervisor {
		n = 3
	}
	for i := 0; i < n; i++ {
		s := collabReceive(t, f.sessions)
		sessions[s.request.Participant] = s
	}
	return sessions
}
func assignedTool(t *testing.T, s collaborationToolSession, operation string, input any) (any, error) {
	t.Helper()
	raw, _ := json.Marshal(input)
	for _, tool := range s.request.Agent.Tools {
		if tool.Name == "collaboration" {
			raw, _ = json.Marshal(map[string]any{"operation": operation, "input": input})
			return tool.Execute(s.ctx, raw)
		}
		if tool.Name == "collaboration_"+operation {
			return tool.Execute(s.ctx, raw)
		}
	}
	t.Fatal("missing tool")
	return nil, nil
}
func assignedView(t *testing.T, s collaborationToolSession) WorkAssignmentView {
	t.Helper()
	var notice struct {
		AssignmentID string
		Epoch        uint64
	}
	if err := json.Unmarshal([]byte(s.request.Prompt), &notice); err != nil {
		t.Fatal(err)
	}
	out, err := assignedTool(t, s, "work", map[string]any{"action": "inspect", "assignmentId": notice.AssignmentID, "epoch": notice.Epoch})
	if err != nil {
		t.Fatal(err)
	}
	return out.(WorkAssignmentView)
}
func assignedReport(t *testing.T, s collaborationToolSession, kind, key string) (WorkStatusResult, error) {
	t.Helper()
	v := assignedView(t, s)
	out, err := assignedTool(t, s, "work", map[string]any{"action": kind, "assignmentId": v.AssignmentID, "epoch": v.Epoch, "revision": v.Revision, "key": key, "content": "claim " + key})
	if err != nil {
		return WorkStatusResult{}, err
	}
	return out.(WorkStatusResult), nil
}
func assignedSnapshot(t *testing.T, f *assignedFixture) AssignedWorkSnapshot {
	t.Helper()
	s := f.h.Snapshot()
	if len(s.AssignedWork) != 1 {
		t.Fatal(s)
	}
	return s.AssignedWork[0]
}
func waitAssignedResults(t *testing.T, f *assignedFixture, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		collabReceive(t, f.h.WorkStatusResults())
	}
}

func TestAssignedWorkReportsRemainSeparateFromHostStatus(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := newAssignedFixture(t, prebound, 3, rejectWorkPolicy, nil)
			ss := f.start(t, "shared", true)
			for alias, s := range ss {
				if !strings.Contains(s.request.Prompt, "shared goal") || !strings.Contains(s.request.Prompt, "completion") || !strings.Contains(s.request.Prompt, "Responsibility") {
					t.Fatal(s.request.Prompt)
				}
				v := assignedView(t, s)
				if v.AssignmentID == "" || v.Epoch != 1 || v.WorkID != "shared" {
					t.Fatal(v)
				}
				receipt, err := assignedReport(t, s, "completion", alias)
				if err != nil || receipt.State != "pending" {
					t.Fatal(receipt, err)
				}
				result := collabReceive(t, f.h.WorkStatusResults())
				if result.Err != nil || result.State != "unchanged" {
					t.Fatal(result)
				}
			}
			s := assignedSnapshot(t, f)
			if s.Status != WorkPending || len(s.Reports) != 3 || len(s.Assignments) != 3 || s.Settled {
				t.Fatal(s)
			}
			ids := make(map[string]bool)
			for _, a := range s.Assignments {
				if ids[a.AgentID] || a.TaskID == "" {
					t.Fatal(a)
				}
				ids[a.AgentID] = true
			}
			for _, report := range s.Reports {
				if report.AssignmentID == "" || report.AgentID != ss[report.Participant].request.AgentID || report.TaskID != ss[report.Participant].request.TaskID {
					t.Fatal(report)
				}
			}
			for _, session := range ss {
				close(session.finish)
			}
			collabEventually(t, func() bool {
				s := assignedSnapshot(t, f)
				for _, a := range s.Assignments {
					if a.Outcome == nil {
						return false
					}
				}
				return true
			})
			s = assignedSnapshot(t, f)
			if s.Status != WorkPending || s.Settled || len(f.team.Ledger().Entries()) != 3 {
				t.Fatal(s)
			}
			if err := f.h.Detach("a"); !errors.Is(err, ErrAgentBusy) {
				t.Fatal(err)
			}
			if len(f.h.Snapshot().Work) != 0 {
				t.Fatal("aggregate leaked partial Correlation into legacy work")
			}
			s.Reports[0].Proposal.Content = "mutated"
			s.Assignments[0].Outcome.Result.Text = "mutated"
			original := assignedSnapshot(t, f)
			if original.Reports[0].Proposal.Content == "mutated" || original.Assignments[0].Outcome.Result.Text == "mutated" {
				t.Fatal("snapshot aliases")
			}
			f.control <- CollaborationControl{CancelWorkID: "shared"}
			end := collabReceive(t, f.h.AssignedOutcomes())
			if end.Work.Status != WorkCancelled || !end.Work.Settled || len(f.team.Ledger().Entries()) != 3 {
				t.Fatal(end)
			}
			if err := f.h.Detach("a"); err != nil {
				t.Fatal(err)
			}
			follow, err := f.agents[0].Message(context.Background(), "still borrowed")
			if err != nil {
				t.Fatal(err)
			}
			next := collabReceive(t, f.sessions)
			close(next.finish)
			if _, err := follow.Wait(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestAssignedWorkDifferentPolicies(t *testing.T) {
	t.Parallel()

	for _, accept := range []bool{false, true} {
		t.Run(fmt.Sprint(accept), func(t *testing.T) {
			t.Parallel()

			policy := rejectWorkPolicy
			if accept {
				policy = acceptWorkPolicy
			}
			f := newAssignedFixture(t, false, 2, policy, nil)
			ss := f.start(t, "policies", false)
			receipt, err := assignedReport(t, ss["a"], "completion", "same")
			if err != nil {
				t.Fatal(err)
			}
			result := collabReceive(t, f.h.WorkStatusResults())
			if result.ReportID != receipt.ReportID || result.Err != nil {
				t.Fatal(result)
			}
			if !accept {
				if assignedSnapshot(t, f).Status != WorkPending {
					t.Fatal("default completion")
				}
				f.control <- CollaborationControl{CancelWorkID: "policies"}
			}
			end := collabReceive(t, f.h.AssignedOutcomes())
			expected := WorkCancelled
			if accept {
				expected = WorkCompleted
			}
			if end.Work.Status != expected || len(f.team.Ledger().Entries()) != 2 {
				t.Fatal(end)
			}
		})
	}
}
func TestAssignedWorkMissingPolicyAndPreparedOperationRejectAdmission(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, false, 2, nil, nil)
	f.input <- assignedInput("missing", false)
	if a := collabReceive(t, f.h.AssignedAdmissions()); a.Admitted || !errors.Is(a.Err, ErrWorkStatusPolicy) {
		t.Fatal(a)
	}
	if len(f.team.Ledger().Entries()) != 0 || len(f.h.Snapshot().AssignedWork) != 0 {
		t.Fatal("unadmitted work executed")
	}
	// Removing an installed operation grant is explicit host authority but makes
	// aggregate admission fail before any assignment accepts native work.
	g := newAssignedFixture(t, true, 2, rejectWorkPolicy, nil)
	if err := g.h.SetToolGrants("b", "peer"); err != nil {
		t.Fatal(err)
	}
	g.input <- assignedInput("unprepared", false)
	if a := collabReceive(t, g.h.AssignedAdmissions()); a.Admitted || !errors.Is(a.Err, ErrCollaborationTools) {
		t.Fatal(a)
	}
	if len(g.team.Ledger().Entries()) != 0 {
		t.Fatal("partial admission")
	}
}
func TestAssignedWorkPolicyOutsideLocksAndStaleReadSet(t *testing.T) {
	t.Parallel()

	for _, change := range []string{"report", "room", "native"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()

			entered := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			var f *assignedFixture
			policy := func(ctx context.Context, r WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
				_ = f.h.Snapshot()
				_ = f.agents[0].Status()
				if r.Proposal.Key == "slow" {
					entered <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
						return WorkStatusDecision{}, ctx.Err()
					}
				}
				if r.Proposal.Key == "other" {
					return WorkStatusDecision{Revision: s.Revision}, nil
				}
				return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
			}
			f = newAssignedFixture(t, false, 2, policy, nil)
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			ss := f.start(t, "stale", false)
			receipt, err := assignedReport(t, ss["a"], "completion", "slow")
			if err != nil {
				t.Fatal(err)
			}
			collabDone(t, entered)
			switch change {
			case "report":
				f.proposals <- WorkStatusProposal{WorkID: "stale", Key: "other", Kind: "progress", Content: "update", Revision: assignedSnapshot(t, f).Revision}
				collabReceive(t, f.h.WorkStatusResults())
			case "room":
				if err := f.h.SetToolGrants("b", "peer"); err != nil {
					t.Fatal(err)
				}
			case "native":
				close(ss["b"].finish)
				collabEventually(t, func() bool { return assignedSnapshot(t, f).Assignments[1].Outcome != nil })
			}
			once.Do(func() { close(release) })
			result := collabReceive(t, f.h.WorkStatusResults())
			if result.ReportID != receipt.ReportID || !errors.Is(result.Err, ErrWorkStatusStale) {
				t.Fatal(result)
			}
		})
	}
}

func TestAssignedWorkReceiptsIdentityAndStableSchema(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, nil)
	ss := f.start(t, "identity", false)
	a, b := ss["a"], ss["b"]
	schema := clone(a.request.Agent.Tools[0].InputSchema)
	v := assignedView(t, a)
	args := map[string]any{"action": "progress", "assignmentId": v.AssignmentID, "epoch": v.Epoch, "revision": v.Revision, "key": "once", "content": "update"}
	out, err := assignedTool(t, a, "work", args)
	if err != nil {
		t.Fatal(err)
	}
	receipt := out.(WorkStatusResult)
	collabReceive(t, f.h.WorkStatusResults())
	duplicate, err := assignedTool(t, a, "work", args)
	if err != nil || duplicate.(WorkStatusResult).ReportID != receipt.ReportID {
		t.Fatal(duplicate, err)
	}
	args["content"] = "changed"
	if _, err := assignedTool(t, a, "work", args); !errors.Is(err, ErrWorkReportConflict) {
		t.Fatal(err)
	}
	args["content"] = "update"
	// Knowing the exact other assignment ID/epoch and SDK instance is not authority.
	if _, err := assignedTool(t, b, "work", args); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal(err)
	}
	args["key"] = "stale"
	if _, err := assignedTool(t, a, "work", args); !errors.Is(err, ErrWorkStatusStale) {
		t.Fatal(err)
	}
	args["revision"] = assignedSnapshot(t, f).Revision
	args["epoch"] = 2
	if _, err := assignedTool(t, a, "work", args); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal(err)
	}
	args["epoch"] = v.Epoch
	args["sender"] = "b"
	if _, err := assignedTool(t, a, "work", args); err == nil {
		t.Fatal("forged sender accepted")
	}
	delete(args, "sender")
	raw, _ := json.Marshal(map[string]any{"operation": "work", "input": args})
	if _, err := a.request.Agent.Tools[0].Execute(externalToolContext(a.ctx), raw); !errors.Is(err, ErrCollaborationOrigin) {
		t.Fatal(err)
	}
	if err := f.h.SetToolGrants("a", "work"); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(schema, f.agents[0].c.config.Tools[0].InputSchema) {
		t.Fatal("schema changed with grants")
	}
	if len(assignedSnapshot(t, f).Reports) != 1 {
		t.Fatal("retries changed reports")
	}
}

func TestAssignedWorkTerminalWaitsForActualNativeAndPolicySettlement(t *testing.T) {
	t.Parallel()

	sessions := make(chan collaborationToolSession, 8)
	nativeCancelled := make(chan struct{}, 2)
	releaseNative := make(chan struct{})
	releasePolicy := make(chan struct{})
	policyEntered := make(chan struct{}, 1)
	var nativeOnce, policyOnce sync.Once
	backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		s := collaborationToolSession{ctx: ctx, request: r, finish: make(chan struct{})}
		select {
		case sessions <- s:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		<-ctx.Done()
		nativeCancelled <- struct{}{}
		select {
		case <-releaseNative:
		case <-time.After(2 * time.Second):
			return Response{}, errors.New("test native release timeout")
		}
		return Response{Text: "actual partial", Accounting: nil}, ctx.Err()
	})
	policy := func(ctx context.Context, r WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
		if r.Proposal.Key == "hold" {
			policyEntered <- struct{}{}
			<-ctx.Done()
			select {
			case <-releasePolicy:
			case <-time.After(2 * time.Second):
				return WorkStatusDecision{}, errors.New("test policy release timeout")
			}
			return WorkStatusDecision{}, ctx.Err()
		}
		return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
	}
	f := newAssignedFixture(t, false, 2, policy, nil, backend)
	t.Cleanup(func() { nativeOnce.Do(func() { close(releaseNative) }); policyOnce.Do(func() { close(releasePolicy) }) })
	f.input <- assignedInput("settle", false)
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	s := collabReceive(t, sessions)
	collabReceive(t, sessions)
	if _, err := assignedReport(t, s, "progress", "hold"); err != nil {
		t.Fatal(err)
	}
	collabDone(t, policyEntered)
	f.proposals <- WorkStatusProposal{WorkID: "settle", Key: "approve", Kind: "completion", Content: "host evidence", Revision: assignedSnapshot(t, f).Revision}
	approved := collabReceive(t, f.h.WorkStatusResults())
	if approved.State != "committed" {
		t.Fatal(approved)
	}
	collabDone(t, nativeCancelled)
	collabDone(t, nativeCancelled)
	snap := assignedSnapshot(t, f)
	if snap.Status != WorkCompleted || snap.Settled || snap.CancellationRequested || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal(snap)
	}
	committedRevision := snap.Revision
	// Both native turns and the earlier policy callback still own actual
	// obligations. Observe control processing before checking terminal authority.
	f.control <- CollaborationControl{CancelWorkID: "settle"}
	collabEventually(t, func() bool { return assignedSnapshot(t, f).CancellationRequested })
	snap = assignedSnapshot(t, f)
	if snap.Status != WorkCompleted || snap.Revision != committedRevision {
		t.Fatalf("acknowledged cancellation rewrote committed terminal status or revision: status=%s revision=%d want=%d", snap.Status, snap.Revision, committedRevision)
	}
	if snap.Settled || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("cancellation settled held native or policy obligations", snap)
	}
	select {
	case x := <-f.h.AssignedOutcomes():
		t.Fatal("premature aggregate outcome", x)
	default:
	}
	nativeOnce.Do(func() { close(releaseNative) })
	collabEventually(t, func() bool { return len(f.team.Ledger().Entries()) == 2 })
	if assignedSnapshot(t, f).Settled {
		t.Fatal("policy callback still owns obligation")
	}
	policyOnce.Do(func() { close(releasePolicy) })
	rejected := collabReceive(t, f.h.WorkStatusResults())
	if rejected.State != "rejected" {
		t.Fatal(rejected)
	}
	end := collabReceive(t, f.h.AssignedOutcomes())
	if end.Work.Status != WorkCompleted || end.Work.Revision != committedRevision || !end.Work.Settled || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(end)
	}
	for _, a := range end.Work.Assignments {
		if a.Outcome.Result.Text != "actual partial" || a.Outcome.Result.Cost.EstimatedUSD != nil || !errors.Is(a.Outcome.Err, context.Canceled) {
			t.Fatal(a)
		}
	}
	select {
	case x := <-f.h.AssignedOutcomes():
		t.Fatal("duplicate aggregate outcome", x)
	default:
	}
}

func TestAssignedWorkCompletionCancellationRace(t *testing.T) {
	t.Parallel()

	for i := 0; i < 12; i++ {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		var once sync.Once
		policy := func(ctx context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return WorkStatusDecision{}, ctx.Err()
			}
			return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
		}
		f := newAssignedFixture(t, false, 2, policy, nil)
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		ss := f.start(t, "race", false)
		if _, err := assignedReport(t, ss["a"], "completion", "finish"); err != nil {
			t.Fatal(err)
		}
		collabDone(t, entered)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); once.Do(func() { close(release) }) }()
		go func() { defer wg.Done(); f.control <- CollaborationControl{CancelWorkID: "race"} }()
		wg.Wait()
		collabReceive(t, f.h.WorkStatusResults())
		end := collabReceive(t, f.h.AssignedOutcomes())
		if !end.Work.Status.terminal() || len(f.team.Ledger().Entries()) != 2 {
			t.Fatal(end)
		}
		revision := end.Work.Revision
		f.proposals <- WorkStatusProposal{WorkID: "race", Key: "late", Kind: "completion", Content: "late", Revision: 1}
		if result := collabReceive(t, f.h.WorkStatusResults()); !errors.Is(result.Err, ErrWorkStatusStale) {
			t.Fatal(result)
		}
		if current := assignedSnapshot(t, f); current.Status != end.Work.Status || current.Revision != revision {
			t.Fatal(current)
		}
		if err := collabClose(t, f.h); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAssignedWorkDuplicateAdmissionRetainsOriginalExecution(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, nil)
	ss := f.start(t, "duplicate", false)
	original := assignedSnapshot(t, f)
	if len(original.Reports) != 0 || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("duplicate stimulus must precede reports and native settlement")
	}
	// Resubmit the identical work, before any report key or changed payload exists.
	f.input <- assignedInput("duplicate", false)
	rejected := collabReceive(t, f.h.AssignedAdmissions())
	if rejected.Admitted || rejected.WorkID != original.WorkID || !errors.Is(rejected.Err, ErrOwnershipConflict) || rejected.Err.Error() != "duplicate work ID" || errors.Is(rejected.Err, ErrWorkReportConflict) {
		t.Fatal("duplicate work admission diagnostic is inaccurate", rejected)
	}
	snapshot := f.h.Snapshot()
	if len(snapshot.AssignedWork) != 1 || !reflect.DeepEqual(snapshot.AssignedWork[0], original) {
		t.Fatal("duplicate admission changed the retained original work")
	}
	finishPeerSession(ss["a"])
	finishPeerSession(ss["b"])
	close(f.input)
	collabEventually(t, func() bool {
		s := assignedSnapshot(t, f)
		return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
	})
	f.control <- CollaborationControl{CancelWorkID: "duplicate"}
	end := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if !end.Work.Settled || len(f.team.Ledger().Entries()) != 2 || len(f.h.Snapshot().AssignedWork) != 1 {
		t.Fatal("duplicate created work or accounting", end)
	}
	select {
	case <-f.sessions:
		t.Fatal("duplicate admission submitted another backend task")
	default:
	}
	if _, ok := <-f.h.AssignedOutcomes(); ok {
		t.Fatal("duplicate admission published another aggregate outcome")
	}
}

func TestAssignedWorkBackpressureTimeoutAndInputClosure(t *testing.T) {
	t.Parallel()

	t.Run("reports", func(t *testing.T) {
		t.Parallel()

		f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) { o.AssignedWork.MaxReports = 1 })
		ss := f.start(t, "full", false)
		if _, err := assignedReport(t, ss["a"], "progress", "one"); err != nil {
			t.Fatal(err)
		}
		collabReceive(t, f.h.WorkStatusResults())
		if _, err := assignedReport(t, ss["a"], "progress", "two"); !errors.Is(err, ErrCollaborationOverflow) {
			t.Fatal(err)
		}
		collabDone(t, f.h.Done())
		if !errors.Is(f.h.Err(), ErrCollaborationOverflow) || !assignedSnapshot(t, f).Settled {
			t.Fatal(f.h.Snapshot())
		}
	})
	t.Run("abandoned_results", func(t *testing.T) {
		t.Parallel()

		f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) { o.AssignedWork.ResultCapacity = 1 })
		ss := f.start(t, "outputs", false)
		if _, err := assignedReport(t, ss["a"], "progress", "one"); err != nil {
			t.Fatal(err)
		}
		collabEventually(t, func() bool { return len(assignedSnapshot(t, f).Results) == 1 })
		if _, err := assignedReport(t, ss["a"], "progress", "two"); err != nil {
			t.Fatal(err)
		}
		collabDone(t, f.h.Done())
		if !errors.Is(f.h.Err(), ErrCollaborationOverflow) || len(assignedSnapshot(t, f).Results) != 2 {
			t.Fatal(f.h.Snapshot())
		}
	})
	t.Run("worker_bound", func(t *testing.T) {
		t.Parallel()

		entered := make(chan struct{}, 1)
		policy := func(ctx context.Context, _ WorkReport, _ AssignedWorkSnapshot) (WorkStatusDecision, error) {
			entered <- struct{}{}
			<-ctx.Done()
			return WorkStatusDecision{}, ctx.Err()
		}
		f := newAssignedFixture(t, false, 2, policy, func(o *CollaborationOptions) { o.AssignedWork.MaxPolicyWorkers = 1 })
		ss := f.start(t, "workers", false)
		if _, err := assignedReport(t, ss["a"], "progress", "one"); err != nil {
			t.Fatal(err)
		}
		collabDone(t, entered)
		if _, err := assignedReport(t, ss["a"], "progress", "two"); !errors.Is(err, ErrCollaborationOverflow) {
			t.Fatal(err)
		}
		collabDone(t, f.h.Done())
	})
	t.Run("policy_timeout", func(t *testing.T) {
		t.Parallel()

		policy := func(ctx context.Context, _ WorkReport, _ AssignedWorkSnapshot) (WorkStatusDecision, error) {
			<-ctx.Done()
			return WorkStatusDecision{}, nil
		}
		f := newAssignedFixture(t, false, 2, policy, func(o *CollaborationOptions) { o.AssignedWork.PolicyTimeout = time.Millisecond })
		ss := f.start(t, "timeout", false)
		if _, err := assignedReport(t, ss["a"], "completion", "one"); err != nil {
			t.Fatal(err)
		}
		if result := collabReceive(t, f.h.WorkStatusResults()); !errors.Is(result.Err, context.DeadlineExceeded) {
			t.Fatal(result)
		}
		if assignedSnapshot(t, f).Status != WorkPending {
			t.Fatal("timeout approved")
		}
	})
	t.Run("drain_until_work_deadline", func(t *testing.T) {
		t.Parallel()

		for _, observeAfterExpiry := range []bool{false, true} {
			t.Run(fmt.Sprintf("observe_after_expiry_%t", observeAfterExpiry), func(t *testing.T) {
				t.Parallel()

				f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) { o.WorkTimeout = time.Second })
				ss := f.start(t, "deadline", false)
				finishPeerSession(ss["a"])
				finishPeerSession(ss["b"])
				close(f.input)
				close(f.proposals)
				collabEventually(t, func() bool {
					s := assignedSnapshot(t, f)
					return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
				})
				waitExpiry := func() {
					t.Helper()
					select {
					case <-f.h.Done():
					case <-time.After(3 * time.Second):
						t.Fatal("configured work lifetime did not expire after input closure")
					}
				}
				// Exercise observation after native return and, with an explicit Done
				// barrier, after expiry. A scheduler pause may also let expiry win in
				// the first order; its correct terminal outcome must remain acceptable.
				if observeAfterExpiry {
					waitExpiry()
				}
				s := assignedSnapshot(t, f)
				if s.Status != WorkPending && (s.Status != WorkCancelled || !errors.Is(s.Err, context.DeadlineExceeded)) {
					t.Fatal("native answers or input closure chose an invalid aggregate status", s)
				}
				if observeAfterExpiry && (s.Status != WorkCancelled || !s.Settled) {
					t.Fatal("expiry acknowledgement preceded terminal settlement", s)
				}
				// Do not reject an outcome that races this observation: only the
				// admitted lifetime may end pending work; validate that cause below.
				waitExpiry()
				end := collabReceive(t, f.h.AssignedOutcomes())
				if end.Work.Status != WorkCancelled || !end.Work.Settled || !end.Work.CancellationRequested || !errors.Is(end.Work.Err, context.DeadlineExceeded) || errors.Is(end.Work.Err, context.Canceled) || len(f.team.Ledger().Entries()) != 2 {
					t.Fatal("work deadline lost terminal settlement or cause", end)
				}
				if !reflect.DeepEqual(end.Work.Assignments, s.Assignments) {
					t.Fatal("deadline overwrote completed individual native evidence")
				}
				for _, a := range end.Work.Assignments {
					if a.Outcome == nil || a.Outcome.Result.TaskID == "" {
						t.Fatal("missing actual native evidence", a)
					}
				}
				if _, ok := <-f.h.AssignedOutcomes(); ok {
					t.Fatal("deadline published duplicate aggregate outcome")
				}
			})
		}
	})
	t.Run("drain_until_caller_cancellation", func(t *testing.T) {
		t.Parallel()

		f := newAssignedFixture(t, false, 2, rejectWorkPolicy, nil)
		w := assignedInput("deadline", false)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		w.Context = ctx
		f.input <- w
		collabReceive(t, f.h.AssignedAdmissions())
		s1, s2 := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
		close(s1.finish)
		close(s2.finish)
		close(f.input)
		close(f.proposals)
		collabEventually(t, func() bool {
			s := assignedSnapshot(t, f)
			return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
		})
		select {
		case <-f.h.Done():
			t.Fatal("native answers completed aggregate")
		default:
		}
		cancel()
		collabDone(t, f.h.Done())
		if assignedSnapshot(t, f).Status != WorkCancelled {
			t.Fatal(f.h.Snapshot())
		}
	})
	t.Run("external_close", func(t *testing.T) {
		t.Parallel()

		f := newAssignedFixture(t, false, 2, rejectWorkPolicy, nil)
		f.start(t, "external", false)
		done := make(chan error, 1)
		go func() { done <- f.agents[1].Close() }()
		collabReceive(t, done)
		end := collabReceive(t, f.h.AssignedOutcomes())
		if end.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 2 {
			t.Fatal(end)
		}
	})
}

func TestAssignedWorkCoordinatorStopAndRoutesDoNotCompleteStatus(t *testing.T) {
	t.Parallel()

	var decisions chan CoordinatorDecision
	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
		decisions = make(chan CoordinatorDecision, 8)
		o.Peers = &PeerOptions{Timeout: 5 * time.Second}
		o.Coordinator = &CoordinatorOptions{Decisions: decisions}
	})
	ss := f.start(t, "discussion", false)
	proposal, err := assignedTool(t, ss["a"], "peer", map[string]any{"action": "propose", "key": "stop", "content": "discussion", "recipients": []string{"b"}})
	if err != nil {
		t.Fatal(err)
	}
	request := collabReceive(t, f.h.CoordinatorRequests())
	if request.Proposal.ProposalID != proposal.(PeerToolResult).Receipt.ProposalID || request.Work.Correlation != ss["a"].request.Correlation {
		t.Fatal(request)
	}
	decisions <- coordinatorDecisionFor(request, "stop-discussion", "stop")
	if result := coordinatorResultFor(t, f.h, "stop-discussion"); result.Err != nil {
		t.Fatal(result)
	}
	collabEventually(t, func() bool { return peerRouteSnapshot(t, f.h, request.Proposal.ProposalID, false).State == "stopped" })
	if snap := assignedSnapshot(t, f); snap.Status != WorkPending || snap.Settled {
		t.Fatal(snap)
	}
	// All initial native answers are observable independently of the aggregate.
	close(ss["a"].finish)
	close(ss["b"].finish)
	collabEventually(t, func() bool {
		s := assignedSnapshot(t, f)
		return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
	})
	f.proposals <- WorkStatusProposal{WorkID: "discussion", Key: "host", Kind: "completion", Content: "host requests evaluation", Revision: assignedSnapshot(t, f).Revision}
	if result := collabReceive(t, f.h.WorkStatusResults()); result.Err != nil || result.State != "unchanged" {
		t.Fatal(result)
	}
	if assignedSnapshot(t, f).Status != WorkPending {
		t.Fatal("coordinator/native/host proposal bypassed policy")
	}
	f.control <- CollaborationControl{CancelWorkID: "discussion"}
	end := collabReceive(t, f.h.AssignedOutcomes())
	if end.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(end)
	}
}

func TestAssignedWorkConcurrencyOneImmediateReportsAndLateRouting(t *testing.T) {
	t.Parallel()

	decisions := make(chan PeerDecision, 8)
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) { o.Peers = &PeerOptions{Decisions: decisions, Timeout: 5 * time.Second} })
	f.input <- assignedInput("one", false)
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	first := collabReceive(t, f.sessions)
	done := make(chan error, 1)
	go func() { _, err := assignedReport(t, first, "completion", "receipt"); done <- err }()
	if err := collabReceive(t, done); err != nil {
		t.Fatal(err)
	}
	collabReceive(t, f.h.WorkStatusResults())
	recipient := "a"
	if first.request.Participant == "a" {
		recipient = "b"
	}
	raw, err := assignedTool(t, first, "peer", map[string]any{"action": "propose", "key": "late", "content": "deliver after native answer", "recipients": []string{recipient}})
	if err != nil {
		t.Fatal(err)
	}
	proposal := collabReceive(t, f.h.PeerProposals())
	close(first.finish)
	second := collabReceive(t, f.sessions)
	// Approve after the proposing native turn has actually ended. Recipient gets
	// the C2 inbox boundary, no new router or second native slot is introduced.
	decisions <- peerDecisionFor(proposal, "approve-late", "approve")
	collabEventually(t, func() bool {
		s := f.h.Snapshot()
		for _, r := range s.Peers.Routes {
			if r.Proposal.ProposalID == proposal.ProposalID {
				return len(r.Deliveries) == 1 && r.Deliveries[0].State == "waiting"
			}
		}
		return false
	})
	received, err := assignedTool(t, second, "peer", map[string]any{"action": "receive"})
	if err != nil {
		t.Fatal(err)
	}
	if len(received.(PeerToolResult).Deliveries) != 1 || received.(PeerToolResult).Deliveries[0].WorkID != "one" || raw.(PeerToolResult).Receipt.ProposalID != proposal.ProposalID {
		t.Fatal(received)
	}
	close(second.finish)
	peerRouteSnapshot(t, f.h, proposal.ProposalID, true)
	collabEventually(t, func() bool {
		s := assignedSnapshot(t, f)
		return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
	})
	if assignedSnapshot(t, f).Status != WorkPending {
		t.Fatal("native/routing completed aggregate")
	}
	f.control <- CollaborationControl{CancelWorkID: "one"}
	end := collabReceive(t, f.h.AssignedOutcomes())
	if !end.Work.Settled || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(end)
	}
}

func TestAssignedWorkOriginalTaskIsNotReplacedByPeerTurn(t *testing.T) {
	t.Parallel()

	backend := newInterruptBackend()
	decisions := make(chan PeerDecision, 8)
	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) { o.Peers = &PeerOptions{Decisions: decisions, Timeout: 5 * time.Second} }, backend)
	f.input <- assignedInput("original", false)
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	ss := make(map[string]*interruptSession)
	for i := 0; i < 2; i++ {
		s := collabReceive(t, backend.started)
		ss[s.request.Participant] = s
	}
	source := collaborationToolSession{ctx: ss["b"].ctx, request: ss["b"].request}
	_, err := assignedTool(t, source, "peer", map[string]any{"action": "propose", "key": "next", "content": "follow up", "recipients": []string{"a"}})
	if err != nil {
		t.Fatal(err)
	}
	proposal := collabReceive(t, f.h.PeerProposals())
	f.h.mu.Lock()
	w := f.h.byID["original"]
	original := w.assigned.assignments[0]
	ready := original.ready
	assignmentID := original.row.AssignmentID
	f.h.mu.Unlock()
	collabDone(t, ready)
	f.h.mu.Lock()
	target := original.task
	f.h.mu.Unlock()
	if target == nil {
		t.Fatal("missing original handle")
	}
	// Interrupt the original assignment only, then allow a same-work peer turn.
	result, err := f.h.InterruptAssignment(context.Background(), "original", assignmentID)
	if err != nil || result.TaskID != ss["a"].request.TaskID {
		t.Fatal(result, err)
	}
	request := collabReceive(t, backend.requests)
	if request.TaskID != ss["a"].request.TaskID {
		t.Fatal(request)
	}
	collabEventually(t, func() bool { return assignedSnapshot(t, f).Assignments[0].Outcome != nil })
	decisions <- peerDecisionFor(proposal, "next-turn", "approve")
	peer := collabReceive(t, backend.started)
	if peer.request.Participant != "a" || peer.request.TaskID == ss["a"].request.TaskID {
		t.Fatal(peer)
	}
	if _, err := f.h.InterruptAssignment(context.Background(), "original", assignmentID); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	f.h.mu.Lock()
	same := original.task == target
	f.h.mu.Unlock()
	if !same {
		t.Fatal("peer replaced original control target")
	}
	select {
	case x := <-backend.requests:
		t.Fatal("interrupted peer instead", x)
	default:
	}
	f.control <- CollaborationControl{CancelWorkID: "original"}
	end := collabReceive(t, f.h.AssignedOutcomes())
	if !end.Work.Settled || len(f.team.Ledger().Entries()) != 3 {
		t.Fatal(end)
	}
}

func TestAssignedWorkFailedOriginalSubmissionClosesReady(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, nil)
	f.h.mu.Lock()
	lease := f.h.leases["a"]
	f.h.mu.Unlock()
	if err := f.h.Detach("a"); err != nil {
		t.Fatal(err)
	}
	a := &assignedAssignment{row: WorkAssignmentSnapshot{WorkAssignment: WorkAssignment{Participant: "a"}, AssignmentID: "original", Epoch: 1}, lease: lease, ready: make(chan struct{})}
	w := &collaborationWork{assigned: &assignedWorkRecord{assignments: []*assignedAssignment{a}}}
	f.h.mu.Lock()
	f.h.byID["not-accepted"] = w
	f.h.mu.Unlock()
	_, err := f.h.runNativeIntent(context.Background(), collaborationNativeIntent{kind: "assignment", assignment: a, lease: lease, correlation: Correlation{CollaborationID: f.h.ID(), WorkID: "not-accepted", Participant: "a"}, prompt: "rejected"})
	if !errors.Is(err, ErrAgentLeased) {
		t.Fatal(err)
	}
	collabDone(t, a.ready)
	f.h.mu.Lock()
	empty := a.task == nil && w.nativeActive == 0
	delete(f.h.byID, "not-accepted")
	f.h.mu.Unlock()
	if !empty || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("failed original submission invented a handle/accounting")
	}
}
func TestAssignedWorkRejectsInvalidPolicyTransitionsAndRevisionExhaustion(t *testing.T) {
	t.Parallel()

	for _, status := range []WorkStatus{WorkPending, "unknown"} {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()

			policy := func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
				return WorkStatusDecision{Revision: s.Revision, Status: status}, nil
			}
			f := newAssignedFixture(t, false, 2, policy, nil)
			ss := f.start(t, "invalid", false)
			if _, err := assignedReport(t, ss["a"], "completion", "one"); err != nil {
				t.Fatal(err)
			}
			if result := collabReceive(t, f.h.WorkStatusResults()); !errors.Is(result.Err, ErrWorkStatusStale) {
				t.Fatal(result)
			}
			if assignedSnapshot(t, f).Status != WorkPending {
				t.Fatal("illegal policy transition")
			}
		})
	}
	t.Run("revision_exhaustion", func(t *testing.T) {
		t.Parallel()

		f := newAssignedFixture(t, false, 2, rejectWorkPolicy, nil)
		ss := f.start(t, "exhausted", false)
		f.h.mu.Lock()
		f.h.byID["exhausted"].assigned.row.Revision = ^uint64(0)
		f.h.mu.Unlock()
		if _, err := assignedReport(t, ss["a"], "completion", "last"); !errors.Is(err, ErrWorkLimit) {
			t.Fatal(err)
		}
		collabDone(t, f.h.Done())
		end := assignedSnapshot(t, f)
		if end.Status != WorkCancelled || end.Revision != ^uint64(0) || !end.Settled {
			t.Fatal(end)
		}
	})
}

func TestAssignedWorkParticipantProjectionPreservesCompletedNativeErrors(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, mode := range participantProjectionErrorModes() {
			t.Run(fmt.Sprintf("%t/%s", prebound, mode), func(t *testing.T) {
				t.Parallel()

				observed := make(chan string, 64)
				var f *assignedFixture
				backend := backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
					response, err := toolSessionBackend(f.sessions).Run(ctx, r, emit)
					if err != nil || r.Participant != "a" {
						return response, err
					}
					cause := participantProjectionCause(mode)
					if mode == "reentrant" {
						return response, participantReentrantWrappedError{h: f.h, cause: cause, observed: observed}
					}
					return response, fmt.Errorf("private assigned native payload: %w", cause)
				})
				decisions := make(chan CoordinatorDecision, 8)
				policy := ParticipantOptions{MetadataVisibility: map[string]ParticipantVisibility{"status": {Participants: true, Coordinator: true}}}
				f = newAssignedFixture(t, prebound, 2, acceptWorkPolicy, func(o *CollaborationOptions) {
					o.Peers = &PeerOptions{Timeout: 5 * time.Second}
					o.Coordinator = &CoordinatorOptions{Decisions: decisions}
					o.Participants = &policy
				}, backend)
				ss := f.start(t, "native-projection", false)
				finishPeerSession(ss["a"])
				collabEventually(t, func() bool { return assignedSnapshot(t, f).Assignments[0].Outcome != nil })
				original := assignedSnapshot(t, f).Assignments[0]
				if original.Outcome.Result.TaskID != ss["a"].request.TaskID || !strings.Contains(original.Outcome.Err.Error(), "private") || ss["b"].ctx.Err() != nil {
					t.Fatal("original evidence or surviving task missing")
				}
				if assignedSnapshot(t, f).Status != WorkPending {
					t.Fatal("native error finalized aggregate")
				}
				_, err := participantExecute(ss["b"], map[string]any{"action": "propose", "key": "surviving-assignee", "revision": f.h.Snapshot().Coordinator.Revision, "effects": CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "b", Set: map[string]string{"status": "visible-assigned-status"}}}}})
				if err != nil {
					t.Fatal(err)
				}
				request := collabReceive(t, f.h.CoordinatorRequests())
				checkRequest := func(r CoordinatorRequest) {
					t.Helper()
					if r.Work.Correlation != ss["b"].request.Correlation || r.Work.State != string(WorkPending) || len(r.Work.Assignments) != 2 {
						t.Fatal("aggregate projection missing", r.Work)
					}
					a := r.Work.Assignments[0]
					if a.AgentID != ss["a"].request.AgentID || a.AssignmentID != original.AssignmentID || a.Outcome == nil || a.Outcome.Result.TaskID != ss["a"].request.TaskID {
						t.Fatal("individual outcome attribution lost")
					}
					assertParticipantProjectionMatches(t, mode, a.Outcome.Err, original.Outcome.Err)
					assertNoParticipantText(t, r, "private assigned native payload", "private validator payload", "private-provider", "private-message")
				}
				checkRequest(request)
				request.Work.Assignments[0].Responsibility = "tampered"
				if assignedSnapshot(t, f).Assignments[0].Responsibility != "implement" {
					t.Fatal("request aliased assignment state")
				}
				decision := coordinatorDecisionFor(request, "record-status", "update")
				decision.Effects = request.Effects
				decisions <- decision
				if result := coordinatorResultFor(t, f.h, decision.ID); !result.Applied {
					t.Fatal(result.Err)
				}
				// Historical requests are projected with current visibility, not their
				// creation-time policy. Native errors remain classified in both views.
				if err := f.h.SetParticipantPolicy(ParticipantOptions{}); err != nil {
					t.Fatal(err)
				}
				coordinator, err := f.h.CoordinatorView()
				if err != nil {
					t.Fatal(err)
				}
				for _, view := range []ParticipantView{coordinator, participantDiscover(t, ss["b"])} {
					found := false
					for _, row := range view.Records {
						if row.Request.ID == request.ID {
							checkRequest(row.Request)
							found = true
						}
					}
					if !found {
						t.Fatal("projected history missing")
					}
					assertNoParticipantText(t, view, "visible-assigned-status", "private")
				}
				host := f.h.Snapshot()
				if !strings.Contains(host.Coordinator.Records[0].Request.Work.Assignments[0].Outcome.Err.Error(), "private") {
					t.Fatal("privileged request lost raw error")
				}
				finishPeerSession(ss["b"])
				collabEventually(t, func() bool { return assignedSnapshot(t, f).Assignments[1].Outcome != nil })
				f.proposals <- WorkStatusProposal{WorkID: "native-projection", Key: "approved", Kind: "completion", Content: "host evidence", Revision: assignedSnapshot(t, f).Revision}
				if result := collabReceive(t, f.h.WorkStatusResults()); result.Err != nil || result.State != "committed" {
					t.Fatal(result)
				}
				outcome := collabReceive(t, f.h.AssignedOutcomes())
				assertParticipantProjectionMatches(t, mode, outcome.Work.Assignments[0].Outcome.Err, original.Outcome.Err)
				if outcome.Work.Status != WorkCompleted || !strings.Contains(outcome.Work.Assignments[0].Outcome.Err.Error(), "private") || len(f.team.Ledger().Entries()) != 2 {
					t.Fatal("aggregate lost native evidence or duplicated accounting")
				}
				if mode == "reentrant" {
					select {
					case <-observed:
					default:
						t.Fatal("error hooks not exercised")
					}
				}
			})
		}
	}
}

func TestAssignedWorkPolicyErrorReceiptsRetainSafeClassification(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, mode := range append(participantProjectionErrorModes(), "work-errors") {
			t.Run(fmt.Sprintf("%t/%s", prebound, mode), func(t *testing.T) {
				t.Parallel()

				var f *assignedFixture
				observed := make(chan string, 64)
				cause := func() error {
					if mode == "work-errors" {
						return errors.Join(ErrWorkStatusPolicy, ErrWorkStatusStale, ErrWorkReportConflict)
					}
					return participantProjectionCause(mode)
				}()
				policy := func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					if mode == "reentrant" {
						return WorkStatusDecision{}, participantReentrantWrappedError{h: f.h, cause: cause, observed: observed}
					}
					reason := "private policy decision"
					if mode == "deadline" {
						reason = strings.Repeat("x", (16<<10)+1)
					}
					return WorkStatusDecision{Revision: s.Revision, Reason: reason}, fmt.Errorf("private policy error: %w", cause)
				}
				f = newAssignedFixture(t, prebound, 2, policy, nil)
				ss := f.start(t, "policy-errors", false)
				v := assignedView(t, ss["a"])
				input := map[string]any{"action": "completion", "assignmentId": v.AssignmentID, "epoch": v.Epoch, "revision": v.Revision, "key": "same-report", "content": "completion claim"}
				out, err := assignedTool(t, ss["a"], "work", input)
				if err != nil {
					t.Fatal(err)
				}
				first := out.(WorkStatusResult)
				host := collabReceive(t, f.h.WorkStatusResults())
				if host.State != "rejected" || !strings.Contains(host.Err.Error(), "private") {
					t.Fatal("privileged policy result lost")
				}
				out, err = assignedTool(t, ss["a"], "work", input)
				if err != nil {
					t.Fatal(err)
				}
				retry := out.(WorkStatusResult)
				if retry.ReportID != first.ReportID || retry.State != "rejected" || retry.Decision != (WorkStatusDecision{}) {
					t.Fatal("retry changed identity or leaked decision")
				}
				if mode == "work-errors" {
					for _, target := range []error{ErrWorkStatusPolicy, ErrWorkStatusStale, ErrWorkReportConflict} {
						if !errors.Is(retry.Err, target) {
							t.Fatal("W1 classification lost", target)
						}
					}
				} else {
					assertParticipantProjectionMatches(t, mode, retry.Err, cause)
				}
				assertNoParticipantText(t, retry, "private")
				if assignedSnapshot(t, f).Status != WorkPending || len(assignedSnapshot(t, f).Reports) != 1 || len(assignedSnapshot(t, f).Results) != 1 {
					t.Fatal("retry changed authority/history")
				}
				if mode == "reentrant" {
					select {
					case <-observed:
					default:
						t.Fatal("policy error hooks not exercised")
					}
				}
			})
		}
	}
}

func TestAssignedWorkParticipantPolicyChangeInvalidatesStatusReadSet(t *testing.T) {
	t.Parallel()

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	policy := func(ctx context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
		close(entered)
		select {
		case <-release:
			return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
		case <-ctx.Done():
			return WorkStatusDecision{}, ctx.Err()
		}
	}
	decisions := make(chan CoordinatorDecision, 1)
	f := newAssignedFixture(t, false, 2, policy, func(o *CollaborationOptions) {
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{Decisions: decisions}
		o.Participants = &ParticipantOptions{}
	})
	ss := f.start(t, "participant-read-set", false)
	if _, err := assignedReport(t, ss["a"], "completion", "before-policy-change"); err != nil {
		t.Fatal(err)
	}
	collabDone(t, entered)
	before := assignedSnapshot(t, f).RoomRevision
	if err := f.h.SetParticipantPolicy(ParticipantOptions{MetadataVisibility: map[string]ParticipantVisibility{"status": {Coordinator: true}}}); err != nil {
		t.Fatal(err)
	}
	if assignedSnapshot(t, f).RoomRevision == before {
		t.Fatal("participant policy revision missing from read set")
	}
	unblock()
	if result := collabReceive(t, f.h.WorkStatusResults()); !errors.Is(result.Err, ErrWorkStatusStale) || result.State != "rejected" {
		t.Fatal(result)
	}
	if assignedSnapshot(t, f).Status != WorkPending {
		t.Fatal("stale policy completed work")
	}
}

// Emit at the first supported Backend.Run point, before publishing the test
// session. The SDK has already remembered the exact task's admitted origin;
// original TaskHandle publication is a separate caller-side scheduling boundary.
type assignedOriginalChildBackend struct{ *peerChildBackend }

func (b *assignedOriginalChildBackend) Run(ctx context.Context, r Request, emit func(Event)) (Response, error) {
	b.push(r.AgentID, NativeChild{Correlation: r.Correlation, AgentID: r.AgentID, TaskID: r.TaskID, ChildID: "early-" + r.TaskID, OriginKnown: true, AncestryKnown: true, State: NativeChildRunning, Accounting: NativeChildParentAggregate})
	return b.peerChildBackend.Run(ctx, r, emit)
}

func TestAssignedWorkOriginalNativeChildEventsKeepExactOrigin(t *testing.T) {
	t.Parallel()

	b := &assignedOriginalChildBackend{peerChildBackend: &peerChildBackend{childBackend: newChildBackend()}}
	f := newAssignedFixture(t, true, 2, rejectWorkPolicy, nil, b)
	b.sessions = f.sessions
	processed := make(map[string]bool)
	waitProcessed := func(id string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		for !processed[id] {
			select {
			case <-ctx.Done():
				t.Fatal("assigned child processing acknowledgement deadline", id)
			case e := <-f.observed:
				var v NativeChildEvent
				if e.Type == EventNativeChild && json.Unmarshal(e.Data, &v) == nil && v.Child != nil {
					processed[v.Child.ChildID] = true
				}
			}
		}
	}
	drain := func() []Event {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		events, err := drainPeerChildEvents(ctx, f.h.Events())
		if err != nil {
			t.Fatal("assigned child output drain deadline", err)
		}
		return events
	}
	check := func(e Event, owner string, child NativeChild) {
		t.Helper()
		var v NativeChildEvent
		if json.Unmarshal(e.Data, &v) != nil || v.Child == nil || e.AgentID != owner || e.TaskID != child.TaskID || e.Correlation != child.Correlation || v.Child.AgentID != child.AgentID || v.Child.TaskID != child.TaskID || v.Child.Correlation != child.Correlation || v.Child.ChildID != child.ChildID {
			t.Fatal("assigned child attribution changed", e, v)
		}
	}
	child := func(s collaborationToolSession, id string) NativeChild {
		return NativeChild{Correlation: s.request.Correlation, AgentID: s.request.AgentID, TaskID: s.request.TaskID, ChildID: id, OriginKnown: true, AncestryKnown: true, State: NativeChildRunning, Accounting: NativeChildParentAggregate}
	}
	checkEarly := func(ss map[string]collaborationToolSession) {
		t.Helper()
		want := make(map[string]NativeChild)
		for _, s := range ss {
			id := "early-" + s.request.TaskID
			waitProcessed(id)
			want[id] = child(s, id)
		}
		events := drain()
		if len(events) != len(want) {
			t.Fatalf("early original assigned child events missing: got=%d want=%d", len(events), len(want))
		}
		for _, e := range events {
			var v NativeChildEvent
			if json.Unmarshal(e.Data, &v) != nil || v.Child == nil {
				t.Fatal(e)
			}
			c, ok := want[v.Child.ChildID]
			if !ok {
				t.Fatal("unexpected early child", v)
			}
			check(e, c.AgentID, c)
			delete(want, v.Child.ChildID)
		}
		if len(want) != 0 {
			t.Fatal("early child origins omitted", want)
		}
	}
	push := func(owner string, c NativeChild, want bool) {
		t.Helper()
		before := f.h.Snapshot().AssignedWork
		ledger := len(f.team.Ledger().Entries())
		b.push(owner, c)
		// The lifetime worker invokes OnEvent only after the collaboration filter.
		// This acknowledgement makes both accepted and rejected output assertions
		// meaningful, even when the original native turn has already returned.
		waitProcessed(c.ChildID)
		events := drain()
		if want {
			if len(events) != 1 {
				t.Fatalf("original assigned child %s missing: got=%d", c.ChildID, len(events))
			}
			check(events[0], owner, c)
		} else if len(events) != 0 {
			t.Fatal("unowned assigned child reached collaboration", events)
		}
		if !reflect.DeepEqual(before, f.h.Snapshot().AssignedWork) || ledger != len(f.team.Ledger().Entries()) {
			t.Fatal("child observation mutated work status, reports or accounting")
		}
	}
	ss := f.start(t, "assigned-child", false)
	checkEarly(ss)
	push(ss["a"].request.AgentID, child(ss["a"], "running-original"), true)
	wrong := child(ss["a"], "wrong-task")
	wrong.TaskID = ss["b"].request.TaskID
	push(ss["a"].request.AgentID, wrong, false)
	wrong = child(ss["a"], "unknown-task")
	wrong.TaskID = "unsubmitted-task"
	push(ss["a"].request.AgentID, wrong, false)
	wrong = child(ss["a"], "unknown-work")
	wrong.WorkID = "unadmitted-work"
	push(ss["a"].request.AgentID, wrong, false)
	wrong = child(ss["a"], "wrong-participant")
	wrong.Participant = "b"
	push(ss["a"].request.AgentID, wrong, false)
	wrong = child(ss["a"], "unknown-participant")
	wrong.Participant = "unattached-alias"
	push(ss["a"].request.AgentID, wrong, false)
	wrong = child(ss["a"], "unknown-origin")
	wrong.TaskID = ""
	wrong.Correlation = Correlation{}
	wrong.OriginKnown = false
	push(ss["a"].request.AgentID, wrong, false)
	push(ss["b"].request.AgentID, child(ss["a"], "wrong-instance"), false)
	finishPeerSession(ss["a"])
	finishPeerSession(ss["b"])
	collabEventually(t, func() bool {
		s := assignedSnapshot(t, f)
		return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
	})
	if s := assignedSnapshot(t, f); s.Status != WorkPending || s.Settled || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal("native child observation finalized pending aggregate", s)
	}
	push(ss["a"].request.AgentID, child(ss["a"], "late-original"), true)
	if err := f.h.Detach("a"); !errors.Is(err, ErrAgentBusy) {
		t.Fatal("pending assignment detached", err)
	}
	f.control <- CollaborationControl{CancelWorkID: "assigned-child"}
	collabReceive(t, f.h.AssignedOutcomes())
	if err := f.h.Detach("a"); err != nil {
		t.Fatal(err)
	}
	push(ss["a"].request.AgentID, child(ss["a"], "detached-original"), false)
	attachTest(t, f.h, "a", f.agents[0])
	push(ss["a"].request.AgentID, child(ss["a"], "stale-reattached-original"), false)
	if err := f.h.Detach("a"); err != nil {
		t.Fatal(err)
	}
	replacement, err := f.team.Start(f.h.context, "a")
	if err != nil {
		t.Fatal(err)
	}
	f.agents = append(f.agents, replacement)
	attachTest(t, f.h, "a", replacement)
	push(ss["a"].request.AgentID, child(ss["a"], "replaced-original"), false)
	wrong = child(ss["a"], "replacement-forged-old-task")
	wrong.AgentID = replacement.Status().AgentID
	push(wrong.AgentID, wrong, false)
	fresh := f.start(t, "replacement-child", false)
	checkEarly(fresh)
	wrong = child(fresh["a"], "wrong-known-work")
	wrong.WorkID = "assigned-child"
	push(fresh["a"].request.AgentID, wrong, false)
	push(fresh["a"].request.AgentID, child(fresh["a"], "replacement-original-positive"), true)
	finishPeerSession(fresh["a"])
	finishPeerSession(fresh["b"])
	collabEventually(t, func() bool {
		s := f.h.Snapshot().AssignedWork[1]
		return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
	})
	push(fresh["a"].request.AgentID, child(fresh["a"], "late-replacement-original"), true)
	f.control <- CollaborationControl{CancelWorkID: "replacement-child"}
	collabReceive(t, f.h.AssignedOutcomes())
	close(f.input)
	collabDone(t, f.h.Done())
	if len(f.team.Ledger().Entries()) != 4 {
		t.Fatal("child observation added accepted-task accounting")
	}
	for _, s := range f.h.Snapshot().AssignedWork {
		if len(s.Reports) != 0 || len(s.Results) != 0 || !s.Settled || s.Status != WorkCancelled {
			t.Fatal("observation gained work authority", s)
		}
	}
	if _, ok := <-f.h.AssignedOutcomes(); ok {
		t.Fatal("child observation duplicated aggregate outcome")
	}
}
