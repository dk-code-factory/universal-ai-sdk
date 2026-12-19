package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func deliveryWork(t *testing.T, h *Collaboration, id string) WorkDeliveryRecord {
	t.Helper()
	for _, w := range h.Snapshot().Delivery.Work {
		if w.WorkID == id {
			return w
		}
	}
	t.Fatalf("missing delivery %s", id)
	return WorkDeliveryRecord{}
}
func TestWorkDeliveryFIFOAdmissionOrderAndPendingCancellation(t *testing.T) {
	t.Parallel()

	started := make(chan Request, 16)
	release := make(chan struct{}, 16)
	o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		started <- r
		select {
		case <-release:
			return Response{Text: r.WorkID, Accounting: testAccounting()}, nil
		case <-ctx.Done():
			return Response{Text: "partial"}, ctx.Err()
		}
	}))
	defer runtime.KeepAlive(a)
	input := make(chan Work, 16)
	control := make(chan CollaborationControl, 2)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, Control: control, MaxPending: 12, Delivery: &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}})
	attachTest(t, h, "p", a)
	input <- Work{ID: "first", Goal: "first", Assignee: "p"}
	collabReceive(t, h.Admissions())
	first := collabReceive(t, started)
	var producers sync.WaitGroup
	for i := 0; i < 6; i++ {
		producers.Add(1)
		go func(i int) {
			defer producers.Done()
			input <- Work{ID: fmt.Sprintf("w%d", i), Goal: "next", Assignee: "p"}
		}(i)
	}
	producers.Wait()
	order := []string{"first"}
	for i := 0; i < 6; i++ {
		r := collabReceive(t, h.Admissions())
		if !r.Admitted {
			t.Fatal(r)
		}
		order = append(order, r.WorkID)
	}
	control <- CollaborationControl{CancelWorkID: order[2]}
	canceled := collabReceive(t, h.Outcomes())
	if canceled.WorkID != order[2] || canceled.State != "cancelled" || canceled.Outcome.Result.TaskID != "" {
		t.Fatal(canceled)
	}
	if d := deliveryWork(t, h, order[2]); d.ActivationSequence != 0 || d.Announcements[0].Accepted {
		t.Fatal(d)
	}
	if first.WorkID != "first" || h.Snapshot().Delivery.Active != 1 {
		t.Fatal(first, h.Snapshot().Delivery)
	}
	for i, id := range order {
		if i == 2 {
			continue
		}
		if i > 0 {
			r := collabReceive(t, started)
			if r.WorkID != id {
				t.Fatal("FIFO differs from committed admissions", r, id)
			}
		}
		release <- struct{}{}
		out := collabReceive(t, h.Outcomes())
		if out.WorkID != id {
			t.Fatal(out, id)
		}
	}
	close(input)
	collabDone(t, h.Done())
	d := h.Snapshot().Delivery
	if d.Active != 0 || d.Pending != 0 || d.OutstandingIntents != 0 || len(o.Ledger().Entries()) != 6 {
		t.Fatal(d, o.Ledger().Entries())
	}
	for i, w := range d.Work {
		if w.AdmissionSequence != uint64(i+1) || !w.Settled {
			t.Fatal(w)
		}
	}
}

func TestWorkDeliveryFIFOHostTerminalAndActualSettlement(t *testing.T) {
	t.Parallel()

	started := make(chan Request, 8)
	held := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	f := newAssignedFixture(t, false, 2, acceptWorkPolicy, func(o *CollaborationOptions) { o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryFIFO} }, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		started <- r
		if r.WorkID == "first" && r.Participant == "b" {
			<-ctx.Done()
			held <- struct{}{}
			select {
			case <-release:
			case <-time.After(2 * time.Second):
				return Response{}, errors.New("test release timed out")
			}
			return Response{Text: "real partial"}, ctx.Err()
		}
		return Response{Text: "native answer", Accounting: testAccounting()}, nil
	}))
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	f.input <- assignedInput("first", false)
	collabReceive(t, f.h.AssignedAdmissions())
	collabReceive(t, started)
	collabReceive(t, started)
	collabEventually(t, func() bool { s := f.h.Snapshot().AssignedWork[0]; return s.Assignments[0].Outcome != nil })
	second := AssignedWork{ID: "second", Goal: "next", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "next"}}}
	f.input <- second
	collabReceive(t, f.h.AssignedAdmissions())
	before := f.h.Snapshot()
	if before.AssignedWork[0].Status != WorkPending || before.Delivery.Active != 1 || before.Delivery.Pending != 1 || deliveryWork(t, f.h, "second").Announcements[0].Accepted {
		t.Fatal(before)
	}
	f.proposals <- WorkStatusProposal{WorkID: "first", Key: "finish", Kind: "completion", Content: "host accepts", Revision: before.AssignedWork[0].Revision}
	collabReceive(t, held)
	collabEventually(t, func() bool { return f.h.Snapshot().AssignedWork[0].Status == WorkCompleted })
	if s := f.h.Snapshot(); s.AssignedWork[0].Settled || s.Delivery.Active != 1 || deliveryWork(t, f.h, "second").ActivationSequence != 0 {
		t.Fatal(s)
	}
	once.Do(func() { close(release) })
	out := collabReceive(t, f.h.AssignedOutcomes())
	if out.Work.Status != WorkCompleted || !out.Work.Settled || out.Work.Assignments[1].Outcome.Result.Text != "real partial" || out.Work.Assignments[1].Outcome.Result.Cost.EstimatedUSD != nil {
		t.Fatal(out)
	}
	if r := collabReceive(t, started); r.WorkID != "second" {
		t.Fatal(r)
	}
	f.control <- CollaborationControl{CancelWorkID: "second"}
	collabReceive(t, f.h.AssignedOutcomes())
	close(f.input)
	collabDone(t, f.h.Done())
	entries := f.team.Ledger().Entries()
	if len(entries) != 3 {
		t.Fatal(entries)
	}
	seen := map[string]bool{}
	for _, e := range entries {
		if e.TaskID == "" || seen[e.TaskID] {
			t.Fatal(entries)
		}
		seen[e.TaskID] = true
	}
}

func TestWorkDeliveryOverlapLimitAndFairNativeIntents(t *testing.T) {
	t.Parallel()

	started := make(chan Request, 16)
	release := make(chan struct{}, 16)
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) { o.Delivery = &WorkDeliveryOptions{MaxActive: 2} }, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		started <- r
		select {
		case <-release:
			return Response{Text: r.WorkID, Accounting: testAccounting()}, nil
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
	}))
	for _, id := range []string{"a-work", "b-work", "pending"} {
		f.input <- AssignedWork{ID: id, Goal: id, Assignments: []WorkAssignment{{Participant: "a", Responsibility: "do it"}}}
		collabReceive(t, f.h.AssignedAdmissions())
	}
	if r := collabReceive(t, started); r.WorkID != "a-work" {
		t.Fatal(r)
	}
	s := f.h.Snapshot().Delivery
	if s.Active != 2 || s.Pending != 1 || deliveryWork(t, f.h, "pending").ActivationSequence != 0 {
		t.Fatal(s)
	}
	release <- struct{}{}
	if r := collabReceive(t, started); r.WorkID != "b-work" {
		t.Fatal(r)
	}
	// Enqueue a ready backlog for both active WorkIDs while B's turn is held.
	// This is the shared C2/C3 intent boundary; each turn uses actual accounting.
	f.h.mu.Lock()
	lease := f.h.leases["a"]
	var requests []*collaborationIntentRequest
	for _, id := range []string{"a-work", "a-work", "a-work", "b-work", "b-work"} {
		requests = append(requests, f.h.enqueueNativeIntentLocked(f.h.byID[id].assigned.execution, collaborationNativeIntent{kind: "peer", lease: lease, correlation: Correlation{CollaborationID: f.h.id, WorkID: id, Participant: "a"}, prompt: "authorized follow-up", event: f.h.emit}, -1))
	}
	f.h.mu.Unlock()
	for _, id := range []string{"a-work", "b-work", "a-work", "b-work", "a-work"} {
		if st := f.agents[0].Status(); st.Queued+st.Running+st.Finalizing > 1 {
			t.Fatal("instance queue flooded", st)
		}
		release <- struct{}{}
		r := collabReceive(t, started)
		if r.WorkID != id {
			t.Fatal("round robin", r, id)
		}
	}
	release <- struct{}{}
	for _, r := range requests {
		collabDone(t, r.done)
	}
	if d := f.h.Snapshot().Delivery; d.Active != 2 || d.Pending != 1 {
		t.Fatal("native answers released work tokens", d)
	}
	f.control <- CollaborationControl{CancelWorkID: "a-work"}
	collabReceive(t, f.h.AssignedOutcomes())
	if r := collabReceive(t, started); r.WorkID != "pending" {
		t.Fatal(r)
	}
	release <- struct{}{}
	f.control <- CollaborationControl{CancelWorkID: "b-work"}
	f.control <- CollaborationControl{CancelWorkID: "pending"}
	collabReceive(t, f.h.AssignedOutcomes())
	collabReceive(t, f.h.AssignedOutcomes())
	close(f.input)
	collabDone(t, f.h.Done())
	if len(f.team.Ledger().Entries()) != 8 {
		t.Fatal(f.team.Ledger().Entries())
	}
}

func TestWorkDeliveryQueuedAcceptanceBeforeReentrantCallback(t *testing.T) {
	t.Parallel()

	var h *Collaboration
	seen := make(chan WorkAnnouncement, 1)
	_, a := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		return Response{Accounting: testAccounting()}, nil
	}), func(e Event) {
		if e.Type == "task.queued" {
			s := h.Snapshot()
			seen <- s.Delivery.Work[0].Announcements[0]
		}
	})
	defer runtime.KeepAlive(a)
	input := make(chan Work, 1)
	h = newCollaborationTest(t, CollaborationOptions{Work: input, Delivery: &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}})
	attachTest(t, h, "p", a)
	input <- Work{ID: "accepted", Goal: "original", Assignee: "p"}
	collabReceive(t, h.Admissions())
	a1 := collabReceive(t, seen)
	if !a1.Accepted || a1.TaskID == "" || a1.WorkID != "accepted" || a1.AgentID != a.Status().AgentID || a1.Content != "original" {
		t.Fatal(a1)
	}
	close(input)
	collabDone(t, h.Done())
}

func TestWorkDeliveryBoundsAndSequenceExhaustion(t *testing.T) {
	t.Parallel()

	for _, d := range []WorkDeliveryOptions{{Mode: "invalid"}, {Mode: WorkDeliveryFIFO, MaxActive: 2}, {MaxActive: -1}, {MaxIntents: -1}, {MaxIntentBytes: -1}, {MaxActive: 33}} {
		if h, err := NewCollaboration(context.Background(), CollaborationOptions{Delivery: &d}); err == nil {
			_ = h.Close()
			t.Fatal(d)
		}
	}
	_, a := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		t.Error("exhausted sequence ran")
		return Response{}, nil
	}))
	defer runtime.KeepAlive(a)
	input := make(chan Work, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input})
	attachTest(t, h, "p", a)
	h.mu.Lock()
	h.deliverySequence = ^uint64(0)
	h.mu.Unlock()
	input <- Work{ID: "limit", Goal: "bounded", Assignee: "p"}
	if r := collabReceive(t, h.Admissions()); r.Admitted || !errors.Is(r.Err, ErrWorkLimit) {
		t.Fatal(r)
	}
	close(input)
	collabDone(t, h.Done())
}

func TestWorkDeliveryExplicitOverlapReportsKeepExactWork(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := newAssignedFixture(t, prebound, 1, rejectWorkPolicy, func(o *CollaborationOptions) { o.Delivery = &WorkDeliveryOptions{MaxActive: 2} })
			for _, id := range []string{"one", "two"} {
				f.input <- AssignedWork{ID: id, Goal: id, Assignments: []WorkAssignment{{Participant: "a", Responsibility: id}}}
				collabReceive(t, f.h.AssignedAdmissions())
			}
			first := collabReceive(t, f.sessions)
			v := assignedView(t, first)
			if _, err := assignedReport(t, first, "progress", "same-key"); err != nil {
				t.Fatal(err)
			}
			collabReceive(t, f.h.WorkStatusResults())
			close(first.finish)
			second := collabReceive(t, f.sessions)
			if second.request.WorkID == first.request.WorkID {
				t.Fatal(second)
			}
			if _, err := assignedTool(t, second, "work", map[string]any{"action": "completion", "assignmentId": v.AssignmentID, "epoch": v.Epoch, "revision": v.Revision, "key": "forged", "content": "wrong work"}); err == nil {
				t.Fatal(err)
			}
			if _, err := assignedTool(t, second, "work", map[string]any{"action": "progress", "revision": v.Revision, "key": "missing", "content": "missing identity"}); err == nil {
				t.Fatal("missing assignment accepted")
			}
			if _, err := assignedReport(t, second, "completion", "same-key"); err != nil {
				t.Fatal(err)
			}
			collabReceive(t, f.h.WorkStatusResults())
			for _, w := range f.h.Snapshot().AssignedWork {
				if len(w.Reports) != 1 || w.Reports[0].WorkID != w.WorkID || w.Reports[0].AgentID != second.request.AgentID || w.Status != WorkPending {
					t.Fatal(w)
				}
			}
			close(second.finish)
			for _, id := range []string{"one", "two"} {
				f.control <- CollaborationControl{CancelWorkID: id}
				collabReceive(t, f.h.AssignedOutcomes())
			}
			close(f.input)
			collabDone(t, f.h.Done())
		})
	}
}

func TestWorkDeliveryExplicitOverlapPeerFallbackAndRepair(t *testing.T) {
	t.Parallel()

	var decisions chan CoordinatorDecision
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.Delivery = &WorkDeliveryOptions{}
		o.Peers = &PeerOptions{Timeout: 5 * time.Second}
		decisions = make(chan CoordinatorDecision, 8)
		o.Coordinator = &CoordinatorOptions{Decisions: decisions}
	})
	f.input <- AssignedWork{ID: "repair", Goal: "go", Assignments: []WorkAssignment{{Participant: "a", Responsibility: "author"}}}
	collabReceive(t, f.h.AssignedAdmissions())
	source := collabReceive(t, f.sessions)
	if _, err := assignedTool(t, source, "peer", map[string]any{"action": "propose", "key": "root", "content": "draft", "recipients": []string{"b"}}); err != nil {
		t.Fatal(err)
	}
	root := collabReceive(t, f.h.CoordinatorRequests())
	close(source.finish)
	collabEventually(t, func() bool { return assignedSnapshot(t, f).Assignments[0].Outcome != nil })
	d := coordinatorDecisionFor(root, "revise", "revise")
	d.Guidance = "add evidence"
	decisions <- d
	if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
		t.Fatal(r)
	}
	repair := collabReceive(t, f.sessions)
	var delivery PeerDelivery
	if err := json.Unmarshal([]byte(repair.request.Prompt), &delivery); err != nil || delivery.Repair == nil || delivery.Content != "add evidence" || repair.request.WorkID != "repair" {
		t.Fatal(delivery, err)
	}
	if _, err := assignedTool(t, repair, "coordinate", map[string]any{"action": "repair", "key": "fixed", "request": delivery.Repair.RequestID, "content": "repaired", "recipients": []string{"b"}}); err != nil {
		t.Fatal(err)
	}
	child := collabReceive(t, f.h.CoordinatorRequests())
	decisions <- coordinatorDecisionFor(child, "accept", "accept")
	if r := coordinatorResultFor(t, f.h, "accept"); !r.Applied {
		t.Fatal(r)
	}
	// A receipt returned while the only native permit is held by the repair.
	if st := f.team.Status(); st.Running != 1 {
		t.Fatal(st)
	}
	close(repair.finish)
	target := collabReceive(t, f.sessions)
	if target.request.Participant != "b" || target.request.WorkID != "repair" || target.request.TaskID == source.request.TaskID {
		t.Fatal(target)
	}
	close(target.finish)
	peerRouteSnapshot(t, f.h, child.Proposal.ProposalID, true)
	snapshot := assignedSnapshot(t, f)
	if snapshot.Status != WorkPending || snapshot.Assignments[0].TaskID != source.request.TaskID || snapshot.Assignments[0].Outcome.Result.TaskID != source.request.TaskID {
		t.Fatal(snapshot)
	}
	f.control <- CollaborationControl{CancelWorkID: "repair"}
	collabReceive(t, f.h.AssignedOutcomes())
	close(f.input)
	collabDone(t, f.h.Done())
	if len(f.team.Ledger().Entries()) != 3 {
		t.Fatal(f.team.Ledger().Entries())
	}
}

func TestWorkDeliveryExplicitOverlapInterruptKeepsOriginalTask(t *testing.T) {
	t.Parallel()

	backend := newInterruptBackend()
	decisions := make(chan PeerDecision, 4)
	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.Delivery = &WorkDeliveryOptions{}
		o.Peers = &PeerOptions{Decisions: decisions}
	}, backend)
	f.input <- assignedInput("original", false)
	collabReceive(t, f.h.AssignedAdmissions())
	sessions := map[string]*interruptSession{}
	for i := 0; i < 2; i++ {
		s := collabReceive(t, backend.started)
		sessions[s.request.Participant] = s
	}
	source := collaborationToolSession{ctx: sessions["b"].ctx, request: sessions["b"].request}
	if _, err := assignedTool(t, source, "peer", map[string]any{"action": "propose", "key": "next", "content": "follow-up", "recipients": []string{"a"}}); err != nil {
		t.Fatal(err)
	}
	p := collabReceive(t, f.h.PeerProposals())
	snapshot := assignedSnapshot(t, f)
	interrupted, err := f.h.InterruptAssignment(context.Background(), "original", snapshot.Assignments[0].AssignmentID)
	if err != nil || interrupted.TaskID != sessions["a"].request.TaskID {
		t.Fatal(interrupted, err)
	}
	collabReceive(t, backend.requests)
	collabEventually(t, func() bool { return assignedSnapshot(t, f).Assignments[0].Outcome != nil })
	decisions <- peerDecisionFor(p, "next", "approve")
	next := collabReceive(t, backend.started)
	if next.request.TaskID == interrupted.TaskID || next.request.WorkID != "original" || next.request.Participant != "a" {
		t.Fatal(next)
	}
	if _, err := f.h.InterruptAssignment(context.Background(), "original", snapshot.Assignments[0].AssignmentID); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	f.control <- CollaborationControl{CancelWorkID: "original"}
	collabReceive(t, f.h.AssignedOutcomes())
	close(f.input)
	collabDone(t, f.h.Done())
	if len(f.team.Ledger().Entries()) != 3 {
		t.Fatal(f.team.Ledger().Entries())
	}
}

func TestWorkDeliveryExplicitReadyCancelAndAcceptedNoModelAccounting(t *testing.T) {
	t.Parallel()

	var h *Collaboration
	started := make(chan Request, 4)
	acceptanceContext, cancelAcceptance := context.WithCancel(context.Background())
	defer cancelAcceptance()
	observed := make(chan Event, 4)
	o, teamCtx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &SpendingLimit{LimitUSD: 100, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: ReserveUnknownCost}}, Agents: map[string]AgentConfig{"a": {Provider: Codex, Tools: []Tool{collaborationTestTool(t)}}}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		started <- r
		<-ctx.Done()
		return Response{Text: "actual partial"}, ctx.Err()
	}), OnEvent: func(e Event) {
		if e.Type == "task.queued" && e.WorkID == "accepted-cancel" {
			cancelAcceptance()
			_ = h.Snapshot()
			observed <- e
		}
	}})
	a, err := o.Start(teamCtx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(a)
	input := make(chan Work, 4)
	control := make(chan CollaborationControl, 4)
	h = newCollaborationTest(t, CollaborationOptions{Work: input, Control: control, Delivery: &WorkDeliveryOptions{MaxActive: 3}})
	attachTest(t, h, "p", a)
	input <- Work{ID: "running", Goal: "running", Assignee: "p"}
	collabReceive(t, h.Admissions())
	collabReceive(t, started)
	readyCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	input <- Work{ID: "ready", Goal: "ready", Assignee: "p", Context: readyCtx}
	collabReceive(t, h.Admissions())
	collabEventually(t, func() bool { return h.Snapshot().Delivery.ReadyIntents == 1 })
	cancel()
	out := collabReceive(t, h.Outcomes())
	if out.WorkID != "ready" || out.Outcome.Result.TaskID != "" {
		t.Fatal(out)
	}
	control <- CollaborationControl{CancelWorkID: "running"}
	out = collabReceive(t, h.Outcomes())
	if out.Outcome.Result.Text != "actual partial" || out.Outcome.Result.Cost.EstimatedUSD != nil {
		t.Fatal(out)
	}
	input <- Work{ID: "accepted-cancel", Goal: "cancel at acceptance", Assignee: "p", Context: acceptanceContext}
	collabReceive(t, h.Admissions())
	e := collabReceive(t, observed)
	out = collabReceive(t, h.Outcomes())
	if out.WorkID != "accepted-cancel" || out.Outcome.Result.TaskID != e.TaskID {
		t.Fatal(out, e)
	}
	close(input)
	collabDone(t, h.Done())
	entries := o.Ledger().Entries()
	if len(entries) != 2 {
		t.Fatal(entries)
	}
	for _, entry := range entries {
		if entry.WorkID == "accepted-cancel" && (entry.EstimatedUSD == nil || *entry.EstimatedUSD != 0) {
			t.Fatal("accepted canceled task must be actual known no-model", entry)
		}
	}
	select {
	case r := <-started:
		t.Fatal("canceled work executed", r)
	default:
	}
}

func TestWorkDeliveryProviderBlockedInstanceDoesNotHoldGlobalSlot(t *testing.T) {
	t.Parallel()

	started := make(chan Request, 4)
	release := map[string]chan struct{}{"holding": make(chan struct{}), "blocked": make(chan struct{}), "other": make(chan struct{})}
	bridge := mustBridge(t, CollaborationPeerOperation())
	o, ctx := workloadTeam(t, Options{Concurrency: 2, ProviderConcurrency: map[Provider]int{Codex: 1}, Agents: map[string]AgentConfig{"codex": {Provider: Codex, Tools: []Tool{bridge.Tool()}}, "claude": {Provider: Claude, Tools: []Tool{bridge.Tool()}}}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		started <- r
		select {
		case <-release[r.WorkID]:
			return Response{Accounting: testAccounting()}, nil
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
	})})
	input := make(chan Work, 4)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, Delivery: &WorkDeliveryOptions{MaxActive: 3}})
	var owners []*Agent
	defer func() { runtime.KeepAlive(owners) }()
	for _, p := range []string{"holding", "blocked", "other"} {
		name := "codex"
		if p == "other" {
			name = "claude"
		}
		a, err := o.Start(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		owners = append(owners, a)
		if err := bridge.Bind(h, p, a); err != nil {
			t.Fatal(err)
		}
		if err := h.Attach(p, a); err != nil {
			t.Fatal(err)
		}
	}
	input <- Work{ID: "holding", Goal: "hold provider", Assignee: "holding"}
	collabReceive(t, h.Admissions())
	collabReceive(t, started)
	input <- Work{ID: "blocked", Goal: "same provider", Assignee: "blocked"}
	collabReceive(t, h.Admissions())
	collabEventually(t, func() bool { return owners[1].Status().Queued == 1 })
	input <- Work{ID: "other", Goal: "independent provider", Assignee: "other"}
	collabReceive(t, h.Admissions())
	r := collabReceive(t, started)
	if r.WorkID != "other" {
		t.Fatal("blocked provider held a global slot", r)
	}
	close(release["other"])
	collabReceive(t, h.Outcomes())
	close(release["holding"])
	collabReceive(t, h.Outcomes())
	if r := collabReceive(t, started); r.WorkID != "blocked" {
		t.Fatal(r)
	}
	close(release["blocked"])
	collabReceive(t, h.Outcomes())
	close(input)
	collabDone(t, h.Done())
	if len(o.Ledger().Entries()) != 3 {
		t.Fatal(o.Ledger().Entries())
	}
}

func TestWorkDeliveryPendingBoundsOverflowAndExternalClosure(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"pending-bound", "output-overflow", "external-close", "intent-overflow"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			started := make(chan Request, 2)
			o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				started <- r
				<-ctx.Done()
				return Response{Text: "partial"}, ctx.Err()
			}))
			defer runtime.KeepAlive(a)
			input := make(chan Work, 4)
			control := make(chan CollaborationControl, 4)
			opts := CollaborationOptions{Work: input, Control: control, MaxPending: 1, Delivery: &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}}
			if mode == "output-overflow" {
				opts.AdmissionCapacity = 1
			}
			if mode == "intent-overflow" {
				opts.MaxPending = 2
				opts.Delivery = &WorkDeliveryOptions{MaxActive: 2, MaxIntents: 1}
			}
			h := newCollaborationTest(t, opts)
			attachTest(t, h, "p", a)
			input <- Work{ID: "running", Goal: "run", Assignee: "p"}
			if mode != "output-overflow" {
				collabReceive(t, h.Admissions())
			}
			collabReceive(t, started)
			input <- Work{ID: "pending", Goal: "pending", Assignee: "p"}
			if mode != "output-overflow" {
				if r := collabReceive(t, h.Admissions()); !r.Admitted {
					t.Fatal(r)
				}
			}
			switch mode {
			case "pending-bound":
				input <- Work{ID: "rejected", Goal: "full", Assignee: "p"}
				if r := collabReceive(t, h.Admissions()); r.Admitted || !errors.Is(r.Err, ErrWorkLimit) {
					t.Fatal(r)
				}
				if err := h.Detach("p"); !errors.Is(err, ErrAgentBusy) {
					t.Fatal(err)
				}
				control <- CollaborationControl{CancelWorkID: "pending"}
				control <- CollaborationControl{CancelWorkID: "running"}
			case "external-close":
				closed := make(chan error, 1)
				go func() { closed <- a.Close() }()
				collabReceive(t, closed)
			}
			close(input)
			collabDone(t, h.Done())
			snapshot := h.Snapshot()
			if len(snapshot.Work) != 2 || snapshot.Delivery.Active != 0 || snapshot.Delivery.OutstandingIntents != 0 || snapshot.Delivery.Pending != 0 {
				t.Fatal(snapshot)
			}
			for _, w := range snapshot.Work {
				if w.Outcome == nil || w.Outcome.State != "cancelled" {
					t.Fatal(w)
				}
			}
			if mode == "output-overflow" && !errors.Is(h.Err(), ErrCollaborationOverflow) {
				t.Fatal(h.Err())
			}
			if mode == "intent-overflow" && !errors.Is(h.Err(), ErrWorkLimit) {
				t.Fatal(h.Err())
			}
			if len(o.Ledger().Entries()) != 1 || snapshot.Work[0].Outcome.Outcome.Result.Text != "partial" || snapshot.Delivery.Work[1].Announcements[0].Accepted {
				t.Fatal(snapshot, o.Ledger().Entries())
			}
		})
	}
}

func TestWorkDeliveryFIFOLegacyRoutingHoldsTokenAfterNativeAnswer(t *testing.T) {
	t.Parallel()

	sessions := make(chan collaborationToolSession, 8)
	bridge := mustBridge(t, CollaborationPeerOperation())
	o, ctx := workloadTeam(t, Options{Concurrency: 1, Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: []Tool{bridge.Tool()}}}, Backend: toolSessionBackend(sessions)})
	input := make(chan Work, 4)
	decisions := make(chan PeerDecision, 4)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, Peers: &PeerOptions{Decisions: decisions}, Delivery: &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}})
	var owners []*Agent
	defer func() { runtime.KeepAlive(owners) }()
	for _, alias := range []string{"a", "b"} {
		a, err := o.Start(ctx, "same")
		if err != nil {
			t.Fatal(err)
		}
		owners = append(owners, a)
		if err := bridge.Bind(h, alias, a); err != nil {
			t.Fatal(err)
		}
		if err := h.Attach(alias, a); err != nil {
			t.Fatal(err)
		}
	}
	input <- Work{ID: "source", Goal: "source", Assignee: "a"}
	collabReceive(t, h.Admissions())
	source := collabReceive(t, sessions)
	peerPropose(t, source, "message", "b")
	p := collabReceive(t, h.PeerProposals())
	input <- Work{ID: "next", Goal: "next", Assignee: "b"}
	collabReceive(t, h.Admissions())
	close(source.finish)
	original := collabReceive(t, h.Outcomes())
	if original.WorkID != "source" || deliveryWork(t, h, "next").ActivationSequence != 0 || h.Snapshot().Delivery.Active != 1 {
		t.Fatal(original, h.Snapshot())
	}
	decisions <- peerDecisionFor(p, "approved", "approve")
	recipient := collabReceive(t, sessions)
	if recipient.request.WorkID != "source" || recipient.request.Participant != "b" {
		t.Fatal(recipient)
	}
	if deliveryWork(t, h, "next").ActivationSequence != 0 {
		t.Fatal("routing released FIFO token before settlement")
	}
	close(recipient.finish)
	next := collabReceive(t, sessions)
	if next.request.WorkID != "next" {
		t.Fatal(next)
	}
	close(next.finish)
	close(input)
	collabDone(t, h.Done())
	if len(o.Ledger().Entries()) != 3 || !deliveryWork(t, h, "source").Settled {
		t.Fatal(h.Snapshot(), o.Ledger().Entries())
	}
}

func TestWorkDeliveryNilLegacyLargeGoalCompatibility(t *testing.T) {
	t.Parallel()

	goal := strings.Repeat("x", (16<<20)+1)
	for _, configured := range []bool{false, true} {
		t.Run(fmt.Sprint(configured), func(t *testing.T) {
			t.Parallel()

			started := make(chan Request, 1)
			o, a := collaborationFixture(t, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
				started <- r
				return Response{Text: "large goal accepted", Accounting: testAccounting()}, nil
			}))
			defer runtime.KeepAlive(a)
			input := make(chan Work, 1)
			options := CollaborationOptions{Work: input}
			if configured {
				options.Delivery = &WorkDeliveryOptions{}
			}
			h := newCollaborationTest(t, options)
			attachTest(t, h, "p", a)
			input <- Work{ID: "large-goal", Goal: goal, Assignee: "p"}
			receipt := collabReceive(t, h.Admissions())
			if configured {
				if receipt.Admitted || !errors.Is(receipt.Err, ErrWorkLimit) {
					t.Fatalf("configured goal bound not enforced: admitted=%v err=%v", receipt.Admitted, receipt.Err)
				}
				close(input)
				collabDone(t, h.Done())
				if len(o.Ledger().Entries()) != 0 || len(h.Snapshot().Work) != 0 {
					t.Fatal("rejected configured goal retained work or accounting")
				}
				select {
				case <-started:
					t.Fatal("rejected configured goal executed")
				default:
				}
				return
			}
			if !receipt.Admitted {
				t.Fatalf("nil Delivery rejected valid legacy goal of %d bytes: %v", len(goal), receipt.Err)
			}
			actual := collabReceive(t, started)
			if actual.Prompt != goal || actual.Correlation != receipt.Correlation || actual.AgentID != a.Status().AgentID || actual.TaskID == "" {
				t.Fatalf("large legacy task lost content or attribution: prompt bytes=%d work=%s task=%s", len(actual.Prompt), actual.WorkID, actual.TaskID)
			}
			outcome := collabReceive(t, h.Outcomes())
			close(input)
			collabDone(t, h.Done())
			if outcome.State != "completed" || outcome.Outcome.Result.TaskID != actual.TaskID || outcome.Outcome.Result.Correlation != actual.Correlation || outcome.Outcome.Result.Text != "large goal accepted" {
				t.Fatal(outcome)
			}
			entries := o.Ledger().Entries()
			if len(entries) != 1 || entries[0].TaskID != actual.TaskID || entries[0].Correlation != actual.Correlation || entries[0].AgentID != actual.AgentID {
				t.Fatal("large legacy task accounting was not correlated once", entries)
			}
		})
	}
}

func TestWorkDeliveryLegacyQuotaWhileRoutePending(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"nil", "fifo", "overlap"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			sessions := make(chan collaborationToolSession, 8)
			bridge := mustBridge(t, CollaborationPeerOperation())
			o, ctx := workloadTeam(t, Options{Concurrency: 1, Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: []Tool{bridge.Tool()}}}, Backend: toolSessionBackend(sessions)})
			input := make(chan Work, 4)
			decisions := make(chan PeerDecision, 4)
			options := CollaborationOptions{Work: input, MaxPending: 1, Peers: &PeerOptions{Decisions: decisions}}
			if mode != "nil" {
				options.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryMode(mode), MaxActive: 1}
			}
			h := newCollaborationTest(t, options)
			var owners []*Agent
			defer func() { runtime.KeepAlive(owners) }()
			for _, alias := range []string{"a", "b"} {
				a, err := o.Start(ctx, "same")
				if err != nil {
					t.Fatal(err)
				}
				owners = append(owners, a)
				if err := bridge.Bind(h, alias, a); err != nil {
					t.Fatal(err)
				}
				if err := h.Attach(alias, a); err != nil {
					t.Fatal(err)
				}
			}
			input <- Work{ID: "source", Goal: "source", Assignee: "a"}
			collabReceive(t, h.Admissions())
			source := collabReceive(t, sessions)
			peerPropose(t, source, "pending-route", "b")
			proposal := collabReceive(t, h.PeerProposals())
			close(source.finish)
			original := collabReceive(t, h.Outcomes())
			if original.WorkID != "source" || original.State != "completed" || original.Outcome.Result.TaskID != source.request.TaskID {
				t.Fatal(original)
			}
			route := peerRouteSnapshot(t, h, proposal.ProposalID, false)
			if route.State != "pending" || deliveryWork(t, h, "source").Settled {
				t.Fatal("fixture did not retain actual pending routing", route)
			}
			input <- Work{ID: "next", Goal: "next", Assignee: "b"}
			admission := collabReceive(t, h.Admissions())
			if !admission.Admitted {
				t.Fatalf("%s Delivery rejected next legacy work after published native outcome with pending routing: %v", mode, admission.Err)
			}
			if mode == "nil" {
				next := collabReceive(t, sessions)
				if next.request.WorkID != "next" || next.request.TaskID == source.request.TaskID {
					t.Fatal(next)
				}
				if deliveryWork(t, h, "source").Settled {
					t.Fatal("next legacy activation discarded pending routing")
				}
				close(next.finish)
				collabReceive(t, h.Outcomes())
			} else {
				snapshot := h.Snapshot().Delivery
				if snapshot.Active != 1 || snapshot.Pending != 1 || deliveryWork(t, h, "next").ActivationSequence != 0 {
					t.Fatal("configured work did not retain full-settlement token", snapshot)
				}
				input <- Work{ID: "saturated", Goal: "saturated", Assignee: "b"}
				rejected := collabReceive(t, h.Admissions())
				if rejected.Admitted || !errors.Is(rejected.Err, ErrWorkLimit) {
					t.Fatal("configured pending bound did not saturate", rejected)
				}
			}
			// Closing intake must still wait for the original route's real task, even
			// though the nil-mode native admission quota has already been released.
			close(input)
			decisions <- peerDecisionFor(proposal, "approve", "approve")
			recipient := collabReceive(t, sessions)
			if recipient.request.WorkID != "source" || recipient.request.Participant != "b" {
				t.Fatal(recipient)
			}
			if deliveryWork(t, h, "source").Settled {
				t.Fatal("routing task was treated as already settled")
			}
			select {
			case <-h.Done():
				t.Fatal("completion discarded a live route")
			default:
			}
			close(recipient.finish)
			if mode != "nil" {
				next := collabReceive(t, sessions)
				if next.request.WorkID != "next" {
					t.Fatal(next)
				}
				close(next.finish)
				collabReceive(t, h.Outcomes())
			}
			collabDone(t, h.Done())
			snapshot := h.Snapshot()
			if snapshot.Delivery.Active != 0 || snapshot.Delivery.Pending != 0 || snapshot.Delivery.OutstandingIntents != 0 || len(snapshot.Work) != 2 {
				t.Fatal(snapshot.Delivery)
			}
			for _, work := range snapshot.Delivery.Work {
				if !work.Settled {
					t.Fatal(work)
				}
			}
			if len(o.Ledger().Entries()) != 3 {
				t.Fatal("native/route accounting not recorded once", o.Ledger().Entries())
			}
			h.mu.Lock()
			active, nativeActive := h.active, h.nativeActive
			h.mu.Unlock()
			if active != 0 || nativeActive != 0 {
				t.Fatal("full-settlement counters did not release exactly once", active, nativeActive)
			}
		})
	}
}

func TestWorkExternalCloseReconcilesRejectedIntent(t *testing.T) {
	t.Parallel()
	for _, closed := range []bool{false, true} {
		name, want := "live", "failed"
		if closed {
			name, want = "closed", "cancelled"
		}
		t.Run(name, func(t *testing.T) {
			leaseContext, closeLease := context.WithCancel(context.Background())
			defer closeLease()
			if closed {
				closeLease()
			}
			workContext, cancelWork := context.WithCancel(context.Background())
			defer cancelWork()
			// Delivery has rejected the original intent without native acceptance.
			intent := &collaborationIntentRequest{done: make(chan struct{}), err: ErrClosed}
			close(intent.done)
			work := &collaborationWork{context: workContext, cancel: cancelWork, initial: intent}
			lease := &collaborationLease{agent: &Agent{}, context: leaseContext}
			h := &Collaboration{outcomes: make(chan WorkOutcome, 1), wake: make(chan struct{}, 1)}
			h.execute(workContext, work, lease)
			outcome := collabReceive(t, h.Outcomes())
			if outcome.State != want || !errors.Is(outcome.Outcome.Err, ErrClosed) {
				t.Fatal(outcome)
			}
			if errors.Is(outcome.Outcome.Err, context.Canceled) != closed {
				t.Fatal("cancellation must retain actual lease closure", outcome)
			}
		})
	}
}
