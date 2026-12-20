package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func replacementFixture(t *testing.T, prebound bool) *assignedFixture {
	return newAssignedFixture(t, prebound, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{Decisions: nil, RequestCapacity: 32, ResultCapacity: 32}
		o.Participants = &ParticipantOptions{}
	})
}
func replacementCandidate(t *testing.T, f *assignedFixture, alias string, prebound bool) *Agent {
	t.Helper()
	var tools []Tool
	var err error
	bridge := mustBridge(t, RoomOperations()...)
	if prebound {
		tools, err = f.h.Tools(alias, RoomOperations()...)
	} else {
		tools = []Tool{bridge.Tool()}
	}
	if err != nil {
		t.Fatal(err)
	}
	team, err := New(Options{Backend: toolSessionBackend(f.sessions), Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: tools}}, Prices: testPrices()})
	if err != nil {
		t.Fatal(err)
	}
	a, err := team.Start(context.Background(), "same")
	if err != nil {
		_ = team.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		done := make(chan struct{})
		go func() { _ = team.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("candidate cleanup")
		}
	})
	if !prebound {
		if err := bridge.Bind(f.h, alias, a); err != nil {
			t.Fatal(err)
		}
	}
	f.agents = append(f.agents, a)
	return a
}
func replacementRequest(t *testing.T, h *Collaboration, id string) ReplacementRequest {
	t.Helper()
	r, err := h.ReplacementView("a")
	if err != nil {
		t.Fatal(err)
	}
	r.ID = id
	r.Profile = "host-profile"
	r.Reason = "host requested handoff"
	r.Material = HandoffMaterial{Summary: "untrusted summary", Artifacts: []HandoffArtifact{{ID: "patch", Reference: "https://invalid.test/no-fetch"}}}
	return r
}
func replacementApprove(t *testing.T, h *Collaboration, r ReplacementRecord) CoordinatorDecision {
	t.Helper()
	q := collabReceive(t, h.CoordinatorRequests())
	if q.Replacement == nil || q.Replacement.Digest != r.Preparation.Digest {
		t.Fatal(q)
	}
	d := CoordinatorDecision{ID: "decision-" + q.Proposal.ProposalID, RequestID: q.ID, ProposalID: q.Proposal.ProposalID, Kind: "replace", Revision: q.Revision}
	h.coordinatorDecision(d)
	return d
}
func replacementAwait(t *testing.T, h *Collaboration, id string, match func(ReplacementRecord) bool) ReplacementRecord {
	t.Helper()
	deadline := time.After(collabTestWait)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		for _, r := range h.ReplacementSnapshot() {
			if r.Preparation.Request.ID == id && match(r) {
				return r
			}
		}
		select {
		case <-deadline:
			t.Fatal("replacement wait", h.ReplacementSnapshot())
		case <-ticker.C:
		}
	}
}
func TestReplacementApprovalAndFactoryOwnership(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"reject", "nil", "error", "candidate_error", "success"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := replacementFixture(t, false)
			candidate := replacementCandidate(t, f, "a", false)
			var calls atomic.Int32
			err := f.h.EnableReplacements(ReplacementOptions{Factory: func(ctx context.Context, p ReplacementPreparation) (*Agent, error) {
				calls.Add(1)
				_ = f.h.Snapshot()
				switch mode {
				case "nil":
					return nil, nil
				case "error":
					return nil, errors.New("factory")
				case "candidate_error":
					return candidate, errors.New("candidate retained")
				}
				return candidate, nil
			}, Validate: func(ctx context.Context, c ReplacementCandidate) error {
				_ = f.h.Snapshot()
				if c.Agent != candidate || len(c.Catalog) == 0 {
					t.Error(c)
				}
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			req := replacementRequest(t, f.h, "first")
			rec, err := f.h.RequestReplacement(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 0 {
				t.Fatal("factory before approval")
			}
			if mode == "reject" {
				q := collabReceive(t, f.h.CoordinatorRequests())
				f.h.coordinatorDecision(CoordinatorDecision{ID: "deny\x00", RequestID: q.ID, ProposalID: req.ID, Kind: "reject", Revision: q.Revision})
				if !coordinatorResultFor(t, f.h, "deny\x00").Applied {
					t.Fatal("unjournaled decision compatibility changed")
				}
			} else {
				replacementApprove(t, f.h, rec)
			}
			done := replacementAwait(t, f.h, "first", func(r ReplacementRecord) bool { return r.State == "committed" || r.State == "rejected" })
			if (mode == "success") != done.Applied {
				t.Fatal(done)
			}
			if mode == "reject" && calls.Load() != 0 {
				t.Fatal(calls.Load())
			}
			a, _ := f.h.ReplacementAgent("first")
			if mode == "candidate_error" && a != candidate {
				t.Fatal("lost candidate")
			}
			duplicate, err := f.h.RequestReplacement(context.Background(), req)
			if err != nil || duplicate.Preparation.RequestID != rec.Preparation.RequestID {
				t.Fatal(duplicate, err)
			}
			req.Material.Summary = "changed"
			if _, err := f.h.RequestReplacement(context.Background(), req); !errors.Is(err, ErrPeerConflict) {
				t.Fatal(err)
			}
			if candidate.c.closed || f.agents[0].c.closed {
				t.Fatal("borrowed agent closed")
			}
		})
	}
}
func TestReplacementAllLiveWorkAndExplicitContinuation(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := replacementFixture(t, prebound)
			candidate := replacementCandidate(t, f, "a", prebound)
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			before := admitOwnershipWork(t, f, ownershipWork("one", "a"))
			oldSession := collabReceive(t, f.sessions)
			_ = admitOwnershipWork(t, f, ownershipWork("two", "a"))
			// Admission precedes activation. Wait for the queued announcement so
			// activation cannot invalidate the replacement's complete work read set.
			var queued WorkDeliveryRecord
			ready := false
			defer func() {
				if !ready {
					t.Logf("work two delivery before replacement: %+v", queued)
				}
			}()
			collabEventually(t, func() bool {
				for _, work := range f.h.Snapshot().Delivery.Work {
					if work.WorkID == "two" {
						queued = work
						ready = work.Phase == "active" && len(work.Announcements) == 1 && work.Announcements[0].State == "ready" && !work.Announcements[0].Accepted
						return ready
					}
				}
				return false
			})
			// Capture both the running work and the per-instance pending responsibility.

			req := replacementRequest(t, f.h, "all")
			if len(req.Assignments) != 2 {
				t.Fatal(req)
			}
			rec, err := f.h.RequestReplacement(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			replacementApprove(t, f.h, rec)
			done := replacementAwait(t, f.h, "all", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !done.Applied {
				t.Fatal(done)
			}
			snap := f.h.Snapshot()
			for _, w := range snap.AssignedWork {
				if w.Assignments[0].AgentID != candidate.c.id || w.Assignments[0].Epoch != 2 || len(w.History) != 1 || w.History[0].AgentID != oldSession.request.AgentID {
					t.Fatal(w)
				}
			}
			if len(snap.WorkOwnership.Fences) != 2 {
				t.Fatal(snap.WorkOwnership)
			}
			// Replacement never replays a goal. Reconciliation alone still does not run.
			assertNoOwnershipSession(t, f)
			if snap.WorkOwnership.Fences[0].PhysicalSettled {
				t.Fatal("logical transfer fabricated physical settlement")
			}
			close(oldSession.finish)
			deadline := time.After(3 * time.Second)
			for {
				snap = f.h.Snapshot()
				settled := true
				for _, fence := range snap.WorkOwnership.Fences {
					settled = settled && fence.PhysicalSettled
				}
				if settled {
					break
				}
				select {
				case <-deadline:
					t.Fatal("old physical settlement", snap)
				case <-time.After(time.Millisecond):
				}
			}
			w := findOwnershipWork(t, f.h, "one")
			fence := snap.WorkOwnership.Fences[0]
			tx := WorkTransaction{ID: "reconcile", Revision: snap.WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: "one", FenceID: fence.ID, Outcome: "abandoned", Reason: "host accepts uncertainty", Revision: w.Revision, FenceRevision: fence.Revision}}}
			if r, err := f.h.ApplyWorkTransaction(context.Background(), tx); err != nil || !r.Applied {
				t.Fatal(r, err)
			}
			assertNoOwnershipSession(t, f)
			w = findOwnershipWork(t, f.h, "one")
			applyOwnership(t, f.h, "fresh", ownershipChange(w, "continue", "a"))
			newSession := collabReceive(t, f.sessions)
			if newSession.request.AgentID != candidate.c.id || newSession.request.TaskID == oldSession.request.TaskID {
				t.Fatal(newSession.request)
			}
			if before.Assignments[0].Epoch != 1 || !reflect.DeepEqual(before.Assignments[0].AgentID, oldSession.request.AgentID) {
				t.Fatal("historical mutation")
			}
		})
	}
}

func TestReplacementCancellationRetainsWorkerAndLateCandidate(t *testing.T) {
	t.Parallel()

	f := replacementFixture(t, false)
	a := replacementCandidate(t, f, "a", false)
	entered, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	var calls atomic.Int32
	if err := f.h.EnableReplacements(ReplacementOptions{MaxWorkers: 1, Factory: func(ctx context.Context, p ReplacementPreparation) (*Agent, error) {
		calls.Add(1)
		close(entered)
		<-ctx.Done()
		<-release
		close(returned)
		return a, nil
	}, Validate: func(context.Context, ReplacementCandidate) error {
		t.Error("late candidate reached validator")
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	req := replacementRequest(t, f.h, "late")
	rec, err := f.h.RequestReplacement(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, rec)
	waitOwnershipSignal(t, entered)
	cancel()
	replacementAwait(t, f.h, "late", func(r ReplacementRecord) bool { return r.State == "cancelled" })
	f.h.mu.Lock()
	workers := f.h.coordinator.workers
	f.h.mu.Unlock()
	if workers != 1 {
		t.Fatal("released physical callback occupancy", workers)
	}
	if _, err := f.h.RequestReplacement(context.Background(), replacementRequest(t, f.h, "another")); !errors.Is(err, ErrAgentBusy) {
		t.Fatal(err)
	}
	close(release)
	waitOwnershipSignal(t, returned)
	replacementAwait(t, f.h, "late", func(r ReplacementRecord) bool { return r.FactoryReturned })
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		return f.h.coordinator.workers == 0
	})
	got, _ := f.h.ReplacementAgent("late")
	if got != a || a.c.closed || calls.Load() != 1 {
		t.Fatal("late candidate recovery", got, calls.Load())
	}
	if f.h.Snapshot().Participants[0].AgentID == a.c.id {
		t.Fatal("late commit")
	}
}
func TestReplacementReservationAndPolicyRace(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"message", "message_content", "fork", "supervisor", "attach", "bind", "policy", "close"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := replacementFixture(t, false)
			a := replacementCandidate(t, f, "a", false)
			entered, release := make(chan struct{}), make(chan struct{})
			t.Cleanup(func() {
				select {
				case <-release:
				default:
					close(release)
				}
			})
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return a, nil }, Validate: func(context.Context, ReplacementCandidate) error { close(entered); <-release; return nil }}); err != nil {
				t.Fatal(err)
			}
			req := replacementRequest(t, f.h, "reserved")
			rec, err := f.h.RequestReplacement(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			replacementApprove(t, f.h, rec)
			waitOwnershipSignal(t, entered)
			switch mode {
			case "message":
				if _, e := a.Message(context.Background(), "unrelated"); !errors.Is(e, ErrAgentBusy) {
					t.Fatal(e)
				}
			case "message_content":
				if _, e := a.MessageContent(context.Background(), ContentBlock{Type: ContentText, Text: "unrelated"}); !errors.Is(e, ErrAgentBusy) {
					t.Fatal(e)
				}
			case "fork":
				if _, _, e := a.c.team.Fork(context.Background(), a, NativeForkOptions{SourceAgentID: a.c.id}); !errors.Is(e, ErrAgentBusy) {
					t.Fatal(e)
				}
			case "supervisor":
				other, e := NewCollaboration(context.Background(), CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
				if e != nil {
					t.Fatal(e)
				}
				t.Cleanup(func() { _ = other.Close() })
				if e = other.AttachSupervisor("supervisor", a, SupervisorOptions{}); !errors.Is(e, ErrAgentBusy) {
					t.Fatal(e)
				}
			case "attach":
				if e := f.h.Attach("another", a); !errors.Is(e, ErrAgentBusy) {
					t.Fatal(e)
				}
			case "bind":
				b := mustBridge(t, RoomOperations()...)
				if e := b.Bind(f.h, "b", a); !errors.Is(e, ErrAgentBusy) {
					t.Fatal(e)
				}
			case "policy":
				if e := f.h.InvalidateCoordinatorPolicy(); e != nil {
					t.Fatal(e)
				}
			case "close":
				if e := a.Close(); e != nil {
					t.Fatal(e)
				}
			}
			close(release)
			done := replacementAwait(t, f.h, "reserved", func(r ReplacementRecord) bool { return r.State == "committed" || r.State == "rejected" })
			if (mode == "policy" || mode == "close") == done.Applied {
				t.Fatal(done)
			}
			a.c.mu.Lock()
			reserved := a.c.forkReserved
			a.c.mu.Unlock()
			if reserved {
				t.Fatal("leaked idle reservation")
			}
		})
	}
}

func TestReplacement500ActualTurnsPreserveSharedMoneyAndCount(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	input := make(chan Work, 1)
	h, err := NewCollaboration(ctx, CollaborationOptions{Work: input, MaxWork: 512, EventCapacity: 8192, WorkTimeout: 15 * time.Second, Limits: &CollaborationLimits{MaxNativeAttempts: 1, MaxTotalNativeAttempts: 500, MaxClaimRecords: 1024}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{RequestCapacity: 8, ResultCapacity: 8}})
	if err != nil {
		t.Fatal(err)
	}
	var team *Orchestrator
	t.Cleanup(func() {
		_ = h.Close()
		if team != nil {
			_ = team.Close()
		}
	})
	tools, err := h.Tools("a", RoomOperations()...)
	if err != nil {
		t.Fatal(err)
	}
	limit := SpendingLimit{LimitUSD: 500, ReservationUSD: 1, Valuation: ReportedValuation, UnknownCost: ReserveUnknownCost}
	var actual atomic.Int32
	team, err = New(Options{Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		actual.Add(1)
		return Response{Text: "actual native turn", Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(1)}}, nil
	}), Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: tools}}, SpendingLimits: &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"same": limit}}})
	if err != nil {
		t.Fatal(err)
	}
	old, err := team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	if old.Directory() == candidate.Directory() {
		t.Fatal("independent managed candidates shared workspace")
	}
	if err = h.Attach("a", old); err != nil {
		t.Fatal(err)
	}
	if err = h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		if i == 250 {
			// Outcomes publication precedes the core's delivery retirement. The
			// complete CAS readset must be captured after that actual transition,
			// rather than racing it or retrying a stale replacement view.
			collabEventually(t, func() bool {
				h.mu.Lock()
				defer h.mu.Unlock()
				last := h.byID["turn-249"]
				return last != nil && last.delivery.Settled && h.workSettledLocked(last) && h.active == 0 && h.nativeActive == 0 && h.callbackActive == 0
			})
			before := h.Snapshot().Limits.Accepted
			if before != 250 {
				t.Fatal("halfway accepted count", before)
			}
			eligibility, e := team.SpendingEligibility("same")
			if e != nil || eligibility.Run.KnownSpentUSD != 250 || eligibility.NamedAgent.KnownSpentUSD != 250 {
				t.Fatal(eligibility, e)
			}
			req := replacementRequest(t, h, "halfway")
			rec, e := h.RequestReplacement(ctx, req)
			if e != nil {
				t.Fatal(e)
			}
			replacementApprove(t, h, rec)
			done := replacementAwait(t, h, "halfway", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !done.Applied || h.Snapshot().Limits.Accepted != before {
				t.Fatal(done)
			}
			if len(team.Ledger().Entries()) != 250 {
				t.Fatal("factory/replacement created money row")
			}
		}
		input <- Work{ID: fmt.Sprintf("turn-%03d", i), Assignee: "a", Goal: "fresh explicit work"}
		if a := collabReceive(t, h.Admissions()); !a.Admitted {
			t.Fatal(i, a)
		}
		outcome := collabReceive(t, h.Outcomes())
		if outcome.Outcome.Err != nil {
			t.Fatal(i, outcome)
		}
		if (i < 250) != (outcome.AgentID == old.c.id) {
			t.Fatal("wrong physical cost owner", i, outcome)
		}
	}
	if actual.Load() != 500 || h.Snapshot().Limits.Accepted != 500 {
		t.Fatal(actual.Load(), h.Snapshot().Limits)
	}
	summary := team.Ledger().Summary("same")
	if summary.Tasks != 500 || summary.KnownReportedUSD != 500 {
		t.Fatal(summary)
	}
	seen := map[string]bool{}
	for _, row := range team.Ledger().Entries() {
		if seen[row.TaskID] || row.TaskID == "" || row.RunID != team.RunID() || row.Agent != "same" {
			t.Fatal(row)
		}
		seen[row.TaskID] = true
	}
	allowance, err := team.SpendingEligibility("same")
	if err != nil || allowance.Eligible || allowance.Run.AvailableUSD != 0 || allowance.NamedAgent.AvailableUSD != 0 {
		t.Fatal(allowance, err)
	}
	input <- Work{ID: "turn-501", Assignee: "a", Goal: "must not reset quota"}
	refused := collabReceive(t, h.Admissions())
	if refused.Admitted {
		last := collabReceive(t, h.Outcomes())
		if !errors.Is(last.Outcome.Err, ErrCollaborationLimit) {
			t.Fatal(last)
		}
	} else if !errors.Is(refused.Err, ErrBudgetExhausted) {
		t.Fatal(refused)
	}
	if actual.Load() != 500 || len(team.Ledger().Entries()) != 500 {
		t.Fatal("501st task crossed actual native/accounting boundary")
	}
	close(input)
	select {
	case <-h.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if old.c.closed || candidate.c.closed {
		t.Fatal("collaboration closed borrowed agent")
	}
}
