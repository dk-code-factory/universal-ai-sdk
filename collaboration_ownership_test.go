package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func ownershipOptions(o *CollaborationOptions) {
	o.WorkOwnership = &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}
}
func ownershipWork(id, alias string) AssignedWork {
	return AssignedWork{ID: id, Goal: "bounded responsibility", Assignments: []WorkAssignment{{Participant: alias, Responsibility: "implement"}}}
}
func admitOwnershipWork(t *testing.T, f *assignedFixture, w AssignedWork) AssignedWorkSnapshot {
	t.Helper()
	f.input <- w
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	return findOwnershipWork(t, f.h, w.ID)
}
func findOwnershipWork(t *testing.T, h *Collaboration, id string) AssignedWorkSnapshot {
	t.Helper()
	for _, w := range h.Snapshot().AssignedWork {
		if w.WorkID == id {
			return w
		}
	}
	t.Fatal("missing work", id)
	return AssignedWorkSnapshot{}
}
func applyOwnership(t *testing.T, h *Collaboration, id string, changes ...WorkOwnershipChange) WorkTransactionResult {
	t.Helper()
	tx := WorkTransaction{ID: id, Revision: h.Snapshot().WorkOwnership.Revision, Ownership: changes}
	r, err := h.ApplyWorkTransaction(context.Background(), tx)
	if err != nil || !r.Applied {
		t.Fatal(r, err)
	}
	return r
}
func ownershipChange(w AssignedWorkSnapshot, kind, alias string) WorkOwnershipChange {
	a := w.Assignments[0]
	return WorkOwnershipChange{WorkID: w.WorkID, AssignmentID: a.AssignmentID, Kind: kind, Participant: alias, Content: "fresh host instruction", Revision: w.Revision, Epoch: a.Epoch}
}
func assertNoOwnershipSession(t *testing.T, f *assignedFixture) {
	t.Helper()
	select {
	case s := <-f.sessions:
		t.Fatal("unexpected execution", s.request.WorkID, s.request.Participant)
	default:
	}
}

func TestWorkOwnershipConcurrentClaimsAndRetainedRetry(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := newAssignedFixture(t, prebound, 1, rejectWorkPolicy, ownershipOptions)
			w := ownershipWork("claimable", "")
			w.Assignments[0].Claimable = true
			w.Assignments[0].Candidates = []string{"a", "b"}
			before := admitOwnershipWork(t, f, w)
			if before.Assignments[0].AgentID != "" || f.h.Snapshot().Delivery.Active != 0 {
				t.Fatal(before, f.h.Snapshot().Delivery)
			}
			revision := f.h.Snapshot().WorkOwnership.Revision
			results := make(chan WorkTransactionResult, 2)
			var wg sync.WaitGroup
			for _, alias := range []string{"a", "b"} {
				wg.Add(1)
				go func(alias string) {
					defer wg.Done()
					r, _ := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "claim-" + alias, Revision: revision, Ownership: []WorkOwnershipChange{ownershipChange(before, "claim", alias)}})
					results <- r
				}(alias)
			}
			joined := make(chan struct{})
			go func() { wg.Wait(); close(joined) }()
			waitOwnershipSignal(t, joined)
			close(results)
			wins := 0
			var winner WorkTransactionResult
			for r := range results {
				if r.Applied {
					wins++
					winner = r
				} else if !errors.Is(r.Err, ErrWorkOwnership) {
					t.Fatal(r)
				}
			}
			if wins != 1 {
				t.Fatal(wins)
			}
			s := collabReceive(t, f.sessions)
			current := findOwnershipWork(t, f.h, w.ID)
			if current.Assignments[0].Epoch != 2 || current.Assignments[0].Participant != s.request.Participant || len(current.History) != 1 || current.History[0].Epoch != 1 {
				t.Fatal(current)
			}
			duplicate, err := f.h.ApplyWorkTransaction(context.Background(), winner.Transaction)
			if err != nil || !duplicate.Applied || duplicate.ID != winner.ID || winner.ID == "" {
				t.Fatal(duplicate, err)
			}
			changed := winner.Transaction
			changed.Ownership = append([]WorkOwnershipChange(nil), changed.Ownership...)
			changed.Ownership[0].Content = "changed"
			if _, err := f.h.ApplyWorkTransaction(context.Background(), changed); !errors.Is(err, ErrWorkOwnership) {
				t.Fatal(err)
			}
			assertNoOwnershipSession(t, f)
			f.control <- CollaborationControl{CancelWorkID: w.ID}
			out := collabReceive(t, f.h.AssignedOutcomes())
			if !out.Work.Settled || out.Work.Status != WorkCancelled {
				t.Fatal(out)
			}
			if len(f.team.Ledger().Entries()) != 1 {
				t.Fatal(f.team.Ledger().Entries())
			}
		})
	}
}
func TestWorkOwnershipUnownedCancellationAndAdmissionRollback(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, ownershipOptions)
	w := ownershipWork("unowned", "")
	w.Assignments[0].Claimable = true
	w.Assignments[0].Candidates = []string{"a"}
	admitOwnershipWork(t, f, w)
	f.control <- CollaborationControl{CancelWorkID: w.ID}
	if out := collabReceive(t, f.h.AssignedOutcomes()); !out.Work.Settled || out.Work.Status != WorkCancelled {
		t.Fatal(out)
	}
	if len(f.team.Ledger().Entries()) != 0 {
		t.Fatal(f.team.Ledger().Entries())
	}
	bad := ownershipWork("bad", "missing")
	bad.Dependencies = []WorkDependency{{Prerequisite: "forward"}}
	f.input <- bad
	if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted || r.Err == nil {
		t.Fatal(r)
	}
	if len(f.h.Snapshot().WorkOwnership.Dependencies) != 0 {
		t.Fatal("rejected admission published graph")
	}
	assertNoOwnershipSession(t, f)
}
func TestWorkDependenciesPublicCyclesFIFOAndPhysicalSettlement(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			sessions := make(chan collaborationToolSession, 8)
			backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				s := collaborationToolSession{ctx, r, make(chan struct{})}
				sessions <- s
				select {
				case <-s.finish:
					return Response{Text: "done", Accounting: testAccounting()}, nil
				case <-ctx.Done():
					if r.WorkID == "prerequisite" {
						<-release
					}
					return Response{Text: "partial"}, ctx.Err()
				}
			})
			f := newAssignedFixture(t, prebound, 1, acceptWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}
			}, backend)
			dependent := ownershipWork("dependent", "a")
			dependent.Dependencies = []WorkDependency{{Prerequisite: "prerequisite"}}
			admitOwnershipWork(t, f, dependent)
			if d := f.h.Snapshot().Delivery; d.Active != 0 || d.OutstandingIntents != 0 {
				t.Fatal(d)
			}
			cycle := ownershipWork("prerequisite", "a")
			cycle.Dependencies = []WorkDependency{{Prerequisite: "dependent"}}
			f.input <- cycle
			if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted || !errors.Is(r.Err, ErrWorkDependency) {
				t.Fatal(r)
			}
			self := ownershipWork("self", "a")
			self.Dependencies = []WorkDependency{{Prerequisite: "self"}}
			f.input <- self
			if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted || !errors.Is(r.Err, ErrWorkDependency) {
				t.Fatal(r)
			}
			admitOwnershipWork(t, f, ownershipWork("prerequisite", "a"))
			s := collabReceive(t, sessions)
			if s.request.WorkID != "prerequisite" {
				t.Fatal(s.request.WorkID)
			}
			if _, err := assignedReport(t, s, "completion", "done"); err != nil {
				t.Fatal(err)
			}
			if r := collabReceive(t, f.h.WorkStatusResults()); r.State != "committed" {
				t.Fatal(r)
			}
			p := findOwnershipWork(t, f.h, "prerequisite")
			if p.Settled || p.Status != WorkCompleted {
				t.Fatal(p)
			}
			select {
			case other := <-sessions:
				t.Fatal("activated before actual settlement", other.request.WorkID)
			default:
			}
			once.Do(func() { close(release) })
			next := collabReceive(t, sessions)
			if next.request.WorkID != "dependent" {
				t.Fatal(next.request.WorkID)
			}
			if d := f.h.Snapshot().Delivery; d.Work[0].ActivationSequence <= d.Work[1].ActivationSequence {
				t.Fatal(d)
			}
			f.control <- CollaborationControl{CancelWorkID: "dependent"}
			collabReceive(t, f.h.AssignedOutcomes())
			collabReceive(t, f.h.AssignedOutcomes())
			if len(f.team.Ledger().Entries()) != 2 {
				t.Fatal(f.team.Ledger().Entries())
			}
		})
	}
}
func TestWorkDependenciesConditionsFailureCancellationAndMissingDeadline(t *testing.T) {
	t.Parallel()

	for _, status := range []WorkStatus{WorkFailed, WorkCancelled} {
		for _, satisfy := range []bool{false, true} {
			t.Run(fmt.Sprint(status, satisfy), func(t *testing.T) {
				t.Parallel()

				policy := func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					return WorkStatusDecision{Revision: s.Revision, Status: status}, nil
				}
				f := newAssignedFixture(t, false, 1, policy, func(o *CollaborationOptions) {
					ownershipOptions(o)
					o.Delivery = &WorkDeliveryOptions{Mode: WorkDeliveryFIFO}
				})
				d := ownershipWork("dependent", "a")
				mask := WorkDependencyCompleted
				if satisfy {
					if status == WorkFailed {
						mask = WorkDependencyFailed
					} else {
						mask = WorkDependencyCancelled
					}
				}
				d.Dependencies = []WorkDependency{{Prerequisite: "pre", Condition: mask}}
				admitOwnershipWork(t, f, d)
				admitOwnershipWork(t, f, ownershipWork("pre", "a"))
				s := collabReceive(t, f.sessions)
				if _, err := assignedReport(t, s, "completion", "finish"); err != nil {
					t.Fatal(err)
				}
				collabReceive(t, f.h.WorkStatusResults())
				if satisfy {
					next := collabReceive(t, f.sessions)
					if next.request.WorkID != "dependent" {
						t.Fatal(next.request)
					}
					f.control <- CollaborationControl{CancelWorkID: "dependent"}
				}
				collabReceive(t, f.h.AssignedOutcomes())
				collabReceive(t, f.h.AssignedOutcomes())
				if got := findOwnershipWork(t, f.h, "dependent"); !got.Settled || got.Status != WorkCancelled {
					t.Fatal(got)
				}
				if !satisfy {
					assertNoOwnershipSession(t, f)
				}
			})
		}
	}
	clock, clockErr := NewManualCollaborationClock(time.Now())
	if clockErr != nil {
		t.Fatal(clockErr)
	}
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) { ownershipOptions(o); o.Limits = &CollaborationLimits{Clock: clock} })
	d := ownershipWork("missing", "a")
	d.Dependencies = []WorkDependency{{Prerequisite: "never-admitted"}}
	admitOwnershipWork(t, f, d)
	if err := clock.Advance(8 * time.Second); err != nil {
		t.Fatal(err)
	}
	if out := collabReceive(t, f.h.AssignedOutcomes()); out.Work.Status != WorkCancelled || !out.Work.Settled {
		t.Fatal(out)
	}
	if len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("missing node executed")
	}
}

func TestWorkOwnershipQueuedInvalidationAndHistoricalReports(t *testing.T) {
	t.Parallel()

	for _, limits := range []bool{false, true} {
		t.Run(fmt.Sprint(limits), func(t *testing.T) {
			t.Parallel()

			f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				if limits {
					o.Limits = &CollaborationLimits{MaxNativeAttempts: 8}
				}
			})
			admitOwnershipWork(t, f, ownershipWork("blocker", "a"))
			blocker := collabReceive(t, f.sessions)
			admitOwnershipWork(t, f, ownershipWork("queued", "a"))
			collabEventually(t, func() bool { return f.h.Snapshot().Delivery.ReadyIntents == 1 })
			w := findOwnershipWork(t, f.h, "queued")
			applyOwnership(t, f.h, "move-ready", ownershipChange(w, "reassign", "b"))
			next := collabReceive(t, f.sessions)
			if next.request.WorkID != "queued" || next.request.Participant != "b" {
				t.Fatal(next.request)
			}
			collabEventually(t, func() bool {
				w = findOwnershipWork(t, f.h, "queued")
				return len(w.History) == 1 && w.History[0].Outcome != nil
			})
			if w.History[0].TaskID != "" || w.History[0].Outcome.Result.TaskID != "" || len(f.h.Snapshot().WorkOwnership.Fences) != 0 {
				t.Fatal(w, f.h.Snapshot().WorkOwnership)
			}
			if _, err := assignedReport(t, next, "progress", "same-key"); err != nil {
				t.Fatal(err)
			}
			collabReceive(t, f.h.WorkStatusResults())
			w = findOwnershipWork(t, f.h, "queued")
			if len(w.Reports) != 1 || w.Reports[0].Epoch != 2 || w.Reports[0].TaskID != next.request.TaskID {
				t.Fatal(w)
			}
			f.control <- CollaborationControl{CancelWorkID: "queued"}
			f.control <- CollaborationControl{CancelWorkID: "blocker"}
			collabReceive(t, f.h.AssignedOutcomes())
			collabReceive(t, f.h.AssignedOutcomes())
			if len(f.team.Ledger().Entries()) != 2 {
				t.Fatal(f.team.Ledger().Entries())
			}
			_ = blocker
		})
	}
}
func TestWorkOwnershipRunningUncertaintyExactReconciliationAndNoReplay(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			sessions := make(chan collaborationToolSession, 8)
			backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				s := collaborationToolSession{ctx, r, make(chan struct{})}
				sessions <- s
				select {
				case <-s.finish:
				case <-ctx.Done():
				}
				if r.Participant == "a" {
					<-release
					return Response{Text: "old partial"}, ctx.Err()
				}
				return Response{Text: "new", Accounting: testAccounting()}, ctx.Err()
			})
			f := newAssignedFixture(t, prebound, 2, rejectWorkPolicy, ownershipOptions, backend)
			admitOwnershipWork(t, f, ownershipWork("running", "a"))
			old := collabReceive(t, sessions)
			if _, err := assignedReport(t, old, "progress", "2:retained-key"); err != nil {
				t.Fatal(err)
			}
			collabReceive(t, f.h.WorkStatusResults())
			w := findOwnershipWork(t, f.h, "running")
			oldReport := w.Reports[0]
			applyOwnership(t, f.h, "move-running", ownershipChange(w, "reassign", "b"))
			snapshot := f.h.Snapshot()
			if len(snapshot.WorkOwnership.Fences) != 1 {
				t.Fatal(snapshot.WorkOwnership)
			}
			fence := snapshot.WorkOwnership.Fences[0]
			if fence.PhysicalSettled || fence.Reconciled || len(fence.TaskIDs) != 1 || fence.TaskIDs[0] != old.request.TaskID {
				t.Fatal(fence)
			}
			if _, err := assignedTool(t, old, "work", map[string]any{"action": "inspect", "assignmentId": oldReport.AssignmentID, "epoch": oldReport.Epoch}); !errors.Is(err, ErrWorkStatusStale) {
				t.Fatal("old mutation survived", err)
			}
			w = findOwnershipWork(t, f.h, "running")
			tx := WorkTransaction{ID: "too-early", Revision: snapshot.WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(w, "continue", "b")}}
			if _, err := f.h.ApplyWorkTransaction(context.Background(), tx); !errors.Is(err, ErrWorkUnresolved) {
				t.Fatal(err)
			}
			// Host disposition alone does not settle the old native obligation.
			tx = WorkTransaction{ID: "resolve", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "external resource fenced by host"}}}
			if _, err := f.h.ApplyWorkTransaction(context.Background(), tx); err != nil {
				t.Fatal(err)
			}
			select {
			case s := <-sessions:
				t.Fatal("automatic replay", s.request)
			default:
			}
			close(old.finish)
			once.Do(func() { close(release) })
			collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
			w = findOwnershipWork(t, f.h, "running")
			if len(w.History) != 1 || w.History[0].Outcome.Result.Text != "old partial" || w.History[0].TaskID != old.request.TaskID || w.Reports[0] != oldReport {
				t.Fatal(w)
			}
			applyOwnership(t, f.h, "fresh-continuation", ownershipChange(w, "continue", "b"))
			next := collabReceive(t, sessions)
			if next.request.Participant != "b" || next.request.TaskID == old.request.TaskID {
				t.Fatal(next.request)
			}
			if _, err := assignedReport(t, next, "progress", "retained-key"); err != nil {
				t.Fatal(err)
			}
			collabReceive(t, f.h.WorkStatusResults())
			w = findOwnershipWork(t, f.h, "running")
			if len(w.Reports) != 2 || w.Reports[1].Epoch != 2 {
				t.Fatal(w)
			}
			f.control <- CollaborationControl{CancelWorkID: w.WorkID}
			out := collabReceive(t, f.h.AssignedOutcomes())
			if !out.Work.Settled {
				t.Fatal(out)
			}
			entries := f.team.Ledger().Entries()
			if len(entries) != 2 || entries[0].TaskID == entries[1].TaskID {
				t.Fatal(entries)
			}
		})
	}
}

func TestWorkOwnershipStaleFullReadSetAndCooperativeShutdown(t *testing.T) {
	t.Parallel()

	for _, change := range []string{"work", "graph", "grant", "policy", "membership"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			var h *Collaboration
			f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Peers = &PeerOptions{}
				o.Coordinator = &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}
				o.WorkOwnership.Validate = func(ctx context.Context, tx WorkTransaction, _ WorkOwnershipSnapshot) error {
					if tx.ID == "slow" {
						if h.Snapshot().ID == "" {
							return errors.New("missing")
						}
						close(entered)
						select {
						case <-release:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return nil
				}
			})
			h = f.h
			admitOwnershipWork(t, f, ownershipWork("stale", "a"))
			session := collabReceive(t, f.sessions)
			w := findOwnershipWork(t, f.h, "stale")
			tx := WorkTransaction{ID: "slow", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(w, "reassign", "b")}}
			result := make(chan error, 1)
			go func() { _, err := f.h.ApplyWorkTransaction(context.Background(), tx); result <- err }()
			waitOwnershipSignal(t, entered)
			switch change {
			case "work":
				if _, err := assignedReport(t, session, "progress", "new"); err != nil {
					t.Fatal(err)
				}
				collabReceive(t, f.h.WorkStatusResults())
			case "graph":
				r := WorkTransaction{ID: "graph", Revision: f.h.Snapshot().WorkOwnership.Revision, Dependencies: []WorkDependency{{Dependent: "future", Prerequisite: "unknown"}}}
				if _, err := f.h.ApplyWorkTransaction(context.Background(), r); err != nil {
					t.Fatal(err)
				}
			case "grant":
				if err := f.h.SetToolGrants("b", "work", "peer"); err != nil {
					t.Fatal(err)
				}
			case "policy":
				if err := f.h.InvalidateCoordinatorPolicy(); err != nil {
					t.Fatal(err)
				}
			case "membership":
				if err := f.h.Detach("supervisor"); err != nil {
					t.Fatal(err)
				}
			}
			once.Do(func() { close(release) })
			if err := collabReceive(t, result); !errors.Is(err, ErrWorkOwnership) {
				t.Fatal(err)
			}
			after := findOwnershipWork(t, f.h, "stale")
			if after.Assignments[0].Epoch != 1 || len(after.History) != 0 || len(f.h.Snapshot().WorkOwnership.Fences) != 0 {
				t.Fatal(after)
			}
		})
	}
	// Close cancels real validation and waits for its return without requiring a reader.
	entered := make(chan struct{})
	var calls atomic.Int32
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.WorkOwnership.Validate = func(ctx context.Context, _ WorkTransaction, _ WorkOwnershipSnapshot) error {
			calls.Add(1)
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		}
	})
	w := ownershipWork("idle", "")
	w.Assignments[0].Claimable = true
	w.Assignments[0].Candidates = []string{"a"}
	s := admitOwnershipWork(t, f, w)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_, _ = f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "cancelled", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(s, "claim", "a")}})
	}()
	waitOwnershipSignal(t, entered)
	if err := collabClose(t, f.h); err != nil {
		t.Fatal(err)
	}
	waitOwnershipSignal(t, finished)
	if calls.Load() != 1 || !f.h.Snapshot().Done {
		t.Fatal(f.h.Snapshot())
	}
}

func TestWorkOwnershipMixedC3Atomicity(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := newAssignedFixture(t, prebound, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Peers = &PeerOptions{}
				o.Coordinator = &CoordinatorOptions{Decisions: make(chan CoordinatorDecision), ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }}
			})
			admitOwnershipWork(t, f, ownershipWork("source", "a"))
			source := collabReceive(t, f.sessions)
			target := ownershipWork("target", "")
			target.Assignments[0].Claimable = true
			target.Assignments[0].Candidates = []string{"b"}
			w := admitOwnershipWork(t, f, target)
			change := ownershipChange(w, "claim", "b")
			effects := CoordinatorEffects{Ownership: []WorkOwnershipChange{change}, Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"state": "claimed"}}}, Dependencies: []WorkDependency{{Dependent: "future", Prerequisite: "later"}}}
			if _, err := assignedTool(t, source, "coordinate", map[string]any{"action": "state", "key": "mixed", "effects": effects}); err != nil {
				t.Fatal(err)
			}
			req := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "mixed-decision", "update")
			d.Effects = effects
			f.h.coordinatorDecision(d)
			r := collabReceive(t, f.h.CoordinatorResults())
			if !r.Applied {
				t.Fatal(r)
			}
			next := collabReceive(t, f.sessions)
			if next.request.Participant != "b" {
				t.Fatal(next.request)
			}
			snapshot := f.h.Snapshot()
			if len(snapshot.WorkOwnership.Dependencies) != 1 || len(snapshot.Coordinator.Metadata) != 1 || findOwnershipWork(t, f.h, "target").Assignments[0].Epoch != 2 {
				t.Fatal(snapshot)
			}
			f.h.coordinatorDecision(d)
			if r := collabReceive(t, f.h.CoordinatorResults()); !r.Applied {
				t.Fatal(r)
			}
			assertNoOwnershipSession(t, f)
			// A graph cycle rejects the entire claim + metadata effect batch before dispatch.
			other := ownershipWork("other", "")
			other.Assignments[0].Claimable = true
			other.Assignments[0].Candidates = []string{"supervisor"}
			ow := admitOwnershipWork(t, f, other)
			beforeMetadata := f.h.Snapshot().Coordinator.Metadata
			bad := effects
			bad.Metadata = []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"state": "must-not-publish", "rejected-only": "cycle"}}}
			bad.Ownership = []WorkOwnershipChange{ownershipChange(ow, "claim", "supervisor")}
			bad.Dependencies = []WorkDependency{{Dependent: "later", Prerequisite: "future"}}
			if _, err := assignedTool(t, source, "coordinate", map[string]any{"action": "state", "key": "bad-mixed", "effects": bad}); err != nil {
				t.Fatal(err)
			}
			req = collabReceive(t, f.h.CoordinatorRequests())
			d = coordinatorDecisionFor(req, "bad-mixed", "update")
			d.Effects = bad
			f.h.coordinatorDecision(d)
			if r := collabReceive(t, f.h.CoordinatorResults()); r.Applied || !errors.Is(r.Err, ErrWorkDependency) {
				t.Fatal(r)
			}
			if findOwnershipWork(t, f.h, "other").Assignments[0].Participant != "" || len(f.h.Snapshot().WorkOwnership.Dependencies) != 1 {
				t.Fatal(f.h.Snapshot())
			}
			if afterMetadata := f.h.Snapshot().Coordinator.Metadata; !reflect.DeepEqual(beforeMetadata, afterMetadata) {
				t.Fatal("rejected mixed transaction published metadata", beforeMetadata, afterMetadata)
			}
		})
	}
}

func waitOwnershipSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("signal timeout")
	}
}

func TestWorkOwnershipFinalPermissionInvalidationBothFeatureOrders(t *testing.T) {
	t.Parallel()

	for _, features := range []bool{false, true} {
		t.Run(fmt.Sprint(features), func(t *testing.T) {
			t.Parallel()

			clock := manualClockForTest(t, time.Now())
			f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				if features {
					o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 4}
					o.WorkLiveness = &WorkLivenessOptions{Clock: clock, InactivityInterval: time.Hour}
				}
			})
			admitOwnershipWork(t, f, ownershipWork("occupier", "a"))
			first := collabReceive(t, f.sessions)
			admitOwnershipWork(t, f, ownershipWork("outside-submit", "a"))
			var request *collaborationIntentRequest
			collabEventually(t, func() bool {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				a := f.h.byID["outside-submit"].assigned.assignments[0]
				request = a.initial
				return request != nil && f.h.byID["outside-submit"].delivery.Announcements[0].State == "ready"
			})
			barrier := &limitSubmissionValueBarrier{entered: make(chan struct{}), release: make(chan struct{})}
			var once sync.Once
			unblock := func() { once.Do(func() { close(barrier.release) }) }
			t.Cleanup(unblock)
			f.h.mu.Lock()
			barrier.Context = request.context
			request.context = barrier
			f.h.mu.Unlock()
			finishPeerSession(first)
			waitOwnershipSignal(t, barrier.entered)
			collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "occupier").Assignments[0].Outcome != nil })
			w := findOwnershipWork(t, f.h, "outside-submit")
			applyOwnership(t, f.h, "invalidate-permission", ownershipChange(w, "reassign", "b"))
			snapshot := f.h.Snapshot()
			var found bool
			for _, r := range snapshot.WorkOwnership.Executions {
				if r.WorkID == w.WorkID && r.Epoch == 1 {
					found = true
					if r.State != "invalidated" || r.TaskID != "" || r.Settled {
						t.Fatal(r)
					}
				}
			}
			if !found {
				t.Fatal(snapshot.WorkOwnership)
			}
			if features {
				for _, row := range snapshot.Limits.Work {
					if row.WorkID == w.WorkID && (row.Reserved < 1 || row.InFlight < 1) {
						t.Fatal(row)
					}
				}
			}
			next := collabReceive(t, f.sessions)
			if next.request.Participant != "b" {
				t.Fatal(next.request)
			}
			unblock()
			collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return request.finished })
			w = findOwnershipWork(t, f.h, w.WorkID)
			if w.History[0].TaskID != "" || len(f.h.Snapshot().WorkOwnership.Fences) != 0 {
				t.Fatal(w)
			}
			f.control <- CollaborationControl{CancelWorkID: w.WorkID}
			f.control <- CollaborationControl{CancelWorkID: "occupier"}
			collabReceive(t, f.h.AssignedOutcomes())
			collabReceive(t, f.h.AssignedOutcomes())
			if len(f.team.Ledger().Entries()) != 2 {
				t.Fatal(f.team.Ledger().Entries())
			}
		})
	}
}

func TestWorkOwnershipLimitsAndOriginalDeadlineSurviveEpoch(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, time.Now())
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 1}
	})
	admitOwnershipWork(t, f, ownershipWork("one-attempt", "a"))
	old := collabReceive(t, f.sessions)
	before := findOwnershipWork(t, f.h, "one-attempt")
	applyOwnership(t, f.h, "new-owner", ownershipChange(before, "reassign", "b"))
	finishPeerSession(old)
	collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
	w := findOwnershipWork(t, f.h, "one-attempt")
	fence := f.h.Snapshot().WorkOwnership.Fences[0]
	_, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "host-disposition", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host observed transaction"}}})
	if err != nil {
		t.Fatal(err)
	}
	w = findOwnershipWork(t, f.h, w.WorkID)
	applyOwnership(t, f.h, "no-budget-reset", ownershipChange(w, "continue", "b"))
	out := collabReceive(t, f.h.AssignedOutcomes())
	if out.Work.Status != WorkCancelled || !errors.Is(out.Work.Err, ErrCollaborationLimit) || out.Work.Deadline != before.Deadline {
		t.Fatal(out)
	}
	snapshot := f.h.Snapshot()
	if snapshot.Limits.Accepted != 1 || len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(snapshot.Limits, f.team.Ledger().Entries())
	}
	assertNoOwnershipSession(t, f)
}

func TestWorkOwnershipScopedEffectRetainsRealCallbackAndNoReplay(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			f := &assignedFixture{input: make(chan AssignedWork, 4), control: make(chan CollaborationControl, 4), sessions: make(chan collaborationToolSession, 8), cancel: cancel}
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			var effects atomic.Int32
			op, err := ScopedCollaborationOperation(CollaborationOperation{Name: "write", InputSchema: map[string]any{"type": "object", "additionalProperties": false}, Execute: func(ctx context.Context, _ CollaborationInvocation, _ json.RawMessage) (any, error) {
				return RunCollaborationEffect(ctx, "stable-resource-key", func(context.Context) (string, error) {
					effects.Add(1)
					close(entered)
					<-release
					return "unresolved", errors.New("uncertain external reply")
				})
			}}, HostAccessScope{Resource: "document:one", Action: "write"})
			if err != nil {
				t.Fatal(err)
			}
			clock := manualClockForTest(t, time.Now())
			opts := CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: f.input, StatusPolicy: rejectWorkPolicy}, Control: f.control, EventCapacity: 512, WorkTimeout: 8 * time.Second, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: clock, ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }}, Participants: &ParticipantOptions{}, Limits: &CollaborationLimits{Clock: clock}}
			ownershipOptions(&opts)
			f.h, err = NewCollaboration(ctx, opts)
			if err != nil {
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
				waitOwnershipSignal(t, done)
			})
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			catalog := []CollaborationOperation{CollaborationWorkOperation(), CollaborationPeerOperation(), CollaborationCoordinatorOperation(), op}
			bridge := mustBridge(t, catalog...)
			configs := map[string]AgentConfig{}
			for _, alias := range []string{"a", "b"} {
				tools := []Tool{bridge.Tool()}
				if prebound {
					tools, err = f.h.Tools(alias, catalog...)
					if err != nil {
						t.Fatal(err)
					}
				}
				configs[alias] = AgentConfig{Provider: Codex, Tools: tools}
			}
			backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				s := collaborationToolSession{ctx, r, make(chan struct{})}
				f.sessions <- s
				select {
				case <-s.finish:
				case <-ctx.Done():
				}
				if r.Participant == "a" {
					return Response{Text: "retained partial", Accounting: nil}, ctx.Err()
				}
				return Response{Text: "fresh", Accounting: testAccounting()}, ctx.Err()
			})
			f.team, err = New(Options{Backend: backend, Agents: configs, Concurrency: 2, Prices: testPrices()})
			if err != nil {
				t.Fatal(err)
			}
			for _, alias := range []string{"a", "b"} {
				agent, e := f.team.Start(ctx, alias)
				if e != nil {
					t.Fatal(e)
				}
				f.agents = append(f.agents, agent)
				if !prebound {
					if e := bridge.Bind(f.h, alias, agent); e != nil {
						t.Fatal(e)
					}
				}
				if e := f.h.Attach(alias, agent); e != nil {
					t.Fatal(e)
				}
			}
			admitOwnershipWork(t, f, ownershipWork("effect", "a"))
			old := collabReceive(t, f.sessions)
			// A real C3 host authorization grants only this canonical operation/resource.
			_, err = assignedTool(t, old, "coordinate", map[string]any{"action": "state", "key": "scope", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"request": "write"}}}}})
			if err != nil {
				t.Fatal(err)
			}
			req := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "scope-approved", "update")
			d.Effects = CoordinatorEffects{Access: []HostAccessRequest{{Participant: "a", Operation: "write", Resource: "document:one", Actions: []string{"write"}, ExpiresAt: clock.Now().Add(time.Second)}}}
			f.h.coordinatorDecision(d)
			if r := collabReceive(t, f.h.CoordinatorResults()); !r.Applied {
				t.Fatal(r)
			}
			toolResult := make(chan error, 1)
			go func() { _, e := assignedTool(t, old, "write", map[string]any{}); toolResult <- e }()
			waitOwnershipSignal(t, entered)
			w := findOwnershipWork(t, f.h, "effect")
			applyOwnership(t, f.h, "effect-reassignment", ownershipChange(w, "reassign", "b"))
			snapshot := f.h.Snapshot()
			if len(snapshot.WorkOwnership.Effects) != 1 || snapshot.WorkOwnership.Effects[0].Settled || len(snapshot.WorkOwnership.Fences[0].EffectIDs) != 1 {
				t.Fatal(snapshot.WorkOwnership)
			}
			if _, e := assignedTool(t, old, "write", map[string]any{}); !errors.Is(e, ErrWorkStatusStale) {
				t.Fatal(e)
			}
			finishPeerSession(old)
			collabEventually(t, func() bool { w = findOwnershipWork(t, f.h, "effect"); return w.History[0].Outcome != nil })
			if f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
				t.Fatal("invented callback settlement")
			}
			w = findOwnershipWork(t, f.h, w.WorkID)
			fence := f.h.Snapshot().WorkOwnership.Fences[0]
			_, err = f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "exact-host-fence", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host fenced the external resource transaction"}}})
			if err != nil {
				t.Fatal(err)
			}
			w = findOwnershipWork(t, f.h, w.WorkID)
			_, err = f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "callback-still-running", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(w, "continue", "b")}})
			if !errors.Is(err, ErrWorkUnresolved) {
				t.Fatal(err)
			}
			once.Do(func() { close(release) })
			if e := collabReceive(t, toolResult); e == nil {
				t.Fatal("lost uncertain callback error")
			}
			collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
			assertNoOwnershipSession(t, f)
			w = findOwnershipWork(t, f.h, w.WorkID)
			applyOwnership(t, f.h, "explicit-new-content", ownershipChange(w, "continue", "b"))
			next := collabReceive(t, f.sessions)
			if effects.Load() != 1 || next.request.Participant != "b" {
				t.Fatal("effect replay", effects.Load(), next.request)
			}
			f.control <- CollaborationControl{CancelWorkID: w.WorkID}
			out := collabReceive(t, f.h.AssignedOutcomes())
			if !out.Work.Settled || len(out.Work.History) != 1 || out.Work.History[0].Outcome.Result.Text != "retained partial" {
				t.Fatal(out)
			}
			entries := f.team.Ledger().Entries()
			if len(entries) != 2 {
				t.Fatal(entries)
			}
			for _, entry := range entries {
				if entry.TaskID == old.request.TaskID && entry.EstimatedUSD != nil {
					t.Fatal(entry)
				}
			}
			if _, err := RunCollaborationEffect(context.Background(), "forged", func(context.Context) (string, error) { t.Fatal("forged callback ran"); return "completed", nil }); !errors.Is(err, ErrHostAccess) {
				t.Fatal(err)
			}
		})
	}
}

func TestWorkOwnershipPeerUnclaimedInvalidationAndClaimedRetention(t *testing.T) {
	t.Parallel()

	for _, claimFirst := range []bool{false, true} {
		t.Run(fmt.Sprint(claimFirst), func(t *testing.T) {
			t.Parallel()

			f := newAssignedFixture(t, false, 3, rejectWorkPolicy, func(o *CollaborationOptions) { ownershipOptions(o); o.Peers = &PeerOptions{} })
			ss := f.start(t, "peer-epoch", false)
			proposed := peerPropose(t, ss["a"], "old-recipient", "b")
			proposal := collabReceive(t, f.h.PeerProposals())
			f.h.mu.Lock()
			f.h.peerDecisionLocked(peerDecisionFor(proposal, "approved", "approve"))
			f.h.mu.Unlock()
			collabEventually(t, func() bool {
				snapshot := f.h.Snapshot()
				return len(snapshot.Peers.Routes[0].Deliveries) == 1 && snapshot.Peers.Routes[0].Deliveries[0].State == "waiting"
			})
			var oldDelivery PeerDelivery
			if claimFirst {
				out, err := peerCall(t, ss["b"], map[string]any{"action": "receive"})
				if err != nil || len(out.Deliveries) != 1 {
					t.Fatal(out, err)
				}
				oldDelivery = out.Deliveries[0]
			}
			w := findOwnershipWork(t, f.h, "peer-epoch")
			b := w.Assignments[1]
			change := WorkOwnershipChange{WorkID: w.WorkID, AssignmentID: b.AssignmentID, Kind: "reassign", Participant: "supervisor", Revision: w.Revision, Epoch: b.Epoch, Content: "new explicit responsibility"}
			applyOwnership(t, f.h, "peer-recipient-change", change)
			snapshot := f.h.Snapshot()
			d := snapshot.Peers.Routes[0].Deliveries[0]
			if d.AssignmentID != b.AssignmentID || d.Epoch != 1 || d.Participant != "b" || d.AgentID != ss["b"].request.AgentID {
				t.Fatal(d)
			}
			if claimFirst {
				if d.State != "delivered" || d.TaskID != oldDelivery.TaskID || d.Content != oldDelivery.Content {
					t.Fatal(d, oldDelivery)
				}
			} else if d.State != "invalidated" || d.TaskID != "" {
				t.Fatal(d)
			}
			if _, err := peerCall(t, ss["b"], map[string]any{"action": "receive"}); !errors.Is(err, ErrWorkStatusStale) {
				t.Fatal(err)
			}
			if err := f.h.Detach("b"); !errors.Is(err, ErrAgentBusy) {
				t.Fatal(err)
			}
			finishPeerSession(ss["b"])
			f.control <- CollaborationControl{CancelWorkID: w.WorkID}
			out := collabReceive(t, f.h.AssignedOutcomes())
			if !out.Work.Settled || len(out.Work.History) != 1 {
				t.Fatal(out)
			}
			if len(f.team.Ledger().Entries()) != 2 {
				t.Fatal(f.team.Ledger().Entries())
			}
			assertNoOwnershipSession(t, f)
			_ = proposed
		})
	}
}

func TestWorkOwnershipLivenessRetiresLogicalAndPreservesLifetimeBudget(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, time.Now())
	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Limits = &CollaborationLimits{Clock: clock, MaxNativeAttempts: 8}
		o.WorkLiveness = &WorkLivenessOptions{Clock: clock, InactivityInterval: 100 * time.Millisecond, ResponseTimeout: time.Second, MaxPings: 1}
	})
	admitOwnershipWork(t, f, ownershipWork("liveness-epoch", "a"))
	initial := collabReceive(t, f.sessions)
	finishPeerSession(initial)
	collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "liveness-epoch").Assignments[0].Outcome != nil })
	if err := clock.Advance(100 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	ping := collabReceive(t, f.sessions)
	w := findOwnershipWork(t, f.h, "liveness-epoch")
	originalDeadline := w.Deadline
	applyOwnership(t, f.h, "retire-ping", ownershipChange(w, "reassign", "b"))
	snapshot := f.h.Snapshot()
	if len(snapshot.WorkLiveness) != 2 || !snapshot.WorkLiveness[0].Retired || snapshot.WorkLiveness[0].LogicalOutstanding || !snapshot.WorkLiveness[0].PhysicalOutstanding || snapshot.WorkLiveness[1].Armed || snapshot.WorkLiveness[1].Deadline != snapshot.WorkLiveness[0].Deadline {
		t.Fatal(snapshot.WorkLiveness)
	}
	if snapshot.WorkOwnership.Fences[0].PhysicalSettled {
		t.Fatal(snapshot.WorkOwnership)
	}
	finishPeerSession(ping)
	collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
	w = findOwnershipWork(t, f.h, w.WorkID)
	fence := f.h.Snapshot().WorkOwnership.Fences[0]
	_, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "settled-ping-host-fence", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host inspected old turn"}}})
	if err != nil {
		t.Fatal(err)
	}
	w = findOwnershipWork(t, f.h, w.WorkID)
	applyOwnership(t, f.h, "new-announcement", ownershipChange(w, "continue", "b"))
	next := collabReceive(t, f.sessions)
	snapshot = f.h.Snapshot()
	if !snapshot.WorkLiveness[1].Armed || snapshot.WorkLiveness[1].AnnouncementTaskID != next.request.TaskID || findOwnershipWork(t, f.h, w.WorkID).Deadline != originalDeadline {
		t.Fatal(snapshot.WorkLiveness)
	}
	if err := clock.Advance(100 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	collabEventually(t, func() bool { return f.h.Snapshot().WorkLiveness[1].Retired })
	snapshot = f.h.Snapshot()
	if snapshot.WorkLiveness[1].Reason != "ping_limit" || snapshot.WorkLiveness[0].PingsIssued+snapshot.WorkLiveness[1].PingsIssued != 1 {
		t.Fatal(snapshot.WorkLiveness)
	}
	assertNoOwnershipSession(t, f)
	f.control <- CollaborationControl{CancelWorkID: w.WorkID}
	collabReceive(t, f.h.AssignedOutcomes())
	if len(f.team.Ledger().Entries()) != 3 {
		t.Fatal(f.team.Ledger().Entries())
	}
}

func TestWorkOwnershipBoundsCopiesAndUnresolvedShutdown(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) { ownershipOptions(o); o.WorkOwnership.MaxEdges = 1 })
	d := ownershipWork("dependent", "a")
	d.Dependencies = []WorkDependency{{Prerequisite: "forward"}}
	admitOwnershipWork(t, f, d)
	bad := ownershipWork("overflow", "a")
	bad.Dependencies = []WorkDependency{{Prerequisite: "other"}}
	f.input <- bad
	if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted || !errors.Is(r.Err, ErrWorkDependency) {
		t.Fatal(r)
	}
	snapshot := f.h.Snapshot()
	snapshot.WorkOwnership.Dependencies[0].Prerequisite = "mutated"
	if f.h.Snapshot().WorkOwnership.Dependencies[0].Prerequisite != "forward" {
		t.Fatal("snapshot aliases graph")
	}
	// Activate the prerequisite before testing uncertain shutdown.
	admitOwnershipWork(t, f, ownershipWork("forward", "a"))
	old := collabReceive(t, f.sessions)

	w := findOwnershipWork(t, f.h, "forward")
	applyOwnership(t, f.h, "uncertain-close", ownershipChange(w, "reassign", "b"))
	if err := collabClose(t, f.h); err != nil {
		t.Fatal(err)
	}
	snapshot = f.h.Snapshot()
	if !snapshot.Done || len(snapshot.WorkOwnership.Fences) != 1 || snapshot.WorkOwnership.Fences[0].Reconciled || !snapshot.WorkOwnership.Fences[0].PhysicalSettled {
		t.Fatal(snapshot.WorkOwnership)
	}
	if len(f.team.Ledger().Entries()) != 1 || snapshot.AssignedWork[1].History[0].TaskID != old.request.TaskID {
		t.Fatal(snapshot.AssignedWork)
	}
	snapshot.WorkOwnership.Fences[0].TaskIDs[0] = "changed"
	if f.h.Snapshot().WorkOwnership.Fences[0].TaskIDs[0] != old.request.TaskID {
		t.Fatal("snapshot aliases fence")
	}
}

func TestWorkOwnershipActivatedDependenciesRejectWithSpareCapacity(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := newAssignedFixture(t, prebound, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.WorkOwnership.MaxEdges = 2
			})
			d := ownershipWork("dependent", "a")
			d.Dependencies = []WorkDependency{{Prerequisite: "forward"}}
			admitOwnershipWork(t, f, d)
			admitOwnershipWork(t, f, ownershipWork("forward", "a"))
			old := collabReceive(t, f.sessions)
			snapshot := f.h.Snapshot()
			if len(snapshot.WorkOwnership.Dependencies) != 1 || snapshot.Delivery.Work[1].Phase != "active" || old.request.WorkID != "forward" {
				t.Fatal(snapshot.Delivery, snapshot.WorkOwnership)
			}
			tx := WorkTransaction{ID: "active-with-spare-capacity", Revision: snapshot.WorkOwnership.Revision, Dependencies: []WorkDependency{{Dependent: "forward", Prerequisite: "later"}}}
			if result, err := f.h.ApplyWorkTransaction(context.Background(), tx); result.Applied || !errors.Is(err, ErrWorkDependency) || len(f.h.Snapshot().WorkOwnership.Dependencies) != 1 {
				t.Fatal("active dependency mutation was not rejected by phase", result, err)
			}
			// The spare edge really is usable for an unactivated dependent.
			tx = WorkTransaction{ID: "spare-capacity-is-real", Revision: f.h.Snapshot().WorkOwnership.Revision, Dependencies: []WorkDependency{{Dependent: "future", Prerequisite: "later"}}}
			if result, err := f.h.ApplyWorkTransaction(context.Background(), tx); err != nil || !result.Applied || len(f.h.Snapshot().WorkOwnership.Dependencies) != 2 {
				t.Fatal(result, err)
			}
		})
	}
}

func TestWorkOwnershipAcceptedQueuedRetainsOriginalAttemptAndActualSettlement(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Limits = &CollaborationLimits{MaxNativeAttempts: 2}
	})
	admitOwnershipWork(t, f, ownershipWork("global-blocker", "a"))
	blocker := collabReceive(t, f.sessions)
	admitOwnershipWork(t, f, ownershipWork("accepted-queued", "b"))
	var queued WorkAnnouncement
	collabEventually(t, func() bool {
		for _, row := range f.h.Snapshot().Delivery.Work {
			if row.WorkID == "accepted-queued" {
				queued = row.Announcements[0]
				return queued.Accepted
			}
		}
		return false
	})
	if queued.TaskID == "" {
		t.Fatal(queued)
	}
	w := findOwnershipWork(t, f.h, "accepted-queued")
	applyOwnership(t, f.h, "accepted-is-not-replayed", ownershipChange(w, "reassign", "supervisor"))
	snapshot := f.h.Snapshot()
	if len(snapshot.WorkOwnership.Fences) != 1 || snapshot.WorkOwnership.Fences[0].PhysicalSettled || snapshot.WorkOwnership.Fences[0].TaskIDs[0] != queued.TaskID {
		t.Fatal(snapshot.WorkOwnership)
	}
	for _, row := range snapshot.Limits.Work {
		if row.WorkID == w.WorkID && (row.Accepted != 1 || row.Attempts[0].Epoch != 1 || row.Attempts[0].TaskID != queued.TaskID) {
			t.Fatal(row)
		}
	}
	// Cancellation goes through the real controller cancelQueued/Wait owner.
	f.control <- CollaborationControl{CancelWorkID: w.WorkID}
	out := collabReceive(t, f.h.AssignedOutcomes())
	if !out.Work.Settled || out.Work.History[0].TaskID != queued.TaskID || out.Work.History[0].Outcome.Result.TaskID != queued.TaskID {
		t.Fatal(out)
	}
	entries := f.team.Ledger().Entries()
	if len(entries) != 1 || entries[0].TaskID != queued.TaskID || entries[0].EstimatedUSD != nil {
		t.Fatal(entries)
	}
	assertNoOwnershipSession(t, f)
	f.control <- CollaborationControl{CancelWorkID: "global-blocker"}
	collabReceive(t, f.h.AssignedOutcomes())
	_ = blocker
	if f.h.Snapshot().Limits.Accepted != 2 || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(f.h.Snapshot().Limits)
	}
}

func TestWorkOwnershipRetiredPolicyAndC3ValidationKeepPhysicalObligations(t *testing.T) {
	t.Parallel()

	t.Run("old-status-policy", func(t *testing.T) {
		t.Parallel()

		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		f := newAssignedFixture(t, false, 2, func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
			close(entered)
			<-release
			return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
		}, ownershipOptions)
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		admitOwnershipWork(t, f, ownershipWork("old-policy", "a"))
		old := collabReceive(t, f.sessions)
		if _, err := assignedReport(t, old, "completion", "old-claim"); err != nil {
			t.Fatal(err)
		}
		waitOwnershipSignal(t, entered)
		w := findOwnershipWork(t, f.h, "old-policy")
		applyOwnership(t, f.h, "policy-retirement", ownershipChange(w, "reassign", "b"))
		finishPeerSession(old)
		collabEventually(t, func() bool { return findOwnershipWork(t, f.h, w.WorkID).History[0].Outcome != nil })
		if f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
			t.Fatal("policy callback was dropped")
		}
		once.Do(func() { close(release) })
		result := collabReceive(t, f.h.WorkStatusResults())
		if !errors.Is(result.Err, ErrWorkStatusStale) || result.State != "rejected" {
			t.Fatal(result)
		}
		collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
		if findOwnershipWork(t, f.h, w.WorkID).Status != WorkPending {
			t.Fatal("old policy finalized successor")
		}
		assertNoOwnershipSession(t, f)
		f.control <- CollaborationControl{CancelWorkID: w.WorkID}
		collabReceive(t, f.h.AssignedOutcomes())
	})
	t.Run("old-c3-validator", func(t *testing.T) {
		t.Parallel()

		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		f := newAssignedFixture(t, false, 2, rejectWorkPolicy, func(o *CollaborationOptions) {
			ownershipOptions(o)
			o.Peers = &PeerOptions{}
			o.Coordinator = &CoordinatorOptions{ValidateGrants: func(_ context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
				close(entered)
				<-release
				return nil
			}}
		})
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		admitOwnershipWork(t, f, ownershipWork("old-validator", "a"))
		old := collabReceive(t, f.sessions)
		effects := CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"state": "must-not-commit"}}}, Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"work"}}}}
		if _, err := assignedTool(t, old, "coordinate", map[string]any{"action": "state", "key": "pending-grant", "effects": effects}); err != nil {
			t.Fatal(err)
		}
		req := collabReceive(t, f.h.CoordinatorRequests())
		d := coordinatorDecisionFor(req, "slow-original-validator", "update")
		d.Effects = effects
		f.h.coordinatorDecision(d)
		waitOwnershipSignal(t, entered)
		w := findOwnershipWork(t, f.h, "old-validator")
		applyOwnership(t, f.h, "c3-retirement", ownershipChange(w, "reassign", "b"))
		finishPeerSession(old)
		collabEventually(t, func() bool { return findOwnershipWork(t, f.h, w.WorkID).History[0].Outcome != nil })
		if f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
			t.Fatal("C3 worker was dropped")
		}
		once.Do(func() { close(release) })
		var result CoordinatorResult
		for {
			result = collabReceive(t, f.h.CoordinatorResults())
			if result.Decision.ID == d.ID {
				break
			}
		}
		if result.Applied || result.Err == nil || len(f.h.Snapshot().Coordinator.Metadata) != 0 {
			t.Fatal(result)
		}
		collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
		assertNoOwnershipSession(t, f)
	})
}
func TestWorkOwnershipHistoryOverflowCancelsAndRetainsReservedResult(t *testing.T) {
	t.Parallel()

	entered := make(chan struct{})
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.WorkOwnership.MaxHistory = 1
		o.WorkOwnership.Validate = func(ctx context.Context, _ WorkTransaction, _ WorkOwnershipSnapshot) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		}
	})
	w := ownershipWork("bounded-history", "")
	w.Assignments[0].Claimable = true
	w.Assignments[0].Candidates = []string{"a", "b"}
	s := admitOwnershipWork(t, f, w)
	tx := WorkTransaction{ID: "reserved", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(s, "claim", "a")}}
	done := make(chan error, 1)
	go func() { _, err := f.h.ApplyWorkTransaction(context.Background(), tx); done <- err }()
	waitOwnershipSignal(t, entered)
	other := tx
	other.ID = "overflow"
	other.Ownership = append([]WorkOwnershipChange(nil), tx.Ownership...)
	other.Ownership[0].Participant = "b"
	if _, err := f.h.ApplyWorkTransaction(context.Background(), other); !errors.Is(err, ErrCollaborationOverflow) {
		t.Fatal(err)
	}
	if err := collabReceive(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	collabDone(t, f.h.Done())
	snapshot := f.h.Snapshot()
	if !errors.Is(snapshot.Err, ErrCollaborationOverflow) || len(snapshot.WorkOwnership.Transactions) != 1 || snapshot.WorkOwnership.Transactions[0].Transaction.ID != "reserved" || snapshot.WorkOwnership.Transactions[0].Applied {
		t.Fatal(snapshot.WorkOwnership)
	}
	if len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("overflow fabricated native acceptance")
	}
}
func TestWorkOwnershipExternalOldClosePreservesNewSlotAndBorrowedAgent(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, false, 2, rejectWorkPolicy, ownershipOptions)
	admitOwnershipWork(t, f, ownershipWork("external-old", "a"))
	old := collabReceive(t, f.sessions)
	w := findOwnershipWork(t, f.h, "external-old")
	applyOwnership(t, f.h, "before-external-close", ownershipChange(w, "reassign", "b"))
	closed := make(chan error, 1)
	go func() { closed <- f.agents[0].Close() }()
	if err := collabReceive(t, closed); err != nil {
		t.Fatal(err)
	}
	collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
	w = findOwnershipWork(t, f.h, w.WorkID)
	if w.Status != WorkPending || w.Assignments[0].Participant != "b" || w.History[0].TaskID != old.request.TaskID || w.History[0].Outcome == nil {
		t.Fatal(w)
	}
	if err := collabClose(t, f.h); err != nil {
		t.Fatal(err)
	}
	if f.agents[1].Status().Closed {
		t.Fatal("borrowed successor was closed")
	}
	handle, err := f.agents[1].Message(context.Background(), "independent after release")
	if err != nil {
		t.Fatal(err)
	}
	fresh := collabReceive(t, f.sessions)
	finishPeerSession(fresh)
	wait, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := handle.Wait(wait); err != nil {
		t.Fatal(err)
	}
}

func TestWorkOwnershipAcceptedBeforeHandlePublicationKeepsPhysicalIdentity(t *testing.T) {
	t.Parallel()

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Limits = &CollaborationLimits{MaxNativeAttempts: 2}
	})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	// Install the host event observer while every instance is idle, before intake.
	// The real task.queued owner runs first; only public event delivery is held.
	f.team.onEvent = func(e Event) {
		if e.WorkID == "publication" && e.Type == "task.queued" {
			close(entered)
			<-release
		}
	}
	admitOwnershipWork(t, f, ownershipWork("publication", "a"))
	waitOwnershipSignal(t, entered)
	w := findOwnershipWork(t, f.h, "publication")
	id := w.Assignments[0].TaskID
	if id == "" {
		t.Fatal("missing real queued identity")
	}
	f.h.mu.Lock()
	initial := f.h.byID[w.WorkID].assigned.assignments[0].initial
	if initial.intent.assignment.task != nil {
		f.h.mu.Unlock()
		t.Fatal("handle unexpectedly returned")
	}
	f.h.mu.Unlock()
	applyOwnership(t, f.h, "accepted-permission-won", ownershipChange(w, "reassign", "b"))
	snapshot := f.h.Snapshot()
	if snapshot.WorkOwnership.Fences[0].PhysicalSettled || snapshot.WorkOwnership.Fences[0].TaskIDs[0] != id || snapshot.Limits.Accepted != 1 {
		t.Fatal(snapshot.WorkOwnership, snapshot.Limits)
	}
	f.control <- CollaborationControl{CancelWorkID: w.WorkID}
	collabEventually(t, func() bool { return findOwnershipWork(t, f.h, w.WorkID).Status == WorkCancelled })
	if findOwnershipWork(t, f.h, w.WorkID).Settled {
		t.Fatal("event callback invented settlement")
	}
	once.Do(func() { close(release) })
	out := collabReceive(t, f.h.AssignedOutcomes())
	if !out.Work.Settled || out.Work.History[0].TaskID != id || out.Work.History[0].Outcome.Result.TaskID != id {
		t.Fatal(out)
	}
	if len(f.team.Ledger().Entries()) != 1 || f.h.Snapshot().Limits.Accepted != 1 {
		t.Fatal(f.team.Ledger().Entries())
	}
	assertNoOwnershipSession(t, f)
}

type ownershipReentrantContext struct {
	context.Context
	h *Collaboration
}

func (c ownershipReentrantContext) Value(k any) any { _ = c.h.Snapshot(); return c.Context.Value(k) }
func (c ownershipReentrantContext) Done() <-chan struct{} {
	_ = c.h.Snapshot()
	return c.Context.Done()
}
func (c ownershipReentrantContext) Err() error { _ = c.h.Snapshot(); return c.Context.Err() }
func TestWorkOwnershipCallerContextOutsideLocksAndCanonicalValidationDeadline(t *testing.T) {
	t.Parallel()

	t.Run("reentrant-context", func(t *testing.T) {
		t.Parallel()

		f := newAssignedFixture(t, false, 1, rejectWorkPolicy, ownershipOptions)
		w := ownershipWork("reentrant", "")
		w.Assignments[0].Claimable = true
		w.Assignments[0].Candidates = []string{"a"}
		s := admitOwnershipWork(t, f, w)
		done := make(chan error, 1)
		go func() {
			_, err := f.h.ApplyWorkTransaction(ownershipReentrantContext{context.Background(), f.h}, WorkTransaction{ID: "reentrant", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(s, "claim", "a")}})
			done <- err
		}()
		if err := collabReceive(t, done); err != nil {
			t.Fatal(err)
		}
		collabReceive(t, f.sessions)
	})
	t.Run("canonical-timeout", func(t *testing.T) {
		t.Parallel()

		clock := manualClockForTest(t, time.Now())
		entered := make(chan struct{})
		f := newAssignedFixture(t, false, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
			ownershipOptions(o)
			o.Limits = &CollaborationLimits{Clock: clock, CoordinationTimeout: time.Second}
			o.WorkOwnership.Validate = func(ctx context.Context, _ WorkTransaction, _ WorkOwnershipSnapshot) error {
				close(entered)
				<-ctx.Done()
				return context.Cause(ctx)
			}
		})
		w := ownershipWork("canonical-validator", "")
		w.Assignments[0].Claimable = true
		w.Assignments[0].Candidates = []string{"a"}
		s := admitOwnershipWork(t, f, w)
		done := make(chan error, 1)
		go func() {
			_, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "canonical-validator", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(s, "claim", "a")}})
			done <- err
		}()
		waitOwnershipSignal(t, entered)
		if err := clock.Advance(time.Second); err != nil {
			t.Fatal(err)
		}
		if err := collabReceive(t, done); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if findOwnershipWork(t, f.h, w.ID).Assignments[0].Participant != "" || len(f.team.Ledger().Entries()) != 0 {
			t.Fatal("timeout claimed ownership")
		}
	})
}
