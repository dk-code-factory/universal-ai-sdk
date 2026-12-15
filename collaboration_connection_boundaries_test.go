package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConnectionRecipeReadinessBothCatalogOrders(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := connectionFixture(t, prebound, false, 2, nil)
			if err := f.h.Detach("b"); err != nil {
				t.Fatal(err)
			}
			f.input <- assignedInput("partial", false)
			if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted || r.Err == nil {
				t.Fatal(r)
			}
			if err := f.h.Attach("b", f.agents[1]); err != nil {
				t.Fatal(err)
			}
			if err := f.h.SetToolGrants("b", "peer", "coordinate", "participant", "work"); err != nil {
				t.Fatal(err)
			}
			f.input <- assignedInput("missing-recipe-grant", false)
			if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted || !errors.Is(r.Err, ErrRoomNotReady) {
				t.Fatal(r)
			}
			if len(f.team.Ledger().Entries()) != 0 || len(f.h.Snapshot().AssignedWork) != 0 {
				t.Fatal("unready work admitted")
			}
			if err := f.h.SetToolGrants("b", "peer", "coordinate", "participant", "work", "review_revise"); err != nil {
				t.Fatal(err)
			}
			ss := f.start(t, "ready", false)
			if ss["a"].request.AgentID == ss["b"].request.AgentID {
				t.Fatal("same-name instances collapsed")
			}
		})
	}
}

func TestConnectionDirectedExchangeAndImmutablePair(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			f := connectionFixture(t, prebound, false, 2, func(o *CollaborationOptions) { o.Connection.ReviewRevise = nil })
			ss := f.start(t, "direct", false)
			start, results := make(chan struct{}), make(chan error, 2)
			for _, alias := range []string{"a", "b"} {
				alias := alias
				go func() {
					<-start
					other := "a"
					if alias == "a" {
						other = "b"
					}
					_, err := assignedTool(t, ss[alias], "peer", map[string]any{"action": "propose", "key": "simultaneous", "content": "from " + alias, "recipients": []string{other}})
					results <- err
				}()
			}
			close(start)
			for i := 0; i < 2; i++ {
				if err := collabReceive(t, results); err != nil {
					t.Fatal(err)
				}
			}
			first, second := collabReceive(t, f.h.CoordinatorRequests()), collabReceive(t, f.h.CoordinatorRequests())
			for _, req := range []CoordinatorRequest{first, second} {
				d := coordinatorDecisionFor(req, "escape-"+req.ID, "redirect")
				d.Revision = f.h.Snapshot().Coordinator.Revision
				d.Recipients = []string{req.Proposal.Participant}
				f.h.coordinatorDecision(d)
				if r := collabReceive(t, f.h.CoordinatorResults()); r.Applied || r.Err == nil {
					t.Fatal(r)
				}
				if r := connectionDecision(t, f, req, "accept", nil, ""); !r.Applied {
					t.Fatal(r)
				}
			}
			for _, alias := range []string{"a", "b"} {
				ds := connectionInbox(t, f, ss[alias])
				if len(ds) != 1 || ds[0].Sender == alias {
					t.Fatal(ds)
				}
			}
			if _, err := assignedTool(t, ss["a"], "coordinate", map[string]any{"action": "state", "key": "third", "effects": map[string]any{"metadata": []map[string]any{{"participant": "a", "values": map[string]string{"pending": "host"}}}}}); err != nil {
				t.Fatal(err)
			}
			req := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "third-member", "update")
			d.Revision = f.h.Snapshot().Coordinator.Revision
			d.Effects = req.Effects
			d.Effects.Membership = []CoordinatorMembership{{Participant: "escape", Agent: f.agents[0]}}
			f.h.coordinatorDecision(d)
			if r := collabReceive(t, f.h.CoordinatorResults()); r.Applied || !errors.Is(r.Err, ErrConnectionConfiguration) {
				t.Fatal(r)
			}
		})
	}
}

func TestConnectionC3OutsideLockReadSetAndPhysicalDrain(t *testing.T) {
	t.Parallel()

	for _, mutation := range []string{"artifact", "grant", "terminal"} {
		t.Run(mutation, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			var h *Collaboration
			f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) {
				o.Coordinator.ValidateGrants = func(_ context.Context, req CoordinatorRequest, d CoordinatorDecision) error {
					// Reentrant host reads, and mutations of callback copies, retain no lock/authority.
					_ = h.Snapshot()
					req.Proposal.Content = "mutated callback"
					d.Recipients = nil
					close(entered)
					<-release
					return nil
				}
			})
			h = f.h
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			ss := f.start(t, "readset", false)
			artifact, review := connectionArtifactReview(t, f, ss, "original")
			d := coordinatorDecisionFor(review, "slow-grant", "accept")
			d.Revision = f.h.Snapshot().Coordinator.Revision
			d.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer", "coordinate", "participant", "work", "review_revise"}}}
			f.h.coordinatorDecision(d)
			collabDone(t, entered)
			switch mutation {
			case "artifact":
				if r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, review.Proposal.ProposalID}, "new exact guidance"); !r.Applied {
					t.Fatal(r)
				}
				ds := connectionInbox(t, f, ss["a"])
				if _, err := recipeCall(t, ss["a"], "repair", "child", "current artifact", "", ds[0].Repair.RequestID); err != nil {
					t.Fatal(err)
				}
				collabReceive(t, f.h.CoordinatorRequests())
			case "grant":
				if err := f.h.SetToolGrants("b", "work"); err != nil {
					t.Fatal(err)
				}
			case "terminal":
				_ = f.h.Stop()
				select {
				case <-f.h.Done():
					t.Fatal("Done ignored C3 callback")
				default:
				}
			}
			once.Do(func() { close(release) })
			for {
				r := collabReceive(t, f.h.CoordinatorResults())
				if r.Decision.ID == d.ID {
					if r.Applied || r.Err == nil {
						t.Fatal(r)
					}
					break
				}
			}
			if f.h.Snapshot().Coordinator.Records[0].Request.Proposal.Content != "original" {
				t.Fatal("host callback changed source")
			}
		})
	}
}

func TestConnectionExactLastChildHostAcceptanceAndCopiedEvidence(t *testing.T) {
	t.Parallel()

	for _, cap := range []int{0, 1} {
		t.Run(fmt.Sprint(cap), func(t *testing.T) {
			t.Parallel()

			f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) {
				o.Connection.ReviewRevise.MaxRevisions = &cap
				o.AssignedWork.StatusPolicy = func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					r := s.ReviewRevise
					if r == nil || r.Revisions != cap || len(r.Records) < 2 {
						return WorkStatusDecision{}, ErrReviewRevise
					}
					last := r.Records[len(r.Records)-1]
					if last.Reference.Kind != "review" || last.Reference.ArtifactID != r.CurrentArtifactID || last.Proposal.Content != "host acceptable" {
						return WorkStatusDecision{}, ErrReviewRevise
					}
					// Host policy inspects the actual copied review and immutable author lineage.
					return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
				}
			})
			ss := f.start(t, "last", false)
			artifact, review := connectionArtifactReview(t, f, ss, "original")
			if cap == 1 {
				r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, review.Proposal.ProposalID}, "private author guidance")
				if !r.Applied {
					t.Fatal(r)
				}
				// Reviewer sees its own review decision, without the author-only guidance.
				f.h.mu.Lock()
				v, err := f.h.participantViewLocked(participantAudience{alias: "b", agentID: ss["b"].request.AgentID, workID: "last"})
				f.h.mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
				for _, row := range v.Records {
					for _, d := range row.Decisions {
						if d.Decision.Guidance != "" || d.Decision.RepairTarget != nil {
							t.Fatal("reviewer got author guidance", v)
						}
					}
				}
				ds := connectionInbox(t, f, ss["a"])
				if _, err := recipeCall(t, ss["a"], "repair", "last-child", "fixed", "", ds[0].Repair.RequestID); err != nil {
					t.Fatal(err)
				}
				artifact = collabReceive(t, f.h.CoordinatorRequests())
				if r := connectionDecision(t, f, artifact, "accept", nil, ""); !r.Applied {
					t.Fatal(r)
				}
				connectionInbox(t, f, ss["b"])
			} else {
				if r := connectionDecision(t, f, review, "reject", nil, ""); !r.Applied {
					t.Fatal(r)
				}
			}
			if _, err := recipeCall(t, ss["b"], "review", "final", "host acceptable", artifact.Proposal.ProposalID, ""); err != nil {
				t.Fatal(err)
			}
			final := collabReceive(t, f.h.CoordinatorRequests())
			r := connectionDecision(t, f, final, "reject", nil, "")
			if !r.Applied {
				t.Fatal(r)
			}
			f.h.coordinatorDecision(r.Decision)
			if again := collabReceive(t, f.h.CoordinatorResults()); !reflect.DeepEqual(r, again) {
				t.Fatal("decision retry", again)
			}
			snapshot := f.h.Snapshot().AssignedWork[0]
			copy := snapshot.ReviewRevise
			copy.Records[0].Proposal.Candidates[0].Participant = "mutated"
			copy.Records[0].Proposal.ReviewRevise.RootID = "mutated"
			copy.Records[len(copy.Records)-1].Decisions[0].Decision.Kind = "mutated"
			if strings.Contains(fmt.Sprint(f.h.Snapshot().AssignedWork[0].ReviewRevise), "mutated") {
				t.Fatal("policy evidence aliases source")
			}
			for _, s := range ss {
				close(s.finish)
			}
			collabEventually(t, func() bool {
				w := f.h.Snapshot().AssignedWork[0]
				return w.Assignments[0].Outcome != nil && w.Assignments[1].Outcome != nil
			})
			roomComplete(t, f, "last")
			if out := collabReceive(t, f.h.AssignedOutcomes()); out.Work.Status != WorkCompleted || out.Work.ReviewRevise.Revisions != cap || !out.Work.Settled {
				t.Fatal(out)
			}
		})
	}
}

func TestConnectionRecipeLivenessAndOriginalDeadline(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, time.Date(2035, 1, 1, 0, 0, 0, 0, time.UTC))
	f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) {
		o.WorkLiveness = livenessOptions(clock)
		o.Limits = &CollaborationLimits{Clock: clock}
		o.Coordinator.Clock = clock
	})
	ss := f.start(t, "liveness", false)
	before := livenessRow(t, f.h, "liveness", "a")
	clock.Advance(40 * time.Millisecond)
	f.h.mu.Lock()
	f.h.advanceLivenessLocked()
	f.h.advanceDeliveryLocked()
	f.h.mu.Unlock()
	artifact, review := connectionArtifactReview(t, f, ss, "artifact")
	if r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, review.Proposal.ProposalID}, "guidance"); !r.Applied {
		t.Fatal(r)
	}
	ds := connectionInbox(t, f, ss["a"])
	if _, err := recipeCall(t, ss["a"], "repair", "child", "fixed", "", ds[0].Repair.RequestID); err != nil {
		t.Fatal(err)
	}
	child := collabReceive(t, f.h.CoordinatorRequests())
	after := livenessRow(t, f.h, "liveness", "a")
	if !before.LastUpdate.Equal(after.LastUpdate) || after.UpdateSequence != 0 || !child.RootDeadline.Equal(artifact.RootDeadline) {
		t.Fatal("recipe reset original lifetime", before, after, child)
	}
	raw, receipt := livenessReport(t, ss["a"], "progress", "valid-report")
	collabReceive(t, f.h.WorkStatusResults())
	after = livenessRow(t, f.h, "liveness", "a")
	if after.LastReportID != receipt.ReportID || after.UpdateSequence != 1 {
		t.Fatal(after)
	}
	if _, err := assignedTool(t, ss["a"], "work", raw); err != nil {
		t.Fatal(err)
	}
	if current := livenessRow(t, f.h, "liveness", "a"); current.Generation != after.Generation || current.LastUpdate != after.LastUpdate {
		t.Fatal(current)
	}
}

func TestConnectionOverlappingRecipeRoots(t *testing.T) {
	t.Parallel()

	f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) {
		o.Delivery = &WorkDeliveryOptions{MaxActive: 2}
		o.AssignedWork.StatusPolicy = acceptWorkPolicy
	})
	artifacts := map[string]CoordinatorRequest{}
	for _, id := range []string{"one", "two"} {
		ss := f.start(t, id, false)
		if _, err := recipeCall(t, ss["a"], "artifact", "same-key", "artifact "+id, "", ""); err != nil {
			t.Fatal(err)
		}
		artifacts[id] = collabReceive(t, f.h.CoordinatorRequests())
		for _, s := range ss {
			close(s.finish)
		}
		collabEventually(t, func() bool {
			w := roomStatus(t, f, id)
			return w.Assignments[0].Outcome != nil && w.Assignments[1].Outcome != nil
		})
	}
	for _, id := range []string{"two", "one"} {
		if r := connectionDecision(t, f, artifacts[id], "accept", nil, ""); !r.Applied {
			t.Fatal(r)
		}
	}
	reviews := map[string]CoordinatorRequest{}
	for i := 0; i < 2; i++ {
		s := collabReceive(t, f.sessions)
		id := s.request.WorkID
		if s.request.Participant != "b" {
			t.Fatal(s.request)
		}
		if _, err := recipeCall(t, s, "review", "same-review", "fix "+id, artifacts[id].Proposal.ProposalID, ""); err != nil {
			t.Fatal(err)
		}
		reviews[id] = collabReceive(t, f.h.CoordinatorRequests())
		close(s.finish)
	}
	for _, id := range []string{"one", "two"} {
		a, r := artifacts[id], reviews[id]
		if result := connectionDecision(t, f, r, "request_repair", &ReviewRepairTarget{a.Proposal.ProposalID, r.Proposal.ProposalID}, "guidance "+id); !result.Applied {
			t.Fatal(result)
		}
	}
	children := map[string]CoordinatorRequest{}
	for i := 0; i < 2; i++ {
		s := collabReceive(t, f.sessions)
		id := s.request.WorkID
		var delivery PeerDelivery
		if err := json.Unmarshal([]byte(s.request.Prompt), &delivery); err != nil {
			t.Fatal(err)
		}
		if s.request.Participant != "a" || delivery.Content != "guidance "+id || delivery.Repair == nil {
			t.Fatal(s.request, delivery)
		}
		if _, err := recipeCall(t, s, "repair", "same-child", "fixed "+id, "", delivery.Repair.RequestID); err != nil {
			t.Fatal(err)
		}
		child := collabReceive(t, f.h.CoordinatorRequests())
		children[id] = child
		if child.RootID != artifacts[id].RootID || child.Proposal.ReviewRevise.EvidenceID != reviews[id].Proposal.ProposalID {
			t.Fatal(child)
		}
		close(s.finish)
	}
	for _, id := range []string{"two", "one"} {
		if r := connectionDecision(t, f, children[id], "accept", nil, ""); !r.Applied {
			t.Fatal(r)
		}
	}
	for i := 0; i < 2; i++ {
		s := collabReceive(t, f.sessions)
		close(s.finish)
	}
	collabEventually(t, func() bool {
		return f.h.Snapshot().Delivery.OutstandingIntents == 0 && f.h.Snapshot().Limits.InFlight == 0
	})
	for _, id := range []string{"one", "two"} {
		roomComplete(t, f, id)
		out := collabReceive(t, f.h.AssignedOutcomes())
		if out.Work.WorkID != id || out.Work.ReviewRevise.Revisions != 1 || !out.Work.Settled {
			t.Fatal(out)
		}
	}
	if len(f.team.Ledger().Entries()) != 10 {
		t.Fatal(f.team.Ledger().Entries())
	}
	close(f.input)
	collabDone(t, f.h.Done())
}

func TestConnectionOwnershipRetiresArtifactWithoutRetargeting(t *testing.T) {
	t.Parallel()

	f := connectionFixture(t, false, false, 2, ownershipOptions)
	ss := f.start(t, "epoch", false)
	if _, err := recipeCall(t, ss["a"], "artifact", "old", "historical artifact", "", ""); err != nil {
		t.Fatal(err)
	}
	artifact := collabReceive(t, f.h.CoordinatorRequests())
	before := roomStatus(t, f, "epoch")
	applyOwnership(t, f.h, "retire-author", ownershipChange(before, "reassign", "a"))
	if r := connectionDecision(t, f, artifact, "accept", nil, ""); r.Applied || r.Err == nil {
		t.Fatal(r)
	}
	if _, err := recipeCall(t, ss["b"], "review", "old-review", "cannot retarget", artifact.Proposal.ProposalID, ""); !errors.Is(err, ErrReviewRevise) {
		t.Fatal(err)
	}
	finishPeerSession(ss["a"])
	collabEventually(t, func() bool { w := roomStatus(t, f, "epoch"); return len(w.History) == 1 && w.History[0].Outcome != nil })
	after := roomStatus(t, f, "epoch")
	if after.Assignments[0].Epoch != before.Assignments[0].Epoch+1 || after.ReviewRevise.Revisions != 0 || after.ReviewRevise.CurrentArtifactID != artifact.Proposal.ProposalID || !after.Deadline.Equal(before.Deadline) {
		t.Fatal(before, after)
	}
	assertNoOwnershipSession(t, f)
	f.control <- CollaborationControl{CancelWorkID: "epoch"}
	finishPeerSession(ss["b"])
	if out := collabReceive(t, f.h.AssignedOutcomes()); out.Work.Status != WorkCancelled || !out.Work.Settled || out.Work.History[0].TaskID != ss["a"].request.TaskID {
		t.Fatal(out)
	}
}

func TestConnectionNativeAttemptCapAndRecoveryHistory(t *testing.T) {
	t.Parallel()

	f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) {
		o.Limits = &CollaborationLimits{MaxNativeAttempts: 3, MaxTotalNativeAttempts: 3}
	})
	ss := f.start(t, "attempts", false)
	if _, err := recipeCall(t, ss["a"], "artifact", "first", "artifact", "", ""); err != nil {
		t.Fatal(err)
	}
	artifact := collabReceive(t, f.h.CoordinatorRequests())
	for _, s := range ss {
		close(s.finish)
	}
	collabEventually(t, func() bool { return f.h.Snapshot().Limits.InFlight == 0 })
	if r := connectionDecision(t, f, artifact, "accept", nil, ""); !r.Applied {
		t.Fatal(r)
	}
	reviewer := collabReceive(t, f.sessions)
	if _, err := recipeCall(t, reviewer, "review", "review", "needs repair", artifact.Proposal.ProposalID, ""); err != nil {
		t.Fatal(err)
	}
	review := collabReceive(t, f.h.CoordinatorRequests())
	close(reviewer.finish)
	collabEventually(t, func() bool { return f.h.Snapshot().Limits.InFlight == 0 })
	if r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, review.Proposal.ProposalID}, "preserve bounded guidance"); !r.Applied {
		t.Fatal(r)
	}
	out := collabReceive(t, f.h.AssignedOutcomes())
	if out.Work.Status != WorkCancelled || !out.Work.Settled || out.Work.ReviewRevise.Revisions != 0 {
		t.Fatal(out)
	}
	snapshot := f.h.Snapshot()
	if snapshot.Limits.Accepted != 3 || len(f.team.Ledger().Entries()) != 3 || len(snapshot.AssignedWork[0].ReviewRevise.Records) != 3 {
		t.Fatal(snapshot)
	}
	if snapshot.AssignedWork[0].ReviewRevise.Records[2].Guidance != "preserve bounded guidance" {
		t.Fatal("recovery lost guidance")
	}
	assertNoOwnershipSession(t, f)
}

func TestConnectionSharedMoneyAndPartialPhysicalSettlement(t *testing.T) {
	t.Parallel()

	running := make(chan Request, 2)
	queued := make(chan Event, 2)
	gate := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	f := newSupervisorFixture(t, 2, SupervisorOptions{}, func(o *CollaborationOptions) {
		o.Work = nil
		o.AssignedWork = &AssignedWorkOptions{StatusPolicy: rejectWorkPolicy}
		o.Connection = &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}}
		o.Room = &CollaborationRoomOptions{MaxAdmittedWork: 1, MaxElapsed: 8 * time.Second}
	}, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
		o.OnEvent = func(e Event) {
			if e.Type == "task.queued" {
				queued <- e
				select {
				case <-gate:
				case <-time.After(5 * time.Second):
				}
			}
		}
		limit := budgetLimit(1, 1)
		o.SpendingLimits = &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"same": limit}}
		o.Backend = backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			running <- r
			<-ctx.Done()
			return Response{Text: "incurred partial", Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(.25)}}, ctx.Err()
		})
	})
	t.Cleanup(release)
	f.assigned <- assignedInput("money", false)
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	collabReceive(t, queued)
	collabReceive(t, queued)
	release()
	actual := collabReceive(t, running)
	collabEventually(t, func() bool {
		for _, a := range f.h.Snapshot().AssignedWork[0].Assignments {
			if a.Outcome != nil && errors.Is(a.Outcome.Err, ErrBudgetExhausted) {
				return true
			}
		}
		return false
	})
	e, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: actual.Participant, WorkID: "money"})
	if err != nil || e.Spending.Run.ReservedUSD != 1 || e.Spending.NamedAgent.ReservedUSD != 1 {
		t.Fatal(e, err)
	}
	if f.h.Snapshot().AssignedWork[0].Status != WorkPending || !f.h.Snapshot().Room.IntakeSealed {
		t.Fatal("execution selected semantic status")
	}
	f.control <- CollaborationControl{CancelWorkID: "money"}
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if !out.Work.Settled || out.Work.Status != WorkCancelled {
		t.Fatal(out)
	}
	rows := f.team.Ledger().Entries()
	if len(rows) != 2 || f.h.Snapshot().Limits.Accepted != 2 {
		t.Fatal(rows)
	}
	found := false
	for _, r := range rows {
		if r.TaskID == actual.TaskID {
			found = true
			if r.AgentID != actual.AgentID || r.Participant != actual.Participant || r.WorkID != "money" || r.ReportedUSD == nil || *r.ReportedUSD != .25 {
				t.Fatal(r)
			}
		}
	}
	if !found {
		t.Fatal("actual partial task lost")
	}
	summary := f.team.Ledger().SummaryFor(SpendingFilter{RunID: f.team.RunID()})
	if summary.Tasks != 2 || summary.ReportedUSD == nil || *summary.ReportedUSD != .25 {
		t.Fatal(summary)
	}
}

func TestConnectionExplicitEpochContinuationKeepsOriginalRoot(t *testing.T) {
	t.Parallel()

	for _, cap := range []int{0, 1} {
		t.Run(fmt.Sprint(cap), func(t *testing.T) {
			t.Parallel()

			f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) {
				ownershipOptions(o)
				o.Connection.ReviewRevise.MaxRevisions = &cap
				o.AssignedWork.StatusPolicy = acceptWorkPolicy
			})
			ss := f.start(t, "continue", false)
			artifact, review := connectionArtifactReview(t, f, ss, "original")
			oldGuidance := ""
			if cap > 0 {
				if r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, review.Proposal.ProposalID}, "old epoch guidance"); !r.Applied {
					t.Fatal(r)
				}
				oldGuidance = connectionInbox(t, f, ss["a"])[0].Repair.RequestID
			} else {
				connectionDecision(t, f, review, "reject", nil, "")
			}
			historical := f.h.Snapshot().Coordinator.Records[0]
			before := roomStatus(t, f, "continue")
			applyOwnership(t, f.h, "new-epoch", ownershipChange(before, "reassign", "a"))
			fence := f.h.Snapshot().WorkOwnership.Fences[0]
			w := roomStatus(t, f, "continue")
			if _, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "blocked", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(w, "continue", "a")}}); !errors.Is(err, ErrWorkUnresolved) {
				t.Fatal(err)
			}
			_, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "exact-reconciliation", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host inspected original effects"}}})
			if err != nil {
				t.Fatal(err)
			}
			finishPeerSession(ss["a"])
			collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
			assertNoOwnershipSession(t, f)
			w = roomStatus(t, f, "continue")
			applyOwnership(t, f.h, "fresh-instruction", ownershipChange(w, "continue", "a"))
			author := collabReceive(t, f.sessions)
			if author.request.TaskID == ss["a"].request.TaskID || author.request.Participant != "a" {
				t.Fatal(author.request)
			}
			if oldGuidance != "" {
				if _, err := recipeCall(t, author, "repair", "stale-guidance", "must not rebase", "", oldGuidance); !errors.Is(err, ErrReviewRevise) {
					t.Fatal(err)
				}
			}
			receipt, err := recipeCall(t, author, "continue_artifact", "fresh", "new exact epoch artifact", artifact.Proposal.ProposalID, "")
			if cap == 0 {
				if !errors.Is(err, ErrReviewReviseExhausted) {
					t.Fatal(err)
				}
				f.control <- CollaborationControl{CancelWorkID: "continue"}
				finishPeerSession(author)
				finishPeerSession(ss["b"])
				collabReceive(t, f.h.AssignedOutcomes())
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			child := collabReceive(t, f.h.CoordinatorRequests())
			ref := child.Proposal.ReviewRevise
			if child.RootID != artifact.RootID || child.ParentID != artifact.ID || child.Attempt != 1 || !child.RootDeadline.Equal(artifact.RootDeadline) || ref.ContinuationID != artifact.Proposal.ProposalID || ref.ArtifactID != child.Proposal.ProposalID || child.Proposal.Epoch != 2 || child.Proposal.TaskID != author.request.TaskID {
				t.Fatal(child)
			}
			again, err := recipeCall(t, author, "continue_artifact", "fresh", "new exact epoch artifact", artifact.Proposal.ProposalID, "")
			if err != nil || again != receipt {
				t.Fatal(again, err)
			}
			if _, err := recipeCall(t, author, "continue_artifact", "fresh", "changed", artifact.Proposal.ProposalID, ""); !errors.Is(err, ErrPeerConflict) {
				t.Fatal(err)
			}
			if _, err := recipeCall(t, ss["b"], "review", "obsolete", "wrong", artifact.Proposal.ProposalID, ""); !errors.Is(err, ErrReviewRevise) {
				t.Fatal(err)
			}
			if r := connectionDecision(t, f, child, "accept", nil, ""); !r.Applied {
				t.Fatal(r)
			}
			connectionInbox(t, f, ss["b"])
			if _, err := recipeCall(t, ss["b"], "review", "final", "acceptable continued artifact", child.Proposal.ProposalID, ""); err != nil {
				t.Fatal(err)
			}
			final := collabReceive(t, f.h.CoordinatorRequests())
			if r := connectionDecision(t, f, final, "reject", nil, ""); !r.Applied {
				t.Fatal(r)
			}
			finishPeerSession(author)
			finishPeerSession(ss["b"])
			// Physical completion wakes assignment and peer recorders. Wait for
			// their revisions too before submitting a revision-bound host report.
			collabEventually(t, func() bool {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				w := f.h.byID["continue"]
				if w.nativeActive != 0 || w.peerActive != 0 {
					return false
				}
				for _, a := range allWorkAssignments(w) {
					if a.row.Outcome == nil {
						return false
					}
				}
				return true
			})
			now := roomStatus(t, f, "continue")
			if !reflect.DeepEqual(historical, f.h.Snapshot().Coordinator.Records[0]) || !now.Deadline.Equal(before.Deadline) || now.ReviewRevise.Revisions != 1 || len(now.History) != 1 || now.History[0].TaskID != ss["a"].request.TaskID || len(f.h.Snapshot().Limits.Work[0].Roots) != 1 || len(f.h.Snapshot().Limits.Work[0].Roots[0].Repairs) != 1 {
				t.Fatal(now)
			}
			roomComplete(t, f, "continue")
			out := collabReceive(t, f.h.AssignedOutcomes())
			if out.Work.Status != WorkCompleted || !out.Work.Settled || len(f.team.Ledger().Entries()) != 3 {
				t.Fatal(out)
			}
		})
	}
}

func TestConnectionArtifactGrantChangeRequiresFreshAuthority(t *testing.T) {
	t.Parallel()

	f := connectionFixture(t, false, false, 2, nil)
	ss := f.start(t, "grant", false)
	artifact, _ := connectionArtifactReview(t, f, ss, "artifact")
	if err := f.h.SetToolGrants("a", "peer", "coordinate", "participant", "work", "review_revise"); err != nil {
		t.Fatal(err)
	}
	if _, err := recipeCall(t, ss["b"], "review", "after-grant", "old artifact authority", artifact.Proposal.ProposalID, ""); !errors.Is(err, ErrReviewRevise) {
		t.Fatal(err)
	}
}

func TestConnectionGuidanceCapacityCancelsAndRetainsEvidence(t *testing.T) {
	t.Parallel()

	f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) { o.Peers = &PeerOptions{MaxProposals: 2} })
	ss := f.start(t, "overflow", false)
	artifact, review := connectionArtifactReview(t, f, ss, "artifact")
	result := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, review.Proposal.ProposalID}, "cannot fit guidance")
	if result.Applied || !errors.Is(result.Err, ErrCollaborationOverflow) {
		t.Fatal(result)
	}
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCancelled || !out.Work.Settled || !errors.Is(f.h.Err(), ErrCollaborationOverflow) || len(out.Work.ReviewRevise.Records) != 2 || out.Work.ReviewRevise.Revisions != 0 {
		t.Fatal(out)
	}
}
