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

func connectionFixture(t *testing.T, prebound, bounded bool, concurrency int, adjust func(*CollaborationOptions)) *assignedFixture {
	return newAssignedFixture(t, prebound, concurrency, rejectWorkPolicy, func(o *CollaborationOptions) {
		o.Connection = &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: &ReviewReviseOptions{Author: "a", Reviewer: "b"}}
		o.Coordinator = &CoordinatorOptions{Decisions: make(chan CoordinatorDecision, 32)}
		if bounded {
			o.Room = &CollaborationRoomOptions{MaxAdmittedWork: 1, MaxElapsed: 8 * time.Second}
		}
		if adjust != nil {
			adjust(o)
		}
	})
}
func recipeCall(t *testing.T, s collaborationToolSession, action, key, content, artifact, request string) (PeerReceipt, error) {
	t.Helper()
	args := map[string]any{"action": action, "key": key, "content": content}
	if artifact != "" {
		args["artifact"] = artifact
	}
	if request != "" {
		args["request"] = request
	}
	out, err := assignedTool(t, s, "review_revise", args)
	if err != nil {
		return PeerReceipt{}, err
	}
	return *out.(PeerToolResult).Receipt, nil
}
func connectionDecision(t *testing.T, f *assignedFixture, req CoordinatorRequest, kind string, target *ReviewRepairTarget, guidance string) CoordinatorResult {
	t.Helper()
	d := CoordinatorDecision{ID: newID(), RequestID: req.ID, ProposalID: req.Proposal.ProposalID, WorkID: req.Proposal.WorkID, Kind: kind, Revision: f.h.Snapshot().Coordinator.Revision, RepairTarget: target, Guidance: guidance}
	if kind == "accept" {
		for _, p := range req.Proposal.Candidates {
			d.Recipients = append(d.Recipients, p.Participant)
		}
	}
	f.h.coordinatorDecision(d)
	for {
		r := collabReceive(t, f.h.CoordinatorResults())
		if r.Decision.ID == d.ID {
			return r
		}
	}
}
func connectionInbox(t *testing.T, f *assignedFixture, s collaborationToolSession) []PeerDelivery {
	t.Helper()
	collabEventually(t, func() bool {
		for _, r := range f.h.Snapshot().Peers.Routes {
			for _, d := range r.Deliveries {
				if d.Participant == s.request.Participant && d.State == "waiting" {
					return true
				}
			}
		}
		return false
	})
	out, err := assignedTool(t, s, "peer", map[string]any{"action": "receive"})
	if err != nil {
		t.Fatal(err)
	}
	return out.(PeerToolResult).Deliveries
}
func connectionArtifactReview(t *testing.T, f *assignedFixture, s map[string]collaborationToolSession, key string) (CoordinatorRequest, CoordinatorRequest) {
	t.Helper()
	if _, err := recipeCall(t, s["a"], "artifact", key, "original", "", ""); err != nil {
		t.Fatal(err)
	}
	artifact := collabReceive(t, f.h.CoordinatorRequests())
	if r := connectionDecision(t, f, artifact, "accept", nil, ""); !r.Applied {
		t.Fatal(r)
	}
	deliveries := connectionInbox(t, f, s["b"])
	if len(deliveries) != 1 || deliveries[0].Content != "original" {
		t.Fatal(deliveries)
	}
	if _, err := recipeCall(t, s["b"], "review", "review-"+key, "please fix", artifact.Proposal.ProposalID, ""); err != nil {
		t.Fatal(err)
	}
	return artifact, collabReceive(t, f.h.CoordinatorRequests())
}
func TestConnectionCausalRepairBothOrdersAndSealing(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, bounded := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, "/", bounded), func(t *testing.T) {
				t.Parallel()

				f := connectionFixture(t, prebound, bounded, 2, nil)
				sessions := f.start(t, "work", false)
				// Clean intake closure precedes any proposal; admitted recipe still progresses.
				if !bounded {
					close(f.input)
				}
				artifact, review := connectionArtifactReview(t, f, sessions, "artifact")
				original := f.h.Snapshot().Peers.Routes[0]
				target := &ReviewRepairTarget{ArtifactID: artifact.Proposal.ProposalID, EvidenceID: review.Proposal.ProposalID}
				decision := connectionDecision(t, f, review, "request_repair", target, "host bounded guidance")
				if !decision.Applied {
					t.Fatal(decision)
				}
				guidance := connectionInbox(t, f, sessions["a"])
				if len(guidance) != 1 || guidance[0].Repair == nil || guidance[0].Participant != "a" || guidance[0].SenderTaskID != artifact.Proposal.TaskID {
					t.Fatal(guidance)
				}
				waitID := guidance[0].Repair.RequestID
				if _, err := recipeCall(t, sessions["b"], "repair", "forged", "wrong", "", waitID); !errors.Is(err, ErrReviewRevise) {
					t.Fatal(err)
				}
				if _, err := recipeCall(t, sessions["a"], "repair", "unknown-wait", "wrong", "", "unknown"); !errors.Is(err, ErrReviewRevise) {
					t.Fatal(err)
				}
				if f.h.Snapshot().AssignedWork[0].ReviewRevise.Revisions != 0 {
					t.Fatal("invalid repair consumed author cap")
				}
				receipt, err := recipeCall(t, sessions["a"], "repair", "child", "fixed", "", waitID)
				if err != nil {
					t.Fatal(err)
				}
				child := collabReceive(t, f.h.CoordinatorRequests())
				ref := child.Proposal.ReviewRevise
				if child.RootID != artifact.RootID || child.ParentID != waitID || child.Attempt != 1 || ref.EvidenceID != review.Proposal.ProposalID || ref.DecisionID != decision.Decision.ID || ref.Guidance != "host bounded guidance" || child.Proposal.Participant != "a" || child.Proposal.TaskID != sessions["a"].request.TaskID {
					t.Fatal(child)
				}
				again, err := recipeCall(t, sessions["a"], "repair", "child", "fixed", "", waitID)
				if err != nil || again != receipt {
					t.Fatal(again, err)
				}
				if _, err := recipeCall(t, sessions["a"], "repair", "child", "changed", "", waitID); !errors.Is(err, ErrPeerConflict) {
					t.Fatal(err)
				}
				if _, err := recipeCall(t, sessions["b"], "review", "stale", "old review", artifact.Proposal.ProposalID, ""); !errors.Is(err, ErrReviewRevise) {
					t.Fatal(err)
				}
				// Lost-output retries retain the first receipt even after a child has
				// advanced the current artifact. They add no causal record or charge.
				beforeRetry := f.h.Snapshot()
				for _, retry := range []struct{ alias, action, key, content, artifact, proposal string }{
					{"a", "artifact", "artifact", "original", "", artifact.Proposal.ProposalID},
					{"b", "review", "review-artifact", "please fix", artifact.Proposal.ProposalID, review.Proposal.ProposalID},
				} {
					r, err := recipeCall(t, sessions[retry.alias], retry.action, retry.key, retry.content, retry.artifact, "")
					if err != nil || r != (PeerReceipt{ProposalID: retry.proposal, WorkID: "work", State: "proposed"}) {
						t.Fatal("historical exact retry", r, err)
					}
					if _, err := recipeCall(t, sessions[retry.alias], retry.action, retry.key, "changed", retry.artifact, ""); !errors.Is(err, ErrPeerConflict) {
						t.Fatal("changed retry", err)
					}
				}
				afterRetry := f.h.Snapshot()
				if len(afterRetry.Coordinator.Records) != len(beforeRetry.Coordinator.Records) || afterRetry.Limits.Accepted != beforeRetry.Limits.Accepted || afterRetry.AssignedWork[0].ReviewRevise.Revisions != 1 {
					t.Fatal("retry created work", afterRetry)
				}
				snap := f.h.Snapshot()
				if snap.AssignedWork[0].Status != WorkPending || snap.AssignedWork[0].ReviewRevise.Revisions != 1 || !reflect.DeepEqual(original, snap.Peers.Routes[0]) {
					t.Fatal(snap)
				}
				projected := snap.AssignedWork[0].ReviewRevise
				projected.Records[0].Reference.Guidance = "mutation"
				if f.h.Snapshot().AssignedWork[0].ReviewRevise.Records[0].Reference.Guidance == "mutation" {
					t.Fatal("snapshot alias")
				}
				if len(snap.Limits.Work[0].Roots) != 1 || len(snap.Limits.Work[0].Roots[0].Repairs) != 1 {
					t.Fatal(snap.Limits)
				}
				if r := connectionDecision(t, f, child, "accept", nil, ""); !r.Applied {
					t.Fatal(r)
				}
				connectionInbox(t, f, sessions["b"])
				close(sessions["a"].finish)
				close(sessions["b"].finish)
				collabEventually(t, func() bool {
					s := f.h.Snapshot().AssignedWork[0]
					return s.Assignments[0].Outcome != nil && s.Assignments[1].Outcome != nil
				})
				if s := f.h.Snapshot().AssignedWork[0]; s.Status != WorkPending || s.Settled {
					t.Fatal(s)
				}
				_ = f.h.Stop()
				collabDone(t, f.h.Done())
				if f.h.Snapshot().AssignedWork[0].Status != WorkCancelled {
					t.Fatal(f.h.Snapshot())
				}
				if len(f.team.Ledger().Entries()) != 2 {
					t.Fatal("inbox recipe fabricated native accounting", f.team.Ledger().Entries())
				}
			})
		}
	}
}
func TestConnectionRevisionBoundaryAndHostAcceptance(t *testing.T) {
	t.Parallel()

	for _, cap := range []int{0, 1} {
		for _, mode := range []string{"cancel", "await_policy"} {
			t.Run(fmt.Sprint(cap, "/", mode), func(t *testing.T) {
				t.Parallel()

				f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) {
					o.Connection.ReviewRevise.MaxRevisions = &cap
					o.Connection.ReviewRevise.Exhaustion = mode
					o.AssignedWork.StatusPolicy = acceptWorkPolicy
				})
				s := f.start(t, "limit", false)
				artifact, review := connectionArtifactReview(t, f, s, "initial")
				if cap == 1 {
					if r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, review.Proposal.ProposalID}, "fix"); !r.Applied {
						t.Fatal(r)
					}
					guidance := connectionInbox(t, f, s["a"])
					if _, err := recipeCall(t, s["a"], "repair", "child", "revised", "", guidance[0].Repair.RequestID); err != nil {
						b, _ := json.Marshal(f.h.Snapshot())
						t.Fatalf("%v snapshot=%s", err, b)
					}
					artifact = collabReceive(t, f.h.CoordinatorRequests())
					if r := connectionDecision(t, f, artifact, "accept", nil, ""); !r.Applied {
						t.Fatal(r)
					}
					connectionInbox(t, f, s["b"])
					// The last legal child remains reviewable and pending until host policy.
					if _, err := recipeCall(t, s["b"], "review", "last-review", "still needs fix", artifact.Proposal.ProposalID, ""); err != nil {
						t.Fatal(err)
					}
					review = collabReceive(t, f.h.CoordinatorRequests())
					if f.h.Snapshot().AssignedWork[0].Status != WorkPending {
						t.Fatal("last child canceled early")
					}
				}
				r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, review.Proposal.ProposalID}, "one too many")
				if !errors.Is(r.Err, ErrReviewReviseExhausted) || r.Applied {
					t.Fatal(r)
				}
				snapshot := f.h.Snapshot().AssignedWork[0]
				if snapshot.ReviewRevise.Revisions != cap || snapshot.ReviewRevise.Phase != "exhausted" {
					t.Fatal(snapshot)
				}
				if mode == "cancel" {
					if snapshot.Status != WorkCancelled {
						t.Fatal(snapshot)
					}
				} else {
					close(s["a"].finish)
					close(s["b"].finish)
					collabEventually(t, func() bool {
						v := f.h.Snapshot().AssignedWork[0]
						return v.Assignments[0].Outcome != nil && v.Assignments[1].Outcome != nil
					})
					snapshot = f.h.Snapshot().AssignedWork[0]
					f.proposals <- WorkStatusProposal{WorkID: "limit", Key: "host", Kind: "completion", Content: "host inspected exact evidence", Revision: snapshot.Revision}
					out := collabReceive(t, f.h.AssignedOutcomes())
					if out.Work.Status != WorkCompleted || !out.Work.Settled {
						t.Fatal(out)
					}
				}
			})
		}
	}
}
func TestConnectionProfileAndRecipeBypass(t *testing.T) {
	t.Parallel()

	f := connectionFixture(t, false, false, 2, nil)
	if err := f.h.Attach("third", f.agents[0]); !errors.Is(err, ErrConnectionConfiguration) {
		t.Fatal(err)
	}
	f.input <- roomOne("single")
	if a := collabReceive(t, f.h.AssignedAdmissions()); a.Admitted || !errors.Is(a.Err, ErrConnectionConfiguration) {
		t.Fatal(a)
	}
	s := f.start(t, "exact", false)
	if _, err := assignedTool(t, s["a"], "peer", map[string]any{"action": "propose", "key": "bypass", "content": "unbounded artifact", "recipients": []string{"b"}}); !errors.Is(err, ErrReviewRevise) {
		t.Fatal(err)
	}
	if _, err := recipeCall(t, s["b"], "artifact", "wrong-author", "artifact", "", ""); !errors.Is(err, ErrReviewRevise) {
		t.Fatal(err)
	}
	artifact, review := connectionArtifactReview(t, f, s, "artifact")
	if r := connectionDecision(t, f, review, "revise", nil, "repair reviewer"); !errors.Is(r.Err, ErrReviewRevise) {
		t.Fatal(r)
	}
	if r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, "forged"}, "wrong evidence"); !errors.Is(r.Err, ErrReviewRevise) {
		t.Fatal(r)
	}
	if r := connectionDecision(t, f, review, "reject", nil, ""); !r.Applied {
		t.Fatal(r)
	}
	if f.h.Snapshot().AssignedWork[0].ReviewRevise.Revisions != 0 {
		t.Fatal("rejection consumed revision")
	}
}

func TestConnectionPolicyRejectsSupersededEvidence(t *testing.T) {
	t.Parallel()

	entered := make(chan AssignedWorkSnapshot, 1)
	release := make(chan struct{})
	f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) {
		o.AssignedWork.StatusPolicy = func(c context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
			entered <- s
			select {
			case <-release:
			case <-c.Done():
			}
			return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
		}
	})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	sessions := f.start(t, "stale-policy", false)
	if _, err := assignedReport(t, sessions["a"], "completion", "before-artifact"); err != nil {
		t.Fatal(err)
	}
	captured := collabReceive(t, entered)
	if captured.ReviewRevise == nil || captured.ReviewRevise.CurrentArtifactID != "" {
		t.Fatal(captured)
	}
	if _, err := recipeCall(t, sessions["a"], "artifact", "new", "artifact", "", ""); err != nil {
		t.Fatal(err)
	}
	close(release)
	r := collabReceive(t, f.h.WorkStatusResults())
	if !errors.Is(r.Err, ErrWorkStatusStale) || f.h.Snapshot().AssignedWork[0].Status != WorkPending {
		t.Fatal(r)
	}
}

func TestConnectionSupervisorRecipeAtConcurrencyOne(t *testing.T) {
	t.Parallel()

	runConnectionSupervisorRecipe(t, false, false)
}
func TestConnectionSupervisorHostAcceptance(t *testing.T) {
	t.Parallel()

	runConnectionSupervisorRecipe(t, false, true)
}
func TestConnectionSupervisorWithOwnership(t *testing.T) {
	t.Parallel()

	runConnectionSupervisorRecipe(t, true, true)
}
func runConnectionSupervisorRecipe(t *testing.T, ownership, accept bool) {
	f := newSupervisorFixture(t, 1, SupervisorOptions{AllowStatusSuggestions: true}, func(o *CollaborationOptions) {
		o.Work = nil
		o.AssignedWork = &AssignedWorkOptions{StatusPolicy: rejectWorkPolicy}
		if accept {
			o.AssignedWork.StatusPolicy = acceptWorkPolicy
		}
		if ownership {
			ownershipOptions(o)
		}
		o.Connection = &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: &ReviewReviseOptions{Author: "a", Reviewer: "b", MaxRevisions: func() *int { n := 1; return &n }()}}
		o.Room = &CollaborationRoomOptions{MaxAdmittedWork: 1, MaxElapsed: 10 * time.Second}
	}, func(f *supervisorFixture, o *Options, _ *SupervisorOptions) {
		// Queue-time publication owns no execution permit. Acknowledge all
		// source native settlement before the first model evaluates a W3 view.
		o.OnEvent = func(e Event) {
			if e.Type != "task.queued" || e.Participant != "coordinator" {
				return
			}
			timeout := time.NewTimer(2 * time.Second)
			defer timeout.Stop()
			for {
				f.h.mu.Lock()
				w := f.h.byID[e.WorkID]
				ready := w != nil && w.nativeActive == 1
				if ready {
					for _, a := range w.assigned.assignments {
						if a.row.Outcome == nil {
							ready = false
						}
					}
				}
				// Native settlement wakes peer delivery recorders. Their retained
				// outcomes must also settle before the supervisor freezes its view.
				if ready {
					for _, route := range f.h.peers.routes {
						if route.work != w {
							continue
						}
						for _, delivery := range route.deliveries {
							if !delivery.terminal {
								ready = false
							}
						}
					}
				}
				f.h.mu.Unlock()
				if ready {
					return
				}
				select {
				case <-f.h.context.Done():
					return
				case <-timeout.C:
					t.Error("supervisor preparation source settlement timeout")
					return
				default:
					runtime.Gosched()
				}
			}
		}
	})
	f.assigned <- assignedInput("c4-recipe", false)
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	// Initial reports are independent; one native permit never waits on a peer.
	for i := 0; i < 2; i++ {
		s := collabReceive(t, f.sessions)
		if s.request.Participant == "a" {
			if _, err := recipeCall(t, s, "artifact", "artifact", "original", "", ""); err != nil {
				t.Fatal(err)
			}
		}
		close(s.finish)
	}
	artifactCall := collabReceive(t, f.calls)
	artifact := artifactCall.request.Request
	supervisorSend(artifactCall, supervisorReplyFor(artifactCall, "accept"))
	result := collabReceive(t, f.h.SupervisorResults())
	if result.Err != nil || result.Decision == nil || !result.Decision.Applied {
		t.Fatal(result)
	}
	reviewer := collabReceive(t, f.sessions)
	if reviewer.request.Participant != "b" {
		t.Fatal(reviewer.request)
	}
	if _, err := recipeCall(t, reviewer, "review", "review", "please fix", artifact.Proposal.ProposalID, ""); err != nil {
		t.Fatal(err)
	}
	close(reviewer.finish)
	reviewCall := collabReceive(t, f.calls)
	reply := supervisorReplyFor(reviewCall, "request_repair")
	reply.Decision.RepairTarget = &ReviewRepairTarget{ArtifactID: artifact.Proposal.ProposalID, EvidenceID: reviewCall.request.Request.Proposal.ProposalID}
	reply.Decision.Guidance = "host reviewed C4 guidance"
	supervisorSend(reviewCall, reply)
	result = collabReceive(t, f.h.SupervisorResults())
	if result.Err != nil || result.Decision == nil || !result.Decision.Applied {
		t.Fatal(result)
	}
	author := collabReceive(t, f.sessions)
	var delivery PeerDelivery
	if err := json.Unmarshal([]byte(author.request.Prompt), &delivery); err != nil {
		t.Fatal(err)
	}
	if author.request.Participant != "a" || delivery.Repair == nil || delivery.Repair.RootID != artifact.RootID {
		t.Fatal(author.request, delivery)
	}
	if _, err := recipeCall(t, author, "repair", "child", "revised", "", delivery.Repair.RequestID); err != nil {
		t.Fatal(err)
	}
	close(author.finish)
	childCall := collabReceive(t, f.calls)
	if childCall.request.Request.RootID != artifact.RootID || childCall.request.Request.Proposal.TaskID != author.request.TaskID {
		t.Fatal(childCall.request)
	}
	supervisorSend(childCall, supervisorReplyFor(childCall, "accept"))
	result = collabReceive(t, f.h.SupervisorResults())
	if result.Err != nil || result.Decision == nil || !result.Decision.Applied {
		t.Fatal(result)
	}
	finalReviewer := collabReceive(t, f.sessions)
	if finalReviewer.request.Participant != "b" {
		t.Fatal(finalReviewer.request)
	}
	if accept {
		if _, err := recipeCall(t, finalReviewer, "review", "final-review", "accepted exact last child", childCall.request.Request.Proposal.ProposalID, ""); err != nil {
			t.Fatal(err)
		}
	}
	close(finalReviewer.finish)
	if accept {
		finalCall := collabReceive(t, f.calls)
		finalReply := supervisorReplyFor(finalCall, "reject")
		if ownership {
			finalReply.Status = &SupervisorStatusSuggestion{Revision: finalCall.request.Status.Revision, Key: "native-final", Kind: "completion", Content: "model suggestion subject to host policy"}
		}
		supervisorSend(finalCall, finalReply)
		result = collabReceive(t, f.h.SupervisorResults())
		if result.Err != nil || result.Decision == nil || !result.Decision.Applied {
			t.Fatal(result)
		}
		if ownership {
			status := collabReceive(t, f.h.WorkStatusResults())
			if status.Err != nil || status.State != "committed" {
				t.Fatal(status)
			}
			collabEventually(t, func() bool {
				return f.h.Snapshot().Supervisor.Records[len(f.h.Snapshot().Supervisor.Records)-1].StatusResult != nil
			})
			records := f.h.Snapshot().Supervisor.Records
			result = records[len(records)-1]
		}
	}
	collabEventually(t, func() bool {
		return f.h.Snapshot().Limits.InFlight == 0 && f.h.Snapshot().Delivery.OutstandingIntents == 0
	})
	if ownership && accept {
		collabDone(t, f.h.Done())
	}
	snapshot := f.h.Snapshot()
	expectedStatus := WorkPending
	if ownership && accept {
		expectedStatus = WorkCompleted
	}
	expectedParticipants := 2
	if ownership && accept {
		expectedParticipants = 0
	}
	if snapshot.AssignedWork[0].Status != expectedStatus || snapshot.AssignedWork[0].ReviewRevise.Revisions != 1 || snapshot.Supervisor.Participant != "coordinator" || len(snapshot.Participants) != expectedParticipants {
		t.Fatal(snapshot)
	}
	// Every actual assignment/fallback/repair/supervisor task has one accounting row.
	expected := 8
	if accept {
		expected++
	}
	if len(f.team.Ledger().Entries()) != expected || snapshot.Limits.Accepted != uint64(expected) {
		t.Fatal("actual task accounting", len(f.team.Ledger().Entries()), snapshot.Limits)
	}
	if accept && !ownership {
		w := snapshot.AssignedWork[0]
		// Final semantic status still comes only from the Go policy, after final review.
		f.h.hostWorkProposal(WorkStatusProposal{WorkID: w.WorkID, Revision: w.Revision, Key: "final-host", Kind: "completion", Content: "host inspected final child and review"})
		out := collabReceive(t, f.h.AssignedOutcomes())
		if out.Work.Status != WorkCompleted || !out.Work.Settled || out.Work.ReviewRevise.Revisions != 1 {
			t.Fatal(out)
		}
	} else if ownership && accept {
		out := collabReceive(t, f.h.AssignedOutcomes())
		if out.Work.Status != WorkCompleted || !out.Work.Settled || result.StatusResult == nil || result.StatusResult.Err != nil || result.StatusResult.State != "committed" {
			t.Fatal(out, result)
		}
	} else {
		_ = f.h.Stop()
	}
	collabDone(t, f.h.Done())
}

func TestConnectionRepeatedRoots(t *testing.T) {
	t.Parallel()

	f := connectionFixture(t, false, false, 2, func(o *CollaborationOptions) {
		o.AssignedWork.StatusPolicy = acceptWorkPolicy
		o.Delivery = &WorkDeliveryOptions{MaxActive: 2}
	})
	for _, id := range []string{"one", "two", "three"} {
		f.input <- assignedInput(id, false)
		if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
			t.Fatal(a)
		}
		sessions := map[string]collaborationToolSession{}
		for i := 0; i < 2; i++ {
			s := collabReceive(t, f.sessions)
			sessions[s.request.Participant] = s
		}
		artifact, review := connectionArtifactReview(t, f, sessions, "same-key")
		if r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{artifact.Proposal.ProposalID, review.Proposal.ProposalID}, "one repair each"); !r.Applied {
			t.Fatal(r)
		}
		guidance := connectionInbox(t, f, sessions["a"])
		if _, err := recipeCall(t, sessions["a"], "repair", "same-child-key", "fixed", "", guidance[0].Repair.RequestID); err != nil {
			t.Fatal(err)
		}
		child := collabReceive(t, f.h.CoordinatorRequests())
		if r := connectionDecision(t, f, child, "accept", nil, ""); !r.Applied {
			t.Fatal(r)
		}
		connectionInbox(t, f, sessions["b"])
		for _, s := range sessions {
			close(s.finish)
		}
		collabEventually(t, func() bool {
			for _, w := range f.h.Snapshot().AssignedWork {
				if w.WorkID == id {
					return w.Assignments[0].Outcome != nil && w.Assignments[1].Outcome != nil
				}
			}
			return false
		})
		state := roomStatus(t, f, id)
		f.proposals <- WorkStatusProposal{WorkID: id, Revision: state.Revision, Key: "finish", Kind: "completion", Content: "host"}
		out := collabReceive(t, f.h.AssignedOutcomes())
		if out.Work.WorkID != id || out.Work.ReviewRevise.Revisions != 1 || !out.Work.Settled {
			t.Fatal(out)
		}
	}
	close(f.input)
	collabDone(t, f.h.Done())
	if len(f.team.Ledger().Entries()) != 6 {
		t.Fatal(f.team.Ledger().Entries())
	}
}
