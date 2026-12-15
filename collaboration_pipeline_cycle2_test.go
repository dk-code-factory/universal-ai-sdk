package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestPipelineRuntimePartialFailureViability(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"required", "threshold", "viable-threshold", "viable-required"} {
		for _, failure := range []PipelineFailurePolicy{PipelineFailureCancel, PipelineFailureWait} {
			t.Run(fmt.Sprint(kind, "/", failure), func(t *testing.T) {
				t.Parallel()

				g := pipelineFanInFixture(PipelinePartial)
				j := g.Stages[0].Join
				j.Failure, j.Unsatisfied = failure, PipelineCancelStage
				switch kind {
				case "required":
					j.MinimumSuccessful, j.Required = 0, []string{"left-join"}
				case "threshold":
					j.MinimumSuccessful = 2
				case "viable-required":
					j.MinimumSuccessful, j.Required = 0, []string{"right-join"}
				}
				sessions := make(chan collaborationToolSession, 4)
				cancelled, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				defer once.Do(func() { close(release) })
				backend := backendFunc(func(ctx context.Context, req Request, _ func(Event)) (Response, error) {
					s := collaborationToolSession{ctx, req, make(chan struct{})}
					select {
					case sessions <- s:
					case <-ctx.Done():
						return Response{}, ctx.Err()
					}
					select {
					case <-s.finish:
						if req.Participant == "a" {
							return Response{Text: "genuine failed partial", Accounting: testAccounting()}, errors.New("source failed")
						}
						return Response{Text: "completed", Accounting: testAccounting()}, nil
					case <-ctx.Done():
						if req.Participant == "b" {
							close(cancelled)
							<-release // Actual physical return is distinct from logical cancellation.
						}
						return Response{Text: "cancelled partial", Accounting: testAccounting()}, ctx.Err()
					}
				})
				host := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
					d, err := pipelinePolicy(ctx, r, s)
					if r.Stage != nil && r.Stage.Outcome.Err != nil {
						d.Stage.State = PipelineFailed
					}
					return d, err
				}
				f, input := pipelineFixture(t, g, true, host, nil, backend)
				pipelineSubmit(t, f, input, "partial-failure")
				close(input)
				a, b := collabReceive(t, sessions), collabReceive(t, sessions)
				if a.request.Participant != "a" {
					a, b = b, a
				}
				close(a.finish)
				pipelineWaitAccepted(t, f, "left")
				impossible := kind == "required" || kind == "threshold"
				if impossible && failure == PipelineFailureCancel {
					select {
					case <-cancelled:
					case <-time.After(time.Second):
						t.Fatal("impossible Partial join did not cancel its pending source")
					}
					select {
					case <-f.h.Done():
						t.Fatal("logical cancellation released actual native occupancy")
					default:
					}
					once.Do(func() { close(release) })
				} else {
					select {
					case <-cancelled:
						t.Fatal("viable or wait-policy Partial join cancelled a pending source")
					case <-time.After(20 * time.Millisecond):
					}
					close(b.finish)
				}
				if !impossible {
					target := collabReceive(t, sessions)
					if target.request.Participant != "supervisor" {
						t.Fatal(target.request)
					}
					close(target.finish)
				}
				out := collabReceive(t, f.h.AssignedOutcomes())
				collabDone(t, f.h.Done())
				want := 2
				if !impossible {
					want++
				}
				if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != want {
					t.Fatal(out, f.team.Ledger().Entries())
				}
				for _, r := range pipelineRecords(t, f, out.Work.WorkID) {
					if r.StageID == "left" && r.Kind == "seal" && (r.Dependency.State != PipelineFailed || r.Dependency.Outcome == nil || r.Dependency.Outcome.Err == nil || r.Dependency.Outcome.Result.Text != "genuine failed partial") {
						t.Fatal("failure evidence was fabricated or relabeled", r)
					}
					if r.Kind == "join" && r.State == "committed" && (impossible || len(r.Consumed) != 1 || r.Consumed[0] != "right-join") {
						t.Fatal("Partial consumed a failed or changed selection", r)
					}
				}
				select {
				case extra := <-sessions:
					t.Fatal("unexpected native task", extra.request)
				default:
				}
			})
		}
	}
}

func TestPipelineRuntimeParticipantExactRevisionProtocol(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		for _, ownership := range []bool{false, true} {
			t.Run(fmt.Sprint(prebound, "/", ownership), func(t *testing.T) {
				t.Parallel()

				policy := ParticipantOptions{MetadataVisibility: map[string]ParticipantVisibility{"status": {Self: true}}, SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"a": {Keys: []string{"status"}, MaxValueBytes: 32, MaxUses: 2, MaxLifetime: time.Minute}}}
				decisions := make(chan CoordinatorDecision, 8)
				f, input := pipelineFixture(t, pipelineLinearFixture(false), prebound, pipelinePolicy, func(o *collaborationOptions) {
					o.Participants = &policy
					o.Coordinator.Decisions = decisions
					if ownership {
						ownershipOptions(&o.CollaborationOptions)
					}
				})
				pipelineSubmit(t, f, input, "participant-revisions")
				close(input)
				source := collabReceive(t, f.sessions)
				effects := CoordinatorEffects{SelfUpdates: []SelfUpdateAuthorization{{Participant: "a", Keys: []string{"status"}, MaxUses: 2, ExpiresAt: time.Now().Add(4 * time.Second)}}}
				if _, err := participantExecute(source, map[string]any{"action": "propose", "key": "delegate", "revision": f.h.Snapshot().Coordinator.Revision, "effects": effects}); err != nil {
					t.Fatal("exact current proposal self-staled", err)
				}
				request := collabReceive(t, f.h.CoordinatorRequests())
				for _, record := range f.h.Snapshot().Coordinator.Records {
					if record.Request.ID == request.ID {
						request = record.Request // Host approval uses the privileged original, not the model projection.
					}
				}
				d := coordinatorDecisionFor(request, "delegate", "update")
				d.Effects = request.Effects
				decisions <- d
				if result := coordinatorResultFor(t, f.h, "delegate"); !result.Applied {
					t.Fatal(result.Err)
				}
				view := participantDiscover(t, source)
				if len(view.SelfUpdates) != 1 {
					t.Fatal(view)
				}
				patch := CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "working"}}}}
				update := map[string]any{"action": "self_update", "key": "update", "permit": view.SelfUpdates[0].ID, "revision": view.Revision, "effects": patch}
				first, err := participantExecute(source, update)
				if err != nil {
					t.Fatal("exact discovered revision self-staled", err)
				}
				retry, err := participantExecute(source, update)
				if err != nil || !reflect.DeepEqual(first.(PeerToolResult).Receipt, retry.(PeerToolResult).Receipt) {
					t.Fatal("exact self-update retry lost its retained receipt", first, retry, err)
				}
				conflict := map[string]any{"action": "self_update", "key": "update", "permit": view.SelfUpdates[0].ID, "revision": view.Revision, "effects": CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "changed retry"}}}}}
				if _, err := participantExecute(source, conflict); !errors.Is(err, ErrPeerConflict) {
					t.Fatal("changed retry silently reused a receipt", err)
				}
				wrongPermit := map[string]any{"action": "self_update", "key": "update", "permit": "different-permit", "revision": view.Revision, "effects": patch}
				if _, err := participantExecute(source, wrongPermit); !errors.Is(err, ErrPeerConflict) {
					t.Fatal("mismatched permit reused a receipt", err)
				}
				newKey := map[string]any{"action": "self_update", "key": "different-key", "permit": view.SelfUpdates[0].ID, "revision": view.Revision, "effects": patch}
				if _, err := participantExecute(source, newKey); !errors.Is(err, ErrParticipantPolicy) {
					t.Fatal("different stale key reused an existing receipt", err)
				}
				updated := participantDiscover(t, source)
				if len(updated.SelfUpdates) != 1 || updated.SelfUpdates[0].Remaining != 1 || participantMetadata(updated.Metadata, "a", "status") != "working" {
					t.Fatal(updated)
				}
				// Even another read-only canonical admission remains part of the
				// ordinary full work fingerprint. Only one's own ticket is excluded.
				old := f.h.Snapshot().Coordinator.Revision
				assignedView(t, source)
				current := f.h.Snapshot().Coordinator.Revision
				if current.Peer != old.Peer || current.State != old.State || current.Work == old.Work {
					t.Fatal("fixture did not isolate competing work revision", old, current)
				}
				if _, err := participantExecute(source, map[string]any{"action": "propose", "key": "other-ticket", "revision": old, "effects": patch}); !errors.Is(err, ErrParticipantPolicy) {
					t.Fatal("another callback admission was silently excluded", err)
				}
				// A genuine host policy mutation after discovery invalidates the
				// entire stale transaction; excluding one's own ticket cannot refresh it.
				proposal, err := participantExecute(source, map[string]any{"action": "propose", "key": "stale-approval", "revision": f.h.Snapshot().Coordinator.Revision, "effects": patch})
				if err != nil {
					t.Fatal(err)
				}
				proposalID := proposal.(PeerToolResult).Receipt.ProposalID
				pending := collabReceive(t, f.h.CoordinatorRequests())
				// Self-update publishes its already-applied request too. Match the
				// exact new receipt instead of mistaking that older entry for this wait.
				for pending.Proposal.ProposalID != proposalID {
					pending = collabReceive(t, f.h.CoordinatorRequests())
				}
				for _, record := range f.h.Snapshot().Coordinator.Records {
					if record.Request.ID == pending.ID {
						pending = record.Request
					}
				}
				staleDecision := coordinatorDecisionFor(pending, "stale-approval", "update")
				staleDecision.Effects = pending.Effects
				if err := f.h.SetParticipantPolicy(policy); err != nil {
					t.Fatal(err)
				}
				decisions <- staleDecision
				if result := coordinatorResultFor(t, f.h, "stale-approval"); result.Applied || !errors.Is(result.Err, ErrCoordinatorDecision) {
					t.Fatal("stale host approval accepted", result)
				}
				// Rejection of a stale decision retains its request. Explicit fresh
				// host rejection closes that exact wait before finishing the source.
				reject := coordinatorDecisionFor(pending, "close-stale-request", "reject")
				reject.Revision = f.h.Snapshot().Coordinator.Revision
				decisions <- reject
				if result := coordinatorResultFor(t, f.h, reject.ID); !result.Applied {
					t.Fatal("fresh host rejection failed", result)
				}
				staleEffects := CoordinatorEffects{Patches: []ParticipantPatch{{Participant: "a", Set: map[string]string{"status": "stale"}}}, SelfUpdates: effects.SelfUpdates}
				if _, err := participantExecute(source, map[string]any{"action": "propose", "key": "stale-policy", "revision": updated.Revision, "effects": staleEffects}); !errors.Is(err, ErrParticipantPolicy) {
					t.Fatal("stale whole transaction accepted", err)
				}
				if _, err := participantExecute(source, map[string]any{"action": "self_update", "key": "revoked-permit", "permit": updated.SelfUpdates[0].ID, "revision": f.h.Snapshot().Coordinator.Revision, "effects": patch}); !errors.Is(err, ErrParticipantPolicy) {
					t.Fatal("revoked permit accepted", err)
				}
				beforeRevocation := f.h.Snapshot().Coordinator.Revision
				if err := f.h.SetToolGrants("a", "work", "coordinate", "peer"); err != nil {
					t.Fatal(err)
				}
				if _, err := participantExecute(source, map[string]any{"action": "propose", "key": "revoked-tool", "revision": beforeRevocation, "effects": staleEffects}); !errors.Is(err, ErrCollaborationTools) {
					t.Fatal("revoked tool accepted", err)
				}
				if err := f.h.SetToolGrants("a", "work", "coordinate", "peer", "participant"); err != nil {
					t.Fatal(err)
				}
				if _, err := participantExecute(source, map[string]any{"action": "propose", "key": "old-grant", "revision": beforeRevocation, "effects": staleEffects}); !errors.Is(err, ErrParticipantPolicy) {
					t.Fatal("changed grant revision accepted", err)
				}
				after := participantDiscover(t, source)
				if participantMetadata(after.Metadata, "a", "status") != "working" || len(f.h.Snapshot().Coordinator.Records) != 3 {
					t.Fatal("rejected transaction partially mutated state", after)
				}
				f.h.mu.Lock()
				pendingRoutes := f.h.byID["participant-revisions"].peerActive
				f.h.mu.Unlock()
				if pendingRoutes != 0 {
					t.Fatal("source still owns pending policy routes", pendingRoutes)
				}
				close(source.finish)
				var target collaborationToolSession
				select {
				case target = <-f.sessions:
				case <-time.After(3 * time.Second):
					t.Fatalf("target did not run after participant operations: work=%+v coordinator=%+v", pipelineWorkSnapshot(t, f), f.h.Snapshot().Coordinator)
				}
				close(target.finish)
				out := collabReceive(t, f.h.AssignedOutcomes())
				collabDone(t, f.h.Done())
				if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 2 {
					t.Fatal(out)
				}
			})
		}
	}
}

func TestPipelineRuntimePartialPendingFailureOnlyEdge(t *testing.T) {
	t.Parallel()

	g := pipelineFanInFixture(PipelinePartial)
	j := g.Stages[0].Join
	j.MinimumSuccessful, j.Failure, j.Unsatisfied = 2, PipelineFailureCancel, PipelineCancelStage
	third := g.Stages[2]
	third.ID, third.Participant = "failure-only", "supervisor"
	entered, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	third.Input.Mode = PipelineTransform
	third.Input.Apply = func(ctx context.Context, in PipelineTransformInput) (PipelineValue, error) {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		<-release
		return *in.Root, nil
	}
	g.Stages = append(g.Stages, third)
	g.Stages[0].Dependencies = append(g.Stages[0].Dependencies, "failure-join")
	g.Stages[0].Input.Sources = append(g.Stages[0].Input.Sources, PipelineTransformSource{EdgeID: "failure-join", Kind: PipelineText})
	g.Edges = append(g.Edges, PipelineEdge{ID: "failure-join", From: third.ID, To: "join", Kind: PipelineText, Condition: PipelineEdgeFailure})
	sessions := make(chan collaborationToolSession, 4)
	backend := backendFunc(func(ctx context.Context, req Request, _ func(Event)) (Response, error) {
		s := collaborationToolSession{ctx, req, make(chan struct{})}
		select {
		case sessions <- s:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		select {
		case <-s.finish:
			return Response{Text: "actual failed partial", Accounting: testAccounting()}, errors.New("failed source")
		case <-ctx.Done():
			return Response{Text: "actual cancelled partial", Accounting: testAccounting()}, ctx.Err()
		}
	})
	host := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
		d, err := pipelinePolicy(ctx, r, s)
		if r.Stage != nil && r.Stage.Outcome.Err != nil {
			d.Stage.State = PipelineFailed
		}
		return d, err
	}
	f, input := pipelineFixture(t, g, true, host, nil, backend)
	pipelineSubmit(t, f, input, "failure-only-viability")
	close(input)
	collabDone(t, entered)
	a, b := collabReceive(t, sessions), collabReceive(t, sessions)
	if a.request.Participant != "a" {
		a, b = b, a
	}
	close(a.finish)
	pipelineWaitAccepted(t, f, "left")
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("failure-only pending edge falsely counted toward success threshold")
	}
	collabDone(t, b.ctx.Done())
	select {
	case <-f.h.Done():
		t.Fatal("held cancelled source callback was physically released")
	default:
	}
	once.Do(func() { close(release) })
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(out)
	}
	for _, a := range out.Work.Assignments {
		if (a.PipelineStageID == "failure-only" || a.PipelineStageID == "join") && (a.TaskID != "" || a.Outcome != nil) {
			t.Fatal("callback-only cancellation fabricated native work", a)
		}
	}
}
