package collab_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/collab"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
	"reflect"
	"sync"
	"testing"
	"time"
)

func conformanceConnectionFactory(bounded, prebound bool) conformanceFactory {
	name := "connection/persistent/"
	if bounded {
		name = "connection/bounded/"
	}
	if prebound {
		name += "prebound"
	} else {
		name += "generic"
	}
	pair := [2]string{"a", "b"}
	return conformanceFactory{Name: name, Bounded: bounded, Prebound: prebound, Pair: &pair, Operations: agents.ConnectionOperations,
		SeedSettings: func(s *conformanceSettings) {
			s.Groups = nil
			s.ConnectionRecipe = &agents.ReviewReviseOptions{Author: "a", Reviewer: "b"}
		},
		Work: func(id, focus string) agents.AssignedWork {
			other := "a"
			if focus == other {
				other = "b"
			}
			return conformanceWork(id, focus, other)
		},
		New: func(ctx context.Context, s conformanceSettings) (conformancePattern, conformanceInput, error) {
			if len(s.Groups) != 0 {
				panic("Connection scenario requested unsupported initial Groups")
			}
			work := make(chan collab.Work, 32)
			if s.NilWork {
				work = nil
			}
			control := make(chan collab.Control, 32)
			var once sync.Once
			input := conformanceInput{Send: func(ctx context.Context, w agents.AssignedWork) error {
				select {
				case work <- w:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}, Seal: func() { once.Do(func() { close(work) }) }, Buffered: func() int { return len(work) }, Control: control}
			o := collab.ConnectionOptions{Participants: pair, Work: work, Control: control, ReviewRevise: s.ConnectionRecipe, Collaboration: s.Common}
			var c *collab.Connection
			var err error
			if bounded {
				c, err = collab.RunConnection(ctx, collab.RunConnectionOptions{ConnectionOptions: o, MaxAdmittedWork: s.MaxAdmittedWork, MaxElapsed: s.MaxElapsed})
			} else {
				c, err = collab.NewConnection(ctx, o)
			}
			if c == nil {
				return nil, input, err
			}
			return c, input, err
		}}
}

func conformanceConnectionEpochs(t *testing.T, factory conformanceFactory) {
	var f *conformanceFixture
	var gate *collabfixture.Barrier
	catalog := factory.Operations
	factory.Operations = func() []agents.CollaborationOperation {
		return append(catalog(), agents.CollaborationOperation{Name: "epoch_hold", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
			return nil, gate.Arrive(f.ctx)
		}})
	}
	f = conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
	})
	gate = conformanceBarrier(f)
	malformed := conformanceWork("unowned")
	malformed.Assignments = []agents.WorkAssignment{{Claimable: true, Candidates: []string{"a", "b"}, Responsibility: "unowned"}, {Participant: "b", Responsibility: "review"}}
	if r := conformanceSubmit(t, f, malformed); r.Admitted || !errors.Is(r.Err, agents.ErrConnectionConfiguration) {
		t.Fatal("claimable Connection admitted", r)
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "epochs", "a"))
	initial := conformanceTurns(t, f, "epochs", "a", "b")
	old := initial["a"]
	conformanceNative(t, f, initial["b"])
	conformanceNativeSettled(t, f, "epochs", "b")
	before := conformanceState(t, f, "epochs")
	a := conformanceAssignment(before, "a")
	claim := agents.WorkOwnershipChange{WorkID: "epochs", AssignmentID: a.AssignmentID, Revision: before.Revision, Epoch: a.Epoch, Kind: "claim", Participant: "a"}
	_, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "owned-claim", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{claim}})
	conformanceError(t, e, agents.ErrWorkOwnership)
	reply := make(chan conformanceReply, 1)
	old.commands <- conformanceCommand{operation: "epoch_hold", input: map[string]any{}, reply: reply}
	if e := gate.Wait(f.ctx); e != nil {
		t.Fatal(e)
	}
	rev := f.pattern.Snapshot().WorkOwnership.Revision
	results := make(chan agents.WorkTransactionResult, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := claim
			c.Kind = "reassign"
			c.Content = "fresh explicit same-alias instruction"
			r, _ := f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: fmt.Sprint("epoch-race-", i), Revision: rev, Ownership: []agents.WorkOwnershipChange{c}})
			results <- r
		}(i)
	}
	joined := make(chan struct{})
	go func() { wg.Wait(); close(joined) }()
	conformanceWait(t, f.ctx, joined)
	wins := 0
	var winner agents.WorkTransactionResult
	for i := 0; i < 2; i++ {
		r := conformanceReceive(t, f.ctx, results)
		if r.Applied {
			wins++
			winner = r
		} else if !errors.Is(r.Err, agents.ErrWorkOwnership) {
			t.Fatal(r)
		}
	}
	if wins != 1 {
		t.Fatal("multiple epoch owners", wins)
	}
	retry, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, winner.Transaction)
	if e != nil || !retry.Applied || retry.ID != winner.ID {
		t.Fatal(retry, e)
	}
	snapshot := f.pattern.Snapshot()
	if len(snapshot.WorkOwnership.Fences) != 1 || snapshot.WorkOwnership.Fences[0].PhysicalSettled {
		t.Fatal("invented physical return", snapshot.WorkOwnership)
	}
	fence := snapshot.WorkOwnership.Fences[0]
	current := conformanceState(t, f, "epochs")
	next := conformanceAssignment(current, "a")
	if next.Epoch != a.Epoch+1 || next.AgentID != a.AgentID {
		t.Fatal("same alias changed instance", next)
	}
	c := agents.WorkOwnershipChange{WorkID: "epochs", AssignmentID: next.AssignmentID, Revision: current.Revision, Epoch: next.Epoch, Kind: "continue", Participant: "a", Content: "explicit fresh continuation"}
	_, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "physical-block", Revision: snapshot.WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{c}})
	conformanceError(t, e, agents.ErrWorkUnresolved)
	r, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "reconcile-epoch", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Reconciliations: []agents.WorkReconciliation{{WorkID: "epochs", FenceID: fence.ID, Revision: current.Revision, FenceRevision: fence.Revision, Outcome: "abandoned", Reason: "host inspected exact old task"}}})
	if e != nil || !r.Applied {
		t.Fatal(r, e)
	}
	current = conformanceState(t, f, "epochs")
	c.Revision = current.Revision
	_, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "still-old-physical", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{c}})
	conformanceError(t, e, agents.ErrWorkUnresolved)
	conformanceNoTurn(t, f)
	gate.Release()
	conformanceReceive(t, f.ctx, reply)
	conformanceFinish(t, f, old, agents.Response{Text: "old immutable partial"}, nil)
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return s.WorkOwnership.Fences[0].PhysicalSettled })
	current = conformanceState(t, f, "epochs")
	c.Revision = current.Revision
	r, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "continue-epoch", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{c}})
	if e != nil || !r.Applied {
		t.Fatal(r, e)
	}
	fresh := conformanceTurns(t, f, "epochs", "a")["a"]
	if fresh.call.AgentID != old.call.AgentID || fresh.call.TaskID == old.call.TaskID {
		t.Fatal("replayed identity", fresh.call)
	}
	conformanceNative(t, f, fresh)
	conformanceNativeSettled(t, f, "epochs", "a")
	conformanceAccept(t, f, "epochs")
	out := conformanceTerminal(t, f, "epochs", agents.WorkCompleted)
	if len(out.Work.History) != 1 || out.Work.History[0].TaskID != old.call.TaskID || out.Work.History[0].Epoch != a.Epoch || out.Work.History[0].Outcome == nil || !out.Work.Deadline.Equal(before.Deadline) {
		t.Fatal("old epoch evidence lost", out)
	}
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 3)
}

func TestPatternConformanceConnection(t *testing.T) {
	t.Parallel()

	for _, bounded := range []bool{false, true} {
		for _, prebound := range []bool{false, true} {
			factory := conformanceConnectionFactory(bounded, prebound)
			t.Run(factory.Name, func(t *testing.T) {
				t.Parallel()

				t.Run("S02_pair_profile", func(t *testing.T) {
					t.Parallel()
					conformanceConnectionProfile(t, factory)
				})
				t.Run("S15_causal_repair", func(t *testing.T) {
					t.Parallel()
					conformanceConnectionRepair(t, factory)
				})
				for _, exhaustion := range []string{"cancel", "await_policy"} {
					t.Run("S10_revision_"+exhaustion, func(t *testing.T) {
						t.Parallel()
						conformanceConnectionExhaustion(t, factory, exhaustion)
					})
				}
				t.Run("S15_artifact_continuation", func(t *testing.T) {
					t.Parallel()
					conformanceConnectionContinuation(t, factory)
				})
				t.Run("S06_W3_C4_recipe", func(t *testing.T) {
					t.Parallel()
					conformanceConnectionSupervisorRecipe(t, factory)
				})
				for _, mode := range []string{"accept", "refuse", "stale", "cancel"} {
					t.Run("S06_W3_C4_policy_"+mode, func(t *testing.T) {
						t.Parallel()
						conformanceConnectionSupervisorPolicy(t, factory, mode)
					})
				}
			})
		}
	}
}

// Constructor negatives use the actual public options, without a fixture validator.
func conformanceConnectionProfile(t *testing.T, factory conformanceFactory) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	t.Cleanup(cancel)
	retain := func(c *collab.Connection) {
		if c != nil {
			t.Cleanup(func() {
				cancel()
				closed := make(chan struct{})
				go func() { _ = c.Close(); close(closed) }()
				conformanceWait(t, conformanceCleanupContext(t), closed)
			})
		}
	}
	for _, pair := range [][2]string{{}, {"a", "a"}, {"a", ""}} {
		o := collab.ConnectionOptions{Participants: pair}
		var c *collab.Connection
		var e error
		if factory.Bounded {
			c, e = collab.RunConnection(ctx, collab.RunConnectionOptions{ConnectionOptions: o, MaxAdmittedWork: 1, MaxElapsed: time.Second})
		} else {
			c, e = collab.NewConnection(ctx, o)
		}
		retain(c)
		conformanceError(t, e, agents.ErrConnectionConfiguration)
	}
	for _, common := range []agents.CollaborationOptions{{Room: &agents.CollaborationRoomOptions{}}, {Connection: &agents.CollaborationConnectionOptions{Participants: [2]string{"a", "b"}}}} {
		c, e := collab.NewConnection(ctx, collab.ConnectionOptions{Participants: [2]string{"a", "b"}, Collaboration: common})
		retain(c)
		conformanceError(t, e, agents.ErrConnectionConfiguration)
	}
	negative := -1
	tooMany := 4
	for _, recipe := range []*agents.ReviewReviseOptions{{Author: "a", Reviewer: "a"}, {Author: "a", Reviewer: "b", MaxRevisions: &negative}, {Author: "a", Reviewer: "b", MaxRevisions: &tooMany}, {Author: "a", Reviewer: "b", MaxArtifactBytes: -1}, {Author: "a", Reviewer: "b", MaxReviewBytes: -1}, {Author: "a", Reviewer: "b", MaxGuidanceBytes: -1}, {Author: "a", Reviewer: "b", Exhaustion: "pretend-success"}} {
		c, e := collab.NewConnection(ctx, collab.ConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: recipe})
		retain(c)
		conformanceError(t, e, agents.ErrConnectionConfiguration)
	}
	f := conformanceNew(t, factory, nil)
	malformed := []agents.AssignedWork{conformanceWork("empty"), conformanceWork("single", "a"), conformanceWork("three", "a", "b", "c"), conformanceWork("duplicate", "a", "a"), conformanceWork("outsider", "a", "c"), conformanceWork("supervisor", "a", "b"), conformanceWork("claimable", "a", "b")}
	malformed[5].Assignments[1].Supervisor = true
	malformed[6].Assignments[0].Claimable = true
	for _, w := range malformed {
		r := conformanceSubmit(t, f, w)
		want := agents.ErrConnectionConfiguration
		if w.ID == "duplicate" {
			want = agents.ErrWorkStatusStale
		}
		if r.Admitted || !errors.Is(r.Err, want) {
			t.Fatal("malformed pair", w, r)
		}
	}
	if len(f.backend.Calls()) != 0 || len(f.teams[0].Ledger().Entries()) != 0 || len(f.pattern.Snapshot().AssignedWork) != 0 {
		t.Fatal("malformed pair spent task")
	}
	if e := f.pattern.Core().SetToolGrants("b", "peer", "participant", "coordinate", "work"); e != nil {
		t.Fatal(e)
	}
	if r := conformanceSubmit(t, f, conformanceBaseWork(factory, "missing-fifth", "a")); r.Admitted || !errors.Is(r.Err, agents.ErrRoomNotReady) {
		t.Fatal("recipe grant bypass", r)
	}
	if e := f.pattern.Core().SetToolGrants("b", "peer", "participant", "coordinate", "work", "review_revise"); e != nil {
		t.Fatal(e)
	}
	conformanceAdmit(t, f, conformanceBaseWork(factory, "default-recipe", "a"))
	defaults := conformanceTurns(t, f, "default-recipe", "a", "b")
	if r := conformanceState(t, f, "default-recipe").ReviewRevise; r == nil || r.MaxRevisions != 3 || r.Revisions != 0 {
		t.Fatal("actual recipe defaults", r)
	}
	for _, alias := range []string{"a", "b"} {
		conformanceNative(t, f, defaults[alias])
	}
	conformanceNativeSettled(t, f, "default-recipe", "a", "b")
	f.input.Control <- agents.CollaborationControl{CancelWorkID: "default-recipe"}
	conformanceTerminal(t, f, "default-recipe", agents.WorkCancelled)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2)
	// Direct exchange is an actual separate profile, with the same fixed catalog.
	direct := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.ConnectionRecipe = nil })
	conformanceAdmit(t, direct, conformanceBaseWork(factory, "direct", "a"))
	turns := conformanceTurns(t, direct, "direct", "a", "b")
	for _, alias := range []string{"a", "b"} {
		other := "a"
		if alias == other {
			other = "b"
		}
		_, e := conformanceInvoke(t, direct, turns[alias], "peer", map[string]any{"action": "propose", "key": "simultaneous", "content": "from " + alias, "recipients": []string{other}})
		if e != nil {
			t.Fatal(e)
		}
	}
	requests := []agents.CoordinatorRequest{conformanceReceive(t, direct.ctx, direct.pattern.Core().CoordinatorRequests()), conformanceReceive(t, direct.ctx, direct.pattern.Core().CoordinatorRequests())}
	for _, r := range requests {
		bad := conformanceDecision(r, "self-"+r.ID, "redirect")
		bad.Revision = direct.pattern.Snapshot().Coordinator.Revision
		bad.Recipients = []string{r.Proposal.Participant}
		direct.decisions <- bad
		if result := conformanceDecisionResult(t, direct, bad.ID); result.Applied || result.Err == nil {
			t.Fatal("self redirected", result)
		}
		conformanceConnectionDecision(t, direct, r, "accept", nil, "")
	}
	_, e := conformanceInvoke(t, direct, turns["a"], "coordinate", map[string]any{"action": "state", "key": "third-member", "effects": agents.CoordinatorEffects{Metadata: []agents.CoordinatorMetadata{{Participant: "a", Values: map[string]string{"pending": "host"}}}}})
	if e != nil {
		t.Fatal(e)
	}
	membershipRequest := conformanceReceive(t, direct.ctx, direct.pattern.Core().CoordinatorRequests())
	escape := conformanceDecision(membershipRequest, "escape-pair", "update")
	escape.Revision = direct.pattern.Snapshot().Coordinator.Revision
	escape.Effects = membershipRequest.Effects
	escape.Effects.Membership = []agents.CoordinatorMembership{{Participant: "escape", Agent: direct.members["a"]}}
	direct.decisions <- escape
	if r := conformanceDecisionResult(t, direct, escape.ID); r.Applied || !errors.Is(r.Err, agents.ErrConnectionConfiguration) {
		t.Fatal("third-member escape", r)
	}
	for _, alias := range []string{"a", "b"} {
		d := conformanceConnectionInbox(t, direct, turns[alias])
		if len(d) != 1 || d[0].Sender == alias || d[0].AgentID != turns[alias].call.AgentID {
			t.Fatal("direct routing", d)
		}
		_, e := conformanceInvoke(t, direct, turns[alias], "peer", map[string]any{"action": "propose", "key": "group", "content": "escape", "group": "reviewers"})
		conformanceError(t, e, agents.ErrConnectionConfiguration)
		conformanceNative(t, direct, turns[alias])
	}
	conformanceNativeSettled(t, direct, "direct", "a", "b")
	conformanceAccept(t, direct, "direct")
	conformanceTerminal(t, direct, "direct", agents.WorkCompleted)
	direct.input.Seal()
	conformanceWait(t, direct.ctx, direct.pattern.Done())
	conformanceLedger(t, direct, 2)
}

func conformanceConnectionCall(t *testing.T, f *conformanceFixture, turn conformanceTurn, action, key, text, artifact, request string) (agents.PeerReceipt, error) {
	args := map[string]any{"action": action, "key": key, "content": text}
	if artifact != "" {
		args["artifact"] = artifact
	}
	if request != "" {
		args["request"] = request
	}
	v, e := conformanceInvoke(t, f, turn, "review_revise", args)
	if e != nil {
		return agents.PeerReceipt{}, e
	}
	r := v.(agents.PeerToolResult)
	if r.Receipt == nil {
		t.Fatal("no immediate recipe receipt", v)
	}
	return *r.Receipt, nil
}
func conformanceConnectionRequest(t *testing.T, f *conformanceFixture, turn conformanceTurn, action, key, text, artifact, request string) agents.CoordinatorRequest {
	receipt, e := conformanceConnectionCall(t, f, turn, action, key, text, artifact, request)
	if e != nil {
		t.Fatal(e)
	}
	r := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
	if r.Proposal.ProposalID != receipt.ProposalID || r.Proposal.TaskID != turn.call.TaskID || r.Proposal.AgentID != turn.call.AgentID || r.Proposal.WorkID != turn.call.WorkID {
		t.Fatal("recipe source identity", r, receipt)
	}
	return r
}
func conformanceConnectionDecision(t *testing.T, f *conformanceFixture, r agents.CoordinatorRequest, kind string, target *agents.ReviewRepairTarget, guidance string) agents.CoordinatorResult {
	d := conformanceDecision(r, kind+"-"+r.ID, kind)
	d.Revision = f.pattern.Snapshot().Coordinator.Revision
	d.RepairTarget = target
	d.Guidance = guidance
	f.decisions <- d
	result := conformanceDecisionResult(t, f, d.ID)
	if !result.Applied || result.Err != nil {
		t.Fatal("recipe host decision", result)
	}
	return result
}
func conformanceConnectionInbox(t *testing.T, f *conformanceFixture, turn conformanceTurn) []agents.PeerDelivery {
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		for _, r := range s.Peers.Routes {
			for _, d := range r.Deliveries {
				if d.Participant == turn.call.Participant && d.State == "waiting" {
					return true
				}
			}
		}
		return false
	})
	v, e := conformanceInvoke(t, f, turn, "peer", map[string]any{"action": "receive"})
	if e != nil {
		t.Fatal(e)
	}
	return v.(agents.PeerToolResult).Deliveries
}
func conformanceConnectionArtifactReview(t *testing.T, f *conformanceFixture, turns map[string]conformanceTurn) (agents.CoordinatorRequest, agents.CoordinatorRequest) {
	artifact := conformanceConnectionRequest(t, f, turns["a"], "artifact", "original", "original artifact", "", "")
	if artifact.Proposal.ReviewRevise == nil || artifact.Proposal.ReviewRevise.Kind != "artifact" || artifact.RootID == "" {
		t.Fatal("artifact causal record", artifact)
	}
	conformanceConnectionDecision(t, f, artifact, "accept", nil, "")
	deliveries := conformanceConnectionInbox(t, f, turns["b"])
	if len(deliveries) != 1 || deliveries[0].ProposalID != artifact.Proposal.ProposalID || deliveries[0].SenderTaskID != turns["a"].call.TaskID {
		t.Fatal("artifact delivery", deliveries)
	}
	review := conformanceConnectionRequest(t, f, turns["b"], "review", "evidence", "please revise", artifact.Proposal.ProposalID, "")
	if review.RootID != review.ID || review.ParentID != "" || review.Proposal.ReviewRevise.RootID != artifact.RootID || review.Proposal.ReviewRevise.ArtifactID != artifact.Proposal.ProposalID {
		t.Fatal("review detached from artifact", review)
	}
	return artifact, review
}

func conformanceConnectionRepair(t *testing.T, factory conformanceFactory) {
	cap := 1
	f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.ConnectionRecipe.MaxRevisions = &cap })
	conformanceAdmit(t, f, conformanceBaseWork(factory, "repair", "a"))
	turns := conformanceTurns(t, f, "repair", "a", "b")
	_, e := conformanceInvoke(t, f, turns["a"], "peer", map[string]any{"action": "propose", "key": "plain-bypass", "content": "untyped artifact", "recipients": []string{"b"}})
	conformanceError(t, e, agents.ErrReviewRevise)
	_, e = conformanceConnectionCall(t, f, turns["b"], "artifact", "wrong-role", "not author", "", "")
	conformanceError(t, e, agents.ErrReviewRevise)
	_, e = conformanceConnectionCall(t, f, turns["b"], "review", "undelivered", "no artifact", "unknown", "")
	conformanceError(t, e, agents.ErrReviewRevise)
	artifact, review := conformanceConnectionArtifactReview(t, f, turns)
	target := &agents.ReviewRepairTarget{ArtifactID: artifact.Proposal.ProposalID, EvidenceID: review.Proposal.ProposalID}
	decision := conformanceConnectionDecision(t, f, review, "request_repair", target, "host exact private guidance")
	delivery := conformanceConnectionInbox(t, f, turns["a"])
	if len(delivery) != 1 || delivery[0].Repair == nil || delivery[0].Repair.RootID != artifact.RootID || delivery[0].Repair.ParentID != artifact.ID || !delivery[0].Repair.RootDeadline.Equal(artifact.RootDeadline) {
		t.Fatal("exact guidance", delivery)
	}
	request := delivery[0].Repair.RequestID
	_, badRepair := conformanceConnectionCall(t, f, turns["b"], "repair", "wrong-author", "not an author child", "", request)
	conformanceError(t, badRepair, agents.ErrReviewRevise)
	_, badRepair = conformanceConnectionCall(t, f, turns["a"], "repair", "unknown-request", "not host guidance", "", "unknown")
	conformanceError(t, badRepair, agents.ErrReviewRevise)
	if conformanceState(t, f, "repair").ReviewRevise.Revisions != 0 {
		t.Fatal("rejected child consumed revision")
	}
	child := conformanceConnectionRequest(t, f, turns["a"], "repair", "child", "revised artifact", "", request)
	ref := child.Proposal.ReviewRevise
	if child.RootID != artifact.RootID || child.ParentID != request || !child.RootDeadline.Equal(artifact.RootDeadline) || child.Attempt != 1 || ref.RepairID != request || ref.EvidenceID != review.Proposal.ProposalID || ref.DecisionID != decision.Decision.ID || ref.Guidance != "host exact private guidance" || ref.Revision != 1 {
		t.Fatal("repair lineage", child)
	}
	retry, e := conformanceConnectionCall(t, f, turns["a"], "repair", "child", "revised artifact", "", request)
	if e != nil || retry.ProposalID != child.Proposal.ProposalID {
		t.Fatal("exact retry", retry, e)
	}
	_, e = conformanceConnectionCall(t, f, turns["a"], "repair", "child", "changed artifact", "", request)
	conformanceError(t, e, agents.ErrPeerConflict)
	_, e = conformanceConnectionCall(t, f, turns["b"], "review", "stale", "obsolete artifact", artifact.Proposal.ProposalID, "")
	conformanceError(t, e, agents.ErrReviewRevise)
	historical := f.pattern.Snapshot().Coordinator.Records[0]
	conformanceConnectionDecision(t, f, child, "accept", nil, "")
	conformanceConnectionInbox(t, f, turns["b"])
	final := conformanceConnectionRequest(t, f, turns["b"], "review", "final", "last child acceptable", child.Proposal.ProposalID, "")
	conformanceConnectionDecision(t, f, final, "reject", nil, "")
	for _, alias := range []string{"a", "b"} {
		conformanceReport(t, f, turns[alias], "claim-success-"+alias, "completion")
		if result := conformanceStatusResult(t, f); result.State != "unchanged" || result.Err != nil {
			t.Fatal("model accepted itself", result)
		}
	}
	for _, alias := range []string{"a", "b"} {
		conformanceNative(t, f, turns[alias])
	}
	conformanceNativeSettled(t, f, "repair", "a", "b")
	w := conformanceState(t, f, "repair")
	if w.Status != agents.WorkPending || w.ReviewRevise.Revisions != 1 || w.ReviewRevise.MaxRevisions != 1 || !reflect.DeepEqual(historical, f.pattern.Snapshot().Coordinator.Records[0]) {
		t.Fatal("repair chose status/history", w)
	}
	conformanceAccept(t, f, "repair")
	conformanceTerminal(t, f, "repair", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 2)
}

func conformanceConnectionExhaustion(t *testing.T, factory conformanceFactory, mode string) {
	for _, cap := range []int{0, 1} {
		t.Run(fmt.Sprint("cap_", cap), func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				s.ConnectionRecipe.MaxRevisions = &cap
				s.ConnectionRecipe.Exhaustion = mode
			})
			conformanceAdmit(t, f, conformanceBaseWork(factory, "exhaust", "a"))
			turns := conformanceTurns(t, f, "exhaust", "a", "b")
			originalDeadline := conformanceState(t, f, "exhaust").Deadline
			artifact, review := conformanceConnectionArtifactReview(t, f, turns)
			if cap == 1 {
				conformanceConnectionDecision(t, f, review, "request_repair", &agents.ReviewRepairTarget{ArtifactID: artifact.Proposal.ProposalID, EvidenceID: review.Proposal.ProposalID}, "one permitted child")
				ds := conformanceConnectionInbox(t, f, turns["a"])
				if len(ds) != 1 || ds[0].Repair == nil {
					t.Fatal(ds)
				}
				child := conformanceConnectionRequest(t, f, turns["a"], "repair", "last-child", "last permitted artifact", "", ds[0].Repair.RequestID)
				if child.RootID != artifact.RootID || child.Attempt != 1 || !child.RootDeadline.Equal(artifact.RootDeadline) {
					t.Fatal("cumulative repair bound", child)
				}
				conformanceConnectionDecision(t, f, child, "accept", nil, "")
				conformanceConnectionInbox(t, f, turns["b"])
				review = conformanceConnectionRequest(t, f, turns["b"], "review", "last-review", "further repair still required", child.Proposal.ProposalID, "")
				artifact = child
			}
			d := conformanceDecision(review, "exhaust", "request_repair")
			d.Revision = f.pattern.Snapshot().Coordinator.Revision
			d.RepairTarget = &agents.ReviewRepairTarget{ArtifactID: artifact.Proposal.ProposalID, EvidenceID: review.Proposal.ProposalID}
			d.Guidance = "further revision requested"
			f.decisions <- d
			r := conformanceDecisionResult(t, f, d.ID)
			if r.Applied || !errors.Is(r.Err, agents.ErrReviewReviseExhausted) {
				t.Fatal("revision cap became success", r)
			}
			w := conformanceState(t, f, "exhaust")
			if w.ReviewRevise.Revisions != cap || w.ReviewRevise.Phase != "exhausted" || !w.Deadline.Equal(originalDeadline) {
				t.Fatal(w)
			}
			if mode == "await_policy" {
				if w.Status != agents.WorkPending {
					t.Fatal("exhaustion assumed acceptance", w)
				}
				for _, alias := range []string{"a", "b"} {
					conformanceNative(t, f, turns[alias])
				}
				conformanceNativeSettled(t, f, "exhaust", "a", "b")
				f.input.Control <- agents.CollaborationControl{CancelWorkID: "exhaust"}
			}
			conformanceTerminal(t, f, "exhaust", agents.WorkCancelled)
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, 2)
		})
	}
}

func conformanceConnectionContinuation(t *testing.T, factory conformanceFactory) {
	for _, cap := range []int{0, 1} {
		t.Run(fmt.Sprint("cap_", cap), func(t *testing.T) {
			t.Parallel()

			var f *conformanceFixture
			var gate *collabfixture.Barrier
			selected := factory
			catalog := factory.Operations
			selected.Operations = func() []agents.CollaborationOperation {
				return append(catalog(), agents.CollaborationOperation{Name: "continuation_hold", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
					return nil, gate.Arrive(f.ctx)
				}})
			}
			f = conformanceNew(t, selected, func(s *conformanceSettings, _ *agents.Options) {
				s.ConnectionRecipe.MaxRevisions = &cap
				s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
			})
			gate = conformanceBarrier(f)
			conformanceAdmit(t, f, conformanceBaseWork(factory, "continue", "a"))
			turns := conformanceTurns(t, f, "continue", "a", "b")
			artifact, review := conformanceConnectionArtifactReview(t, f, turns)
			oldGuidance := ""
			if cap > 0 {
				conformanceConnectionDecision(t, f, review, "request_repair", &agents.ReviewRepairTarget{ArtifactID: artifact.Proposal.ProposalID, EvidenceID: review.Proposal.ProposalID}, "old epoch guidance")
				ds := conformanceConnectionInbox(t, f, turns["a"])
				if len(ds) != 1 || ds[0].Repair == nil {
					t.Fatal(ds)
				}
				oldGuidance = ds[0].Repair.RequestID
			} else {
				conformanceConnectionDecision(t, f, review, "reject", nil, "")
			}
			historical := f.pattern.Snapshot().Coordinator.Records[0]
			before := conformanceState(t, f, "continue")
			a := conformanceAssignment(before, "a")
			reply := make(chan conformanceReply, 1)
			turns["a"].commands <- conformanceCommand{operation: "continuation_hold", input: map[string]any{}, reply: reply}
			if e := gate.Wait(f.ctx); e != nil {
				t.Fatal(e)
			}
			change := agents.WorkOwnershipChange{WorkID: "continue", AssignmentID: a.AssignmentID, Revision: before.Revision, Epoch: a.Epoch, Kind: "reassign", Participant: "a", Content: "fresh author epoch"}
			r, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "retire-artifact", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
			if e != nil || !r.Applied {
				t.Fatal(r, e)
			}
			_, e = conformanceConnectionCall(t, f, turns["b"], "review", "old-epoch-review", "must not retarget", artifact.Proposal.ProposalID, "")
			conformanceError(t, e, agents.ErrReviewRevise)
			state := f.pattern.Snapshot()
			if len(state.WorkOwnership.Fences) != 1 || state.WorkOwnership.Fences[0].PhysicalSettled {
				t.Fatal("old task lost", state.WorkOwnership)
			}
			fence := state.WorkOwnership.Fences[0]
			current := conformanceState(t, f, "continue")
			change.Kind = "continue"
			change.Revision = current.Revision
			change.Epoch = conformanceAssignment(current, "a").Epoch
			_, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "blocked-artifact", Revision: state.WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
			conformanceError(t, e, agents.ErrWorkUnresolved)
			r, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "reconcile-artifact", Revision: state.WorkOwnership.Revision, Reconciliations: []agents.WorkReconciliation{{WorkID: "continue", FenceID: fence.ID, Revision: current.Revision, FenceRevision: fence.Revision, Outcome: "abandoned", Reason: "exact old author inspected"}}})
			if e != nil || !r.Applied {
				t.Fatal(r, e)
			}
			current = conformanceState(t, f, "continue")
			change.Revision = current.Revision
			_, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "still-physical-artifact", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
			conformanceError(t, e, agents.ErrWorkUnresolved)
			conformanceNoTurn(t, f)
			gate.Release()
			conformanceReceive(t, f.ctx, reply)
			conformanceFinish(t, f, turns["a"], agents.Response{Text: "original author partial", Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.125)}}, nil)
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return s.WorkOwnership.Fences[0].PhysicalSettled })
			current = conformanceState(t, f, "continue")
			change.Revision = current.Revision
			r, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, agents.WorkTransaction{ID: "fresh-author-instruction", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{change}})
			if e != nil || !r.Applied {
				t.Fatal(r, e)
			}
			author := conformanceTurns(t, f, "continue", "a")["a"]
			if author.call.AgentID != turns["a"].call.AgentID || author.call.TaskID == turns["a"].call.TaskID {
				t.Fatal("continuation native identity", author.call)
			}
			if oldGuidance != "" {
				_, e = conformanceConnectionCall(t, f, author, "repair", "stale-guidance", "old request cannot rebase", "", oldGuidance)
				conformanceError(t, e, agents.ErrReviewRevise)
			}
			receipt, e := conformanceConnectionCall(t, f, author, "continue_artifact", "fresh", "fresh exact epoch artifact", artifact.Proposal.ProposalID, "")
			if cap == 0 {
				conformanceError(t, e, agents.ErrReviewReviseExhausted)
				f.input.Control <- agents.CollaborationControl{CancelWorkID: "continue"}
				conformanceTerminal(t, f, "continue", agents.WorkCancelled)
			} else {
				if e != nil {
					t.Fatal(e)
				}
				child := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
				ref := child.Proposal.ReviewRevise
				if child.RootID != artifact.RootID || child.ParentID != artifact.ID || child.Attempt != 1 || !child.RootDeadline.Equal(artifact.RootDeadline) || ref.ContinuationID != artifact.Proposal.ProposalID || ref.ArtifactID != child.Proposal.ProposalID || child.Proposal.TaskID != author.call.TaskID || child.Proposal.Epoch != a.Epoch+1 {
					t.Fatal("continuation causal lineage", child)
				}
				retry, e := conformanceConnectionCall(t, f, author, "continue_artifact", "fresh", "fresh exact epoch artifact", artifact.Proposal.ProposalID, "")
				if e != nil || retry != receipt {
					t.Fatal(retry, e)
				}
				_, e = conformanceConnectionCall(t, f, author, "continue_artifact", "fresh", "changed artifact", artifact.Proposal.ProposalID, "")
				conformanceError(t, e, agents.ErrPeerConflict)
				conformanceConnectionDecision(t, f, child, "accept", nil, "")
				conformanceConnectionInbox(t, f, turns["b"])
				final := conformanceConnectionRequest(t, f, turns["b"], "review", "final", "fresh artifact acceptable", child.Proposal.ProposalID, "")
				conformanceConnectionDecision(t, f, final, "reject", nil, "")
				conformanceNative(t, f, author)
				conformanceNative(t, f, turns["b"])
				conformanceNativeSettled(t, f, "continue", "a", "b")
				now := conformanceState(t, f, "continue")
				if !reflect.DeepEqual(historical, f.pattern.Snapshot().Coordinator.Records[0]) || !now.Deadline.Equal(before.Deadline) || now.ReviewRevise.Revisions != 1 || len(now.History) != 1 || now.History[0].TaskID != turns["a"].call.TaskID || now.History[0].Outcome.Result.Text != "original author partial" {
					t.Fatal("historical authority/accounting changed", now)
				}
				conformanceAccept(t, f, "continue")
				conformanceTerminal(t, f, "continue", agents.WorkCompleted)
			}
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, 3)
			oldRows := 0
			for _, team := range f.teams {
				for _, row := range team.Ledger().Entries() {
					if row.TaskID == turns["a"].call.TaskID {
						oldRows++
						if row.AgentID != turns["a"].call.AgentID || row.ReportedUSD == nil || *row.ReportedUSD != .125 {
							t.Fatal("old author partial charge changed", row)
						}
					}
				}
			}
			if oldRows != 1 {
				t.Fatal("old author partial charge count", oldRows)
			}
		})
	}
}

// The real queued event is held before Backend.Run. Source settlement is
// acknowledged through public counters, never private runtime fields.
func conformanceConnectionSupervisorSetup(t *testing.T, factory conformanceFactory, adjust conformanceConfigure) (*conformanceFixture, <-chan agents.Event, chan<- struct{}) {
	queued := make(chan agents.Event, 16)
	release := make(chan struct{})
	var f *conformanceFixture
	f = conformanceNew(t, factory, func(s *conformanceSettings, o *agents.Options) {
		s.Supervisor = true
		s.Common.Coordinator.Decisions = nil
		s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(context.Context, agents.WorkTransaction, agents.WorkOwnershipSnapshot) error { return nil }}
		o.Concurrency = 1
		o.ProviderConcurrency = map[agents.Provider]int{agents.Codex: 1}
		o.OnEvent = func(e agents.Event) {
			if e.Type == "task.queued" && e.Participant == "coordinator" {
				select {
				case queued <- e:
				case <-f.ctx.Done():
					return
				}
				select {
				case <-release:
				case <-f.ctx.Done():
				}
			}
		}
		if adjust != nil {
			adjust(s, o)
		}
	})
	if e := f.pattern.Core().AttachSupervisor("coordinator", f.supervisor, agents.SupervisorOptions{AllowStatusSuggestions: true}); e != nil {
		t.Fatal(e)
	}
	return f, queued, release
}
func conformanceConnectionSupervisorTurn(t *testing.T, f *conformanceFixture, queued <-chan agents.Event, release chan<- struct{}, workID string) conformanceTurn {
	event := conformanceReceive(t, f.ctx, queued)
	if event.WorkID != workID {
		t.Fatal("queued supervisor identity", event)
	}
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		if s.Limits.InFlight != 1 || s.Delivery.OutstandingIntents != 1 || f.teams[0].Status().Running != 0 {
			return false
		}
		for _, route := range s.Peers.Routes {
			for _, delivery := range route.Deliveries {
				if delivery.State != "completed" {
					return false
				}
			}
		}
		return true
	})
	select {
	case release <- struct{}{}:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	turn := conformanceReceive(t, f.ctx, f.turns)
	if turn.call.Participant != "coordinator" || turn.call.WorkID != workID || turn.call.TaskID != event.TaskID || turn.supervisor.Status == nil {
		t.Fatal("real execution view", turn)
	}
	return turn
}
func conformanceConnectionSupervisorReply(t *testing.T, f *conformanceFixture, turn conformanceTurn, kind string, target *agents.ReviewRepairTarget, guidance string, status bool) {
	r := turn.supervisor.Request
	response := agents.SupervisorResponse{Version: 1, RequestID: r.ID, RootID: r.RootID, ParentID: r.ParentID, ProposalID: r.Proposal.ProposalID, WorkID: r.Proposal.WorkID, Attempt: r.Attempt, Deadline: r.Deadline, RootDeadline: r.RootDeadline, Revision: r.Revision, Decision: agents.SupervisorDecision{ID: "model-" + r.ID, Kind: kind, RepairTarget: target, Guidance: guidance}}
	if kind == "accept" {
		for _, candidate := range r.Proposal.Candidates {
			response.Decision.Recipients = append(response.Decision.Recipients, candidate.Participant)
		}
	}
	if status {
		response.Status = &agents.SupervisorStatusSuggestion{Key: "model-suggestion", Kind: "completion", Content: "model evidence; host decides", Revision: turn.supervisor.Status.Revision}
	}
	data, e := json.Marshal(response)
	if e != nil {
		t.Fatal(e)
	}
	conformanceFinish(t, f, turn, agents.Response{Structured: data, Accounting: &agents.NativeAccounting{Provider: agents.Codex, ReportedUSD: agents.USD(.5)}}, nil)
}
func conformanceConnectionPrepared(t *testing.T, turn conformanceTurn, result agents.SupervisorResult) {
	if result.Err != nil || result.Decision == nil || !result.Decision.Applied || len(result.Turns) != 1 || result.Turns[0].PreparedRequest == nil {
		t.Fatal("frozen real view rejected", result)
	}
	got, e := json.Marshal(result.Turns[0].PreparedRequest)
	if e != nil {
		t.Fatal(e)
	}
	want, _ := json.Marshal(turn.supervisor)
	if string(got) != string(want) {
		t.Fatal("prepared view differed from actual Run prompt", string(got), string(want))
	}
	if result.AgentID != turn.call.AgentID || result.Turns[0].Outcome.Result.TaskID != turn.call.TaskID {
		t.Fatal("supervisor accounting identity", result)
	}
}

func conformanceConnectionSupervisorRecipe(t *testing.T, factory conformanceFactory) {
	cap := 1
	f, queued, release := conformanceConnectionSupervisorSetup(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.ConnectionRecipe.MaxRevisions = &cap })
	conformanceAdmit(t, f, conformanceBaseWork(factory, "C4-repair", "a"))
	var source conformanceTurn
	for i := 0; i < 2; i++ {
		turn := conformanceReceive(t, f.ctx, f.turns)
		if turn.call.WorkID != "C4-repair" || turn.call.Participant == "coordinator" {
			t.Fatal(turn.call)
		}
		if turn.call.Participant == "a" {
			source = turn
			if _, e := conformanceConnectionCall(t, f, turn, "artifact", "original", "original artifact", "", ""); e != nil {
				t.Fatal(e)
			}
		}
		conformanceNative(t, f, turn)
	}
	conformanceNativeSettled(t, f, "C4-repair", "a", "b")
	artifactCall := conformanceConnectionSupervisorTurn(t, f, queued, release, "C4-repair")
	artifact := artifactCall.supervisor.Request
	if artifact.Proposal.TaskID != source.call.TaskID {
		t.Fatal("source artifact retargeted", artifact)
	}
	conformanceConnectionSupervisorReply(t, f, artifactCall, "accept", nil, "", false)
	conformanceConnectionPrepared(t, artifactCall, conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults()))
	reviewer := conformanceReceive(t, f.ctx, f.turns)
	if reviewer.call.Participant != "b" || reviewer.delivery.ProposalID != artifact.Proposal.ProposalID {
		t.Fatal("real reviewer fallback", reviewer)
	}
	if _, e := conformanceConnectionCall(t, f, reviewer, "review", "evidence", "please revise", artifact.Proposal.ProposalID, ""); e != nil {
		t.Fatal(e)
	}
	conformanceNative(t, f, reviewer)
	reviewCall := conformanceConnectionSupervisorTurn(t, f, queued, release, "C4-repair")
	review := reviewCall.supervisor.Request
	conformanceConnectionSupervisorReply(t, f, reviewCall, "request_repair", &agents.ReviewRepairTarget{ArtifactID: artifact.Proposal.ProposalID, EvidenceID: review.Proposal.ProposalID}, "exact C4 bounded guidance", false)
	conformanceConnectionPrepared(t, reviewCall, conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults()))
	author := conformanceReceive(t, f.ctx, f.turns)
	if author.call.Participant != "a" || author.delivery.Repair == nil || author.delivery.Repair.RootID != artifact.RootID {
		t.Fatal("actual author repair fallback", author)
	}
	if _, e := conformanceConnectionCall(t, f, author, "repair", "child", "revised artifact", "", author.delivery.Repair.RequestID); e != nil {
		t.Fatal(e)
	}
	conformanceNative(t, f, author)
	childCall := conformanceConnectionSupervisorTurn(t, f, queued, release, "C4-repair")
	child := childCall.supervisor.Request
	if child.RootID != artifact.RootID || !child.RootDeadline.Equal(artifact.RootDeadline) || child.ParentID != author.delivery.Repair.RequestID || child.Proposal.TaskID != author.call.TaskID || child.Proposal.ReviewRevise.EvidenceID != review.Proposal.ProposalID {
		t.Fatal("C4 child lineage", child)
	}
	conformanceConnectionSupervisorReply(t, f, childCall, "accept", nil, "", false)
	conformanceConnectionPrepared(t, childCall, conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults()))
	finalReviewer := conformanceReceive(t, f.ctx, f.turns)
	if finalReviewer.call.Participant != "b" || finalReviewer.delivery.ProposalID != child.Proposal.ProposalID {
		t.Fatal(finalReviewer)
	}
	if _, e := conformanceConnectionCall(t, f, finalReviewer, "review", "final", "acceptable exact child", child.Proposal.ProposalID, ""); e != nil {
		t.Fatal(e)
	}
	conformanceNative(t, f, finalReviewer)
	finalCall := conformanceConnectionSupervisorTurn(t, f, queued, release, "C4-repair")
	conformanceConnectionSupervisorReply(t, f, finalCall, "reject", nil, "", true)
	result := conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults())
	conformanceConnectionPrepared(t, finalCall, result)
	policy := conformanceStatusResult(t, f)
	if policy.Err != nil || policy.State != "unchanged" {
		t.Fatal("C4 bypassed host refusal", policy)
	}
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		records := s.Supervisor.Records
		return records[len(records)-1].StatusResult != nil
	})
	w := conformanceState(t, f, "C4-repair")
	if w.Status != agents.WorkPending || w.ReviewRevise.Revisions != 1 {
		t.Fatal(w)
	}
	conformanceAccept(t, f, "C4-repair")
	conformanceTerminal(t, f, "C4-repair", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 9)
	summary := f.teams[0].Ledger().SummaryFor(agents.SpendingFilter{RunID: f.teams[0].RunID(), Agent: "supervisor"})
	if summary.Tasks != 4 || summary.ReportedUSD == nil || *summary.ReportedUSD != 2 {
		t.Fatal("four actual supervisor charges", summary)
	}
}

func conformanceConnectionSupervisorPolicy(t *testing.T, factory conformanceFactory, mode string) {
	var f *conformanceFixture
	var gate *collabfixture.Barrier
	f, queued, release := conformanceConnectionSupervisorSetup(t, factory, func(s *conformanceSettings, _ *agents.Options) {
		s.Common.AssignedWork.StatusPolicy = func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
			decision := agents.WorkStatusDecision{Revision: w.Revision}
			if r.Supervisor && w.WorkID == "physical-policy" {
				waitctx, cancel := context.WithTimeout(f.ctx, 4*time.Second)
				defer cancel()
				if e := gate.Arrive(waitctx); e != nil {
					return decision, e
				}
				if mode != "refuse" {
					decision.Status = agents.WorkCompleted
				}
			} else if r.Host && r.Proposal.Key == "accept" {
				decision.Status = agents.WorkCompleted
			}
			return decision, nil
		}
	})
	gate = conformanceBarrier(f)
	conformanceAdmit(t, f, conformanceBaseWork(factory, "physical-policy", "a"))
	for i := 0; i < 2; i++ {
		turn := conformanceReceive(t, f.ctx, f.turns)
		if turn.call.Participant == "a" {
			if _, e := conformanceSupervisorProposal(t, f, turn, "original"); e != nil {
				t.Fatal(e)
			}
		}
		conformanceNative(t, f, turn)
	}
	conformanceNativeSettled(t, f, "physical-policy", "a", "b")
	call := conformanceConnectionSupervisorTurn(t, f, queued, release, "physical-policy")
	conformanceConnectionSupervisorReply(t, f, call, "reject", nil, "", true)
	if e := gate.Wait(f.ctx); e != nil {
		t.Fatal(e)
	}
	processing := conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults())
	conformanceConnectionPrepared(t, call, processing)
	if processing.Status == nil || processing.Status.State != "pending" || processing.StatusResult != nil {
		t.Fatal("missing pending physical policy", processing)
	}
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return s.Limits.InFlight == 0 })
	if conformanceState(t, f, "physical-policy").Settled {
		t.Fatal("native return settled held host callback")
	}
	expectedTasks := 3
	if mode == "stale" {
		conformanceAdmit(t, f, conformanceBaseWork(factory, "unrelated-policy", "a"))
		for i := 0; i < 2; i++ {
			turn := conformanceReceive(t, f.ctx, f.turns)
			if turn.call.WorkID != "unrelated-policy" {
				t.Fatal("held policy blocked unrelated native", turn.call)
			}
			if turn.call.Participant == "a" {
				if _, e := conformanceSupervisorProposal(t, f, turn, "other"); e != nil {
					t.Fatal(e)
				}
			}
			conformanceNative(t, f, turn)
		}
		conformanceNativeSettled(t, f, "unrelated-policy", "a", "b")
		next := conformanceConnectionSupervisorTurn(t, f, queued, release, "unrelated-policy")
		conformanceConnectionSupervisorReply(t, f, next, "reject", nil, "", false)
		conformanceConnectionPrepared(t, next, conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults()))
		conformanceAccept(t, f, "unrelated-policy")
		if r := conformanceStatusResult(t, f); r.WorkID != "unrelated-policy" || r.Err != nil || r.State != "committed" {
			t.Fatal("unrelated host result", r)
		}
		conformanceTerminal(t, f, "unrelated-policy", agents.WorkCompleted)
		expectedTasks = 6
	}
	f.input.Seal()
	if mode == "cancel" {
		if e := f.pattern.Stop(); e != nil {
			t.Fatal(e)
		}
		if state := conformanceState(t, f, "physical-policy"); state.Status != agents.WorkCancelled || state.Settled {
			t.Fatal("cancelled work lost physical callback obligation", state)
		}
		select {
		case outcome := <-f.pattern.Outcomes():
			t.Fatal("outcome before actual policy return", outcome)
		default:
		}
	}
	select {
	case <-f.pattern.Done():
		t.Fatal("Done before actual policy return")
	default:
	}
	gate.Release()
	policy := conformanceStatusResult(t, f)
	switch mode {
	case "accept":
		if policy.Err != nil || policy.State != "committed" {
			t.Fatal(policy)
		}
	case "refuse":
		if policy.Err != nil || policy.State != "unchanged" {
			t.Fatal(policy)
		}
	case "stale":
		conformanceError(t, policy.Err, agents.ErrWorkStatusStale)
	case "cancel":
		if policy.Err == nil {
			t.Fatal("cancelled callback committed", policy)
		}
	}
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return s.Supervisor.Records[0].StatusResult != nil })
	if mode == "refuse" || mode == "stale" {
		if conformanceState(t, f, "physical-policy").Status != agents.WorkPending {
			t.Fatal("model assumed status")
		}
		conformanceAccept(t, f, "physical-policy")
	}
	want := agents.WorkCompleted
	if mode == "cancel" {
		want = agents.WorkCancelled
	}
	conformanceTerminal(t, f, "physical-policy", want)
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, expectedTasks)
}
