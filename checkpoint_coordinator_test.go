package agents

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func coordinatorFinishOnCleanup(t *testing.T, s collaborationToolSession) {
	t.Helper()
	t.Cleanup(func() {
		select {
		case <-s.finish:
		default:
			finishPeerSession(s)
		}
	})
}
func coordinatorFacts(t *testing.T, h *Collaboration) []checkpointCoordinatorRecord {
	t.Helper()
	state, _, _ := runtimeJournalState(t, h)
	out := []checkpointCoordinatorRecord{}
	for _, r := range state.Records {
		if r.Coordinator != nil {
			out = append(out, *r.Coordinator)
		}
	}
	return out
}
func coordinatorRequestFacts(t *testing.T, h *Collaboration, id string) checkpointCoordinatorRequest {
	t.Helper()
	for _, row := range coordinatorFacts(t, h) {
		if row.Request.ID == id {
			return row.Request
		}
	}
	t.Fatal("missing coordinator request", id)
	return checkpointCoordinatorRequest{}
}
func TestCheckpointCoordinatorHeldValidatorRetainsOriginalRequest(t *testing.T) {
	t.Parallel()
	for _, generic := range []bool{false, true} {
		t.Run(map[bool]string{false: "named", true: "generic"}[generic], func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			var h *Collaboration
			f := coordinatorJournalFixture(t, !generic, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(ctx context.Context, r CoordinatorRequest, d CoordinatorDecision) error {
					_ = h.Snapshot()
					_ = h.ID()
					close(entered)
					<-release
					return errors.New("private validator error")
				}
			}, &CheckpointJournalOptions{})
			h = f.h
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			s := f.start(t, "original", "a")
			peerPropose(t, s, "original", "b")
			req := collabReceive(t, h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "held", "accept")
			d.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
			f.decisions <- d
			collabDone(t, entered)
			rows := coordinatorFacts(t, h)
			journalFailIf(t, len(rows) != 3, rows)
			q, p := rows[0].Request, rows[2].Physical
			created, _ := checkpointTime(req.CreatedAt)
			deadline, _ := checkpointTime(req.Deadline)
			rootDeadline, _ := checkpointTime(req.RootDeadline)
			journalFailIf(t, q.ID != req.ID || q.RootID != req.RootID || q.ParentID != req.ParentID || q.Attempt != uint64(req.Attempt) || q.Revision != checkpointProjectRevision(req.Revision) || q.CreatedAt != created || q.Deadline != deadline || q.RootDeadline != rootDeadline || q.TaskID != s.request.TaskID || p == nil || !p.Invoked || p.Returned, rows, req)
			f.control <- CollaborationControl{CancelWorkID: "original"}
			close(s.finish)
			collabReceive(t, h.Outcomes())
			// Request cancellation follows work publication on its own owner loop.
			collabEventually(t, func() bool {
				facts := coordinatorFacts(t, h)
				return facts[len(facts)-1].Physical == nil
			})
			rows = coordinatorFacts(t, h)
			journalFailIf(t, rows[len(rows)-1].Physical != nil, "logical request did not close separately", rows)
			state, _, _ := runtimeJournalState(t, h)
			journalFailIf(t, state.Reserved.Physical == 0, "held validator released capacity")
			once.Do(func() { close(release) })
			result := coordinatorResultFor(t, h, "held")
			journalFailIf(t, result.Applied || result.Err == nil, result)
			rows = coordinatorFacts(t, h)
			last := rows[len(rows)-1]
			journalFailIf(t, last.Phase != "returned" || last.Physical == nil || !last.Physical.Returned || !last.Physical.Settled || last.Physical.Error.Category == "none" || !reflect.DeepEqual(last.Request, q), last)
			raw := documentJSON(t, nativeDocument(t, h))
			journalFailIf(t, bytes.Contains(raw, []byte("private validator error")) || bytes.Contains(raw, []byte("payload original")), "private content retained")
			_, decodeErr := checkpointDecodeDocument(raw, checkpointReadLimits{})
			journalError(t, decodeErr, nil)
			state, _, _ = runtimeJournalState(t, h)
			for i, r := range state.Records {
				if r.Coordinator == nil || r.Coordinator.Physical == nil {
					continue
				}
				copy, err := checkpointCopyData(r, 1<<20)
				journalError(t, err, nil)
				copy.Coordinator.Physical.Returned = !copy.Coordinator.Physical.Returned
				journalError(t, checkpointValidateCoordinator(copy, state.Records[:i], checkpointReadLimits{MaxRecords: 65536}, 128), ErrCheckpointInvalid, "forged physical return", i)
				journalError(t, checkpointValidateCoordinator(r, state.Records[:i+1], checkpointReadLimits{MaxRecords: 65536}, 128), ErrCheckpointInvalid, "repeated validator phase", i)
			}
			capturedCheckpoint(t, h)
		})
	}
}

func TestCheckpointCoordinatorRepairHistoryAndStaleRequests(t *testing.T) {
	t.Parallel()
	f := coordinatorJournalFixture(t, false, nil, &CheckpointJournalOptions{})
	s := f.start(t, "repair", "a")
	peerPropose(t, s, "root", "b")
	root := collabReceive(t, f.h.CoordinatorRequests())
	peerPropose(t, s, "side", "b")
	side := collabReceive(t, f.h.CoordinatorRequests())
	finishPeerSession(s)
	collabReceive(t, f.h.Outcomes())
	d := coordinatorDecisionFor(side, "side-accept", "accept")
	d.Revision = f.h.Snapshot().Coordinator.Revision
	f.decisions <- d
	journalFailIf(t, !coordinatorResultFor(t, f.h, d.ID).Applied, "side acceptance")
	other := collabReceive(t, f.sessions)
	finishPeerSession(other)
	peerRouteSnapshot(t, f.h, side.Proposal.ProposalID, true)
	d = coordinatorDecisionFor(root, "revise", "revise")
	d.Revision = f.h.Snapshot().Coordinator.Revision
	d.Guidance = "private revision guidance"
	f.decisions <- d
	result := coordinatorResultFor(t, f.h, d.ID)
	journalFailIf(t, !result.Applied, result)
	repair := collabReceive(t, f.sessions)
	deliveryAssertRepair(t, f.h, root.ID, "dispatching")
	_, err := coordinateCall(t, repair, map[string]any{"action": "repair", "key": "child", "request": root.ID, "content": "private repair", "recipients": []string{"b"}})
	journalError(t, err, nil)
	child := collabReceive(t, f.h.CoordinatorRequests())
	q := coordinatorRequestFacts(t, f.h, child.ID)
	journalFailIf(t, q.ParentID != root.ID || q.RootID != root.ID || q.Attempt != 1 || q.TaskID != repair.request.TaskID || q.Revision != checkpointProjectRevision(child.Revision), q, child)
	stale := coordinatorDecisionFor(root, "stale", "accept")
	before := len(coordinatorFacts(t, f.h))
	f.decisions <- stale
	result = coordinatorResultFor(t, f.h, stale.ID)
	journalFailIf(t, result.Applied || result.Err == nil, result)
	journalFailIf(t, len(coordinatorFacts(t, f.h)) != before, "rejected input invented a request")
	d = coordinatorDecisionFor(child, "reject", "reject")
	d.Revision = f.h.Snapshot().Coordinator.Revision
	f.decisions <- d
	result = coordinatorResultFor(t, f.h, d.ID)
	journalFailIf(t, !result.Applied, result)
	finishPeerSession(repair)
	peerRouteSnapshot(t, f.h, child.Proposal.ProposalID, true)
	close(f.work)
	collabDone(t, f.h.Done())
	state, _, _ := runtimeJournalState(t, f.h)
	journalFailIf(t, state.Reserved != (checkpointJournalBudget{}), state.Reserved)
	raw := documentJSON(t, nativeDocument(t, f.h))
	_, decodeErr := checkpointDecodeDocument(raw, checkpointReadLimits{})
	journalError(t, decodeErr, nil)
	journalFailIf(t, bytes.Contains(raw, []byte("private repair")) || bytes.Contains(raw, []byte("private revision guidance")), "repair content persisted")
	coordinatorRejectHistoryMutations(t, f.h)
}
func coordinatorRejectHistoryMutations(t *testing.T, h *Collaboration) {
	t.Helper()
	state, _, _ := runtimeJournalState(t, h)
	for i, r := range state.Records {
		if r.Coordinator == nil {
			continue
		}
		prefix := []checkpointStateRecord(nil)
		var err error
		for _, old := range state.Records[:i] {
			prefix, err = checkpointJournalApply(prefix, old.Changes, 128)
			journalError(t, err, nil)
		}
		x, err := checkpointBuildIdentityIndex(prefix, state.Options.Content, checkpointReadLimits{})
		journalError(t, err, nil)
		mutations := map[string]func(*checkpointCoordinatorRecord){
			"root":   func(v *checkpointCoordinatorRecord) { v.Request.RootID = "other" },
			"parent": func(v *checkpointCoordinatorRecord) { v.Request.ParentID = v.Request.ID },
			"source": func(v *checkpointCoordinatorRecord) { v.Request.Source.AgentID = "other" },
			"phase":  func(v *checkpointCoordinatorRecord) { v.Phase = "invented" },
			"kind":   func(v *checkpointCoordinatorRecord) { v.Request.Kind = "state" },
		}
		if r.Coordinator.Phase == "admitted" {
			mutations["wait"] = func(v *checkpointCoordinatorRecord) { v.WaitDeadline.Nanoseconds ^= 1 }
			if r.Coordinator.Request.Kind != "review_repair" {
				mutations["attempt"] = func(v *checkpointCoordinatorRecord) { v.Request.Attempt++ }
			}
			if q := r.Coordinator.Request; q.ParentID != "" && (q.Review == nil || q.Kind == "review_repair") {
				for _, old := range state.Records[:i] {
					if n := old.Native; n != nil && n.Physical.WorkID == q.WorkID && n.Physical.Participant != q.Source.Participant {
						other := checkpointNativeBinding(n.Physical).checkpointRecipient
						mutations["lineage-sender"] = func(v *checkpointCoordinatorRecord) {
							v.Request.Source, v.Request.TaskID, v.Request.MembershipRevision = other, n.Physical.TaskID, x.participants[[2]string{other.Participant, other.AgentID}].LeaseRevision
						}
					}
				}
				journalFailIf(t, mutations["lineage-sender"] == nil, "missing real alternate sender")
			}
			if r.Coordinator.Request.Kind == "review_repair" {
				mutations["lineage-counter"] = func(v *checkpointCoordinatorRecord) {
					v.Request.Attempt, v.Request.Review.Revision = v.Request.Attempt+1, v.Request.Review.Revision+1
				}
				mutations["lineage-readset"] = func(v *checkpointCoordinatorRecord) { v.Request.Revision.State++ }
			}
			if r.Coordinator.Request.Review != nil {
				for _, field := range []string{"RootID", "ParentID", "ArtifactID", "EvidenceID", "DecisionID", "RepairID", "ContinuationID"} {
					if field == "DecisionID" && r.Coordinator.Request.Review.Kind == "guidance" {
						continue // The raw host decision is not a committed-plan link.
					}
					mutations["lineage-"+field] = func(v *checkpointCoordinatorRecord) {
						reflect.ValueOf(v.Request.Review).Elem().FieldByName(field).SetString(newID())
					}
				}
				mutations["lineage-revision"] = func(v *checkpointCoordinatorRecord) { v.Request.Review.Revision++ }
			}
			if ref := r.Coordinator.Request.Review; ref != nil && ref.Kind == "review" {
				mutations["artifact"] = func(v *checkpointCoordinatorRecord) { v.Request.Review.ArtifactID = "missing-artifact" }
			}
		}
		for name, mutate := range mutations {
			t.Run(name, func(t *testing.T) {
				copy, err := checkpointCopyData(r, 1<<20)
				journalError(t, err, nil)
				mutate(copy.Coordinator)
				copy.Attempt = copy.Coordinator.Request.Attempt
				if strings.HasPrefix(name, "lineage-") {
					journalFailIf(t, !checkpointCoordinatorGraph(copy.Coordinator, x, state.Records[:i]), "mutation lost valid native graph", name)
				}
				err = checkpointValidateCoordinator(copy, state.Records[:i], checkpointReadLimits{MaxRecords: 65536}, 128)
				journalFailIf(t, err == nil && checkpointCoordinatorGraph(copy.Coordinator, x, state.Records[:i]), "forged coordinator history accepted", i)
			})
		}
	}
}
func TestCheckpointCoordinatorTargetsRequireExplicitStage(t *testing.T) {
	t.Parallel()
	candidates := []CollaborationParticipant{{Participant: "same", AgentID: "agent"}}
	assignments := []WorkAssignmentSnapshot{{AssignmentID: "one", WorkAssignment: WorkAssignment{Participant: "same"}, AgentID: "agent", Epoch: 2, PipelineStageID: "first"}, {AssignmentID: "two", WorkAssignment: WorkAssignment{Participant: "same"}, AgentID: "agent", Epoch: 5, PipelineStageID: "second"}}
	for _, stage := range []string{"first", "second", "", "unknown"} {
		r := checkpointCoordinatorTargets(candidates, assignments, stage)
		journalFailIf(t, len(r) != 1, r)
		journalFailIf(t, stage == "first" && (r[0].AssignmentID != "one" || r[0].Epoch != 2) || stage == "second" && (r[0].AssignmentID != "two" || r[0].Epoch != 5) || (stage == "" || stage == "unknown") && (r[0].AssignmentID != "" || r[0].Epoch != 0), stage, r)
	}
}

func TestCheckpointCoordinatorActualReviewGuidance(t *testing.T) {
	t.Parallel()
	input := make(chan AssignedWork, 2)
	cap := 1
	o := collaborationOptions{Journal: &CheckpointJournalOptions{}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Connection: &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: &ReviewReviseOptions{Author: "a", Reviewer: "b", MaxRevisions: &cap, Exhaustion: "await_policy"}}, Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision, 16)}}}
	f := newPipelineAssignedFixture(t, true, 2, o, nil)
	f.input = input
	sessions := f.start(t, "review", false)
	for _, session := range sessions {
		coordinatorFinishOnCleanup(t, session)
	}
	artifact, review := connectionArtifactReview(t, f, sessions, "artifact")
	d := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{ArtifactID: artifact.Proposal.ProposalID, EvidenceID: review.Proposal.ProposalID}, "private guidance")
	journalFailIf(t, !d.Applied, d)
	guidance := connectionInbox(t, f, sessions["a"])
	journalFailIf(t, len(guidance) != 1 || guidance[0].Repair == nil, guidance)
	deliveryAssertRepair(t, f.h, guidance[0].Repair.RequestID, "delivered")
	q := coordinatorRequestFacts(t, f.h, guidance[0].Repair.RequestID)
	journalFailIf(t, q.Kind != "review_repair" || q.Attempt != 0 || q.ParentID != artifact.ID || q.RootID != artifact.RootID || q.ProposalID != artifact.Proposal.ProposalID || q.Review == nil || q.Review.EvidenceID != review.Proposal.ProposalID || q.Review.DecisionID != d.Decision.ID, q, artifact, review, d)
	_, err := recipeCall(t, sessions["a"], "repair", "fixed", "private revised artifact", "", q.ID)
	journalError(t, err, nil)
	child := collabReceive(t, f.h.CoordinatorRequests())
	journalFailIf(t, child.ParentID != q.ID || child.RootID != q.RootID, child)
	result := connectionDecision(t, f, child, "accept", nil, "")
	journalFailIf(t, !result.Applied, result)
	connectionInbox(t, f, sessions["b"])
	_, err = recipeCall(t, sessions["b"], "review", "last-review", "private review", child.Proposal.ProposalID, "")
	journalError(t, err, nil)
	review = collabReceive(t, f.h.CoordinatorRequests())
	r := connectionDecision(t, f, review, "request_repair", &ReviewRepairTarget{child.Proposal.ProposalID, review.Proposal.ProposalID}, "too many")
	journalFailIf(t, r.Applied || !errors.Is(r.Err, ErrReviewReviseExhausted), r)
	rows := coordinatorFacts(t, f.h)
	last := rows[len(rows)-1]
	journalFailIf(t, last.Request.ID != review.ID || last.Phase != "closed" || last.State != "exhausted", last)
	_, decodeErr := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{})
	journalError(t, decodeErr, nil)
	coordinatorRejectHistoryMutations(t, f.h)
}

func TestCheckpointCoordinatorActualRepeatedAliasTargets(t *testing.T) {
	t.Parallel()
	graph := pipelineLinearFixture(true)
	graph.Edges = nil
	first := graph.Stages[0]
	first.Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	second := first
	second.ID = "second"
	graph.Stages = []PipelineStage{first, second}
	f, input := pipelineFixture(t, graph, true, pipelinePolicy, func(o *collaborationOptions) { o.Journal = &CheckpointJournalOptions{} })
	pipelineSubmit(t, f, input, "same")
	s := collabReceive(t, f.sessions)
	coordinatorFinishOnCleanup(t, s)
	for _, stage := range []string{"", "second"} {
		args := map[string]any{"action": "propose", "key": "target" + stage, "content": "private", "recipients": []string{"a"}}
		if stage != "" {
			args["targetStage"] = stage
		}
		_, err := assignedTool(t, s, "peer", args)
		journalError(t, err, nil)
		req := collabReceive(t, f.h.CoordinatorRequests())
		q := coordinatorRequestFacts(t, f.h, req.ID)
		journalFailIf(t, q.ID != req.ID || q.TargetStage != stage || len(q.Candidates) != 1 || stage == "" && q.Candidates[0].AssignmentID != "", q)
		if stage != "" {
			var want WorkAssignmentSnapshot
			for _, a := range req.Work.Assignments {
				if a.PipelineStageID == stage {
					want = a
				}
			}
			journalFailIf(t, want.AssignmentID == "" || q.Candidates[0].AssignmentID != want.AssignmentID || q.Candidates[0].Epoch != want.Epoch, q, want)
			state, _, _ := runtimeJournalState(t, f.h)
			prefix := []checkpointStateRecord(nil)
			checked := false
			for i, r := range state.Records {
				if r.Coordinator != nil && r.Coordinator.Request.ID == q.ID && r.Coordinator.Phase == "admitted" {
					checked = true
					x, err := checkpointBuildIdentityIndex(prefix, state.Options.Content, checkpointReadLimits{})
					journalError(t, err, nil)
					forged := *r.Coordinator
					forged.Request.Candidates = append([]checkpointRecipient(nil), q.Candidates...)
					forged.Request.Candidates[0].AssignmentID, forged.Request.Candidates[0].Epoch = "", 0
					journalFailIf(t, checkpointCoordinatorGraph(&forged, x, state.Records[:i]), "explicit stage target accepted as unresolved")
					parent := *r.Coordinator
					parent.Request.ID = newID()
					forged = *r.Coordinator
					forged.Request.ParentID = parent.Request.ID
					history := append(append([]checkpointJournalRecord(nil), state.Records[:i]...), checkpointJournalRecord{Coordinator: &parent})
					journalFailIf(t, !checkpointCoordinatorGraph(&forged, x, history), "matching pipeline parent rejected")
					parent.Request.Source.AssignmentID, parent.Request.Source.Epoch = want.AssignmentID, want.Epoch
					journalFailIf(t, parent.Request.Source == q.Source, "missing alternate pipeline assignment")
					journalFailIf(t, checkpointCoordinatorGraph(&forged, x, history), "different pipeline parent assignment accepted")
				}
				var err error
				prefix, err = checkpointJournalApply(prefix, r.Changes, 65536)
				journalError(t, err, nil)
			}
			journalFailIf(t, !checked, "missing admitted target")
		}
	}
}
func TestCheckpointCoordinatorValidatorCapacityAndGoexit(t *testing.T) {
	t.Parallel()
	for _, bounded := range []bool{true, false} {
		t.Run(map[bool]string{true: "capacity", false: "goexit"}[bounded], func(t *testing.T) {
			entered := make(chan struct{}, 1)
			j := &CheckpointJournalOptions{}
			if bounded {
				j.MaxReservations = 9
			}
			f := coordinatorJournalFixture(t, true, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
					entered <- struct{}{}
					runtime.Goexit()
					return nil
				}
			}, j)
			s := f.start(t, "limits", "a")
			coordinatorFinishOnCleanup(t, s)
			peerPropose(t, s, "request", "b")
			req := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "validate", "accept")
			d.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
			f.decisions <- d
			r := coordinatorResultFor(t, f.h, d.ID)
			journalFailIf(t, r.Applied || r.Err == nil, r)
			if bounded {
				select {
				case <-entered:
					t.Fatal("host entered without reservation")
				default:
				}
			} else {
				collabReceive(t, entered)
				rows := coordinatorFacts(t, f.h)
				last := rows[len(rows)-1]
				journalFailIf(t, last.Phase != "returned" || !last.Physical.Returned || last.Physical.Error.Category != string(ErrNativeFailure), last)
				f.h.mu.Lock()
				workers := f.h.coordinator.workers
				f.h.mu.Unlock()
				journalFailIf(t, workers != 0, workers)
			}
		})
	}
}
func TestCheckpointCoordinatorProtectedUninvokedTerminal(t *testing.T) {
	t.Parallel()
	f := coordinatorJournalFixture(t, true, nil, &CheckpointJournalOptions{})
	s := f.start(t, "poison", "a")
	coordinatorFinishOnCleanup(t, s)
	peerPropose(t, s, "request", "b")
	req := collabReceive(t, f.h.CoordinatorRequests())
	f.h.mu.Lock()
	o, err := f.h.checkpointValidatorClaimLocked(f.h.coordinator.byID[req.ID], coordinatorDecisionFor(req, "claim", "accept"))
	if err != nil {
		f.h.mu.Unlock()
		t.Fatal(err)
	}
	f.h.journal.mu.Lock()
	f.h.journal.snapshot.ValidationUsed = f.h.journal.snapshot.Options.MaxValidationBytes - f.h.journal.snapshot.ValidationReserved
	f.h.journal.mu.Unlock()
	entryErr := o.validatorLocked("invoked", checkpointSafeError{Category: "none"})
	err = o.validatorLocked("returned", checkpointClassifyError(entryErr))
	f.h.mu.Unlock()
	journalFailIf(t, entryErr == nil || err != nil || !o.row.Incomplete || !o.row.Physical.Returned || o.row.Physical.Invoked, entryErr, err, o.row)
	state, _, _ := runtimeJournalState(t, f.h)
	for _, r := range state.Reservations {
		journalFailIf(t, r.ID == o.reservation && (r.Normal != (checkpointJournalBudget{}) || r.Terminal != (checkpointJournalBudget{}) || r.TerminalValidation != 0), r)
	}
	_, decodeErr := checkpointDecodeDocument(documentJSON(t, nativeDocument(t, f.h)), checkpointReadLimits{})
	journalFailIf(t, decodeErr == nil, "poisoned document accepted")
}

func TestCheckpointCoordinatorAdmissionProtectsLifetimeBytes(t *testing.T) {
	t.Parallel()
	f := coordinatorJournalFixture(t, true, nil, &CheckpointJournalOptions{})
	s := f.start(t, "bytes", "a")
	coordinatorFinishOnCleanup(t, s)
	peerPropose(t, s, "request", "b")
	req := collabReceive(t, f.h.CoordinatorRequests())
	f.h.mu.Lock()
	defer f.h.mu.Unlock()
	r := f.h.coordinator.byID[req.ID]
	o, err := f.h.checkpointValidatorClaimLocked(r, coordinatorDecisionFor(req, "claim", "accept"))
	journalError(t, err, nil)
	journalError(t, o.validatorLocked("returned", checkpointSafeError{Category: "none"}), nil)
	j := f.h.journal
	snapshot, _ := journalRead(t, j)
	defer func() {
		j.mu.Lock()
		j.snapshot.Options.MaxRecordBytes = snapshot.Options.MaxRecordBytes
		j.mu.Unlock()
	}()
	checked := 0
	for _, record := range snapshot.Records {
		if record.Coordinator == nil || !checkpointOneOf(record.Coordinator.Phase, "admitted", "claimed") {
			continue
		}
		checked++
		raw := documentJSON(t, record)
		j.mu.Lock()
		j.snapshot.Options.MaxRecordBytes = uint64(len(raw)) + 8
		j.mu.Unlock()
		if record.Coordinator.Physical == nil {
			copy := *r
			copy.row.Request.ID = newID()
			copy.row.Request.RootID = copy.row.Request.ID
			err = f.h.checkpointCoordinatorAdmitLocked(&copy)
		} else {
			_, err = f.h.checkpointValidatorClaimLocked(r, coordinatorDecisionFor(req, "other", "accept"))
		}
		journalError(t, err, ErrCheckpointLimit, "complete lifetime byte capacity", record.Coordinator.Phase)
	}
	journalFailIf(t, checked != 2, "missing request or validator admission", checked)
}
