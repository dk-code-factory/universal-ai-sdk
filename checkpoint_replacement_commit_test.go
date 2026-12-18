package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func checkpointCommittedReplacement(t *testing.T, h *Collaboration) (*checkpointReplacementObservation, checkpointJournalSnapshot) {
	t.Helper()
	s, facts := checkpointReplacementFacts(t, h)
	for _, v := range facts {
		if v.Commit != nil {
			return &v, s
		}
	}
	t.Fatal("missing atomic replacement")
	return nil, s
}

func TestCheckpointReplacementCommitOriginalPhysicalOwners(t *testing.T) {
	for _, effect := range []bool{false, true} {
		t.Run(fmt.Sprint(effect), func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			f := checkpointEffectFixture(t, func(context.Context) (string, error) {
				close(entered)
				<-release
				return "unresolved", errors.New("private effect error")
			}, CheckpointJournalOptions{}, func(o *collaborationOptions) { o.Limits = &CollaborationLimits{}; o.Coordinator.Clock = nil })
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			candidate := replacementCandidate(t, f, "a", true)
			journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}), nil)
			admitOwnershipWork(t, f, ownershipWork("original", "a"))
			old := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, old)
			returned := make(chan error, 1)
			if effect {
				checkpointEffectGrant(t, f, old)
				go func() { _, e := checkpointEffectCall(old); returned <- e }()
				collabDone(t, entered)
			}
			req := replacementRequest(t, f.h, "atomic")
			rec, err := f.h.RequestReplacement(context.Background(), req)
			journalError(t, err, nil)
			replacementApprove(t, f.h, rec)
			applied := replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !applied.Applied {
				t.Fatal(applied)
			}
			v, s := checkpointCommittedReplacement(t, f.h)
			{
				counts := checkpointLifetimeExact(t, f.h)
				if counts.Accepted != 1 || counts.InFlight != 1 || !counts.Work[0].Attempts[0].Invalidated {
					t.Fatal("replacement lost accepted lifetime usage", counts)
				}
			}
			f.h.mu.Lock()
			actual := checkpointProjectRevision(f.h.coordinatorRevisionLocked())
			f.h.mu.Unlock()
			if v.Commit.Before != checkpointProjectRevision(req.Revision) || v.Commit.After != actual || !reflect.DeepEqual(v.Request.Assignments, v.Result.Assignments) || v.Commit.After.Work == v.Commit.Before.Work || v.Commit.After.Grants == v.Commit.Before.Grants {
				t.Fatal("not exact original/result revisions", v.Commit, actual)
			}
			journalError(t, checkpointReplacementHistory(s.Records), nil)
			_, rows, _ := runtimeJournalState(t, f.h)
			x, err := checkpointBuildIdentityIndex(rows, s.Options.Content, checkpointReadLimits{MaxBytes: 64 << 20})
			journalError(t, err, nil)
			f.h.journal.mu.Lock()
			history := f.h.journal.history
			if !checkpointReplacementCommitGraph(v, x, history) {
				t.Error("original graph rejected")
			}
			for _, mutate := range []func(*checkpointReplacementCommit){
				func(c *checkpointReplacementCommit) { c.Slots = nil },
				func(c *checkpointReplacementCommit) { c.Slots[0].Source.Version++ },
				func(c *checkpointReplacementCommit) { c.Slots[0].Next = c.Slots[0].Retired },
				func(c *checkpointReplacementCommit) { c.Slots[0].Fence = c.Slots[0].Next },
				func(c *checkpointReplacementCommit) { c.Slots[0].WorkAfter = c.Slots[0].WorkBefore },
				func(c *checkpointReplacementCommit) { c.MemberAfter = c.MemberBefore },
				func(c *checkpointReplacementCommit) { c.Before.Work = "forged" },
				func(c *checkpointReplacementCommit) { c.After.Membership++ },
				func(c *checkpointReplacementCommit) { c.OwnershipAfter++ },
			} {
				copy, _ := checkpointCopyData(checkpointJournalRecord{ReplacementPreparation: v}, 1<<20)
				mutate(copy.ReplacementPreparation.Commit)
				if checkpointReplacementCommitGraph(copy.ReplacementPreparation, x, history) {
					t.Error("accepted corrupt transition")
				}
			}
			f.h.journal.mu.Unlock()
			for i, r := range s.Records {
				if r.ReplacementBatch != nil && i+1 < len(s.Records) {
					if checkpointReplacementHistory(s.Records[:i+1]) == nil {
						t.Fatal("accepted partial replacement prefix", i)
					}
				}
			}
			copy, _ := checkpointCopyData(s, 64<<20)
			for i := range copy.Records {
				if copy.Records[i].ReplacementBatch != nil {
					copy.Records[i].ReplacementBatch.RequestID = "spliced"
					break
				}
			}
			journalError(t, checkpointReplacementHistory(copy.Records), ErrCheckpointInvalid)
			t.Run("missing_certificate", func(t *testing.T) {
				stripped, err := checkpointCopyData(s, 64<<20)
				journalError(t, err, nil)
				for i := range stripped.Records {
					stripped.Records[i].ReplacementBatch = nil
					if v := stripped.Records[i].ReplacementPreparation; v != nil {
						v.Commit = nil
					}
				}
				journalError(t, checkpointReplacementHistory(stripped.Records), ErrCheckpointInvalid)
				for i, record := range stripped.Records {
					if v := record.ReplacementPreparation; v != nil && v.Result != nil && v.Result.Applied {
						journalError(t, checkpointValidateReplacementPreparation(record, stripped.Records[:i], s.Options.Content, checkpointReadLimits{MaxRecords: 65536}, 128), ErrCheckpointInvalid)
						if checkpointReplacementCommitGraph(v, x, history) {
							t.Fatal("accepted applied outcome without ownership certificate")
						}
					}
				}
			})
			_, fence, effectRow := checkpointEffectRows(t, f.h)
			if fence.PhysicalSettled || fence.AgentID != old.request.AgentID || fence.Epoch != 1 || effect && (effectRow.Settled || effectRow.AgentID != old.request.AgentID) {
				t.Fatal("replacement settled/rebranded old physical work", fence, effectRow)
			}
			checkpointPipelineDocument(t, f.h)
			if _, e := f.h.CaptureCheckpoint(context.Background()); !errors.Is(e, ErrCheckpointUnsupported) {
				t.Fatal(e)
			}
			if effect {
				once.Do(func() { close(release) })
				if collabReceive(t, returned) == nil {
					t.Fatal("lost effect uncertainty")
				}
			}
			restore := checkpointOwnershipFreezeEntries(f.h)
			finishPeerSession(old)
			collabEventually(t, func() bool { _, row, _ := checkpointEffectRows(t, f.h); return row.PhysicalSettled })
			restore()
			_, fence, effectRow = checkpointEffectRows(t, f.h)
			if fence.AgentID != old.request.AgentID || effect && !effectRow.Settled {
				t.Fatal(fence, effectRow)
			}
			checkpointPipelineDocument(t, f.h)
		})
	}
}

func TestCheckpointReplacementCommitMembershipCASAndExternalDrain(t *testing.T) {
	for _, action := range []string{"membership", "assignment", "external_close"} {
		t.Run(action, func(t *testing.T) {
			f := checkpointEffectFixture(t, func(context.Context) (string, error) { return "", nil }, CheckpointJournalOptions{})
			candidate := replacementCandidate(t, f, "a", true)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { close(entered); <-release; return nil }}), nil)
			admitOwnershipWork(t, f, ownershipWork("drain", "a"))
			old := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, old)
			req := replacementRequest(t, f.h, "stale")
			rec, e := f.h.RequestReplacement(context.Background(), req)
			journalError(t, e, nil)
			replacementApprove(t, f.h, rec)
			collabDone(t, entered)
			var closed chan struct{}
			switch action {
			case "membership":
				journalError(t, f.h.Detach("b"), nil)
			case "assignment":
				journalError(t, f.h.InvalidateWorkOwnershipPolicy(), nil)
			case "external_close":
				closed = make(chan struct{})
				go func() { _ = f.agents[0].Close(); close(closed) }()
				collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.leases["a"] == nil })
				select {
				case <-closed:
					t.Fatal("Close returned before original native return")
				default:
				}
			}
			once.Do(func() { close(release) })
			got := replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.State == "rejected" || r.State == "cancelled" })
			if got.Applied {
				t.Fatal(got)
			}
			collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.coordinator.workers == 0 })
			s, rows, _ := runtimeJournalState(t, f.h)
			for _, r := range s.Records {
				if r.ReplacementBatch != nil {
					t.Fatal("rejected CAS published transition")
				}
			}
			if action == "external_close" {
				for _, r := range rows {
					if p := r.Participant; p != nil && p.AgentID == old.request.AgentID && (p.Current || !p.Retired) {
						t.Fatal("invented active membership", p)
					}
				}
				last := nativeLast(t, f.h)
				if last.Physical.Returned || last.Physical.AgentID != old.request.AgentID {
					t.Fatal("lost original draining task", last)
				}
			}
			checkpointPipelineDocument(t, f.h)
			finishPeerSession(old)
			if closed != nil {
				collabDone(t, closed)
			}
		})
	}
}

func TestCheckpointReplacementCommitBoundedRollback(t *testing.T) {
	for _, bound := range []string{"entries", "bytes", "history", "reservations", "validation"} {
		t.Run(bound, func(t *testing.T) {
			f := checkpointReplacementFixture(t, false)
			candidate := replacementCandidate(t, f, "a", true)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { close(entered); <-release; return nil }}), nil)
			req := replacementRequest(t, f.h, "bound")
			rec, e := f.h.RequestReplacement(context.Background(), req)
			journalError(t, e, nil)
			replacementApprove(t, f.h, rec)
			collabDone(t, entered)
			j := f.h.journal
			var options checkpointJournalOptions
			func() {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				j.mu.Lock()
				options = j.snapshot.Options
				switch bound {
				case "entries":
					j.snapshot.Options.MaxEntries = j.snapshot.Used.Entries + j.snapshot.Reserved.Entries
				case "history":
					j.snapshot.Options.MaxHistory = j.snapshot.Used.History + j.snapshot.Reserved.History
				case "reservations":
					j.snapshot.Options.MaxReservations = uint64(len(j.reservations))
				}
				j.mu.Unlock()
				if bound == "bytes" || bound == "validation" {
					// The actual validator return frees its protected unused budget.
					// Calculate that exact prefix on detached state, then leave no new
					// admission headroom at the following replacement cut.
					b, err := j.beginBatch()
					journalError(t, err, nil)
					defer b.abort()
					o := *f.h.coordinator.replacements[req.ID].checkpoint.validator
					o.h = &Collaboration{journal: b.draft}
					journalError(t, o.observeLocked("validator_returned", "", nil), nil)
					bytes, validation := b.draft.snapshot.Used.Bytes+b.draft.snapshot.Reserved.Bytes, b.draft.snapshot.ValidationUsed+b.draft.snapshot.ValidationReserved
					b.abort()
					j.mu.Lock()
					if bound == "bytes" {
						j.snapshot.Options.MaxBytes = bytes
					} else {
						j.snapshot.Options.MaxValidationBytes = validation
					}
					j.mu.Unlock()
				}
			}()
			once.Do(func() { close(release) })
			got := replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if got.Applied || !errors.Is(got.Err, ErrCheckpointLimit) {
				t.Fatal(bound, got.Applied, got.Err)
			}
			collabEventually(t, func() bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.coordinator.workers == 0 })
			f.h.mu.Lock()
			j.mu.Lock()
			j.snapshot.Options = options
			j.mu.Unlock()
			if f.h.leases["a"] == nil || f.h.leases["a"].agent.c.id != req.AgentID || len(f.h.checkpointOwners.members) != 3 {
				t.Error("partial member handles installed")
			}
			f.h.mu.Unlock()
			candidate.c.mu.Lock()
			reserved, leased := candidate.c.forkReserved, candidate.c.lease != nil
			candidate.c.mu.Unlock()
			if reserved || leased {
				t.Fatal("candidate ownership leaked")
			}
			s, _, _ := runtimeJournalState(t, f.h)
			for _, r := range s.Records {
				if r.ReplacementBatch != nil {
					t.Fatal("partial journal published")
				}
			}
			checkpointPipelineDocument(t, f.h)
		})
	}
}

func TestCheckpointReplacementCommitAllLiveAtomicRows(t *testing.T) {
	for _, mode := range []string{"assigned", "legacy", "mixed", "pipeline"} {
		t.Run(mode, func(t *testing.T) {
			legacy := make(chan Work, 4)
			var f *assignedFixture
			var pipeline chan PipelineWork
			if mode == "pipeline" {
				f, pipeline = pipelineFixture(t, pipelineLinearFixture(true), true, pipelinePolicy, func(o *collaborationOptions) { checkpointPipelineOptions(o); o.Journal.MaxValidationBytes = 4 << 30 })
			} else {
				input := make(chan AssignedWork, 4)
				opts := collaborationOptions{Journal: &CheckpointJournalOptions{MaxValidationBytes: 4 << 30}, CollaborationOptions: CollaborationOptions{Work: legacy, AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}, Participants: &ParticipantOptions{}}}
				ownershipOptions(&opts.CollaborationOptions)
				f = newPipelineAssignedFixture(t, true, 1, opts, nil)
				f.input = input
			}
			candidate := replacementCandidate(t, f, "a", true)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { close(entered); <-release; return nil }}), nil)
			if mode == "pipeline" {
				pipelineSubmit(t, f, pipeline, "pipeline")
			} else {
				for i := 0; i < 3; i++ {
					id := fmt.Sprint("work-", i)
					if mode == "legacy" || mode == "mixed" && i%2 == 0 {
						legacy <- Work{ID: id, Assignee: "a", Goal: "goal"}
						if !collabReceive(t, f.h.Admissions()).Admitted {
							t.Fatal("legacy rejected")
						}
					} else {
						admitOwnershipWork(t, f, ownershipWork(id, "a"))
					}
				}
			}
			native := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, native)
			req := replacementRequest(t, f.h, "all-live")
			rec, e := f.h.RequestReplacement(context.Background(), req)
			journalError(t, e, nil)
			replacementApprove(t, f.h, rec)
			collabDone(t, entered)
			stop, joined, seenOld, seenNew := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			failures := make(chan string, 1)
			var stopOnce sync.Once
			t.Cleanup(func() { stopOnce.Do(func() { close(stop) }); collabDone(t, joined) })
			go func() {
				defer close(joined)
				oldSeen, newSeen := false, false
				for {
					select {
					case <-stop:
						return
					default:
					}
					_, rows, err := f.h.journal.read()
					if err != nil {
						failures <- err.Error()
						return
					}
					newMember := false
					for _, row := range rows {
						if row.Participant != nil && row.Participant.AgentID == candidate.c.id && row.Participant.Current {
							newMember = true
						}
					}
					count := 0
					for _, row := range rows {
						a := row.Assignment
						if a == nil || a.Retired {
							continue
						}
						if a.Participant == "a" {
							count++
							want, epoch := req.AgentID, uint64(1)
							if newMember {
								want, epoch = candidate.c.id, 2
							}
							if a.AgentID != want || a.Epoch != epoch {
								failures <- "mixed membership/assignment cut"
								return
							}
						}
					}
					if count != len(req.Assignments) {
						failures <- "lost live assignment"
						return
					}
					if !newMember && !oldSeen {
						close(seenOld)
						oldSeen = true
					}
					if newMember && !newSeen {
						close(seenNew)
						newSeen = true
					}
				}
			}()
			collabDone(t, seenOld)
			once.Do(func() { close(release) })
			got := replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !got.Applied {
				t.Fatal(got.Err)
			}
			collabDone(t, seenNew)
			stopOnce.Do(func() { close(stop) })
			collabDone(t, joined)
			select {
			case e := <-failures:
				t.Fatal(e)
			default:
			}
			v, s := checkpointCommittedReplacement(t, f.h)
			if len(v.Commit.Slots) != len(req.Assignments) {
				t.Fatal(v.Commit)
			}
			journalError(t, checkpointReplacementHistory(s.Records), nil)
			checkpointPipelineDocument(t, f.h)
			finishPeerSession(native)
		})
	}
}

func TestCheckpointReplacementCommitSynchronousRetirement(t *testing.T) {
	f := checkpointEffectFixture(t, func(context.Context) (string, error) { return "", nil }, CheckpointJournalOptions{})
	candidate := replacementCandidate(t, f, "a", true)
	journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}), nil)
	sessions := f.start(t, "routing", false)
	for _, s := range sessions {
		coordinatorFinishOnCleanup(t, s)
	}
	_, err := assignedTool(t, sessions["a"], "peer", map[string]any{"action": "propose", "key": "delivery", "recipients": []string{"b"}, "content": "private message"})
	journalError(t, err, nil)
	peer := collabReceive(t, f.h.CoordinatorRequests())
	f.h.coordinatorDecision(coordinatorDecisionFor(peer, "accept", "accept"))
	if !coordinatorResultFor(t, f.h, "accept").Applied {
		t.Fatal("delivery approval failed")
	}
	collabEventually(t, func() bool {
		facts := deliveryFacts(t, f.h)
		return len(facts) > 1 && facts[len(facts)-1].Phase == "waiting"
	})
	_, err = assignedTool(t, sessions["a"], "coordinate", map[string]any{"action": "state", "key": "pending", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"status": "unapproved"}}}}})
	journalError(t, err, nil)
	pending := collabReceive(t, f.h.CoordinatorRequests())
	req := replacementRequest(t, f.h, "retire")
	rec, err := f.h.RequestReplacement(context.Background(), req)
	journalError(t, err, nil)
	replacementApprove(t, f.h, rec)
	got := replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !got.Applied {
		t.Fatal(got.Err)
	}
	v, s := checkpointCommittedReplacement(t, f.h)
	closed, invalidated := false, false
	for _, r := range s.Records {
		if r.ReplacementBatch == nil {
			continue
		}
		if c := r.Coordinator; c != nil && c.Request.ID == pending.ID {
			closed = c.Phase == "closed" && c.State == "invalidated"
		}
		if d := r.DeliveryEvent; d != nil {
			invalidated = d.Phase == "invalidated" && d.Delivery.Settled
		}
	}
	if !closed || !invalidated {
		t.Fatal("retirement escaped atomic cut", closed, invalidated)
	}
	f.h.mu.Lock()
	actual := checkpointProjectRevision(f.h.coordinatorRevisionLocked())
	f.h.mu.Unlock()
	if v.Commit.After != actual {
		t.Fatal("retirement result fingerprint was predicted", v.Commit.After, actual)
	}
	checkpointPipelineDocument(t, f.h)
}
