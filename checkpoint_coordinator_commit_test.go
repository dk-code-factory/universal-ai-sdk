package agents

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
)

func coordinatorDecisionFacts(t *testing.T, h *Collaboration) (checkpointJournalSnapshot, []checkpointCoordinatorDecision) {
	t.Helper()
	s, _, _ := runtimeJournalState(t, h)
	var out []checkpointCoordinatorDecision
	for _, r := range s.Records {
		if r.CoordinatorDecision != nil {
			out = append(out, *r.CoordinatorDecision)
		}
	}
	return s, out
}
func TestCheckpointCoordinatorAtomicMixedHeldValidation(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f := coordinatorJournalFixture(t, false, func(o *CoordinatorOptions) {
		o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
			close(entered)
			<-release
			return nil
		}
	}, &CheckpointJournalOptions{})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	s := f.start(t, "atomic", "a")
	coordinatorFinishOnCleanup(t, s)
	peerPropose(t, s, "proposal", "b")
	q := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(q, "atomic-decision", "accept")
	d.Reason = "private decision reason"
	d.Effects = CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"role": "private role"}}}, Groups: []CoordinatorGroup{{Name: "approved", Participants: []string{"a", "b"}}}, Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}, Membership: []CoordinatorMembership{{Participant: "c", Detach: true}}}
	before := f.h.Snapshot()
	f.decisions <- d
	collabDone(t, entered)
	assertCoordinatorUnchanged(t, before, f.h.Snapshot())
	_, facts := coordinatorDecisionFacts(t, f.h)
	if len(facts) != 0 {
		t.Fatal("decision exposed before validation", facts)
	}
	once.Do(func() { close(release) })
	result := coordinatorResultFor(t, f.h, d.ID)
	if !result.Applied {
		t.Fatal(result)
	}
	f.h.mu.Lock()
	actual := checkpointProjectRevision(f.h.coordinatorRevisionLocked())
	memberCount := len(f.h.leases)
	f.h.mu.Unlock()
	state, facts := coordinatorDecisionFacts(t, f.h)
	if len(facts) != 1 || facts[0].Resulting != actual || facts[0].Expected != checkpointProjectRevision(q.Revision) || memberCount != 2 || len(facts[0].Effects) < 4 || len(facts[0].Recipients) != 1 || facts[0].Recipients[0].AgentID != q.Proposal.Candidates[0].AgentID {
		t.Fatal("not one exact owner cut", facts, actual, memberCount)
	}
	journalError(t, checkpointDecisionHistory(state.Records), nil)
	for i, r := range state.Records {
		if r.DecisionBatch != nil && r.CoordinatorDecision == nil {
			journalError(t, checkpointDecisionHistory(state.Records[:i+1]), ErrCheckpointInvalid)
		}
	}
	for _, mutate := range []func(*checkpointJournalSnapshot){
		func(v *checkpointJournalSnapshot) {
			for i := range v.Records {
				if v.Records[i].DecisionBatch != nil {
					v.Records[i].DecisionBatch.First++
					return
				}
			}
		},
		func(v *checkpointJournalSnapshot) {
			for i := range v.Records {
				if x := v.Records[i].CoordinatorDecision; x != nil {
					x.Effects = nil
					return
				}
			}
		},
		func(v *checkpointJournalSnapshot) {
			for i := range v.Records {
				if x := v.Records[i].CoordinatorDecision; x != nil {
					x.Recipients = nil
					return
				}
			}
		},
		func(v *checkpointJournalSnapshot) {
			for i := range v.Records {
				v.Records[i].DecisionBatch = nil
			}
		},
	} {
		copy, err := checkpointCopyData(state, 64<<20)
		journalError(t, err, nil)
		mutate(&copy)
		journalError(t, checkpointDecisionHistory(copy.Records), ErrCheckpointInvalid)
	}
	raw := documentJSON(t, nativeDocument(t, f.h))
	if bytes.Contains(raw, []byte("private decision reason")) || bytes.Contains(raw, []byte("private role")) {
		t.Fatal("content-off retained private decision material")
	}
	_, err := checkpointDecodeDocument(raw, checkpointReadLimits{})
	journalError(t, err, nil)
	for i := range state.Records {
		if v := state.Records[i].CoordinatorDecision; v != nil {
			secret := "forged content"
			v.Reason.State = "included"
			v.Reason.Text = &secret
			journalError(t, checkpointValidateCoordinatorDecision(state.Records[i], state.Records[:i], state.Options.Content), ErrCheckpointUnsupported)
		}
	}
	if _, err = f.h.CaptureCheckpoint(context.Background()); err == nil {
		t.Fatal("incomplete owner coverage accepted")
	}
}
func TestCheckpointCoordinatorRejectedConflictingAndRetryAudits(t *testing.T) {
	f := coordinatorJournalFixture(t, false, nil, &CheckpointJournalOptions{})
	s := f.start(t, "audits", "a")
	coordinatorFinishOnCleanup(t, s)
	peerPropose(t, s, "proposal", "b")
	q := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(q, "stale", "accept")
	d.Revision.State++
	before := f.h.Snapshot()
	changed := d
	changed.Reason = "different retry"
	valid := coordinatorDecisionFor(q, "valid", "accept")
	for _, attempt := range []CoordinatorDecision{d, d, changed, valid} {
		f.h.coordinatorDecision(attempt)
		if coordinatorResultFor(t, f.h, attempt.ID).Applied != (attempt.ID == valid.ID) {
			t.Fatal("unexpected decision result", attempt.ID)
		}
		if attempt.ID != valid.ID {
			assertCoordinatorUnchanged(t, before, f.h.Snapshot())
		}
	}
	_, facts := coordinatorDecisionFacts(t, f.h)
	if len(facts) != 4 {
		t.Fatal(facts)
	}
	for i, want := range []string{"stale", "observed", "conflict", "applied"} {
		if facts[i].Disposition != want {
			t.Fatal(facts)
		}
	}
	ownerDocumentValid(t, f.h)
}
func TestCheckpointCoordinatorProtectedRejectionAfterReservationFailure(t *testing.T) {
	for _, bound := range []string{"entries", "bytes", "history", "physical", "reservations", "validation"} {
		t.Run(bound, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			f := coordinatorJournalFixture(t, false, func(o *CoordinatorOptions) {
				o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
					close(entered)
					<-release
					return nil
				}
			}, &CheckpointJournalOptions{})
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			s := f.start(t, "bounded", "a")
			coordinatorFinishOnCleanup(t, s)
			peerPropose(t, s, "proposal", "b")
			q := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(q, "bounded-decision", "accept")
			d.Effects = CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"role": "never committed"}}}, Groups: []CoordinatorGroup{{Name: "never", Participants: []string{"b"}}}, Grants: []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}}
			f.decisions <- d
			collabDone(t, entered)
			before := f.h.Snapshot()
			j := f.h.journal
			j.mu.Lock()
			options := j.snapshot.Options
			switch bound {
			case "entries":
				j.snapshot.Options.MaxEntries = j.snapshot.Used.Entries + j.snapshot.Reserved.Entries
			case "bytes":
				j.snapshot.Options.MaxBytes = j.snapshot.Used.Bytes + j.snapshot.Reserved.Bytes
			case "history":
				j.snapshot.Options.MaxHistory = j.snapshot.Used.History + j.snapshot.Reserved.History
			case "physical":
				j.snapshot.Options.MaxPhysical = j.snapshot.Used.Physical + j.snapshot.Reserved.Physical
			case "reservations":
				j.snapshot.Options.MaxReservations = uint64(len(j.reservations))
			case "validation":
				j.snapshot.Options.MaxValidationBytes = j.snapshot.ValidationUsed + j.snapshot.ValidationReserved
			}
			j.mu.Unlock()
			t.Cleanup(func() { j.mu.Lock(); j.snapshot.Options = options; j.mu.Unlock() })
			once.Do(func() { close(release) })
			result := coordinatorResultFor(t, f.h, d.ID)
			if result.Applied || result.Err == nil {
				t.Fatal("capacity failure accepted", bound, result)
			}
			assertCoordinatorUnchanged(t, before, f.h.Snapshot())
			f.h.mu.Lock()
			pending := len(f.h.coordinator.checkpointAudits)
			failed := f.h.checkpointOwners.failed
			f.h.mu.Unlock()
			if pending != 0 || failed {
				t.Fatal("protected rejection lost its reservation", bound, pending, failed)
			}
			j.mu.Lock()
			j.snapshot.Options = options
			j.mu.Unlock()
			state, facts := coordinatorDecisionFacts(t, f.h)
			if len(facts) != 1 || facts[0].Disposition != "rejected" || facts[0].Applied {
				t.Fatal("rejection audit missing", facts)
			}
			for _, r := range state.Records {
				if r.DecisionBatch != nil {
					t.Fatal("partial decision published")
				}
				if r.CoordinatorDecision != nil && (len(r.CoordinatorDecision.Effects) != 0 || len(r.CoordinatorDecision.Recipients) != 0) {
					t.Fatal("rejection claimed effects")
				}
			}
			for _, reservation := range state.Reservations {
				if reservation.Kind == "coordinator_decision" && (reservation.Normal.Entries+reservation.Terminal.Entries != 0) {
					t.Fatal("decision capacity leaked", reservation)
				}
			}
			ownerDocumentValid(t, f.h)
		})
	}
}

func TestCheckpointCoordinatorAtomicNativeClaim(t *testing.T) {
	for _, reject := range []bool{false, true} {
		t.Run(map[bool]string{false: "commit", true: "physical_capacity"}[reject], func(t *testing.T) {
			f := checkpointEffectFixture(t, func(context.Context) (string, error) { return "", nil }, CheckpointJournalOptions{}, func(o *collaborationOptions) { o.Limits = &CollaborationLimits{}; o.Coordinator.Clock = nil })
			admitOwnershipWork(t, f, ownershipWork("claim", "a"))
			old := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, old)
			admitOwnershipWork(t, f, ownershipWork("control", "b"))
			source := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, source)
			applyOwnership(t, f.h, "reassign", ownershipChange(findOwnershipWork(t, f.h, "claim"), "reassign", "b"))
			finishPeerSession(old)
			collabEventually(t, func() bool {
				snapshot := f.h.Snapshot()
				return snapshot.WorkOwnership.Fences[0].PhysicalSettled && snapshot.AssignedWork[0].History[0].Outcome != nil
			})
			current := findOwnershipWork(t, f.h, "claim")
			fence := f.h.Snapshot().WorkOwnership.Fences[0]
			_, err := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "reconcile", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: current.WorkID, FenceID: fence.ID, Revision: current.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "observed completion"}}})
			journalError(t, err, nil)

			_, err = assignedTool(t, source, "coordinate", map[string]any{"action": "state", "key": "claim", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"role": "claim request"}}}}})
			journalError(t, err, nil)
			q := collabReceive(t, f.h.CoordinatorRequests())
			current = findOwnershipWork(t, f.h, "claim")
			d := coordinatorDecisionFor(q, "claim-slot", "update")
			d.Effects.Ownership = []WorkOwnershipChange{{WorkID: current.WorkID, AssignmentID: current.Assignments[0].AssignmentID, Kind: "continue", Participant: "b", Revision: current.Revision, Epoch: current.Assignments[0].Epoch, Content: "approved continuation"}}
			var actual checkpointOwnerRevision
			var cut checkpointJournalSnapshot
			func() {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				journalError(t, f.h.checkpointReserveDecisionLocked(d), nil)
				j := f.h.journal
				if reject {
					j.mu.Lock()
					old := j.snapshot.Options.MaxPhysical
					j.snapshot.Options.MaxPhysical = j.snapshot.Used.Physical + j.snapshot.Reserved.Physical
					j.mu.Unlock()
					defer func() { j.mu.Lock(); j.snapshot.Options.MaxPhysical = old; j.mu.Unlock() }()
				}
				err = f.h.coordinatorCommitLocked(f.h.coordinator.byID[q.ID], d)
				f.h.coordinatorRecordDecisionLocked(f.h.coordinator.byID[q.ID], d, err)
				actual = checkpointProjectRevision(f.h.coordinatorRevisionLocked())
				cut, _, _ = j.read()
			}()
			result := coordinatorResultFor(t, f.h, d.ID)
			if reject {
				if err == nil || result.Applied || !findOwnershipWork(t, f.h, "claim").Assignments[0].ContinuationBlocked {
					t.Fatal("native preflight mutated owner", result)
				}
				assertNoOwnershipSession(t, f)
			} else {
				if err != nil || !result.Applied {
					t.Fatal(result, err)
				}
				var decision *checkpointCoordinatorDecision
				native := 0
				for _, r := range cut.Records {
					if r.CoordinatorDecision != nil {
						decision = r.CoordinatorDecision
					}
					if r.DecisionBatch != nil && r.Native != nil && r.Native.Phase == "intent" {
						native++
					}
				}
				if decision == nil || decision.Resulting != actual || native != 1 {
					t.Fatal("native intent or exact read set escaped cut", decision, actual, native)
				}
				finishPeerSession(source)
				target := collabReceive(t, f.sessions)
				coordinatorFinishOnCleanup(t, target)
				if target.request.Participant != "b" {
					t.Fatal(target.request.Participant)
				}
			}
			ownerDocumentValid(t, f.h)
		})
	}
}

func TestCheckpointCoordinatorRejectedAuditEdges(t *testing.T) {
	for name, reason := range map[string]string{"invalid_utf8": "\xff", "oversized": strings.Repeat("x", 101), "pending_conflict": "conflict", "record_bytes": strings.Repeat("x", 16<<10), "encoded_bytes": strings.Repeat("\x01", 12000)} {
		t.Run(name, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			j := &CheckpointJournalOptions{}
			j.Content.Policy.Categories = []string{"work_messages"}
			j.Content.WorkMessages.MaxBytes = 100
			if name == "record_bytes" || name == "encoded_bytes" {
				j.Content.WorkMessages.MaxBytes, j.MaxRecordBytes = 64<<10, 16<<10
			}
			f := coordinatorJournalFixture(t, false, func(o *CoordinatorOptions) {
				o.MaxBytes = 128 << 10
				o.ValidateGrants = func(context.Context, CoordinatorRequest, CoordinatorDecision) error {
					close(entered)
					<-release
					return ErrCoordinatorDecision
				}
			}, j)
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			s := f.start(t, "edge", "a")
			coordinatorFinishOnCleanup(t, s)
			peerPropose(t, s, "proposal", "b")
			q := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(q, "edge-decision", "accept")
			restore := func() {}
			if name == "pending_conflict" {
				d.Effects.Grants = []CoordinatorGrant{{Participant: "b", Operations: []string{"peer"}}}
				f.h.coordinatorDecision(d)
				collabDone(t, entered)
				f.h.mu.Lock()
				protected := f.h.coordinator.checkpointAudits[d.ID]
				f.h.mu.Unlock()
				changed := d
				changed.Reason = reason
				f.h.coordinatorDecision(changed)
				f.h.mu.Lock()
				retained := f.h.coordinator.checkpointAudits[d.ID]
				f.h.mu.Unlock()
				if protected == "" || retained != protected {
					t.Fatal("conflict consumed original protected audit")
				}
				journal := f.h.journal
				journal.mu.Lock()
				bound := journal.snapshot.Options.MaxReservations
				journal.snapshot.Options.MaxReservations = uint64(len(journal.reservations))
				journal.mu.Unlock()
				restore = func() { journal.mu.Lock(); journal.snapshot.Options.MaxReservations = bound; journal.mu.Unlock() }
				t.Cleanup(restore)
				once.Do(func() { close(release) })
			} else {
				d.Reason = reason
				if name == "oversized" {
					d.Revision.State++
				}
				f.h.coordinatorDecision(d)
			}
			if coordinatorResultFor(t, f.h, d.ID).Applied {
				t.Fatal("rejected edge applied")
			}
			restore()
			_, facts := coordinatorDecisionFacts(t, f.h)
			want := 1
			if name == "pending_conflict" {
				want = 2
			}
			f.h.mu.Lock()
			failed, pending := f.h.checkpointOwners.failed, len(f.h.coordinator.checkpointAudits)
			f.h.mu.Unlock()
			if failed || pending != 0 || len(facts) != want || facts[len(facts)-1].Applied || facts[len(facts)-1].Reason.Text != nil {
				t.Fatal("rejected audit missing or unsafe", failed, pending, facts)
			}
			ownerDocumentValid(t, f.h)
		})
	}
}
