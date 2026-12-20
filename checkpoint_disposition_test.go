package agents

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
)

func dispositionFixture(t *testing.T, generic bool, validate func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error, terminal ...bool) (*Collaboration, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	_, agent := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		close(entered)
		<-release
		return Response{Text: "original"}, nil
	}))
	input := make(chan Work, 1)
	old := newRuntimeJournalTest(t, CollaborationOptions{Work: input, WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}}, &CheckpointJournalOptions{PolicyRequirements: []CheckpointPolicyRequirement{{Kind: "ownership_validator", HostID: "ownership", Version: "v1"}}})
	t.Cleanup(finish)
	attachTest(t, old, "alice", agent)
	input <- Work{ID: "original", Assignee: "alice", Goal: "old content"}
	collabDone(t, entered)
	source := capturedCheckpoint(t, old)
	finish()
	collabReceive(t, old.Outcomes())
	if len(terminal) > 0 && terminal[0] {
		// Outcome publication precedes the delivery owner's settlement tick.
		collabEventually(t, func() bool { return ownerWorkRow(t, old, "original").Settled })
		source = capturedCheckpoint(t, old)
	}
	count := new(atomic.Int32)
	current := CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{Validate: func(ctx context.Context, tx WorkTransaction, s WorkOwnershipSnapshot) error {
		count.Add(1)
		if validate != nil {
			return validate(ctx, tx, s)
		}
		return nil
	}}}}
	r, req, calls := resumeCandidates(t, source, current, generic)
	req.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
		collabClose(t, old)
		return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
	})
	_, err := r.Resume(context.Background(), req)
	journalError(t, err, nil)
	return r.owner.core, count, calls
}
func dispositionTransaction(t *testing.T, h *Collaboration, id string) WorkTransaction {
	t.Helper()
	s := h.Snapshot().WorkOwnership
	tx := WorkTransaction{ID: id, Revision: s.Revision}
	for _, f := range s.Fences {
		if f.Recovery != nil && f.WorkID == "original" {
			tx.Dispositions = append(tx.Dispositions, CheckpointDisposition{Target: *f.Recovery, Outcome: "settled"})
		}
	}
	if len(tx.Dispositions) == 0 {
		t.Fatal("missing canonical historical evidence")
	}
	return tx
}
func TestCheckpointDispositionExactAtomicAndRetry(t *testing.T) {
	t.Parallel()

	for _, generic := range []bool{false, true} {
		t.Run(map[bool]string{false: "tools", true: "bridge"}[generic], func(t *testing.T) {
			h, validators, calls := dispositionFixture(t, generic, nil)
			tx := dispositionTransaction(t, h, "disposition")
			before := h.Snapshot()
			result, err := h.ApplyWorkTransaction(context.Background(), tx)
			journalError(t, err, nil)
			journalFailIf(t, !result.Applied || validators.Load() != 1, "not validated exactly once")
			cut := capturedCheckpoint(t, h)
			journalFailIf(t, !reflect.DeepEqual(before.Work, h.Snapshot().Work) || len(h.Snapshot().Recovery.BlockedWork) != 1 || calls.Load() != 3, "disposition ran/reopened work")
			retry, err := h.ApplyWorkTransaction(context.Background(), tx)
			journalError(t, err, nil)
			journalFailIf(t, retry.ID != result.ID || validators.Load() != 1, "lost receipt replayed validation")
			tx.Dispositions[0].Outcome = "failed"
			_, err = h.ApplyWorkTransaction(context.Background(), tx)
			journalError(t, err, ErrWorkOwnership)
			tx.Dispositions[0].Target.Operations = nil // The saved receipt owns its own nested copy.
			retry, _ = h.ApplyWorkTransaction(context.Background(), result.Transaction)
			journalFailIf(t, !reflect.DeepEqual(retry.Transaction, result.Transaction), "receipt aliased caller")
			d, err := checkpointDecodeDocument(cut.Payload(), checkpointReadLimits{})
			journalError(t, err, nil)
			var observation *checkpointDispositionRecord
			for _, r := range d.Journal.Records {
				if r.HistoricalDisposition != nil {
					observation = r.HistoricalDisposition
				}
			}
			journalFailIf(t, observation == nil || observation.RequestID != "disposition" || !reflect.DeepEqual(observation.Dispositions, result.Transaction.Dispositions), "D1 observation lost exact identity")
			// Restoring again retains disposition observations without rerunning validation.
			next, request, nextCalls := resumeCandidates(t, cut, CheckpointCollaborationOptions{CollaborationOptions: CollaborationOptions{WorkOwnership: &WorkOwnershipOptions{Validate: func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error { return nil }}}}, generic)
			request.Authority = NewCheckpointRecoveryAuthority(func(context.Context, CheckpointReservationView) (CheckpointRecoveryExclusion, error) {
				collabClose(t, h)
				return CheckpointRecoveryExclusion{Context: context.Background(), Release: func() {}}, nil
			})
			_, err = next.Resume(context.Background(), request)
			journalError(t, err, nil)
			retained := 0
			for _, f := range next.owner.core.Snapshot().WorkOwnership.Fences {
				if f.Disposition == "settled" {
					retained++
					journalFailIf(t, f.Recovery.ObservationRevision != 1, "lost disposition revision")
				}
			}
			journalFailIf(t, retained != len(result.Transaction.Dispositions) || nextCalls.Load() != 3, "disposition restore replayed or lost evidence")
			capturedCheckpoint(t, next.owner.core)
		})
	}
}
func TestCheckpointDispositionRejectsStaleAndIncomplete(t *testing.T) {
	t.Parallel()

	mutations := map[string]func(*WorkTransaction){
		"source":      func(tx *WorkTransaction) { tx.Dispositions[0].Target.CheckpointID = "wrong" },
		"digest":      func(tx *WorkTransaction) { tx.Dispositions[0].Target.ArtifactDigest = "wrong" },
		"incarnation": func(tx *WorkTransaction) { tx.Dispositions[0].Target.Incarnation = "wrong" },
		"work":        func(tx *WorkTransaction) { tx.Dispositions[0].Target.WorkRevision++ },
		"fence":       func(tx *WorkTransaction) { tx.Dispositions[0].Target.FenceRevision++ },
		"ownership":   func(tx *WorkTransaction) { tx.Dispositions[0].Target.OwnershipRevision++ },
		"assignment":  func(tx *WorkTransaction) { tx.Dispositions[0].Target.AssignmentID = "wrong" },
		"operation":   func(tx *WorkTransaction) { tx.Dispositions[0].Target.Operations[0].Version++ },
		"missing":     func(tx *WorkTransaction) { tx.Dispositions[0].Target.Operations = nil },
		"mixed": func(tx *WorkTransaction) {
			bad := tx.Dispositions[0]
			bad.Target.Epoch++
			tx.Dispositions = append(tx.Dispositions, bad)
		},
		"duplicate": func(tx *WorkTransaction) { tx.Dispositions = append(tx.Dispositions, tx.Dispositions[0]) },
		"live_effect": func(tx *WorkTransaction) {
			tx.Dependencies = []WorkDependency{{Dependent: "new", Prerequisite: "original"}}
		},
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			h, validators, _ := dispositionFixture(t, false, nil)
			tx := dispositionTransaction(t, h, "bad")
			before := h.Snapshot().WorkOwnership.Fences
			mutate(&tx)
			_, err := h.ApplyWorkTransaction(context.Background(), tx)
			journalError(t, err, ErrWorkOwnership)
			journalFailIf(t, validators.Load() != 0 || !reflect.DeepEqual(before, h.Snapshot().WorkOwnership.Fences), "stale/mixed input changed owners or invoked policy")
		})
	}
}
func TestCheckpointDispositionIndependentOutcomesAndRecheck(t *testing.T) {
	t.Parallel()

	for _, outcome := range []string{"keep_unresolved", "not_started", "settled", "failed", "abandon"} {
		t.Run(outcome, func(t *testing.T) {
			h, _, _ := dispositionFixture(t, false, nil)
			tx := dispositionTransaction(t, h, "one")
			tx.Dispositions = tx.Dispositions[:1]
			tx.Dispositions[0].Outcome = outcome
			_, err := h.ApplyWorkTransaction(context.Background(), tx)
			journalError(t, err, nil)
			changed, unchanged := 0, 0
			for _, f := range h.Snapshot().WorkOwnership.Fences {
				if f.Disposition == outcome {
					changed++
				} else {
					unchanged++
				}
			}
			journalFailIf(t, changed != 1 || unchanged == 0, "partial disposition erased independent blocker")
			capturedCheckpoint(t, h)
		})
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	h, _, _ := dispositionFixture(t, false, func(context.Context, WorkTransaction, WorkOwnershipSnapshot) error {
		close(entered)
		<-release
		return nil
	})
	t.Cleanup(finish)
	tx := dispositionTransaction(t, h, "raced")
	done := make(chan error, 1)
	go func() { _, err := h.ApplyWorkTransaction(context.Background(), tx); done <- err }()
	collabDone(t, entered)
	before := h.Snapshot().WorkOwnership.Fences
	journalError(t, h.InvalidateWorkOwnershipPolicy(), nil)
	finish()
	journalError(t, collabReceive(t, done), ErrWorkOwnership)
	journalFailIf(t, !reflect.DeepEqual(before, h.Snapshot().WorkOwnership.Fences), "stale callback applied disposition")
}
func TestCheckpointDispositionJournalFailureRetainsRetry(t *testing.T) {
	t.Parallel()

	h, validators, _ := dispositionFixture(t, false, nil)
	tx := dispositionTransaction(t, h, "full")
	before := h.Snapshot().WorkOwnership.Fences
	h.mu.Lock()
	h.journal.snapshot.Options.MaxReservations = uint64(len(h.journal.reservations))
	h.mu.Unlock()
	result, err := h.ApplyWorkTransaction(context.Background(), tx)
	journalFailIf(t, err == nil || result.Applied || !errors.Is(err, ErrCheckpointLimit) || !reflect.DeepEqual(before, h.Snapshot().WorkOwnership.Fences), "journal failure changed owners", err)
	retry, retryErr := h.ApplyWorkTransaction(context.Background(), tx)
	journalFailIf(t, retry.ID != result.ID || retryErr != err || validators.Load() != 1, "failed receipt repeated policy")
}

func TestCheckpointDispositionPreservesTerminalAndLiveOwners(t *testing.T) {
	t.Parallel()

	h, _, calls := dispositionFixture(t, false, nil, true)
	before := h.Snapshot().Work
	tx := dispositionTransaction(t, h, "terminal")
	_, err := h.ApplyWorkTransaction(context.Background(), tx)
	journalError(t, err, nil)
	journalFailIf(t, !reflect.DeepEqual(before, h.Snapshot().Work) || len(h.Snapshot().Recovery.BlockedWork) != 0 || calls.Load() != 3, "terminal disposition reopened work", "changed", !reflect.DeepEqual(before, h.Snapshot().Work), "blocked", h.Snapshot().Recovery.BlockedWork, "calls", calls.Load(), "before", before, "after", h.Snapshot().Work)
	capturedCheckpoint(t, h)
	f := newAssignedFixture(t, true, 2, rejectWorkPolicy, ownershipOptions)
	current := admitOwnershipWork(t, f, ownershipWork("live", "a"))
	old := collabReceive(t, f.sessions)
	coordinatorFinishOnCleanup(t, old)
	applyOwnership(t, f.h, "move", ownershipChange(current, "reassign", "b"))
	snap := f.h.Snapshot().WorkOwnership
	tx = WorkTransaction{ID: "spoof-historical", Revision: snap.Revision, Dispositions: []CheckpointDisposition{{Target: CheckpointRecoveryTarget{FenceID: snap.Fences[0].ID, WorkID: "live"}, Outcome: "settled"}}}
	_, err = f.h.ApplyWorkTransaction(context.Background(), tx)
	journalError(t, err, ErrWorkOwnership)
	journalFailIf(t, !reflect.DeepEqual(snap.Fences, f.h.Snapshot().WorkOwnership.Fences) || snap.Fences[0].PhysicalSettled, "host assertion erased active local worker")
}
func TestCheckpointDispositionBoundsBeforeValidation(t *testing.T) {
	t.Parallel()

	h, validators, _ := dispositionFixture(t, false, nil)
	tx := dispositionTransaction(t, h, "oversized")
	tx.Dispositions[0].Target.Operations = make([]CheckpointRecoveryReference, h.ownership.options.MaxEffects+1)
	_, err := h.ApplyWorkTransaction(context.Background(), tx)
	journalError(t, err, ErrWorkLimit)
	journalFailIf(t, validators.Load() != 0 || len(h.Snapshot().WorkOwnership.Transactions) != 0, "oversized evidence invoked validator or consumed history")
}

func TestCheckpointDispositionOriginNegotiatesBeforeFirstObservation(t *testing.T) {
	t.Parallel()

	h, _, _ := dispositionFixture(t, false, nil)
	cut := capturedCheckpoint(t, h)
	journalFailIf(t, !reflect.DeepEqual(cut.Header().RequiredFeatures, checkpointDispositionFeatures()), "new origin omitted reader boundary")
	codec, err := newCheckpointDocumentCodec(checkpointReadLimits{})
	journalError(t, err, nil)
	// Model the preceding reader's supported feature inventory. Decode must fail
	// during header negotiation, before interpreting the new recovery origin.
	codec.schema.features = checkpointRecoveryFeatures()
	_, err = codec.decode(bytes.NewReader(cut.Bytes()))
	journalError(t, err, ErrCheckpointUnsupported)
	d, err := checkpointDecodeDocument(cut.Payload(), checkpointReadLimits{})
	journalError(t, err, nil)
	d.Features = checkpointRecoveryFeatures()
	err = checkpointValidateDocument(d, checkpointReadLimits{})
	journalError(t, err, ErrCheckpointUnsupported)
}
