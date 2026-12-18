package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func checkpointAssignmentFixture(t *testing.T, prebound bool, backend ...Backend) *assignedFixture {
	input := make(chan AssignedWork, 2)
	opts := collaborationOptions{Journal: &CheckpointJournalOptions{}, CollaborationOptions: CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}, Participants: &ParticipantOptions{}}}
	ownershipOptions(&opts.CollaborationOptions)
	f := newPipelineAssignedFixture(t, prebound, 2, opts, nil, backend...)
	f.input = input
	return f
}

func TestCheckpointReplacementOutcomeOnly(t *testing.T) {
	t.Parallel()
	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			f := checkpointAssignmentFixture(t, prebound)
			candidate := replacementCandidate(t, f, "a", prebound)
			journalError(t, f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}), nil)
			admitOwnershipWork(t, f, ownershipWork("outcome-only", "a"))
			initial := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, initial)
			f.h.mu.Lock()
			w := f.h.byID["outcome-only"]
			before := w.assigned.row.Revision
			f.h.mu.Unlock()
			close(initial.finish)
			collabEventually(t, func() bool {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				return w.assigned.assignments[0].row.Outcome != nil && w.assigned.row.Revision > before
			})
			f.h.mu.Lock()
			live, projected := w.assigned.row.Revision, f.h.checkpointOwners.works[w].row.Work.OwnerRevision
			reports := len(w.assigned.row.Reports)
			f.h.mu.Unlock()
			t.Log("outcome owner revisions", live, projected, "reports", reports)
			if reports != 0 {
				t.Fatal("unexpected report refreshed the outcome owner")
			}
			req := replacementRequest(t, f.h, "outcome-only")
			r, err := f.h.RequestReplacement(context.Background(), req)
			journalError(t, err, nil)
			if live != projected || req.Assignments[0].Revision != live {
				t.Fatal("outcome revision was not projected", live, projected, req.Assignments)
			}
			replacementApprove(t, f.h, r)
			got := replacementAwait(t, f.h, req.ID, func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !got.Applied {
				t.Fatal(got)
			}
			committed, _ := checkpointCommittedReplacement(t, f.h)
			f.h.mu.Lock()
			actual := checkpointProjectRevision(f.h.coordinatorRevisionLocked())
			f.h.mu.Unlock()
			if committed.Commit.Before != checkpointProjectRevision(req.Revision) || committed.Commit.After != actual {
				t.Fatal("wrong source/result cut", committed.Commit, actual)
			}
			checkpointPipelineDocument(t, f.h)
		})
	}
}

func TestCheckpointAssignmentReturnProtected(t *testing.T) {
	t.Parallel()
	for _, bound := range []string{"entries", "bytes", "history", "validation", "reservations", "terminal"} {
		t.Run(bound, func(t *testing.T) {
			gate := &limitPublicationBarrierError{entered: make(chan struct{}), release: make(chan struct{})}
			var f *assignedFixture
			f = checkpointAssignmentFixture(t, true, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				s := collaborationToolSession{ctx, r, make(chan struct{})}
				f.sessions <- s
				<-s.finish
				return Response{Accounting: testAccounting()}, gate
			}))
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(gate.release) }) })
			admitOwnershipWork(t, f, ownershipWork("return", "a"))
			session := collabReceive(t, f.sessions)
			coordinatorFinishOnCleanup(t, session)
			var original checkpointWorkRecord
			var options checkpointJournalOptions
			var id string
			close(session.finish)
			collabDone(t, gate.entered) // Original outside-lock classifier follows native waited/done.
			func() {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				w := f.h.byID["return"]
				o := w.assigned.assignments[0].initial.checkpoint
				id = o.assignmentReturn
				if bound == "terminal" {
					f.h.assignedCancelLocked(w, context.Canceled)
				}
				original = *f.h.checkpointOwners.works[w].row.Work
				j := f.h.journal
				j.mu.Lock()
				defer j.mu.Unlock()
				options = j.snapshot.Options
				t.Cleanup(func() { j.mu.Lock(); j.snapshot.Options = options; j.mu.Unlock() })
				switch bound {
				case "entries":
					j.snapshot.Options.MaxEntries = j.snapshot.Used.Entries + j.snapshot.Reserved.Entries
				case "bytes":
					j.snapshot.Options.MaxBytes = j.snapshot.Used.Bytes + j.snapshot.Reserved.Bytes
				case "history":
					j.snapshot.Options.MaxHistory = j.snapshot.Used.History + j.snapshot.Reserved.History
				case "validation":
					j.snapshot.Options.MaxValidationBytes = j.snapshot.ValidationUsed + j.snapshot.ValidationReserved
				case "reservations":
					j.snapshot.Options.MaxReservations = uint64(len(j.reservations))
				}
			}()
			once.Do(func() { close(gate.release) })
			collabEventually(t, func() bool {
				f.h.mu.Lock()
				defer f.h.mu.Unlock()
				return f.h.byID["return"].assigned.assignments[0].row.Outcome != nil
			})
			f.h.mu.Lock()
			w := f.h.byID["return"]
			v := *f.h.checkpointOwners.works[w].row.Work
			live, failed := w.assigned.row.Revision, f.h.checkpointOwners.failed
			f.h.mu.Unlock()
			if failed || v.OwnerRevision != live {
				t.Fatal("protected return failed", failed, v.OwnerRevision, live)
			}
			if bound == "terminal" {
				v.Settled, v.Publication = original.Settled, original.Publication
				if !reflect.DeepEqual(v, original) {
					t.Fatal("late outcome rewrote terminal owner", original, v)
				}
			}
			f.h.journal.mu.Lock()
			r := f.h.journal.reservations[id]
			f.h.journal.snapshot.Options = options
			f.h.journal.mu.Unlock()
			if r.Normal.Entries != 0 || r.Terminal.Entries != 0 || r.TerminalValidation != 0 {
				t.Fatal("return allowance was not consumed", r)
			}
			native := nativeLast(t, f.h)
			if native.Physical.TaskID != session.request.TaskID || !native.Physical.Settled || native.Outcome == nil || native.Outcome.TaskID != session.request.TaskID || native.Physical.Accounting != "observed" {
				t.Fatal("original physical/accounting evidence lost", native)
			}
			checkpointPipelineDocument(t, f.h)
		})
	}
}

func TestCheckpointAssignmentReturnAdmissionRollback(t *testing.T) {
	t.Parallel()
	f := checkpointEffectFixture(t, nil, CheckpointJournalOptions{})
	admitOwnershipWork(t, f, ownershipWork("admission", "a"))
	session := collabReceive(t, f.sessions)
	coordinatorFinishOnCleanup(t, session)
	f.h.mu.Lock()
	defer f.h.mu.Unlock()
	j := f.h.journal
	j.mu.Lock()
	options := j.snapshot.Options
	j.snapshot.Options.MaxReservations = uint64(len(j.reservations)) + 1 // Native fits; its assignment return does not.
	j.mu.Unlock()
	defer func() { j.mu.Lock(); j.snapshot.Options = options; j.mu.Unlock() }()
	before, rows, _ := runtimeJournalState(t, f.h)
	r := &collaborationIntentRequest{intent: f.h.byID["admission"].assigned.assignments[0].initial.intent}
	err := f.h.checkpointNativeIntentLocked(r)
	after, current, _ := runtimeJournalState(t, f.h)
	if !errors.Is(err, ErrCheckpointLimit) || r.checkpoint != nil || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(rows, current) {
		t.Fatal("partial native/return admission", err, r.checkpoint)
	}
}
