package collab_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

func conformanceBoundaryOwnership(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"denied", "grant_changed", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			var f *conformanceFixture
			var gate *collabfixture.Barrier
			refusal := errors.New("host W3 refusal")
			f, turns := conformanceBoundaryStart(t, factory, "validate", func(s *conformanceSettings, _ *agents.Options) {
				s.Common.WorkOwnership = &agents.WorkOwnershipOptions{Validate: func(_ context.Context, tx agents.WorkTransaction, snapshot agents.WorkOwnershipSnapshot) error {
					_ = f.pattern.Snapshot()
					for _, a := range f.owners {
						_ = a.Status()
						_ = a.Results()
					}
					if len(tx.Ownership) != 1 || snapshot.Revision != tx.Revision {
						return errors.New("invalid copied transaction")
					}
					if e := gate.Arrive(f.ctx); e != nil {
						return e
					}
					if mode == "denied" {
						return refusal
					}
					return nil
				}}
			})
			gate = conformanceBarrier(f)
			w := conformanceState(t, f, "validate")
			a := w.Assignments[0]
			tx := agents.WorkTransaction{ID: "delayed", Revision: f.pattern.Snapshot().WorkOwnership.Revision, Ownership: []agents.WorkOwnershipChange{{WorkID: w.WorkID, AssignmentID: a.AssignmentID, Revision: w.Revision, Epoch: a.Epoch, Kind: "reassign", Participant: a.Participant, Content: "new exact assignment"}}}
			type result struct {
				value agents.WorkTransactionResult
				err   error
			}
			done := make(chan result, 1)
			go func() { r, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, tx); done <- result{r, e} }()
			if e := gate.Wait(f.ctx); e != nil {
				t.Fatal(e)
			}
			if mode == "grant_changed" {
				if e := f.pattern.Core().SetToolGrants("b", "work"); e != nil {
					t.Fatal(e)
				}
			}
			if mode == "cancelled" {
				f.input.Control <- agents.CollaborationControl{CancelWorkID: w.WorkID}
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					return conformanceFind(s, w.WorkID).Status == agents.WorkCancelled
				})
			}
			gate.Release()
			out := conformanceReceive(t, f.ctx, done)
			if out.err == nil || out.value.Applied || len(f.pattern.Snapshot().WorkOwnership.Fences) != 0 {
				t.Fatal("stale validator committed ownership", out)
			}
			if mode == "denied" && !errors.Is(out.err, refusal) {
				t.Fatal(out)
			}
			current := conformanceState(t, f, w.WorkID)
			if current.Assignments[0].Epoch != a.Epoch || current.Assignments[0].AgentID != a.AgentID {
				t.Fatal("failed whole transaction changed owner", current)
			}
			retry, e := f.pattern.Core().ApplyWorkTransaction(f.ctx, tx)
			if !reflect.DeepEqual(out.value, retry) || !errors.Is(e, out.err) {
				t.Fatal("stale retry changed receipt", out, retry, e)
			}
			changed := tx
			changed.Ownership = append([]agents.WorkOwnershipChange(nil), tx.Ownership...)
			changed.Ownership[0].Content = "changed"
			_, e = f.pattern.Core().ApplyWorkTransaction(f.ctx, changed)
			conformanceError(t, e, agents.ErrWorkOwnership)
			if mode == "cancelled" {
				conformanceTerminal(t, f, w.WorkID, agents.WorkCancelled)
				f.input.Seal()
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceLedger(t, f, conformanceInitialCount(factory))
			} else {
				conformanceBoundaryComplete(t, f, w.WorkID, turns, conformanceInitialCount(factory))
			}
		})
	}
}
