package collab_test

import (
	"context"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

func conformanceBoundaryLiveness(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"ping_cap", "handler_timeout", "handler_cancel", "receipt_overflow", "escalation_overflow"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			var f *conformanceFixture
			var gate *collabfixture.Barrier
			entered := make(chan agents.WorkEscalation, 4)
			cancelled := make(chan struct{}, 4)
			f = conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				l := &agents.WorkLivenessOptions{Clock: s.Common.Limits.Clock, InactivityInterval: time.Second, ResponseTimeout: time.Second, HandlerTimeout: time.Second, MaxPings: 1, MaxEscalations: 1, MaxWorkers: 2}
				if mode == "receipt_overflow" {
					l.ReceiptCapacity = 1
				}
				if mode == "escalation_overflow" {
					l.EscalationCapacity = 1
				}
				if mode == "handler_timeout" || mode == "handler_cancel" || mode == "escalation_overflow" {
					l.Handler = func(ctx context.Context, row agents.WorkEscalation) error {
						_ = f.pattern.Snapshot()
						for _, a := range f.owners {
							_ = a.Status()
						}
						entered <- row
						select {
						case <-ctx.Done():
							cancelled <- struct{}{}
						case <-f.ctx.Done():
							return f.ctx.Err()
						}
						return gate.Arrive(f.ctx)
					}
				}
				s.Common.WorkLiveness = l
			})
			gate = conformanceBarrier(f)
			conformanceAdmit(t, f, conformanceBaseWork(factory, "live-boundary", "a"))
			initial := conformanceTurns(t, f, "live-boundary", conformanceAliases(factory, "a")...)
			for _, a := range conformanceAliases(factory, "a") {
				conformanceNative(t, f, initial[a])
			}
			conformanceNativeSettled(t, f, "live-boundary", conformanceAliases(factory, "a")...)
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				for _, r := range s.WorkLiveness {
					if !r.Armed {
						return false
					}
				}
				return len(s.WorkLiveness) == conformanceInitialCount(factory)
			})
			if e := f.clock.Advance(time.Second); e != nil {
				t.Fatal(e)
			}
			if mode == "receipt_overflow" {
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceError(t, f.pattern.Err(), agents.ErrCollaborationOverflow)
				conformanceBoundaryQueuedLedger(t, f, conformanceInitialCount(factory), 2*conformanceInitialCount(factory))
				return
			}
			pings := conformanceTurns(t, f, "live-boundary", conformanceAliases(factory, "a")...)
			if e := f.clock.Advance(time.Second); e != nil {
				t.Fatal(e)
			}
			if mode == "ping_cap" {
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					for _, r := range s.WorkLiveness {
						if r.EscalationsIssued != 1 || r.LogicalOutstanding {
							return false
						}
					}
					return true
				})
				for _, a := range conformanceAliases(factory, "a") {
					conformanceNative(t, f, pings[a])
				}
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					for _, r := range s.WorkLiveness {
						if r.PhysicalOutstanding {
							return false
						}
					}
					return true
				})
				// Wake the actual owner after the physical task returned; budgets are lifetime bounds.
				if e := f.clock.Advance(time.Second); e != nil {
					t.Fatal(e)
				}
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					for _, r := range s.WorkLiveness {
						if !r.Retired || r.PingsIssued != 1 || r.EscalationsIssued != 1 {
							return false
						}
					}
					return true
				})
				conformanceNoTurn(t, f)
			} else {
				if mode == "escalation_overflow" && factory.Pair != nil {
					gate.Release()
					conformanceWait(t, f.ctx, f.pattern.Done())
					conformanceError(t, f.pattern.Err(), agents.ErrCollaborationOverflow)
					conformanceLedger(t, f, 2*conformanceInitialCount(factory))
					return
				}
				for i := 0; i < conformanceInitialCount(factory); i++ {
					r := conformanceReceive(t, f.ctx, entered)
					if r.AgentID == "" || len(r.Pings) != 1 || r.Pings[0].TaskID != pings[r.Participant].call.TaskID {
						t.Fatal(r)
					}
				}
				if mode == "handler_cancel" {
					f.input.Control <- agents.CollaborationControl{CancelWorkID: "live-boundary"}
				} else {
					if e := f.clock.Advance(time.Second); e != nil {
						t.Fatal(e)
					}
				}
				for i := 0; i < conformanceInitialCount(factory); i++ {
					conformanceReceive(t, f.ctx, cancelled)
				}
				if e := gate.Wait(f.ctx); e != nil {
					t.Fatal(e)
				}
				if mode == "escalation_overflow" {
					gate.Release()
					conformanceWait(t, f.ctx, f.pattern.Done())
					conformanceError(t, f.pattern.Err(), agents.ErrCollaborationOverflow)
					conformanceLedger(t, f, 2*conformanceInitialCount(factory))
					return
				}
				if mode == "handler_timeout" {
					conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
						for _, r := range s.WorkLiveness {
							if len(r.Escalations) != 1 || r.Escalations[0].State != "timeout" {
								return false
							}
						}
						return true
					})
					if conformanceState(t, f, "live-boundary").Status != agents.WorkPending {
						t.Fatal("handler timeout acquired status authority")
					}
					f.input.Control <- agents.CollaborationControl{CancelWorkID: "live-boundary"}
				}
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					return conformanceFind(s, "live-boundary").Status == agents.WorkCancelled
				})
				if conformanceState(t, f, "live-boundary").Settled {
					t.Fatal("logical cancel erased actual held handler")
				}
				select {
				case <-f.pattern.Done():
					t.Fatal("Done before handler return")
				default:
				}
				gate.Release()
			}
			if mode == "ping_cap" {
				f.input.Control <- agents.CollaborationControl{CancelWorkID: "live-boundary"}
			}
			conformanceTerminal(t, f, "live-boundary", agents.WorkCancelled)
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, 2*conformanceInitialCount(factory))
			conformanceDrainClosed(t, "liveness receipts", f.pattern.Core().WorkPingReceipts())
			conformanceDrainClosed(t, "liveness escalations", f.pattern.Core().WorkEscalations())
		})
	}
	t.Run("legacy_children_unknown", func(t *testing.T) {
		t.Parallel()

		f, turns := conformanceBoundaryStart(t, factory, "children", nil)
		before := f.pattern.Snapshot().Limits.Accepted
		for i := 0; i < 2; i++ {
			for _, a := range f.owners {
				children, e := a.NativeChildren()
				if e != nil || children.Support != agents.SupportUnknown || children.Availability != agents.AvailabilityUnknown || children.Complete || len(children.Children) != 0 {
					t.Fatal(children, e)
				}
			}
		}
		if f.pattern.Snapshot().Limits.Accepted != before || len(f.backend.Calls()) != conformanceInitialCount(factory) {
			t.Fatal("observation submitted native work")
		}
		conformanceBoundaryComplete(t, f, "children", turns, conformanceInitialCount(factory))
	})
}
