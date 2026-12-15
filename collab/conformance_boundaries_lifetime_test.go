package collab_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

func conformanceBoundaryReport(t *testing.T, f *conformanceFixture, turn conformanceTurn, key, content string, revision uint64) (any, error) {
	t.Helper()
	w := conformanceState(t, f, turn.call.WorkID)
	var a agents.WorkAssignmentSnapshot
	for _, v := range w.Assignments {
		if v.Participant == turn.call.Participant {
			a = v
		}
	}
	return conformanceInvoke(t, f, turn, "work", map[string]any{"action": "progress", "assignmentId": a.AssignmentID, "epoch": a.Epoch, "revision": revision, "key": key, "content": content})
}
func conformanceBoundaryLifetime(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"report_retry", "report_limit", "worker_limit", "status_output", "intent_bytes", "total_attempts", "claim_records"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			var gate *collabfixture.Barrier
			var f *conformanceFixture
			f = conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				switch mode {
				case "report_retry":
					s.Common.AssignedWork.MaxTextBytes = 32
				case "report_limit":
					s.Common.AssignedWork.MaxReports = 1
				case "worker_limit":
					s.Common.AssignedWork.MaxPolicyWorkers = 1
					s.Common.AssignedWork.StatusPolicy = func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
						_ = f.pattern.Snapshot()
						e := gate.Arrive(f.ctx)
						return agents.WorkStatusDecision{Revision: w.Revision}, e
					}
				case "status_output":
					s.Common.AssignedWork.ResultCapacity = 1
				case "intent_bytes":
					s.Common.Delivery = &agents.WorkDeliveryOptions{MaxIntentBytes: 1}
				case "total_attempts":
					s.Common.Limits.MaxTotalNativeAttempts = conformanceInitialCount(factory)
				case "claim_records":
					s.Common.Limits.MaxClaimRecords = conformanceInitialCount(factory)
				}
			})
			gate = conformanceBarrier(f)
			conformanceAdmit(t, f, conformanceBaseWork(factory, "bounded", "a"))
			if mode == "intent_bytes" {
				if factory.Pipeline {
					out := conformanceTerminal(t, f, "bounded", agents.WorkCancelled)
					conformanceError(t, out.Work.Err, agents.ErrWorkLimit)
					f.input.Seal()
					conformanceWait(t, f.ctx, f.pattern.Done())
					conformanceLedger(t, f, 0)
					conformanceNoTurn(t, f)
					return
				}
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceError(t, f.pattern.Err(), agents.ErrWorkLimit)
				if len(f.backend.Calls()) != 0 {
					t.Fatal("oversize intent invoked native")
				}
				conformanceLedger(t, f, 0)
				return
			}
			turns := conformanceTurns(t, f, "bounded", conformanceAliases(factory, "a")...)
			if mode == "total_attempts" || mode == "claim_records" {
				if b, ok := turns["b"]; ok {
					conformanceNative(t, f, b)
					conformanceNativeSettled(t, f, "bounded", "b")
				}
				// A real peer proposal requests one additional physical task.
				_, e := conformancePropose(t, f, turns["a"], "next", "extra")
				if e != nil {
					t.Fatal(e)
				}
				r := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
				d := conformanceDecision(r, "extra", "accept")
				d.Revision = f.pattern.Snapshot().Coordinator.Revision
				f.decisions <- d
				conformanceDecisionResult(t, f, d.ID)
				conformanceNative(t, f, turns["a"])
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return conformanceFind(s, "bounded").Settled })
				out := conformanceTerminal(t, f, "bounded", agents.WorkCancelled)
				var limit *agents.CollaborationLimitError
				if !errors.As(out.Work.Err, &limit) || limit.CollaborationID != f.pattern.ID() || limit.WorkID != "bounded" {
					t.Fatal(out)
				}
				want := agents.CollaborationNativeAttempts
				if mode == "claim_records" {
					want = agents.CollaborationClaimRecords
				}
				if limit.Kind != want {
					t.Fatal(limit)
				}
				f.input.Seal()
				conformanceWait(t, f.ctx, f.pattern.Done())
				conformanceLedger(t, f, conformanceInitialCount(factory))
				return
			}
			revision := conformanceState(t, f, "bounded").Revision
			first, e := conformanceBoundaryReport(t, f, turns["a"], "one", "private individual evidence", revision)
			if e != nil {
				t.Fatal(e)
			}
			if mode == "worker_limit" {
				if e := gate.Wait(f.ctx); e != nil {
					t.Fatal(e)
				}
			} else {
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool { return len(conformanceFind(s, "bounded").Results) == 1 })
			}
			if mode == "report_retry" {
				retry, e := conformanceBoundaryReport(t, f, turns["a"], "one", "private individual evidence", revision)
				if e != nil || first.(agents.WorkStatusResult).ReportID != retry.(agents.WorkStatusResult).ReportID || retry.(agents.WorkStatusResult).State != "unchanged" {
					t.Fatal(first, retry, e)
				}
				_, e = conformanceBoundaryReport(t, f, turns["a"], "one", "changed", revision)
				conformanceError(t, e, agents.ErrWorkReportConflict)
				_, e = conformanceBoundaryReport(t, f, turns["a"], "stale", "old", revision+100)
				conformanceError(t, e, agents.ErrWorkStatusStale)
				_, e = conformanceBoundaryReport(t, f, turns["a"], "oversize", strings.Repeat("x", 33), conformanceState(t, f, "bounded").Revision)
				conformanceError(t, e, agents.ErrWorkStatusStale)
				assignment := conformanceState(t, f, "bounded").Assignments[0]
				_, e = conformanceInvoke(t, f, turns["a"], "work", map[string]any{"action": "progress", "assignmentId": assignment.AssignmentID, "epoch": assignment.Epoch + 1, "revision": revision, "key": "forged-epoch", "content": "no authority"})
				conformanceError(t, e, agents.ErrCollaborationTools)
				if len(conformanceOrdinaryReports(f, conformanceState(t, f, "bounded"))) != 1 {
					t.Fatal("invalid/retry grew reports")
				}
				if factory.Pipeline {
					conformanceBoundaryCancel(t, f, "bounded", conformanceInitialCount(factory))
				} else {
					conformanceBoundaryComplete(t, f, "bounded", turns, conformanceInitialCount(factory))
				}
				return
			}
			_, e = conformanceBoundaryReport(t, f, turns["a"], "two", "second", conformanceState(t, f, "bounded").Revision)
			if mode == "report_limit" || mode == "worker_limit" {
				conformanceError(t, e, agents.ErrCollaborationOverflow)
			} else if e != nil {
				t.Fatal(e)
			}
			if mode == "worker_limit" {
				conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
					return conformanceFind(s, "bounded").Status == agents.WorkCancelled
				})
				if conformanceState(t, f, "bounded").Settled {
					t.Fatal("held policy marked physically settled")
				}
				select {
				case <-f.pattern.Done():
					t.Fatal("Done before callback returned")
				default:
				}
				gate.Release()
			}
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceError(t, f.pattern.Err(), agents.ErrCollaborationOverflow)
			conformanceLedger(t, f, conformanceInitialCount(factory))
			if extra := conformanceDrainClosed(t, "boundary outcomes", f.pattern.Outcomes()); extra != 1 {
				t.Fatal("one outcome per admitted work", extra)
			}
		})
	}
}

func conformanceBoundaryTerminal(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"external_close", "exhaustion", "overflow"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			var f *conformanceFixture
			var gate *collabfixture.Barrier
			f, turns := conformanceBoundaryStart(t, factory, "terminal", func(s *conformanceSettings, _ *agents.Options) {
				if mode == "overflow" {
					s.Common.AssignedWork.MaxPolicyWorkers = 1
				}
				s.Common.AssignedWork.StatusPolicy = func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
					_ = f.pattern.Snapshot()
					e := gate.Arrive(f.ctx)
					return agents.WorkStatusDecision{Revision: w.Revision, Status: agents.WorkCompleted}, e
				}
			})
			gate = conformanceBarrier(f)
			if _, e := conformanceBoundaryReport(t, f, turns["a"], "held", "host evaluates", conformanceState(t, f, "terminal").Revision); e != nil {
				t.Fatal(e)
			}
			if e := gate.Wait(f.ctx); e != nil {
				t.Fatal(e)
			}
			switch mode {
			case "external_close":
				closed := make(chan error, 1)
				go func() { closed <- f.members["a"].Close() }()
				if e := conformanceReceive(t, f.ctx, closed); e != nil {
					t.Fatal(e)
				}
			case "exhaustion":
				if e := f.clock.Advance(conformanceState(t, f, "terminal").Deadline.Sub(f.clock.Now())); e != nil {
					t.Fatal(e)
				}
			case "overflow":
				_, e := conformanceBoundaryReport(t, f, turns["a"], "overflow", "second", conformanceState(t, f, "terminal").Revision)
				conformanceError(t, e, agents.ErrCollaborationOverflow)
			}
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				return conformanceFind(s, "terminal").Status == agents.WorkCancelled
			})
			if conformanceState(t, f, "terminal").Settled {
				t.Fatal("cancel erased held physical policy")
			}
			select {
			case <-f.pattern.Done():
				t.Fatal("Done before physical return")
			default:
			}
			gate.Release()
			f.input.Seal()
			conformanceTerminal(t, f, "terminal", agents.WorkCancelled)
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, conformanceInitialCount(factory))
			if n := conformanceDrainClosed(t, "terminal once", f.pattern.Outcomes()); n != 0 {
				t.Fatal(n)
			}
			if conformanceState(t, f, "terminal").Status != agents.WorkCancelled {
				t.Fatal("late success reopened work")
			}
		})
	}
}
