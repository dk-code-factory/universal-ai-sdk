package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

// All three requests cross real controller acceptance before any may reserve
// money. Two participant instances share a name; the dedicated supervisor has
// its own name and shares their run. Capacity allows all three to execute.
func TestCollaborationSpendingConcurrentParticipantsAndSupervisor(t *testing.T) {
	t.Parallel()

	queued, running := make(chan Event, 3), make(chan Request, 2)
	grant := make(chan struct{})
	var release sync.Once
	unblock := func() { release.Do(func() { close(grant) }) }
	f := spendingSupervisorFixture(t, 3, SupervisorOptions{}, func(o *CollaborationOptions) {
		o.Limits = &CollaborationLimits{}
		o.Delivery = &WorkDeliveryOptions{MaxActive: 3}
	}, func(f *supervisorFixture, o *Options, _ *SupervisorOptions) {
		run, name := budgetLimit(2, 1), budgetLimit(1, 1)
		o.SpendingLimits = &SpendingLimits{Run: &run, Agents: map[string]SpendingLimit{"same": name, "supervisor": name}}
		o.OnEvent = func(e Event) {
			if e.Type == "task.queued" && (e.WorkID == "contender-b" || e.WorkID == "contender-c" || e.Participant == "coordinator") {
				queued <- e
				select {
				case <-grant:
				case <-time.After(5 * time.Second):
				}
			}
		}
		original := o.Backend
		o.Backend = backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
			if r.WorkID == "contender-b" || r.WorkID == "contender-c" {
				running <- r
				<-ctx.Done()
				return Response{Text: "incurred participant partial", Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(.25)}}, ctx.Err()
			}
			response, err := original.Run(ctx, r, emit)
			if r.Participant != "coordinator" {
				response.Accounting = &NativeAccounting{Provider: Codex, ReportedUSD: USD(0)}
			}
			return response, err
		})
	})
	// Fatal must release the publication barriers before fixture Close waits.
	t.Cleanup(unblock)
	source := f.start(t, "supervisor-root")
	peerPropose(t, source, "root", "b")
	finishPeerSession(source)
	first := collabReceive(t, queued)
	if first.Participant != "coordinator" || first.TaskID == "" {
		t.Fatal(first)
	}
	if seed := collabReceive(t, f.h.Outcomes()); seed.WorkID != "supervisor-root" || seed.Outcome.Err != nil {
		t.Fatal(seed)
	}
	for _, alias := range []string{"b", "c"} {
		f.work <- Work{ID: "contender-" + alias, Goal: "compete", Assignee: alias}
		if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
			t.Fatal(a)
		}
	}
	accepted := map[string]Event{first.TaskID: first}
	for i := 0; i < 2; i++ {
		e := collabReceive(t, queued)
		if e.TaskID == "" || accepted[e.TaskID].TaskID != "" {
			t.Fatal("acceptance lost unique identity", e)
		}
		accepted[e.TaskID] = e
	}
	// Reenter the privileged query while all real task.queued callbacks wait.
	for _, q := range []CollaborationEligibilityRequest{{Participant: "b"}, {Participant: "c"}, {Participant: "coordinator", Role: "supervisor"}} {
		e, err := f.h.SpendingEligibility(q)
		if err != nil || !e.Spending.Eligible || e.Spending.Run.ReservedUSD != 0 || e.Spending.NamedAgent.ReservedUSD != 0 || e.Spending.RunID != f.team.RunID() {
			t.Fatal("query changed acceptance or reserved money", e, err)
		}
	}
	replacementMoneyCheckpoint(t, f.team)
	unblock()
	participant := collabReceive(t, running)
	supervisor := collabReceive(t, f.calls)
	denied := collabReceive(t, f.h.Outcomes())
	if !errors.Is(denied.Outcome.Err, ErrBudgetExhausted) || denied.Outcome.Result.TaskID == "" || accepted[denied.Outcome.Result.TaskID].TaskID == "" || denied.Outcome.Result.Cost.Status != "budget_denied" {
		t.Fatal("accepted financial competitor did not settle as denial", denied)
	}
	closeEnough(t, denied.Outcome.Result.Cost.ReportedUSD, 0)
	for _, q := range []CollaborationEligibilityRequest{{Participant: "b"}, {Participant: "c"}, {Participant: "coordinator", Role: "supervisor"}} {
		e, err := f.h.SpendingEligibility(q)
		if err != nil || e.Spending.Eligible || e.Spending.Run.ReservedUSD != 2 || e.Spending.NamedAgent.ReservedUSD != 1 || e.Spending.Run.KnownSpentUSD != 0 || e.Spending.Run.UnknownTasks != 0 {
			t.Fatal("joint run/name reservation lost or duplicated", e, err)
		}
	}
	if f.team.Status().Running != 2 {
		t.Fatal("fixture did not run both financial sources concurrently", f.team.Status())
	}
	f.control <- CollaborationControl{CancelWorkID: participant.WorkID}
	partial := collabReceive(t, f.h.Outcomes())
	if partial.WorkID != participant.WorkID || !errors.Is(partial.Outcome.Err, context.Canceled) || partial.Outcome.Result.Text != "incurred participant partial" {
		t.Fatal(partial)
	}
	closeEnough(t, partial.Outcome.Result.Cost.ReportedUSD, .25)
	data, _ := json.Marshal(supervisorReplyFor(supervisor, "reject"))
	supervisor.reply <- supervisorTestReply{response: Response{Structured: data, Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(1)}}}
	result := collabReceive(t, f.h.SupervisorResults())
	if result.Err != nil || len(result.Turns) != 1 || accepted[result.Turns[0].Outcome.Result.TaskID].TaskID == "" {
		t.Fatal(result)
	}
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool {
		return s.Limits.Accepted == 4 && s.Limits.InFlight == 0 && s.Limits.Reserved == 0
	})
	rows := f.team.Ledger().Entries()
	seen := map[string]bool{}
	for _, row := range rows {
		if seen[row.TaskID] || row.RunID != f.team.RunID() || row.CollaborationID != f.h.ID() {
			t.Fatal("wrong domain or duplicate settlement", row)
		}
		seen[row.TaskID] = true
		if event, ok := accepted[row.TaskID]; ok && (row.AgentID != event.AgentID || row.Agent != event.Agent || row.Participant != event.Participant || row.WorkID != event.WorkID) {
			t.Fatal("accepted source was relabeled during settlement", row, event)
		}
	}
	for id := range accepted {
		if !seen[id] {
			t.Fatal("accepted financial task lost its row", id)
		}
	}
	if len(rows) != 4 || f.team.Ledger().SummaryFor(SpendingFilter{RunID: f.team.RunID()}).KnownReportedUSD != 1.25 {
		t.Fatal(rows)
	}
	e, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "b"})
	if err != nil || e.Spending.Run.KnownSpentUSD != 1.25 || e.Spending.Run.ReservedUSD != 0 || e.Spending.NamedAgent.KnownSpentUSD != .25 || e.Spending.NamedAgent.ReservedUSD != 0 {
		t.Fatal(e, err)
	}
}

func TestCollaborationSpendingSupervisorValuationsAndUnknowns(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name      string
		valuation SpendingValuation
		policy    UnknownCostPolicy
		prices    PriceBook
		account   *NativeAccounting
		known     float64
		unknown   bool
	}{
		{"subscription-priced", EstimatedValuation, DenyUnknownCost, PriceBook{Codex: {"test": {Input: .25, Output: 1}}}, &NativeAccounting{Provider: Codex, Model: "test", Usage: json.RawMessage(`{"input_tokens":1000000,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":0}`)}, .25, false},
		{"subscription-partial", EstimatedValuation, ReserveUnknownCost, PriceBook{Codex: {"test": {Input: .25, Output: 1}}}, partialLimitAccounting(), .25, true},
		{"unavailable-price", EstimatedValuation, DenyUnknownCost, nil, &NativeAccounting{Provider: Codex, ReportedUSD: USD(.5)}, 0, true},
		{"reported-without-prices", ReportedValuation, DenyUnknownCost, nil, &NativeAccounting{Provider: Codex, ReportedUSD: USD(.5)}, .5, false},
		{"reported-missing", ReportedValuation, DenyUnknownCost, testPrices(), testAccounting(), 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			f := spendingSupervisorFixture(t, 2, SupervisorOptions{}, func(o *CollaborationOptions) { o.Limits = &CollaborationLimits{} }, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
				o.Prices = test.prices
				cfg := o.Agents["supervisor"]
				cfg.Billing = Subscription
				o.Agents["supervisor"] = cfg
				o.SpendingLimits = &SpendingLimits{Agents: map[string]SpendingLimit{"supervisor": {LimitUSD: 1, ReservationUSD: 1, Valuation: test.valuation, UnknownCost: test.policy}}}
			})
			source := f.start(t, "valuations")
			peerPropose(t, source, "first", "b")
			call := collabReceive(t, f.calls)
			replacementMoneyCheckpoint(t, f.team)
			data, _ := json.Marshal(supervisorReplyFor(call, "reject"))
			call.reply <- supervisorTestReply{response: Response{Structured: data, Accounting: test.account}}
			out := collabReceive(t, f.h.SupervisorResults())
			if out.Err != nil || len(out.Turns) != 1 {
				t.Fatal(out)
			}
			e, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"})
			if err != nil || e.Spending.Run != nil || e.Spending.Agent != "supervisor" || e.Spending.RunID != f.team.RunID() || e.AgentID != f.supervisor.Status().AgentID {
				t.Fatal(e, err)
			}
			a := e.Spending.NamedAgent
			if a == nil || (a.SpentUSD == nil) != test.unknown || a.KnownSpentUSD != test.known || a.ReservedUSD != 0 || a.UnknownTasks != boolInt(test.unknown) {
				t.Fatal("valuation switched or unknown became zero", a)
			}
			if test.policy == ReserveUnknownCost && (a.RetainedUSD != 1-test.known || a.AvailableUSD != 0) {
				t.Fatal("known lower bound counted twice", a)
			}
			if test.unknown && test.policy == DenyUnknownCost && e.Spending.Reason != ErrBudgetUnknownCost {
				t.Fatal(e)
			}
			rows := f.team.Ledger().Entries()
			if len(rows) != 1 || rows[0].TaskID != out.Turns[0].Outcome.Result.TaskID || rows[0].Billing != Subscription || rows[0].ChargedUSD != nil {
				t.Fatal("configured valuation became subscription invoice", rows)
			}
			before := rows[0]
			a.KnownSpentUSD, a.RetainedUSD = 900, 900
			again, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"})
			if err != nil || again.Spending.NamedAgent.KnownSpentUSD != test.known || !reflect.DeepEqual(before, f.team.Ledger().Entries()[0]) {
				t.Fatal("query aliases money or ledger", again, err)
			}
			// This is a new real supervisor request. It cannot fit another forecast;
			// its preacceptance attempt has no accepted TaskID or ledger row.
			peerPropose(t, source, "second", "b")
			next := collabReceive(t, f.h.SupervisorResults())
			if next.Err == nil || len(next.Turns) != 1 || next.Turns[0].Outcome.Result.TaskID != "" || len(f.team.Ledger().Entries()) != 1 {
				t.Fatal("rejected supervisor request invented accounting", next, f.team.Ledger().Entries())
			}
			finishPeerSession(source)
			limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Limits.InFlight == 0 && s.Limits.Accepted == 2 })
		})
	}
}

func TestCollaborationSpendingSupervisorLedgerRecoveryAndFailure(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "spending.jsonl")
	ledger, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	// A legacy row has intentionally absent identity and unknown valuations.
	if err := ledger.Record(Spending{TaskID: "legacy-unknown", Agent: "same"}); err != nil {
		t.Fatal(err)
	}
	newFixture := func(ledger *Ledger, allowance float64) *supervisorFixture {
		return spendingSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) { o.Limits = &CollaborationLimits{} }, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
			o.Ledger = ledger
			o.Prices = PriceBook{Codex: {"test": {Input: .25, Output: 1}}}
			limit := budgetLimit(allowance, 1)
			o.SpendingLimits = &SpendingLimits{Run: &limit}
			original := o.Backend
			o.Backend = backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
				response, err := original.Run(ctx, r, emit)
				if r.Participant != "coordinator" {
					response.Accounting = &NativeAccounting{Provider: Codex, ReportedUSD: USD(0)}
				}
				return response, err
			})
		})
	}
	closeTeam := func(f *supervisorFixture) {
		t.Helper()
		finished := make(chan error, 1)
		go func() { finished <- f.team.Close() }()
		if err := collabReceive(t, finished); err != nil {
			t.Fatal(err)
		}
	}
	first := newFixture(ledger, 2)
	source := first.start(t, "durable-repair")
	peerPropose(t, source, "root", "b")
	finishPeerSession(source)
	call := collabReceive(t, first.calls)
	replacementMoneyCheckpoint(t, first.team)
	call.reply <- supervisorTestReply{response: Response{Structured: []byte(`{}`), Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(.25)}}}
	repair := collabReceive(t, first.calls)
	data, _ := json.Marshal(supervisorReplyFor(repair, "reject"))
	repair.reply <- supervisorTestReply{response: Response{Structured: data, Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(.5)}}}
	out := collabReceive(t, first.h.SupervisorResults())
	if out.Err != nil || len(out.Turns) != 2 || out.Turns[0].Outcome.Result.TaskID == out.Turns[1].Outcome.Result.TaskID {
		t.Fatal(out)
	}
	limitAwait(t, first.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 3 && s.Limits.InFlight == 0 })
	expected := ledger.Entries()
	for _, turn := range out.Turns {
		matches := 0
		for _, row := range expected {
			if row.TaskID == turn.Outcome.Result.TaskID {
				matches++
				if row.RunID != first.team.RunID() || row.AgentID != first.supervisor.Status().AgentID || row.WorkID != "durable-repair" || row.Participant != "coordinator" || row.CollaborationID != first.h.ID() || !reflect.DeepEqual(row, turn.Outcome.Result.Cost) {
					t.Fatal("repair lost original authoritative attribution", row)
				}
			}
		}
		if matches != 1 {
			t.Fatal("real repair does not have exactly one row", turn, expected)
		}
	}
	first.cancel()
	collabClose(t, first.h)
	closeTeam(first)
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if !reflect.DeepEqual(expected, reopened.Entries()) || len(expected) != 4 || expected[0].RunID != "" || expected[0].AgentID != "" {
		t.Fatal("durable replay changed identities/values", expected, reopened.Entries())
	}
	filter := SpendingFilter{RunID: first.team.RunID(), Correlation: Correlation{CollaborationID: first.h.ID(), WorkID: "durable-repair", Participant: "coordinator"}}
	if s := reopened.SummaryFor(filter); s.Tasks != 2 || s.ReportedUSD == nil || *s.ReportedUSD != .75 || s.UnknownReportedTasks != 0 {
		t.Fatal("reloaded supervisor/work filter mixed history", s)
	}
	// Both the source forecast and the concurrently submitted supervisor forecast
	// fit before the source physically returns; no preflight ordering is assumed.
	second := newFixture(reopened, 2)
	e, err := second.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"})
	if err != nil || e.Spending.RunID == first.team.RunID() || !e.Spending.Eligible || e.Spending.Run.KnownSpentUSD != 0 || e.Spending.Run.UnknownTasks != 0 || e.Spending.Run.ReservedUSD != 0 {
		t.Fatal("history replayed into new live allowance", e, err)
	}
	source = second.start(t, "failed-persistence")
	peerPropose(t, source, "root", "b")
	finishPeerSession(source)
	call = collabReceive(t, second.calls)
	// Native capacity is released before Ledger.Record. Keep the supervisor call
	// held, but wait for the source's actual task/accounting result before closing
	// their shared file; successful completion includes the source append and Sync.
	sourceOutcome := collabReceive(t, second.h.Outcomes())
	if sourceOutcome.WorkID != "failed-persistence" || sourceOutcome.Outcome.Err != nil || sourceOutcome.Outcome.Result.TaskID != source.request.TaskID || sourceOutcome.Outcome.Result.Cost.Status != "completed" {
		t.Fatal("source accounting did not complete before failure injection", sourceOutcome)
	}
	// The real file fails during the controller's actual Record, after native
	// invocation. No fake current task or monetary entry is inserted by the test.
	replacementMoneyCheckpoint(t, second.team)
	if err := reopened.file.Close(); err != nil {
		t.Fatal(err)
	}
	partial := partialLimitAccounting()
	partial.ReportedUSD = USD(2)
	call.reply <- supervisorTestReply{response: Response{Text: "genuine failed partial", Accounting: partial}, err: errors.New("native failure")}
	failed := collabReceive(t, second.h.SupervisorResults())
	if failed.Err == nil || len(failed.Turns) != 1 || !errors.Is(failed.Turns[0].Outcome.Err, os.ErrClosed) || failed.Turns[0].Outcome.Result.Text != "genuine failed partial" || failed.Turns[0].Outcome.Result.Cost.EstimatedUSD != nil || failed.Turns[0].Outcome.Result.Cost.KnownEstimatedUSD != .25 {
		t.Fatal("failed persistence discarded actual partial", failed)
	}
	limitAwait(t, second.h, func(s CollaborationSnapshot) bool { return s.Limits.Accepted == 2 && s.Limits.InFlight == 0 })
	e, err = second.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"})
	if err != nil || e.Spending.Eligible || e.Spending.Reason != ErrBudgetExhausted || e.Spending.Run.KnownSpentUSD != 2 || e.Spending.Run.ReservedUSD != 0 {
		t.Fatal("persistence failure restored spent money", e, err)
	}
	second.work <- Work{ID: "after-failure", Goal: "denied", Assignee: "a"}
	if a := collabReceive(t, second.h.Admissions()); a.Admitted || !errors.Is(a.Err, ErrBudgetExhausted) {
		t.Fatal("exhaustion failed at actual collaboration admission", a)
	}
	memory := reopened.SummaryFor(SpendingFilter{RunID: second.team.RunID()})
	if memory.Tasks != 2 || memory.KnownReportedUSD != 2 || len(reopened.Entries()) != 6 {
		t.Fatal("actual accepted memory evidence lost or duplicated", memory)
	}
	// Repeated observers retain the physical result and cannot append a second row.
	if got := second.supervisor.Results(); len(got) != 1 || got[0].Result.TaskID != failed.Turns[0].Outcome.Result.TaskID || len(reopened.Entries()) != 6 {
		t.Fatal(got)
	}
	second.cancel()
	collabClose(t, second.h)
	closeTeam(second)
	_ = reopened.Close() // The injected already-closed descriptor reports failure.
	disk, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	// The successful participant append is durable; the failed supervisor append
	// exists only in memory. Reading history never claims lost disk data recovered.
	if len(disk.Entries()) != 5 || !reflect.DeepEqual(expected, disk.Entries()[:4]) || !reflect.DeepEqual(sourceOutcome.Outcome.Result.Cost, disk.Entries()[4]) {
		t.Fatal("failed append corrupted previously durable history", disk.Entries())
	}
	if s := disk.SummaryFor(SpendingFilter{RunID: second.team.RunID()}); s.Tasks != 1 || s.KnownReportedUSD != 0 {
		t.Fatal("in-memory failure falsely claimed durable", s)
	}
	if !reflect.DeepEqual(reopened.SummaryFor(filter), disk.SummaryFor(filter)) {
		t.Fatal("new failure rewrote old supervisor history")
	}
}

func TestCollaborationSpendingSupervisorCancelledAfterReservation(t *testing.T) {
	t.Parallel()
	if err := spendingSupervisorCancelledAfterReservation(t, func(f *supervisorFixture) error { return replacementMoneyCheckpointResult(t, f.team) }); err != nil {
		t.Fatal(err)
	}
}

func spendingSupervisorCancelledAfterReservation(t *testing.T, checkpoint func(*supervisorFixture) error) error {
	t.Helper()
	checkpointReleased := make(chan struct{})
	var releaseOnce sync.Once
	releaseCheckpoint := func() { releaseOnce.Do(func() { close(checkpointReleased) }) }
	type observed struct {
		event       Event
		query       CollaborationEligibility
		err         error
		taskContext context.Context
	}
	started := make(chan observed, 1)
	closed := make(chan error, 1)
	var f *supervisorFixture
	f = spendingSupervisorFixture(t, 1, SupervisorOptions{}, func(o *CollaborationOptions) {
		o.Limits = &CollaborationLimits{}
	}, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
		limit := budgetLimit(1, 1)
		o.SpendingLimits = &SpendingLimits{Agents: map[string]SpendingLimit{"supervisor": limit}}
		o.OnEvent = func(e Event) {
			if e.Participant == "coordinator" && e.Type == "task.started" {
				query, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor", WorkID: e.WorkID})
				c := f.supervisor.c
				c.mu.Lock()
				taskContext := c.running.ctx
				c.mu.Unlock()
				started <- observed{event: e, query: query, err: err, taskContext: taskContext}
				// Keep the exact accepted/reserved pre-native boundary while
				// the owning test goroutine runs the checkpoint. Never FailNow
				// on this controller goroutine: it must publish task completion.
				select {
				case <-checkpointReleased:
				case <-f.supervisor.c.ctx.Done():
				case <-time.After(3 * time.Second):
					f.cancel()
				}
			}
		}
	})
	t.Cleanup(func() { f.cancel(); releaseCheckpoint() })
	source := f.start(t, "before-native")
	peerPropose(t, source, "root", "b")
	finishPeerSession(source)
	before := collabReceive(t, started)
	if before.err != nil || before.query.AgentID != f.supervisor.Status().AgentID || before.query.Spending.NamedAgent.ReservedUSD != 1 || before.query.Spending.NamedAgent.KnownSpentUSD != 0 || before.query.NativeAttempts == nil || before.query.NativeAttempts.Accepted != 2 {
		t.Fatal("started callback lacked accepted identity/reservation", before)
	}
	// Error propagation does not abandon the physical producer. Complete the
	// real cancellation, callback release, outcome and ledger before returning it.
	checkpointErr := checkpoint(f)
	go func() { closed <- f.supervisor.Close() }()
	select {
	case <-before.taskContext.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("supervisor Close did not cancel accepted task")
	}
	releaseCheckpoint()
	out := collabReceive(t, f.h.SupervisorResults())
	if len(out.Turns) != 1 || !errors.Is(out.Turns[0].Outcome.Err, context.Canceled) || out.Turns[0].Outcome.Result.TaskID != before.event.TaskID {
		t.Fatal(out)
	}
	closeEnough(t, out.Turns[0].Outcome.Result.Cost.ReportedUSD, 0)
	closeEnough(t, out.Turns[0].Outcome.Result.Cost.EstimatedUSD, 0)
	if err := collabReceive(t, closed); err != nil {
		t.Fatal(err)
	}
	collabClose(t, f.h)
	select {
	case call := <-f.calls:
		t.Fatal("cancelled granted task invoked native supervisor", call.native)
	default:
	}
	state := f.h.Snapshot().Limits
	if state.Accepted != 2 || state.Reserved != 0 || state.InFlight != 0 {
		t.Fatal("accepted cancellation refunded a lifetime attempt", state)
	}
	e, err := f.team.SpendingEligibility("supervisor")
	if err != nil || !e.Eligible || e.NamedAgent.ReservedUSD != 0 || e.NamedAgent.UnknownTasks != 0 || e.NamedAgent.KnownSpentUSD != 0 || e.NamedAgent.AvailableUSD != 1 {
		t.Fatal("no-call cancellation invented incurred spending", e, err)
	}
	rows := f.team.Ledger().Entries()
	matches := 0
	for _, row := range rows {
		if row.TaskID == before.event.TaskID && row.Participant == "coordinator" {
			matches++
		}
	}
	if len(rows) != 2 || matches != 1 {
		t.Fatal(rows)
	}
	if _, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"}); !errors.Is(err, ErrClosed) {
		t.Fatal("closed query did not terminate", err)
	}
	return checkpointErr
}

func TestCollaborationSpendingUnlimitedQueryLifecycle(t *testing.T) {
	t.Parallel()

	type observed struct {
		event Event
		query CollaborationEligibility
		err   error
	}
	callbacks := make(chan observed, 4)
	var f *executionLimitFixture
	f = spendingExecutionFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		return Response{Text: "unpriced answer"}, nil
	}), func(o *CollaborationOptions, team *Options) {
		o.Limits = nil
		team.OnEvent = func(e Event) {
			if e.Type == "task.queued" || e.Type == "task.started" || e.Type == "task.completed" {
				query, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker", WorkID: e.WorkID})
				callbacks <- observed{e, query, err}
			}
		}
	}, false)
	if a := f.admit(t, "unlimited"); !a.Admitted {
		t.Fatal(a)
	}
	out := collabReceive(t, f.h.Outcomes())
	if out.Outcome.Err != nil || out.Outcome.Result.Cost.EstimatedUSD != nil || out.Outcome.Result.Cost.ReportedUSD != nil {
		t.Fatal(out)
	}
	replacementMoneyCheckpoint(t, f.team)
	for i := 0; i < 3; i++ {
		seen := collabReceive(t, callbacks)
		if seen.err != nil || seen.event.TaskID != out.Outcome.Result.TaskID || seen.query.AgentID != seen.event.AgentID || seen.query.WorkID != "unlimited" || seen.query.Spending.RunID != f.team.RunID() || !seen.query.Spending.Eligible || seen.query.Spending.Run != nil || seen.query.Spending.NamedAgent != nil || seen.query.NativeAttempts != nil {
			t.Fatal("unlimited reentrant query changed identity or imposed policy", seen)
		}
	}
	if rows := f.team.Ledger().Entries(); len(rows) != 1 || rows[0].EstimatedUSD != nil || rows[0].ReportedUSD != nil {
		t.Fatal("query invented known-zero accounting", rows)
	}
	if _, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker", WorkID: "absent"}); !errors.Is(err, ErrWorkStatusStale) {
		t.Fatal(err)
	}
	if _, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "coordinator", Role: "supervisor"}); !errors.Is(err, ErrWorkStatusStale) {
		t.Fatal(err)
	}
	limitAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.Delivery.Work[0].Settled })
	if err := f.h.Detach("worker"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"}); !errors.Is(err, ErrWorkStatusStale) {
		t.Fatal(err)
	}
	collabClose(t, f.h)
	if _, err := f.h.SpendingEligibility(CollaborationEligibilityRequest{Participant: "worker"}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	// Close releases borrowed membership. The original owner remains usable and
	// ordinary unknown accounting is still accepted without a default limit.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	handle, err := f.agent.Message(ctx, "after collaboration close")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if len(f.team.Ledger().Entries()) != 2 {
		t.Fatal("query/lifecycle changed accepted accounting")
	}
}
