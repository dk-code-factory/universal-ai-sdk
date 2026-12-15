package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type replacementLiveMoneyFixture struct {
	ctx            context.Context
	cancel         context.CancelFunc
	h              *Collaboration
	team           *Orchestrator
	old, candidate *Agent
	input          chan Work
	control        chan CollaborationControl
}

func replacementLiveMoney(t *testing.T, options Options) *replacementLiveMoneyFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	f := &replacementLiveMoneyFixture{ctx: ctx, cancel: cancel, input: make(chan Work, 8), control: make(chan CollaborationControl, 8)}
	var err error
	f.h, err = NewCollaboration(ctx, CollaborationOptions{Work: f.input, Control: f.control, EventCapacity: 2048, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = f.h.Close()
		if f.team != nil {
			_ = f.team.Close()
		}
	})
	tools, err := f.h.Tools("a", RoomOperations()...)
	if err != nil {
		t.Fatal(err)
	}
	cfg := options.Agents["same"]
	if cfg.Provider == "" {
		cfg.Provider = Codex
	}
	cfg.Tools = append(cfg.Tools, tools...)
	options.Agents = map[string]AgentConfig{"same": cfg}
	f.team, err = New(options)
	if err != nil {
		t.Fatal(err)
	}
	f.old, err = f.team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	f.candidate, err = f.team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	if err = f.h.Attach("a", f.old); err != nil {
		t.Fatal(err)
	}
	if err = f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return f.candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	return f
}
func (f *replacementLiveMoneyFixture) admit(t *testing.T, id string) {
	t.Helper()
	f.input <- Work{ID: id, Assignee: "a", Goal: id}
	if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
}
func (f *replacementLiveMoneyFixture) replace(t *testing.T) {
	t.Helper()
	req := replacementRequest(t, f.h, "money-live")
	rec, err := f.h.RequestReplacement(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, rec)
	done := replacementAwait(t, f.h, "money-live", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied {
		t.Fatal(done)
	}
}
func (f *replacementLiveMoneyFixture) assertOriginal(t *testing.T, out WorkOutcome, request Request, amount float64) {
	t.Helper()
	if out.AgentID != f.old.c.id || out.Outcome.Result.TaskID != request.TaskID || out.Outcome.Result.AgentID != request.AgentID || out.Outcome.Result.WorkID != request.WorkID {
		t.Fatal("H1 relabeled accepted physical task", out, request)
	}
	rows := f.team.Ledger().Entries()
	count := 0
	for _, r := range rows {
		if r.TaskID == request.TaskID {
			count++
			if r.AgentID != f.old.c.id || r.RunID != f.team.RunID() || r.Agent != "same" || r.WorkID != request.WorkID {
				t.Fatal(r)
			}
			closeEnough(t, r.ReportedUSD, amount)
		}
	}
	if count != 1 {
		t.Fatal("accepted task ledger multiplicity", count, rows)
	}
}

func TestReplacementLiveMoneyBackendSchemaAndPersistenceFailures(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"backend", "schema", "persistence"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan Request, 1), make(chan struct{})
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			limit := budgetLimit(1, 1)
			options := Options{SpendingLimits: &SpendingLimits{Run: &limit, Agents: map[string]SpendingLimit{"same": limit}}, Agents: map[string]AgentConfig{"same": {Provider: Codex}}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				entered <- r
				select {
				case <-release:
				case <-ctx.Done():
				}
				response := budgetReported(1)
				response.Text = "genuine retained partial"
				if mode == "schema" {
					response.Structured = json.RawMessage(`{}`)
					return response, nil
				}
				return response, errors.New("backend incurred failure")
			})}
			if mode == "schema" {
				cfg := options.Agents["same"]
				cfg.OutputSchema = map[string]any{"type": "object", "required": []string{"ok"}}
				options.Agents["same"] = cfg
			}
			if mode == "persistence" {
				ledger, err := OpenLedger(filepath.Join(t.TempDir(), "live.jsonl"))
				if err != nil {
					t.Fatal(err)
				}
				options.Ledger = ledger
				t.Cleanup(func() { _ = ledger.Close() })
			}
			f := replacementLiveMoney(t, options)
			f.admit(t, "incurred")
			native := collabReceive(t, entered)
			if before := budgetRead(t, f.team, "same"); before.Run.ReservedUSD != 1 || before.NamedAgent.ReservedUSD != 1 {
				t.Fatal(before)
			}
			f.replace(t)
			if mode == "persistence" {
				if err := f.team.ledger.file.Close(); err != nil {
					t.Fatal(err)
				}
			}
			once.Do(func() { close(release) })
			out := collabReceive(t, f.h.Outcomes())
			if out.Outcome.Err == nil || out.Outcome.Result.Text != "genuine retained partial" {
				t.Fatal(out)
			}
			if mode == "persistence" && !errors.Is(out.Outcome.Err, os.ErrClosed) {
				t.Fatal(out)
			}
			f.assertOriginal(t, out, native, 1)
			after := budgetRead(t, f.team, "same")
			if after.Eligible || after.Run.KnownSpentUSD != 1 || after.Run.ReservedUSD != 0 || after.NamedAgent.KnownSpentUSD != 1 {
				t.Fatal(after)
			}
			f.admit(t, "must-not-reset")
			denied := collabReceive(t, f.h.Outcomes())
			if !errors.Is(denied.Outcome.Err, ErrBudgetExhausted) || denied.Outcome.Result.TaskID == "" || denied.Outcome.Result.Cost.Status != "budget_denied" {
				t.Fatal(denied)
			}
			if len(f.team.Ledger().Entries()) != 2 || len(f.candidate.Results()) != 1 || len(entered) != 0 {
				t.Fatal("replacement refunded incurred money or denied accepted task lost its row")
			}

		})
	}
}

func TestReplacementLiveMoneyCancellationBeforeAndAfterInvocation(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"before_invoke", "after_invoke"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan Request, 1), make(chan struct{})
			started := make(chan Event, 1)
			var once sync.Once
			var calls atomic.Int32
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			limit := budgetLimit(1, 1)
			f := replacementLiveMoney(t, Options{SpendingLimits: &SpendingLimits{Run: &limit}, OnEvent: func(e Event) {
				if mode == "before_invoke" && e.Type == "task.started" {
					started <- e
					<-release
				}
			}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				calls.Add(1)
				entered <- r
				<-ctx.Done()
				return budgetReported(.75), ctx.Err()
			})})
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			f.admit(t, "cancelled")
			var taskID string
			var native Request
			if mode == "before_invoke" {
				event := collabReceive(t, started)
				taskID = event.TaskID
			} else {
				native = collabReceive(t, entered)
				taskID = native.TaskID
			}
			f.replace(t)
			f.control <- CollaborationControl{CancelWorkID: "cancelled"}
			if mode == "before_invoke" {
				f.old.c.mu.Lock()
				oldContext := f.old.c.running.ctx
				f.old.c.mu.Unlock()
				select {
				case <-oldContext.Done():
				case <-f.ctx.Done():
					t.Fatal(f.ctx.Err())
				}
				once.Do(func() { close(release) })
			}
			out := collabReceive(t, f.h.Outcomes())
			if !errors.Is(out.Outcome.Err, context.Canceled) || out.Outcome.Result.TaskID != taskID || out.AgentID != f.old.c.id {
				t.Fatal(out)
			}
			amount := .75
			expected := int32(1)
			if mode == "before_invoke" {
				amount = 0
				expected = 0
				native = Request{TaskID: taskID, AgentID: f.old.c.id, Correlation: Correlation{WorkID: "cancelled"}}
			}
			f.assertOriginal(t, out, native, amount)
			eligibility := budgetRead(t, f.team, "same")
			if calls.Load() != expected || eligibility.Run.KnownSpentUSD != amount || eligibility.Run.ReservedUSD != 0 {
				t.Fatal(eligibility, calls.Load())
			}
		})
	}
}

func TestReplacementLiveMoneySettledPolicyBeforeSlowLedgerPublication(t *testing.T) {
	t.Parallel()

	entered, release := make(chan Request, 1), make(chan struct{})
	var once sync.Once
	limit := budgetLimit(1, 1)
	f := replacementLiveMoney(t, Options{Concurrency: 1, SpendingLimits: &SpendingLimits{Run: &limit}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		entered <- r
		select {
		case <-release:
		case <-ctx.Done():
		}
		return budgetReported(1), nil
	})})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	f.admit(t, "slow-ledger")
	native := collabReceive(t, entered)
	f.team.ledger.mu.Lock()
	var unlock sync.Once
	t.Cleanup(func() { unlock.Do(f.team.ledger.mu.Unlock) })
	once.Do(func() { close(release) })
	collabEventually(t, func() bool { return f.old.Status().Finalizing == 1 })
	before := budgetRead(t, f.team, "same")
	if before.Eligible || before.Run.KnownSpentUSD != 1 || before.Run.ReservedUSD != 0 || f.team.Status().Running != 0 {
		t.Fatal(before)
	}
	f.replace(t)
	if f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
		t.Fatal("ledger writer lost actual accepted owner")
	}
	after := budgetRead(t, f.team, "same")
	if after.Eligible || after.Run.KnownSpentUSD != 1 || after.Run.ReservedUSD != 0 {
		t.Fatal(after)
	}
	unlock.Do(f.team.ledger.mu.Unlock)
	out := collabReceive(t, f.h.Outcomes())
	f.assertOriginal(t, out, native, 1)
}

func TestReplacementLiveMoneyAcceptedQueueDenialAndPreacceptRejection(t *testing.T) {
	t.Parallel()

	queued := make(chan Event, 2)
	release := make(chan struct{})
	var once sync.Once
	var calls atomic.Int32
	limit := budgetLimit(1, .1)
	nativeEntered := make(chan struct{}, 1)
	f := replacementLiveMoney(t, Options{QueueCapacity: 1, SpendingLimits: &SpendingLimits{Run: &limit}, OnEvent: func(e Event) {
		if e.Type == "task.queued" {
			queued <- e
			if e.WorkID == "queued-accepted" {
				<-release
			}
		}
	}, Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		calls.Add(1)
		nativeEntered <- struct{}{}
		<-release
		return budgetReported(1), nil
	})})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	f.admit(t, "first-accepted")
	first := collabReceive(t, queued)
	collabReceive(t, nativeEntered)
	f.admit(t, "queued-accepted")
	second := collabReceive(t, queued)
	f.admit(t, "queue-rejected")
	rejected := collabReceive(t, f.h.Outcomes())
	if !errors.Is(rejected.Outcome.Err, ErrQueueFull) || rejected.Outcome.Result.TaskID != "" || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal(rejected)
	}

	// The rejected task's outcome is published before its delivery retirement.
	// Wait for that real owner transition before capturing the full H1 readset;
	// the two accepted old tasks remain held at their actual barriers.
	collabEventually(t, func() bool {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		w := f.h.byID["queue-rejected"]
		return w != nil && w.delivery.Settled && f.h.workSettledLocked(w)
	})

	f.replace(t)
	if handle, err := f.old.MessageContent(f.ctx, ContentBlock{Type: ContentImage}); handle != nil || !errors.Is(err, ErrInvalidContent) {
		t.Fatal("invalid content became accepted", handle, err)
	}
	if first.AgentID != f.old.c.id || second.AgentID != f.old.c.id || first.TaskID == second.TaskID || len(f.h.Snapshot().WorkOwnership.Fences) != 2 {
		t.Fatal(first, second, f.h.Snapshot().WorkOwnership)
	}
	once.Do(func() { close(release) })
	outcomes := map[string]WorkOutcome{}
	for i := 0; i < 2; i++ {
		out := collabReceive(t, f.h.Outcomes())
		outcomes[out.WorkID] = out
	}
	actual := outcomes["first-accepted"]
	denied := outcomes["queued-accepted"]
	f.assertOriginal(t, actual, Request{TaskID: first.TaskID, AgentID: first.AgentID, Correlation: Correlation{WorkID: first.WorkID}}, 1)
	// Lease cancellation and admission share the actual queued task owner. Either
	// can win after the held observer returns; both must prove no native work.
	cancelled := errors.Is(denied.Outcome.Err, context.Canceled) && denied.Outcome.Result.Cost.Status == "cancelled"
	budgetDenied := errors.Is(denied.Outcome.Err, ErrBudgetExhausted) && denied.Outcome.Result.Cost.Status == "budget_denied"
	if (!cancelled && !budgetDenied) || denied.Outcome.Result.TaskID != second.TaskID || !strings.Contains(strings.Join(denied.Outcome.Result.Cost.Notes, ","), "model_work_not_started") {
		t.Fatal(denied)
	}
	f.assertOriginal(t, denied, Request{TaskID: second.TaskID, AgentID: second.AgentID, Correlation: Correlation{WorkID: second.WorkID}}, 0)
	// A fresh caller-authorized turn on the detached old instance establishes
	// accepted financial denial independently of the queue/cancel race.
	handle, err := f.old.Message(f.ctx, "explicit post-transfer admission")
	if err != nil || handle == nil {
		t.Fatal(handle, err)
	}
	result, err := handle.Wait(f.ctx)
	if !errors.Is(err, ErrBudgetExhausted) || result.TaskID == "" || result.AgentID != f.old.c.id || result.Cost.Status != "budget_denied" {
		t.Fatal(result, err)
	}
	rows := f.team.Ledger().Entries()
	if calls.Load() != 1 || len(rows) != 3 || rows[2].TaskID != result.TaskID || rows[2].AgentID != f.old.c.id || rows[2].RunID != f.team.RunID() || rows[2].Status != "budget_denied" || budgetRead(t, f.team, "same").Run.ReservedUSD != 0 {
		t.Fatal("queue/replacement lost exact financial finalization", rows)
	}
	closeEnough(t, rows[2].ReportedUSD, 0)
}

func TestReplacementLiveMoneyCumulativeAndNoCallBaseline(t *testing.T) {
	t.Parallel()

	makeUsage := func(parent, child float64) *NativeAccounting {
		row := func(n float64) json.RawMessage {
			data, _ := json.Marshal(map[string]float64{"inputTokens": n * 1e6, "outputTokens": 0, "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0, "webSearchRequests": 0})
			return data
		}
		return &NativeAccounting{Provider: Claude, Cumulative: true, Models: map[string]json.RawMessage{"parent": row(parent), "child": row(child)}, ReportedUSD: USD(parent + child)}
	}
	entered, release := make(chan Request, 1), make(chan struct{})
	var once sync.Once
	var calls atomic.Int32
	var cancelNext context.CancelFunc
	limit := SpendingLimit{LimitUSD: 5, ReservationUSD: 1, Valuation: EstimatedValuation, UnknownCost: DenyUnknownCost}
	f := replacementLiveMoney(t, Options{Agents: map[string]AgentConfig{"same": {Provider: Claude, Billing: Subscription}}, SpendingLimits: &SpendingLimits{Run: &limit}, Prices: PriceBook{Claude: {"parent": {Input: 1}, "child": {Input: 1}}}, OnEvent: func(e Event) {
		if e.Type == "task.started" && cancelNext != nil {
			cancelNext()
		}
	}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		if calls.Add(1) == 1 {
			entered <- r
			select {
			case <-release:
			case <-ctx.Done():
			}
			return Response{Accounting: makeUsage(1, 2)}, nil
		}
		return Response{Accounting: makeUsage(2, 3)}, nil
	})})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	f.admit(t, "cumulative-source")
	native := collabReceive(t, entered)
	f.replace(t)
	once.Do(func() { close(release) })
	first := collabReceive(t, f.h.Outcomes())
	f.assertOriginal(t, first, native, 3)
	cancelled, cancel := context.WithCancel(f.ctx)
	defer cancel()
	cancelNext = cancel
	h, err := f.old.Message(cancelled, "no call")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Wait(f.ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cancelNext = nil
	h, err = f.old.Message(f.ctx, "original conversation delta")
	if err != nil {
		t.Fatal(err)
	}
	second, err := h.Wait(f.ctx)
	if err != nil || second.Cost.EstimatedUSD == nil || *second.Cost.EstimatedUSD != 2 || second.Cost.ReportedUSD == nil || *second.Cost.ReportedUSD != 2 {
		t.Fatal(second, err)
	}
	if allowance := budgetRead(t, f.team, "same"); allowance.Eligible || allowance.Run.KnownSpentUSD != 5 || allowance.Run.UnknownTasks != 0 || calls.Load() != 2 || len(f.team.Ledger().Entries()) != 3 || len(f.candidate.Results()) != 0 {
		t.Fatal(allowance, calls.Load())
	}
}

func TestReplacementLiveMoneyAdmissionCancelCloseAndGrantRace(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"cancel_before_grant", "grant_cancel_race", "close_before_grant"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			holderEntered := make(chan Request, 1)
			release := make(chan struct{})
			var once sync.Once
			var oldCalls atomic.Int32
			limit := budgetLimit(1, .25)
			f := replacementLiveMoney(t, Options{Concurrency: 1, ProviderConcurrency: map[Provider]int{Codex: 1}, SpendingLimits: &SpendingLimits{Run: &limit}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				if r.WorkID == "" {
					holderEntered <- r
					select {
					case <-release:
					case <-ctx.Done():
					}
					return budgetReported(0), ctx.Err()
				}
				if r.WorkID == "survivor" {
					return budgetReported(0), nil
				}
				oldCalls.Add(1)
				<-ctx.Done()
				return budgetReported(.25), ctx.Err()
			})})
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			holder, err := f.team.Start(f.ctx, "same")
			if err != nil {
				t.Fatal(err)
			}
			handle, err := holder.Message(f.ctx, "holder")
			if err != nil {
				t.Fatal(err)
			}
			collabReceive(t, holderEntered)
			f.admit(t, "waiting-old")
			var taskID string
			collabEventually(t, func() bool {
				f.old.c.mu.Lock()
				defer f.old.c.mu.Unlock()
				f.team.work.mu.Lock()
				defer f.team.work.mu.Unlock()
				if f.old.c.running == nil || len(f.team.work.waiters) != 1 {
					return false
				}
				taskID = f.old.c.running.id
				return true
			})
			f.replace(t)
			if mode == "close_before_grant" {
				if err = f.team.Close(); err != nil {
					t.Fatal(err)
				}
			} else if mode == "grant_cancel_race" {
				start, done := make(chan struct{}), make(chan struct{}, 2)
				go func() { <-start; once.Do(func() { close(release) }); done <- struct{}{} }()
				go func() { <-start; f.control <- CollaborationControl{CancelWorkID: "waiting-old"}; done <- struct{}{} }()
				close(start)
				collabReceive(t, done)
				collabReceive(t, done)
			} else {
				f.control <- CollaborationControl{CancelWorkID: "waiting-old"}
			}
			out := collabReceive(t, f.h.Outcomes())
			if !errors.Is(out.Outcome.Err, context.Canceled) || out.Outcome.Result.TaskID != taskID || out.AgentID != f.old.c.id {
				t.Fatal(out)
			}
			once.Do(func() { close(release) })
			_, _ = handle.Wait(f.ctx)
			amount := 0.0
			if oldCalls.Load() != 0 {
				amount = .25
			}
			f.assertOriginal(t, out, Request{TaskID: taskID, AgentID: f.old.c.id, Correlation: Correlation{WorkID: "waiting-old"}}, amount)
			query := budgetRead(t, f.team, "same")
			if query.Run.ReservedUSD != 0 || query.Run.KnownSpentUSD != amount || len(f.team.Ledger().Entries()) != 2 || oldCalls.Load() > 1 || f.team.Status().QueueStatus != (QueueStatus{}) {
				t.Fatal(query, oldCalls.Load(), f.team.Status())
			}
			if mode != "close_before_grant" {
				f.admit(t, "survivor")
				survivor := collabReceive(t, f.h.Outcomes())
				if survivor.AgentID != f.candidate.c.id || survivor.Outcome.Err != nil || len(f.team.Ledger().Entries()) != 3 {
					t.Fatal(survivor)
				}
			}
		})
	}
}

func TestReplacementLiveMoneyReportedCumulativeResetRemainsUnknown(t *testing.T) {
	t.Parallel()

	entered, release := make(chan Request, 1), make(chan struct{})
	var once sync.Once
	var calls atomic.Int32
	limit := budgetLimit(1, .1)
	f := replacementLiveMoney(t, Options{Agents: map[string]AgentConfig{"same": {Provider: Antigravity, Billing: Subscription}}, SpendingLimits: &SpendingLimits{Run: &limit}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		index := calls.Add(1) - 1
		if index == 0 {
			entered <- r
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		value := []float64{.2, .35, .1}[index]
		return Response{Accounting: &NativeAccounting{Provider: Antigravity, ReportedUSD: USD(value), Cumulative: true}}, nil
	})})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	f.admit(t, "reported-cumulative")
	native := collabReceive(t, entered)
	f.replace(t)
	once.Do(func() { close(release) })
	first := collabReceive(t, f.h.Outcomes())
	f.assertOriginal(t, first, native, .2)
	for i := 0; i < 2; i++ {
		handle, err := f.old.Message(f.ctx, "original cumulative conversation")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = handle.Wait(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	eligibility := budgetRead(t, f.team, "same")
	if eligibility.Eligible || eligibility.Reason != ErrBudgetUnknownCost || eligibility.Run.SpentUSD != nil || eligibility.Run.KnownSpentUSD != .35 || eligibility.Run.UnknownTasks != 1 {
		t.Fatal(eligibility)
	}
	handle, err := f.old.Message(f.ctx, "no replay")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = handle.Wait(f.ctx); !errors.Is(err, ErrBudgetUnknownCost) {
		t.Fatal(err)
	}
	if calls.Load() != 3 || len(f.team.Ledger().Entries()) != 4 || len(f.candidate.Results()) != 0 {
		t.Fatal("reset restored allowance or synthesized successor money")
	}
}
