package agents

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
)

func TestTaskQuotaValidation(t *testing.T) {
	t.Parallel()
	for _, instance := range []bool{false, true} {
		o := Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), Agents: map[string]AgentConfig{"a": {Provider: Codex}}}
		if instance {
			o.Agents["a"] = AgentConfig{Provider: Codex, MaxAcceptedTasks: -1}
		} else {
			o.MaxAcceptedTasks = -1
		}
		if team, err := New(o); err == nil {
			team.Close()
			t.Fatal("negative lifetime quota accepted", instance)
		}
	}
}

func TestTaskQuotaConcurrentAdmission(t *testing.T) {
	t.Parallel()
	for _, scope := range []string{"orchestrator", "instance", "both", "unlimited"} {
		t.Run(scope, func(t *testing.T) {
			t.Parallel()
			var queued, calls atomic.Int32
			o := Options{Agents: map[string]AgentConfig{"a": {Provider: Codex}}, OnEvent: func(e Event) {
				if e.Type == "task.queued" {
					queued.Add(1)
				}
			}, Backend: backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
				calls.Add(1)
				return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
			})}
			if scope == "orchestrator" || scope == "both" {
				o.MaxAcceptedTasks = 7
			}
			if scope == "instance" || scope == "both" {
				o.Agents["a"] = AgentConfig{Provider: Codex, MaxAcceptedTasks: 7}
			}
			team, ctx := workloadTeam(t, o)
			a := workloadAgent(t, team, ctx, "a")
			defer runtime.KeepAlive(a)
			agents := []*Agent{a}
			if scope == "orchestrator" {
				agents = append(agents, workloadAgent(t, team, ctx, "a"))
			}
			defer runtime.KeepAlive(agents)
			type submission struct {
				h   *TaskHandle
				err error
			}
			submitted := make(chan submission, 40)
			start := make(chan struct{})
			for i := 0; i < cap(submitted); i++ {
				go func(i int) {
					<-start
					h, err := agents[i%len(agents)].Message(ctx, fmt.Sprint(i))
					submitted <- submission{h, err}
				}(i)
			}
			close(start)
			var handles []*TaskHandle
			for i := 0; i < cap(submitted); i++ {
				s := workloadReceive(t, ctx, submitted)
				if s.err == nil {
					handles = append(handles, s.h)
				} else if s.h != nil || !errors.Is(s.err, ErrTaskQuotaExceeded) {
					t.Fatal(s.h, s.err)
				}
			}
			want := 7
			if scope == "unlimited" {
				want = 40
			}
			for _, h := range handles {
				if _, err := h.Wait(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if len(handles) != want || int(queued.Load()) != want || int(calls.Load()) != want || len(team.Ledger().Entries()) != want {
				t.Fatal(len(handles), queued.Load(), calls.Load(), team.Ledger().Entries())
			}
			if scope != "unlimited" {
				if h, err := a.Message(ctx, "completed quota"); h != nil || !errors.Is(err, ErrTaskQuotaExceeded) {
					t.Fatal(h, err)
				}
			}
		})
	}
}

func TestTaskQuotaCancellationAndHistory(t *testing.T) {
	t.Parallel()
	var calls, queued atomic.Int32
	team, ctx := workloadTeam(t, Options{MaxAcceptedTasks: 2, Agents: map[string]AgentConfig{"a": {Provider: Codex, MaxAcceptedTasks: 2}}, OnEvent: func(e Event) {
		if e.Type == "task.queued" {
			queued.Add(1)
		}
	}, Backend: backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		calls.Add(1)
		return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
	})})
	a := workloadAgent(t, team, ctx, "a")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	first := workloadMessage(t, a, canceled, "canceled")
	if _, err := first.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	last := workloadMessage(t, a, ctx, "last")
	result, err := last.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if h, err := a.Message(ctx, "exhausted"); h != nil || !errors.Is(err, ErrTaskQuotaExceeded) {
		t.Fatal(h, err)
	}
	again, err := last.Wait(ctx)
	if err != nil || again.TaskID != result.TaskID || again.Text != "last" {
		t.Fatal(again, err)
	}
	if err := a.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	out := a.Results()
	if len(out) != 2 || !errors.Is(out[0].Err, context.Canceled) || out[1].Result.TaskID != result.TaskID || calls.Load() != 1 || queued.Load() != 2 || len(team.Ledger().Entries()) != 2 {
		t.Fatal(out, calls.Load(), queued.Load())
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	fresh := workloadAgent(t, team, ctx, "a")
	if h, err := fresh.Message(ctx, "closed instance did not replenish run"); h != nil || !errors.Is(err, ErrTaskQuotaExceeded) {
		t.Fatal(h, err)
	}
}

func TestTaskQuotaSpendingDenial(t *testing.T) {
	t.Parallel()
	limit := budgetLimit(0, 1)
	var calls atomic.Int32
	team, ctx := workloadTeam(t, Options{MaxAcceptedTasks: 1, SpendingLimits: &SpendingLimits{Run: &limit}, Agents: map[string]AgentConfig{"a": {Provider: Codex}}, Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { calls.Add(1); return Response{}, nil })})
	a := workloadAgent(t, team, ctx, "a")
	accepted := workloadMessage(t, a, ctx, "budget denied")
	if r, err := accepted.Wait(ctx); !errors.Is(err, ErrBudgetExhausted) || r.Cost.Status != "budget_denied" {
		t.Fatal(r, err)
	}
	if h, err := a.Message(ctx, "quota denied"); h != nil || !errors.Is(err, ErrTaskQuotaExceeded) {
		t.Fatal(h, err)
	}
	if calls.Load() != 0 || len(team.Ledger().Entries()) != 1 {
		t.Fatal(calls.Load(), team.Ledger().Entries())
	}
}

func TestTaskQuotaWrappersAndIndependentInstances(t *testing.T) {
	t.Parallel()
	team, ctx := workloadTeam(t, Options{MaxAcceptedTasks: 3, Agents: map[string]AgentConfig{"a": {Provider: Codex, MaxAcceptedTasks: 1}}, Backend: backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Text: r.Prompt}, nil
	})})
	out := team.Parallel(ctx, Task{Agent: "a", Prompt: "first"}, Task{Agent: "a", Prompt: "rejected"})
	if len(out) != 2 || out[0].Err != nil || !errors.Is(out[1].Err, ErrTaskQuotaExceeded) || out[1].Result.TaskID != "" {
		t.Fatal(out)
	}
	if _, err := team.Run(ctx, "a", "rejected followup"); !errors.Is(err, ErrTaskQuotaExceeded) {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		a := workloadAgent(t, team, ctx, "a")
		if _, err := workloadMessage(t, a, ctx, "fresh instance").Wait(ctx); err != nil {
			t.Fatal(err)
		}
		if h, err := a.Message(ctx, "instance exhausted"); h != nil || !errors.Is(err, ErrTaskQuotaExceeded) {
			t.Fatal(h, err)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
	}
	fresh := workloadAgent(t, team, ctx, "a")
	if h, err := fresh.Message(ctx, "run exhausted"); h != nil || !errors.Is(err, ErrTaskQuotaExceeded) {
		t.Fatal(h, err)
	}
	if len(team.Ledger().Entries()) != 3 {
		t.Fatal(team.Ledger().Entries())
	}
}

func TestTaskQuotaFork(t *testing.T) {
	t.Parallel()
	team, ctx := workloadTeam(t, Options{MaxAcceptedTasks: 2, Agents: map[string]AgentConfig{"a": {Provider: Codex, MaxAcceptedTasks: 1}}, Backend: newForkTestBackend()})
	a := workloadAgent(t, team, ctx, "a")
	if _, err := workloadMessage(t, a, ctx, "source").Wait(ctx); err != nil {
		t.Fatal(err)
	}
	child, _, err := team.Fork(ctx, a, allowFork(a))
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(child)
	if _, err := workloadMessage(t, child, ctx, "child").Wait(ctx); err != nil {
		t.Fatal(err)
	}
	for _, agent := range []*Agent{a, child} {
		if h, err := agent.Message(ctx, "exhausted"); h != nil || !errors.Is(err, ErrTaskQuotaExceeded) {
			t.Fatal(h, err)
		}
	}
	fresh := workloadAgent(t, team, ctx, "a")
	if h, err := fresh.Message(ctx, "run exhausted"); h != nil || !errors.Is(err, ErrTaskQuotaExceeded) {
		t.Fatal(h, err)
	}
}

func TestTaskQuotaCollaboration(t *testing.T) {
	t.Parallel()
	for _, instance := range []bool{false, true} {
		t.Run(fmt.Sprint(instance), func(t *testing.T) {
			f := newExecutionLimitFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
				return Response{Text: "done", Accounting: testAccounting()}, nil
			}), func(_ *CollaborationOptions, o *Options) {
				if instance {
					cfg := o.Agents["worker"]
					cfg.MaxAcceptedTasks = 1
					o.Agents["worker"] = cfg
				} else {
					o.MaxAcceptedTasks = 1
				}
			}, false)
			if a := f.admit(t, "first"); !a.Admitted {
				t.Fatal(a)
			}
			if out := collabReceive(t, f.h.Outcomes()); out.Outcome.Err != nil {
				t.Fatal(out)
			}
			if a := f.admit(t, "exhausted"); !a.Admitted {
				t.Fatal(a)
			}
			// Host work admission precedes task submission. The rejected host task
			// produces a work failure without an accepted task or ledger row.
			if out := collabReceive(t, f.h.Outcomes()); !errors.Is(out.Outcome.Err, ErrTaskQuotaExceeded) || out.Outcome.Result.TaskID != "" {
				t.Fatal(out)
			}
			if len(f.team.Ledger().Entries()) != 1 || len(f.agent.Results()) != 1 {
				t.Fatal(f.team.Ledger().Entries(), f.agent.Results())
			}
		})
	}
}

func TestTaskQuotaQueueRejectionDoesNotConsume(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	team, ctx := workloadTeam(t, Options{QueueCapacity: 1, MaxAcceptedTasks: 3, Agents: map[string]AgentConfig{"a": {Provider: Codex, MaxAcceptedTasks: 3}}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		if r.Prompt == "first" {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		}
		return Response{Text: r.Prompt}, nil
	})})
	a := workloadAgent(t, team, ctx, "a")
	first := workloadMessage(t, a, ctx, "first")
	workloadReceive(t, ctx, entered)
	second := workloadMessage(t, a, ctx, "second")
	if h, err := a.Message(ctx, "queue full"); h != nil || !errors.Is(err, ErrQueueFull) {
		t.Fatal(h, err)
	}
	close(release)
	for _, h := range []*TaskHandle{first, second} {
		if _, err := h.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if r, err := workloadMessage(t, a, ctx, "third").Wait(ctx); err != nil || r.Text != "third" {
		t.Fatal(r, err)
	}
	if h, err := a.Message(ctx, "quota full"); h != nil || !errors.Is(err, ErrTaskQuotaExceeded) {
		t.Fatal(h, err)
	}
	out := a.Results()
	if len(out) != 3 || out[0].Result.Text != "first" || out[1].Result.Text != "second" || out[2].Result.Text != "third" || len(team.Ledger().Entries()) != 3 {
		t.Fatal(out)
	}
}

func TestTaskQuotaContentValidationDoesNotConsume(t *testing.T) {
	t.Parallel()
	team, ctx := workloadTeam(t, Options{MaxAcceptedTasks: 1, Agents: map[string]AgentConfig{"a": {Provider: Codex, MaxAcceptedTasks: 1}}, Backend: contentBackend{backendFunc: func(context.Context, Request, func(Event)) (Response, error) { return Response{Text: "ok"}, nil }}})
	if _, err := team.RunContent(ctx, "a", ContentBlock{Type: "invalid"}); !errors.Is(err, ErrInvalidContent) {
		t.Fatal(err)
	}
	if r, err := team.RunContent(ctx, "a", ContentBlock{Type: ContentText, Text: "accepted"}); err != nil || r.Text != "ok" {
		t.Fatal(r, err)
	}
	if _, err := team.RunContent(ctx, "a", ContentBlock{Type: ContentText, Text: "exhausted"}); !errors.Is(err, ErrTaskQuotaExceeded) {
		t.Fatal(err)
	}
	if len(team.Ledger().Entries()) != 1 {
		t.Fatal(team.Ledger().Entries())
	}
}
