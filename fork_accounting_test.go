package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestNativeForkPartialClaudeAccounting(t *testing.T) {
	row := func(input float64, output bool) json.RawMessage {
		v := map[string]any{"inputTokens": input * 1e6, "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0, "webSearchRequests": 0}
		if output {
			v["outputTokens"] = 0
		}
		raw, _ := json.Marshal(v)
		return raw
	}
	models := func(a, b float64) map[string]json.RawMessage {
		return map[string]json.RawMessage{"a": row(a, true), "b": row(b, true)}
	}
	type step struct {
		name     string
		models   map[string]json.RawMessage
		known    float64
		complete bool
	}
	steps := []step{
		{"empty_first", nil, 0, false},
		{"inherited_models_appear", models(1, 10), 0, false},
		{"proved_deltas", models(2, 11), 2, true},
		{"model_dropped", map[string]json.RawMessage{"b": row(12, true)}, 1, false},
		{"model_still_missing", map[string]json.RawMessage{"b": row(13, true)}, 1, false},
		{"model_reappears", models(4, 14), 1, false},
		{"category_missing", map[string]json.RawMessage{"a": row(5, false), "b": row(15, true)}, 2, false},
		{"category_reappears", models(6, 16), 2, false},
		{"categories_proved", models(7, 17), 2, true},
		{"counter_reset", models(0, 18), 1, false},
		{"delta_after_reset", models(1, 19), 2, true},
		{"all_zero_deltas", models(1, 19), 0, true},
	}
	zero := models(1, 19)
	zero["unpriced"] = row(0, true)
	steps = append(steps, step{"unproved_zero_model", zero, 0, false}, step{"proved_zero_model_needs_no_tariff", zero, 0, true})
	b := newForkTestBackend()
	b.provider = Claude
	index := 0 // Serialized controller Run calls own this fixture sequence.
	b.run = func(context.Context, Request) (Response, error) {
		current := steps[index].models
		index++
		return Response{Accounting: &NativeAccounting{Provider: Claude, Cumulative: true, Models: current}}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	o, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"same": {Provider: Claude}}, Prices: PriceBook{Claude: {"a": {Input: 1, Output: 1}, "b": {Input: 1, Output: 1}}}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan error, 1)
		go func() { done <- o.Close() }()
		collabReceive(t, done)
	})
	source, err := o.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(source)
	child, _, err := o.Fork(ctx, source, allowFork(source))
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(child)
	for i, step := range steps {
		result := forkTurn(t, ctx, child)
		entries := o.Ledger().Entries()
		if len(entries) != i+1 {
			t.Fatal("unexpected ledger row count", len(entries))
		}
		for _, cost := range []Spending{result.Cost, entries[i]} {
			if cost.KnownEstimatedUSD != step.known || (cost.EstimatedUSD != nil) != step.complete || cost.ReportedUSD != nil || cost.AgentID != child.Status().AgentID || cost.SourceAgentID != source.Status().AgentID {
				t.Fatalf("%s: inherited or unproved usage charged: %+v", step.name, cost)
			}
			if cost.EstimatedUSD != nil && *cost.EstimatedUSD != step.known {
				t.Fatalf("%s: wrong proved delta: %+v", step.name, cost)
			}
		}
	}
	// Ordinary conversations retain their established new-model zero baseline.
	index = 0
	ordinary, err := o.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(ordinary)
	forkTurn(t, ctx, ordinary)
	if cost := forkTurn(t, ctx, ordinary).Cost; cost.EstimatedUSD == nil || *cost.EstimatedUSD != 11 || cost.KnownEstimatedUSD != 11 {
		t.Fatal("ordinary new-model accounting changed", cost)
	}
}

func TestNativeForkCapabilityErrorsAreTypedAndRedacted(t *testing.T) {
	for _, read := range []int{1, 2} {
		for _, kind := range []error{ErrNativeFailure, ErrUnavailable, context.Canceled, context.DeadlineExceeded} {
			t.Run(fmt.Sprintf("read%d/%s", read, kind), func(t *testing.T) {
				b := newForkTestBackend()
				o, source, ctx := forkTestTeam(t, b, nil)
				forkCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				calls := 0
				b.onCaps = func() {
					calls++
					if calls == read {
						b.capErr = errors.Join(errors.New("private-native-payload"), kind)
						if kind == context.Canceled {
							cancel()
						}
					}
				}
				child, receipt, err := o.Fork(forkCtx, source, allowFork(source))
				var safe *Error
				if child != nil || receipt.State != ForkUnavailable || !errors.Is(err, kind) || !errors.As(err, &safe) || safe.Provider != Codex || safe.Operation != "fork" || strings.Contains(err.Error(), "private-native") {
					t.Fatal("unsafe capability error", receipt, err)
				}
				if cause := errors.Unwrap(err); cause != nil && strings.Contains(cause.Error(), "private-native") {
					t.Fatal("unsafe capability cause", cause)
				}
				b.mu.Lock()
				defer b.mu.Unlock()
				if calls != read || len(b.forks) != 0 || len(b.starts) != 1 {
					t.Fatal("capability failure performed child work")
				}
			})
		}
	}
}
