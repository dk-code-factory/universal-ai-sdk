package agents

import (
	"encoding/json"
	"errors"
	"math"
	"testing"
)

func TestReportedCostRejectsNegativeCumulativeBaseline(t *testing.T) {
	t.Parallel()
	for _, previous := range []float64{-1, -1e308, math.Inf(1), math.NaN()} {
		baseline := &NativeAccounting{Provider: Claude, Cumulative: true, ReportedUSD: USD(previous)}
		current := &NativeAccounting{Provider: Claude, Cumulative: true, ReportedUSD: USD(1e308)}
		cost := estimate(current, baseline, true, AgentConfig{Provider: Claude}, nil)
		if cost.ReportedUSD != nil {
			t.Fatal("invalid cost baseline produced a billable delta", previous, cost.ReportedUSD)
		}
	}
}

func TestEstimatedCostDoesNotOverflowBeforeMillionTokenScaling(t *testing.T) {
	t.Parallel()
	book := PriceBook{Codex: {"test": {Input: math.MaxFloat64, Output: 0, CacheRead: USD(0), CacheWrite: USD(0)}}}
	cost := estimate(testAccounting(), nil, false, AgentConfig{Provider: Codex}, book)
	if cost.EstimatedUSD == nil || !finite(*cost.EstimatedUSD) || cost.KnownEstimatedUSD <= 1e300 {
		t.Fatal("finite mathematical cost was erased by intermediate overflow", cost)
	}
}

func TestEstimatedCostOverflowPreservesAdmissionLowerBound(t *testing.T) {
	t.Parallel()
	accounting := testAccounting()
	accounting.Usage = json.RawMessage(`{"input_tokens":9007199254740991,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":0}`)
	book := PriceBook{Codex: {"test": {Input: math.MaxFloat64, CacheRead: USD(0), CacheWrite: USD(0)}}}
	cost := estimate(accounting, nil, false, AgentConfig{Provider: Codex}, book)
	if cost.EstimatedUSD != nil || cost.KnownEstimatedUSD != math.MaxFloat64 {
		t.Fatal("overflow lost the known cost lower bound", cost)
	}
	p, err := newSpendingPolicy(&SpendingLimits{Run: &SpendingLimit{LimitUSD: 3, ReservationUSD: 1, Valuation: EstimatedValuation, UnknownCost: ReserveUnknownCost}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	p.reserve("agent").settle(cost, true)
	if !errors.Is(p.reason("agent"), ErrBudgetExhausted) {
		t.Fatal("overflow released spending allowance", p.run.snapshot())
	}
}

func TestLedgerOverflowRemainsJSONSerializable(t *testing.T) {
	t.Parallel()
	ledger := NewLedger()
	defer ledger.Close()
	for _, id := range []string{"one", "two"} {
		if err := ledger.Record(Spending{TaskID: id, KnownEstimatedUSD: math.MaxFloat64, EstimatedUSD: USD(math.MaxFloat64), ReportedUSD: USD(math.MaxFloat64)}); err != nil {
			t.Fatal(err)
		}
	}
	summary := ledger.Summary("")
	if summary.KnownEstimatedUSD != math.MaxFloat64 || summary.KnownReportedUSD != math.MaxFloat64 || summary.EstimatedUSD != nil || summary.ReportedUSD != nil {
		t.Fatal("summary exposed overflowing complete totals", summary)
	}
	if _, err := json.Marshal(summary); err != nil {
		t.Fatal("valid records produced an unserializable summary", err)
	}
}
