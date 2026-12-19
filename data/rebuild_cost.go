package data

import (
	"context"
	"encoding/json"
	"math"
	"math/big"
	"sync"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

// RebuildCostVersion identifies the persisted measurement and scoring contract.
const RebuildCostVersion = "rebuild/v1"

// CostUnit selects one dimension; time and money are never converted or combined.
type CostUnit string

const (
	CallbackNanoseconds CostUnit = "callback_nanoseconds"
	SDKReportedUSD      CostUnit = "sdk_reported_usd"
	SDKEstimatedUSD     CostUnit = "sdk_estimated_usd"
)

// CostCoverage describes completeness for the selected dimension.
type CostCoverage string

const (
	CostComplete CostCoverage = "complete"
	CostPartial  CostCoverage = "partial"
	CostUnknown  CostCoverage = "unknown"
)

// RebuildCost records the work of this build, including repairs and review retries.
// It does not predict a clean-room rebuild or include the work of upstream builds.
// Digests identify exact inputs without copying source content or worker prompts.
type RebuildCost struct {
	Version              string        `json:"version"`
	DefinitionRevision   string        `json:"definition_revision"`
	InputRevisionsDigest string        `json:"input_revisions_digest"`
	ManifestDigest       string        `json:"manifest_digest"`
	BuildKey             string        `json:"build_key,omitempty"`
	Base                 SnapshotID    `json:"base,omitempty"`
	ObservedAt           time.Time     `json:"observed_at"`
	FullBuild            bool          `json:"full_build"`
	Work                 []RebuildWork `json:"work"`
}

// RebuildWork measures a single callback. SDK contains only numeric accounting;
// an absent row means unavailable accounting, never zero monetary cost.
type RebuildWork struct {
	Stage         string              `json:"stage"`
	Nanoseconds   int64               `json:"nanoseconds"`
	Failed        bool                `json:"failed,omitempty"`
	CapturedBytes int64               `json:"captured_bytes,omitempty"`
	SDK           []RebuildAccounting `json:"sdk,omitempty"`
}

// RebuildAccounting preserves SDK valuation distinctions. ReportedUSD is the
// provider harness's estimate, not an invoice. Nil amounts remain unknown.
type RebuildAccounting struct {
	ReportedUSD       *float64       `json:"reported_usd"`
	EstimatedUSD      *float64       `json:"estimated_usd"`
	KnownEstimatedUSD float64        `json:"known_estimated_usd"`
	Usage             []RebuildUsage `json:"usage,omitempty"`
}

// RebuildUsage retains the numeric inputs to SDK tariff estimates. Model names
// are hashed; free-form rate labels, diagnostics, and correlation IDs are omitted.
type RebuildUsage struct {
	ModelDigest       string        `json:"model_digest"`
	Input             *float64      `json:"input"`
	Output            *float64      `json:"output"`
	CacheRead         *float64      `json:"cache_read"`
	CacheWrite        *float64      `json:"cache_write"`
	WebSearchRequests *float64      `json:"web_search_requests"`
	Rates             *RebuildRates `json:"rates,omitempty"`
}
type RebuildRates struct {
	Input               float64  `json:"input"`
	Output              float64  `json:"output"`
	CacheRead           *float64 `json:"cache_read"`
	CacheWrite          *float64 `json:"cache_write"`
	WebSearchPerRequest *float64 `json:"web_search_per_request"`
}

// RebuildScore is reproducible from its Inputs and Unit. Value is an exact
// rational in that unit ("0", "12", or "1/2"), avoiding float summation drift.
// Partial values are lower bounds; unknown values have no numeric meaning.
type RebuildScore struct {
	Version  string       `json:"version"`
	Unit     CostUnit     `json:"unit"`
	Coverage CostCoverage `json:"coverage"`
	Value    string       `json:"value"`
	Inputs   *RebuildCost `json:"inputs"`
}

// ScoreRebuildCost uses only persisted observations. It never reprices, expires,
// or borrows another revision's estimates. Invalid units return ErrInvalidConfig;
// inputs that cannot be represented as JSON return ErrInvalidRecord.
func ScoreRebuildCost(cost *RebuildCost, unit CostUnit) (RebuildScore, error) {
	score, err := scoreRebuildCost(cost, unit)
	if err != nil {
		return score, err
	}
	encoded, err := json.Marshal(cost)
	if err != nil {
		return score, ErrInvalidRecord
	}
	if err := json.Unmarshal(encoded, &score.Inputs); err != nil {
		return score, ErrInvalidRecord
	}
	return score, nil
}

func scoreRebuildCost(cost *RebuildCost, unit CostUnit) (RebuildScore, error) {
	if unit == "" {
		unit = CallbackNanoseconds
	}
	score := RebuildScore{Version: RebuildCostVersion, Unit: unit, Coverage: CostUnknown, Value: "0", Inputs: nil}
	if unit != CallbackNanoseconds && unit != SDKReportedUSD && unit != SDKEstimatedUSD {
		return score, ErrInvalidConfig
	}
	if cost == nil || cost.Version != RebuildCostVersion {
		return score, nil
	}
	complete, known := cost.FullBuild, false
	sum := new(big.Rat)
	for _, work := range cost.Work {
		if work.Failed {
			complete = false
		}
		if work.Nanoseconds < 0 {
			complete = false
			continue
		}
		if unit == CallbackNanoseconds {
			sum.Add(sum, new(big.Rat).SetInt64(work.Nanoseconds))
			known = true
			continue
		}
		if len(work.SDK) == 0 {
			complete = false
		}
		for _, account := range work.SDK {
			amount := account.ReportedUSD
			if unit == SDKEstimatedUSD {
				amount = account.EstimatedUSD
			}
			if amount != nil && validCostNumber(*amount) {
				sum.Add(sum, new(big.Rat).SetFloat64(*amount))
				known = true
			} else {
				complete = false
				if unit == SDKEstimatedUSD && validCostNumber(account.KnownEstimatedUSD) && account.KnownEstimatedUSD > 0 {
					sum.Add(sum, new(big.Rat).SetFloat64(account.KnownEstimatedUSD))
					known = true
				}
			}
		}
	}
	if known {
		score.Coverage = CostPartial
		if complete {
			score.Coverage = CostComplete
		}
		score.Value = sum.RatString()
	}
	return score, nil
}

func validCostNumber(n float64) bool { return !math.IsNaN(n) && !math.IsInf(n, 0) && n >= 0 }
func costNumber(n *float64) *float64 {
	if n == nil || !validCostNumber(*n) {
		return nil
	}
	v := *n
	return &v
}

// Each callback gets a separate recorder so concurrent SDK calls can safely
// contribute without mixing work between simultaneous pipeline builds.
type rebuildWorkKey struct{}
type rebuildWorkRecorder struct {
	mu  sync.Mutex
	sdk []RebuildAccounting
}

func measureRebuildWork[R any](ctx context.Context, cost *RebuildCost, stage string, fn func(context.Context) (R, error)) (R, error) {
	recorder := &rebuildWorkRecorder{}
	start := time.Now()
	result, err := fn(context.WithValue(ctx, rebuildWorkKey{}, recorder))
	recorder.mu.Lock()
	work := RebuildWork{Stage: stage, Nanoseconds: time.Since(start).Nanoseconds(), SDK: recorder.sdk, Failed: err != nil}
	recorder.mu.Unlock()
	if err != nil {
		cost.FullBuild = false
	}
	cost.Work = append(cost.Work, work)
	return result, err
}
func recordRebuildAccounting(ctx context.Context, spending agents.Spending) {
	recorder, _ := ctx.Value(rebuildWorkKey{}).(*rebuildWorkRecorder)
	if recorder == nil {
		return
	}
	row := RebuildAccounting{ReportedUSD: costNumber(spending.ReportedUSD), EstimatedUSD: costNumber(spending.EstimatedUSD)}
	if validCostNumber(spending.KnownEstimatedUSD) {
		row.KnownEstimatedUSD = spending.KnownEstimatedUSD
	}
	for _, usage := range spending.Models {
		value := RebuildUsage{ModelDigest: digest(usage.Model), Input: costNumber(usage.Input), Output: costNumber(usage.Output), CacheRead: costNumber(usage.CacheRead), CacheWrite: costNumber(usage.CacheWrite), WebSearchRequests: costNumber(usage.WebSearchRequests)}
		if rates, ok := spending.AppliedRates[usage.Model]; ok && validCostNumber(rates.Input) && validCostNumber(rates.Output) {
			value.Rates = &RebuildRates{Input: rates.Input, Output: rates.Output, CacheRead: costNumber(rates.CacheRead), CacheWrite: costNumber(rates.CacheWrite), WebSearchPerRequest: costNumber(rates.WebSearchPerRequest)}
		}
		row.Usage = append(row.Usage, value)
	}
	recorder.mu.Lock()
	recorder.sdk = append(recorder.sdk, row)
	recorder.mu.Unlock()
}

// compareRebuildCost orders complete, partial, then unknown measurements. This
// conservative policy never equates absent components with free work.
func compareRebuildCost(a, b *RebuildCost, unit CostUnit) int {
	as, _ := scoreRebuildCost(a, unit)
	bs, _ := scoreRebuildCost(b, unit)
	classes := map[CostCoverage]int{CostComplete: 0, CostPartial: 1, CostUnknown: 2}
	if classes[as.Coverage] < classes[bs.Coverage] {
		return -1
	}
	if classes[as.Coverage] > classes[bs.Coverage] {
		return 1
	}
	av, _ := new(big.Rat).SetString(as.Value)
	bv, _ := new(big.Rat).SetString(bs.Value)
	return av.Cmp(bv)
}
