package agents

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// Rates are explicit USD-per-million-token prices. No price list is silently
// fetched or baked in. Label should identify the source/date or a custom tariff.
type Rates struct {
	Input               float64  `json:"input"`
	Output              float64  `json:"output"`
	CacheRead           *float64 `json:"cacheRead,omitempty"`
	CacheWrite          *float64 `json:"cacheWrite,omitempty"`
	WebSearchPerRequest *float64 `json:"webSearchPerRequest,omitempty"`
	Label               string   `json:"label,omitempty"`
}

// PriceBook selects exact model IDs. The optional "*" entry is an explicit
// caller-chosen fallback rate, including when a harness does not report a model.
type PriceBook map[Provider]map[string]Rates

func USD(value float64) *float64 { return &value }

func (book PriceBook) validate() error {
	for provider, models := range book {
		for model, rates := range models {
			for _, amount := range []*float64{&rates.Input, &rates.Output, rates.CacheRead, rates.CacheWrite, rates.WebSearchPerRequest} {
				if amount != nil && (!finite(*amount) || *amount < 0) {
					return fmt.Errorf("invalid rate for %s/%s", provider, model)
				}
			}
		}
	}
	return nil
}

// Token categories are disjoint. Output includes reasoning tokens, so reasoning
// must not be added a second time. Nil counters mean unreported, not zero.
type ModelUsage struct {
	Model             string   `json:"model"`
	Input             *float64 `json:"input"`
	CacheRead         *float64 `json:"cacheRead"`
	CacheWrite        *float64 `json:"cacheWrite"`
	Output            *float64 `json:"output"`
	WebSearchRequests *float64 `json:"webSearchRequests"`
}

func counter(values map[string]json.RawMessage, key string) *float64 {
	var value float64
	data, ok := values[key]
	if !ok || string(data) == "null" || json.Unmarshal(data, &value) != nil || !finite(value) || value < 0 || math.Trunc(value) != value || value > (1<<53)-1 {
		return nil
	}
	return &value
}

func object(data json.RawMessage) map[string]json.RawMessage {
	var value map[string]json.RawMessage
	_ = json.Unmarshal(data, &value)
	return value
}

func subtract(value, previous *float64) *float64 {
	if value == nil || previous == nil || !finite(*value) || !finite(*previous) || *value < 0 || *previous < 0 || *value < *previous {
		return nil
	}
	return USD(*value - *previous)
}

func normalize(current, baseline *NativeAccounting, resumed bool, config AgentConfig, inherited bool) ([]ModelUsage, *float64, []string) {
	if current == nil {
		return nil, nil, []string{"usage_not_reported"}
	}
	if current.Provider != config.Provider {
		return nil, nil, []string{"usage_provider_mismatch"}
	}
	model := current.Model
	if model == "" {
		model = config.Model
	}
	var models []ModelUsage
	var notes []string
	reported := current.ReportedUSD
	if reported != nil && (!finite(*reported) || *reported < 0) {
		reported = nil
	}
	if current.Cumulative && resumed {
		if baseline == nil {
			return nil, nil, []string{"missing_cumulative_baseline"}
		}
		if baseline.Provider != current.Provider || !baseline.Cumulative {
			return nil, nil, []string{"incompatible_cumulative_baseline"}
		}
		reported = subtract(reported, baseline.ReportedUSD)
		if reported == nil {
			notes = append(notes, "reported_cost_delta_unavailable")
		}
	}
	if current.Provider == Claude && (current.Cumulative || len(current.Models) > 0) {
		keys := make([]string, 0, len(current.Models))
		for key := range current.Models {
			keys = append(keys, key)
		}
		if inherited && current.Cumulative && resumed {
			for key := range baseline.Models {
				if _, present := current.Models[key]; !present {
					keys = append(keys, key) // Retain missing rows as unknown.
				}
			}
		}
		sort.Strings(keys)
		for _, name := range keys {
			values := object(current.Models[name])
			get := func(key string) *float64 {
				value := counter(values, key)
				if !resumed || !current.Cumulative {
					return value
				}
				previous := baseline.Models[name]
				if previous == nil {
					if inherited {
						return nil // An omitted fork model has no proved zero baseline.
					}
					return value
				} // A model first used in this turn.
				return subtract(value, counter(object(previous), key))
			}
			models = append(models, ModelUsage{Model: name, Input: get("inputTokens"), Output: get("outputTokens"), CacheRead: get("cacheReadInputTokens"), CacheWrite: get("cacheCreationInputTokens"), WebSearchRequests: get("webSearchRequests")})
		}
		if len(models) == 0 {
			notes = append(notes, "model_usage_not_reported")
		}
		return models, reported, notes
	}
	values := object(current.Usage)
	if current.Provider == Antigravity && len(values) == 0 {
		return nil, reported, append(notes, "billable_usage_not_reported_context_occupancy_is_not_usage")
	}
	if current.Cumulative && resumed {
		previous := object(baseline.Usage)
		delta := make(map[string]any)
		for key := range values {
			delta[key] = subtract(counter(values, key), counter(previous, key))
		}
		data, _ := json.Marshal(delta)
		values = object(data)
	}
	usage := ModelUsage{Model: model, CacheWrite: USD(0), WebSearchRequests: USD(0)}
	switch current.Provider {
	case Codex:
		usage.CacheRead = counter(values, "cached_input_tokens")
		usage.CacheWrite = counter(values, "cache_write_input_tokens")
		usage.Input = subtract(counter(values, "input_tokens"), usage.CacheRead)
		usage.Input = subtract(usage.Input, usage.CacheWrite)
		usage.Output = counter(values, "output_tokens")
	case Antigravity:
		usage.CacheRead = counter(values, "cached_content_token_count")
		usage.Input = subtract(counter(values, "prompt_token_count"), usage.CacheRead)
		candidate, thought := counter(values, "candidates_token_count"), counter(values, "thoughts_token_count")
		if candidate != nil && thought != nil {
			usage.Output = USD(*candidate + *thought)
		} else {
			usage.Output = subtract(counter(values, "total_token_count"), counter(values, "prompt_token_count"))
		}
	case Claude:
		// No modelUsage: main-loop-only usage is insufficient to value subagents.
		return nil, reported, []string{"full_model_usage_not_reported"}
	case OpenCode:
		// The native adapter normalizes parent-step tokens, keeping reasoning
		// separate from output. Missing optional legacy counters remain zero.
		// Native USD already includes children; these tokens must not be added
		// to that amount or presented as a complete all-model estimate.
		usage.Input = counter(values, "inputTokens")
		usage.Output = counter(values, "outputTokens")
		thought := counter(values, "thoughtTokens")
		if _, present := values["thoughtTokens"]; !present && len(values) > 0 {
			thought = USD(0)
		}
		if usage.Output != nil && thought != nil {
			usage.Output = USD(*usage.Output + *thought)
		} else {
			usage.Output = nil
		}
		usage.CacheRead = counter(values, "cachedReadTokens")
		usage.CacheWrite = counter(values, "cachedWriteTokens")
		if len(values) > 0 {
			if _, present := values["cachedReadTokens"]; !present {
				usage.CacheRead = USD(0)
			}
			if _, present := values["cachedWriteTokens"]; !present {
				usage.CacheWrite = USD(0)
			}
		}
		usage.WebSearchRequests = nil
		notes = append(notes, "parent_token_usage_only", "child_and_tool_usage_unreported")
	}
	if model == "" {
		notes = append(notes, "model_not_reported")
	}
	if current.Provider == Antigravity {
		notes = append(notes, "aggregate_usage_assumes_one_model_tariff")
	}
	return []ModelUsage{usage}, reported, notes
}

func estimate(current, baseline *NativeAccounting, resumed bool, config AgentConfig, book PriceBook) Spending {
	return estimateWithHistory(current, baseline, resumed, config, book, false)
}

func estimateWithHistory(current, baseline *NativeAccounting, resumed bool, config AgentConfig, book PriceBook, inherited bool) Spending {
	models, reported, notes := normalize(current, baseline, resumed, config, inherited)
	cost := Spending{Models: models, ReportedUSD: reported, Notes: notes, AppliedRates: make(map[string]Rates)}
	var known big.Rat
	complete := len(models) > 0 && config.Provider != OpenCode
	for _, usage := range models {
		// Cumulative Claude reports retain old model rows with zero deltas.
		// No tariff is needed when every reported category is explicitly zero.
		empty := true
		for _, count := range []*float64{usage.Input, usage.Output, usage.CacheRead, usage.CacheWrite, usage.WebSearchRequests} {
			if count == nil || *count != 0 {
				empty = false
				break
			}
		}
		if empty {
			continue
		}
		rates, found := book[config.Provider][usage.Model]
		if !found {
			rates, found = book[config.Provider]["*"]
			if found {
				cost.Notes = append(cost.Notes, "fallback_tariff:"+usage.Model)
			}
		}
		if !found {
			complete = false
			cost.Notes = append(cost.Notes, "missing_price:"+usage.Model)
			continue
		}
		cost.AppliedRates[usage.Model] = rates
		counts := []*float64{usage.Input, usage.Output, usage.CacheRead, usage.CacheWrite, usage.WebSearchRequests}
		prices := []*float64{&rates.Input, &rates.Output, rates.CacheRead, rates.CacheWrite, rates.WebSearchPerRequest}
		for i, count := range counts {
			if count == nil {
				complete = false
				cost.Notes = append(cost.Notes, "incomplete_token_usage:"+usage.Model)
				continue
			}
			if *count == 0 {
				continue
			}
			if prices[i] == nil {
				complete = false
				cost.Notes = append(cost.Notes, "missing_category_price:"+usage.Model)
				continue
			}
			amount := new(big.Rat).Mul(new(big.Rat).SetFloat64(*count), new(big.Rat).SetFloat64(*prices[i]))
			if i != 4 {
				amount.Quo(amount, big.NewRat(1e6, 1))
			}
			known.Add(&known, amount)
		}
	}
	cost.KnownEstimatedUSD, _ = known.Float64()
	if !finite(cost.KnownEstimatedUSD) {
		cost.KnownEstimatedUSD = math.MaxFloat64
		complete = false
		cost.Notes = append(cost.Notes, "cost_overflow")
	}
	cost.KnownEstimatedUSD = roundDollars(cost.KnownEstimatedUSD)
	if complete {
		cost.EstimatedUSD = USD(cost.KnownEstimatedUSD)
	}
	return cost
}

func finite(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }

func roundDollars(value float64) float64 {
	if value < math.MaxFloat64/1e12 {
		return math.Round(value*1e12) / 1e12
	}
	return value
}

// Ledger records task costs in memory and optionally as durable JSON lines.
// One process must own a ledger file. Prompts and credentials are not recorded.
type Ledger struct {
	mu             sync.Mutex
	file           *os.File
	entries        []Spending
	taskIDs        map[string]struct{}
	closed         bool
	persistenceErr error
}

func NewLedger() *Ledger { return &Ledger{} }

func OpenLedger(path string) (*Ledger, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	ledger := &Ledger{file: file, taskIDs: make(map[string]struct{})}
	decoder := json.NewDecoder(file)
	for {
		var record Spending
		if err := decoder.Decode(&record); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			file.Close()
			return nil, fmt.Errorf("invalid spending ledger: %w", err)
		}
		if err := validateSpending(record); err != nil {
			file.Close()
			return nil, err
		}
		if _, exists := ledger.taskIDs[record.TaskID]; exists {
			file.Close()
			return nil, fmt.Errorf("duplicate spending task %s in ledger", record.TaskID)
		}
		ledger.taskIDs[record.TaskID] = struct{}{}
		ledger.entries = append(ledger.entries, record)
	}
	// A valid hand-written final row may omit its newline. Keep future appends
	// as JSON lines instead of concatenating adjacent JSON objects.
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	if info.Size() > 0 {
		var last [1]byte
		if _, err := file.ReadAt(last[:], info.Size()-1); err != nil {
			file.Close()
			return nil, err
		}
		if last[0] != '\n' {
			if _, err := file.Write([]byte{'\n'}); err != nil {
				file.Close()
				return nil, err
			}
			if err := file.Sync(); err != nil {
				file.Close()
				return nil, err
			}
		}
	}
	return ledger, nil
}

func validateSpending(record Spending) error {
	if record.TaskID == "" {
		return errors.New("spending record needs taskId")
	}
	for _, value := range []*float64{record.EstimatedUSD, &record.KnownEstimatedUSD, record.ReportedUSD, record.ChargedUSD} {
		if value != nil && (!finite(*value) || *value < 0) {
			return errors.New("invalid spending amount")
		}
	}
	return nil
}

func (l *Ledger) Record(record Spending) error { _, err := l.record(record); return err }

// The receipt identifies an actual in-memory row independently of disk failure.
func (l *Ledger) record(record Spending) (bool, error) {
	if err := validateSpending(record); err != nil {
		return false, err
	}
	data, err := json.Marshal(record)
	if err != nil {
		return false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false, errors.New("ledger is closed")
	}
	if _, exists := l.taskIDs[record.TaskID]; exists {
		return false, fmt.Errorf("duplicate spending task %s", record.TaskID)
	}
	stored := clone(record)
	l.entries = append(l.entries, stored) // Preserve in-memory evidence even if disk persistence fails.
	if l.taskIDs == nil {
		l.taskIDs = make(map[string]struct{})
	}
	l.taskIDs[stored.TaskID] = struct{}{}
	if l.persistenceErr != nil {
		return true, l.persistenceErr
	}
	if l.file != nil {
		if _, err := l.file.Write(append(data, '\n')); err != nil {
			l.persistenceErr = err
			return true, err
		}
		l.persistenceErr = l.file.Sync()
		return true, l.persistenceErr
	}
	return true, nil
}

func (l *Ledger) Entries() []Spending {
	l.mu.Lock()
	defer l.mu.Unlock()
	return clone(l.entries)
}

// SpendingSummary saturates overflowing known totals at MaxFloat64 and leaves
// the corresponding complete total nil. Unknown task counts describe records,
// independently of whether their combined value fits in float64.
type SpendingSummary struct {
	Tasks                int      `json:"tasks"`
	EstimatedUSD         *float64 `json:"estimatedUsd"`
	KnownEstimatedUSD    float64  `json:"knownEstimatedUsd"`
	UnknownTasks         int      `json:"unknownTasks"`
	ReportedUSD          *float64 `json:"reportedUsd"`
	KnownReportedUSD     float64  `json:"knownReportedUsd"`
	UnknownReportedTasks int      `json:"unknownReportedTasks"`
}

// Summary filters by agent name; an empty name includes every persisted run.
func (l *Ledger) Summary(agent string) SpendingSummary {
	return l.SummaryFor(SpendingFilter{Agent: agent})
}

type SpendingFilter struct {
	ForkLineage
	Correlation
	AgentID  string
	Agent    string
	RunID    string
	Provider Provider
}

func (l *Ledger) SummaryFor(filter SpendingFilter) SpendingSummary {
	var result SpendingSummary
	var estimated, reported big.Rat
	for _, entry := range l.Entries() {
		if (filter.Agent != "" && entry.Agent != filter.Agent) || (filter.RunID != "" && entry.RunID != filter.RunID) || (filter.Provider != "" && entry.Provider != filter.Provider) ||
			(filter.AgentID != "" && entry.AgentID != filter.AgentID) ||
			(filter.SourceAgentID != "" && entry.SourceAgentID != filter.SourceAgentID) ||
			(filter.RootAgentID != "" && entry.RootAgentID != filter.RootAgentID) ||
			(filter.Depth != 0 && entry.Depth != filter.Depth) ||
			(filter.CollaborationID != "" && entry.CollaborationID != filter.CollaborationID) ||
			(filter.WorkID != "" && entry.WorkID != filter.WorkID) ||
			(filter.Participant != "" && entry.Participant != filter.Participant) {
			continue
		}
		result.Tasks++
		estimated.Add(&estimated, new(big.Rat).SetFloat64(entry.KnownEstimatedUSD))
		if entry.EstimatedUSD == nil {
			result.UnknownTasks++
		}
		if entry.ReportedUSD == nil {
			result.UnknownReportedTasks++
		} else {
			reported.Add(&reported, new(big.Rat).SetFloat64(*entry.ReportedUSD))
		}
	}
	result.KnownEstimatedUSD, _ = estimated.Float64()
	result.KnownReportedUSD, _ = reported.Float64()
	estimatedOverflow := !finite(result.KnownEstimatedUSD)
	reportedOverflow := !finite(result.KnownReportedUSD)
	if estimatedOverflow {
		result.KnownEstimatedUSD = math.MaxFloat64
	}
	if reportedOverflow {
		result.KnownReportedUSD = math.MaxFloat64
	}
	result.KnownEstimatedUSD = roundDollars(result.KnownEstimatedUSD)
	result.KnownReportedUSD = roundDollars(result.KnownReportedUSD)
	if result.UnknownTasks == 0 && !estimatedOverflow {
		result.EstimatedUSD = USD(result.KnownEstimatedUSD)
	}
	if result.UnknownReportedTasks == 0 && !reportedOverflow {
		result.ReportedUSD = USD(result.KnownReportedUSD)
	}
	return result
}

func (l *Ledger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	if l.file != nil {
		return l.file.Close()
	}
	return nil
}

// nextAccountingBaseline retains unknown model rows across partial or absent
// fork reports. Missing counters are never carried forward as current observations.
func nextAccountingBaseline(current, previous *NativeAccounting, inherited bool) *NativeAccounting {
	next := clone(current)
	if !inherited || previous == nil || previous.Provider != Claude || !previous.Cumulative {
		return next
	}
	if next == nil {
		// This carries identities only. No usage or cost counter was observed.
		next = &NativeAccounting{Provider: Claude, Cumulative: true}
	}
	if next.Provider != Claude || !next.Cumulative {
		return next
	}
	if next.Models == nil {
		next.Models = make(map[string]json.RawMessage)
	}
	for model := range previous.Models {
		if _, present := next.Models[model]; !present {
			next.Models[model] = nil
		}
	}
	return next
}
