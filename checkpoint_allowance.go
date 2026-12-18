package agents

import (
	"math/big"
	"reflect"
)

// Domains identify the original admission owner. Ledger evidence and native
// child baselines remain independent; replay never prices or charges them.
type checkpointFinancialDomain struct {
	RunID string `json:"runId"`
	Agent string `json:"agent"`
}
type checkpointAllowanceState struct {
	Value    checkpointAllowanceRecord `json:"value"`
	Known    string                    `json:"known"`
	Reserved string                    `json:"reserved"`
	Retained string                    `json:"retained"`
}

func checkpointCloneScope(s *spendingScope) *spendingScope {
	if s == nil {
		return nil
	}
	n := &spendingScope{config: s.config, limit: s.limit, forecast: s.forecast, unknown: s.unknown}
	n.known.Set(&s.known)
	n.reserved.Set(&s.reserved)
	n.retained.Set(&s.retained)
	return n
}

// workload.mu owns both the speculative copy and the subsequent real change.
// Reuse the original reserve/settle arithmetic on detached values so forecasts,
// unknown remainders and selected valuations cannot drift into another policy.
func (w *workload) checkpointPrepare(o *checkpointNativeObserver, name, phase, task string, invoked bool, reservation *spendingReservation, cost Spending, safe checkpointSafeError) (*checkpointNativeUpdate, error) {
	if o == nil {
		return nil, nil
	}
	if o.domain == nil {
		return o.prepare(phase, task, invoked, nil, safe)
	}
	p := &spendingPolicy{agents: map[string]*spendingScope{}}
	if w.spending != nil {
		p.run = checkpointCloneScope(w.spending.run)
		if s := w.spending.agents[name]; s != nil {
			p.agents[name] = checkpointCloneScope(s)
		}
	}
	if phase == "running" {
		p.reserve(name)
	}
	if phase == "finalizing" && reservation != nil && !reservation.settled {
		(&spendingReservation{scopes: p.scopes(name)}).settle(cost, invoked)
	}
	var values []checkpointAllowanceState
	appendScope := func(scope, name string, s *spendingScope) error {
		if s == nil {
			return nil
		}
		value, err := checkpointProjectAllowance(o.domain.RunID, name, scope, *s.snapshot())
		if err == nil {
			values = append(values, checkpointAllowanceState{value, s.known.RatString(), s.reserved.RatString(), s.retained.RatString()})
		}
		return err
	}
	err := appendScope("run", "", p.run)
	if err == nil {
		err = appendScope("configured_name", name, p.agents[name])
	}
	if err != nil {
		o.mu.Lock()
		o.err = err
		o.mu.Unlock()
		if phase != "finalizing" {
			return nil, err
		}
		// The authoritative settlement must still run after projection failure.
		return o.prepare(phase, task, invoked, nil, safe)
	}
	return o.prepare(phase, task, invoked, nil, safe, values)
}

func checkpointAllowanceExact(v checkpointAllowanceState) *spendingScope {
	if !checkpointValidateAllowance(v.Value) {
		return nil
	}
	s, err := newSpendingScope(SpendingLimit{LimitUSD: v.Value.LimitUSD, ReservationUSD: v.Value.ReservationUSD, Valuation: SpendingValuation(v.Value.Valuation), UnknownCost: UnknownCostPolicy(v.Value.UnknownCost)})
	if err != nil {
		return nil
	}
	for i, text := range []string{v.Known, v.Reserved, v.Retained} {
		if !checkpointRationalText(text) {
			return nil
		}
		r, ok := new(big.Rat).SetString(text)
		if !ok || r.Sign() < 0 || r.RatString() != text {
			return nil
		}
		[]*big.Rat{&s.known, &s.reserved, &s.retained}[i].Set(r)
	}
	s.unknown = int(v.Value.UnknownTasks)
	want, err := checkpointProjectAllowance(v.Value.RunID, v.Value.Agent, v.Value.Scope, *s.snapshot())
	if err != nil || !reflect.DeepEqual(want, v.Value) {
		return nil
	}
	return s
}
func checkpointRationalText(text string) bool {
	if len(text) == 0 || len(text) > 4096 {
		return false
	}
	slash := false
	for i, c := range text {
		if c == '/' && !slash && i > 0 && i < len(text)-1 {
			slash = true
			continue
		}
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
func checkpointNativeAllowance(v *checkpointNativeRecord, previous []checkpointJournalRecord) bool {
	if v.Domain == nil {
		return len(v.Allowances) == 0
	}
	d := v.Domain
	if !checkpointRecordLabel(d.RunID) || !checkpointRecordLabel(d.Agent) || len(v.Allowances) > 2 || len(v.Allowances) > 0 && !checkpointOneOf(v.Phase, "accepted", "running", "finalizing") {
		return false
	}
	seen := map[string]bool{}
	for _, a := range v.Allowances {
		s := checkpointAllowanceExact(a)
		if s == nil || a.Value.RunID != d.RunID || a.Value.Scope == "configured_name" && a.Value.Agent != d.Agent || seen[a.Value.Scope] {
			return false
		}
		seen[a.Value.Scope] = true
		for _, r := range previous {
			if r.Native == nil {
				continue
			}
			for _, old := range r.Native.Allowances {
				if old.Value.RunID != a.Value.RunID || old.Value.Agent != a.Value.Agent || old.Value.Scope != a.Value.Scope {
					continue
				}
				p := checkpointAllowanceExact(old)
				if p == nil || p.config != s.config || p.unknown > s.unknown || p.known.Cmp(&s.known) > 0 || p.retained.Cmp(&s.retained) > 0 {
					return false
				}
			}
		}
	}
	if m := v.Money; m != nil && (m.RunID != d.RunID || m.Agent != d.Agent) {
		return false
	}
	if !v.Incomplete && checkpointOneOf(v.Phase, "running", "finalizing") {
		for _, r := range previous {
			if n := r.Native; n != nil && n.IntentID == v.IntentID && n.Phase == "accepted" {
				if len(n.Allowances) != len(v.Allowances) {
					return false
				}
				for i, a := range n.Allowances {
					if a.Value.Scope != v.Allowances[i].Value.Scope {
						return false
					}
				}
			}
		}
	}
	return true
}
