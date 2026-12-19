package data

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

type Pipeline[K, T any] struct {
	orderMu         sync.Mutex
	orderPlan       snapshotOrderPlan
	rankingPolicyID string
	catalog         *Catalog
	spec            PipelineSpec[K, T]
	limits          Limits
	policy          RetentionPolicy
}
type Instance[K, T any] struct {
	pipeline *Pipeline[K, T]
	key      string
	address  Address
}

func Define[K, T any](catalog *Catalog, spec PipelineSpec[K, T]) (*Pipeline[K, T], error) {
	if catalog == nil {
		return nil, ErrInvalidConfig
	}
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	if catalog.closed {
		return nil, ErrClosed
	}
	if catalog.started {
		return nil, ErrInvalidConfig
	}
	if !validText(spec.ID) || !validText(spec.Revision) || spec.Key == nil || spec.Contract == nil || spec.Guard == nil || !versionID(spec.Key.ID()) || !versionID(spec.Contract.ID()) {
		return nil, ErrInvalidConfig
	}
	if _, exists := catalog.definitions[spec.ID]; exists {
		return nil, ErrConflict
	}
	schemaDocument := spec.Contract.Schema()
	compiledSchema, e := compileSchema(schemaDocument)
	if e != nil {
		return nil, e
	}
	spec.Contract = &registeredContract[T]{original: spec.Contract, id: spec.Contract.ID(), document: copyJSON(schemaDocument), schema: compiledSchema}
	spec.Scope, e = normalizeScope(spec.Scope)
	if e != nil {
		return nil, e
	}
	if spec.Mode == "" {
		spec.Mode = Durable
	}
	if spec.Mode != Durable && spec.Mode != Cache && spec.Mode != Ephemeral {
		return nil, ErrInvalidConfig
	}
	if spec.Concurrency == "" {
		spec.Concurrency = Revalidate
	}
	if spec.Concurrency != Revalidate && spec.Concurrency != RejectStale {
		return nil, ErrInvalidConfig
	}
	roles := map[string]AccessPolicy{}
	for name, policy := range spec.Roles {
		if !validText(name) {
			return nil, ErrInvalidConfig
		}
		policy.Operations = append([]Operation(nil), policy.Operations...)
		seen := map[Operation]bool{}
		for _, op := range policy.Operations {
			if !hasOperation(operations, op) || seen[op] {
				return nil, ErrInvalidConfig
			}
			seen[op] = true
		}
		policy.Scope, e = narrowScope(spec.Scope, policy.Scope)
		if e != nil {
			return nil, e
		}
		roles[name] = policy
	}
	spec.Roles = roles
	spec.Inputs = append([]Input[K, T](nil), spec.Inputs...)
	seen := map[string]bool{}
	for _, input := range spec.Inputs {
		if !validText(input.ID) || !validText(input.Revision) || seen[input.ID] || input.Sources == nil || input.Ingest == nil || input.Triggers.PollEvery < 0 || input.Triggers.Every < 0 {
			return nil, ErrInvalidConfig
		}
		seen[input.ID] = true
	}
	limits, e := mergeLimits(catalog.limits, spec.Limits)
	if e != nil {
		return nil, e
	}
	policy := defaultRetention()
	if spec.Retention != nil {
		policy = *spec.Retention
	}
	policy.Lifecycle = copyJSON(policy.Lifecycle)
	if e = validateRetention(policy); e != nil {
		return nil, e
	}
	rankingPolicyID := ""
	if policy.Snapshots.Rank != nil {
		rankingPolicyID = newID()
	}
	p := &Pipeline[K, T]{catalog: catalog, spec: spec, limits: limits, policy: policy, rankingPolicyID: rankingPolicyID}
	committed := false
	undos := []func(){}
	defer func() {
		if !committed {
			for index := len(undos) - 1; index >= 0; index-- {
				undos[index]()
			}
		}
	}()
	// Bind managed worker profiles before creating the ordinary SDK orchestrator.
	if binder, ok := spec.Guard.(interface {
		bind(*Catalog, string, map[string]any) (func(), error)
	}); ok {
		undo, err := binder.bind(catalog, "data_guard_"+digest([]string{catalog.options.Namespace, spec.ID})[:32], reviewSchema())
		if err != nil {
			return nil, err
		}
		undos = append(undos, undo)
	}
	for _, input := range spec.Inputs {
		if binder, ok := input.Ingest.(interface {
			bind(*Catalog, string, map[string]any) (func(), error)
		}); ok {
			undo, err := binder.bind(catalog, "data_ingest_"+digest([]string{catalog.options.Namespace, spec.ID, input.ID})[:32], proposalSchema(spec.Contract.Schema(), true))
			if err != nil {
				return nil, err
			}
			undos = append(undos, undo)
		}
	}
	definition := storedDefinition{RankingPolicyID: rankingPolicyID, HasCustomRank: policy.Snapshots.Rank != nil, Retention: policy, Name: spec.Name, Description: spec.Description, ContractID: spec.Contract.ID(), KeyID: spec.Key.ID(), Schema: digest(spec.Contract.Schema()), Scope: spec.Scope, Revision: spec.Revision, Mode: spec.Mode}
	e = catalog.options.Store.update(context.Background(), func(st *storeState) error {
		key := definitionKey(catalog.options.Namespace, spec.ID)
		if old, ok := st.Definitions[key]; ok {
			definition.LifecycleVersion = old.LifecycleVersion
			definition.LifecycleEpoch = old.LifecycleEpoch
			// Revision transitions require a new authoritative event, even when a
			// previous revision label is reused after disabling or reconfiguration.
			if old.Retention.Lifecycle.Revision != definition.Retention.Lifecycle.Revision {
				if definition.LifecycleEpoch == ^uint64(0) {
					return ErrLimit
				}
				definition.LifecycleEpoch++
			}
			if digest(old.Retention.Lifecycle) != digest(definition.Retention.Lifecycle) {
				if err := bumpLifecycleVersion(&definition); err != nil {
					return err
				}
			}
			if old.ContractID != definition.ContractID || old.KeyID != definition.KeyID || old.Schema != definition.Schema || digest(old.Scope) != digest(definition.Scope) {
				return ErrContractMismatch
			}
		}
		st.Definitions[key] = definition
		return nil
	})
	if e != nil {
		return nil, e
	}
	catalog.definitions[spec.ID] = p
	committed = true
	return p, nil
}
func (p *Pipeline[K, T]) describe() (string, string) { return p.spec.Name, p.spec.Description }
func (p *Pipeline[K, T]) retention() RetentionPolicy { return p.policy }
func (p *Pipeline[K, T]) matchesRanking(d storedDefinition) bool {
	return digest(p.policy.Lifecycle) == digest(d.Retention.Lifecycle) && p.spec.Revision == d.Revision && p.rankingPolicyID == d.RankingPolicyID && p.policy.Snapshots.Eviction == d.Retention.Snapshots.Eviction && p.policy.Snapshots.CostUnit == d.Retention.Snapshots.CostUnit && p.policy.Snapshots.Thinning == d.Retention.Snapshots.Thinning
}
func (p *Pipeline[K, T]) snapshotRank(s SnapshotInfo) float64 {
	if p.policy.Snapshots.Rank != nil {
		return p.policy.Snapshots.Rank(copyJSON(s))
	}
	return 0
}
func (p *Pipeline[K, T]) For(key K) (*Instance[K, T], error) {
	encoded, e := p.spec.Key.Encode(key)
	if e != nil || !validText(encoded) {
		return nil, ErrInvalidKey
	}
	decoded, e := p.spec.Key.Decode(encoded)
	if e != nil {
		return nil, ErrInvalidKey
	}
	canonical, e := p.spec.Key.Encode(decoded)
	if e != nil || canonical != encoded {
		return nil, ErrInvalidKey
	}
	return &Instance[K, T]{p, encoded, Address{p.catalog.options.Namespace, p.spec.ID, encoded}}, nil
}
func (i *Instance[K, T]) typedKey() (K, error)               { return i.pipeline.spec.Key.Decode(i.key) }
func (i *Instance[K, T]) Address() Address                   { return i.address }
func (p *Pipeline[K, T]) instance(a Address) *Instance[K, T] { return &Instance[K, T]{p, a.DataKey, a} }
func (p *Pipeline[K, T]) dispatch(st *storeState) []func() {
	jobs := []func(){}
	if st.Definitions[definitionKey(p.catalog.options.Namespace, p.spec.ID)].Revision != p.spec.Revision {
		return jobs
	}
	now := time.Now()
	for runID, run := range st.Runs {
		if run.Address.Namespace == p.catalog.options.Namespace && run.Address.PipelineID == p.spec.ID && (run.Outcome.Status == RunQueued || run.Outcome.Status == RunRunning) && run.Lease.Before(now) {
			id := runID
			jobs = append(jobs, func() {
				_ = p.catalog.options.Store.update(p.catalog.ctx, func(state *storeState) error {
					if r := state.Runs[id]; r != nil && (r.Outcome.Status == RunQueued || r.Outcome.Status == RunRunning) && r.Lease.Before(time.Now()) {
						r.Outcome.Status = RunInterrupted
						r.Outcome.FailureCode = "worker_lease_expired"
						r.UpdatedAt = time.Now()
						r.Fence++
					}
					return nil
				})
			})
		}
	}
	for id, proposal := range st.Proposals {
		if proposal.Address.Namespace != p.catalog.options.Namespace || proposal.Address.PipelineID != p.spec.ID {
			continue
		}
		if proposal.State.Status == Queued || proposal.State.Status == Reviewing && proposal.Lease.Before(now) {
			id := id
			jobs = append(jobs, func() { p.catalog.launch("proposal:"+string(id), func() { p.instanceForProposal(id) }) })
		}
	}
	return jobs
}
func (p *Pipeline[K, T]) instanceForProposal(id ProposalID) {
	var a Address
	_ = p.catalog.options.Store.read(p.catalog.ctx, func(st *storeState) error {
		if sp := st.Proposals[id]; sp != nil {
			a = sp.Address
		}
		return nil
	})
	if a.PipelineID != "" {
		p.instance(a).review(id)
	}
}
func hasOperation(ops []Operation, want Operation) bool {
	for _, op := range ops {
		if op == want {
			return true
		}
	}
	return false
}
func (i *Instance[K, T]) ensure(ctx context.Context) error {
	order, err := i.pipeline.budgetOrder(ctx)
	if err != nil {
		return err
	}
	return i.pipeline.catalog.admit(ctx, func(st *storeState) error {
		if instance := st.Instances[addressKey(i.address)]; instance != nil && st.Snapshots[instance.Head] != nil {
			return nil
		}
		instance := ensureInstance(st, i.address, i.pipeline.spec.Contract.ID())
		head := instance.Head
		if err := pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, i.pipeline.currentBudgetOrder(st, order)); err != nil {
			return err
		}
		if st.Snapshots[head] == nil {
			return ErrLimit
		}
		return nil
	})
}
func (i *Instance[K, T]) Acquire(ctx context.Context, o AcquireOptions) (*ReadView[T], error) {
	if e := i.pipeline.catalog.check(); e != nil {
		return nil, e
	}
	if e := validateSelection(o.Sources); e != nil {
		return nil, e
	}
	if o.Freshness == "" {
		o.Freshness = RequireCurrent
	}
	if o.Freshness != RequireCurrent && o.Freshness != AllowStale && o.Freshness != CachedOnly {
		return nil, ErrInvalidConfig
	}
	if e := i.ensure(ctx); e != nil {
		return nil, e
	}
	var run *Run
	var refreshErr error
	if len(i.pipeline.spec.Inputs) > 0 && o.Freshness != CachedOnly {
		readPin := ""
		if o.Freshness == RequireCurrent {
			c := i.pipeline.catalog
			c.mu.Lock()
			if c.closed {
				c.mu.Unlock()
				return nil, ErrClosed
			}
			readPin = newID()
			c.pins[readPin] = i.pipeline.policy.Pins.LeaseDuration
			c.mu.Unlock()
			defer c.dropPin(readPin)
		}
		run, refreshErr = i.refresh(ctx, RefreshOptions{Sources: o.Sources}, readPin)
		if refreshErr == nil && o.Freshness == RequireCurrent {
			out, e := run.Wait(ctx)
			if e != nil {
				return nil, e
			}
			if out.Status != RunSucceeded {
				return nil, fmt.Errorf("%w: refresh %s", ErrStale, out.FailureCode)
			}
			return i.OpenSnapshot(ctx, out.Snapshot)
		}
		if refreshErr != nil && o.Freshness == RequireCurrent {
			return nil, refreshErr
		}
	}
	view, e := newSelectedReadView(ctx, i.pipeline.catalog, i.address, i.pipeline.spec.Contract, i.pipeline.limits, i.pipeline.policy.Pins.LeaseDuration, Scope{}, func(st *storeState) (SnapshotID, error) {
		instance := st.Instances[addressKey(i.address)]
		if instance == nil {
			return "", ErrNotFound
		}
		id := instance.Heads[selectionKey(o.Sources)]
		if id == "" && !explicitSelection(o.Sources) {
			id = instance.Head
		}
		if len(i.pipeline.spec.Inputs) > 0 {
			if snap := st.Snapshots[id]; snap == nil || snap.Info.Revision == 0 {
				return "", ErrNotFound
			}
		}
		return id, nil
	})
	if e != nil {
		return nil, e
	}
	if run != nil {
		view.info.RefreshStatus, _ = run.Status(ctx)
	} else if refreshErr != nil {
		view.info.RefreshStatus = RunFailed
	}
	return view, nil
}
func (i *Instance[K, T]) OpenSnapshot(ctx context.Context, id SnapshotID) (*ReadView[T], error) {
	return newReadView(ctx, i.pipeline.catalog, i.address, id, i.pipeline.spec.Contract, i.pipeline.limits, i.pipeline.policy.Pins.LeaseDuration, Scope{})
}
func explicitSelection(s SourceSelection) bool {
	for _, selector := range s {
		if selector.Ref != "" || selector.Revision != "" {
			return true
		}
	}
	return false
}

func selectionKey(s SourceSelection) string {
	if s == nil {
		s = SourceSelection{}
	}
	return digest(s)
}
func validateSelection(s SourceSelection) error {
	for id, selector := range s {
		if !validText(id) || selector.Ref != "" && selector.Revision != "" {
			return ErrInvalidConfig
		}
	}
	return nil
}
func (i *Instance[K, T]) rawRecord(record Record[T]) (Record[json.RawMessage], error) {
	var out Record[json.RawMessage]
	if !validText(record.Key) || !validText(record.Title) {
		return out, ErrInvalidRecord
	}
	value, e := i.pipeline.spec.Contract.Encode(record.Value)
	if e != nil {
		return out, e
	}
	scope, e := narrowScope(i.pipeline.spec.Scope, record.Scope)
	if e != nil {
		return out, ErrForbidden
	}
	for _, source := range record.Sources {
		if !validText(source.URI) {
			return out, ErrInvalidRecord
		}
	}
	out = Record[json.RawMessage]{record.ID, record.Revision, record.Key, record.Title, record.Context, value, scope, copyJSON(record.Sources)}
	b, e := json.Marshal(out)
	if e != nil || len(b) > i.pipeline.limits.MaxRecordBytes {
		return out, ErrLimit
	}
	return out, nil
}
func (i *Instance[K, T]) rawProposal(proposal Proposal[T]) (Proposal[json.RawMessage], error) {
	out := Proposal[json.RawMessage]{RequestKey: proposal.RequestKey, Base: proposal.Base, Changes: []Change[json.RawMessage]{}}
	if !validText(proposal.RequestKey) {
		return out, ErrInvalidRecord
	}
	keys := map[string]bool{}
	for _, change := range proposal.Changes {
		ch := Change[json.RawMessage]{Kind: change.Kind, Key: change.Key, ExpectedRevision: change.ExpectedRevision, SourceRevision: change.SourceRevision}
		switch change.Kind {
		case Put:
			if change.Record == nil || change.SourceRevision != "" {
				return out, ErrInvalidRecord
			}
			r, e := i.rawRecord(*change.Record)
			if e != nil {
				return out, e
			}
			ch.Record = &r
			if ch.Key == "" {
				ch.Key = r.Key
			}
		case Delete:
			if !validText(ch.Key) || change.Record != nil || ch.SourceRevision != "" {
				return out, ErrInvalidRecord
			}
		case RetractSource:
			if ch.SourceRevision == "" || change.Record != nil {
				return out, ErrInvalidRecord
			}
		default:
			return out, ErrInvalidRecord
		}
		if ch.Kind != RetractSource {
			if keys[ch.Key] {
				return out, ErrInvalidRecord
			}
			keys[ch.Key] = true
		}
		out.Changes = append(out.Changes, ch)
	}
	b, e := json.Marshal(out)
	if e != nil || len(b) > i.pipeline.limits.MaxProposalBytes {
		return out, ErrLimit
	}
	return copyJSON(out), nil
}
func decodeRecord[T any](contract Contract[T], r Record[json.RawMessage]) (Record[T], error) {
	v, e := contract.Decode(r.Value)
	return Record[T]{r.ID, r.Revision, r.Key, r.Title, r.Context, v, copyJSON(r.Scope), copyJSON(r.Sources)}, e
}
func decodeProposal[T any](contract Contract[T], r Proposal[json.RawMessage]) (Proposal[T], error) {
	out := Proposal[T]{RequestKey: r.RequestKey, Base: r.Base}
	for _, ch := range r.Changes {
		change := Change[T]{Kind: ch.Kind, Key: ch.Key, ExpectedRevision: ch.ExpectedRevision, SourceRevision: ch.SourceRevision}
		if ch.Record != nil {
			record, e := decodeRecord(contract, *ch.Record)
			if e != nil {
				return out, e
			}
			change.Record = &record
		}
		out.Changes = append(out.Changes, change)
	}
	return out, nil
}
