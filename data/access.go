package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"regexp"
	"strings"
	"sync"
	"time"
)

var errAccessUnchanged = errors.New("data: unchanged access snapshot")

var toolName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,63}$`)

type accessCursor[T any] struct {
	view    *ReadView[T]
	expires time.Time
}
type Access[K, T any] struct {
	mu          sync.Mutex
	instance    *Instance[K, T]
	options     AccessOptions
	policy      AccessPolicy
	scope       Scope
	binding     string
	view        *ReadView[T]
	closed      bool
	tools       []agents.Tool
	cursors     map[string]accessCursor[T]
	own         map[ProposalID]bool
	ownFloor    uint64
	ownPin      string
	maintenance *Maintenance
}

func (i *Instance[K, T]) OpenAccess(ctx context.Context, o AccessOptions) (*Access[K, T], error) {
	if e := i.pipeline.catalog.check(); e != nil {
		return nil, e
	}
	policy, ok := i.pipeline.spec.Roles[o.Role]
	if !ok {
		return nil, ErrForbidden
	}
	scope, e := narrowScope(policy.Scope, o.Scope)
	if e != nil {
		return nil, e
	}
	if o.Consistency == "" {
		o.Consistency = Pinned
	}
	if o.Consistency != Pinned && o.Consistency != ReadYourWrites && o.Consistency != Latest {
		return nil, ErrInvalidConfig
	}
	if o.ToolPrefix == "" {
		o.ToolPrefix = "data"
	}
	for _, op := range policy.Operations {
		if !toolName.MatchString(o.ToolPrefix + "_" + string(op)) {
			return nil, ErrInvalidConfig
		}
	}
	o.Sources = copyJSON(o.Sources)
	o.Scope = copyJSON(o.Scope)
	a := &Access[K, T]{instance: i, options: o, policy: policy, scope: scope, binding: newID(), cursors: map[string]accessCursor[T]{}, own: map[ProposalID]bool{}}
	view, e := i.Acquire(ctx, AcquireOptions{o.Sources, o.Freshness})
	if e != nil {
		return nil, e
	}
	defer view.Close()
	id := view.Snapshot().ID
	a.view, e = a.open(ctx, id)
	if e != nil {
		return nil, e
	}
	if o.Consistency == ReadYourWrites {
		a.ownPin, e = i.pipeline.catalog.addPin(ctx, id, i.pipeline.policy.Pins.LeaseDuration, "read-your-writes:"+a.binding)
		if e != nil {
			_ = a.Close()
			return nil, e
		}
	}
	if e = a.buildTools(); e != nil {
		_ = a.Close()
		return nil, e
	}
	a.maintenance, e = i.Maintain(ctx, o.Sources)
	if e != nil {
		_ = a.Close()
		return nil, e
	}
	return a, nil
}
func (a *Access[K, T]) open(ctx context.Context, id SnapshotID) (*ReadView[T], error) {
	i := a.instance
	return newReadView(ctx, i.pipeline.catalog, i.address, id, i.pipeline.spec.Contract, i.pipeline.limits, i.pipeline.policy.Pins.LeaseDuration, a.scope)
}
func (a *Access[K, T]) Tools() []agents.Tool {
	out := make([]agents.Tool, len(a.tools))
	for j, t := range a.tools {
		t.InputSchema = copyJSON(t.InputSchema)
		out[j] = t
	}
	return out
}
func (a *Access[K, T]) ToolNames() []string {
	out := make([]string, 0, len(a.tools))
	for _, t := range a.tools {
		out = append(out, t.Name)
	}
	return out
}
func (a *Access[K, T]) Tool(op Operation) (agents.Tool, error) {
	for j, t := range a.tools {
		if t.Name == a.options.ToolPrefix+"_"+string(op) {
			return a.Tools()[j], nil
		}
	}
	return agents.Tool{}, ErrForbidden
}
func (a *Access[K, T]) Instructions() string {
	return fmt.Sprintf("Data tools for pipeline %q, role %q, read consistency %s: %s. Record keys are local to this dataset. Proposals are reviewed asynchronously; retain the returned proposal ID and check proposal_status. Use expected_revision from a read when updating or deleting. Revise changes_requested proposals using their proposal revision and a new request_key. Source references are claims for guard review. Only the host can approve conflicts.", a.instance.pipeline.spec.Name, a.options.Role, a.options.Consistency, strings.Join(a.ToolNames(), ", "))
}
func (a *Access[K, T]) check(ctx context.Context) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	if a.closed {
		return ErrClosed
	}
	return a.instance.pipeline.catalog.check()
}
func (a *Access[K, T]) updateView(ctx context.Context) error {
	if e := a.instance.trigger(ctx, a.options.Sources, TriggerEvent{ID: newID(), Kind: AccessEvent}, func(input Input[K, T]) bool { return input.Triggers.OnAccess }); e != nil {
		return e
	}
	if a.options.Consistency == Pinned {
		return nil
	}
	previous := a.view.Snapshot()
	i := a.instance
	v, e := newSelectedReadView(ctx, i.pipeline.catalog, i.address, i.pipeline.spec.Contract, i.pipeline.limits, i.pipeline.policy.Pins.LeaseDuration, a.scope, func(st *storeState) (SnapshotID, error) {
		id := previous.ID
		if a.options.Consistency == Latest {
			instance := st.Instances[addressKey(i.address)]
			if instance == nil {
				return "", ErrNotFound
			}
			id = instance.Heads[selectionKey(a.options.Sources)]
			if id == "" && !explicitSelection(a.options.Sources) {
				id = instance.Head
			}
			if id == "" {
				return "", ErrNotFound
			}
		} else if pin, ok := st.Pins[a.ownPin]; ok {
			if snapshot := st.Snapshots[pin.Snapshot]; snapshot != nil && snapshot.Info.Revision > a.ownFloor && snapshot.Info.Revision >= previous.Revision {
				id = snapshot.Info.ID
			}
		}
		if id == previous.ID {
			return "", errAccessUnchanged
		}
		return id, nil
	})
	if e == errAccessUnchanged {
		return nil
	}
	if e != nil {
		return e
	}
	old := a.view
	a.view = v
	_ = old.Close()
	return nil
}
func (a *Access[K, T]) Acquire(ctx context.Context) (*ReadView[T], error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if e := a.check(ctx); e != nil {
		return nil, e
	}
	if !hasOperation(a.policy.Operations, OpGet) && !hasOperation(a.policy.Operations, OpList) && !hasOperation(a.policy.Operations, OpExport) && !hasOperation(a.policy.Operations, OpSearch) {
		return nil, ErrForbidden
	}
	if e := a.updateView(ctx); e != nil {
		return nil, e
	}
	return a.open(ctx, a.view.Snapshot().ID)
}
func (a *Access[K, T]) Advance(ctx context.Context, o AcquireOptions) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if e := a.check(ctx); e != nil {
		return e
	}
	v, e := a.instance.Acquire(ctx, o)
	if e != nil {
		return e
	}
	defer v.Close()
	id := v.Snapshot().ID
	v, e = a.open(ctx, id)
	if e != nil {
		return e
	}
	var replacement *Maintenance
	if selectionKey(o.Sources) != selectionKey(a.options.Sources) {
		replacement, e = a.instance.Maintain(ctx, o.Sources)
		if e != nil {
			_ = v.Close()
			return e
		}
	}
	floor := a.ownFloor
	e = a.instance.pipeline.catalog.options.Store.read(ctx, func(st *storeState) error {
		for id := range a.own {
			if p := st.Proposals[id]; p != nil && p.State.Status == Published {
				if snapshot := st.Snapshots[p.State.PublishedSnapshot]; snapshot != nil && snapshot.Info.Revision > floor {
					floor = snapshot.Info.Revision
				}
			}
		}
		return nil
	})
	if e != nil {
		_ = v.Close()
		if replacement != nil {
			_ = replacement.Close()
		}
		return e
	}
	old := a.view
	a.view = v
	a.ownFloor = floor
	if replacement != nil {
		previous := a.maintenance
		a.maintenance = replacement
		if previous != nil {
			_ = previous.Close()
		}
	}
	a.options.Sources = copyJSON(o.Sources)
	a.options.Freshness = o.Freshness
	return old.Close()
}
func (a *Access[K, T]) Close() error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.closed = true
	view := a.view
	maintenance := a.maintenance
	cursors := a.cursors
	a.mu.Unlock()
	if a.ownPin != "" {
		_ = a.instance.pipeline.catalog.dropPin(a.ownPin)
	}
	if maintenance != nil {
		_ = maintenance.Close()
	}
	for _, cursor := range cursors {
		_ = cursor.view.Close()
	}
	if view != nil {
		return view.Close()
	}
	return nil
}
func (a *Access[K, T]) buildTools() error {
	for _, op := range operations {
		if !hasOperation(a.policy.Operations, op) {
			continue
		}
		schema := toolSchema(op, a.instance.pipeline.spec.Contract.Schema(), a.instance.pipeline.limits.MaxPageSize)
		compiled, e := compileSchema(schema)
		if e != nil {
			return e
		}
		operation := op
		tool := agents.Tool{Name: a.options.ToolPrefix + "_" + string(op), Description: "Data pipeline " + string(op) + " for " + a.instance.pipeline.spec.Name, InputSchema: schema}
		tool.Execute = func(ctx context.Context, input json.RawMessage) (any, error) {
			return a.execute(ctx, operation, compiled, input)
		}
		a.tools = append(a.tools, tool)
	}
	return nil
}
func (a *Access[K, T]) execute(ctx context.Context, op Operation, schema *jsonschema.Schema, input json.RawMessage) (any, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if e := a.check(ctx); e != nil {
		return nil, e
	}
	if len(input) > a.instance.pipeline.limits.MaxProposalBytes {
		return nil, ErrLimit
	}
	value, e := jsonschema.UnmarshalJSON(bytes.NewReader(input))
	if e != nil || schema.Validate(value) != nil {
		return nil, ErrInvalidRecord
	}
	if !hasOperation(a.policy.Operations, op) {
		return nil, ErrForbidden
	}
	for cursor, lease := range a.cursors {
		if lease.expires.Before(time.Now()) {
			_ = lease.view.Close()
			delete(a.cursors, cursor)
		}
	}
	switch op {
	case OpGet:
		var args struct {
			Key string `json:"key"`
		}
		_ = json.Unmarshal(input, &args)
		if e = a.updateView(ctx); e != nil {
			return nil, e
		}
		r, e := a.view.Get(ctx, args.Key)
		if e != nil {
			return nil, e
		}
		return encodeRecord(a.instance.pipeline.spec.Contract, r)
	case OpList, OpSearch:
		var q Query
		_ = json.Unmarshal(input, &q)
		if q.Cursor != "" {
			lease, ok := a.cursors[strings.Split(q.Cursor, ".")[0]]
			if !ok {
				return nil, ErrCursorExpired
			}
			page, e := lease.view.List(ctx, q)
			return page, e
		}
		if e = a.updateView(ctx); e != nil {
			return nil, e
		}
		if len(a.cursors) >= a.instance.pipeline.limits.MaxCursorPins {
			return nil, ErrLimit
		}
		view, e := a.open(ctx, a.view.Snapshot().ID)
		if e != nil {
			return nil, e
		}
		page, e := view.List(ctx, q)
		if e == nil && page.NextCursor != "" {
			if e = view.cursorLease(ctx); e != nil {
				_ = view.Close()
				return nil, e
			}
			a.cursors[view.pin] = accessCursor[T]{view, view.cursorExpiry}
		} else {
			_ = view.Close()
		}
		return page, e
	case OpExport:
		var q Query
		_ = json.Unmarshal(input, &q)
		if e = a.updateView(ctx); e != nil {
			return nil, e
		}
		records := []Record[json.RawMessage]{}
		size := 2
		if size > a.instance.pipeline.limits.MaxExportBytes {
			return nil, ErrLimit
		}
		e = a.view.Export(ctx, q, func(r Record[T]) error {
			wire, e := encodeRecord(a.instance.pipeline.spec.Contract, r)
			if e != nil {
				return e
			}
			b, e := json.Marshal(wire)
			if e != nil {
				return e
			}
			size += len(b)
			if len(records) > 0 {
				size++
			}
			if size > a.instance.pipeline.limits.MaxExportBytes {
				return ErrLimit
			}
			records = append(records, wire)
			return nil
		})
		if e != nil {
			return nil, e
		}
		return records, nil
	case OpPropose:
		var raw Proposal[json.RawMessage]
		if json.Unmarshal(input, &raw) != nil {
			return nil, ErrInvalidRecord
		}
		p, e := decodeProposal(a.instance.pipeline.spec.Contract, raw)
		if e != nil {
			return nil, e
		}
		if e = a.updateView(ctx); e != nil {
			return nil, e
		}
		p.Base = a.view.Snapshot().ID
		// Retries keep the host-stamped original base after read-own-writes advances.
		_ = a.instance.pipeline.catalog.options.Store.read(ctx, func(st *storeState) error {
			if id := st.Requests[addressKey(a.instance.address)+":proposal:"+p.RequestKey]; id != "" {
				if old := st.Proposals[ProposalID(id)]; old != nil && old.Authority != nil && old.Authority.Binding == a.binding {
					p.Base = old.Receipts[p.RequestKey].Base
				} else if decision, ok := st.Decisions[ProposalID(id)]; ok && a.own[ProposalID(id)] {
					p.Base = decision.Receipts[p.RequestKey].Base
				}
			}
			return nil
		})
		receipt, e := a.instance.submit(ctx, p, Origin{Principal: a.options.Principal, Role: a.options.Role}, &storedAuthority{Binding: a.binding, Scope: a.scope, Writes: a.policy.Writes, Selector: selectionKey(a.options.Sources)}, nil)
		if e == nil {
			a.own[receipt.ID] = true
		}
		return receipt, e
	case OpProposalStatus:
		var args struct {
			ID ProposalID `json:"proposal_id"`
		}
		_ = json.Unmarshal(input, &args)
		if e = a.proposalAllowed(ctx, args.ID); e != nil {
			return nil, e
		}
		state, e := a.instance.Proposal(ctx, args.ID)
		if e != nil {
			return nil, e
		}
		raw, e := encodeProposal(a.instance.pipeline.spec.Contract, state.Proposal)
		if e != nil {
			return nil, e
		}
		return ProposalState[json.RawMessage]{state.Submission, raw, state.Status, state.Decision, state.PublishedSnapshot, state.CreatedAt, state.UpdatedAt, state.FailureCode, state.HistoryPruned}, nil
	case OpReviseProposal:
		var args struct {
			ID         ProposalID                `json:"proposal_id"`
			Expected   uint64                    `json:"expected_revision"`
			RequestKey string                    `json:"request_key"`
			Changes    []Change[json.RawMessage] `json:"changes"`
		}
		if json.Unmarshal(input, &args) != nil {
			return nil, ErrInvalidRecord
		}
		replacement, e := decodeProposal(a.instance.pipeline.spec.Contract, Proposal[json.RawMessage]{RequestKey: args.RequestKey, Changes: args.Changes})
		if e != nil {
			return nil, e
		}
		if e = a.proposalAllowed(ctx, args.ID); e != nil {
			return nil, e
		}
		if !a.own[args.ID] {
			return nil, ErrForbidden
		}
		if e = a.updateView(ctx); e != nil {
			return nil, e
		}
		replacement.Base = a.view.Snapshot().ID
		return a.instance.revise(ctx, args.ID, args.Expected, replacement, a.binding)
	}
	return nil, ErrForbidden
}
func (a *Access[K, T]) proposalAllowed(ctx context.Context, id ProposalID) error {
	return a.instance.pipeline.catalog.options.Store.read(ctx, func(st *storeState) error {
		p := st.Proposals[id]
		if p == nil {
			if d, ok := st.Decisions[id]; ok && d.Address == a.instance.address && a.own[id] {
				return nil
			}
			return ErrNotFound
		}
		if p.Address != a.instance.address {
			return ErrNotFound
		}
		if p.Authority != nil && p.Authority.Binding == a.binding {
			return nil
		}
		if !hasOperation(a.policy.Operations, OpGet) {
			return ErrForbidden
		}
		for _, ch := range p.State.Proposal.Changes {
			if ch.Record != nil && !scopeAllows(a.scope, ch.Record.Scope) {
				return ErrForbidden
			}
			if ch.Record == nil {
				return ErrForbidden
			}
		}
		return nil
	})
}
