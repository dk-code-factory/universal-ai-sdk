package data

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"time"
)

func (i *Instance[K, T]) Submit(ctx context.Context, proposal Proposal[T]) (Submission, error) {
	return i.submit(ctx, proposal, Origin{}, nil, nil)
}

type buildPublication struct {
	RebuildCost   *RebuildCost
	Contributions contributions
	Fence         uint64
	Owner         string
	Manifest      SourceManifest
	BuildKey      string
	Selector      string
	Generation    uint64
	Run           RunID
}

func (i *Instance[K, T]) submit(ctx context.Context, proposal Proposal[T], origin Origin, authority *storedAuthority, build *buildPublication) (Submission, error) {
	var receipt Submission
	if e := i.pipeline.catalog.check(); e != nil {
		return receipt, e
	}
	raw, e := i.rawProposal(proposal)
	if e != nil {
		return receipt, e
	}
	c := i.pipeline.catalog
	order, e := i.pipeline.budgetOrder(ctx)
	if e != nil {
		return Submission{}, e
	}
	e = c.admit(ctx, func(st *storeState) error {
		if st.Definitions[definitionKey(i.address.Namespace, i.address.PipelineID)].Revision != i.pipeline.spec.Revision {
			return ErrContractMismatch
		}
		instance := ensureInstance(st, i.address, i.pipeline.spec.Contract.ID())
		if raw.Base == "" {
			raw.Base = instance.Head
			request := addressKey(i.address) + ":proposal:" + raw.RequestKey
			if old := st.Proposals[ProposalID(st.Requests[request])]; old != nil {
				raw.Base = old.Receipts[raw.RequestKey].Base
			} else if decision, ok := st.Decisions[ProposalID(st.Requests[request])]; ok {
				raw.Base = decision.Receipts[raw.RequestKey].Base
			}
		}
		hash := digest([]any{raw, origin, authority})
		request := addressKey(i.address) + ":proposal:" + raw.RequestKey
		if id := st.Requests[request]; id != "" {
			old := st.Proposals[ProposalID(id)]
			if old == nil {
				decision, ok := st.Decisions[ProposalID(id)]
				if !ok || decision.Receipts[raw.RequestKey].Digest != hash {
					return ErrConflict
				}
				receipt = decision.Receipts[raw.RequestKey].Submission
				return nil
			}
			if old.Receipts[raw.RequestKey].Digest != hash {
				return ErrConflict
			}
			receipt = old.Receipts[raw.RequestKey].Submission
			return nil
		}
		base := st.Snapshots[raw.Base]
		if base == nil || base.Info.Address != i.address {
			return ErrNotFound
		}

		if pendingProposalCount(st, i.address) >= i.pipeline.limits.MaxPendingProposals {
			return ErrBusy
		}
		validation := &storedProposal{Authority: authority, Origin: origin}
		if build != nil {
			validation.Contributions = build.Contributions
			validation.Manifest = &build.Manifest
		}
		if e := validateChanges(st, base, raw, validation); e != nil {
			return e
		}
		now := time.Now().UTC()
		receipt = Submission{ID: ProposalID(newID()), Revision: 1, RunID: origin.RunID}
		p := &storedProposal{DefinitionRevision: i.pipeline.spec.Revision, State: ProposalState[json.RawMessage]{Submission: receipt, Proposal: raw, Status: Queued, CreatedAt: now, UpdatedAt: now}, Address: i.address, Owner: c.owner, Origin: origin, Authority: copyJSON(authority), Digest: hash, Receipts: map[string]storedReceipt{raw.RequestKey: {Digest: hash, Submission: receipt, Base: raw.Base}}}
		if authority != nil {
			p.TargetSelector = authority.Selector
		} else if raw.Base != instance.Head {
			selectors := []string{}
			for selector, head := range instance.Heads {
				if head == raw.Base {
					selectors = append(selectors, selector)
				}
			}
			sort.Strings(selectors)
			if len(selectors) > 0 {
				p.TargetSelector = selectors[0]
			}
		}
		if build != nil {
			if e := validateRunFence(st, build); e != nil {
				return e
			}
			p.RebuildCost = copyJSON(build.RebuildCost)
			st.Runs[build.Run].RebuildCost = nil // Measurement ownership moves to the pending proposal.
			p.Contributions = copyJSON(build.Contributions)
			p.RunFence = build.Fence
			p.RunOwner = build.Owner
			manifest := copyJSON(build.Manifest)
			p.Manifest = &manifest
			p.BuildKey = build.BuildKey
			p.Selector = build.Selector
			p.Generation = build.Generation
		}
		st.Proposals[receipt.ID] = p
		st.Requests[request] = string(receipt.ID)
		return pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, order)
	})
	if e != nil {
		return Submission{}, e
	}
	c.launch("proposal:"+string(receipt.ID), func() { i.review(receipt.ID) })
	return receipt, nil
}
func proposalTerminal(s ProposalStatus) bool { return s != Queued && s != Reviewing }
func pendingProposalCount(st *storeState, address Address) int {
	count := 0
	for _, proposal := range st.Proposals {
		if proposal.Address.Namespace == address.Namespace && proposal.Address.PipelineID == address.PipelineID && pendingProposal(proposal.State.Status) {
			count++
		}
	}
	return count
}
func pendingProposal(s ProposalStatus) bool {
	return s == Queued || s == Reviewing || s == ChangesRequested || s == Conflicted
}
func validateChanges(st *storeState, base *storedSnapshot, p Proposal[json.RawMessage], stored *storedProposal) error {
	authority := stored.Authority
	records := copyJSON(base.Records)
	supports := recordContributions(st, base)
	for _, change := range p.Changes {
		if change.Kind == RetractSource {
			if authority != nil && !authority.Writes.AllowDelete {
				return ErrForbidden
			}
			if st.Sources[change.SourceRevision].ID == "" {
				return ErrNotFound
			}
			for _, r := range records {
				if (sourceSupported(r, change.SourceRevision, st) || contributionSupports(supports[r.Key], change.SourceRevision)) && authority != nil && !scopeAllows(authority.Scope, r.Scope) {
					return ErrForbidden
				}
			}
			if err := applyChange(st, records, supports, change, stored); err != nil {
				return err
			}
			continue
		}
		old, exists := records[change.Key]
		if exists {
			if old.Revision != change.ExpectedRevision {
				return ErrConflict
			}
			if authority != nil && (!scopeAllows(authority.Scope, old.Scope) || change.Kind == Delete && !authority.Writes.AllowDelete || change.Kind == Put && !authority.Writes.AllowUpdate) {
				return ErrForbidden
			}
		} else {
			if change.Kind != Put || change.ExpectedRevision != 0 {
				return ErrConflict
			}
			if authority != nil && !authority.Writes.AllowCreate {
				return ErrForbidden
			}
		}
		if change.Kind == Put {
			r := change.Record
			if r == nil {
				return ErrInvalidRecord
			}
			if authority != nil && (!scopeAllows(authority.Scope, r.Scope) || authority.Writes.RequireSources && len(r.Sources) == 0) {
				return ErrForbidden
			}
			if r.Key != change.Key {
				if _, ok := records[r.Key]; ok {
					return ErrConflict
				}
			}
			if exists && r.ID != "" && r.ID != old.ID || !exists && r.ID != "" {
				return ErrInvalidRecord
			}
		}
		if err := applyChange(st, records, supports, change, stored); err != nil {
			return err
		}
	}
	return nil
}
func sourceSupported(r Record[json.RawMessage], id SourceRevisionID, st *storeState) bool {
	source := st.Sources[id]
	for _, ref := range r.Sources {
		if ref.Revision == string(id) || ref.URI == source.URI && ref.Revision == source.Digest {
			return true
		}
	}
	return false
}
func (i *Instance[K, T]) Proposal(ctx context.Context, id ProposalID) (ProposalState[T], error) {
	var out ProposalState[T]
	var raw ProposalState[json.RawMessage]
	e := i.pipeline.catalog.options.Store.read(ctx, func(st *storeState) error {
		p := st.Proposals[id]
		if p == nil {
			d, ok := st.Decisions[id]
			if !ok || d.Address != i.address {
				return ErrNotFound
			}
			raw = ProposalState[json.RawMessage]{Submission: d.Submission, Status: d.State, Decision: copyJSON(d.Decision), PublishedSnapshot: d.Snapshot, CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt, FailureCode: d.FailureCode, HistoryPruned: true}
			return nil
		}
		if p.Address != i.address {
			return ErrNotFound
		}
		raw = copyJSON(p.State)
		return nil
	})
	if e != nil {
		return out, e
	}
	proposal, e := decodeProposal(i.pipeline.spec.Contract, raw.Proposal)
	if e != nil {
		return out, e
	}
	out = ProposalState[T]{raw.Submission, proposal, raw.Status, raw.Decision, raw.PublishedSnapshot, raw.CreatedAt, raw.UpdatedAt, raw.FailureCode, raw.HistoryPruned}
	return out, nil
}
func (i *Instance[K, T]) WaitProposal(ctx context.Context, id ProposalID) (ProposalState[T], error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		state, e := i.Proposal(ctx, id)
		if e != nil {
			return state, e
		}
		if proposalTerminal(state.Status) {
			return state, nil
		}
		select {
		case <-ctx.Done():
			return state, ctx.Err()
		case <-ticker.C:
		}
	}
}
func (i *Instance[K, T]) ReviseProposal(ctx context.Context, id ProposalID, expectedRevision uint64, replacement Proposal[T]) (Submission, error) {
	return i.revise(ctx, id, expectedRevision, replacement, "")
}
func (i *Instance[K, T]) revise(ctx context.Context, id ProposalID, expectedRevision uint64, replacement Proposal[T], binding string, builds ...*buildPublication) (Submission, error) {
	var receipt Submission
	if e := i.pipeline.catalog.check(); e != nil {
		return receipt, e
	}
	raw, e := i.rawProposal(replacement)
	if e != nil {
		return receipt, e
	}
	c := i.pipeline.catalog
	order, e := i.pipeline.budgetOrder(ctx)
	if e != nil {
		return Submission{}, e
	}
	e = c.admit(ctx, func(st *storeState) error {
		p := st.Proposals[id]
		if p == nil {
			decision, ok := st.Decisions[id]
			if !ok || decision.Address != i.address {
				return ErrNotFound
			}
			if binding != "" && (decision.Authority == nil || decision.Authority.Binding != binding) {
				return ErrForbidden
			}
			prior, ok := decision.Receipts[raw.RequestKey]
			if !ok {
				return ErrNotFound
			}
			if raw.Base == "" || binding != "" {
				raw.Base = prior.Base
			}
			if prior.ExpectedRevision != expectedRevision || prior.Digest != digest([]any{raw, decision.Origin, decision.Authority}) {
				return ErrConflict
			}
			receipt = prior.Submission
			return nil
		}
		if p.Address != i.address {
			return ErrNotFound
		}
		if binding != "" && (p.Authority == nil || p.Authority.Binding != binding) {
			return ErrForbidden
		}
		if prior, ok := p.Receipts[raw.RequestKey]; ok && (raw.Base == "" || binding != "") {
			raw.Base = prior.Base
		} else if raw.Base == "" {
			raw.Base = proposalHead(st.Instances[addressKey(i.address)], p)
		}
		hash := digest([]any{raw, p.Origin, p.Authority})
		if prior, ok := p.Receipts[raw.RequestKey]; ok {
			if prior.Digest != hash || prior.ExpectedRevision != expectedRevision {
				return ErrConflict
			}
			receipt = prior.Submission
			return nil
		}

		if p.State.Submission.Revision != expectedRevision {
			return ErrConflict
		}
		if p.State.Status != ChangesRequested && p.State.Status != Conflicted && p.State.Status != Rejected {
			return ErrConflict
		}
		if !pendingProposal(p.State.Status) && pendingProposalCount(st, i.address) >= i.pipeline.limits.MaxPendingProposals {
			return ErrBusy
		}
		if raw.Base == "" {
			raw.Base = proposalHead(st.Instances[addressKey(i.address)], p)
		}
		base := st.Snapshots[raw.Base]
		if base == nil || base.Info.Address != i.address {
			return ErrNotFound
		}
		validation := *p
		validation.State.Proposal = raw
		if len(builds) > 0 {
			validation.Contributions = builds[0].Contributions
			validation.Manifest = &builds[0].Manifest
		} else {
			validation.Contributions = replacementContributions(st, base, validation)
		}
		if e := validateChanges(st, base, raw, &validation); e != nil {
			return e
		}
		request := addressKey(i.address) + ":proposal:" + raw.RequestKey
		if existing := st.Requests[request]; existing != "" && existing != string(id) {
			return ErrConflict
		}
		if len(builds) > 0 {
			p.RebuildCost = copyJSON(builds[0].RebuildCost)
			if e := validateRunFence(st, builds[0]); e != nil {
				return e
			}
		} else {
			p.RunFence = 0
			p.RunOwner = ""
			p.RebuildCost = nil
		}
		p.Contributions = copyJSON(validation.Contributions)
		p.State.Submission.Revision++
		p.State.Proposal = raw
		p.State.Status = Queued
		p.State.Decision = ReviewDecision{}
		p.State.FailureCode = ""
		p.State.UpdatedAt = time.Now().UTC()
		p.Owner = c.owner
		p.Fence++
		p.Grants = nil
		p.Digest = digest([]any{raw, p.Origin, p.Authority})
		p.Receipts[raw.RequestKey] = storedReceipt{Digest: hash, Submission: p.State.Submission, Base: raw.Base, ExpectedRevision: expectedRevision}
		st.Requests[request] = string(id)
		receipt = p.State.Submission
		return pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, order)
	})
	if e != nil {
		return Submission{}, e
	}
	c.launch("proposal:"+string(id), func() { i.review(id) })
	return receipt, nil
}
func (i *Instance[K, T]) CancelProposal(ctx context.Context, id ProposalID) error {
	// Cancellation remains available if the callback or rank read fails.
	order, _ := i.pipeline.terminalBudgetOrder(ctx)
	apply := func(compact bool) error {
		return i.pipeline.catalog.options.Store.update(ctx, func(st *storeState) error {
			p := st.Proposals[id]
			if p == nil || p.Address != i.address {
				return ErrNotFound
			}
			if p.State.Status == Published {
				return ErrConflict
			}
			p.Fence++
			return retainProposalOutcome(st, id, Cancelled, p.State.Decision, p.State.FailureCode, i.pipeline.policy.Budget.MaxBytes, compact, order)
		})
	}
	err := apply(false)
	if errors.Is(err, ErrLimit) {
		err = apply(true)
	}
	return err
}
func (i *Instance[K, T]) Approve(ctx context.Context, a Approval) (OverrideGrant, error) {
	var grant OverrideGrant
	if err := i.pipeline.catalog.check(); err != nil {
		return grant, err
	}
	if !validText(a.RequestKey) || !validText(a.Actor) || !validText(a.Reason) || len(a.Conflicts) == 0 || !a.ExpiresAt.After(time.Now()) {
		return grant, ErrInvalidConfig
	}
	a = copyJSON(a)
	c := i.pipeline.catalog
	order, e := i.pipeline.budgetOrder(ctx)
	if e != nil {
		return OverrideGrant{}, e
	}
	e = c.admit(ctx, func(st *storeState) error {
		p := st.Proposals[a.ProposalID]
		if p == nil || p.Address != i.address {
			return ErrNotFound
		}
		for _, old := range p.Grants {
			if old.RequestKey == a.RequestKey {
				if !reflect.DeepEqual(old.Approval, a) {
					return ErrConflict
				}
				grant = copyJSON(old)
				return nil
			}
		}
		if p.State.Status != Conflicted || p.State.Submission.Revision != a.ProposalRevision {
			return ErrConflict
		}
		seen := map[string]bool{}
		for _, ref := range a.Conflicts {
			found := false
			for _, conflict := range p.State.Decision.Conflicts {
				if ref.ID == conflict.ID && reflect.DeepEqual(ref.Records, conflict.Records) {
					found = true
					break
				}
			}
			if !found || seen[ref.ID] {
				return ErrConflict
			}
			seen[ref.ID] = true
		}
		grant = OverrideGrant{a, GrantID(newID()), p.Digest}
		p.Grants = append(p.Grants, grant)
		p.RunFence = 0
		p.RunOwner = ""
		p.State.Status = Queued
		p.State.UpdatedAt = time.Now().UTC()
		p.Owner = c.owner
		p.Fence++
		return pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, order)
	})
	if e != nil {
		return OverrideGrant{}, e
	}
	i.pipeline.catalog.launch("proposal:"+string(a.ProposalID), func() { i.review(a.ProposalID) })
	return grant, nil
}
func validGrants(p *storedProposal, current *storedSnapshot) []OverrideGrant {
	valid := []OverrideGrant{}
	for _, g := range p.Grants {
		if g.ProposalRevision != p.State.Submission.Revision || g.ProposalDigest != p.Digest || !g.ExpiresAt.After(time.Now()) {
			continue
		}
		ok := true
		for _, ref := range g.Conflicts {
			for _, record := range ref.Records {
				found := false
				for _, r := range current.Records {
					if r.ID == record.ID && r.Revision == record.Revision {
						found = true
						break
					}
				}
				if !found {
					ok = false
				}
			}
		}
		if ok {
			valid = append(valid, copyJSON(g))
		}
	}
	return valid
}
func conflictsGranted(conflicts []Conflict, grants []OverrideGrant) bool {
	if len(conflicts) == 0 {
		return false
	}
	for _, conflict := range conflicts {
		found := false
		for _, grant := range grants {
			for _, ref := range grant.Conflicts {
				if ref.ID == conflict.ID && reflect.DeepEqual(ref.Records, conflict.Records) {
					found = true
				}
			}
		}
		if !found {
			return false
		}
	}
	return true
}
func (i *Instance[K, T]) review(id ProposalID) {
	c := i.pipeline.catalog
	ctx, cancel := context.WithTimeout(c.ctx, i.pipeline.limits.MaxRunDuration)
	defer cancel()
	var p storedProposal
	claimed := false
	e := c.options.Store.update(ctx, func(st *storeState) error {
		sp := st.Proposals[id]
		if sp == nil || sp.Address != i.address {
			return ErrNotFound
		}
		if sp.State.Status == Reviewing && sp.Lease.Before(time.Now()) {
			sp.State.Status = Interrupted
			sp.State.FailureCode = "worker_lease_expired"
			sp.Fence++
			sp.State.UpdatedAt = time.Now()
			return nil
		}
		if sp.State.Status != Queued {
			return nil
		}
		if sp.DefinitionRevision != i.pipeline.spec.Revision {
			sp.State.Status = Interrupted
			sp.State.FailureCode = "definition_changed"
			sp.Fence++
			return nil
		}
		sp.State.Status = Reviewing
		sp.Owner = c.owner
		sp.Fence++
		sp.Lease = time.Now().Add(60 * time.Second)
		sp.State.UpdatedAt = time.Now()
		p = copyJSON(*sp)
		claimed = true
		return nil
	})
	if e != nil || !claimed {
		return
	}
	defer func() {
		if recover() != nil {
			i.finishProposal(id, p.Fence, Failed, ReviewDecision{}, "callback_panic", p.RebuildCost)
		}
	}()
	if p.RebuildCost == nil {
		p.RebuildCost = &RebuildCost{Version: RebuildCostVersion, DefinitionRevision: p.DefinitionRevision, Base: p.State.Proposal.Base, ObservedAt: p.State.CreatedAt}
	}
	base := p.State.Proposal.Base
	for attempt := 0; attempt <= i.pipeline.limits.MaxRevalidations; attempt++ {
		view, e := i.OpenSnapshot(ctx, base)
		if e != nil {
			i.finishProposal(id, p.Fence, Failed, ReviewDecision{}, "base_unavailable", p.RebuildCost)
			return
		}
		defer view.Close()
		var current storedSnapshot
		e = c.options.Store.read(ctx, func(st *storeState) error {
			snapshot := st.Snapshots[base]
			if snapshot == nil {
				return ErrNotFound
			}
			current = copyJSON(*snapshot)
			p.Grants = validGrants(&p, snapshot)
			return nil
		})
		if e != nil {
			_ = view.Close()
			i.finishProposal(id, p.Fence, Failed, ReviewDecision{}, "base_unavailable", p.RebuildCost)
			return
		}
		proposal, e := decodeProposal(i.pipeline.spec.Contract, p.State.Proposal)
		if e != nil {
			_ = view.Close()
			i.finishProposal(id, p.Fence, Failed, ReviewDecision{}, "contract_invalid", p.RebuildCost)
			return
		}
		proposal.Base = base
		key, e := i.typedKey()
		if e != nil {
			_ = view.Close()
			i.finishProposal(id, p.Fence, Failed, ReviewDecision{}, "key_invalid", p.RebuildCost)
			return
		}
		request := ReviewRequest[K, T]{Key: key, Proposal: proposal, Current: view, Origin: p.Origin, Grants: copyJSON(p.Grants)}
		decision, e := measureRebuildWork(ctx, p.RebuildCost, "review", func(workCtx context.Context) (ReviewDecision, error) {
			return i.pipeline.spec.Guard.Review(workCtx, request)
		})
		if e == nil {
			e = validateDecision(decision, len(proposal.Changes))
			if encoded, err := json.Marshal(decision); err != nil || len(encoded) > i.pipeline.limits.MaxProposalBytes {
				e = ErrLimit
			}
		}
		if e != nil {
			_ = view.Close()
			status := Failed
			code := "guard_failed"
			if ctx.Err() != nil {
				status = Interrupted
				code = "review_interrupted"
			}
			i.finishProposal(id, p.Fence, status, ReviewDecision{}, code, p.RebuildCost)
			return
		}
		decision = copyJSON(decision)
		if decision.Kind == ReportConflict && !conflictsGranted(decision.Conflicts, p.Grants) && i.pipeline.spec.Resolver != nil {
			resolution, err := measureRebuildWork(ctx, p.RebuildCost, "resolve", func(workCtx context.Context) (Resolution[T], error) {
				return i.pipeline.spec.Resolver.Resolve(workCtx, request, copyJSON(decision.Conflicts))
			})
			if err != nil {
				_ = view.Close()
				i.finishProposal(id, p.Fence, Failed, decision, "resolver_failed", p.RebuildCost)
				return
			}
			switch resolution.Kind {
			case KeepExisting:
				decision = ReviewDecision{Kind: Reject, Reason: resolution.Reason}
			case UseProposed:
				decision = ReviewDecision{Kind: Accept, Reason: resolution.Reason}
			case ReplaceProposal:
				if resolution.Proposal == nil {
					_ = view.Close()
					i.finishProposal(id, p.Fence, Failed, decision, "resolver_invalid", p.RebuildCost)
					return
				}
				raw, err := i.rawProposal(*resolution.Proposal)
				if err != nil {
					_ = view.Close()
					i.finishProposal(id, p.Fence, Failed, decision, "replacement_invalid", p.RebuildCost)
					return
				}
				p.State.Proposal = raw
				p.State.Proposal.Base = base
				p.Grants = nil
				p.Digest = digest([]any{p.State.Proposal, p.Origin, p.Authority})
				order, err := i.pipeline.budgetOrder(ctx)
				if err != nil {
					_ = view.Close()
					i.finishProposal(id, p.Fence, Failed, decision, "replacement_invalid", p.RebuildCost)
					return
				}
				e = c.options.Store.update(ctx, func(st *storeState) error {
					live := st.Proposals[id]
					if live == nil || live.Fence != p.Fence || live.Owner != c.owner || live.State.Status != Reviewing {
						return ErrInterrupted
					}
					if err := validateChanges(st, &current, p.State.Proposal, &p); err != nil {
						return err
					}
					p.Contributions = replacementContributions(st, &current, p)
					live.Contributions = copyJSON(p.Contributions)
					live.State.Proposal = copyJSON(p.State.Proposal)
					live.State.Submission.Revision++
					live.Digest = p.Digest
					live.Grants = nil
					p.State.Submission = live.State.Submission
					return pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, order)
				})
				if e != nil {
					_ = view.Close()
					code := "replacement_invalid"
					if errors.Is(e, ErrLimit) {
						code = "retention_budget"
					}
					i.finishProposal(id, p.Fence, Failed, decision, code, p.RebuildCost)
					return
				}
				_ = view.Close()
				continue
			case Unresolved:
			default:
				_ = view.Close()
				i.finishProposal(id, p.Fence, Failed, decision, "resolver_invalid", p.RebuildCost)
				return
			}
		}
		_ = view.Close()
		if decision.Kind == ReportConflict && conflictsGranted(decision.Conflicts, p.Grants) {
			decision.Kind = Accept
		}
		if decision.Kind != Accept {
			status := Rejected
			switch decision.Kind {
			case RequestChanges:
				status = ChangesRequested
			case ReportConflict:
				status = Conflicted
			}
			i.finishProposal(id, p.Fence, status, decision, "", p.RebuildCost)
			return
		}
		var next SnapshotID
		var published SnapshotID
		order, err := i.pipeline.budgetOrder(ctx)
		if err != nil {
			i.finishProposal(id, p.Fence, Failed, decision, "budget_read_failed", p.RebuildCost)
			return
		}
		e = c.options.Store.update(ctx, func(st *storeState) error {
			live := st.Proposals[id]
			if live == nil || live.Fence != p.Fence || live.Owner != c.owner || live.State.Status != Reviewing || live.Lease.Before(time.Now()) {
				return ErrInterrupted
			}
			if live.RunFence > 0 {
				run := st.Runs[live.Origin.RunID]
				if run == nil || run.Fence != live.RunFence || run.Owner != live.RunOwner || run.Outcome.Status != RunRunning || !run.Lease.After(time.Now()) {
					return ErrInterrupted
				}
			}
			instance := st.Instances[addressKey(i.address)]
			if st.Definitions[definitionKey(i.address.Namespace, i.address.PipelineID)].Revision != i.pipeline.spec.Revision {
				return ErrInterrupted
			}
			targetHead := proposalHead(instance, live)
			historical := false
			if live.BuildKey != "" {
				run := st.Runs[live.Origin.RunID]
				selectors := []string{}
				for selector, generation := range run.Targets {
					if instance.Desired[selector] == generation {
						selectors = append(selectors, selector)
					}
				}
				sort.Strings(selectors)
				historical = len(selectors) == 0
				var overlay string
				for index, selector := range selectors {
					head := instance.Heads[selector]
					if head == "" {
						head = instance.Head
					}
					state := hostState(st.Snapshots[head])
					if index > 0 && state != overlay {
						return ErrConflict
					}
					overlay = state
					if index == 0 || selector == live.Selector {
						targetHead = head
					}
				}
				if !historical && instance.Desired[live.Selector] != run.Targets[live.Selector] && overlay == hostState(&current) {
					// An alias may still request this exact source version after the
					// original selector has moved to a newer source generation.
					targetHead = base
				}
			}
			if targetHead != base && !historical {
				next = targetHead
				return ErrStale
			}
			if e := validateChanges(st, &current, p.State.Proposal, &p); e != nil {
				return e
			}
			if len(p.Grants) > 0 && len(validGrants(live, &current)) != len(p.Grants) {
				return ErrConflict
			}
			records, supports, e := applyChanges(st, &current, p.State.Proposal, live)
			if e != nil {
				return e
			}
			now := time.Now().UTC()
			published = SnapshotID(newID())
			manifest := current.Info.Manifest
			if live.Manifest != nil {
				manifest = *live.Manifest
			}
			instance.Revision++
			info := SnapshotInfo{RebuildCost: copyJSON(p.RebuildCost), ID: published, Address: i.address, Revision: instance.Revision, CreatedAt: now, Manifest: copyJSON(manifest), BuildKey: live.BuildKey}
			for _, record := range records {
				encoded, err := json.Marshal(record)
				if err != nil || len(encoded) > i.pipeline.limits.MaxRecordBytes {
					return ErrLimit
				}
			}
			decisions := map[RecordID]ProposalID{}
			for key, record := range records {
				decision := id
				if previous, ok := current.Records[key]; ok && previous.ID == record.ID && previous.Revision == record.Revision {
					if prior := current.Decisions[record.ID]; prior != "" {
						decision = prior
					}
				}
				decisions[record.ID] = decision
			}
			st.Snapshots[published] = &storedSnapshot{Decisions: decisions, Info: info, ContractID: i.pipeline.spec.Contract.ID(), Records: records, LastAccess: now, Contributions: supports}
			if live.BuildKey == "" || !historical {
				instance.Head = published
				if live.BuildKey != "" {
					for selector, generation := range st.Runs[live.Origin.RunID].Targets {
						if instance.Desired[selector] == generation {
							instance.Heads[selector] = published
						}
					}
				}
			}
			if live.BuildKey == "" {
				instance.Override++
				for selector, head := range instance.Heads {
					if head == base && (live.TargetSelector == "" || selector == live.TargetSelector) {
						instance.Heads[selector] = published
					}
				}
			}
			if live.BuildKey != "" {
				st.Runs[live.Origin.RunID].Outcome.Snapshot = published
				for id, pin := range st.Pins {
					if pin.Run == live.Origin.RunID && pin.Expires.After(now) {
						pin.Snapshot = published
						st.Pins[id] = pin
					}
				}
				if len(p.Grants) > 0 {
					instance.Override++
				}
			}
			if live.Authority != nil {
				for id, pin := range st.Pins {
					if pin.Name == "read-your-writes:"+live.Authority.Binding && pin.Expires.After(now) {
						pin.Snapshot = published
						st.Pins[id] = pin
					}
				}
			}
			live.RebuildCost = nil // The accepted snapshot now owns the immutable observation.
			live.State.Proposal = p.State.Proposal
			live.State.Status = Published
			live.State.Decision = decision
			live.State.PublishedSnapshot = published
			live.State.UpdatedAt = now
			retainDecision(st, id, live)
			return pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, order)
		})
		if errors.Is(e, ErrStale) {
			if i.pipeline.spec.Concurrency == RejectStale {
				i.finishProposal(id, p.Fence, Conflicted, ReviewDecision{Kind: ReportConflict, Reason: "accepted head changed"}, "stale_base", p.RebuildCost)
				return
			}
			base = next
			continue
		}
		if e != nil {
			status := Failed
			code := "publication_failed"
			if errors.Is(e, ErrConflict) || errors.Is(e, ErrForbidden) {
				status = Conflicted
				code = "revision_conflict"
			}
			if errors.Is(e, ErrInterrupted) || ctx.Err() != nil {
				status = Interrupted
				code = "publication_interrupted"
			}
			if errors.Is(e, ErrCommitUncertain) {
				return
			}
			i.finishProposal(id, p.Fence, status, decision, code, p.RebuildCost)
			return
		}
		c.emit(Event{Kind: "proposal.published", Address: i.address, ProposalID: id, RunID: p.Origin.RunID, SnapshotID: published})
		return
	}
	i.finishProposal(id, p.Fence, Conflicted, ReviewDecision{Kind: ReportConflict, Reason: "revalidation limit exceeded"}, "revalidation_limit", p.RebuildCost)
}
func validateDecision(d ReviewDecision, changes int) error {
	switch d.Kind {
	case Accept, Reject:
	case RequestChanges:
		if len(d.Repairs) == 0 {
			return ErrInvalidRecord
		}
	case ReportConflict:
		if len(d.Conflicts) == 0 {
			return ErrInvalidRecord
		}
	default:
		return ErrInvalidRecord
	}
	ids := map[string]bool{}
	for _, r := range d.Repairs {
		if r.ChangeIndex < 0 || r.ChangeIndex >= changes || !validText(r.Correction) {
			return ErrInvalidRecord
		}
	}
	for _, c := range d.Conflicts {
		if !validText(c.ID) || ids[c.ID] || c.ChangeIndex < 0 || c.ChangeIndex >= changes {
			return ErrInvalidRecord
		}
		ids[c.ID] = true
	}
	return nil
}
func (i *Instance[K, T]) finishProposal(id ProposalID, fence uint64, status ProposalStatus, d ReviewDecision, code string, costs ...*RebuildCost) {
	// Compute custom ranks outside the transaction, including cost tie breaks.
	var order []SnapshotID
	if code == "callback_panic" {
		// Recovery must not invoke the failing callback again.
		costs = nil
	} else {
		var orderErr error
		order, orderErr = i.pipeline.terminalBudgetOrder(context.Background())
		if orderErr != nil {
			// Keep failure/cancellation receipts without optional measurement growth.
			costs = nil
			if errors.Is(orderErr, errSnapshotRankPanic) {
				status, d, code = Failed, ReviewDecision{}, "callback_panic"
			} else if pendingProposal(status) {
				status, d, code = Failed, ReviewDecision{}, "budget_read_failed"
			}
		}
	}
	applied := false
	actualStatus, actualCode := status, code
	apply := func(compact bool) error {
		applied = false
		return i.pipeline.catalog.options.Store.update(context.Background(), func(st *storeState) error {
			p := st.Proposals[id]
			if p == nil || p.Owner != i.pipeline.catalog.owner || p.Fence != fence || p.State.Status != Reviewing {
				return nil
			}
			if len(costs) > 0 && !compact {
				p.RebuildCost = copyJSON(costs[0])
				if err := pipelineBudget(st, p.Address, i.pipeline.policy.Budget.MaxBytes, order); err != nil {
					return err
				}
			}
			if err := retainProposalOutcome(st, id, status, d, code, i.pipeline.policy.Budget.MaxBytes, compact, order); err != nil {
				return err
			}
			decision := st.Decisions[id]
			actualStatus, actualCode = decision.State, decision.FailureCode
			applied = true
			return nil
		})
	}
	e := apply(false)
	if errors.Is(e, ErrLimit) {
		e = apply(true)
	}
	if e == nil && applied {
		i.pipeline.catalog.emit(Event{Kind: "proposal." + string(actualStatus), Address: i.address, ProposalID: id, FailureCode: actualCode})
	}
}
func retainDecision(st *storeState, id ProposalID, p *storedProposal) {
	st.Decisions[id] = storedDecision{Origin: p.Origin, Authority: copyJSON(p.Authority), Address: p.Address, CreatedAt: p.State.CreatedAt, FailureCode: p.State.FailureCode, State: p.State.Status, Submission: p.State.Submission, Decision: copyJSON(p.State.Decision), Grants: copyJSON(p.Grants), Snapshot: p.State.PublishedSnapshot, Receipts: copyJSON(p.Receipts), UpdatedAt: p.State.UpdatedAt}
}

func validateRunFence(st *storeState, build *buildPublication) error {
	run := st.Runs[build.Run]
	if run == nil || run.Owner != build.Owner || run.Fence != build.Fence || run.Outcome.Status != RunRunning || !run.Lease.After(time.Now()) {
		return ErrInterrupted
	}
	return nil
}

func proposalHead(instance *storedInstance, proposal *storedProposal) SnapshotID {
	if proposal.TargetSelector != "" {
		if head := instance.Heads[proposal.TargetSelector]; head != "" {
			return head
		}
	}
	return instance.Head
}
