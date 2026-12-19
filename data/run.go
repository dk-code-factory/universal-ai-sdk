package data

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

type Run struct {
	catalog *Catalog
	address Address
	id      RunID
}

func (r *Run) ID() RunID { return r.id }
func (r *Run) Status(ctx context.Context) (RunStatus, error) {
	out, e := r.outcome(ctx)
	return out.Status, e
}
func (r *Run) outcome(ctx context.Context) (RunOutcome, error) {
	var out RunOutcome
	e := r.catalog.options.Store.read(ctx, func(st *storeState) error {
		run := st.Runs[r.id]
		if run == nil || run.Address != r.address {
			return ErrNotFound
		}
		out = copyJSON(run.Outcome)
		return nil
	})
	return out, e
}
func (r *Run) Wait(ctx context.Context) (RunOutcome, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		out, e := r.outcome(ctx)
		if e != nil {
			return out, e
		}
		if out.Status != RunQueued && out.Status != RunRunning {
			if out.Status == RunInterrupted {
				return out, ErrInterrupted
			}
			return out, nil
		}
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-ticker.C:
		}
	}
}

type capturedInput[K, T any] struct {
	input   Input[K, T]
	sources []SourceRevision
}

func (i *Instance[K, T]) Refresh(ctx context.Context, o RefreshOptions) (*Run, error) {
	return i.refresh(ctx, o, "")
}

func (i *Instance[K, T]) refresh(ctx context.Context, o RefreshOptions, readPin string) (*Run, error) {
	if e := i.pipeline.catalog.check(); e != nil {
		return nil, e
	}
	if e := validateSelection(o.Sources); e != nil {
		return nil, e
	}
	o.Sources = copyJSON(o.Sources)
	o.InputIDs = append([]string(nil), o.InputIDs...)
	stack, _ := ctx.Value(dependencyStackKey{}).([]Address)
	for _, a := range stack {
		if a == i.address {
			return nil, fmt.Errorf("%w: pipeline dependency cycle", ErrInvalidConfig)
		}
	}
	ctx = context.WithValue(ctx, dependencyStackKey{}, append(append([]Address(nil), stack...), i.address))
	ctx, cancel := context.WithTimeout(ctx, i.pipeline.limits.MaxRunDuration)
	defer cancel()
	c := i.pipeline.catalog
	bindReadPin := func(st *storeState, id RunID) error {
		if readPin == "" {
			return nil
		}
		run := st.Runs[id]
		if run == nil || run.Address != i.address {
			return ErrNotFound
		}
		snapshot := run.Base
		if run.Outcome.Snapshot != "" {
			snapshot = run.Outcome.Snapshot
		}
		if st.Snapshots[snapshot] == nil {
			return ErrNotFound
		}
		st.Pins[readPin] = storedPin{Snapshot: snapshot, Owner: c.owner, Expires: time.Now().Add(i.pipeline.policy.Pins.LeaseDuration), Name: "acquire", Run: id}
		return nil
	}
	requested := map[string]bool{}
	for _, id := range o.InputIDs {
		if requested[id] {
			return nil, ErrInvalidConfig
		}
		requested[id] = true
	}
	inputs := []Input[K, T]{}
	allInputs := len(requested) == 0
	for _, input := range i.pipeline.spec.Inputs {
		if allInputs || requested[input.ID] {
			inputs = append(inputs, input)
			delete(requested, input.ID)
		}
	}
	if len(requested) > 0 || len(inputs) == 0 {
		return nil, ErrInvalidConfig
	}
	requestHash := digest([]any{o.Sources, o.InputIDs, o.Force})
	var retained RunID
	var previous SourceManifest
	var base SnapshotID
	var override uint64
	var overlay string
	var lastSuccessful time.Time
	var generation uint64
	order, e := i.pipeline.budgetOrder(ctx)
	if e != nil {
		return nil, e
	}
	e = c.admit(ctx, func(st *storeState) error {
		instance := ensureInstance(st, i.address, i.pipeline.spec.Contract.ID())
		if o.RequestKey != "" {
			if old := st.Requests[addressKey(i.address)+":refresh:"+o.RequestKey]; old != "" {
				var receipt struct {
					ID   RunID
					Hash string
				}
				if json.Unmarshal([]byte(old), &receipt) != nil || receipt.Hash != requestHash {
					return ErrConflict
				}
				retained = receipt.ID
				return bindReadPin(st, retained)
			}
		}
		head := instance.Heads[selectionKey(o.Sources)]
		if head == "" {
			head = instance.Head
		}
		if st.Snapshots[head] == nil {
			return ErrStale
		}
		previous = copyJSON(st.Snapshots[head].Info.Manifest)
		base = head
		overlay = hostState(st.Snapshots[head])
		override = instance.Override
		lastSuccessful = instance.LastSuccess
		instance.Generation++
		generation = instance.Generation
		if e := pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, i.pipeline.currentBudgetOrder(st, order)); e != nil {
			return e
		}
		if st.Snapshots[base] == nil {
			return ErrLimit
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	if retained != "" {
		return &Run{c, i.address, retained}, nil
	}
	pins := []func(){}
	defer func() {
		for _, release := range pins {
			release()
		}
	}()
	ctx = context.WithValue(ctx, capturePinsKey{}, &pins)
	key, e := i.typedKey()
	if e != nil {
		return nil, e
	}
	cost := &RebuildCost{Version: RebuildCostVersion, DefinitionRevision: i.pipeline.spec.Revision, Base: base, ObservedAt: time.Now().UTC(), FullBuild: len(inputs) == len(i.pipeline.spec.Inputs)}
	manifest := SourceManifest{}
	captured := []capturedInput[K, T]{}
	seen := map[string]bool{}
	for _, input := range inputs {
		bindings, e := measureRebuildWork(ctx, cost, "select_sources", func(workCtx context.Context) ([]SourceBinding, error) {
			return input.Sources(workCtx, key, copyJSON(o.Sources))
		})
		if e != nil {
			return nil, e
		}
		ci := capturedInput[K, T]{input: input}
		for _, binding := range bindings {
			if !validText(binding.ID) || binding.Source == nil || seen[binding.ID] {
				return nil, ErrInvalidConfig
			}
			seen[binding.ID] = true
			selector := o.Sources[binding.ID]
			var revision SourceRevision
			var previousRevision *SourceRevision
			e = c.options.Store.read(ctx, func(st *storeState) error {
				for _, b := range previous.Bindings {
					if b.InputID == input.ID && b.BindingID == binding.ID {
						if source, ok := st.Sources[b.Revision]; ok {
							s := copyJSON(source)
							previousRevision = &s
						}
					}
				}
				if selector.Revision != "" {
					source, ok := st.Sources[selector.Revision]
					if !ok {
						return ErrNotFound
					}
					if source.ContentOmitted {
						return ErrStale
					}
					if len(source.Content) > i.pipeline.limits.MaxSourceBytes {
						return ErrLimit
					}
					revision = copyJSON(source)
					cost.FullBuild = false
				}
				return nil
			})
			if e != nil {
				return nil, e
			}
			if selector.Revision == "" {
				revision, e = measureRebuildWork(ctx, cost, "capture", func(workCtx context.Context) (SourceRevision, error) {
					return binding.Source.Capture(workCtx, CaptureRequest{selector, previousRevision, i.pipeline.limits.MaxSourceBytes})
				})
				cost.Work[len(cost.Work)-1].CapturedBytes = int64(len(revision.Content))
				if e != nil {
					return nil, e
				}
				if !validText(revision.Identity) || !validText(revision.URI) || len(revision.Content) > i.pipeline.limits.MaxSourceBytes {
					return nil, ErrInvalidRecord
				}
				revision = completeCapture(copyJSON(revision))
			}
			ci.sources = append(ci.sources, revision)
			manifest.Bindings = append(manifest.Bindings, ManifestBinding{input.ID, binding.ID, revision.ID})
		}
		captured = append(captured, ci)
	}
	// A per-input trigger retains the complete dataset selection. Resolve the
	// excluded binding names when needed, without capturing or ingesting them.
	missingSelection := false
	for bindingID := range o.Sources {
		if !seen[bindingID] {
			missingSelection = true
		}
	}
	if missingSelection {
		selectedForCapture := map[string]bool{}
		for _, input := range inputs {
			selectedForCapture[input.ID] = true
		}
		for _, input := range i.pipeline.spec.Inputs {
			if selectedForCapture[input.ID] {
				continue
			}
			bindings, err := measureRebuildWork(ctx, cost, "select_sources", func(workCtx context.Context) ([]SourceBinding, error) {
				return input.Sources(workCtx, key, copyJSON(o.Sources))
			})
			if err != nil {
				return nil, err
			}
			for _, binding := range bindings {
				if !validText(binding.ID) || binding.Source == nil || seen[binding.ID] {
					return nil, ErrInvalidConfig
				}
				seen[binding.ID] = true
			}
		}
	}
	for bindingID := range o.Sources {
		if !seen[bindingID] {
			return nil, ErrInvalidConfig
		}
	}
	if o.event != nil {
		retained := []capturedInput[K, T]{}
		retainedInputs := []Input[K, T]{}
		for _, ci := range captured {
			allowed := true
			if condition := ci.input.Triggers.Condition; condition != nil {
				current := copyJSON(manifest)
				allowed, e = measureRebuildWork(ctx, cost, "condition", func(workCtx context.Context) (bool, error) {
					return condition(workCtx, TriggerContext[K]{key, copyJSON(*o.event), copyJSON(previous), &current, lastSuccessful})
				})
				if e != nil {
					return nil, e
				}
			}
			if allowed {
				retained = append(retained, ci)
				retainedInputs = append(retainedInputs, ci.input)
			}
		}
		if len(retained) == 0 {
			return nil, nil
		}
		captured = retained
		inputs = retainedInputs
		allowedIDs := map[string]bool{}
		for _, ci := range captured {
			allowedIDs[ci.input.ID] = true
		}
		filtered := []ManifestBinding{}
		for _, binding := range manifest.Bindings {
			if allowedIDs[binding.InputID] {
				filtered = append(filtered, binding)
			}
		}
		manifest.Bindings = filtered
	}
	// Preserve exact provenance for inputs excluded from this refresh.
	selectedInputs := map[string]bool{}
	for _, input := range inputs {
		selectedInputs[input.ID] = true
	}
	for _, binding := range previous.Bindings {
		if !selectedInputs[binding.InputID] {
			manifest.Bindings = append(manifest.Bindings, binding)
		}
	}
	inputVersions := [][2]string{}
	inputIDs := []string{}
	for _, input := range inputs {
		inputVersions = append(inputVersions, [2]string{input.ID, input.Revision})
		inputIDs = append(inputIDs, input.ID)
	}
	nonce := ""
	if o.Force {
		nonce = newID()
	}
	buildIdentity := func(override uint64) string {
		key := digest([]any{i.address, manifest, i.pipeline.spec.Revision, inputVersions, i.pipeline.spec.Key.ID(), i.pipeline.spec.Contract.ID(), override, overlay})
		if nonce != "" {
			key = digest([]string{key, nonce})
		}
		return key
	}
	buildKey := buildIdentity(override)
	var id RunID
	newRun := false
	order, e = i.pipeline.budgetOrder(ctx)
	if e != nil {
		return nil, e
	}
	e = c.admit(ctx, func(st *storeState) error {
		instance := st.Instances[addressKey(i.address)]
		head := instance.Heads[selectionKey(o.Sources)]
		if head == "" {
			head = instance.Head
		}
		if st.Snapshots[head] == nil {
			return ErrStale
		}
		// Capture runs outside storage locks. Select its ingestion base again
		// before the admitted run protects it from collection.
		base = head
		previous = copyJSON(st.Snapshots[head].Info.Manifest)
		if currentOverlay := hostState(st.Snapshots[head]); instance.Override != override || currentOverlay != overlay {
			overlay = currentOverlay
			buildKey = buildIdentity(instance.Override)
		}
		if len(selectedInputs) < len(i.pipeline.spec.Inputs) {
			// Capture may overlap a publication by an excluded input. Its latest
			// accepted revisions and records must share the same build base.
			bindings := make([]ManifestBinding, 0, len(manifest.Bindings))
			for _, binding := range manifest.Bindings {
				if selectedInputs[binding.InputID] {
					bindings = append(bindings, binding)
				}
			}
			for _, binding := range previous.Bindings {
				if !selectedInputs[binding.InputID] {
					bindings = append(bindings, binding)
				}
			}
			manifest.Bindings = bindings
			buildKey = buildIdentity(instance.Override)
		}
		if generation > instance.Desired[selectionKey(o.Sources)] {
			instance.Desired[selectionKey(o.Sources)] = generation
		}
		request := addressKey(i.address) + ":refresh:" + o.RequestKey
		if o.RequestKey != "" {
			if old := st.Requests[request]; old != "" {
				var stored struct {
					ID   RunID
					Hash string
				}
				if json.Unmarshal([]byte(old), &stored) != nil || stored.Hash != requestHash {
					return ErrConflict
				}
				id = stored.ID
				if run := st.Runs[id]; run != nil && (run.Outcome.Status == RunQueued || run.Outcome.Status == RunRunning) {
					if generation > run.Targets[selectionKey(o.Sources)] {
						run.Targets[selectionKey(o.Sources)] = generation
					}
					if run.Selector == selectionKey(o.Sources) && generation > run.Generation {
						run.Generation = generation
					}
				}
				if err := bindReadPin(st, id); err != nil {
					return err
				}
				return pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, i.pipeline.currentBudgetOrder(st, order))
			}
		}
		if existing := st.Builds[buildKey]; existing != "" {
			if run := st.Runs[existing]; run != nil && (run.Outcome.Status == RunQueued || run.Outcome.Status == RunRunning || run.Outcome.Status == RunSucceeded && st.Snapshots[run.Outcome.Snapshot] != nil) {
				id = existing
				if generation > run.Targets[selectionKey(o.Sources)] {
					run.Targets[selectionKey(o.Sources)] = generation
				}
				if run.Selector == selectionKey(o.Sources) && generation > run.Generation {
					run.Generation = generation
				}
				if run.Outcome.Snapshot != "" && st.Snapshots[run.Outcome.Snapshot] != nil {
					instance := st.Instances[addressKey(i.address)]
					if instance.Desired[selectionKey(o.Sources)] == generation {
						instance.Head = run.Outcome.Snapshot
						instance.Heads[selectionKey(o.Sources)] = run.Outcome.Snapshot
					}
				}
				if o.RequestKey != "" {
					b, _ := json.Marshal(struct {
						ID   RunID
						Hash string
					}{id, requestHash})
					st.Requests[request] = string(b)
				}
				if err := bindReadPin(st, id); err != nil {
					return err
				}
				return pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, i.pipeline.currentBudgetOrder(st, order))
			}
		}
		pending := 0
		for _, run := range st.Runs {
			if run.Address.Namespace == i.address.Namespace && run.Address.PipelineID == i.address.PipelineID && (run.Outcome.Status == RunQueued || run.Outcome.Status == RunRunning) {
				pending++
			}
		}
		if pending >= i.pipeline.limits.MaxPendingRuns {
			return ErrBusy
		}
		now := time.Now().UTC()
		id = RunID(newID())
		cost.FullBuild = cost.FullBuild && len(inputs) == len(i.pipeline.spec.Inputs)
		cost.Base = base
		cost.BuildKey, cost.ManifestDigest, cost.InputRevisionsDigest = buildKey, digest(manifest), digest(inputVersions)
		st.Runs[id] = &storedRun{RebuildCost: copyJSON(cost), Base: base, DefinitionRevision: i.pipeline.spec.Revision, Targets: map[string]uint64{selectionKey(o.Sources): generation}, Outcome: RunOutcome{ID: id, Status: RunQueued}, Address: i.address, Owner: c.owner, Fence: 1, Lease: now.Add(60 * time.Second), CreatedAt: now, UpdatedAt: now, BuildKey: buildKey, Selector: selectionKey(o.Sources), Generation: generation, Manifest: manifest, Inputs: inputIDs}
		st.Builds[buildKey] = id
		for _, ci := range captured {
			for _, source := range ci.sources {
				if source.Upstream != nil && st.Snapshots[source.Upstream.ID] == nil {
					return fmt.Errorf("%w: upstream must share this store", ErrInvalidConfig)
				}
				if source.Upstream != nil && upstreamContains(st, source.Upstream.ID, i.address, map[SnapshotID]bool{}) {
					return fmt.Errorf("%w: pipeline dependency cycle", ErrInvalidConfig)
				}
				st.Sources[source.ID] = source
				owner := definitionKey(i.address.Namespace, i.address.PipelineID)
				found := false
				for _, existing := range st.SourceOwners[source.ID] {
					if existing == owner {
						found = true
						break
					}
				}
				if !found {
					st.SourceOwners[source.ID] = append(st.SourceOwners[source.ID], owner)
				}
			}
		}
		if o.RequestKey != "" {
			b, _ := json.Marshal(struct {
				ID   RunID
				Hash string
			}{id, requestHash})
			st.Requests[request] = string(b)
		}
		newRun = true
		if err := bindReadPin(st, id); err != nil {
			return err
		}
		return pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, i.pipeline.currentBudgetOrder(st, order))
	})
	if e != nil {
		return nil, e
	}
	run := &Run{c, i.address, id}
	if newRun {
		c.launch("run:"+string(id), func() { i.ingest(id, captured, previous) })
	}
	return run, nil
}
func (i *Instance[K, T]) ingest(id RunID, inputs []capturedInput[K, T], previous SourceManifest) {
	c := i.pipeline.catalog
	ctx, cancel := context.WithTimeout(c.ctx, i.pipeline.limits.MaxRunDuration)
	defer cancel()
	var run storedRun
	e := c.options.Store.update(ctx, func(st *storeState) error {
		r := st.Runs[id]
		if r == nil || r.Owner != c.owner || r.Outcome.Status != RunQueued {
			return ErrInterrupted
		}
		r.Outcome.Status = RunRunning
		r.UpdatedAt = time.Now()
		run = copyJSON(*r)
		return nil
	})
	if e != nil {
		return
	}
	status := RunFailed
	code := "ingestion_failed"
	var published SnapshotID
	defer func() {
		if recover() != nil {
			code = "callback_panic"
		}
		if ctx.Err() != nil {
			status = RunInterrupted
			code = "run_interrupted"
		}
		applied := i.finishRun(id, run.Fence, status, published, code)
		if applied {
			c.emit(Event{Kind: "run." + string(status), Address: i.address, RunID: id, SnapshotID: published, FailureCode: code})
		}
	}()
	key, e := i.typedKey()
	if e != nil {
		return
	}
	cost := copyJSON(run.RebuildCost)
	if cost == nil {
		cost = &RebuildCost{Version: RebuildCostVersion, DefinitionRevision: run.DefinitionRevision, BuildKey: run.BuildKey, ManifestDigest: digest(run.Manifest), Base: run.Base, ObservedAt: run.CreatedAt}
	}
	var repair *ReviewDecision
	var prior Submission
	for attempt := 0; attempt <= i.pipeline.limits.MaxRepairs; attempt++ {
		current, e := i.OpenSnapshot(ctx, run.Base)
		if e != nil {
			return
		}
		defer current.Close()
		proposals := []Proposal[T]{}
		for _, input := range inputs {
			p, e := measureRebuildWork(ctx, cost, "ingest", func(workCtx context.Context) (Proposal[T], error) {
				return input.input.Ingest.Ingest(workCtx, IngestRequest[K, T]{key, copyJSON(input.sources), current, copyJSON(previous), repair})
			})
			if e != nil {
				_ = current.Close()
				return
			}
			proposals = append(proposals, p)
		}
		proposal, supports, e := i.reconcile(ctx, current, inputs, previous, proposals)
		base := current.Snapshot().ID
		_ = current.Close()
		if e != nil {
			return
		}
		proposal.RequestKey = fmt.Sprintf("run:%s:%d", id, attempt)
		proposal.Base = base
		build := &buildPublication{RebuildCost: copyJSON(cost), Contributions: supports, Manifest: run.Manifest, BuildKey: run.BuildKey, Selector: run.Selector, Generation: run.Generation, Run: id, Fence: run.Fence, Owner: run.Owner}
		origin := Origin{RunID: id}
		if len(inputs) == 1 {
			origin.InputID = inputs[0].input.ID
		}
		var receipt Submission
		if attempt == 0 {
			receipt, e = i.submit(ctx, proposal, origin, nil, build)
		} else {
			receipt, e = i.revise(ctx, prior.ID, prior.Revision, proposal, "", build)
		}
		prior = receipt
		if e != nil {
			return
		}
		order, err := i.pipeline.budgetOrder(ctx)
		if err != nil {
			return
		}
		e = c.options.Store.update(ctx, func(st *storeState) error {
			if attempt == 0 {
				st.Runs[id].Outcome.Proposals = append(st.Runs[id].Outcome.Proposals, receipt.ID)
			}
			return pipelineBudget(st, i.address, i.pipeline.policy.Budget.MaxBytes, i.pipeline.currentBudgetOrder(st, order))
		})
		if e != nil {
			return
		}
		state, e := i.WaitProposal(ctx, receipt.ID)
		if e != nil {
			return
		}
		if state.Status == Published {
			status = RunSucceeded
			code = ""
			published = state.PublishedSnapshot
			return
		}
		if state.Status != ChangesRequested {
			code = "proposal_" + string(state.Status)
			return
		}
		// Include prior review work in the next repair attempt.
		if err := c.options.Store.read(ctx, func(st *storeState) error {
			if p := st.Proposals[receipt.ID]; p != nil && p.RebuildCost != nil {
				cost = copyJSON(p.RebuildCost)
			}
			return nil
		}); err != nil {
			return
		}
		decision := state.Decision
		prior = state.Submission
		repair = &decision
	}
	code = "repair_limit"
}
func (i *Instance[K, T]) reconcile(ctx context.Context, current *ReadView[T], inputs []capturedInput[K, T], previous SourceManifest, proposals []Proposal[T]) (Proposal[T], contributions, error) {
	out := Proposal[T]{}
	records := map[string]Record[T]{}
	if e := current.Export(ctx, Query{}, func(r Record[T]) error { records[r.Key] = r; return nil }); e != nil {
		return out, nil, e
	}
	desired := map[string]Record[T]{}
	for key, r := range records {
		raw, e := encodeRecord(i.pipeline.spec.Contract, r)
		if e != nil {
			return out, nil, e
		}
		cloned, e := decodeRecord(i.pipeline.spec.Contract, raw)
		if e != nil {
			return out, nil, e
		}
		desired[key] = cloned
	}
	var supports contributions
	snapshotID := current.Snapshot().ID
	e := i.pipeline.catalog.options.Store.read(ctx, func(st *storeState) error {
		snapshot := st.Snapshots[snapshotID]
		if snapshot == nil {
			return ErrNotFound
		}
		supports = recordContributions(st, snapshot)
		return nil
	})
	if e != nil {
		return out, nil, e
	}
	// Preserve explicit rename operations while reconciling complete input ownership.
	renames := map[string]string{}
	renamed := map[string]bool{}
	for _, proposal := range proposals {
		for _, change := range proposal.Changes {
			if change.Kind != Put || change.Record == nil || change.Key == "" || change.Key == change.Record.Key {
				continue
			}
			old, ok := records[change.Key]
			_, occupied := records[change.Record.Key]
			if !ok || occupied || old.Revision != change.ExpectedRevision || renamed[change.Key] || renames[change.Record.Key] != "" {
				return out, nil, ErrConflict
			}
			renames[change.Record.Key] = change.Key
			renamed[change.Key] = true
			desired[change.Record.Key] = desired[change.Key]
			supports[change.Record.Key] = supports[change.Key]
			delete(desired, change.Key)
			delete(supports, change.Key)
		}
	}
	selected := map[string]bool{}
	for _, input := range inputs {
		selected["input:"+input.input.ID] = true
	}
	changed := map[string]bool{}
	for key, owners := range supports {
		removed := false
		for name := range owners {
			if selected[name] {
				delete(owners, name)
				removed = true
			}
		}
		if removed {
			changed[key] = true
			if len(owners) == 0 {
				delete(desired, key)
				delete(supports, key)
			} else {
				record := desired[key]
				record.Sources = contributionSources(owners)
				desired[key] = record
			}
		}
	}
	for index, proposal := range proposals {
		for _, change := range proposal.Changes {
			switch change.Kind {
			case Put:
				if change.Record == nil {
					return out, nil, ErrInvalidRecord
				}
				raw, e := encodeRecord(i.pipeline.spec.Contract, *change.Record)
				if e != nil {
					return out, nil, e
				}
				record, e := decodeRecord(i.pipeline.spec.Contract, raw)
				if e != nil {
					return out, nil, e
				}
				support := contribution{Sources: copyJSON(record.Sources)}
				for _, source := range inputs[index].sources {
					if !source.Absent {
						support.Revisions = append(support.Revisions, source.ID)
						support.Sources = mergeRefs(support.Sources, []SourceRef{{URI: source.URI, Revision: string(source.ID)}})
					}
				}
				owners := supports[record.Key]
				if owners == nil {
					owners = map[string]contribution{}
				}
				owners["input:"+inputs[index].input.ID] = support
				supports[record.Key] = owners
				record.Sources = contributionSources(owners)
				desired[record.Key] = record
				changed[record.Key] = true
			case Delete: // A complete replacement has already removed this input's old ownership.
			default:
				return out, nil, ErrInvalidRecord
			}
		}
	}
	for _, key := range sortedKeys(changed) {
		if renamed[key] {
			continue
		}
		changeKey := key
		if oldKey := renames[key]; oldKey != "" {
			changeKey = oldKey
		}
		old, existed := records[changeKey]
		record, exists := desired[key]
		expected := uint64(0)
		if existed {
			expected = old.Revision
		}
		if !exists {
			if existed {
				out.Changes = append(out.Changes, Change[T]{Kind: Delete, Key: key, ExpectedRevision: expected})
			}
		} else {
			record.ID = ""
			record.Revision = 0
			out.Changes = append(out.Changes, Change[T]{Kind: Put, Key: changeKey, ExpectedRevision: expected, Record: &record})
		}
	}
	return out, supports, nil
}

func mergeRefs(a, b []SourceRef) []SourceRef {
	out := []SourceRef{}
	seen := map[string]bool{}
	for _, ref := range append(append([]SourceRef(nil), a...), b...) {
		key := digest(ref)
		if !seen[key] {
			seen[key] = true
			out = append(out, ref)
		}
	}
	return out
}

func upstreamContains(st *storeState, id SnapshotID, address Address, seen map[SnapshotID]bool) bool {
	if seen[id] {
		return false
	}
	seen[id] = true
	snapshot := st.Snapshots[id]
	if snapshot == nil {
		return false
	}
	if snapshot.Info.Address == address {
		return true
	}
	for _, binding := range snapshot.Info.Manifest.Bindings {
		if source := st.Sources[binding.Revision]; source.Upstream != nil && upstreamContains(st, source.Upstream.ID, address, seen) {
			return true
		}
	}
	return false
}

// Finalization records the outcome; accepted heads are changed only by publication.
func (i *Instance[K, T]) finishRun(id RunID, fence uint64, status RunStatus, snapshot SnapshotID, code string) bool {
	c := i.pipeline.catalog
	applied := false
	err := c.options.Store.update(context.Background(), func(st *storeState) error {
		r := st.Runs[id]
		if r == nil || r.Owner != c.owner || r.Fence != fence || r.Outcome.Status != RunRunning {
			return nil
		}
		r.Outcome.Status = status
		r.Outcome.Snapshot = snapshot
		r.Outcome.FailureCode = code
		r.UpdatedAt = time.Now()
		if status == RunSucceeded {
			st.Instances[addressKey(i.address)].LastSuccess = r.UpdatedAt
		}
		applied = true
		return nil
	})
	return err == nil && applied
}

// Host-owned content is part of the applicable override state. Independent
// selectors may have different accepted edits even at the same override counter.
func hostState(snapshot *storedSnapshot) string {
	records := map[string]Record[json.RawMessage]{}
	if snapshot == nil {
		return digest(records)
	}
	for key, record := range snapshot.Records {
		owners := snapshot.Contributions[key]
		host := map[string]contribution{}
		for name, support := range owners {
			if support.Host {
				host[name] = support
			}
		}
		if len(owners) > 0 && len(host) == 0 {
			continue
		}
		record.ID = ""
		record.Revision = 0
		if len(owners) > 0 {
			record.Sources = contributionSources(host)
		}
		records[key] = record
	}
	return digest(records)
}
