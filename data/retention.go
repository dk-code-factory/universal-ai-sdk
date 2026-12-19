package data

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"time"
)

func defaultRetention() RetentionPolicy {
	return RetentionPolicy{
		Snapshots: SnapshotRetention{KeepLast: 5, IdleTTL: 7 * 24 * time.Hour, Eviction: LeastRecentlyUsed},
		Sources:   SourceRetention{EvidenceMode: CapturedEvidence, UnreferencedTTL: 7 * 24 * time.Hour},
		History:   HistoryRetention{RejectedProposalTTL: 7 * 24 * time.Hour, RunDetailsTTL: 14 * 24 * time.Hour, DecisionTTL: 90 * 24 * time.Hour},
		Pins:      PinPolicy{LeaseDuration: 60 * time.Second, RenewEvery: 20 * time.Second}, Budget: RetentionBudget{MaxBytes: 512 << 20, OnFull: RejectGrowth},
	}
}
func validateRetention(p RetentionPolicy) error {
	if err := validateLifecycle(p.Lifecycle); err != nil {
		return err
	}
	thinning := p.Snapshots.Thinning
	if thinning.Recent < 0 || thinning.Interval < 0 || thinning.Recent > 0 && thinning.Interval == 0 {
		return ErrInvalidConfig
	}
	if p.Snapshots.KeepLast < 0 || p.Snapshots.MaxAge < 0 || p.Snapshots.IdleTTL < 0 || p.Sources.UnreferencedTTL < 0 || p.History.RejectedProposalTTL < 0 || p.History.RunDetailsTTL < 0 || p.History.DecisionTTL < 0 || p.Pins.LeaseDuration <= 0 || p.Pins.RenewEvery <= 0 || p.Pins.RenewEvery >= p.Pins.LeaseDuration || p.Budget.MaxBytes < 0 {
		return ErrInvalidConfig
	}
	if p.Snapshots.Eviction != "" && p.Snapshots.Eviction != LeastRecentlyUsed && p.Snapshots.Eviction != OldestFirst && p.Snapshots.Eviction != CheapestToRebuild {
		return ErrInvalidConfig
	}
	if p.Snapshots.CostUnit != "" && p.Snapshots.CostUnit != CallbackNanoseconds && p.Snapshots.CostUnit != SDKReportedUSD && p.Snapshots.CostUnit != SDKEstimatedUSD {
		return ErrInvalidConfig
	}
	if p.Sources.EvidenceMode != "" && p.Sources.EvidenceMode != CapturedEvidence && p.Sources.EvidenceMode != ReferenceMetadata {
		return ErrInvalidConfig
	}
	if p.Budget.OnFull != "" && p.Budget.OnFull != RejectGrowth {
		return ErrInvalidConfig
	}
	return nil
}

// Rejected proposals remain revisable while their full bodies are retained.
func retainsProposalDependencies(status ProposalStatus) bool {
	return pendingProposal(status) || status == Rejected
}

func protectedRuns(st *storeState, now time.Time) map[RunID]bool {
	protected := map[RunID]bool{}
	for id, run := range st.Runs {
		if run.Outcome.Status == RunQueued || run.Outcome.Status == RunRunning {
			protected[id] = true
		}
	}
	for _, pin := range st.Pins {
		if pin.Run != "" && pin.Expires.After(now) {
			protected[pin.Run] = true
		}
	}
	for _, proposal := range st.Proposals {
		if retainsProposalDependencies(proposal.State.Status) && proposal.Origin.RunID != "" {
			protected[proposal.Origin.RunID] = true
		}
	}
	return protected
}

func protectedSnapshots(st *storeState, now time.Time) map[SnapshotID]bool {
	protected := map[SnapshotID]bool{}
	active := map[string]bool{}
	for _, pin := range st.DurablePins {
		protected[pin.Snapshot] = true
	}
	for _, pin := range st.Pins {
		if pin.Expires.After(now) {
			protected[pin.Snapshot] = true
			if snapshot := st.Snapshots[pin.Snapshot]; snapshot != nil {
				active[addressKey(snapshot.Info.Address)] = true
			}
		}
	}
	for key, instance := range st.Instances {
		definition := st.Definitions[definitionKey(instance.Address.Namespace, instance.Address.PipelineID)]
		if definition.Mode == Durable || active[key] {
			protected[instance.Head] = true
			for _, head := range instance.Heads {
				protected[head] = true
			}
		}
	}
	for _, p := range st.Proposals {
		if retainsProposalDependencies(p.State.Status) {
			protected[p.State.Proposal.Base] = true
		}
	}
	for id := range protectedRuns(st, now) {
		if r := st.Runs[id]; r != nil {
			protected[r.Base] = true
			protected[r.Outcome.Snapshot] = true
		}
	}
	// Retained records and pending work protect exact upstream evidence, including
	// source support recorded outside a build manifest.
	for id := range referencedSources(st) {
		if source := st.Sources[id]; source.Upstream != nil {
			protected[source.Upstream.ID] = true
		}
	}
	return protected
}

func addContributionSources(referenced map[SourceRevisionID]bool, records contributions) {
	for _, owners := range records {
		for _, support := range owners {
			for _, revision := range support.Revisions {
				referenced[revision] = true
			}
		}
	}
}

func snapshotSources(st *storeState, snapshot *storedSnapshot) map[SourceRevisionID]bool {
	referenced := map[SourceRevisionID]bool{}
	for _, binding := range snapshot.Info.Manifest.Bindings {
		referenced[binding.Revision] = true
	}
	addContributionSources(referenced, snapshot.Contributions)
	for _, record := range snapshot.Records {
		for _, ref := range record.Sources {
			id := SourceRevisionID(ref.Revision)
			if st.Sources[id].ID != "" {
				referenced[id] = true
			}
		}
	}
	return referenced
}

func proposalSources(st *storeState, proposal *storedProposal) map[SourceRevisionID]bool {
	referenced := map[SourceRevisionID]bool{}
	if proposal.Manifest != nil {
		for _, binding := range proposal.Manifest.Bindings {
			referenced[binding.Revision] = true
		}
	}
	addContributionSources(referenced, proposal.Contributions)
	for _, change := range proposal.State.Proposal.Changes {
		if change.SourceRevision != "" {
			referenced[change.SourceRevision] = true
		}
		if change.Record != nil && len(change.Record.Sources) > 0 {
			// Preserve already captured evidence while its claims await review.
			for _, id := range hostContribution(st, change.Record.Sources).Revisions {
				referenced[id] = true
			}
		}
	}
	return referenced
}

func referencedSources(st *storeState) map[SourceRevisionID]bool {
	referenced := map[SourceRevisionID]bool{}
	for _, snapshot := range st.Snapshots {
		for id := range snapshotSources(st, snapshot) {
			referenced[id] = true
		}
	}
	for _, p := range st.Proposals {
		if retainsProposalDependencies(p.State.Status) {
			for id := range proposalSources(st, p) {
				referenced[id] = true
			}
		}
	}
	for _, run := range st.Runs {
		if run.Outcome.Status == RunQueued || run.Outcome.Status == RunRunning {
			for _, binding := range run.Manifest.Bindings {
				referenced[binding.Revision] = true
			}
		}
	}
	return referenced
}
func pipelineBytes(st *storeState, a Address) int64 {
	total := int64(0)
	belongs := func(address Address) bool {
		return address.Namespace == a.Namespace && address.PipelineID == a.PipelineID
	}
	instances := map[string]bool{}
	for key, instance := range st.Instances {
		if belongs(instance.Address) {
			instances[key] = true
			total += retainedEntryBytes(key, instance)
		}
	}
	for key, state := range st.Lifecycle {
		if belongs(state.Address) {
			total += retainedEntryBytes(key, state)
		}
	}
	for key, pin := range st.DurablePins {
		if belongs(pin.Address) {
			total += retainedEntryBytes(key, pin)
		}
	}
	sources := map[SourceRevisionID]bool{}
	for id, snapshot := range st.Snapshots {
		if belongs(snapshot.Info.Address) {
			total += retainedEntryBytes(string(id), snapshot)
			for id := range snapshotSources(st, snapshot) {
				sources[id] = true
			}
		}
	}
	for id, proposal := range st.Proposals {
		if belongs(proposal.Address) {
			total += retainedEntryBytes(string(id), proposal)
			for id := range proposalSources(st, proposal) {
				sources[id] = true
			}
		}
	}
	for id, run := range st.Runs {
		if belongs(run.Address) {
			total += retainedEntryBytes(string(id), run)
			for _, binding := range run.Manifest.Bindings {
				sources[binding.Revision] = true
			}
		}
	}
	for id, decision := range st.Decisions {
		if belongs(decision.Address) {
			total += retainedEntryBytes(string(id), decision)
		}
	}
	for key, value := range st.Requests {
		// Request keys begin with the fixed-width canonical instance hash.
		if len(key) > 64 && key[64] == ':' && instances[key[:64]] {
			total += retainedEntryBytes(key, value)
		}
	}
	for key, id := range st.Builds {
		if run := st.Runs[id]; run != nil && belongs(run.Address) {
			total += retainedEntryBytes(key, id)
		}
	}
	ownerKey := definitionKey(a.Namespace, a.PipelineID)
	for id, owners := range st.SourceOwners {
		for _, owner := range owners {
			if owner == ownerKey {
				sources[id] = true
			}
		}
	}
	for id := range sources {
		if source, ok := st.Sources[id]; ok {
			total += retainedEntryBytes(string(id), source)
		}
		if owners, ok := st.SourceOwners[id]; ok {
			for _, owner := range owners {
				if owner == ownerKey {
					total += retainedEntryBytes(string(id), []string{owner})
					break
				}
			}
		}
	}
	return total
}

// Retained data includes each immutable document and its generation-index entry.
// Definition configuration and process pins remain part of the store budget.
func retainedEntryBytes(key string, value any) int64 {
	document, _ := json.Marshal(value)
	reserved, _ := json.Marshal(retainedMetadataCapacity(value))
	if len(reserved) > len(document) {
		document = reserved
	}
	encodedKey, _ := json.Marshal(key)
	// Index entries contain a quoted 64-character digest, colon, and separator.
	return int64(len(document)) + int64(len(encodedKey)) + 64 + 4
}

// Pending work reserves its bounded lifecycle fields before admission. Reads,
// expiry, and terminal bookkeeping can then finish without growing that charge.
func retainedMetadataCapacity(value any) any {
	stamp := time.Date(2000, 1, 1, 0, 0, 0, 999999999, time.FixedZone("capacity", 60*60))
	code := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
	id := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
	switch value := value.(type) {
	case storedPin:
		value.Expires = stamp
		return value
	case *storedInstance:
		copy := *value
		copy.LastAccess, copy.LastSuccess = stamp, stamp
		return &copy
	case *storedSnapshot:
		copy := *value
		copy.LastAccess = stamp
		return &copy
	case *storedProposal:
		if pendingProposal(value.State.Status) {
			copy := *value
			copy.State.UpdatedAt, copy.Lease = stamp, stamp
			copy.Fence = ^uint64(0)
			copy.State.Status = ChangesRequested
			copy.State.FailureCode = code
			return &copy
		}
	case *storedRun:
		if value.Outcome.Status == RunQueued || value.Outcome.Status == RunRunning {
			copy := *value
			copy.UpdatedAt, copy.Lease = stamp, stamp
			copy.Fence = ^uint64(0)
			copy.Outcome.Status = RunInterrupted
			copy.Outcome.FailureCode = code
			copy.Outcome.Snapshot = SnapshotID(id)
			if len(copy.Outcome.Proposals) == 0 {
				// Ingestion admits one proposal; repair revisions reuse its ID.
				copy.Outcome.Proposals = []ProposalID{ProposalID(id)}
			}
			return &copy
		}
	case SourceRevision:
		value.CapturedAt = stamp
		if len(value.Content) > 0 {
			value.ContentOmitted = true
		}
		return value
	}
	return value
}

// retainProposalOutcome keeps completion and retry receipts even when feedback
// cannot fit. Callers use compact only after a conclusive storage limit failure.
// Published evidence is committed by the publication transaction instead.
func retainProposalOutcome(st *storeState, id ProposalID, status ProposalStatus, decision ReviewDecision, code string, max int64, compact bool, orders ...[]SnapshotID) error {
	p := st.Proposals[id]
	if p == nil {
		return ErrNotFound
	}
	if status == Published || p.State.Status == Published {
		return ErrConflict
	}
	before := pipelineBytes(st, p.Address)
	p.State.Status = status
	p.State.Decision = copyJSON(decision)
	p.State.FailureCode = code
	p.State.UpdatedAt = time.Now().UTC()
	retainDecision(st, id, p)
	if !compact {
		if max == 0 || pipelineBytes(st, p.Address) <= max {
			return nil
		}
		// A rejected full outcome must not consume optional history before its
		// smaller failure receipt is considered.
		full := copyJSON(*st)
		if err := pipelineBudget(st, p.Address, max, orders...); err == nil {
			return nil
		}
		*st = full
		p = st.Proposals[id]
	}
	if pendingProposal(status) {
		p.State.Status = Failed
	}
	p.State.Decision = ReviewDecision{}
	if status != Interrupted && status != Cancelled || code == "" {
		p.State.FailureCode = "retention_budget"
	}
	retainDecision(st, id, p)
	if !compact {
		if err := pipelineBudget(st, p.Address, max, orders...); err == nil {
			return nil
		}
	}
	// The single compact receipt replaces the optional proposal body and its
	// duplicated receipts/grants. Request keys continue to resolve to this ID.
	delete(st.Proposals, id)
	if err := pipelineBudget(st, p.Address, max, orders...); err != nil && pipelineBytes(st, p.Address) > before {
		return err
	}
	// A host may have lowered the budget below already protected data. Ending
	// admitted work may shrink that state without evicting its protected evidence.
	return nil
}

func pipelineBudget(st *storeState, a Address, max int64, orders ...[]SnapshotID) error {
	if max == 0 || pipelineBytes(st, a) <= max {
		return nil
	}
	now := time.Now()
	protected := protectedSnapshots(st, now)
	definition := st.Definitions[definitionKey(a.Namespace, a.PipelineID)]
	policy := definition.Retention.Snapshots
	preferred := thinnedHistory(st, now)
	candidates := []*storedSnapshot{}
	for id, snapshot := range st.Snapshots {
		if snapshot.Info.Address.Namespace == a.Namespace && snapshot.Info.Address.PipelineID == a.PipelineID && !protected[id] {
			candidates = append(candidates, snapshot)
		}
	}
	rank := map[SnapshotID]int{}
	if len(orders) > 0 {
		for index, id := range orders[0] {
			rank[id] = index + 1
		}
	}
	rankComplete := len(rank) > 0
	for _, candidate := range candidates {
		if rank[candidate.Info.ID] == 0 {
			rankComplete = false
			break
		}
	}
	if definition.HasCustomRank && !rankComplete {
		rank = map[SnapshotID]int{}
	}
	sort.Slice(candidates, func(i, j int) bool {
		ai, aj := lifecycleEligible(st, candidates[i].Info.Address, now), lifecycleEligible(st, candidates[j].Info.Address, now)
		if ai != aj {
			return ai
		}
		if preferred[candidates[i].Info.ID] != preferred[candidates[j].Info.ID] {
			return !preferred[candidates[i].Info.ID]
		}
		if policy.Eviction == CheapestToRebuild && (!definition.HasCustomRank || !rankComplete) {
			if cmp := compareRebuildCost(candidates[i].Info.RebuildCost, candidates[j].Info.RebuildCost, policy.CostUnit); cmp != 0 {
				return cmp < 0
			}
			return candidates[i].Info.ID < candidates[j].Info.ID
		}
		a, aok := rank[candidates[i].Info.ID]
		b, bok := rank[candidates[j].Info.ID]
		if aok != bok {
			return aok
		}
		if aok && bok && a != b {
			return a < b
		}
		if policy.Eviction == OldestFirst {
			if !candidates[i].Info.CreatedAt.Equal(candidates[j].Info.CreatedAt) {
				return candidates[i].Info.CreatedAt.Before(candidates[j].Info.CreatedAt)
			}
			return candidates[i].Info.ID < candidates[j].Info.ID
		}
		if !candidates[i].LastAccess.Equal(candidates[j].LastAccess) {
			return candidates[i].LastAccess.Before(candidates[j].LastAccess)
		}
		return candidates[i].Info.ID < candidates[j].Info.ID
	})
	for _, candidate := range candidates {
		if protectedSnapshots(st, time.Now())[candidate.Info.ID] {
			continue
		}
		removeSnapshot(st, candidate.Info.ID)
		for id, p := range st.Proposals {
			if p.Address.Namespace == a.Namespace && p.Address.PipelineID == a.PipelineID && !pendingProposal(p.State.Status) && st.Snapshots[p.State.PublishedSnapshot] == nil {
				retainDecision(st, id, p)
				delete(st.Proposals, id)
			}
		}
		runProtection := protectedRuns(st, now)
		for id, r := range st.Runs {
			if r.Address.Namespace == a.Namespace && r.Address.PipelineID == a.PipelineID && !runProtection[id] && st.Snapshots[r.Outcome.Snapshot] == nil {
				delete(st.Runs, id)
			}
		}
		for key, id := range st.Builds {
			if st.Runs[id] == nil {
				delete(st.Builds, key)
			}
		}
		pruneRequests(st)
		referenced := referencedSources(st)
		ownerKey := definitionKey(a.Namespace, a.PipelineID)
		for sourceID, owners := range st.SourceOwners {
			if referenced[sourceID] {
				continue
			}
			remaining := []string{}
			removed := false
			for _, owner := range owners {
				if owner == ownerKey {
					removed = true
				} else {
					remaining = append(remaining, owner)
				}
			}
			if removed {
				if len(remaining) == 0 {
					delete(st.Sources, sourceID)
					delete(st.SourceOwners, sourceID)
				} else {
					st.SourceOwners[sourceID] = remaining
				}
			}
		}
		if pipelineBytes(st, a) <= max {
			return nil
		}
	}
	return ErrLimit
}
func removeSnapshot(st *storeState, id SnapshotID) {
	delete(st.Snapshots, id)
	for _, instance := range st.Instances {
		if instance.Head == id {
			instance.Head = ""
		}
		for selector, head := range instance.Heads {
			if head == id {
				delete(instance.Heads, selector)
			}
		}
	}
}

func pruneRequests(st *storeState) {
	for key, id := range st.Requests {
		if st.Proposals[ProposalID(id)] == nil && st.Decisions[ProposalID(id)].Submission.ID == "" {
			var run struct {
				ID   RunID
				Hash string
			}
			if json.Unmarshal([]byte(id), &run) == nil && st.Runs[run.ID] != nil {
				continue
			}
			delete(st.Requests, key)
		}
	}
}

func (c *Catalog) Collect(ctx context.Context) (RetentionReport, error) {
	var report RetentionReport
	if e := c.check(); e != nil {
		return report, e
	}
	now := time.Now()
	type candidate struct {
		snapshot storedSnapshot
		rank     float64
	}
	candidates := []candidate{}
	policies := map[string]RetentionPolicy{}
	definitions := map[string]definition{}
	rankedDefinitions := map[string]storedDefinition{}
	c.mu.Lock()
	for id, d := range c.definitions {
		policies[id] = d.retention()
		definitions[id] = d
	}
	c.mu.Unlock()
	e := c.options.Store.read(ctx, func(st *storeState) error {
		protected := protectedSnapshots(st, now)
		for id := range definitions {
			rankedDefinitions[id] = st.Definitions[definitionKey(c.options.Namespace, id)]
		}
		for id, snapshot := range st.Snapshots {
			if snapshot.Info.Address.Namespace == c.options.Namespace && definitions[snapshot.Info.Address.PipelineID] != nil && !protected[id] {
				candidates = append(candidates, candidate{snapshot: *snapshot})
			}
		}
		return nil
	})
	if e != nil {
		return report, e
	}
	for index := range candidates {
		candidate := &candidates[index]
		pipelineID := candidate.snapshot.Info.Address.PipelineID
		if definitions[pipelineID].matchesRanking(rankedDefinitions[pipelineID]) {
			candidate.rank = definitions[pipelineID].snapshotRank(candidate.snapshot.Info)
		}
	}
	e = c.options.Store.update(ctx, func(st *storeState) error {
		now = time.Now()
		// Another catalog can redefine this pipeline while Rank runs. Use the
		// current stored policy and accept ranks only for the same definition
		// and exact unprotected membership observed before callbacks.
		for id := range policies {
			policies[id] = st.Definitions[definitionKey(c.options.Namespace, id)].Retention
		}
		before, _ := json.Marshal(st)
		for id, pin := range st.Pins {
			if !pin.Expires.After(now) {
				delete(st.Pins, id)
			}
		}
		protected := protectedSnapshots(st, now)
		preferred := thinnedHistory(st, now)
		ranks := map[SnapshotID]float64{}
		rankedCounts := map[string]int{}
		validRanks := map[string]bool{}
		for pipelineID, original := range rankedDefinitions {
			current := st.Definitions[definitionKey(c.options.Namespace, pipelineID)]
			validRanks[pipelineID] = definitions[pipelineID].matchesRanking(current) && original.LifecycleVersion == current.LifecycleVersion && original.Revision == current.Revision && original.RankingPolicyID == current.RankingPolicyID && digest(original.Retention) == digest(current.Retention)
		}
		for _, candidate := range candidates {
			ranks[candidate.snapshot.Info.ID] = candidate.rank
			rankedCounts[candidate.snapshot.Info.Address.PipelineID]++
		}
		currentCounts := map[string]int{}
		currentCandidates := []candidate{}
		for id, snapshot := range st.Snapshots {
			pipelineID := snapshot.Info.Address.PipelineID
			if snapshot.Info.Address.Namespace != c.options.Namespace || definitions[pipelineID] == nil || protected[id] {
				continue
			}
			currentCounts[pipelineID]++
			if _, ok := ranks[id]; !ok {
				validRanks[pipelineID] = false
			}
			currentCandidates = append(currentCandidates, candidate{snapshot: *snapshot})
		}
		for pipelineID, count := range rankedCounts {
			if count != currentCounts[pipelineID] {
				validRanks[pipelineID] = false
			}
		}
		candidates = currentCandidates
		for index := range candidates {
			if validRanks[candidates[index].snapshot.Info.Address.PipelineID] {
				candidates[index].rank = ranks[candidates[index].snapshot.Info.ID]
			}
		}
		sort.Slice(candidates, func(i, j int) bool {
			a, b := candidates[i], candidates[j]
			// Budgets cover the entire pipeline, so thinning and eviction
			// priority must span keys before applying each key's count floor.
			ap, bp := a.snapshot.Info.Address.PipelineID, b.snapshot.Info.Address.PipelineID
			if ap != bp {
				return ap < bp
			}
			aa, ba := lifecycleEligible(st, a.snapshot.Info.Address, now), lifecycleEligible(st, b.snapshot.Info.Address, now)
			if aa != ba {
				return aa
			}
			if preferred[a.snapshot.Info.ID] != preferred[b.snapshot.Info.ID] {
				return !preferred[a.snapshot.Info.ID]
			}
			if a.rank != b.rank {
				return a.rank < b.rank
			}
			policy := policies[a.snapshot.Info.Address.PipelineID]
			if policy.Snapshots.Eviction == CheapestToRebuild {
				if cmp := compareRebuildCost(a.snapshot.Info.RebuildCost, b.snapshot.Info.RebuildCost, policy.Snapshots.CostUnit); cmp != 0 {
					return cmp < 0
				}
				return a.snapshot.Info.ID < b.snapshot.Info.ID
			}
			if policy.Snapshots.Eviction == OldestFirst {
				if !a.snapshot.Info.CreatedAt.Equal(b.snapshot.Info.CreatedAt) {
					return a.snapshot.Info.CreatedAt.Before(b.snapshot.Info.CreatedAt)
				}
				return a.snapshot.Info.ID < b.snapshot.Info.ID
			}
			if !a.snapshot.LastAccess.Equal(b.snapshot.LastAccess) {
				return a.snapshot.LastAccess.Before(b.snapshot.LastAccess)
			}
			return a.snapshot.Info.ID < b.snapshot.Info.ID
		})
		// Protected current heads do not consume the per-instance history
		// allowance. Unreferenced cache heads remain eligible for collection.
		counts := map[string]int{}
		for _, s := range st.Snapshots {
			instance := st.Instances[addressKey(s.Info.Address)]
			if instance != nil {
				current := s.Info.ID == instance.Head
				for _, head := range instance.Heads {
					if s.Info.ID == head {
						current = true
						break
					}
				}
				if !current || !protected[s.Info.ID] {
					counts[addressKey(s.Info.Address)]++
				}
			}
		}
		for _, candidate := range candidates {
			id := candidate.snapshot.Info.ID
			snapshot := st.Snapshots[id]
			if snapshot == nil || protected[id] {
				continue
			}
			p := policies[snapshot.Info.Address.PipelineID]
			key := addressKey(snapshot.Info.Address)
			eligible := counts[key] > p.Snapshots.KeepLast && !preferred[id] || p.Snapshots.MaxAge > 0 && now.Sub(snapshot.Info.CreatedAt) > p.Snapshots.MaxAge || p.Snapshots.IdleTTL > 0 && now.Sub(snapshot.LastAccess) > p.Snapshots.IdleTTL
			definition := st.Definitions[definitionKey(snapshot.Info.Address.Namespace, snapshot.Info.Address.PipelineID)]
			if definition.Mode == Ephemeral || lifecycleEligible(st, snapshot.Info.Address, now) {
				eligible = true
			}
			if p.Budget.MaxBytes > 0 && pipelineBytes(st, snapshot.Info.Address) > p.Budget.MaxBytes {
				eligible = true
			}
			if eligible {
				removeSnapshot(st, id)
				report.Snapshots++
				counts[key]--
			}
		}
		for id, p := range st.Proposals {
			policy, ok := policies[p.Address.PipelineID]
			if !ok || p.Address.Namespace != c.options.Namespace {
				continue
			}
			if pendingProposal(p.State.Status) {
				continue
			}
			if st.Snapshots[p.State.PublishedSnapshot] != nil {
				continue
			}
			ttl := policy.History.RejectedProposalTTL
			if p.State.Status == Published {
				ttl = policy.History.DecisionTTL
			}
			if lifecycleEligible(st, p.Address, now) || ttl > 0 && now.Sub(p.State.UpdatedAt) > ttl {
				retainDecision(st, id, p)
				delete(st.Proposals, id)
				report.Proposals++
			}
		}
		runProtection := protectedRuns(st, now)
		for id, run := range st.Runs {
			policy, ok := policies[run.Address.PipelineID]
			if !ok || run.Address.Namespace != c.options.Namespace || run.Outcome.Status == RunQueued || run.Outcome.Status == RunRunning {
				continue
			}
			if runProtection[id] {
				continue
			}
			if lifecycleEligible(st, run.Address, now) || policy.History.RunDetailsTTL > 0 && now.Sub(run.UpdatedAt) > policy.History.RunDetailsTTL {
				delete(st.Runs, id)
				report.Runs++
			}
		}
		contentNeeded := map[SourceRevisionID]bool{}
		for _, snapshot := range st.Snapshots {
			policy, known := policies[snapshot.Info.Address.PipelineID]
			if snapshot.Info.Address.Namespace != c.options.Namespace || !known || policy.Sources.EvidenceMode != ReferenceMetadata {
				for id := range snapshotSources(st, snapshot) {
					contentNeeded[id] = true
				}
			}
		}
		for _, p := range st.Proposals {
			if retainsProposalDependencies(p.State.Status) {
				for id := range proposalSources(st, p) {
					contentNeeded[id] = true
				}
			}
		}
		for _, run := range st.Runs {
			if run.Outcome.Status == RunQueued || run.Outcome.Status == RunRunning {
				for _, b := range run.Manifest.Bindings {
					contentNeeded[b.Revision] = true
				}
			}
		}
		referenced := referencedSources(st)
		for id, source := range st.Sources {
			if referenced[id] {
				if !contentNeeded[id] && len(source.Content) > 0 {
					source.Content = nil
					source.ContentOmitted = true
					st.Sources[id] = source
				}
				continue
			}
			owners := st.SourceOwners[id]
			eligible := len(owners) > 0
			ownedHere := false
			for _, owner := range owners {
				definition, ok := st.Definitions[owner]
				if !ok {
					eligible = false
					continue
				}
				ttl := definition.Retention.Sources.UnreferencedTTL
				if ttl <= 0 || now.Sub(source.CapturedAt) <= ttl {
					eligible = false
				}
				for pipelineID := range policies {
					if owner == definitionKey(c.options.Namespace, pipelineID) {
						ownedHere = true
					}
				}
			}
			if eligible && ownedHere {
				delete(st.Sources, id)
				delete(st.SourceOwners, id)
				report.Sources++
			}
		}
		referencedDecisions := map[ProposalID]bool{}
		for _, snapshot := range st.Snapshots {
			for _, id := range snapshot.Decisions {
				referencedDecisions[id] = true
			}
		}
		for id, decision := range st.Decisions {
			policy, ok := policies[decision.Address.PipelineID]
			if !ok || decision.Address.Namespace != c.options.Namespace || st.Proposals[id] != nil || st.Snapshots[decision.Snapshot] != nil || referencedDecisions[id] {
				continue
			}
			if ttl := policy.History.DecisionTTL; lifecycleEligible(st, decision.Address, now) || ttl > 0 && now.Sub(decision.UpdatedAt) > ttl {
				delete(st.Decisions, id)
			}
		}
		pruneRequests(st)
		for key, id := range st.Builds {
			if st.Runs[id] == nil {
				delete(st.Builds, key)
			}
		}
		after, _ := json.Marshal(st)
		report.BytesReclaimed = int64(len(before) - len(after))
		return nil
	})
	return report, e
}

// Pin retains a named immutable snapshot until closed (and renews its lease).
// It is useful for host workflows that retain evidence without an access handle.
func (v *ReadView[T]) Pin(ctx context.Context, name string) (*Pin, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if e := v.check(ctx); e != nil {
		return nil, e
	}
	if !validText(name) {
		return nil, ErrInvalidKey
	}
	id, e := v.catalog.addPin(ctx, v.info.ID, v.lease, name)
	if e != nil {
		return nil, e
	}
	return &Pin{catalog: v.catalog, id: id}, nil
}

type Pin struct {
	catalog *Catalog
	id      string
}

func (p *Pin) Close() error { return p.catalog.dropPin(p.id) }

func (p *Pipeline[K, T]) budgetOrder(ctx context.Context) ([]SnapshotID, error) {
	type item struct {
		info SnapshotInfo
		last time.Time
		rank float64
	}
	items := []item{}
	var lifecycleVersion uint64
	e := p.catalog.options.Store.read(ctx, func(st *storeState) error {
		lifecycleVersion = st.Definitions[definitionKey(p.catalog.options.Namespace, p.spec.ID)].LifecycleVersion
		for _, snapshot := range st.Snapshots {
			if snapshot.Info.Address.Namespace == p.catalog.options.Namespace && snapshot.Info.Address.PipelineID == p.spec.ID {
				items = append(items, item{info: copyJSON(snapshot.Info), last: snapshot.LastAccess})
			}
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	for index := range items {
		items[index].rank = p.snapshotRank(items[index].info)
	}
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if a.rank != b.rank {
			return a.rank < b.rank
		}
		if p.policy.Snapshots.Eviction == CheapestToRebuild {
			if cmp := compareRebuildCost(a.info.RebuildCost, b.info.RebuildCost, p.policy.Snapshots.CostUnit); cmp != 0 {
				return cmp < 0
			}
			return a.info.ID < b.info.ID
		}
		if p.policy.Snapshots.Eviction == OldestFirst {
			if !a.info.CreatedAt.Equal(b.info.CreatedAt) {
				return a.info.CreatedAt.Before(b.info.CreatedAt)
			}
			return a.info.ID < b.info.ID
		}
		if !a.last.Equal(b.last) {
			return a.last.Before(b.last)
		}
		return a.info.ID < b.info.ID
	})
	order := make([]SnapshotID, 0, len(items))
	for _, item := range items {
		order = append(order, item.info.ID)
	}
	// Publish only a completed plan. User callbacks never run under orderMu.
	p.orderMu.Lock()
	p.orderPlan = snapshotOrderPlan{LifecycleVersion: lifecycleVersion, LifecyclePolicy: digest(p.policy.Lifecycle), Namespace: p.catalog.options.Namespace, Pipeline: p.spec.ID, Revision: p.spec.Revision, Registration: p.rankingPolicyID, Eviction: p.policy.Snapshots.Eviction, Unit: p.policy.Snapshots.CostUnit, Thinning: p.policy.Snapshots.Thinning, IDs: append([]SnapshotID(nil), order...)}
	p.orderMu.Unlock()
	return order, nil
}

// Completed plans are private to one registered definition and ranking policy.
// They name exact snapshots; incomplete candidate coverage falls back to cost.
type snapshotOrderPlan struct {
	LifecycleVersion uint64
	LifecyclePolicy  string
	Namespace        string
	Pipeline         string
	Revision         string
	Registration     string
	Eviction         Eviction
	Unit             CostUnit
	Thinning         HistoryThinning
	IDs              []SnapshotID
}

func (p *Pipeline[K, T]) lastBudgetOrder() snapshotOrderPlan {
	p.orderMu.Lock()
	defer p.orderMu.Unlock()
	plan := p.orderPlan
	plan.IDs = append([]SnapshotID(nil), plan.IDs...)
	return plan
}
func (plan snapshotOrderPlan) order(st *storeState, address Address) []SnapshotID {
	definition := st.Definitions[definitionKey(address.Namespace, address.PipelineID)]
	if plan.Registration == "" || plan.Eviction != CheapestToRebuild || !plan.matches(definition, address.Namespace, address.PipelineID) {
		return nil
	}
	return plan.IDs
}

// currentBudgetOrder validates ordinary admission/publication's completed plan
// against the definition stored in the transaction. Built-in orders are cheap
// to derive from current metadata and do not need a precomputed plan.
func (p *Pipeline[K, T]) currentBudgetOrder(st *storeState, ids []SnapshotID) []SnapshotID {
	plan := p.lastBudgetOrder()
	definition := st.Definitions[definitionKey(p.catalog.options.Namespace, p.spec.ID)]
	if !definition.HasCustomRank || plan.Registration == "" || !slices.Equal(ids, plan.IDs) || !plan.matches(definition, p.catalog.options.Namespace, p.spec.ID) {
		return nil
	}
	return ids
}

func (plan snapshotOrderPlan) matches(definition storedDefinition, namespace, pipeline string) bool {
	return plan.LifecycleVersion == definition.LifecycleVersion && plan.LifecyclePolicy == digest(definition.Retention.Lifecycle) && plan.Namespace == namespace && plan.Pipeline == pipeline && plan.Revision == definition.Revision && plan.Registration == definition.RankingPolicyID && plan.Eviction == definition.Retention.Snapshots.Eviction && plan.Unit == definition.Retention.Snapshots.CostUnit && plan.Thinning == definition.Retention.Snapshots.Thinning
}
