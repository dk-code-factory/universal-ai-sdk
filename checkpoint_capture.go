package agents

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strconv"
)

// CheckpointCaptureOptions selects an independent storage lineage and finite
// reader ceilings. Parent is an immutable prior artifact, never live authority.
// With no parent, StoreID defaults to a fresh identity and generation is one.
// Copied Go storage is capped at eight times ReadLimits.MaxBytes, narrowed by
// MaxValidationBytes and a 1 GiB ceiling; encoded bytes obey MaxBytes.
type CheckpointCaptureOptions struct {
	StoreID    string
	Parent     *Checkpoint
	ReadLimits CheckpointReadLimits
}

// CaptureCheckpointWithOptions captures the same certified owner cut while
// explicitly selecting its destination lineage. It never opens or writes a store.
func (h *Collaboration) CaptureCheckpointWithOptions(ctx context.Context, options CheckpointCaptureOptions) (*Checkpoint, error) {
	if ctx == nil {
		return nil, checkpointFailure(errCheckpointInvalid, "capture_context", nil)
	}
	if err := ctx.Err(); err != nil {
		return nil, checkpointFailure(errCheckpointInvalid, "capture_context", err)
	}
	if h == nil {
		return nil, checkpointFailure(errCheckpointInvalid, "capture_collaboration", nil)
	}
	var c *Checkpoint
	var err error
	func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.journal == nil {
			err = checkpointFailure(errCheckpointUnsupported, "capture_journal_disabled", nil)
			return
		}
		c, err = h.captureCheckpointLocked(options)
	}()
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, checkpointFailure(errCheckpointInvalid, "capture_context", err)
	}
	return c, nil
}

// Lock the original controllers, including retired owners, in SDK identity order.
// Native publication cannot cross the cut while their execution owners are held.
func (h *Collaboration) captureCheckpointLocked(options CheckpointCaptureOptions) (*Checkpoint, error) {
	codec, err := newCheckpointDocumentCodec(checkpointReadLimits(options.ReadLimits))
	if err != nil {
		return nil, err
	}
	fail := func() (*Checkpoint, error) {
		return nil, checkpointFailure(errCheckpointUnsupported, "capture_owner_coverage", nil)
	}
	if h.prepared || h.checkpointOwners == nil || h.checkpointOwners.failed || len(h.checkpointOwners.pendingWorks) != 0 {
		return fail()
	}
	controllers := map[string]*controller{}
	for lease := range h.checkpointOwners.members {
		controllers[lease.agent.c.id] = lease.agent.c
	}
	for _, lease := range h.leases {
		controllers[lease.agent.c.id] = lease.agent.c
	}
	for _, w := range h.work {
		if w.lease != nil {
			controllers[w.lease.agent.c.id] = w.lease.agent.c
		}
		for _, a := range allWorkAssignments(w) {
			if a.lease != nil {
				controllers[a.lease.agent.c.id] = a.lease.agent.c
			}
		}
	}
	for r := range h.checkpointOwners.native {
		if r.intent.lease != nil {
			controllers[r.intent.lease.agent.c.id] = r.intent.lease.agent.c
		}
	}
	ids := make([]string, 0, len(controllers))
	for id := range controllers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		controllers[id].mu.Lock()
	}
	defer func() {
		for i := len(ids) - 1; i >= 0; i-- {
			controllers[ids[i]].mu.Unlock()
		}
	}()
	observers := map[string]*checkpointNativeObserver{}
	if len(h.checkpointOwners.native) != h.nativeActive {
		return fail()
	}
	for request, observer := range h.checkpointOwners.native {
		if request.checkpoint != observer || observer == nil {
			return fail()
		}
		observers[observer.id] = observer
	}
	addIntent := func(r *collaborationIntentRequest) bool {
		if r == nil {
			return true
		}
		if r.checkpoint == nil || r.checkpoint.journal != h.journal {
			return false
		}
		observers[r.checkpoint.id] = r.checkpoint
		return true
	}
	for _, q := range h.intentQueues {
		if !addIntent(q.busy) {
			return fail()
		}
		for _, list := range q.byWork {
			for _, r := range list {
				if !addIntent(r) {
					return fail()
				}
			}
		}
	}
	for _, c := range controllers {
		messages := slices.Clone(c.queue)
		if c.running != nil {
			messages = append(messages, c.running)
		}
		for _, message := range messages {
			if message.correlation.CollaborationID != h.id {
				continue
			}
			if message.checkpoint == nil || message.checkpoint.journal != h.journal {
				return fail()
			}
			observers[message.checkpoint.id] = message.checkpoint
		}
	}
	nativeIDs := make([]string, 0, len(observers))
	for id := range observers {
		nativeIDs = append(nativeIDs, id)
	}
	slices.Sort(nativeIDs)
	for _, id := range nativeIDs {
		observers[id].mu.Lock()
	}
	defer func() {
		for i := len(nativeIDs) - 1; i >= 0; i-- {
			observers[nativeIDs[i]].mu.Unlock()
		}
	}()
	for _, observer := range observers {
		if observer.err != nil {
			return fail()
		}
	}
	h.journal.producerMu.Lock()
	defer h.journal.producerMu.Unlock()
	// Bound copied Go storage before the journal reader allocates detached rows.
	// Encoded artifact bytes retain their independent reader-owned ceiling.
	h.journal.mu.Lock()
	view := checkpointStateDocument{Records: h.journal.rows, Journal: h.journal.snapshot}
	budget := min(uint64(codec.limits.MaxBytes)*8, codec.limits.MaxValidationBytes, 1<<30)
	reservations := uint64(len(h.journal.reservations))*(uint64(reflect.TypeOf(checkpointJournalReservationRecord{}).Size())+512) + 2048
	fits := reservations <= budget
	if fits {
		budget -= reservations
		fits = checkpointCaptureFits(reflect.ValueOf(&view), &budget, 0)
	}
	h.journal.mu.Unlock()
	if !fits {
		return nil, checkpointFailure(errCheckpointLimit, "capture_copy_bytes", nil)
	}
	snapshot, rows, err := h.journal.read()
	if err != nil {
		return nil, err
	}
	historicalCut, covered := h.checkpointRecoveryCoverageLocked(snapshot, codec.limits)
	if !covered {
		return fail()
	}
	if !h.checkpointCoverageLocked(snapshot, rows, controllers) {
		return fail()
	}
	physical := map[string]checkpointPhysicalRecord{}
	physicalSequence := map[string]uint64{}
	for _, record := range snapshot.Records {
		if record.Native != nil {
			physical[record.Native.IntentID] = record.Native.Physical
			physicalSequence[record.Native.IntentID] = record.Sequence
		}
	}
	for id, observer := range observers {
		if !reflect.DeepEqual(physical[id], observer.physical) {
			return fail()
		}
	}
	for id, p := range physical {
		if !p.Settled && observers[id] == nil && physicalSequence[id] > historicalCut {
			return fail()
		}
	}
	identity := checkpointDocumentIdentity{CheckpointID: newID(), StoreID: options.StoreID, Generation: 1, JournalFirst: 1}
	if options.Parent != nil {
		p := options.Parent.candidate
		if p == nil || p.envelope.Header.CollaborationID != h.id {
			return nil, checkpointFailure(errCheckpointConflict, "capture_parent", nil)
		}
		v := p.envelope.Header
		if options.StoreID != "" && options.StoreID != v.StoreID || v.Generation == ^uint64(0) || !v.Position.precedes(snapshot.Position) {
			return nil, checkpointFailure(errCheckpointConflict, "capture_parent", nil)
		}
		identity.StoreID, identity.Generation, identity.ParentGeneration = v.StoreID, v.Generation+1, v.Generation
		identity.ParentPayloadDigest, identity.ParentArtifactDigest = v.PayloadDigest, p.artifactDigest
	}
	if identity.StoreID == "" {
		identity.StoreID = newID()
	}
	features := checkpointTimeFeatures()
	if h.recovery != nil || h.peers != nil && h.coordinator == nil {
		features = checkpointRecoveryFeatures()
	}
	if slices.ContainsFunc(snapshot.Records, func(r checkpointJournalRecord) bool {
		return r.HistoricalDisposition != nil || r.Recovery != nil && r.Recovery.SourceCheckpointID != ""
	}) {
		features = checkpointDispositionFeatures()
	}
	d := checkpointStateDocument{Schema: 1, Identity: identity, OriginID: snapshot.OriginID, CollaborationID: h.id, Features: features, Position: snapshot.Position, Content: snapshot.Options.Content, Records: rows, Journal: snapshot}
	d.Time, err = h.checkpointRecoveryTimeLocked()
	if err != nil {
		return nil, err
	}
	if options.Parent != nil {
		parent, e := checkpointDecodeDocumentData(options.Parent.candidate.envelope.Payload, codec.limits)
		if e != nil {
			return nil, e
		}
		if parent.Time != nil && checkpointStampBefore(d.Time.Captured, parent.Time.Captured) {
			return nil, checkpointFailure(errCheckpointConflict, "capture_clock", nil)
		}
	}
	for _, row := range rows {
		if row.Lifecycle != nil {
			d.Lifecycle = *row.Lifecycle
		}
	}
	if err = checkpointValidateDocument(d, codec.limits); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return nil, checkpointFailure(errCheckpointInvalid, "capture_encode", nil)
	}
	header := checkpointHeader{CheckpointID: identity.CheckpointID, StoreID: identity.StoreID, CollaborationID: h.id, Generation: identity.Generation, ParentGeneration: identity.ParentGeneration, ParentPayloadDigest: identity.ParentPayloadDigest, ParentArtifactDigest: identity.ParentArtifactDigest, JournalFirst: 1, Position: d.Position, RequiredFeatures: d.Features, Content: d.Content.Policy}
	candidate, err := codec.encode(header, raw)
	if err != nil {
		return nil, err
	}
	return &Checkpoint{candidate: candidate}, nil
}

func (h *Collaboration) checkpointCoverageLocked(snapshot checkpointJournalSnapshot, rows []checkpointStateRecord, controllers map[string]*controller) bool {
	index := map[string]checkpointStateRecord{}
	for _, row := range rows {
		index[row.Kind+":"+row.ID] = row
	}
	match := func(row checkpointStateRecord) bool {
		actual, ok := index[row.Kind+":"+row.ID]
		actual.Version, row.Version = 0, 0
		return ok && reflect.DeepEqual(actual, row)
	}
	if len(h.work) != len(h.checkpointOwners.works) {
		return false
	}
	policy := index["policy:owner-configuration"].Policy
	if policy == nil || policy.Configuration == nil {
		return false
	}
	configuration, err := h.checkpointConfiguration(snapshot.Options.PolicyRequirements)
	if err != nil {
		return false
	}
	held := make([]*controller, 0, len(controllers))
	for _, c := range controllers {
		held = append(held, c)
	}
	configuration.Recipes, err = h.checkpointRecipes(snapshot.Options.Content, held...)
	if configuration.Recipes != nil && policy.Configuration.Recipes != nil {
		configuration.Recipes.Revision = policy.Configuration.Recipes.Revision
	}
	configuration.OwnershipRevision = policy.Configuration.OwnershipRevision
	configuration.ParticipantPolicyRevision = policy.Configuration.ParticipantPolicyRevision
	if err != nil || !reflect.DeepEqual(configuration, *policy.Configuration) {
		return false
	}
	life := index["lifecycle:lifecycle"].Lifecycle
	if life == nil || life.Done != h.finished || life.Stopping != h.stopping || (life.Intake == "open") != h.accepting {
		return false
	}
	for _, owner := range h.checkpointOwners.members {
		if !match(owner.row) {
			return false
		}
	}
	for alias, lease := range h.leases {
		if _, ok := h.checkpointOwners.members[lease]; !ok {
			return false
		}
		v := index["participant:"+lease.agent.c.id].Participant
		if v == nil || !v.Current || v.Participant != alias || v.LeaseRevision != lease.revision || lease.agent.c.membership != lease {
			return false
		}
		if tools := lease.agent.c.collaborationTools; tools != nil {
			if !match(checkpointOperation(alias, lease, tools.grantRevision, tools.grants, "active")) {
				return false
			}
		}
	}
	for _, w := range h.work {
		owner, ok := h.checkpointOwners.works[w]
		state := w.row.State
		if w.assigned != nil {
			state = string(w.assigned.row.Status)
		}
		if state == "admitted" {
			state = "pending"
		}
		if !ok || !match(owner.row) || owner.row.Work == nil || owner.row.Work.State != state {
			return false
		}
		if w.assigned != nil && owner.row.Work.OwnerRevision != w.assigned.row.Revision {
			return false
		}
		for _, a := range allWorkAssignments(w) {
			v := a.row
			if !a.historical {
				v.Unowned = a.lease == nil
			}
			v.Retired, v.ContinuationBlocked = a.retired, a.blocked
			p, err := checkpointProjectAssignment(snapshot.Options.Content, w.row.WorkID, v, a.content)
			if a.historical {
				// Omitted source strings are unknown, not known empty values. The
				// immutable source owner certifies their original markers.
				actual := index["assignment:"+v.AssignmentID+"-"+strconv.FormatUint(v.Epoch, 10)].Assignment
				if actual != nil && v.Responsibility == "" && actual.Responsibility.State != "included" {
					p.Responsibility = actual.Responsibility
				}
				if actual != nil && a.content == "" && actual.Content.State != "included" {
					p.Content = actual.Content
				}
			}
			// Fence observations bind the last physical intent, which can be a
			// reminder distinct from the assignment's announcement task.
			if h.ownership != nil {
				for _, f := range h.ownership.fences {
					if f.assignment == a && len(f.row.TaskIDs) > 0 {
						p.TaskID = f.row.TaskIDs[len(f.row.TaskIDs)-1]
					}
				}
			}
			if actual := index["assignment:"+v.AssignmentID+"-"+strconv.FormatUint(v.Epoch, 10)].Assignment; actual != nil && actual.TaskID == "" && p.TaskID != "" {
				proven := slices.ContainsFunc(snapshot.Records, func(r checkpointJournalRecord) bool {
					return r.Native != nil && r.Native.Physical.TaskID == p.TaskID && r.Native.Physical.WorkID == p.WorkID && r.Native.Physical.AssignmentID == p.AssignmentID && r.Native.Physical.Epoch == p.Epoch
				})
				if !proven {
					return false
				}
				p.TaskID = ""
			}
			if err != nil || !match(checkpointStateRecord{Kind: "assignment", ID: v.AssignmentID + "-" + strconv.FormatUint(v.Epoch, 10), Assignment: &p}) {
				return false
			}
		}
		if w.assigned != nil {
			for _, report := range w.assigned.reports {
				if report.checkpoint == nil || report.checkpoint.row.Incomplete {
					return false
				}
			}
		}
	}
	for _, owner := range h.checkpointOwners.capabilities {
		if owner.row.Grant != nil && owner.row.Grant.Kind == "operation" {
			continue
		}
		if !match(owner.row) {
			return false
		}
	}
	for _, c := range controllers {
		messages := slices.Clone(c.queue)
		if c.running != nil {
			messages = append(messages, c.running)
		}
		for _, message := range messages {
			if message.correlation.CollaborationID == h.id && (message.checkpoint == nil || message.checkpoint.journal != h.journal) {
				return false
			}
		}
	}
	for _, record := range snapshot.Records {
		if record.Native != nil && record.Native.Incomplete || record.Callback != nil && record.Callback.Incomplete || record.Coordinator != nil && record.Coordinator.Incomplete || record.StatusPolicy != nil && record.StatusPolicy.Incomplete || record.Supervisor != nil && record.Supervisor.Incomplete {
			return false
		}
		for _, change := range record.Changes {
			if change.After.Physical != nil && change.After.Physical.Handler != nil && change.After.Physical.Handler.Incomplete {
				return false
			}
		}
	}
	if h.limits != nil && (h.limits.checkpoint == nil || h.limits.checkpoint.failed.Load()) {
		return false
	}
	if h.limits != nil && len(h.limits.order) > 0 {
		live, err := h.limits.checkpointRow()
		if err != nil {
			return false
		}
		v := live.Limit.Lifetime
		var latest *checkpointLifetime
		for _, row := range rows {
			if row.Limit != nil && row.Limit.Lifetime != nil && (latest == nil || row.Limit.Lifetime.Revision > latest.Revision) {
				latest = row.Limit.Lifetime
			}
		}
		if latest == nil || latest.Accepted != v.Accepted || latest.Reserved != v.Reserved || latest.InFlight != v.InFlight || latest.Claims != v.Claims || !reflect.DeepEqual(latest.Exhaustion, v.Exhaustion) {
			return false
		}
		for _, work := range v.Work {
			row := index["limit:"+checkpointLifetimeID(work.WorkID)].Limit
			if row == nil || row.Lifetime == nil || len(row.Lifetime.Work) != 1 || !reflect.DeepEqual(row.Lifetime.Work[0], work) {
				return false
			}
		}
	}
	callbacks := 0
	callbackFacts := map[string]*checkpointCallbackRecord{}
	callbackSequence := map[string]uint64{}
	for _, record := range snapshot.Records {
		if record.Callback != nil {
			callbackFacts[record.Callback.ID] = record.Callback
			callbackSequence[record.Callback.ID] = record.Sequence
		}
	}
	pendingCallbacks := 0
	var historicalCut uint64
	if h.recovery != nil {
		historicalCut = h.recovery.Source.Header().Position.JournalSequence
	}
	for id, fact := range callbackFacts {
		if fact.Phase != "returned" && callbackSequence[id] > historicalCut {
			pendingCallbacks++
		}
	}
	if pendingCallbacks != len(h.checkpointOwners.callbacks) {
		return false
	}
	for observer, callback := range h.checkpointOwners.callbacks {
		if callback.checkpoint != observer || observer.err != nil || !reflect.DeepEqual(callbackFacts[observer.row.ID], &observer.row) {
			return false
		}
		if callback.active {
			callbacks++
		}
	}
	if h.coordinator != nil {
		for _, claim := range h.coordinator.pipeline {
			if claim.pending {
				callbacks++
			}
		}
	}
	if callbacks != h.callbackActive {
		return false
	}
	if h.coordinator != nil {
		for alias, values := range h.coordinator.metadata {
			if _, ok := h.checkpointOwners.capabilities["metadata:"+alias]; !ok {
				return false
			}
			v := index["metadata:"+alias].Metadata
			projected, err := h.checkpointOwnedMetadata(alias, values)
			if retained, ok := h.checkpointRecoveryMetadataLocked(index["metadata:"+alias], values); ok {
				projected = retained
			}
			if err != nil || v == nil || !reflect.DeepEqual(v.Values, projected) {
				return false
			}
		}
		if p := h.coordinator.participants; p != nil {
			for _, g := range p.grants {
				row, err := checkpointAccess(g)
				if actual := index["grant:"+row.ID].Grant; actual != nil && row.Grant != nil {
					row.Grant.Uses = actual.Uses
				}
				if err != nil || !match(row) {
					return false
				}
			}
			for _, permit := range p.permits {
				row, err := checkpointPermit(permit)
				if actual := index["grant:"+row.ID].Grant; actual != nil && row.Grant != nil {
					row.Grant.Uses = actual.Uses
				}
				if err != nil || !match(row) {
					return false
				}
			}
		}
		for _, r := range h.coordinator.pipeline {
			if r.checkpoint == nil || !match(r.checkpoint.row) {
				return false
			}
		}
		for _, r := range h.coordinator.replacementOrder {
			if r.historical {
				continue // Exact imported prefix and canonical W3 facts cover the old callback.
			}
			if r.checkpoint == nil || r.checkpoint.request == nil {
				return false
			}
		}
		for _, r := range h.coordinator.records {
			if r.checkpoint == nil || r.checkpoint.err != nil {
				return false
			}
		}
	}
	if h.peers != nil {
		for name, aliases := range h.peers.groups {
			row := index["group:"+name].Group
			if row == nil || !reflect.DeepEqual(row.Participants, aliases) {
				return false
			}
		}
		for _, r := range h.peers.routes {
			if h.coordinator == nil && !r.historical {
				if r.checkpoint == nil || !match(r.checkpoint.row) {
					return false
				}
				projected, err := h.checkpointPeerProposalRow(r)
				if err != nil || !reflect.DeepEqual(projected.Proposal, r.checkpoint.row.Proposal) {
					return false
				}
			}
			for _, d := range r.deliveries {
				if d.checkpoint == nil {
					return false
				}
			}
		}
	}
	if h.ownership != nil {
		for _, f := range h.ownership.fences {
			if f.historical != nil {
				continue // Exact original owner coverage was checked against Source.
			}
			if f.checkpoint == nil || !match(f.checkpoint.row) {
				return false
			}
			live := f.row
			live.PhysicalSettled = h.fenceSettledLocked(f)
			v, err := checkpointProjectFence(snapshot.Options.Content, live)
			v.OwnershipRevision = f.checkpoint.row.Fence.OwnershipRevision
			if err != nil || !reflect.DeepEqual(v, *f.checkpoint.row.Fence) {
				return false
			}
		}
		for _, e := range h.ownership.effects {
			if e.historical != nil {
				continue
			}
			if e.checkpoint == nil || !match(e.checkpoint.row) {
				return false
			}
			v := checkpointProjectEffect(e.row)
			v.OwnershipRevision = e.checkpoint.row.Effect.OwnershipRevision
			if !reflect.DeepEqual(v, *e.checkpoint.row.Effect) {
				return false
			}
		}
	}
	if h.liveness != nil {
		for _, r := range h.liveness.rows {
			row, err := checkpointLivenessRow(r)
			if err != nil || r.checkpoint == nil || !match(row) {
				return false
			}
		}
	}
	if h.supervisor != nil {
		for _, r := range h.supervisor.records {
			if r.historical {
				continue // Covered by the exact imported source prefix and W3 owners.
			}
			if r.checkpoint == nil || r.checkpoint.incomplete {
				return false
			}
		}
	}
	return true
}

func checkpointCaptureFits(v reflect.Value, remaining *uint64, depth int) bool {
	if depth > 64 {
		return false
	}
	charge := func(n uint64) bool {
		if n > *remaining {
			return false
		}
		*remaining -= n
		return true
	}
	switch v.Kind() {
	case reflect.String:
		return charge(uint64(v.Len()))
	case reflect.Pointer:
		return v.IsNil() || charge(uint64(v.Type().Elem().Size())) && checkpointCaptureFits(v.Elem(), remaining, depth+1)
	case reflect.Slice:
		if uint64(v.Len()) > *remaining/max(1, uint64(v.Type().Elem().Size())) {
			return false
		}
		if !charge(uint64(v.Len()) * uint64(v.Type().Elem().Size())) {
			return false
		}
		for i := 0; i < v.Len(); i++ {
			if !checkpointCaptureFits(v.Index(i), remaining, depth+1) {
				return false
			}
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if !checkpointCaptureFits(v.Field(i), remaining, depth+1) {
				return false
			}
		}
	case reflect.Bool, reflect.Int64, reflect.Uint8, reflect.Uint32, reflect.Uint64, reflect.Float64:
	default:
		return false
	}
	return true
}
