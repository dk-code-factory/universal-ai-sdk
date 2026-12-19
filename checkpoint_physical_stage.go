package agents

import (
	"context"
	"encoding/json"
)

// The stage retains only immutable source bytes. Materialization creates the
// ordinary W3 owners, with no task handles, callbacks, workers or rebound IDs.
type checkpointPhysicalPlan struct {
	data   string
	limits checkpointReadLimits
}

// Historical facts belong to the canonical fence/effect, rather than a second
// physical registry. Source.Version is a DTO version or observation sequence;
// it is never substituted for an original work, fence or ownership revision.
type ownershipHistorical struct {
	Source            checkpointReference
	WorkRevision      uint64
	OwnershipRevision uint64
	Work              *checkpointWorkRecord
	Assignment        *checkpointAssignmentRecord
	Member            *checkpointParticipantRecord
	Fence             *checkpointFenceRecord
	Effect            *checkpointEffectRecord
	PostCutUnknown    bool
	Lineage           string
	Facts             []checkpointHistoricalFact
}

// Closed D1 payloads retain return, accounting, ledger, publication, semantic
// terminal and effect disposition independently. None contains a callable owner.
type checkpointHistoricalFact struct {
	Source            checkpointReference
	Row               *checkpointStateRecord
	Observation       *checkpointJournalRecord
	PhysicalSettled   bool
	Superseded        bool
	EffectDisposition string
}

func checkpointStagePhysical(raw json.RawMessage, limits checkpointReadLimits) (checkpointPhysicalPlan, error) {
	l, err := limits.normalized()
	if err != nil {
		return checkpointPhysicalPlan{}, err
	}
	if int64(len(raw)) > l.MaxBytes {
		return checkpointPhysicalPlan{}, checkpointFailure(errCheckpointLimit, "physical_bytes", nil)
	}
	p := checkpointPhysicalPlan{data: string(raw), limits: l}
	if _, err = p.canonical(); err != nil {
		return checkpointPhysicalPlan{}, err
	}
	return p, nil
}

type checkpointPhysicalKey struct {
	work, assignment string
	epoch            uint64
}
type checkpointMemberKey struct{ participant, agent string }
type checkpointPhysicalTaskKey struct{ work, agent, task string }

func (p checkpointPhysicalPlan) canonical() (*collaborationOwnership, error) {
	if p.data == "" {
		return nil, checkpointFailure(errCheckpointInvalid, "physical_plan", nil)
	}
	d, err := checkpointDecodeDocument(json.RawMessage(p.data), p.limits)
	if err != nil {
		return nil, err
	}
	return checkpointPhysicalOwners(d, p.limits, checkpointDigest([]byte(p.data)))
}

// Input has passed the complete D1 reader; this function only materializes data.
func checkpointPhysicalOwners(d checkpointStateDocument, limits checkpointReadLimits, sourceDigest string) (*collaborationOwnership, error) {
	// Independent stage ceilings cover indexes, owners and every retained link.
	budget := min(uint64(limits.MaxBytes)*8, limits.MaxValidationBytes, 1<<30)
	var count uint64
	charge := func(bytes uint64, record bool) bool {
		if bytes > budget || record && count == limits.MaxRecords {
			return false
		}
		budget -= bytes
		if record {
			count++
		}
		return true
	}
	// Freeze each original owner at its first recovery cut. Later retirement of
	// its logical membership cannot prove what the excluded runtime did after
	// that cut, or change the identity used to reconcile that uncertainty.
	type cut struct {
		sequence uint64
		digest   string
	}
	var cuts []cut
	for _, r := range d.Journal.Records {
		if r.Recovery != nil {
			if !charge(256, false) {
				return nil, checkpointFailure(errCheckpointLimit, "physical_stage", nil)
			}
			cuts = append(cuts, cut{r.Recovery.SourcePosition.JournalSequence, r.Recovery.SourcePayloadDigest})
		}
	}
	cuts = append(cuts, cut{uint64(len(d.Journal.Records)), sourceDigest})
	result := &collaborationOwnership{context: context.Background(), cancel: func() {}}
	seen, ids := map[[2]string]bool{}, map[string]bool{}
	rows, indexes, sequence := []checkpointStateRecord{}, map[[2]string]int{}, uint64(0)
	for _, c := range cuts {
		view := d
		if len(cuts) > 1 {
			for sequence < c.sequence {
				for _, change := range d.Journal.Records[sequence].Changes {
					if !charge(256, false) {
						return nil, checkpointFailure(errCheckpointLimit, "physical_stage", nil)
					}
					row := *change.After
					key := [2]string{row.Kind, row.ID}
					if i, ok := indexes[key]; ok {
						rows[i] = row
					} else {
						indexes[key] = len(rows)
						rows = append(rows, row)
					}
				}
				sequence++
			}
			// Each materialization retains pointers into its own immutable cut.
			if !charge(uint64(len(rows))*256, false) {
				return nil, checkpointFailure(errCheckpointLimit, "physical_stage", nil)
			}
			view.Records = append([]checkpointStateRecord(nil), rows...)
			view.Journal.Records = d.Journal.Records[:c.sequence]
		}
		o, err := checkpointPhysicalOwnersAt(view, c.digest, charge, seen)
		if err != nil {
			return nil, err
		}
		for _, f := range o.fences {
			if ids[f.row.ID] {
				return nil, checkpointFailure(errCheckpointInvalid, "physical_identity", nil)
			}
			ids[f.row.ID], seen[[2]string{f.historical.Source.Kind, f.historical.Source.ID}] = true, true
		}
		for _, e := range o.effects {
			seen[[2]string{e.historical.Source.Kind, e.historical.Source.ID}] = true
		}
		result.fences, result.effects = append(result.fences, o.fences...), append(result.effects, o.effects...)
	}
	checkpointRestoreDispositions(result, d.Journal.Records)
	return result, nil
}

func checkpointPhysicalOwnersAt(d checkpointStateDocument, sourceDigest string, charge func(uint64, bool) bool, seen map[[2]string]bool) (*collaborationOwnership, error) {
	limit := func() (*collaborationOwnership, error) {
		return nil, checkpointFailure(errCheckpointLimit, "physical_stage", nil)
	}
	// The stage has no current ownership authority (revision remains zero).
	// Original ownership revisions are retained only where D1 recorded them;
	// the genesis configuration is not the current ownership revision.
	// No scheduling state is imported. Atomic activation supplies current lifetime
	// and authority later; these detached owners can be inspected and closed inertly.
	o := &collaborationOwnership{context: context.Background(), cancel: func() {}}
	works := map[string]*checkpointWorkRecord{}
	assignments := map[checkpointPhysicalKey]*checkpointAssignmentRecord{}
	byWork := map[string][]*ownershipFence{}
	byAssignment := map[checkpointPhysicalKey][]*ownershipFence{}
	byTask := map[checkpointPhysicalTaskKey][]*ownershipFence{}
	fenced := map[checkpointPhysicalKey]bool{}
	byMember := map[checkpointMemberKey][]*ownershipFence{}
	bySource := map[[2]string]*ownershipFence{}
	ids := map[string]bool{}
	open := false
	for _, r := range d.Records {
		if !charge(1024, false) {
			return limit()
		}
		if r.Work != nil {
			works[r.Work.WorkID] = r.Work
		}
		if a := r.Assignment; a != nil {
			assignments[checkpointPhysicalKey{a.WorkID, a.AssignmentID, a.Epoch}] = a
		}
		if r.Lifecycle != nil {
			open = !r.Lifecycle.Done
		}
		if f := r.Fence; f != nil {
			fenced[checkpointPhysicalKey{f.WorkID, f.AssignmentID, f.Epoch}] = true
		}
	}
	add := func(r checkpointStateRecord, row WorkExecutionFence, h *ownershipHistorical) bool {
		if !charge(2048, true) || ids[row.ID] {
			return false
		}
		ids[row.ID] = true
		h.Source = checkpointReference{r.Kind, r.ID, r.Version}
		if w := works[row.WorkID]; w != nil {
			h.Work, h.WorkRevision = w, w.OwnerRevision
		}
		h.Assignment = assignments[checkpointPhysicalKey{row.WorkID, row.AssignmentID, row.Epoch}]
		if h.Assignment != nil && !h.Assignment.Retired && h.Work != nil && !checkpointOneOf(h.Work.State, "completed", "failed", "cancelled") {
			h.PostCutUnknown = true
		}
		f := &ownershipFence{row: row, historical: h}
		o.fences = append(o.fences, f)
		bySource[[2]string{r.Kind, r.ID}] = f
		if r.Work != nil {
			byWork[row.WorkID] = append(byWork[row.WorkID], f)
		}
		if row.AssignmentID != "" {
			key := checkpointPhysicalKey{row.WorkID, row.AssignmentID, row.Epoch}
			byAssignment[key] = append(byAssignment[key], f)
		}
		for _, task := range row.TaskIDs {
			if !charge(256, false) {
				return false
			}
			key := checkpointPhysicalTaskKey{row.WorkID, row.AgentID, task}
			byTask[key] = append(byTask[key], f)
		}
		if r.Participant != nil {
			key := checkpointMemberKey{row.Participant, row.AgentID}
			byMember[key] = append(byMember[key], f)
		}
		return true
	}
	for _, r := range d.Records {
		if seen[[2]string{r.Kind, r.ID}] {
			continue
		}
		id := "historical-" + checkpointDigest([]byte(sourceDigest+"\x00"+r.Kind+"\x00"+r.ID))
		switch {
		case r.Physical != nil && r.Physical.WorkID == "" && r.Physical.Participant == "":
			v := r.Physical
			row := WorkExecutionFence{ID: id, AgentID: v.AgentID, Revision: 1, PhysicalSettled: v.Settled}
			if v.TaskID != "" {
				row.TaskIDs = []string{v.TaskID}
			}
			if !add(r, row, &ownershipHistorical{}) {
				return limit()
			}
		case r.Fence != nil:
			v := r.Fence
			row := WorkExecutionFence{ID: r.ID, WorkID: v.WorkID, AssignmentID: v.AssignmentID, Participant: v.Participant, AgentID: v.AgentID, Epoch: v.Epoch, Revision: v.OwnerRevision, TaskIDs: v.TaskIDs, EffectIDs: v.EffectIDs, PhysicalSettled: v.PhysicalSettled, Reconciled: v.Reconciled, Outcome: v.Outcome}
			if !add(r, row, &ownershipHistorical{Fence: v, OwnershipRevision: v.OwnershipRevision}) {
				return limit()
			}
		case r.Work != nil:
			w := r.Work
			pending := !checkpointOneOf(w.State, "completed", "failed", "cancelled") || !w.Settled
			if !add(r, WorkExecutionFence{ID: id, WorkID: w.WorkID, Revision: 1, PhysicalSettled: !pending}, &ownershipHistorical{PostCutUnknown: pending}) {
				return limit()
			}
		case r.Assignment != nil:
			a := r.Assignment
			if fenced[checkpointPhysicalKey{a.WorkID, a.AssignmentID, a.Epoch}] {
				continue
			}
			w := works[a.WorkID]
			pending := w != nil && (!checkpointOneOf(w.State, "completed", "failed", "cancelled") || !w.Settled)
			row := WorkExecutionFence{ID: id, WorkID: a.WorkID, AssignmentID: a.AssignmentID, Participant: a.Participant, AgentID: a.AgentID, Epoch: a.Epoch, Revision: 1, PhysicalSettled: true}
			if a.TaskID != "" {
				row.TaskIDs = []string{a.TaskID}
			}
			if !add(r, row, &ownershipHistorical{PostCutUnknown: pending}) {
				return limit()
			}
		case r.Participant != nil:
			v := r.Participant
			if !add(r, WorkExecutionFence{ID: id, Participant: v.Participant, AgentID: v.AgentID, Revision: 1, PhysicalSettled: true}, &ownershipHistorical{Member: v, PostCutUnknown: open && v.Current && !v.Retired}) {
				return limit()
			}
		case r.Effect != nil:
			v := r.Effect
			if !charge(1024, true) {
				return limit()
			}
			h := &ownershipHistorical{Source: checkpointReference{r.Kind, r.ID, r.Version}, Effect: v, OwnershipRevision: v.OwnershipRevision, Work: works[v.WorkID], Assignment: assignments[checkpointPhysicalKey{v.WorkID, v.AssignmentID, v.Epoch}]}
			if h.Work != nil {
				h.WorkRevision = h.Work.OwnerRevision
			}
			o.effects = append(o.effects, &ownershipEffect{row: WorkEffectRecord{ID: r.ID, WorkID: v.WorkID, AssignmentID: v.AssignmentID, Participant: v.Participant, AgentID: v.AgentID, TaskID: v.TaskID, Epoch: v.Epoch, Operation: v.Operation, Resource: v.Resource, Action: v.Action, State: v.State, Settled: v.Settled}, historical: h})
		}
	}
	attach := func(fact checkpointHistoricalFact, work, assignment, participant, agent, task string, epoch uint64) bool {
		seen := map[*ownershipFence]bool{}
		groups := [][]*ownershipFence{byWork[work], byAssignment[checkpointPhysicalKey{work, assignment, epoch}], byMember[checkpointMemberKey{participant, agent}]}
		if owner := bySource[[2]string{fact.Source.Kind, fact.Source.ID}]; owner != nil {
			groups = append(groups, []*ownershipFence{owner})
		}
		if assignment == "" && task != "" {
			groups = append(groups, byTask[checkpointPhysicalTaskKey{work, agent, task}])
		}
		for _, group := range groups {
			for _, f := range group {
				if seen[f] {
					continue
				}
				seen[f] = true
				if !charge(512, true) {
					return false
				}
				f.historical.Facts = append(f.historical.Facts, fact)
			}
		}
		return true
	}
	for _, r := range d.Records {
		fact := checkpointHistoricalFact{Source: checkpointReference{r.Kind, r.ID, r.Version}, Row: &r, PhysicalSettled: true}
		v := checkpointPhysicalRecord{}
		switch {
		case r.Physical != nil:
			v = *r.Physical
			fact.PhysicalSettled, fact.EffectDisposition = v.Settled, v.Effects
		case r.Effect != nil:
			e := r.Effect
			v.WorkID, v.AssignmentID, v.Participant, v.AgentID, v.Epoch = e.WorkID, e.AssignmentID, e.Participant, e.AgentID, e.Epoch
			fact.PhysicalSettled, fact.EffectDisposition = e.Settled, e.State
		case r.Delivery != nil:
			e := r.Delivery
			v.WorkID, v.AssignmentID, v.Participant, v.AgentID, v.Epoch = e.WorkID, e.Recipient.AssignmentID, e.Recipient.Participant, e.Recipient.AgentID, e.Recipient.Epoch
			v.TaskID = e.TaskID
			fact.PhysicalSettled = !e.Claimed || e.Settled
		case r.Timer != nil:
			e := r.Timer
			v.WorkID, v.AssignmentID, v.Participant, v.AgentID, v.Epoch = e.WorkID, e.AssignmentID, e.Participant, e.AgentID, e.Epoch
			fact.PhysicalSettled = !e.Physical
		default:
			continue
		}
		if !attach(fact, v.WorkID, v.AssignmentID, v.Participant, v.AgentID, v.TaskID, v.Epoch) {
			return limit()
		}
	}
	// The temporary index marks superseded phases without erasing original
	// financial/ledger/return evidence. Request, factory and validator streams
	// remain independent even when the request already has a terminal outcome.
	type key struct{ kind, id, worker string }
	stream := func(r checkpointJournalRecord) key {
		k := key{kind: r.Kind}
		switch {
		case r.Native != nil:
			k.kind, k.id = "native", r.Native.IntentID
		case r.Callback != nil:
			k.kind, k.id = "callback", r.Callback.ID
		case r.Coordinator != nil:
			k.kind, k.id, k.worker = "coordinator", r.Coordinator.Request.ID, r.Coordinator.ValidatorID
		case r.StatusPolicy != nil:
			k.kind, k.id = "status", r.StatusPolicy.ReportID
		case r.Supervisor != nil:
			k.kind, k.id = "supervisor", r.Supervisor.RequestID
		case r.ReplacementPreparation != nil:
			k.id = r.ReplacementPreparation.Request.RequestID
		default:
			k.kind = ""
		}
		return k
	}
	latest := map[key]uint64{}
	for _, r := range d.Journal.Records {
		// Charge scanning even non-physical records across repeated cuts, so a
		// long lineage cannot multiply validation work outside the stage budget.
		if !charge(512, false) {
			return limit()
		}
		k := stream(r)
		if k.kind == "" {
			continue
		}
		if _, ok := latest[k]; !ok && !charge(512, false) {
			return limit()
		}
		latest[k] = r.Sequence
	}
	for _, r := range d.Journal.Records {
		k := stream(r)
		if k.kind == "" {
			continue
		}
		if !charge(2048, false) {
			return limit()
		}
		r.Changes, r.References = nil, nil
		r.DecisionBatch, r.ReplacementBatch = nil, nil
		fact := checkpointHistoricalFact{Source: checkpointReference{r.Kind, r.ID, r.Sequence}, Observation: &r, PhysicalSettled: true, Superseded: latest[k] != r.Sequence}
		v := checkpointPhysicalRecord{}
		switch {
		case r.Native != nil:
			v = r.Native.Physical
			fact.PhysicalSettled = v.Settled && !r.Native.Incomplete
		case r.Callback != nil:
			v = r.Callback.Physical
			fact.PhysicalSettled = v.Settled && !r.Callback.Incomplete
		case r.Coordinator != nil:
			e := r.Coordinator
			v.WorkID, v.AssignmentID, v.Participant, v.AgentID, v.Epoch = e.Request.WorkID, e.Request.Source.AssignmentID, e.Request.Source.Participant, e.Request.Source.AgentID, e.Request.Source.Epoch
			if e.Physical != nil {
				v, fact.PhysicalSettled = *e.Physical, e.Physical.Settled
			}
			fact.PhysicalSettled = fact.PhysicalSettled && !e.Incomplete
		case r.StatusPolicy != nil:
			e := r.StatusPolicy
			v.WorkID, v.AssignmentID, v.Participant, v.AgentID, v.Epoch = e.Report.WorkID, e.Report.AssignmentID, e.Report.Participant, e.Report.AgentID, e.Report.Epoch
			fact.PhysicalSettled = (!e.Invoked || e.Returned != nil) && !e.Incomplete
		case r.Supervisor != nil:
			e := r.Supervisor
			v.WorkID, v.Participant, v.AgentID = e.WorkID, e.Participant, e.AgentID
			fact.PhysicalSettled = e.SchedulingDone && !e.StatusPending && !e.Incomplete
		case r.ReplacementPreparation != nil:
			e := r.ReplacementPreparation
			v.Participant, v.AgentID = e.Request.Participant, e.Request.SourceAgentID
			fact.PhysicalSettled = !e.Invoked || checkpointOneOf(e.Phase, "factory_returned", "validator_returned", "outcome")
			if c := e.Commit; c != nil {
				seen := map[*ownershipFence]bool{}
				mark := func(ref checkpointReference, lineage string, link bool) bool {
					f := bySource[[2]string{ref.Kind, ref.ID}]
					if f == nil {
						return true
					}
					f.historical.Lineage = lineage
					if link && !seen[f] {
						if !charge(512, true) {
							return false
						}
						seen[f] = true
						f.historical.Facts = append(f.historical.Facts, fact)
					}
					return true
				}
				if !mark(c.MemberRetired, "atomic_h1_retired", false) || !mark(c.MemberAfter, "atomic_h1_current", true) {
					return limit()
				}
				for _, slot := range c.Slots {
					if !mark(slot.WorkAfter, "atomic_h1_transition", true) || !mark(slot.Retired, "atomic_h1_retired", true) || !mark(slot.Fence, "atomic_h1_retired", true) || !mark(slot.Next, "atomic_h1_current", true) {
						return limit()
					}
				}
			}

		}
		fact.EffectDisposition = v.Effects
		if !attach(fact, v.WorkID, v.AssignmentID, v.Participant, v.AgentID, v.TaskID, v.Epoch) {
			return limit()
		}
	}
	for _, f := range o.fences {
		h := f.historical
		if h.Source.Kind == "work" && h.Lineage == "" && h.Work.Mode == "legacy" && (h.Work.CancellationRequested || h.Work.State == "cancelled") && !f.historicalSettled() {
			h.Lineage = "legacy_cancelled_draining"
		}
	}
	return o, nil
}

func (f *ownershipFence) historicalSettled() bool {
	if f.historical.PostCutUnknown || !f.row.PhysicalSettled {
		return false
	}
	for _, fact := range f.historical.Facts {
		if !fact.Superseded && !fact.PhysicalSettled {
			return false
		}
	}
	return true
}
