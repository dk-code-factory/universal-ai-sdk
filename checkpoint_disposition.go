package agents

import (
	"encoding/json"
	"reflect"
	"slices"
	"sort"
)

func checkpointDispositionFeatures() []string {
	return []string{"explicit_recovery_v1", "historical_dispositions_v1", "owner_records_v1", "participant_roles_v1", "recovery_time_v1", "whole_history_v1"}
}

// CheckpointRecoveryReference identifies an original row version or observation
// sequence. It is evidence only and never recreates the operation it describes.
type CheckpointRecoveryReference struct {
	Kind, ID string
	Version  uint64
}

// CheckpointRecoveryTarget is copied from a historical fence in WorkOwnership.
// Repeat the entire target, including every operation, unchanged in a disposition.
// EvidenceDigest binds the full immutable facts, including superseded phases.
// ObservationRevision changes only when another host disposition is committed.
type CheckpointRecoveryTarget struct {
	CheckpointID, ArtifactDigest, Incarnation                                  string
	FenceID, WorkID, AssignmentID, AgentID                                     string
	Epoch, WorkRevision, FenceRevision, OwnershipRevision, ObservationRevision uint64
	Source                                                                     CheckpointRecoveryReference
	EvidenceDigest                                                             string
	Operations                                                                 []CheckpointRecoveryReference
}

// CheckpointDisposition records host knowledge about precisely one imported
// fence. Outcomes: keep_unresolved, not_started, settled, failed, abandon.
// It never changes original physical/financial evidence, releases a live worker,
// authorizes continuation, or implies that a checkpoint was durably stored.
type CheckpointDisposition struct {
	Target  CheckpointRecoveryTarget
	Outcome string
}

type checkpointDispositionObservation struct {
	Revision uint64
	Outcome  string
}
type checkpointDispositionRecord struct {
	RequestID    string
	Dispositions []CheckpointDisposition
}

func copyCheckpointDispositions(v []CheckpointDisposition) []CheckpointDisposition {
	out := slices.Clone(v)
	for i := range out {
		out[i].Target.Operations = slices.Clone(out[i].Target.Operations)
	}
	return out
}

func checkpointDispositionsBounded(v []CheckpointDisposition, maxEffects, maxText int) bool {
	if len(v) > maxEffects {
		return false
	}
	// Bound before copying nested caller containers or invoking a validator.
	budget := maxText
	for _, d := range v {
		t := d.Target
		if len(t.Operations) > maxEffects || len(d.Outcome) > 32 {
			return false
		}
		for _, s := range []string{t.CheckpointID, t.ArtifactDigest, t.Incarnation, t.FenceID, t.WorkID, t.AssignmentID, t.AgentID, t.Source.Kind, t.Source.ID, t.EvidenceDigest} {
			if len(s) > 256 || len(s) > budget {
				return false
			}
			budget -= len(s)
		}
		for _, ref := range t.Operations {
			if len(ref.Kind) > 256 || len(ref.ID) > 256 || len(ref.Kind)+len(ref.ID) > budget {
				return false
			}
			budget -= len(ref.Kind) + len(ref.ID)
		}
	}
	return true
}

func checkpointRecoveryTarget(f *ownershipFence, sourceID, digest, incarnation string) CheckpointRecoveryTarget {
	h := f.historical
	raw, _ := json.Marshal(h)
	t := CheckpointRecoveryTarget{CheckpointID: sourceID, ArtifactDigest: digest, Incarnation: incarnation, FenceID: f.row.ID, WorkID: f.row.WorkID, AssignmentID: f.row.AssignmentID, AgentID: f.row.AgentID, Epoch: f.row.Epoch, WorkRevision: h.WorkRevision, FenceRevision: f.row.Revision, OwnershipRevision: h.OwnershipRevision, Source: CheckpointRecoveryReference{h.Source.Kind, h.Source.ID, h.Source.Version}, EvidenceDigest: checkpointDigest(raw)}
	if f.disposition != nil {
		t.ObservationRevision = f.disposition.Revision
	}
	for _, fact := range h.Facts {
		t.Operations = append(t.Operations, CheckpointRecoveryReference{fact.Source.Kind, fact.Source.ID, fact.Source.Version})
	}
	sort.Slice(t.Operations, func(i, j int) bool {
		a, b := t.Operations[i], t.Operations[j]
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.ID != b.ID {
			return a.ID < b.ID
		}
		return a.Version < b.Version
	})
	t.Operations = slices.Compact(t.Operations)
	return t
}
func (h *Collaboration) checkpointRecoveryTarget(f *ownershipFence) CheckpointRecoveryTarget {
	if h.recovery == nil || h.recovery.Source == nil {
		return CheckpointRecoveryTarget{}
	}
	return checkpointRecoveryTarget(f, h.recovery.Source.Header().CheckpointID, h.recovery.Source.ArtifactDigest(), h.recovery.Incarnation)
}

func (h *Collaboration) prepareWorkTransactionLocked(input WorkTransaction, e CoordinatorEffects) (*workEffectsPlan, error) {
	if input.Continuation != nil {
		if hasWorkEffects(e) || len(input.Dispositions) != 0 {
			return nil, ErrWorkOwnership
		}
		return h.prepareCheckpointContinuationLocked(input)
	}
	if len(input.Dispositions) == 0 {
		return h.prepareWorkEffectsLocked(e)
	}
	if hasWorkEffects(e) || h.recovery == nil || h.ownership.revision == ^uint64(0) {
		return nil, ErrWorkOwnership
	}
	seen := map[string]bool{}
	for _, d := range input.Dispositions {
		var f *ownershipFence
		for _, v := range h.ownership.fences {
			if v.row.ID == d.Target.FenceID {
				f = v
				break
			}
		}
		if f == nil || f.historical == nil || seen[f.row.ID] || !checkpointOneOf(d.Outcome, "keep_unresolved", "not_started", "settled", "failed", "abandon") || d.Target.ObservationRevision == ^uint64(0) || !reflect.DeepEqual(d.Target, h.checkpointRecoveryTarget(f)) {
			return nil, ErrWorkOwnership
		}
		seen[f.row.ID] = true
	}
	return &workEffectsPlan{dispositions: copyCheckpointDispositions(input.Dispositions), dispositionRequestID: input.ID}, nil
}
func (h *Collaboration) applyCheckpointDispositions(v []CheckpointDisposition) {
	checkpointRestoreDispositions(h.ownership, []checkpointJournalRecord{{HistoricalDisposition: &checkpointDispositionRecord{Dispositions: v}}})
}
func checkpointRestoreDispositions(o *collaborationOwnership, records []checkpointJournalRecord) {
	byID := map[string]*ownershipFence{}
	for _, f := range o.fences {
		if f.historical != nil {
			byID[f.row.ID] = f
		}
	}
	for _, r := range records {
		if r.HistoricalDisposition == nil {
			continue
		}
		for _, d := range r.HistoricalDisposition.Dispositions {
			if f := byID[d.Target.FenceID]; f != nil {
				f.disposition = &checkpointDispositionObservation{d.Target.ObservationRevision + 1, d.Outcome}
			}
		}
	}
}
func (h *Collaboration) checkpointDispositionCutLocked(v []CheckpointDisposition, requestID string) error {
	if h.journal == nil {
		return ErrCheckpointInvalid
	}
	return h.checkpointCapabilityBatchLocked(func(s *Collaboration) error {
		id, err := s.checkpointReserve("historical_disposition", 1, 1, 1)
		if err != nil {
			return err
		}
		return s.checkpointRowsLocked(id, checkpointJournalRecord{Owner: "collaboration", Kind: "historical_disposition", Mutation: "audit", Disposition: "applied", Terminal: true, HistoricalDisposition: &checkpointDispositionRecord{RequestID: requestID, Dispositions: copyCheckpointDispositions(v)}, Error: checkpointSafeError{Category: "none"}}, true)
	})
}

// Validate observations against the exact source cut and prior dispositions.
// No row mutation, effect, callback or arbitrary text is accepted in this variant.
func checkpointValidateDispositions(r checkpointJournalRecord, previous []checkpointJournalRecord, limits checkpointReadLimits) error {
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "historical_disposition", nil) }
	v := r.HistoricalDisposition
	if v == nil {
		if r.Kind == "historical_disposition" {
			return fail()
		}
		return nil
	}
	if r.Kind != "historical_disposition" || r.Owner != "collaboration" || r.Mutation != "audit" || r.Disposition != "applied" || !r.Terminal || len(r.Changes)+len(r.References) != 0 || r.Recovery != nil || r.Native != nil || r.Callback != nil || r.Coordinator != nil || r.CoordinatorDecision != nil || r.StatusPolicy != nil || r.Supervisor != nil || r.PeerDecision != nil || r.DeliveryEvent != nil || r.ReplacementPreparation != nil || !checkpointDispositionsBounded(v.Dispositions, 65536, 1<<20) || len(v.Dispositions) == 0 || !checkpointRecordLabel(v.RequestID) {
		return fail()
	}
	var origin *checkpointRecoveryOrigin
	for _, p := range previous {
		if p.Recovery != nil {
			origin = p.Recovery
		}
	}
	if origin == nil || origin.SourcePosition.JournalSequence > uint64(len(previous)) {
		return fail()
	}
	n := origin.SourcePosition.JournalSequence
	rows := []checkpointStateRecord{}
	index := map[[2]string]int{}
	sourceID := ""
	for _, p := range previous[:n] {
		for _, c := range p.Changes {
			if c.After == nil {
				return fail()
			}
			row := *c.After
			key := [2]string{row.Kind, row.ID}
			if i, ok := index[key]; ok {
				rows[i] = row
			} else {
				index[key] = len(rows)
				rows = append(rows, row)
			}
		}
	}
	// The recovery origin binds source checkpoint identity, digest and incarnation.
	sourceID = origin.SourceCheckpointID
	if !checkpointRecordLabel(sourceID) {
		return fail()
	}
	limits, err := limits.normalized()
	if err != nil {
		return err
	}
	if uint64(len(previous)) > limits.MaxRecords {
		return checkpointFailure(errCheckpointLimit, "disposition_history", nil)
	}
	owners, err := checkpointPhysicalOwners(checkpointStateDocument{Records: rows, Journal: checkpointJournalSnapshot{Records: previous[:n]}}, limits, origin.SourcePayloadDigest)
	if err != nil {
		return err
	}
	checkpointRestoreDispositions(owners, previous[n:])
	seen := map[string]bool{}
	for _, d := range v.Dispositions {
		var f *ownershipFence
		for _, candidate := range owners.fences {
			if candidate.row.ID == d.Target.FenceID {
				f = candidate
				break
			}
		}
		if f == nil || seen[d.Target.FenceID] || d.Target.ObservationRevision == ^uint64(0) || !checkpointOneOf(d.Outcome, "keep_unresolved", "not_started", "settled", "failed", "abandon") || !reflect.DeepEqual(d.Target, checkpointRecoveryTarget(f, sourceID, origin.SourceDigest, origin.Incarnation)) {
			return fail()
		}
		seen[d.Target.FenceID] = true
	}
	return nil
}
