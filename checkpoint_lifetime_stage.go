package agents

import (
	"encoding/json"
	"slices"
	"strconv"
	"time"
)

// Time is original wall-clock evidence, never a new duration starting at restore.
// Older artifacts stay inert-readable, but cannot certify elapsed recovery time.
type checkpointRecoveryTime struct {
	Captured     checkpointTimestamp `json:"captured"`
	RoomStarted  checkpointTimestamp `json:"roomStarted"`
	RoomDeadline checkpointTimestamp `json:"roomDeadline"`
	RoomAccepted uint64              `json:"roomAccepted"`
}

func checkpointTimeFeatures() []string {
	return []string{"owner_records_v1", "participant_roles_v1", "recovery_time_v1", "whole_history_v1"}
}
func (v checkpointRecoveryTime) valid() bool {
	return v.Captured.Present && v.Captured.valid() && v.RoomStarted.valid() && v.RoomDeadline.valid() && (!v.RoomStarted.Present || !checkpointStampBefore(v.Captured, v.RoomStarted)) && (!v.RoomDeadline.Present || v.RoomStarted.Present && checkpointStampBefore(v.RoomStarted, v.RoomDeadline)) && (v.RoomStarted.Present || v.RoomAccepted == 0)
}
func (h *Collaboration) checkpointRecoveryTimeLocked() (*checkpointRecoveryTime, error) {
	v := &checkpointRecoveryTime{}
	var err error
	now := time.Now()
	if h.limitClock != nil {
		now = h.limitClock.Now()
	}
	v.Captured, err = checkpointTime(now)
	if err == nil && h.room != nil {
		v.RoomAccepted = uint64(h.room.accepted)
		v.RoomStarted, err = checkpointTime(h.room.started)
		if err == nil {
			v.RoomDeadline, err = checkpointTime(h.room.deadline)
		}
	}
	if err != nil || !v.valid() {
		return nil, checkpointFailure(errCheckpointInvalid, "capture_time", nil)
	}
	return v, nil
}

// A lifetime plan is immutable, attempt-local and inert. Source retains exact
// journal Used/Reserved/validation/terminal credit and every historical native,
// money and count observation. No Orchestrator, ledger or reservation is held.
type checkpointLifetimePlan struct{ data string }
type checkpointLifetimeEvidence struct {
	EffectiveJournal                      checkpointJournalOptions
	Source                                checkpointStateDocument
	At                                    checkpointTimestamp
	ElapsedNanoseconds                    int64
	Configuration                         *checkpointOwnerConfiguration
	Counts                                *checkpointLifetime
	Work                                  []checkpointRecoveryWork
	Timers                                []checkpointStateRecord // logical retirement only; physical pings survive
	Deadlines                             []checkpointRecoveryDeadline
	Allowances                            []checkpointRecoveryAllowance
	AdmissionSequence, ActivationSequence uint64
}
type checkpointRecoveryWork struct {
	Source                                checkpointReference
	WorkID                                string
	AdmissionSequence, ActivationSequence uint64
	TokenHeld                             bool
	Effective                             *checkpointLifetimeBounds
}
type checkpointRecoveryDeadline struct {
	Kind, ID             string
	Original, Effective  checkpointTimestamp
	RemainingNanoseconds int64
	Expired              bool
}
type checkpointRecoveryAllowance struct {
	Sequence uint64
	State    checkpointAllowanceState
}

// Nil fields mean retain original values. Supplied W5 limits must be complete,
// positive values. Only existing configuration keys may be narrowed, including
// journal ceilings; an attempted widening can never raise an original bound.
type checkpointRecoveryBounds struct {
	Counts     *checkpointLifetimeBounds
	Capacities []checkpointOwnerCapacity
	Timeouts   []checkpointOwnerTimeout
	Journal    *checkpointJournalOptions
}

func (p checkpointLifetimePlan) snapshot() (checkpointLifetimeEvidence, error) {
	var v checkpointLifetimeEvidence
	if p.data == "" || json.Unmarshal([]byte(p.data), &v) != nil {
		return v, checkpointFailure(errCheckpointInvalid, "lifetime_plan", nil)
	}
	return v, nil
}
func checkpointStampTime(v checkpointTimestamp) time.Time {
	if !v.Present {
		return time.Time{}
	}
	return time.Unix(v.Seconds, int64(v.Nanoseconds)).UTC()
}
func checkpointTightenCounts(a, b checkpointLifetimeBounds) checkpointLifetimeBounds {
	a.MaxNativeAttempts = min(a.MaxNativeAttempts, b.MaxNativeAttempts)
	a.MaxTotalNativeAttempts = min(a.MaxTotalNativeAttempts, b.MaxTotalNativeAttempts)
	a.MaxNativeAttempts = min(a.MaxNativeAttempts, a.MaxTotalNativeAttempts)
	a.MaxClaimRecords = min(a.MaxClaimRecords, b.MaxClaimRecords)
	a.MaxRepairsPerRoot = min(a.MaxRepairsPerRoot, b.MaxRepairsPerRoot)
	a.WorkTimeout = min(a.WorkTimeout, b.WorkTimeout)
	a.CoordinationTimeout = min(a.CoordinationTimeout, b.CoordinationTimeout, a.WorkTimeout)
	return a
}
func checkpointStageLifetime(raw json.RawMessage, limits checkpointReadLimits, at checkpointTimestamp, bounds checkpointRecoveryBounds) (checkpointLifetimePlan, error) {
	fail := func(kind error, op string) (checkpointLifetimePlan, error) {
		return checkpointLifetimePlan{}, checkpointFailure(kind, op, nil)
	}
	l, err := limits.normalized()
	if err != nil {
		return checkpointLifetimePlan{}, err
	}
	d, err := checkpointDecodeDocument(raw, l)
	if err != nil {
		return checkpointLifetimePlan{}, err
	}
	if d.Time == nil {
		return fail(errCheckpointUnsupported, "lifetime_time_unknown")
	}
	if !at.Present || !at.valid() || checkpointStampBefore(at, d.Time.Captured) {
		return fail(errCheckpointConflict, "lifetime_clock")
	}
	now, saved := checkpointStampTime(at), checkpointStampTime(d.Time.Captured)
	elapsed := now.Sub(saved)
	if !saved.Add(elapsed).Equal(now) {
		return fail(errCheckpointInvalid, "lifetime_time_overflow")
	}
	v := checkpointLifetimeEvidence{Source: d, At: at, ElapsedNanoseconds: int64(elapsed)}
	var latest *checkpointLifetime
	works := map[string]checkpointLifetimeWork{}
	for _, r := range d.Records {
		if r.ID == "owner-configuration" && r.Policy != nil && r.Policy.Kind == "owner_configuration" && r.Policy.Configuration != nil {
			copy := *r.Policy.Configuration
			copy.Capacities = slices.Clone(copy.Capacities)
			copy.Timeouts = slices.Clone(copy.Timeouts)
			v.Configuration = &copy
		}
		if r.Limit != nil && r.Limit.Lifetime != nil {
			x := r.Limit.Lifetime
			if latest == nil || x.Revision > latest.Revision {
				latest = x
			}
			for _, w := range x.Work {
				works[w.WorkID] = w
			}
		}
	}
	if bounds.Counts != nil && (!checkpointEffectiveLimits(*bounds.Counts) || latest == nil) {
		return fail(errCheckpointInvalid, "lifetime_bounds")
	}
	if v.Configuration == nil {
		return fail(errCheckpointUnsupported, "lifetime_configuration")
	}
	room := v.Configuration.Recipes
	if room != nil && room.Room != nil {
		if !d.Time.RoomStarted.Present || d.Time.RoomDeadline.Present != (room.Room.MaxElapsed > 0) || d.Time.RoomAccepted != worksInRecovery(d) {
			return fail(errCheckpointInvalid, "lifetime_room_receipt")
		}
		if d.Time.RoomDeadline.Present {
			end, e := limitDeadline(checkpointStampTime(d.Time.RoomStarted), time.Duration(room.Room.MaxElapsed))
			if e != nil || !end.Equal(checkpointStampTime(d.Time.RoomDeadline)) {
				return fail(errCheckpointInvalid, "lifetime_room_receipt")
			}
		}
	} else if d.Time.RoomStarted.Present {
		return fail(errCheckpointInvalid, "lifetime_room_receipt")
	}
	// Only explicit host keys participate; new-handle defaults are never consulted.
	seen := map[string]bool{}
	for _, b := range bounds.Capacities {
		found := false
		for i, a := range v.Configuration.Capacities {
			if a.Kind == b.Kind {
				found = true
				if b.Value == 0 || seen[b.Kind] {
					return fail(errCheckpointInvalid, "lifetime_capacity")
				}
				v.Configuration.Capacities[i].Value = min(a.Value, b.Value)
				if a.Kind == "room.admitted_work" && a.Value == 0 {
					v.Configuration.Capacities[i].Value = b.Value
				}
			}
		}
		if !found {
			return fail(errCheckpointInvalid, "lifetime_capacity")
		}
		seen[b.Kind] = true
	}
	seen = map[string]bool{}
	for _, b := range bounds.Timeouts {
		found := false
		for i, a := range v.Configuration.Timeouts {
			if a.Kind == b.Kind {
				found = true
				if b.Nanoseconds <= 0 || seen[b.Kind] {
					return fail(errCheckpointInvalid, "lifetime_timeout")
				}
				v.Configuration.Timeouts[i].Nanoseconds = min(a.Nanoseconds, b.Nanoseconds)
				if a.Kind == "room.elapsed" && a.Nanoseconds == 0 {
					v.Configuration.Timeouts[i].Nanoseconds = b.Nanoseconds
				}
			}
		}
		if !found {
			return fail(errCheckpointInvalid, "lifetime_timeout")
		}
		seen[b.Kind] = true
	}
	// Deadline arithmetic checks duration saturation; a past cutoff remains expired.
	deadline := func(kind, id string, original, effective checkpointTimestamp) error {
		if !effective.Present {
			return nil
		}
		end := checkpointStampTime(effective)
		remaining := end.Sub(now)
		expired := !now.Before(end)
		if expired {
			remaining = 0
		} else if !now.Add(remaining).Equal(end) {
			return checkpointFailure(errCheckpointInvalid, "lifetime_deadline_overflow", nil)
		}
		v.Deadlines = append(v.Deadlines, checkpointRecoveryDeadline{kind, id, original, effective, int64(remaining), expired})
		return nil
	}
	capValue := func(kind string) uint64 {
		for _, c := range v.Configuration.Capacities {
			if c.Kind == kind {
				return c.Value
			}
		}
		return 0
	}
	timeValue := func(kind string) int64 {
		for _, c := range v.Configuration.Timeouts {
			if c.Kind == kind {
				return c.Nanoseconds
			}
		}
		return 0
	}
	if latest != nil {
		count := *latest
		count.Sharded = false
		count.Revision = 0
		count.Work = nil
		if bounds.Counts != nil {
			count.Effective = checkpointTightenCounts(count.Effective, *bounds.Counts)
		}
		current := count.Effective
		for kind, dst := range map[string]*uint64{"limits.native_attempts": &current.MaxNativeAttempts, "limits.total_native_attempts": &current.MaxTotalNativeAttempts, "limits.claim_records": &current.MaxClaimRecords, "limits.repairs_per_root": &current.MaxRepairsPerRoot} {
			if b := capValue(kind); b > 0 {
				*dst = min(*dst, b)
			}
		}
		for kind, dst := range map[string]*int64{"limits.work": &current.WorkTimeout, "limits.coordination": &current.CoordinationTimeout, "work": &current.WorkTimeout} {
			if b := timeValue(kind); b > 0 {
				*dst = min(*dst, b)
			}
		}
		count.Effective = checkpointTightenCounts(count.Effective, current)
		if count.Accepted > count.Effective.MaxTotalNativeAttempts || count.Reserved > count.Effective.MaxTotalNativeAttempts-count.Accepted || count.Claims > count.Effective.MaxClaimRecords {
			return fail(errCheckpointLimit, "lifetime_counts")
		}
		v.Counts = &count
	}
	var heldTokens uint64
	admissions, activations := map[uint64]bool{}, map[uint64]bool{}
	for _, r := range d.Records {
		if a := r.Assignment; a != nil && a.Epoch == ^uint64(0) {
			return fail(errCheckpointLimit, "lifetime_epoch_overflow")
		}
		if w := r.Work; w != nil {
			x := checkpointRecoveryWork{Source: checkpointReference{r.Kind, r.ID, r.Version}, WorkID: w.WorkID, AdmissionSequence: w.AdmissionSequence, ActivationSequence: w.ActivationSequence, TokenHeld: w.ActivationSequence != 0 && !w.Settled}
			if admissions[w.AdmissionSequence] || w.ActivationSequence != 0 && activations[w.ActivationSequence] {
				return fail(errCheckpointConflict, "lifetime_work_order")
			}
			admissions[w.AdmissionSequence] = true
			activations[w.ActivationSequence] = w.ActivationSequence != 0
			if x.TokenHeld {
				heldTokens++
			}
			v.AdmissionSequence = max(v.AdmissionSequence, w.AdmissionSequence)
			v.ActivationSequence = max(v.ActivationSequence, w.ActivationSequence)
			cutoff := w.Deadline
			if old, ok := works[w.WorkID]; ok {
				effective := checkpointTightenCounts(old.Effective, v.Counts.Effective)
				x.Effective = &effective
				if old.Accepted > effective.MaxNativeAttempts || old.Reserved > effective.MaxNativeAttempts-old.Accepted {
					return fail(errCheckpointLimit, "lifetime_work_counts")
				}
				if checkpointStampBefore(d.Time.Captured, old.AdmittedAt) {
					return fail(errCheckpointConflict, "lifetime_admitted_time")
				}
				end, e := limitDeadline(checkpointStampTime(old.AdmittedAt), time.Duration(effective.WorkTimeout))
				if e != nil {
					return fail(errCheckpointInvalid, "lifetime_deadline")
				}
				narrowed, _ := checkpointTime(end)
				cutoff = old.Deadline
				if checkpointStampBefore(narrowed, cutoff) {
					cutoff = narrowed
				}
				for _, root := range old.Roots {
					if uint64(len(root.Repairs)) > effective.MaxRepairsPerRoot {
						return fail(errCheckpointLimit, "lifetime_repairs")
					}
					cap := root.Deadline
					if delta := old.Effective.CoordinationTimeout - effective.CoordinationTimeout; delta > 0 {
						end := checkpointStampTime(cap).Add(-time.Duration(delta))
						cut, e := checkpointTime(end)
						if e != nil {
							return fail(errCheckpointInvalid, "lifetime_root_time")
						}
						cap = cut
					}
					if checkpointStampBefore(cutoff, cap) {
						cap = cutoff
					}
					if err = deadline("root", root.RootID, root.Deadline, cap); err != nil {
						return checkpointLifetimePlan{}, err
					}
				}
				for _, c := range old.Attempts {
					end := c.Deadline
					if checkpointStampBefore(cutoff, end) {
						end = cutoff
					}
					if err = deadline("claim", strconv.FormatUint(c.ClaimID, 10), c.Deadline, end); err != nil {
						return checkpointLifetimePlan{}, err
					}
				}
				v.Counts.Work = append(v.Counts.Work, old)
			}
			if x.Effective == nil && w.Deadline.Present && w.TimeoutNanoseconds > 0 {
				if n := timeValue("work"); n > 0 && n < w.TimeoutNanoseconds {
					end := checkpointStampTime(w.Deadline).Add(-time.Duration(w.TimeoutNanoseconds - n))
					cutoff, _ = checkpointTime(end)
				}
			}
			if err = deadline("work", w.WorkID, w.Deadline, cutoff); err != nil {
				return checkpointLifetimePlan{}, err
			}
			v.Work = append(v.Work, x)
		}
		if t := r.Timer; t != nil {
			if t.PingsIssued > capValue("liveness.pings") && capValue("liveness.pings") > 0 || t.EscalationsIssued > capValue("liveness.escalations") && capValue("liveness.escalations") > 0 {
				return fail(errCheckpointLimit, "lifetime_liveness_counts")
			}
			if checkpointStampBefore(d.Time.Captured, t.LastUpdate) {
				return fail(errCheckpointConflict, "lifetime_timer_time")
			}
			if t.Generation == ^uint64(0) || t.OriginalEpoch == ^uint64(0) || t.Epoch == ^uint64(0) || t.UpdateSequence == ^uint64(0) {
				return fail(errCheckpointLimit, "lifetime_timer_overflow")
			}
			copy := *t
			copy.Armed = false
			copy.Retired = true
			copy.Logical = false
			copy.NextDeadline = checkpointTimestamp{}
			copy.Pings = slices.Clone(t.Pings)
			for i := range copy.Pings {
				copy.Pings[i].Logical = false
			}
			row := r
			row.Timer = &copy
			v.Timers = append(v.Timers, row)
		}
	}
	slices.SortFunc(v.Work, func(a, b checkpointRecoveryWork) int {
		if a.AdmissionSequence < b.AdmissionSequence {
			return -1
		}
		if a.AdmissionSequence > b.AdmissionSequence {
			return 1
		}
		return 0
	})
	if cap := capValue("delivery.active"); cap > 0 && heldTokens > cap {
		return fail(errCheckpointLimit, "lifetime_tokens")
	}
	if v.AdmissionSequence == ^uint64(0) || v.ActivationSequence == ^uint64(0) {
		return fail(errCheckpointLimit, "lifetime_sequence_overflow")
	}
	// Absolute root/request cutoffs are retained even without a W5 count owner.
	for _, r := range d.Records {
		if x := r.Decision; x != nil {
			if err = deadline("decision", r.ID, x.Deadline, x.Deadline); err == nil {
				err = deadline("decision_root", r.ID, x.RootDeadline, x.RootDeadline)
			}
		}
		if x := r.Replacement; x != nil {
			err = deadline("replacement", r.ID, x.Deadline, x.Deadline)
		}
		if err != nil {
			return checkpointLifetimePlan{}, err
		}
	}
	roomEnd := d.Time.RoomDeadline
	if d.Time.RoomStarted.Present {
		if n := timeValue("room.elapsed"); n > 0 {
			end, e := limitDeadline(checkpointStampTime(d.Time.RoomStarted), time.Duration(n))
			if e != nil {
				return fail(errCheckpointInvalid, "lifetime_room_deadline")
			}
			cut, _ := checkpointTime(end)
			if !roomEnd.Present || checkpointStampBefore(cut, roomEnd) {
				roomEnd = cut
			}
		}
	}
	if d.Time.RoomAccepted > capValue("room.admitted_work") && capValue("room.admitted_work") > 0 {
		return fail(errCheckpointLimit, "lifetime_room_count")
	}
	if err = deadline("room", d.CollaborationID, d.Time.RoomDeadline, roomEnd); err != nil {
		return checkpointLifetimePlan{}, err
	}
	// Domain keys always include the original run and configured name. A read
	// retains exact rational/selected partial or unknown values without revaluation.
	type key struct{ run, scope, name string }
	index := map[key]int{}
	for _, r := range d.Journal.Records {
		if n := r.Native; n != nil {
			for _, a := range n.Allowances {
				k := key{a.Value.RunID, a.Value.Scope, a.Value.Agent}
				x := checkpointRecoveryAllowance{r.Sequence, a}
				if i, ok := index[k]; ok {
					v.Allowances[i] = x
				} else {
					index[k] = len(v.Allowances)
					v.Allowances = append(v.Allowances, x)
				}
			}
		}
	}
	if bounds.Journal != nil {
		b := bounds.Journal
		if _, e := b.normalized(); e != nil {
			return fail(errCheckpointInvalid, "lifetime_journal_bounds")
		}
		original := d.Journal.Options
		if b.MaxEntries == 0 || b.MaxBytes == 0 || b.MaxHistory == 0 || b.MaxPhysical == 0 || b.MaxReservations == 0 || b.MaxRecordBytes == 0 || b.MaxValidationBytes == 0 || b.MaxRecordHistory == 0 {
			return fail(errCheckpointInvalid, "lifetime_journal_bounds")
		}
		if !checkpointBudgetFits(d.Journal.Used, b.capacity()) {
			return fail(errCheckpointLimit, "lifetime_journal")
		}
		held, ok := checkpointBudgetAdd(d.Journal.Used, d.Journal.Reserved)
		if !ok || !checkpointBudgetFits(held, b.capacity()) || d.Journal.ValidationUsed > b.MaxValidationBytes || d.Journal.ValidationReserved > b.MaxValidationBytes-d.Journal.ValidationUsed || uint64(len(d.Journal.Reservations)) > b.MaxReservations {
			return fail(errCheckpointLimit, "lifetime_journal")
		}
		for _, r := range d.Journal.Records {
			if uint64(len(documentMarshalRecovery(r))) > b.MaxRecordBytes || uint64(len(r.Changes)) > b.MaxRecordHistory {
				return fail(errCheckpointLimit, "lifetime_journal_record")
			}
		}
		for _, r := range d.Journal.Reservations {
			if r.Normal.Entries+r.Terminal.Entries > 0 && (b.MaxRecordBytes < original.MaxRecordBytes || b.MaxRecordHistory < original.MaxRecordHistory) {
				return fail(errCheckpointLimit, "lifetime_journal_credit")
			}
		}
		// Original receipt remains untouched; effective ceilings are separate below.
		original.MaxEntries = min(original.MaxEntries, b.MaxEntries)
		original.MaxBytes = min(original.MaxBytes, b.MaxBytes)
		original.MaxHistory = min(original.MaxHistory, b.MaxHistory)
		original.MaxPhysical = min(original.MaxPhysical, b.MaxPhysical)
		original.MaxReservations = min(original.MaxReservations, b.MaxReservations)
		original.MaxRecordBytes = min(original.MaxRecordBytes, b.MaxRecordBytes)
		original.MaxRecordHistory = min(original.MaxRecordHistory, b.MaxRecordHistory)
		original.MaxValidationBytes = min(original.MaxValidationBytes, b.MaxValidationBytes)
		v.EffectiveJournal = original
	} else {
		v.EffectiveJournal = d.Journal.Options
	}
	// The plan encodes Source once and selected subsets at most three more times.
	// Reserve that envelope before marshaling; reader ceilings cannot be raised.
	if uint64(len(raw)) > min(uint64(l.MaxBytes)*8, l.MaxValidationBytes, uint64(1<<30))/4 {
		return fail(errCheckpointLimit, "lifetime_bytes")
	}
	data, err := json.Marshal(v)
	if err != nil || int64(len(data)) > l.MaxBytes*8 || int64(len(data)) > int64(l.MaxValidationBytes) || len(data) > 1<<30 {
		return fail(errCheckpointLimit, "lifetime_bytes")
	}
	return checkpointLifetimePlan{string(data)}, nil
}

func documentMarshalRecovery(v checkpointJournalRecord) []byte { b, _ := json.Marshal(v); return b }

func worksInRecovery(d checkpointStateDocument) uint64 {
	var count uint64
	for _, r := range d.Records {
		if r.Work != nil {
			count++
		}
	}
	return count
}
