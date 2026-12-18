package agents

import (
	"reflect"
	"slices"
	"sync/atomic"
	"time"
)

// This is an observation of the original count owner, never a second limiter.
// Absolute instants and immutable claim identities survive retirement unchanged.
type checkpointLifetime struct {
	CollaborationID string                     `json:"collaborationId"`
	Effective       checkpointLifetimeBounds   `json:"effective"`
	Accepted        uint64                     `json:"accepted"`
	Reserved        uint64                     `json:"reserved"`
	InFlight        uint64                     `json:"inFlight"`
	Claims          uint64                     `json:"claims"`
	Exhaustion      *checkpointLimitExhaustion `json:"exhaustion"`
	Work            []checkpointLifetimeWork   `json:"work"`
}
type checkpointLifetimeBounds struct {
	MaxNativeAttempts      uint64 `json:"maxNativeAttempts"`
	MaxTotalNativeAttempts uint64 `json:"maxTotalNativeAttempts"`
	MaxClaimRecords        uint64 `json:"maxClaimRecords"`
	MaxRepairsPerRoot      uint64 `json:"maxRepairsPerRoot"`
	WorkTimeout            int64  `json:"workTimeout"`
	CoordinationTimeout    int64  `json:"coordinationTimeout"`
}

func checkpointLifetimeEffective(v EffectiveCollaborationLimits) checkpointLifetimeBounds {
	return checkpointLifetimeBounds{uint64(v.MaxNativeAttempts), uint64(v.MaxTotalNativeAttempts), uint64(v.MaxClaimRecords), uint64(v.MaxRepairsPerRoot), int64(v.WorkTimeout), int64(v.CoordinationTimeout)}
}

type checkpointLimitExhaustion struct {
	Kind            CollaborationLimitKind  `json:"kind"`
	Scope           CollaborationLimitScope `json:"scope"`
	CollaborationID string                  `json:"collaborationId"`
	WorkID          string                  `json:"workId"`
	RootID          string                  `json:"rootId"`
	Participant     string                  `json:"participant"`
	AgentID         string                  `json:"agentId"`
	TaskID          string                  `json:"taskId"`
	Limit           uint64                  `json:"limit"`
	Used            uint64                  `json:"used"`
	Reserved        uint64                  `json:"reserved"`
	Deadline        checkpointTimestamp     `json:"deadline"`
}
type checkpointLifetimeWork struct {
	WorkID     string                     `json:"workId"`
	Effective  checkpointLifetimeBounds   `json:"effective"`
	AdmittedAt checkpointTimestamp        `json:"admittedAt"`
	Deadline   checkpointTimestamp        `json:"deadline"`
	Accepted   uint64                     `json:"accepted"`
	Reserved   uint64                     `json:"reserved"`
	InFlight   uint64                     `json:"inFlight"`
	Retired    bool                       `json:"retired"`
	Exhaustion *checkpointLimitExhaustion `json:"exhaustion"`
	Attempts   []checkpointLifetimeClaim  `json:"attempts"`
	Roots      []checkpointLifetimeRoot   `json:"roots"`
}
type checkpointLifetimeClaim struct {
	ClaimID      uint64              `json:"claimId"`
	Participant  string              `json:"participant"`
	AgentID      string              `json:"agentId"`
	AssignmentID string              `json:"assignmentId"`
	Epoch        uint64              `json:"epoch"`
	Role         string              `json:"role"`
	Purpose      string              `json:"purpose"`
	RootID       string              `json:"rootId"`
	ProposalID   string              `json:"proposalId"`
	TaskID       string              `json:"taskId"`
	State        string              `json:"state"`
	Deadline     checkpointTimestamp `json:"deadline"`
	Invalidated  bool                `json:"invalidated"`
}
type checkpointLifetimeRoot struct {
	RootID   string              `json:"rootId"`
	Deadline checkpointTimestamp `json:"deadline"`
	Repairs  []RepairLimitState  `json:"repairs"`
}
type checkpointCountOwner struct {
	h       *Collaboration
	failed  atomic.Bool
	staged  bool // H1 has already preflighted the original invalidation.
	failure string
	claims  map[uint64]string
}

// A count failure can first occur after native waited, or without another
// native task. Its own protected marker makes incomplete owner coverage inert.
func (o *checkpointCountOwner) fail(err error) {
	o.failed.Store(true)
	row := checkpointStateRecord{Kind: "limit", ID: "lifetime-incomplete", Limit: &checkpointLimitRecord{Scope: "collaboration", Kind: "observation_failure", Exhausted: true}}
	if o.failure != "" && o.h.checkpointCommitLocked(o.failure, "limits_failed", true, false, row) == nil {
		o.failure = ""
	}
	o.h.checkpointFailLocked(err)
}
func (o *checkpointCountOwner) release(id string) bool {
	if id == "" {
		return true
	}
	err := o.h.checkpointRowsLocked(id, checkpointJournalRecord{Owner: "collaboration", Kind: "limits_settled", Mutation: "logical", Disposition: "observed", Terminal: true, Error: checkpointSafeError{Category: "none"}}, false)
	if err != nil {
		o.h.checkpointFailLocked(err)
	}
	return err == nil
}
func (o *checkpointCountOwner) finish() {
	if o.release(o.failure) {
		o.failure = ""
	}
}
func (o *checkpointCountOwner) releaseClaim(claim uint64) {
	if o.release(o.claims[claim]) {
		delete(o.claims, claim)
	}
}
func (s *collaborationLimitState) checkpointClaimState(id uint64) string {
	for _, w := range s.order {
		for _, c := range w.claims {
			if c.row.ClaimID == id {
				return c.row.State
			}
		}
	}
	return ""
}

func checkpointLimitError(e *CollaborationLimitError) (*checkpointLimitExhaustion, error) {
	if e == nil {
		return nil, nil
	}
	d, err := checkpointTime(e.Deadline)
	return &checkpointLimitExhaustion{e.Kind, e.Scope, e.CollaborationID, e.WorkID, e.RootID, e.Participant, e.AgentID, e.TaskID, e.Limit, e.Used, e.Reserved, d}, err
}
func (s *collaborationLimitState) checkpointRow() (checkpointStateRecord, error) {
	v := &checkpointLifetime{CollaborationID: s.id, Effective: checkpointLifetimeEffective(s.effective), Accepted: s.accepted, Reserved: s.reserved, InFlight: s.inFlight, Claims: uint64(s.records)}
	var err error
	if v.Exhaustion, err = checkpointLimitError(s.exhaustion); err != nil {
		return checkpointStateRecord{}, err
	}
	for _, w := range s.order {
		a, e := checkpointTime(w.row.AdmittedAt)
		if e != nil {
			return checkpointStateRecord{}, e
		}
		d, e := checkpointTime(w.row.Deadline)
		if e != nil {
			return checkpointStateRecord{}, e
		}
		r := checkpointLifetimeWork{WorkID: w.row.WorkID, Effective: checkpointLifetimeEffective(w.row.Effective), AdmittedAt: a, Deadline: d, Accepted: w.row.Accepted, Reserved: w.row.Reserved, InFlight: w.row.InFlight, Retired: w.row.Retired}
		if r.Exhaustion, err = checkpointLimitError(w.row.Exhaustion); err != nil {
			return checkpointStateRecord{}, err
		}
		for _, c := range w.claims {
			x := c.row
			d, e := checkpointTime(x.Deadline)
			if e != nil {
				return checkpointStateRecord{}, e
			}
			r.Attempts = append(r.Attempts, checkpointLifetimeClaim{x.ClaimID, x.Participant, x.AgentID, x.AssignmentID, x.Epoch, x.Role, x.Purpose, x.RootID, x.ProposalID, x.TaskID, x.State, d, x.Invalidated})
		}
		for _, root := range w.roots {
			d, e := checkpointTime(root.Deadline)
			if e != nil {
				return checkpointStateRecord{}, e
			}
			r.Roots = append(r.Roots, checkpointLifetimeRoot{root.RootID, d, slices.Clone(root.Repairs)})
		}
		slices.SortFunc(r.Roots, func(a, b checkpointLifetimeRoot) int {
			if a.RootID < b.RootID {
				return -1
			}
			if a.RootID > b.RootID {
				return 1
			}
			return 0
		})
		v.Work = append(v.Work, r)
	}
	return checkpointStateRecord{Kind: "limit", ID: "lifetime", Limit: &checkpointLimitRecord{Scope: "collaboration", Kind: "lifetime", Lifetime: v}}, nil
}

// Detached count containers retain the original lease pointers but no live
// guards. Speculation must never invalidate real authorization or charge money.
func (s *collaborationLimitState) checkpointClone() *collaborationLimitState {
	n := *s
	n.checkpoint = nil
	n.works, n.tasks, n.order = make(map[string]*collaborationWorkLimitState), make(map[string]*collaborationAttemptClaim), nil
	for _, w := range s.order {
		nw := *w
		nw.claims, nw.roots = nil, make(map[string]*RepairRootLimitState)
		for _, c := range w.claims {
			nc := *c
			nc.guard, nc.owner, nc.work = nil, &n, &nw
			nw.claims = append(nw.claims, &nc)
			if nc.row.TaskID != "" {
				n.tasks[nc.row.TaskID] = &nc
			}
		}
		for id, root := range w.roots {
			nr := *root
			nr.Repairs = slices.Clone(root.Repairs)
			nw.roots[id] = &nr
		}
		n.works[nw.row.WorkID], n.order = &nw, append(n.order, &nw)
	}
	return &n
}
func (s *collaborationLimitState) checkpointClaim(c *collaborationAttemptClaim) *collaborationAttemptClaim {
	if c == nil {
		return nil
	}
	w := s.works[c.row.WorkID]
	if w == nil || c.index < 0 || c.index >= len(w.claims) || w.claims[c.index].row.ClaimID != c.row.ClaimID {
		return nil
	}
	return w.claims[c.index]
}
func (s *collaborationLimitState) checkpointCost() uint64 {
	n := uint64(len(s.order))*1024 + uint64(s.records)*1024 + uint64(s.rootRecords)*1024
	for _, w := range s.order {
		n += uint64(len(w.row.WorkID))
		for _, r := range w.roots {
			n += uint64(len(r.Repairs)) * 256
		}
	}
	return n
}

// Preflight a closed projection under h.mu. The actual owner mutation and
// journal publication follow synchronously while native producers are excluded.
// Physical cleanup always runs, even when observation has exhausted its bounds.
func (s *collaborationLimitState) checkpointChange(physical bool, fn func(*collaborationLimitState) error, claimIDs ...uint64) error {
	o := s.checkpoint
	if o == nil || o.staged {
		return fn(s)
	}
	var claim uint64
	if len(claimIDs) > 0 {
		claim = claimIDs[0]
	}
	cleanup := func() error {
		err := fn(s)
		if claim > 0 && checkpointOneOf(s.checkpointClaimState(claim), "settled", "rejected") {
			o.releaseClaim(claim)
		}
		return err
	}
	if o.failed.Load() {
		if physical {
			return cleanup()
		}
		return checkpointFailure(errCheckpointLimit, "limit_observation_failed", nil)
	}
	b, err := o.h.journal.beginBatch()
	var reservation string
	var terminal, admitted bool
	if err == nil {
		err = b.charge(s.checkpointCost())
	}
	if err == nil {
		n := s.checkpointClone()
		_ = fn(n) // Exhaustion is an owner mutation even when admission fails.
		var row checkpointStateRecord
		row, err = n.checkpointRow()
		if err == nil {
			shadow := &Collaboration{journal: b.draft, checkpointOwners: o.h.checkpointOwners}
			if claim > 0 && (n.records > s.records || o.claims[claim] != "") {
				reservation = o.claims[claim]
				admitted = reservation == ""
				terminal = physical && checkpointOneOf(n.checkpointClaimState(claim), "settled", "rejected")
				if admitted {
					reservation, err = shadow.checkpointReserve("limit_claim", 2, 1, 1)
				}
				if err == nil {
					err = shadow.checkpointCommitLocked(reservation, "limits", terminal, admitted, row)
				}
			} else {
				err = shadow.checkpointCountRowLocked(row)
			}
		}
	}
	if err != nil {
		if b != nil {
			b.abort()
		}
		o.fail(err)
		if physical {
			return cleanup()
		}
		return err
	}
	result := fn(s)
	b.commit()
	if admitted {
		o.claims[claim] = reservation
	}
	if terminal {
		delete(o.claims, claim)
	}
	return result
}
func (h *Collaboration) checkpointCountRowLocked(row checkpointStateRecord) error {
	h.journal.mu.Lock()
	same := slices.ContainsFunc(h.journal.rows, func(old checkpointStateRecord) bool {
		row.Version = old.Version
		return old.Kind == row.Kind && old.ID == row.ID && reflect.DeepEqual(old, row)
	})
	h.journal.mu.Unlock()
	if same {
		return nil
	}
	id, err := h.checkpointReserve("limits", 1, 1, 1)
	if err != nil {
		return err
	}
	return h.checkpointCommitLocked(id, "limits", true, true, row)
}

func (s *collaborationLimitState) reserveNativeLocked(workID string, target collaborationLimitTarget, now time.Time) (c *collaborationAttemptClaim, err error) {
	err = s.checkpointChange(false, func(n *collaborationLimitState) error {
		var e error
		c, e = n.reserveNativeCoreLocked(workID, target, now)
		return e
	}, s.nextClaim+1)
	return
}
func (s *collaborationLimitState) authorizeNativeLocked(c *collaborationAttemptClaim, target collaborationLimitTarget, now time.Time) error {
	if !s.owns(c) {
		return ErrWorkStatusStale
	}
	return s.checkpointChange(false, func(n *collaborationLimitState) error {
		return n.authorizeNativeCoreLocked(n.checkpointClaim(c), target, now)
	})
}
func (s *collaborationLimitState) queuedLocked(c *collaborationAttemptClaim, task string) error {
	if !s.owns(c) {
		return ErrWorkStatusStale
	}
	if checkpointOneOf(c.row.State, "accepted", "settled") && c.row.TaskID == task {
		return nil
	}
	return s.checkpointChange(true, func(n *collaborationLimitState) error { return n.queuedCoreLocked(n.checkpointClaim(c), task) }, c.row.ClaimID)
}
func (s *collaborationLimitState) rejectedLocked(c *collaborationAttemptClaim) error {
	if !s.owns(c) {
		return ErrWorkStatusStale
	}
	if c.row.State == "rejected" {
		return nil
	}
	return s.checkpointChange(true, func(n *collaborationLimitState) error { return n.rejectedCoreLocked(n.checkpointClaim(c)) }, c.row.ClaimID)
}
func (s *collaborationLimitState) settledLocked(c *collaborationAttemptClaim, task string) error {
	if !s.owns(c) {
		return ErrWorkStatusStale
	}
	if c.row.State == "settled" && c.row.TaskID == task {
		return nil
	}
	return s.checkpointChange(true, func(n *collaborationLimitState) error { return n.settledCoreLocked(n.checkpointClaim(c), task) }, c.row.ClaimID)
}
func (s *collaborationLimitState) invalidateLeaseLocked(lease *collaborationLease) {
	_ = s.checkpointChange(true, func(n *collaborationLimitState) error { n.invalidateLeaseCoreLocked(lease); return nil })
}
func (s *collaborationLimitState) retireWorkLocked(workID string) {
	_ = s.checkpointChange(true, func(n *collaborationLimitState) error { n.retireWorkCoreLocked(workID); return nil })
}
func (s *collaborationLimitState) recordRepairLocked(workID, rootID, repairID, kind string, deadline, now time.Time) error {
	return s.checkpointChange(false, func(n *collaborationLimitState) error {
		return n.recordRepairCoreLocked(workID, rootID, repairID, kind, deadline, now)
	})
}
func (s *collaborationLimitState) waitDeadlineLocked(workID string, root, now time.Time) (deadline time.Time, err error) {
	err = s.checkpointChange(false, func(n *collaborationLimitState) error {
		var e error
		deadline, e = n.waitDeadlineCoreLocked(workID, root, now)
		return e
	})
	return
}
func (s *collaborationLimitState) exhaustionLocked(w *collaborationWorkLimitState, kind CollaborationLimitKind, scope CollaborationLimitScope, limit, used, reserved uint64, target collaborationLimitTarget) (err error) {
	return s.checkpointChange(true, func(n *collaborationLimitState) error {
		return n.exhaustionCoreLocked(n.works[w.row.WorkID], kind, scope, limit, used, reserved, target)
	})
}

func checkpointEffectiveLimits(v checkpointLifetimeBounds) bool {
	return checkpointOwnerCounts(v.MaxNativeAttempts, v.MaxTotalNativeAttempts, v.MaxClaimRecords, v.MaxRepairsPerRoot) && v.MaxNativeAttempts > 0 && v.MaxTotalNativeAttempts >= v.MaxNativeAttempts && v.MaxClaimRecords > 0 && v.MaxRepairsPerRoot > 0 && v.WorkTimeout > 0 && v.CoordinationTimeout > 0 && v.CoordinationTimeout <= v.WorkTimeout
}
func checkpointLifetimeValid(v *checkpointLifetime, max uint64) bool {
	if v == nil || !checkpointRecordLabel(v.CollaborationID) || !checkpointEffectiveLimits(v.Effective) || uint64(len(v.Work)) > max || v.Claims > uint64(v.Effective.MaxClaimRecords) {
		return false
	}
	works, tasks, claims := map[string]bool{}, map[string]bool{}, map[uint64]bool{}
	var accepted, reserved, flight uint64
	for _, w := range v.Work {
		if !checkpointRecordLabel(w.WorkID) || works[w.WorkID] || !checkpointEffectiveLimits(w.Effective) || w.Effective.MaxTotalNativeAttempts != v.Effective.MaxTotalNativeAttempts || w.Effective.MaxClaimRecords != v.Effective.MaxClaimRecords || w.Effective.MaxNativeAttempts > v.Effective.MaxNativeAttempts || w.Effective.MaxRepairsPerRoot > v.Effective.MaxRepairsPerRoot || w.Effective.WorkTimeout > v.Effective.WorkTimeout || w.Effective.CoordinationTimeout > v.Effective.CoordinationTimeout || !w.AdmittedAt.Present || !w.AdmittedAt.valid() || !w.Deadline.Present || !w.Deadline.valid() || !checkpointStampBefore(w.AdmittedAt, w.Deadline) || uint64(len(w.Attempts)) > max || uint64(len(w.Roots)) > max {
			return false
		}
		works[w.WorkID] = true
		var a, r, f uint64
		for _, c := range w.Attempts {
			if c.ClaimID == 0 || c.ClaimID > v.Claims || claims[c.ClaimID] || !checkpointRecipientValid(checkpointRecipient{c.Participant, c.AgentID, c.AssignmentID, c.Epoch}) || !checkpointOneOf(c.Role, "participant", "supervisor") || !validLimitPurpose(c.Purpose) || !checkpointOptionalLabel(c.RootID) || !checkpointOptionalLabel(c.ProposalID) || !checkpointOptionalLabel(c.TaskID) || !c.Deadline.Present || !c.Deadline.valid() || checkpointStampBefore(w.Deadline, c.Deadline) || !checkpointStampBefore(w.AdmittedAt, c.Deadline) || w.Retired && !c.Invalidated {
				return false
			}
			claims[c.ClaimID] = true
			switch c.State {
			case "reserved":
				r++
				f++
				if c.TaskID != "" {
					return false
				}
			case "accepted", "settled":
				a++
				if c.TaskID == "" || tasks[c.TaskID] {
					return false
				}
				tasks[c.TaskID] = true
				if c.State == "accepted" {
					f++
				}
			case "rejected":
				if c.TaskID != "" {
					return false
				}
			default:
				return false
			}
		}
		if a != w.Accepted || r != w.Reserved || f != w.InFlight || a+r > uint64(w.Effective.MaxNativeAttempts) {
			return false
		}
		roots := map[string]bool{}
		for _, root := range w.Roots {
			if !checkpointRecordLabel(root.RootID) || roots[root.RootID] || !root.Deadline.Present || !root.Deadline.valid() || checkpointStampBefore(w.Deadline, root.Deadline) || !checkpointStampBefore(w.AdmittedAt, root.Deadline) || len(root.Repairs) == 0 || uint64(len(root.Repairs)) > w.Effective.MaxRepairsPerRoot {
				return false
			}
			roots[root.RootID] = true
			ids := map[string]bool{}
			for _, repair := range root.Repairs {
				if !checkpointRecordLabel(repair.ID) || ids[repair.ID] || !checkpointOneOf(repair.Kind, "participant", "schema") {
					return false
				}
				ids[repair.ID] = true
			}
		}
		if !checkpointLimitExhaustionValid(w.Exhaustion, v.CollaborationID, w.WorkID) {
			return false
		}
		accepted += a
		reserved += r
		flight += f
	}
	return accepted == v.Accepted && reserved == v.Reserved && flight == v.InFlight && accepted+reserved <= uint64(v.Effective.MaxTotalNativeAttempts) && uint64(len(claims)) == v.Claims && checkpointLimitExhaustionValid(v.Exhaustion, v.CollaborationID, "")
}
func checkpointLimitExhaustionValid(e *checkpointLimitExhaustion, collaboration, work string) bool {
	if e == nil {
		return true
	}
	return e.CollaborationID == collaboration && checkpointRecordLabel(e.WorkID) && (work == "" || e.WorkID == work) && checkpointOptionalLabel(e.RootID) && checkpointOptionalLabel(e.Participant) && checkpointOptionalLabel(e.AgentID) && checkpointOptionalLabel(e.TaskID) && checkpointOneOf(string(e.Scope), "work", "collaboration", "repair_root") && checkpointOneOf(string(e.Kind), "native_attempts", "claim_records", "repair_attempts", "work_lifetime") && e.Deadline.valid() && (e.Kind == CollaborationWorkLifetime) == e.Deadline.Present && e.Used <= e.Limit && e.Reserved <= e.Limit-e.Used
}

func checkpointLifetimeHistory(c checkpointJournalChange) error {
	var a, b *checkpointLifetime
	if c.Before != nil && c.Before.Limit != nil {
		a = c.Before.Limit.Lifetime
	}
	if c.After != nil && c.After.Limit != nil {
		b = c.After.Limit.Lifetime
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "lifetime_history", nil) }
	if a == nil {
		if b != nil && (c.After.ID != "lifetime" || b.Claims != 0 || b.Exhaustion != nil) {
			return fail()
		}
		return nil
	}
	if b == nil || a.CollaborationID != b.CollaborationID || a.Effective != b.Effective || a.Claims > b.Claims || len(a.Work) > len(b.Work) || a.Exhaustion != nil && !reflect.DeepEqual(a.Exhaustion, b.Exhaustion) {
		return fail()
	}
	for i, old := range a.Work {
		n := b.Work[i]
		if old.WorkID != n.WorkID || old.Effective != n.Effective || old.AdmittedAt != n.AdmittedAt || old.Deadline != n.Deadline || old.Retired && !n.Retired || old.Exhaustion != nil && !reflect.DeepEqual(old.Exhaustion, n.Exhaustion) || len(old.Attempts) > len(n.Attempts) {
			return fail()
		}
		for k, x := range old.Attempts {
			y := n.Attempts[k]
			beforeState, beforeTask, beforeInvalid := x.State, x.TaskID, x.Invalidated
			x.State, x.TaskID, x.Invalidated = y.State, y.TaskID, y.Invalidated
			if x != y || beforeInvalid && !y.Invalidated || beforeTask != "" && beforeTask != y.TaskID || beforeState != y.State && !(beforeState == "reserved" && checkpointOneOf(y.State, "accepted", "rejected") || beforeState == "accepted" && y.State == "settled") {
				return fail()
			}
		}
		for _, c := range n.Attempts[len(old.Attempts):] {
			if old.Retired || c.ClaimID <= a.Claims || c.State != "reserved" || c.Invalidated {
				return fail()
			}
		}
		for _, r := range old.Roots {
			k := slices.IndexFunc(n.Roots, func(x checkpointLifetimeRoot) bool { return x.RootID == r.RootID })
			if k < 0 {
				return fail()
			}
			next := n.Roots[k]
			if r.Deadline != next.Deadline || len(r.Repairs) > len(next.Repairs) || !slices.Equal(r.Repairs, next.Repairs[:len(r.Repairs)]) {
				return fail()
			}
		}
	}
	for _, w := range b.Work[len(a.Work):] {
		if len(w.Attempts) != 0 || len(w.Roots) != 0 || w.Exhaustion != nil || w.Retired {
			return fail()
		}
	}
	return nil
}
