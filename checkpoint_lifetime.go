package agents

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

// This is an observation of the original count owner, never a second limiter.
// Absolute instants and immutable claim identities survive retirement unchanged.
type checkpointLifetime struct {
	Sharded         bool                       `json:"sharded,omitempty"`
	Revision        uint64                     `json:"revision,omitempty"`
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
func (s *collaborationLimitState) checkpointRow(selected ...string) (checkpointStateRecord, error) {
	v := &checkpointLifetime{CollaborationID: s.id, Effective: checkpointLifetimeEffective(s.effective), Accepted: s.accepted, Reserved: s.reserved, InFlight: s.inFlight, Claims: uint64(s.records)}
	var err error
	if v.Exhaustion, err = checkpointLimitError(s.exhaustion); err != nil {
		return checkpointStateRecord{}, err
	}
	for _, w := range s.order {
		if len(selected) > 0 && selected[0] != "" && w.row.WorkID != selected[0] {
			continue
		}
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

func checkpointLifetimeID(work string) string {
	return fmt.Sprintf("lifetime-%x", sha256.Sum256([]byte(work)))
}

// Reserve the largest later receipt, including task IDs assigned only at native
// acceptance and exhaustion identities from another work. Labels are bounded
// to 256 UTF-8 bytes; ASCII controls have the largest JSON expansion (six bytes).
func (h *Collaboration) checkpointCountFits(rows ...checkpointStateRecord) error {
	pos := checkpointPosition{^uint64(0), ^uint64(0), ^uint64(0)}
	record := checkpointJournalRecord{ID: newID(), TransactionID: newID(), ReservationID: "reservation-18446744073709551615", CapabilityDecisionID: newID(), Owner: "collaboration", Kind: "limits", Mutation: "logical", Disposition: "applied", Terminal: true, Sequence: ^uint64(0), Before: pos, After: pos, Error: checkpointSafeError{Category: "none"}}
	label := strings.Repeat("\x01", 256)
	exhaustion := &checkpointLimitExhaustion{Kind: CollaborationRepairAttempts, Scope: CollaborationLimitHandle, CollaborationID: label, WorkID: label, RootID: label, Participant: label, AgentID: label, TaskID: label, Limit: ^uint64(0), Used: ^uint64(0), Reserved: ^uint64(0)}
	exhaustion.Deadline = checkpointTimestamp{Seconds: -1 << 63, Nanoseconds: ^uint32(0)}
	for _, row := range rows {
		future, err := checkpointCopyData(row, h.journal.snapshot.Options.MaxRecordBytes)
		if err != nil {
			return err
		}
		v := future.Limit.Lifetime
		future.Version, v.Revision, v.Accepted, v.Reserved, v.InFlight, v.Claims = ^uint64(0), ^uint64(0), ^uint64(0), ^uint64(0), ^uint64(0), ^uint64(0)
		v.Exhaustion = exhaustion
		for i := range v.Work {
			w := &v.Work[i]
			w.Accepted, w.Reserved, w.InFlight, w.Exhaustion = ^uint64(0), ^uint64(0), ^uint64(0), exhaustion
			for j := range w.Attempts {
				c := &w.Attempts[j]
				if c.TaskID == "" {
					c.TaskID = strings.Repeat("f", 32)
				}
				c.State = "accepted"
			}
		}
		record.Changes = append(record.Changes, checkpointJournalChange{Before: &future, After: &future})
	}
	raw, err := json.Marshal(record)
	if err != nil || uint64(len(raw)) > h.journal.snapshot.Options.MaxRecordBytes {
		return checkpointFailure(errCheckpointLimit, "count_terminal_bytes", nil)
	}
	return nil
}

func checkpointLifetimeCut(x *checkpointIdentityIndex) error {
	var latest *checkpointLifetime
	var exhaustion *checkpointLimitExhaustion
	legacy := false
	var accepted, reserved, flight, count uint64
	claims, tasks := map[uint64]bool{}, map[string]bool{}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "lifetime_cut", nil) }
	for _, r := range x.records {
		if r.Limit == nil || r.Limit.Lifetime == nil {
			continue
		}
		v := r.Limit.Lifetime
		if !v.Sharded {
			legacy = true
			continue
		}
		if latest != nil && (v.CollaborationID != latest.CollaborationID || v.Effective != latest.Effective) {
			return fail()
		}
		if latest != nil && v.Revision == latest.Revision && (v.Accepted != latest.Accepted || v.Reserved != latest.Reserved || v.InFlight != latest.InFlight || v.Claims != latest.Claims || !reflect.DeepEqual(v.Exhaustion, latest.Exhaustion)) {
			return fail()
		}
		if latest == nil || v.Revision > latest.Revision {
			latest = v
		}
		if v.Exhaustion != nil {
			if exhaustion != nil && !reflect.DeepEqual(exhaustion, v.Exhaustion) {
				return fail()
			}
			exhaustion = v.Exhaustion
		}
		w := v.Work[0]
		if !x.work(w.WorkID) {
			return fail()
		}
		accepted += w.Accepted
		reserved += w.Reserved
		flight += w.InFlight
		for _, c := range w.Attempts {
			if claims[c.ClaimID] || c.TaskID != "" && tasks[c.TaskID] {
				return fail()
			}
			claims[c.ClaimID], tasks[c.TaskID] = true, c.TaskID != ""
			count++
		}
	}
	if latest != nil && (legacy || latest.Accepted != accepted || latest.Reserved != reserved || latest.InFlight != flight || latest.Claims != count || !reflect.DeepEqual(latest.Exhaustion, exhaustion)) {
		return fail()
	}
	return nil
}

// Each work retains its own immutable history. The last changed shard carries
// the original collaboration totals; cut validation recomputes them across all
// shards. Later admissions therefore never enlarge an older work's receipt.
func (s *collaborationLimitState) checkpointRows(previous *collaborationLimitState, revision uint64, work string) ([]checkpointStateRecord, error) {
	row, err := s.checkpointRow(work)
	if err != nil {
		return nil, err
	}
	var old *checkpointLifetime
	if previous != nil {
		before, e := previous.checkpointRow(work)
		if e != nil {
			return nil, e
		}
		old = before.Limit.Lifetime
	}
	v := row.Limit.Lifetime
	var rows []checkpointStateRecord
	for i, w := range v.Work {
		if work != "" && w.WorkID != work {
			continue
		}
		if old != nil && i < len(old.Work) && reflect.DeepEqual(w, old.Work[i]) {
			continue
		}
		part := *v
		part.Sharded, part.Revision, part.Work = true, revision, []checkpointLifetimeWork{w}
		rows = append(rows, checkpointStateRecord{Kind: "limit", ID: checkpointLifetimeID(w.WorkID), Limit: &checkpointLimitRecord{Scope: "collaboration", Kind: "lifetime", WorkID: w.WorkID, Lifetime: &part}})
	}
	return rows, nil
}

// Affected count containers retain lease identity but no live guards. Unchanged
// work remains read-only; speculation cannot revoke authorization or charge money.
func (s *collaborationLimitState) checkpointClone(selected ...string) *collaborationLimitState {
	n := *s
	n.checkpoint = nil
	n.works, n.tasks, n.order = make(map[string]*collaborationWorkLimitState), make(map[string]*collaborationAttemptClaim), nil
	for _, w := range s.order {
		if len(selected) > 0 && selected[0] != "" && w.row.WorkID != selected[0] {
			n.works[w.row.WorkID], n.order = w, append(n.order, w)
			for _, c := range w.claims {
				if c.row.TaskID != "" {
					n.tasks[c.row.TaskID] = c
				}
			}
			continue
		}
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
	n := uint64(len(s.order))*4096 + uint64(s.records)*4096 + uint64(s.rootRecords)*4096
	for _, w := range s.order {
		n += uint64(len(w.row.WorkID))
		for _, r := range w.roots {
			n += uint64(len(r.Repairs)) * 256
		}
	}
	return n
}

type checkpointCountMutation struct {
	claim    uint64
	terminal bool
	work     string
	target   string
}

// Preflight a closed projection under h.mu. The actual owner mutation and
// journal publication follow synchronously while native producers are excluded.
// Physical cleanup always runs, even when observation has exhausted its bounds.
func (s *collaborationLimitState) checkpointChange(physical bool, fn func(*collaborationLimitState) error, mutations ...checkpointCountMutation) error {
	o := s.checkpoint
	if o == nil || o.staged {
		return fn(s)
	}
	var mutation checkpointCountMutation
	if len(mutations) > 0 {
		mutation = mutations[0]
	}
	claim := mutation.claim
	protected := ""
	if claim > 0 {
		protected = o.claims[claim]
	}
	if mutation.work != "" {
		protected = o.h.checkpointOwners.limitWorks[mutation.work]
	}
	cleanup := func() error {
		err := fn(s)
		if claim > 0 && checkpointOneOf(s.checkpointClaimState(claim), "settled", "rejected") {
			o.releaseClaim(claim)
		}
		if mutation.work != "" && o.release(protected) {
			delete(o.h.checkpointOwners.limitWorks, mutation.work)
		}
		return err
	}
	if o.failed.Load() {
		if physical {
			return cleanup()
		}
		return checkpointFailure(errCheckpointLimit, "limit_observation_failed", nil)
	}
	b, err := o.h.journal.beginBatch(checkpointValidationCredit{protected, claim > 0 && !mutation.terminal})
	var reservation string
	var terminal, admitted bool
	if err == nil {
		err = b.charge(s.checkpointCost())
	}
	if err == nil {
		n := s.checkpointClone(mutation.target)
		_ = fn(n) // Exhaustion is an owner mutation even when admission fails.
		var rows []checkpointStateRecord
		rows, err = n.checkpointRows(s, b.draft.snapshot.Position.JournalSequence+1, mutation.target)
		if err == nil && !mutation.terminal && mutation.work == "" {
			err = o.h.checkpointCountFits(rows...)
		}
		if err == nil {
			shadow := &Collaboration{journal: b.draft, checkpointOwners: o.h.checkpointOwners}
			if mutation.work != "" && protected != "" {
				terminal = true
				err = shadow.checkpointCommitLocked(protected, "limits", true, false, rows...)
			} else if claim > 0 && (n.records > s.records || o.claims[claim] != "") {
				reservation = o.claims[claim]
				admitted = reservation == ""
				terminal = physical && checkpointOneOf(n.checkpointClaimState(claim), "settled", "rejected")
				if admitted {
					reservation, err = shadow.checkpointReserve("limit_claim", 2, 1, uint64(len(rows)))
				}
				if err == nil {
					err = shadow.checkpointCommitLocked(reservation, "limits", terminal, admitted, rows...)
				}
			} else {
				err = shadow.checkpointCountRowsLocked(rows...)
			}
		}
	}
	if err != nil {
		if b != nil {
			b.abort()
		}
		if physical {
			o.fail(err)
		}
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
		delete(o.h.checkpointOwners.limitWorks, mutation.work)
	}
	return result
}
func (h *Collaboration) checkpointCountRowsLocked(rows ...checkpointStateRecord) error {
	if len(rows) == 0 {
		return nil
	}
	id, err := h.checkpointReserve("limits", 1, 1, uint64(len(rows)))
	if err != nil {
		return err
	}
	return h.checkpointCommitLocked(id, "limits", true, true, rows...)
}

func (s *collaborationLimitState) reserveNativeLocked(workID string, target collaborationLimitTarget, now time.Time) (c *collaborationAttemptClaim, err error) {
	err = s.checkpointChange(false, func(n *collaborationLimitState) error {
		var e error
		c, e = n.reserveNativeCoreLocked(workID, target, now)
		return e
	}, checkpointCountMutation{claim: s.nextClaim + 1, target: workID})
	return
}
func (s *collaborationLimitState) authorizeNativeLocked(c *collaborationAttemptClaim, target collaborationLimitTarget, now time.Time) error {
	if !s.owns(c) {
		return ErrWorkStatusStale
	}
	return s.checkpointChange(false, func(n *collaborationLimitState) error {
		return n.authorizeNativeCoreLocked(n.checkpointClaim(c), target, now)
	}, checkpointCountMutation{target: c.row.WorkID})
}
func (s *collaborationLimitState) queuedLocked(c *collaborationAttemptClaim, task string) error {
	if !s.owns(c) {
		return ErrWorkStatusStale
	}
	if checkpointOneOf(c.row.State, "accepted", "settled") && c.row.TaskID == task {
		return nil
	}
	return s.checkpointChange(true, func(n *collaborationLimitState) error { return n.queuedCoreLocked(n.checkpointClaim(c), task) }, checkpointCountMutation{claim: c.row.ClaimID, target: c.row.WorkID})
}
func (s *collaborationLimitState) rejectedLocked(c *collaborationAttemptClaim) error {
	if !s.owns(c) {
		return ErrWorkStatusStale
	}
	if c.row.State == "rejected" {
		return nil
	}
	return s.checkpointChange(true, func(n *collaborationLimitState) error { return n.rejectedCoreLocked(n.checkpointClaim(c)) }, checkpointCountMutation{claim: c.row.ClaimID, terminal: true, target: c.row.WorkID})
}
func (s *collaborationLimitState) settledLocked(c *collaborationAttemptClaim, task string) error {
	if !s.owns(c) {
		return ErrWorkStatusStale
	}
	if c.row.State == "settled" && c.row.TaskID == task {
		return nil
	}
	return s.checkpointChange(true, func(n *collaborationLimitState) error { return n.settledCoreLocked(n.checkpointClaim(c), task) }, checkpointCountMutation{claim: c.row.ClaimID, terminal: true, target: c.row.WorkID})
}
func (s *collaborationLimitState) invalidateLeaseLocked(lease *collaborationLease) {
	_ = s.checkpointChange(true, func(n *collaborationLimitState) error { n.invalidateLeaseCoreLocked(lease); return nil })
}
func (s *collaborationLimitState) retireWorkLocked(workID string) {
	if w := s.works[workID]; w == nil || w.row.Retired {
		return
	}
	_ = s.checkpointChange(true, func(n *collaborationLimitState) error { n.retireWorkCoreLocked(workID); return nil }, checkpointCountMutation{work: workID, target: workID})
}
func (s *collaborationLimitState) recordRepairLocked(workID, rootID, repairID, kind string, deadline, now time.Time) error {
	return s.checkpointChange(false, func(n *collaborationLimitState) error {
		return n.recordRepairCoreLocked(workID, rootID, repairID, kind, deadline, now)
	}, checkpointCountMutation{target: workID})
}
func (s *collaborationLimitState) waitDeadlineLocked(workID string, root, now time.Time) (deadline time.Time, err error) {
	err = s.checkpointChange(false, func(n *collaborationLimitState) error {
		var e error
		deadline, e = n.waitDeadlineCoreLocked(workID, root, now)
		return e
	}, checkpointCountMutation{target: workID})
	return
}
func (s *collaborationLimitState) exhaustionLocked(w *collaborationWorkLimitState, kind CollaborationLimitKind, scope CollaborationLimitScope, limit, used, reserved uint64, target collaborationLimitTarget) (err error) {
	return s.checkpointChange(true, func(n *collaborationLimitState) error {
		return n.exhaustionCoreLocked(n.works[w.row.WorkID], kind, scope, limit, used, reserved, target)
	}, checkpointCountMutation{target: w.row.WorkID})
}

func checkpointEffectiveLimits(v checkpointLifetimeBounds) bool {
	return checkpointOwnerCounts(v.MaxNativeAttempts, v.MaxTotalNativeAttempts, v.MaxClaimRecords, v.MaxRepairsPerRoot) && v.MaxNativeAttempts > 0 && v.MaxTotalNativeAttempts >= v.MaxNativeAttempts && v.MaxClaimRecords > 0 && v.MaxRepairsPerRoot > 0 && v.WorkTimeout > 0 && v.CoordinationTimeout > 0 && v.CoordinationTimeout <= v.WorkTimeout
}
func checkpointLifetimeValid(v *checkpointLifetime, max uint64) bool {
	if v == nil || !checkpointRecordLabel(v.CollaborationID) || !checkpointEffectiveLimits(v.Effective) || uint64(len(v.Work)) > max || v.Claims > uint64(v.Effective.MaxClaimRecords) {
		return false
	}
	if v.Sharded && (v.Revision == 0 || len(v.Work) != 1) || !v.Sharded && v.Revision != 0 {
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
	exact := accepted == v.Accepted && reserved == v.Reserved && flight == v.InFlight && uint64(len(claims)) == v.Claims
	partial := v.Sharded && accepted <= v.Accepted && reserved <= v.Reserved && flight <= v.InFlight && uint64(len(claims)) <= v.Claims
	return (exact || partial) && v.Accepted+v.Reserved <= uint64(v.Effective.MaxTotalNativeAttempts) && checkpointLimitExhaustionValid(v.Exhaustion, v.CollaborationID, "")
}
func checkpointLimitExhaustionValid(e *checkpointLimitExhaustion, collaboration, work string) bool {
	if e == nil {
		return true
	}
	return e.CollaborationID == collaboration && checkpointRecordLabel(e.WorkID) && (work == "" || e.WorkID == work) && checkpointOptionalLabel(e.RootID) && checkpointOptionalLabel(e.Participant) && checkpointOptionalLabel(e.AgentID) && checkpointOptionalLabel(e.TaskID) && checkpointOneOf(string(e.Scope), "work", "collaboration", "repair_root") && checkpointOneOf(string(e.Kind), "native_attempts", "claim_records", "repair_attempts", "work_lifetime") && e.Deadline.valid() && (e.Kind == CollaborationWorkLifetime) == e.Deadline.Present && e.Used <= e.Limit && e.Reserved <= e.Limit-e.Used
}

func checkpointLifetimeHistory(c checkpointJournalChange, recovery ...bool) error {
	var a, b *checkpointLifetime
	if c.Before != nil && c.Before.Limit != nil {
		a = c.Before.Limit.Lifetime
	}
	if c.After != nil && c.After.Limit != nil {
		b = c.After.Limit.Lifetime
	}
	fail := func() error { return checkpointFailure(errCheckpointInvalid, "lifetime_history", nil) }
	if a == nil {
		if b != nil && (!b.Sharded && (c.After.ID != "lifetime" || b.Claims != 0 || b.Exhaustion != nil) || b.Sharded && (len(b.Work) != 1 || len(b.Work[0].Attempts) != 0 || len(b.Work[0].Roots) != 0 || b.Work[0].Retired || b.Work[0].Exhaustion != nil)) {
			return fail()
		}
		return nil
	}
	if len(recovery) > 0 && recovery[0] && b != nil {
		expected, err := checkpointRecoveryLifetimeValue(a, b.Effective)
		if err != nil || a.Sharded && a.Revision >= b.Revision {
			return fail()
		}
		expected.Revision = b.Revision
		if !reflect.DeepEqual(expected, b) {
			return fail()
		}
		return nil
	}
	if b == nil || a.Sharded != b.Sharded || a.Sharded && a.Revision >= b.Revision || a.CollaborationID != b.CollaborationID || a.Effective != b.Effective || a.Claims > b.Claims || a.Accepted > b.Accepted || len(a.Work) > len(b.Work) || a.Exhaustion != nil && !reflect.DeepEqual(a.Exhaustion, b.Exhaustion) {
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
