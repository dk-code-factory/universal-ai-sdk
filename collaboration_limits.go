package agents

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// ErrCollaborationLimit identifies count or lifetime exhaustion. It also matches
// ErrWorkLimit, so existing backpressure handling continues to work.
var ErrCollaborationLimit = fmt.Errorf("collaboration execution limit exhausted: %w", ErrWorkLimit)

// CollaborationLimits adds lifetime bounds to the existing queue, delivery and
// coordinator owners. A nil option disables these additional bounds. Zero fields
// use 64 native attempts/work, 4096 attempts/collaboration, 8192 retained claim
// records and eight repairs/root. Timeout fields inherit existing owner bounds.
// Attempts count controller-accepted tasks, including accepted tasks cancelled or
// denied spending before invocation. Native child observations consume no attempt.
// These counts do not reserve money or impose an invoice or native-child cap.
type CollaborationLimits struct {
	Clock CollaborationClock

	MaxNativeAttempts, MaxTotalNativeAttempts, MaxClaimRecords, MaxRepairsPerRoot int
	WorkTimeout, CoordinationTimeout                                              time.Duration
}

// EffectiveCollaborationLimits contains scalar bounds only, never a live clock capability.
type EffectiveCollaborationLimits struct {
	MaxNativeAttempts, MaxTotalNativeAttempts, MaxClaimRecords, MaxRepairsPerRoot int
	WorkTimeout, CoordinationTimeout                                              time.Duration
}

// WorkLimitOverrides may narrow the corresponding collaboration bounds. Zero
// inherits; negative values and widening fail before work admission.
type WorkLimitOverrides struct {
	MaxNativeAttempts, MaxRepairsPerRoot int
	Timeout                              time.Duration
}

// CollaborationLimitKind and CollaborationLimitScope contain SDK-defined values.
type CollaborationLimitKind string
type CollaborationLimitScope string

const (
	CollaborationNativeAttempts CollaborationLimitKind  = "native_attempts"
	CollaborationClaimRecords   CollaborationLimitKind  = "claim_records"
	CollaborationRepairAttempts CollaborationLimitKind  = "repair_attempts"
	CollaborationWorkLifetime   CollaborationLimitKind  = "work_lifetime"
	CollaborationLimitWork      CollaborationLimitScope = "work"
	CollaborationLimitHandle    CollaborationLimitScope = "collaboration"
	CollaborationLimitRoot      CollaborationLimitScope = "repair_root"
)

// CollaborationLimitError is a bounded recovery record. Aggregate identity is
// explicit; participant/task fields are present only for an actual target/task.
// Deadline is used for lifetime exhaustion, Limit/Used/Reserved for counts.
type CollaborationLimitError struct {
	Kind                                                          CollaborationLimitKind
	Scope                                                         CollaborationLimitScope
	CollaborationID, WorkID, RootID, Participant, AgentID, TaskID string
	Limit, Used, Reserved                                         uint64
	Deadline                                                      time.Time
}

func (e *CollaborationLimitError) Error() string {
	return fmt.Sprintf("collaboration limit %s exhausted in %s", e.Kind, e.Scope)
}
func (e *CollaborationLimitError) Unwrap() error { return ErrCollaborationLimit }

// NativeAttemptState records an exact host task claim; TaskID is populated only
// by actual controller acceptance. State is reserved, accepted, rejected or
// settled. Invalidated retires new authorization without erasing physical work.
type NativeAttemptState struct {
	Correlation
	ClaimID                                                                 uint64
	AgentID, AssignmentID, Role, Purpose, RootID, ProposalID, TaskID, State string
	Epoch                                                                   uint64
	Deadline                                                                time.Time
	Invalidated                                                             bool
}

// RepairLimitState retains one admitted repair kind, never a synthetic task.
type RepairLimitState struct{ ID, Kind string }
type RepairRootLimitState struct {
	RootID   string
	Deadline time.Time
	Repairs  []RepairLimitState
}

// WorkExecutionLimitState is copied recovery data. Accepted is a lifetime count;
// InFlight includes both uncertain submitting claims and accepted unsettled tasks.
type WorkExecutionLimitState struct {
	CollaborationID, WorkID      string
	Effective                    EffectiveCollaborationLimits
	AdmittedAt, Deadline         time.Time
	Accepted, Reserved, InFlight uint64
	Retired                      bool
	Attempts                     []NativeAttemptState
	Roots                        []RepairRootLimitState
	Exhaustion                   *CollaborationLimitError
}
type CollaborationLimitSnapshot struct {
	Effective EffectiveCollaborationLimits
	// Capacities and Timeouts expose the normalized original owners' bounds.
	// Keys are SDK-defined; absent optional owners have no entries.
	Capacities                   map[string]int
	Timeouts                     map[string]time.Duration
	Accepted, Reserved, InFlight uint64
	ClaimRecords                 int
	Work                         []WorkExecutionLimitState
	Exhaustion                   *CollaborationLimitError
}

// All state below is owned by Collaboration.mu. There is deliberately no mutex,
// scheduler, timer, monetary reservation or ledger in this module. Integration
// supplies time from the existing shared clock and finite original owner bounds.
type collaborationLimitAliases struct {
	WorkTimeout, CoordinationTimeout time.Duration
	MaxRepairsPerRoot                int
}

func normalizeCollaborationLimits(input *CollaborationLimits, aliases collaborationLimitAliases) (*EffectiveCollaborationLimits, error) {
	if input == nil {
		return nil, nil
	}
	if aliases.WorkTimeout <= 0 || aliases.CoordinationTimeout <= 0 || aliases.MaxRepairsPerRoot < 0 {
		return nil, errors.New("finite original collaboration limit bounds are required")
	}
	o := EffectiveCollaborationLimits{MaxNativeAttempts: input.MaxNativeAttempts, MaxTotalNativeAttempts: input.MaxTotalNativeAttempts, MaxClaimRecords: input.MaxClaimRecords, MaxRepairsPerRoot: input.MaxRepairsPerRoot, WorkTimeout: input.WorkTimeout, CoordinationTimeout: input.CoordinationTimeout}
	fields := []*int{&o.MaxNativeAttempts, &o.MaxTotalNativeAttempts, &o.MaxClaimRecords, &o.MaxRepairsPerRoot}
	defaults := []int{64, 4096, 8192, 8}
	for i, p := range fields {
		if *p < 0 {
			return nil, errors.New("collaboration limits cannot be negative")
		}
		if *p == 0 {
			*p = defaults[i]
		}
	}
	durations := []*time.Duration{&o.WorkTimeout, &o.CoordinationTimeout}
	bounds := []time.Duration{aliases.WorkTimeout, aliases.CoordinationTimeout}
	for i, p := range durations {
		if *p < 0 {
			return nil, errors.New("collaboration durations cannot be negative")
		}
		if *p == 0 || *p > bounds[i] {
			*p = bounds[i]
		}
	}
	// Overlapping owners use the effective minimum, without replacing that owner.
	if aliases.MaxRepairsPerRoot > 0 && o.MaxRepairsPerRoot > aliases.MaxRepairsPerRoot {
		o.MaxRepairsPerRoot = aliases.MaxRepairsPerRoot
	}
	if o.MaxNativeAttempts > o.MaxTotalNativeAttempts {
		o.MaxNativeAttempts = o.MaxTotalNativeAttempts
	}
	if o.CoordinationTimeout > o.WorkTimeout {
		o.CoordinationTimeout = o.WorkTimeout
	}
	return &o, nil
}
func narrowCollaborationLimits(base EffectiveCollaborationLimits, input WorkLimitOverrides) (EffectiveCollaborationLimits, error) {
	o := base
	if input.MaxNativeAttempts < 0 || input.MaxRepairsPerRoot < 0 || input.Timeout < 0 {
		return o, errors.New("work limits cannot be negative")
	}
	if input.MaxNativeAttempts > base.MaxNativeAttempts || input.MaxRepairsPerRoot > base.MaxRepairsPerRoot || input.Timeout > base.WorkTimeout {
		return o, errors.New("work limits cannot widen collaboration limits")
	}
	if input.MaxNativeAttempts != 0 {
		o.MaxNativeAttempts = input.MaxNativeAttempts
	}
	if input.MaxRepairsPerRoot != 0 {
		o.MaxRepairsPerRoot = input.MaxRepairsPerRoot
	}
	if input.Timeout != 0 {
		o.WorkTimeout = input.Timeout
	}
	if o.CoordinationTimeout > o.WorkTimeout {
		o.CoordinationTimeout = o.WorkTimeout
	}
	return o, nil
}

type collaborationLimitTarget struct {
	lease                                                        *collaborationLease // keeps the original Agent alive through settlement
	participant, assignmentID, role, purpose, rootID, proposalID string
	deadline                                                     time.Time
	epoch                                                        uint64
}
type collaborationAttemptClaim struct {
	guard *nativeIntentGuard

	index  int
	owner  *collaborationLimitState
	work   *collaborationWorkLimitState
	target collaborationLimitTarget
	row    NativeAttemptState
}
type collaborationWorkLimitState struct {
	row     WorkExecutionLimitState
	lastNow time.Time
	claims  []*collaborationAttemptClaim
	roots   map[string]*RepairRootLimitState
}
type collaborationLimitState struct {
	checkpoint                   *checkpointCountOwner
	id                           string
	effective                    EffectiveCollaborationLimits
	maxWork, maxRoots            int // inherited finite history bounds, not competing admission counts
	nextClaim                    uint64
	accepted, reserved, inFlight uint64
	works                        map[string]*collaborationWorkLimitState
	order                        []*collaborationWorkLimitState
	tasks                        map[string]*collaborationAttemptClaim
	records, rootRecords         int
	exhaustion                   *CollaborationLimitError
}

func newCollaborationLimitState(id string, effective EffectiveCollaborationLimits, maxWork, maxRoots int) (*collaborationLimitState, error) {
	if !peerName(id) || maxWork <= 0 || maxRoots <= 0 || effective.MaxNativeAttempts <= 0 || effective.MaxNativeAttempts > effective.MaxTotalNativeAttempts || effective.MaxTotalNativeAttempts <= 0 || effective.MaxClaimRecords <= 0 || effective.MaxRepairsPerRoot <= 0 || effective.WorkTimeout <= 0 || effective.CoordinationTimeout <= 0 || effective.CoordinationTimeout > effective.WorkTimeout {
		return nil, errors.New("invalid effective collaboration limits")
	}
	return &collaborationLimitState{id: id, effective: effective, maxWork: maxWork, maxRoots: maxRoots, works: make(map[string]*collaborationWorkLimitState), tasks: make(map[string]*collaborationAttemptClaim)}, nil
}
func limitDeadline(now time.Time, d time.Duration) (time.Time, error) {
	if now.IsZero() || d <= 0 {
		return time.Time{}, errors.New("positive duration and nonzero clock required")
	}
	deadline := now.Add(d)
	if !deadline.After(now) || deadline.Sub(now) != d || deadline.Year() > 9999 {
		return time.Time{}, errors.New("collaboration deadline overflow")
	}
	return deadline, nil
}
func (s *collaborationLimitState) admitWorkLocked(id string, now, parentDeadline time.Time, overrides WorkLimitOverrides) error {
	// Legacy Work IDs have no peer-name length restriction. Reuse their valid
	// UTF-8/nonempty contract; the authoritative owner retains the original label.
	if !utf8.ValidString(id) || strings.TrimSpace(id) == "" || s.works[id] != nil {
		return ErrWorkStatusStale
	}
	if len(s.works) >= s.maxWork {
		return ErrWorkLimit
	}
	effective, err := narrowCollaborationLimits(s.effective, overrides)
	if err != nil {
		return err
	}
	deadline, err := limitDeadline(now, effective.WorkTimeout)
	if err != nil {
		return err
	}
	if !parentDeadline.IsZero() && parentDeadline.Before(deadline) {
		deadline = parentDeadline
	}
	if !deadline.After(now) {
		return &CollaborationLimitError{Kind: CollaborationWorkLifetime, Scope: CollaborationLimitWork, CollaborationID: s.id, WorkID: id, Deadline: deadline}
	}
	w := &collaborationWorkLimitState{row: WorkExecutionLimitState{CollaborationID: s.id, WorkID: id, Effective: effective, AdmittedAt: now, Deadline: deadline}, lastNow: now, roots: make(map[string]*RepairRootLimitState)}
	s.works[id] = w
	s.order = append(s.order, w)
	return nil
}
func (s *collaborationLimitState) exhaustionCoreLocked(w *collaborationWorkLimitState, kind CollaborationLimitKind, scope CollaborationLimitScope, limit, used, reserved uint64, target collaborationLimitTarget) error {
	e := &CollaborationLimitError{Kind: kind, Scope: scope, CollaborationID: s.id, WorkID: w.row.WorkID, RootID: target.rootID, Participant: target.participant, Limit: limit, Used: used, Reserved: reserved}
	if target.lease != nil {
		e.AgentID = target.lease.agent.c.id
	}
	if kind == CollaborationWorkLifetime {
		e.Deadline = w.row.Deadline
	}
	if w.row.Exhaustion == nil {
		c := *e
		w.row.Exhaustion = &c
	}
	if scope == CollaborationLimitHandle && s.exhaustion == nil {
		c := *e
		s.exhaustion = &c
	}
	return e
}
func (s *collaborationLimitState) liveLocked(w *collaborationWorkLimitState, now time.Time, target collaborationLimitTarget) error {
	if w == nil || w.row.Retired || now.IsZero() || now.Before(w.lastNow) {
		return ErrWorkStatusStale
	}
	w.lastNow = now
	if !now.Before(w.row.Deadline) {
		return s.exhaustionCoreLocked(w, CollaborationWorkLifetime, CollaborationLimitWork, 0, 0, 0, target)
	}
	return nil
}
func (s *collaborationLimitState) reserveNativeCoreLocked(workID string, target collaborationLimitTarget, now time.Time) (*collaborationAttemptClaim, error) {
	w := s.works[workID]
	if target.lease == nil || target.lease.agent == nil || target.lease.agent.c == nil || !peerName(target.lease.agent.c.id) || !peerName(target.participant) || (target.role != "participant" && target.role != "supervisor") || !validLimitPurpose(target.purpose) {
		return nil, ErrWorkStatusStale
	}
	if (target.assignmentID == "") != (target.epoch == 0) || (target.assignmentID != "" && !peerName(target.assignmentID)) || (target.rootID != "" && !peerName(target.rootID)) || (target.proposalID != "" && !peerName(target.proposalID)) {
		return nil, ErrWorkStatusStale
	}
	if err := s.liveLocked(w, now, target); err != nil {
		return nil, err
	}
	if w.row.Accepted >= uint64(w.row.Effective.MaxNativeAttempts) || w.row.Reserved >= uint64(w.row.Effective.MaxNativeAttempts)-w.row.Accepted {
		return nil, s.exhaustionCoreLocked(w, CollaborationNativeAttempts, CollaborationLimitWork, uint64(w.row.Effective.MaxNativeAttempts), w.row.Accepted, w.row.Reserved, target)
	}
	if s.accepted >= uint64(s.effective.MaxTotalNativeAttempts) || s.reserved >= uint64(s.effective.MaxTotalNativeAttempts)-s.accepted {
		return nil, s.exhaustionCoreLocked(w, CollaborationNativeAttempts, CollaborationLimitHandle, uint64(s.effective.MaxTotalNativeAttempts), s.accepted, s.reserved, target)
	}
	if s.records >= s.effective.MaxClaimRecords || s.nextClaim == math.MaxUint64 {
		return nil, s.exhaustionCoreLocked(w, CollaborationClaimRecords, CollaborationLimitHandle, uint64(s.effective.MaxClaimRecords), uint64(s.records), 0, target)
	}
	s.nextClaim++
	c := &collaborationAttemptClaim{index: len(w.claims), owner: s, work: w, target: target, row: NativeAttemptState{Correlation: Correlation{CollaborationID: s.id, WorkID: workID, Participant: target.participant}, ClaimID: s.nextClaim, AgentID: target.lease.agent.c.id, AssignmentID: target.assignmentID, Epoch: target.epoch, Role: target.role, Purpose: target.purpose, RootID: target.rootID, ProposalID: target.proposalID, State: "reserved", Deadline: w.row.Deadline}}
	if !target.deadline.IsZero() && target.deadline.Before(c.row.Deadline) {
		c.row.Deadline = target.deadline
	}
	w.claims = append(w.claims, c)
	w.row.Reserved++
	w.row.InFlight++
	s.reserved++
	s.inFlight++
	s.records++
	return c, nil
}
func validLimitPurpose(p string) bool {
	switch p {
	case "work", "assignment", "peer", "repair", "supervisor", "schema_repair", "liveness":
		return true
	}
	return false
}
func (s *collaborationLimitState) owns(c *collaborationAttemptClaim) bool {
	return c != nil && c.owner == s && c.work != nil && s.works[c.work.row.WorkID] == c.work && c.index >= 0 && c.index < len(c.work.claims) && c.work.claims[c.index] == c
}

// authorizeNativeLocked checks the original target immediately before preparing
// the shared controller guard. It does not prove acceptance. Outside-lock races
// must use that one guard; queuedLocked alone supplies actual TaskID evidence.
func (s *collaborationLimitState) authorizeNativeCoreLocked(c *collaborationAttemptClaim, current collaborationLimitTarget, now time.Time) error {
	if !s.owns(c) || c.target != current || c.row.Invalidated || c.row.State != "reserved" {
		return ErrWorkStatusStale
	}
	return s.liveLocked(c.work, now, current)
}

// Invalidation never refunds a submission whose acceptance is still uncertain.
func (s *collaborationLimitState) invalidateLeaseCoreLocked(lease *collaborationLease) {
	for _, w := range s.order {
		for _, c := range w.claims {
			if c.target.lease == lease {
				c.row.Invalidated = true
				if c.guard != nil {
					c.guard.invalidate()
				}
			}
		}
	}
}

// queuedLocked must run on the real task.queued hook before external callbacks.
// Retirement during outside-lock submission cannot discard actual acceptance.
func (s *collaborationLimitState) queuedCoreLocked(c *collaborationAttemptClaim, taskID string) error {
	if !s.owns(c) || !peerName(taskID) {
		return ErrWorkStatusStale
	}
	if c.row.State == "accepted" || c.row.State == "settled" {
		if c.row.TaskID == taskID {
			return nil
		}
		return ErrWorkStatusStale
	}
	if c.row.State != "reserved" || (s.tasks[taskID] != nil && s.tasks[taskID] != c) {
		return ErrWorkStatusStale
	}
	c.row.TaskID = taskID
	c.row.State = "accepted"
	s.tasks[taskID] = c
	c.work.row.Reserved--
	s.reserved--
	c.work.row.Accepted++
	s.accepted++
	return nil
}

// rejectedLocked requires proof that submission failed before task acceptance.
// Cancellation, timeout and a permit win alone are never that proof.
func (s *collaborationLimitState) rejectedCoreLocked(c *collaborationAttemptClaim) error {
	if !s.owns(c) {
		return ErrWorkStatusStale
	}
	if c.row.State == "rejected" {
		return nil
	}
	if c.row.State != "reserved" {
		return ErrWorkStatusStale
	}
	c.row.State = "rejected"
	c.work.row.Reserved--
	s.reserved--
	c.work.row.InFlight--
	s.inFlight--
	return nil
}

// settledLocked runs only after the actual TaskHandle.Wait/accounting completes.
func (s *collaborationLimitState) settledCoreLocked(c *collaborationAttemptClaim, taskID string) error {
	if !s.owns(c) || c.row.TaskID != taskID || taskID == "" {
		return ErrWorkStatusStale
	}
	if c.row.State == "settled" {
		return nil
	}
	if c.row.State != "accepted" {
		return ErrWorkStatusStale
	}
	c.row.State = "settled"
	c.work.row.InFlight--
	s.inFlight--
	return nil
}
func (s *collaborationLimitState) retireWorkCoreLocked(workID string) {
	if w := s.works[workID]; w != nil {
		w.row.Retired = true
		for _, c := range w.claims {
			c.row.Invalidated = true
			if c.guard != nil {
				c.guard.invalidate()
			}
		}
	}
}

// recordRepairLocked belongs in the original C3/C4 repair admission transaction.
// Original-root identity/deadline and stable repair ID prevent retries or changing
// repair kinds from replenishing the shared budget. No native task is implied.
func (s *collaborationLimitState) recordRepairCoreLocked(workID, rootID, repairID, kind string, rootDeadline, now time.Time) error {
	w := s.works[workID]
	if !peerName(rootID) || !peerName(repairID) || (kind != "participant" && kind != "schema") {
		return ErrCoordinatorRepair
	}
	if w == nil {
		return ErrWorkStatusStale
	}
	root := w.roots[rootID]
	if root != nil {
		for _, r := range root.Repairs {
			if r.ID == repairID {
				if r.Kind == kind && root.Deadline.Equal(rootDeadline) {
					return nil
				}
				return ErrCoordinatorRepair
			}
		}
	}
	if err := s.liveLocked(w, now, collaborationLimitTarget{rootID: rootID}); err != nil {
		return err
	}
	if rootDeadline.IsZero() || rootDeadline.After(w.row.Deadline) || !now.Before(rootDeadline) {
		return ErrCoordinatorRepair
	}
	if root != nil && !root.Deadline.Equal(rootDeadline) {
		return ErrCoordinatorRepair
	}
	if root == nil {
		if s.rootRecords >= s.maxRoots {
			return ErrWorkLimit
		}
		root = &RepairRootLimitState{RootID: rootID, Deadline: rootDeadline}
	}
	if len(root.Repairs) >= w.row.Effective.MaxRepairsPerRoot {
		return s.exhaustionCoreLocked(w, CollaborationRepairAttempts, CollaborationLimitRoot, uint64(w.row.Effective.MaxRepairsPerRoot), uint64(len(root.Repairs)), 0, collaborationLimitTarget{rootID: rootID})
	}
	if w.roots[rootID] == nil {
		s.rootRecords++
	}
	root.Repairs = append(root.Repairs, RepairLimitState{ID: repairID, Kind: kind})
	w.roots[rootID] = root
	return nil
}

// waitDeadlineLocked clamps a wait to both immutable work/root lifetime and the
// normalized coordination bound; callers use the existing shared timer owner.
func (s *collaborationLimitState) waitDeadlineCoreLocked(workID string, rootDeadline, now time.Time) (time.Time, error) {
	w := s.works[workID]
	if err := s.liveLocked(w, now, collaborationLimitTarget{}); err != nil {
		return time.Time{}, err
	}
	deadline := w.row.Deadline
	if !rootDeadline.IsZero() && deadline.After(rootDeadline) {
		deadline = rootDeadline
	}
	if !deadline.After(now) {
		return time.Time{}, ErrCoordinatorClosed
	}
	duration := w.row.Effective.CoordinationTimeout
	if remaining := deadline.Sub(now); duration > 0 && remaining < duration {
		duration = remaining
	}
	return limitDeadline(now, duration)
}
func copyCollaborationLimitError(e *CollaborationLimitError) *CollaborationLimitError {
	if e == nil {
		return nil
	}
	c := *e
	return &c
}
func (s *collaborationLimitState) snapshotLocked() CollaborationLimitSnapshot {
	out := CollaborationLimitSnapshot{Effective: s.effective, Accepted: s.accepted, Reserved: s.reserved, InFlight: s.inFlight, ClaimRecords: s.records, Exhaustion: copyCollaborationLimitError(s.exhaustion)}
	for _, w := range s.order {
		row := w.row
		row.Exhaustion = copyCollaborationLimitError(row.Exhaustion)
		for _, c := range w.claims {
			row.Attempts = append(row.Attempts, c.row)
		}
		for _, root := range w.roots {
			r := *root
			r.Repairs = append([]RepairLimitState(nil), root.Repairs...)
			row.Roots = append(row.Roots, r)
		}
		sort.Slice(row.Roots, func(i, j int) bool { return row.Roots[i].RootID < row.Roots[j].RootID })
		out.Work = append(out.Work, row)
	}
	return out
}
