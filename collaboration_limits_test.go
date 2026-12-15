package agents

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"
)

// These are state-only tests. The caller-held mutex stands for Collaboration.mu;
// no fixture pretends to accept a task, execute a backend, or settle real money.
var limitTestNow = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func limitTestAliases() collaborationLimitAliases {
	return collaborationLimitAliases{WorkTimeout: time.Minute, CoordinationTimeout: 10 * time.Second, MaxRepairsPerRoot: 3}
}
func limitTestState(t *testing.T, options CollaborationLimits) (*collaborationLimitState, collaborationLimitTarget) {
	t.Helper()
	effective, err := normalizeCollaborationLimits(&options, limitTestAliases())
	if err != nil {
		t.Fatal(err)
	}
	s, err := newCollaborationLimitState("collab", *effective, 8, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.admitWorkLocked("work", limitTestNow, time.Time{}, WorkLimitOverrides{}); err != nil {
		t.Fatal(err)
	}
	lease := &collaborationLease{agent: &Agent{c: &controller{id: "agent-original"}}}
	return s, collaborationLimitTarget{lease: lease, participant: "author", assignmentID: "assignment", epoch: 1, role: "participant", purpose: "assignment"}
}
func limitTestReserve(t *testing.T, s *collaborationLimitState, target collaborationLimitTarget) *collaborationAttemptClaim {
	t.Helper()
	c, err := s.reserveNativeLocked("work", target, limitTestNow)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func assertLimitCounts(t *testing.T, s *collaborationLimitState, accepted, reserved, inFlight uint64) {
	t.Helper()
	row := s.snapshotLocked()
	if row.Accepted != accepted || row.Reserved != reserved || row.InFlight != inFlight {
		t.Fatalf("counts: got %+v, want %d/%d/%d", row, accepted, reserved, inFlight)
	}
	var a, r, f uint64
	for _, w := range row.Work {
		a += w.Accepted
		r += w.Reserved
		f += w.InFlight
	}
	if a != accepted || r != reserved || f != inFlight {
		t.Fatal("work/global count mismatch")
	}
}
func TestCollaborationLimitStateNormalization(t *testing.T) {
	t.Parallel()

	if o, err := normalizeCollaborationLimits(nil, collaborationLimitAliases{}); err != nil || o != nil {
		t.Fatalf("nil changed behavior: %v %v", o, err)
	}
	zero := CollaborationLimits{}
	o, err := normalizeCollaborationLimits(&zero, limitTestAliases())
	if err != nil {
		t.Fatal(err)
	}
	if o.MaxNativeAttempts != 64 || o.MaxTotalNativeAttempts != 4096 || o.MaxClaimRecords != 8192 || o.MaxRepairsPerRoot != 3 || o.WorkTimeout != time.Minute || o.CoordinationTimeout != 10*time.Second {
		t.Fatalf("defaults/minima: %+v", o)
	}
	o.MaxNativeAttempts = 1
	if zero != (CollaborationLimits{}) {
		t.Fatal("normalization mutated input")
	}
	counts := []struct {
		name string
		set  func(*CollaborationLimits, int)
	}{
		{"work_attempts", func(o *CollaborationLimits, n int) { o.MaxNativeAttempts = n }},
		{"total_attempts", func(o *CollaborationLimits, n int) { o.MaxTotalNativeAttempts = n }},
		{"claims", func(o *CollaborationLimits, n int) { o.MaxClaimRecords = n }},
		{"repairs", func(o *CollaborationLimits, n int) { o.MaxRepairsPerRoot = n }},
	}
	for _, field := range counts {
		t.Run(field.name, func(t *testing.T) {
			t.Parallel()

			for _, n := range []int{-1, 0, 1, math.MaxInt} {
				input := CollaborationLimits{}
				field.set(&input, n)
				_, err := normalizeCollaborationLimits(&input, limitTestAliases())
				if (err != nil) != (n < 0) {
					t.Fatalf("%d: %v", n, err)
				}
			}
		})
	}
	for _, duration := range []time.Duration{-1, 0, time.Nanosecond, time.Minute, time.Duration(math.MaxInt64)} {
		for _, coord := range []bool{false, true} {
			input := CollaborationLimits{}
			if coord {
				input.CoordinationTimeout = duration
			} else {
				input.WorkTimeout = duration
			}
			out, err := normalizeCollaborationLimits(&input, limitTestAliases())
			if (err != nil) != (duration < 0) {
				t.Fatalf("duration %v: %v", duration, err)
			}
			if err == nil && (out.WorkTimeout > time.Minute || out.CoordinationTimeout > 10*time.Second || out.CoordinationTimeout > out.WorkTimeout) {
				t.Fatal("duration aliases widened")
			}
		}
	}
	input := CollaborationLimits{MaxNativeAttempts: 8, MaxTotalNativeAttempts: 2, MaxRepairsPerRoot: 9, WorkTimeout: time.Second}
	got, err := normalizeCollaborationLimits(&input, limitTestAliases())
	if err != nil || got.MaxNativeAttempts != 2 || got.MaxRepairsPerRoot != 3 || got.CoordinationTimeout != time.Second {
		t.Fatalf("effective minima: %+v %v", got, err)
	}
	for _, aliases := range []collaborationLimitAliases{{}, {WorkTimeout: time.Second, CoordinationTimeout: -1}, {WorkTimeout: time.Second, CoordinationTimeout: time.Second, MaxRepairsPerRoot: -1}} {
		if _, err := normalizeCollaborationLimits(&zero, aliases); err == nil {
			t.Fatal("invalid original owner bounds accepted")
		}
	}
}
func TestCollaborationLimitStateNarrowingAndAdmission(t *testing.T) {
	t.Parallel()

	s, _ := limitTestState(t, CollaborationLimits{MaxNativeAttempts: 4})
	base := s.effective
	for _, input := range []WorkLimitOverrides{{}, {MaxNativeAttempts: 1, MaxRepairsPerRoot: 1, Timeout: time.Second}, {MaxNativeAttempts: 4, MaxRepairsPerRoot: 3, Timeout: time.Minute}} {
		got, err := narrowCollaborationLimits(base, input)
		if err != nil || got.MaxNativeAttempts > base.MaxNativeAttempts || got.CoordinationTimeout > got.WorkTimeout {
			t.Fatalf("narrow: %+v %v", got, err)
		}
	}
	for _, input := range []WorkLimitOverrides{{MaxNativeAttempts: -1}, {MaxNativeAttempts: 5}, {MaxRepairsPerRoot: -1}, {MaxRepairsPerRoot: 4}, {Timeout: -1}, {Timeout: time.Minute + 1}} {
		if _, err := narrowCollaborationLimits(base, input); err == nil {
			t.Fatalf("invalid widening: %+v", input)
		}
	}
	parent := limitTestNow.Add(2 * time.Second)
	if err := s.admitWorkLocked("short", limitTestNow, parent, WorkLimitOverrides{Timeout: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if !s.works["short"].row.Deadline.Equal(parent) {
		t.Fatal("original deadline not narrowed")
	}
	before := len(s.order)
	for _, id := range []string{"", "work"} {
		if err := s.admitWorkLocked(id, limitTestNow, time.Time{}, WorkLimitOverrides{}); err == nil {
			t.Fatal("invalid/duplicate work")
		}
	}
	if err := s.admitWorkLocked("expired", limitTestNow, limitTestNow, WorkLimitOverrides{}); !errors.Is(err, ErrCollaborationLimit) {
		t.Fatalf("expired admission: %v", err)
	}
	if len(s.order) != before {
		t.Fatal("failed admission leaked state")
	}
	if err := s.admitWorkLocked(strings.Repeat("legacy-", 100), limitTestNow, time.Time{}, WorkLimitOverrides{}); err != nil {
		t.Fatalf("legacy long work ID compatibility: %v", err)
	}
	s.maxWork = len(s.works)
	if err := s.admitWorkLocked("full", limitTestNow, time.Time{}, WorkLimitOverrides{}); !errors.Is(err, ErrWorkLimit) {
		t.Fatal(err)
	}
	bad := base
	bad.MaxNativeAttempts = bad.MaxTotalNativeAttempts + 1
	if _, err := newCollaborationLimitState("collab", bad, 1, 1); err == nil {
		t.Fatal("inconsistent effective bounds")
	}
	for _, now := range []time.Time{{}, time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)} {
		if _, err := limitDeadline(now, time.Minute); err == nil {
			t.Fatal("invalid clock/overflow")
		}
	}
}
func TestCollaborationLimitStateAttemptLifecycle(t *testing.T) {
	t.Parallel()

	s, target := limitTestState(t, CollaborationLimits{MaxNativeAttempts: 1})
	c := limitTestReserve(t, s, target)
	assertLimitCounts(t, s, 0, 1, 1)
	if err := s.authorizeNativeLocked(c, target, limitTestNow); err != nil {
		t.Fatal(err)
	}
	if err := s.settledLocked(c, "task"); err == nil {
		t.Fatal("settlement fabricated acceptance")
	}
	if _, err := s.reserveNativeLocked("work", target, limitTestNow); !errors.Is(err, ErrCollaborationLimit) || !errors.Is(err, ErrWorkLimit) {
		t.Fatalf("reserved bound: %v", err)
	}
	if err := s.rejectedLocked(c); err != nil {
		t.Fatal(err)
	}
	if err := s.rejectedLocked(c); err != nil {
		t.Fatal(err)
	}
	assertLimitCounts(t, s, 0, 0, 0)
	if err := s.queuedLocked(c, "fictional"); err == nil {
		t.Fatal("rejected claim gained a task")
	}
	c = limitTestReserve(t, s, target)
	if err := s.queuedLocked(c, "task-real"); err != nil {
		t.Fatal(err)
	}
	if err := s.queuedLocked(c, "task-real"); err != nil {
		t.Fatal(err)
	}
	assertLimitCounts(t, s, 1, 0, 1)
	if err := s.rejectedLocked(c); err == nil {
		t.Fatal("accepted attempt refunded")
	}
	if err := s.queuedLocked(c, "other-task"); err == nil {
		t.Fatal("accepted claim rebound")
	}
	if err := s.settledLocked(c, "wrong-task"); err == nil {
		t.Fatal("wrong task settled")
	}
	if err := s.settledLocked(c, "task-real"); err != nil {
		t.Fatal(err)
	}
	if err := s.settledLocked(c, "task-real"); err != nil {
		t.Fatal(err)
	}
	if err := s.queuedLocked(c, "task-real"); err != nil {
		t.Fatal(err)
	}
	assertLimitCounts(t, s, 1, 0, 0)
	if _, err := s.reserveNativeLocked("work", target, limitTestNow); !errors.Is(err, ErrCollaborationLimit) {
		t.Fatalf("settlement replenished lifetime attempts: %v", err)
	}
}
func TestCollaborationLimitStateInvalidationRetainsUncertainty(t *testing.T) {
	t.Parallel()

	for _, retire := range []bool{false, true} {
		t.Run(fmt.Sprint(retire), func(t *testing.T) {
			t.Parallel()

			s, target := limitTestState(t, CollaborationLimits{MaxNativeAttempts: 2})
			c := limitTestReserve(t, s, target)
			changed := target
			changed.epoch++
			if err := s.authorizeNativeLocked(c, changed, limitTestNow); err == nil {
				t.Fatal("changed epoch authorized")
			}
			changed = target
			changed.lease = &collaborationLease{agent: &Agent{c: &controller{id: "replacement"}}}
			if err := s.authorizeNativeLocked(c, changed, limitTestNow); err == nil {
				t.Fatal("replacement authorized")
			}
			if retire {
				s.retireWorkLocked("work")
			} else {
				s.invalidateLeaseLocked(target.lease)
			}
			if err := s.authorizeNativeLocked(c, target, limitTestNow); err == nil {
				t.Fatal("retired authorization")
			}
			assertLimitCounts(t, s, 0, 1, 1)
			// A late actual acceptance remains an obligation attributed to the old owner.
			if err := s.queuedLocked(c, "late-real-task"); err != nil {
				t.Fatal(err)
			}
			assertLimitCounts(t, s, 1, 0, 1)
			if c.row.AgentID != "agent-original" || !c.row.Invalidated {
				t.Fatal("original identity lost")
			}
			if err := s.settledLocked(c, "late-real-task"); err != nil {
				t.Fatal(err)
			}
			assertLimitCounts(t, s, 1, 0, 0)
		})
	}
	s, target := limitTestState(t, CollaborationLimits{})
	c := limitTestReserve(t, s, target)
	s.retireWorkLocked("work")
	if err := s.rejectedLocked(c); err != nil {
		t.Fatal(err)
	}
	assertLimitCounts(t, s, 0, 0, 0)
}
func TestCollaborationLimitStateGlobalBoundaryAndConcurrency(t *testing.T) {
	t.Parallel()

	s, target := limitTestState(t, CollaborationLimits{MaxNativeAttempts: 7, MaxTotalNativeAttempts: 7})
	if err := s.admitWorkLocked("other", limitTestNow, time.Time{}, WorkLimitOverrides{}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	accepted := make(chan *collaborationAttemptClaim, 64)
	errs := make(chan error, 64)
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			mu.Lock()
			defer mu.Unlock()
			id := "work"
			if i%2 == 1 {
				id = "other"
			}
			p := target
			if i%3 == 0 {
				p.role = "supervisor"
				p.purpose = "supervisor"
			}
			c, err := s.reserveNativeLocked(id, p, limitTestNow)
			if err != nil {
				errs <- err
				return
			}
			accepted <- c
		}(i)
	}
	wg.Wait()
	close(accepted)
	close(errs)
	if len(accepted) != 7 {
		t.Fatalf("reserved %d attempts", len(accepted))
	}
	for err := range errs {
		if !errors.Is(err, ErrCollaborationLimit) {
			t.Fatal(err)
		}
	}
	assertLimitCounts(t, s, 0, 7, 7)
	i := 0
	for c := range accepted {
		i++
		if err := s.queuedLocked(c, fmt.Sprintf("task-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	assertLimitCounts(t, s, 7, 0, 7)
	snapshot := s.snapshotLocked()
	if snapshot.Exhaustion == nil || snapshot.Exhaustion.Scope != CollaborationLimitHandle || snapshot.Exhaustion.Reserved != 7 {
		t.Fatalf("missing global recovery: %+v", snapshot)
	}
}
func TestCollaborationLimitStateHistoryAndIdentity(t *testing.T) {
	t.Parallel()

	s, target := limitTestState(t, CollaborationLimits{MaxClaimRecords: 2})
	for i := 0; i < 2; i++ {
		c := limitTestReserve(t, s, target)
		if err := s.rejectedLocked(c); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.reserveNativeLocked("work", target, limitTestNow); !errors.Is(err, ErrCollaborationLimit) {
		t.Fatal(err)
	}
	snap := s.snapshotLocked()
	if snap.ClaimRecords != 2 || snap.Exhaustion.Kind != CollaborationClaimRecords {
		t.Fatal("unbounded rejected history")
	}
	s, target = limitTestState(t, CollaborationLimits{})
	s.nextClaim = math.MaxUint64
	if _, err := s.reserveNativeLocked("work", target, limitTestNow); !errors.Is(err, ErrCollaborationLimit) || s.nextClaim != math.MaxUint64 {
		t.Fatal("claim ID overflow")
	}
	s, target = limitTestState(t, CollaborationLimits{})
	c := limitTestReserve(t, s, target)
	other := limitTestReserve(t, s, target)
	if err := s.queuedLocked(c, "unique-task"); err != nil {
		t.Fatal(err)
	}
	if err := s.queuedLocked(other, "unique-task"); err == nil {
		t.Fatal("two claims bound one task")
	}
	fake := *c
	if err := s.rejectedLocked(&fake); err == nil {
		t.Fatal("copied private claim authorized")
	}
	invalid := []collaborationLimitTarget{{}, target, target, target, target, target}
	invalid[1].purpose = "child_observation"
	invalid[2].participant = ""
	invalid[3].epoch = 0
	invalid[4].role = "unknown"
	invalid[5].rootID = string(make([]byte, 1024))
	for _, p := range invalid {
		if _, err := s.reserveNativeLocked("work", p, limitTestNow); err == nil {
			t.Fatal("invalid target authorized")
		}
	}
	for _, purpose := range []string{"work", "assignment", "peer", "repair", "supervisor", "schema_repair", "liveness"} {
		if !validLimitPurpose(purpose) {
			t.Fatalf("missing native source %q", purpose)
		}
	}
}
func TestCollaborationLimitStateOriginalDeadlinesAndRepairs(t *testing.T) {
	t.Parallel()

	s, target := limitTestState(t, CollaborationLimits{MaxRepairsPerRoot: 2})
	original := s.works["work"].row.Deadline
	root := limitTestNow.Add(20 * time.Second)
	for _, offset := range []time.Duration{0, 15 * time.Second, 59 * time.Second} {
		now := limitTestNow.Add(offset)
		d, err := s.waitDeadlineLocked("work", time.Time{}, now)
		if err != nil {
			t.Fatal(err)
		}
		want := now.Add(10 * time.Second)
		if want.After(original) {
			want = original
		}
		if !d.Equal(want) {
			t.Fatalf("wait deadline: %v != %v", d, want)
		}
	}
	// A clock regression is rejected; use another state for original-root repairs.
	if _, err := s.reserveNativeLocked("work", target, limitTestNow); err == nil {
		t.Fatal("clock regression accepted")
	}
	s, target = limitTestState(t, CollaborationLimits{MaxRepairsPerRoot: 2})
	if err := s.recordRepairLocked("work", "root", "repair1", "participant", root, limitTestNow); err != nil {
		t.Fatal(err)
	}
	if err := s.recordRepairLocked("work", "root", "repair1", "participant", root, limitTestNow); err != nil {
		t.Fatal(err)
	}
	if err := s.recordRepairLocked("work", "root", "repair1", "schema", root, limitTestNow); err == nil {
		t.Fatal("repair ID changed kind")
	}
	if err := s.recordRepairLocked("work", "root", "repair2", "schema", root.Add(time.Second), limitTestNow); err == nil {
		t.Fatal("root deadline extended")
	}
	if err := s.recordRepairLocked("work", "root", "repair2", "schema", root, limitTestNow); err != nil {
		t.Fatal(err)
	}
	if err := s.recordRepairLocked("work", "root", "repair3", "schema", root, limitTestNow); !errors.Is(err, ErrCollaborationLimit) {
		t.Fatal(err)
	}
	assertLimitCounts(t, s, 0, 0, 0)
	if d, err := s.waitDeadlineLocked("work", root, limitTestNow.Add(15*time.Second)); err != nil || !d.Equal(root) {
		t.Fatalf("root clamp: %v %v", d, err)
	}
	if _, err := s.waitDeadlineLocked("work", root, root); !errors.Is(err, ErrCoordinatorClosed) {
		t.Fatal(err)
	}
	if _, err := s.reserveNativeLocked("work", target, original); !errors.Is(err, ErrCollaborationLimit) {
		t.Fatalf("exact lifetime boundary: %v", err)
	}
	if !s.works["work"].row.Deadline.Equal(original) {
		t.Fatal("repair extended original work lifetime")
	}
	s, target = limitTestState(t, CollaborationLimits{})
	s.maxRoots = 1
	if err := s.recordRepairLocked("work", "root", "r", "schema", root, limitTestNow); err != nil {
		t.Fatal(err)
	}
	if err := s.admitWorkLocked("other", limitTestNow, time.Time{}, WorkLimitOverrides{}); err != nil {
		t.Fatal(err)
	}
	if err := s.recordRepairLocked("other", "root2", "r2", "schema", root, limitTestNow); !errors.Is(err, ErrWorkLimit) {
		t.Fatal("root history capacity escaped original shared bound")
	}
}
func TestCollaborationLimitStateCopiedRecovery(t *testing.T) {
	t.Parallel()

	s, target := limitTestState(t, CollaborationLimits{MaxNativeAttempts: 1, MaxTotalNativeAttempts: 1})
	c := limitTestReserve(t, s, target)
	if err := s.recordRepairLocked("work", "root", "r1", "schema", limitTestNow.Add(time.Second), limitTestNow); err != nil {
		t.Fatal(err)
	}
	if _, err := s.reserveNativeLocked("work", target, limitTestNow); !errors.Is(err, ErrCollaborationLimit) {
		t.Fatal(err)
	}
	snapshot := s.snapshotLocked()
	snapshot.Work[0].Attempts[0].AgentID = "mutated"
	snapshot.Work[0].Roots[0].Repairs[0].Kind = "mutated"
	snapshot.Work[0].Exhaustion.WorkID = "mutated"
	snapshot.Effective.MaxClaimRecords = 1
	next := s.snapshotLocked()
	if next.Work[0].Attempts[0].AgentID != "agent-original" || next.Work[0].Roots[0].Repairs[0].Kind != "schema" || next.Work[0].Exhaustion.WorkID != "work" || next.Effective.MaxClaimRecords == 1 {
		t.Fatal("mutable snapshot aliases authoritative state")
	}
	s.retireWorkLocked("work")
	if snapshot.Work[0].Retired || snapshot.Work[0].Attempts[0].Invalidated {
		t.Fatal("old snapshot changed")
	}
	if err := s.queuedLocked(c, "real-task"); err != nil {
		t.Fatal(err)
	}
	if next.Work[0].Attempts[0].TaskID != "" {
		t.Fatal("snapshot changed on acceptance")
	}
}

func TestCollaborationLimitStateElapsedBoundaries(t *testing.T) {
	t.Parallel()

	for _, delta := range []time.Duration{-1, 0, 1} {
		t.Run(fmt.Sprint(delta), func(t *testing.T) {
			t.Parallel()

			s, target := limitTestState(t, CollaborationLimits{})
			deadline := s.works["work"].row.Deadline
			c, err := s.reserveNativeLocked("work", target, deadline.Add(delta))
			if delta < 0 {
				if err != nil {
					t.Fatal(err)
				}
				if c.row.TaskID != "" {
					t.Fatal("reservation invented a task")
				}
				return
			}
			var detail *CollaborationLimitError
			if !errors.As(err, &detail) || detail.Kind != CollaborationWorkLifetime || !detail.Deadline.Equal(deadline) || detail.WorkID != "work" {
				t.Fatalf("boundary: %v", err)
			}
			assertLimitCounts(t, s, 0, 0, 0)
		})
	}
	s, target := limitTestState(t, CollaborationLimits{MaxTotalNativeAttempts: 1})
	limitTestReserve(t, s, target)
	if err := s.admitWorkLocked("second", limitTestNow, time.Time{}, WorkLimitOverrides{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.reserveNativeLocked("second", target, limitTestNow); !errors.Is(err, ErrCollaborationLimit) {
		t.Fatal(err)
	}
	snapshot := s.snapshotLocked()
	if snapshot.Exhaustion == nil {
		t.Fatal("global exhaustion missing")
	}
	snapshot.Exhaustion.WorkID = "mutated"
	if s.snapshotLocked().Exhaustion.WorkID != "second" {
		t.Fatal("shared global exhaustion pointer")
	}
}
