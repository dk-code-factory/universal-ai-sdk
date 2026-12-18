package agents

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestReplacementRejectsEveryInvalidCandidate(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"source", "wrong_alias", "foreign_handle", "leased", "busy", "closed", "lost", "missing_catalog", "changed_binding"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := replacementFixture(t, false)
			alias := "a"
			if mode == "wrong_alias" {
				alias = "b"
			}
			a := replacementCandidate(t, f, alias, false)
			switch mode {
			case "source":
				a = f.agents[0]
			case "foreign_handle":
				a.c.mu.Lock()
				a.c.collaborationTools.handle = nil
				a.c.mu.Unlock()
			case "leased":
				a = f.agents[1]
			case "busy":
				if _, err := a.Message(context.Background(), "busy"); err != nil {
					t.Fatal(err)
				}
				collabReceive(t, f.sessions)
			case "closed":
				if err := a.Close(); err != nil {
					t.Fatal(err)
				}
			case "lost":
				a.c.mu.Lock()
				a.c.interruptLost = true
				a.c.mu.Unlock()
			case "missing_catalog":
				a.c.mu.Lock()
				a.c.collaborationTools = nil
				a.c.mu.Unlock()
			case "changed_binding":
				a.c.mu.Lock()
				a.c.collaborationTools.participant = "unknown"
				a.c.mu.Unlock()
			}
			validations := 0
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return a, nil }, Validate: func(context.Context, ReplacementCandidate) error { validations++; return nil }}); err != nil {
				t.Fatal(err)
			}
			before := f.h.Snapshot().Participants
			req := replacementRequest(t, f.h, "invalid")
			rec, err := f.h.RequestReplacement(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			replacementApprove(t, f.h, rec)
			done := replacementAwait(t, f.h, "invalid", func(r ReplacementRecord) bool { return r.State == "rejected" })
			if done.Applied || validations != 0 || !reflect.DeepEqual(before, f.h.Snapshot().Participants) {
				t.Fatal(done, validations)
			}
		})
	}
}
func TestReplacementCompleteReadsetRejectsWholeTransfer(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"membership", "groups", "grants", "ownership_policy", "coordinator_policy", "new_work", "cancel", "terminal", "graph", "metadata", "visibility", "host_policy", "reassign", "claim"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := replacementFixture(t, false)
			a := replacementCandidate(t, f, "a", false)
			entered, release := make(chan struct{}), make(chan struct{})
			t.Cleanup(func() {
				select {
				case <-release:
				default:
					close(release)
				}
			})
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
				close(entered)
				<-release
				return a, nil
			}, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			_ = admitOwnershipWork(t, f, ownershipWork("original", "a"))
			source := collabReceive(t, f.sessions)
			if mode == "claim" {
				claimable := ownershipWork("claimable", "")
				claimable.Assignments[0].Claimable = true
				claimable.Assignments[0].Candidates = []string{"b"}
				admitOwnershipWork(t, f, claimable)
			}
			req := replacementRequest(t, f.h, "stale")
			rec, err := f.h.RequestReplacement(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			replacementApprove(t, f.h, rec)
			waitOwnershipSignal(t, entered)
			switch mode {
			case "visibility":
				err = f.h.SetParticipantPolicy(ParticipantOptions{MetadataVisibility: map[string]ParticipantVisibility{"secret": {Participants: true}}})
			case "host_policy":
				err = f.h.SetParticipantPolicy(ParticipantOptions{SelfUpdates: map[string]RestrictedSelfUpdatePolicy{"a": {Keys: []string{"state"}, MaxUses: 1, MaxLifetime: time.Second, MaxValueBytes: 32}}})
			case "reassign":
				w := findOwnershipWork(t, f.h, "original")
				_, err = f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "independent-reassign", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(w, "reassign", "b")}})
			case "claim":
				w := findOwnershipWork(t, f.h, "claimable")
				_, err = f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "independent-claim", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(w, "claim", "b")}})
			case "membership":
				err = f.h.Detach("b")
			case "groups":
				err = f.h.SetPeerGroup("reviewers", "b")
			case "grants":
				err = f.h.SetToolGrants("a", "work", "peer")
			case "ownership_policy":
				err = f.h.InvalidateWorkOwnershipPolicy()
			case "coordinator_policy":
				err = f.h.InvalidateCoordinatorPolicy()
			case "new_work":
				_ = admitOwnershipWork(t, f, ownershipWork("new", "a"))
			case "cancel":
				f.control <- CollaborationControl{CancelWorkID: "original"}
				livenessAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.AssignedWork[0].Status == WorkCancelled })
			case "terminal":
				f.h.mu.Lock()
				f.h.assignedTerminalLocked(f.h.byID["original"], WorkCompleted)
				f.h.mu.Unlock()
			case "graph":
				_, err = f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "graph", Revision: f.h.Snapshot().WorkOwnership.Revision, Dependencies: []WorkDependency{{Dependent: "future", Prerequisite: "original"}}})
			case "metadata":
				_, err = coordinateCall(t, source, map[string]any{"action": "state", "key": "meta", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"key": "value"}}}}})
				if err == nil {
					q := collabReceive(t, f.h.CoordinatorRequests())
					f.h.coordinatorDecision(coordinatorDecisionFor(q, "meta", "update"))
					r := coordinatorResultFor(t, f.h, "meta")
					err = r.Err
				}
			}
			if err != nil {
				t.Fatal(mode, err)
			}
			close(release)
			done := replacementAwait(t, f.h, "stale", func(r ReplacementRecord) bool { return r.State == "rejected" || r.State == "cancelled" })
			if done.Applied {
				t.Fatal(done)
			}
			for _, p := range f.h.Snapshot().Participants {
				if p.Participant == "a" && p.AgentID != source.request.AgentID {
					t.Fatal("partial stale transfer", p)
				}
			}
		})
	}
}
func TestReplacementBoundsMaterialAndCopiedEvidence(t *testing.T) {
	t.Parallel()

	f := replacementFixture(t, false)
	a := replacementCandidate(t, f, "a", false)
	if err := f.h.EnableReplacements(ReplacementOptions{MaxRequests: 1, MaxArtifacts: 2, MaxBytes: 2048, Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
		t.Error("unapproved factory")
		return a, nil
	}, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"duplicate", "count", "digest", "utf8", "bytes", "nul"} {
		t.Run(mode, func(t *testing.T) {
			// Keep validation before the valid request fills this shared fixture's request quota.

			r := replacementRequest(t, f.h, mode)
			switch mode {
			case "duplicate":
				r.Material.Artifacts = append(r.Material.Artifacts, r.Material.Artifacts[0])
			case "count":
				r.Material.Artifacts = append(r.Material.Artifacts, HandoffArtifact{ID: "second", Reference: "opaque:second"}, HandoffArtifact{ID: "third", Reference: "opaque:third"})
			case "digest":
				r.Material.Artifacts[0].Digest = "invalid"
			case "utf8":
				r.Material.Artifacts[0].Reference = string([]byte{255})
			case "bytes":
				r.Material.Summary = strings.Repeat("x", 2049)
			case "nul":
				r.Material.Summary = "bad\x00data"
			}
			if _, e := f.h.RequestReplacement(context.Background(), r); !errors.Is(e, ErrReplacement) {
				t.Fatal(e)
			}
		})
	}
	req := replacementRequest(t, f.h, "valid")
	// Two distinct artifacts pass the same limit that rejects two duplicate IDs.
	req.Material.Artifacts = append(req.Material.Artifacts, HandoffArtifact{ID: "second", Reference: "opaque:second"})
	record, err := f.h.RequestReplacement(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	req.Material.Artifacts[0].Reference = "mutated caller"
	record.Preparation.Request.Material.Artifacts[0].ID = "mutated result"
	rows := f.h.ReplacementSnapshot()
	if len(rows[0].Preparation.Request.Material.Artifacts) != 2 || rows[0].Preparation.Request.Material.Artifacts[0].ID != "patch" || rows[0].Preparation.Request.Material.Artifacts[0].Reference != "https://invalid.test/no-fetch" || rows[0].Preparation.Request.Material.Artifacts[1].ID != "second" {
		t.Fatal(rows)
	}
	if _, err := f.h.RequestReplacement(context.Background(), replacementRequest(t, f.h, "overflow")); !errors.Is(err, ErrWorkLimit) {
		t.Fatal(err)
	}
}
func TestReplacementCounterExhaustionLeavesOldState(t *testing.T) {
	t.Parallel()

	for _, counter := range []string{"membership", "coordinator", "ownership", "candidate_grant"} {
		t.Run(counter, func(t *testing.T) {
			t.Parallel()

			f := replacementFixture(t, false)
			a := replacementCandidate(t, f, "a", false)
			if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return a, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
				t.Fatal(err)
			}
			f.h.mu.Lock()
			switch counter {
			case "membership":
				f.h.membershipRevision = math.MaxUint64
			case "coordinator":
				f.h.coordinator.revision = math.MaxUint64
			case "ownership":
				f.h.ownership.revision = math.MaxUint64
			case "candidate_grant":
				a.c.mu.Lock()
				a.c.collaborationTools.grantRevision = math.MaxUint64
				a.c.mu.Unlock()
			}
			f.h.mu.Unlock()
			before := f.h.Snapshot().Participants
			req := replacementRequest(t, f.h, "exhausted")
			rec, err := f.h.RequestReplacement(context.Background(), req)
			if counter != "candidate_grant" {
				if !errors.Is(err, ErrWorkLimit) || !reflect.DeepEqual(before, f.h.Snapshot().Participants) {
					t.Fatal(rec, err)
				}
				if counter == "membership" {
					f.h.mu.Lock()
					f.h.membershipRevision = 3
					f.h.mu.Unlock()
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			replacementApprove(t, f.h, rec)
			r := replacementAwait(t, f.h, "exhausted", func(r ReplacementRecord) bool { return r.State == "rejected" })
			if r.Applied || !reflect.DeepEqual(before, f.h.Snapshot().Participants) {
				t.Fatal(r)
			}
			// Restore only the fixture's artificial overflow so normal owner cleanup can complete.
			f.h.mu.Lock()
			if counter == "membership" {
				f.h.membershipRevision = 3
			}
			f.h.mu.Unlock()
		})
	}
}
func TestReplacementAllLiveThreeWorkAtomicSnapshots(t *testing.T) {
	t.Parallel()

	f := replacementFixture(t, false)
	a := replacementCandidate(t, f, "a", false)
	entered, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return a, nil }, Validate: func(context.Context, ReplacementCandidate) error { close(entered); <-release; return nil }}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		_ = admitOwnershipWork(t, f, ownershipWork(fmt.Sprint("work-", i), "a"))
		if i == 0 {
			collabReceive(t, f.sessions)
		}
	}
	// Admission precedes delivery activation, which changes the replacement
	// read set. Capture the revision only after all three works are active.
	collabEventually(t, func() bool { return f.h.Snapshot().Delivery.Active == 3 })
	req := replacementRequest(t, f.h, "atomic")
	if len(req.Assignments) != 3 {
		t.Fatal(req)
	}
	epochs := make(map[string]uint64, 3)
	for _, assignment := range req.Assignments {
		epochs[assignment.WorkID] = assignment.Epoch
	}
	rec, err := f.h.RequestReplacement(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, rec)
	waitOwnershipSignal(t, entered)
	stop, joined := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() {
		once.Do(func() { close(stop) })
		select {
		case <-release:
		default:
			close(release)
		}
		select {
		case <-joined:
		case <-time.After(3 * time.Second):
			t.Error("snapshot observer did not join during cleanup")
		}
	})
	failures := make(chan string, 1)
	oldObserved, newObserved := make(chan struct{}), make(chan struct{})
	counts := make(chan [2]int, 1)
	go func() {
		defer close(joined)
		oldCount, newCount := 0, 0
		defer func() { counts <- [2]int{oldCount, newCount} }()
		fail := func(reason string) {
			select {
			case failures <- reason:
			default:
			}
		}
		for {
			select {
			case <-stop:
				return
			default:
			}
			s := f.h.Snapshot()
			if len(s.AssignedWork) != 3 || len(s.AssignedWork[0].Assignments) != 1 {
				fail("snapshot lost one of three live owners")
				return
			}
			id := s.AssignedWork[0].Assignments[0].AgentID
			delta, history := uint64(0), 0
			switch id {
			case req.AgentID:
			case a.c.id:
				delta, history = 1, 1
			default:
				fail("snapshot exposed unknown owner")
				return
			}
			seen := make(map[string]bool, 3)
			for _, w := range s.AssignedWork {
				epoch, ok := epochs[w.WorkID]
				if !ok || seen[w.WorkID] || len(w.Assignments) != 1 || w.Assignments[0].AgentID != id || w.Assignments[0].Epoch != epoch+delta || len(w.History) != history {
					fail("mixed or incomplete owners/epochs/history across three works")
					return
				}
				seen[w.WorkID] = true
			}
			if delta == 0 {
				oldCount++
				if oldCount == 1 {
					close(oldObserved)
				}
			} else {
				newCount++
				if newCount == 1 {
					close(newObserved)
				}
			}
		}
	}()
	waitObservation := func(observed <-chan struct{}, phase string) {
		t.Helper()
		select {
		case <-observed:
		case failure := <-failures:
			t.Fatal(phase, failure)
		case <-time.After(3 * time.Second):
			t.Fatal("snapshot observer did not validate", phase)
		}
	}
	// Readiness is an actual all-old snapshot, before the validator can commit.
	waitObservation(oldObserved, "old owners")
	close(release)
	r := replacementAwait(t, f.h, "atomic", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !r.Applied {
		t.Fatal(r)
	}
	waitObservation(newObserved, "new owners")
	once.Do(func() { close(stop) })
	waitOwnershipSignal(t, joined)
	observed := collabReceive(t, counts)
	if observed[0] == 0 || observed[1] == 0 {
		t.Fatal("missing actual old/new snapshot observations", observed)
	}
	t.Logf("actual atomic snapshots: old=%d new=%d", observed[0], observed[1])
	select {
	case e := <-failures:
		t.Fatal(e)
	default:
	}
	for _, w := range f.h.Snapshot().AssignedWork {
		if w.Assignments[0].AgentID != a.c.id || w.Assignments[0].Epoch != 2 || len(w.History) != 1 {
			t.Fatal(w)
		}
	}
}

func TestReplacementOutsideLocksAndNativePermitsAtConcurrencyOne(t *testing.T) {
	t.Parallel()

	f := newAssignedFixture(t, true, 1, rejectWorkPolicy, func(o *CollaborationOptions) {
		ownershipOptions(o)
		o.Peers = &PeerOptions{}
		o.Coordinator = &CoordinatorOptions{}
		o.Limits = &CollaborationLimits{MaxNativeAttempts: 4}
	})
	candidate, err := f.team.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	f.agents = append(f.agents, candidate)
	entered, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	calls := 0
	if err = f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) {
		calls++
		_ = f.h.Snapshot()
		_ = f.team.Status()
		_ = candidate.Results()
		if calls == 1 {
			close(entered)
			<-release
		}
		return candidate, nil
	}, Validate: func(context.Context, ReplacementCandidate) error {
		_ = f.h.Snapshot()
		_ = f.team.Status()
		_ = candidate.Results()
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	_ = admitOwnershipWork(t, f, ownershipWork("source", "a"))
	old := collabReceive(t, f.sessions)
	close(old.finish)
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.AssignedWork[0].Assignments[0].Outcome != nil })
	first := replacementRequest(t, f.h, "first-capacity")
	record, err := f.h.RequestReplacement(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, record)
	waitOwnershipSignal(t, entered)
	_ = admitOwnershipWork(t, f, ownershipWork("unrelated", "b"))
	other := collabReceive(t, f.sessions)
	if other.request.Participant != "b" {
		t.Fatal(other.request)
	}
	close(other.finish)
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool {
		return len(s.AssignedWork) == 2 && s.AssignedWork[1].Assignments[0].Outcome != nil
	})
	close(release)
	failed := replacementAwait(t, f.h, "first-capacity", func(r ReplacementRecord) bool { return r.State == "rejected" })
	if failed.Applied {
		t.Fatal("changed complete readset committed")
	}
	second := replacementRequest(t, f.h, "second-capacity")
	record, err = f.h.RequestReplacement(context.Background(), second)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, record)
	done := replacementAwait(t, f.h, "second-capacity", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied || calls != 2 {
		t.Fatal(done, calls)
	}
	snapshot := f.h.Snapshot()
	w := findOwnershipWork(t, f.h, "source")
	fence := snapshot.WorkOwnership.Fences[0]
	if r, e := f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "capacity-fence", Revision: snapshot.WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "explicit host disposition"}}}); e != nil || !r.Applied {
		t.Fatal(r, e)
	}
	w = findOwnershipWork(t, f.h, "source")
	applyOwnership(t, f.h, "capacity-fresh", ownershipChange(w, "continue", "a"))
	fresh := collabReceive(t, f.sessions)
	if fresh.request.AgentID != candidate.c.id {
		t.Fatal(fresh.request)
	}
	close(fresh.finish)
	livenessAwait(t, f.h, func(s CollaborationSnapshot) bool { return s.AssignedWork[0].Assignments[0].Outcome != nil })
	if f.h.Snapshot().Limits.Accepted != 3 || len(f.team.Ledger().Entries()) != 3 {
		t.Fatal(f.h.Snapshot().Limits, f.team.Ledger().Entries())
	}
}

func TestReplacementAlreadyUsedIdleDifferentCatalogAndCopiedSchema(t *testing.T) {
	t.Parallel()

	f := replacementFixture(t, false)
	bridge := mustBridge(t, CollaborationWorkOperation(), CollaborationReplacementOperation())
	team, err := New(Options{Backend: toolSessionBackend(f.sessions), Agents: map[string]AgentConfig{"used": {Provider: Codex, Tools: []Tool{bridge.Tool()}}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = team.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	candidate, err := team.Start(ctx, "used")
	if err != nil {
		t.Fatal(err)
	}
	handle, err := candidate.Message(ctx, "caller-authorized earlier turn")
	if err != nil {
		t.Fatal(err)
	}
	prior := collabReceive(t, f.sessions)
	finishPeerSession(prior)
	if _, err = handle.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err = bridge.Bind(f.h, "a", candidate); err != nil {
		t.Fatal(err)
	}
	if err = f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(_ context.Context, c ReplacementCandidate) error {
		if !reflect.DeepEqual(c.Operations, []string{"replace", "work"}) || len(c.Catalog) != 2 {
			t.Errorf("actual different catalog: %+v", c)
		}
		c.Catalog[0].InputSchema["mutated"] = true
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	rec, err := f.h.RequestReplacement(context.Background(), replacementRequest(t, f.h, "used"))
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, f.h, rec)
	done := replacementAwait(t, f.h, "used", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied || len(candidate.Results()) != 1 || len(team.Ledger().Entries()) != 1 {
		t.Fatal(done)
	}
	if _, ok := done.Catalog[0].InputSchema["mutated"]; ok {
		t.Fatal("validator mutated stored catalog")
	}
}

func TestReplacementGenuineRetryKeepsOriginalIdentityWithoutNewAuthority(t *testing.T) {
	t.Parallel()

	f := replacementFixture(t, false)
	calls := 0
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { calls++; return nil, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	admitOwnershipWork(t, f, ownershipWork("retry-work", "a"))
	old := collabReceive(t, f.sessions)
	args := map[string]any{"key": "retry", "profile": "chosen", "reason": "same", "summary": "data"}
	first, err := assignedTool(t, old, "replace", args)
	if err != nil {
		t.Fatal(err)
	}
	q := collabReceive(t, f.h.CoordinatorRequests())
	second, err := assignedTool(t, old, "replace", args)
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatal(first, second, err)
	}
	args["summary"] = "changed"
	if _, err = assignedTool(t, old, "replace", args); !errors.Is(err, ErrReplacement) {
		t.Fatal(err)
	}
	f.h.coordinatorDecision(coordinatorDecisionFor(q, "retry-approval", "replace"))
	result := coordinatorResultFor(t, f.h, "retry-approval")
	if result.Applied || calls != 0 || len(f.h.ReplacementSnapshot()) != 1 {
		t.Fatal(result, calls)
	}
}
